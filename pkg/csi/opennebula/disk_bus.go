package opennebula

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
)

const (
	// Q35SCSIGuardModeWarn logs a warning when attaching an sd* disk to a q35 VM without virtio-scsi.
	Q35SCSIGuardModeWarn = "warn"
	// Q35SCSIGuardModeStrict rejects attaching an sd* disk to a q35 VM without virtio-scsi.
	Q35SCSIGuardModeStrict = "strict"
	// Q35SCSIGuardModeOff disables the q35 SATA fallback guard.
	Q35SCSIGuardModeOff = "off"
)

var (
	rawXMLCommentPattern     = regexp.MustCompile(`(?s)<!--.*?-->`)
	rawControllerTagPattern  = regexp.MustCompile(`(?is)<controller\b[^>]*>`)
	rawSCSITypeAttrPattern   = regexp.MustCompile(`(?is)\btype\s*=\s*['"]scsi['"]`)
	rawVirtioModelAttrRegexp = regexp.MustCompile(`(?is)\bmodel\s*=\s*['"]virtio-scsi['"]`)
)

// DiskBusPolicy controls default disk bus selection, q35 SATA-fallback checks,
// and opt-in vd->sd migration overrides during volume create/attach.
type DiskBusPolicy struct {
	DefaultDevPrefix            string
	Q35SCSIGuardMode            string
	VirtioSCSIMigrationOverride bool
}

// attachDiskBusPolicy only changes the request's copy of the cluster policy.
func (p *PersistentDiskVolumeProvider) attachDiskBusPolicy(ctx context.Context, volume string) DiskBusPolicy {
	policy := p.DiskBusPolicy()
	policy.VirtioSCSIMigrationOverride = policy.VirtioSCSIMigrationOverride || DevPrefixMigrationRequested(ctx, volume)
	return policy
}

// VMVirtioSCSIStatus summarizes whether an OpenNebula VM exposes a virtio-scsi
// controller for sd* disks instead of falling back to q35's 6-port SATA controller.
type VMVirtioSCSIStatus struct {
	Observed                   bool
	Arch                       string
	Machine                    string
	MachineUnset               bool
	IsQ35                      bool
	ImplicitQ35                bool
	LegacyContextHDA           bool
	SDDiskBus                  string
	VirtioSCSIQueues           string
	HasRawVirtioSCSIController bool
	HasVirtioSCSIController    bool
}

// IsQ35Risk returns true when the VM explicitly uses q35 or omits OS/MACHINE on
// x86_64 (which cold-boots as q35 on OpenNebula 7.4.2).
func (s VMVirtioSCSIStatus) IsQ35Risk() bool {
	return s.IsQ35 || s.ImplicitQ35
}

// NormalizeQ35SCSIGuardMode normalizes guard mode configuration, defaulting invalid
// or empty values to "warn".
func NormalizeQ35SCSIGuardMode(raw string) string {
	normalized, err := ValidateQ35SCSIGuardMode(raw)
	if err != nil {
		return Q35SCSIGuardModeWarn
	}
	return normalized
}

// ValidateQ35SCSIGuardMode validates ONE_CSI_Q35_SCSI_GUARD_MODE values.
func ValidateQ35SCSIGuardMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", Q35SCSIGuardModeWarn:
		return Q35SCSIGuardModeWarn, nil
	case Q35SCSIGuardModeStrict:
		return Q35SCSIGuardModeStrict, nil
	case Q35SCSIGuardModeOff:
		return Q35SCSIGuardModeOff, nil
	default:
		return "", &datastoreConfigError{
			message: fmt.Sprintf("unsupported q35 SCSI guard mode %q: expected \"warn\", \"strict\", or \"off\"", raw),
		}
	}
}

// ValidateDevPrefix validates OpenNebula disk device prefixes ("sd", "vd", "hd", "xvd").
func ValidateDevPrefix(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	switch normalized {
	case "", "sd", "vd", "hd", "xvd":
		return normalized, nil
	default:
		return "", &datastoreConfigError{
			message: fmt.Sprintf("unsupported devPrefix %q: expected \"sd\", \"vd\", \"hd\", or \"xvd\"", raw),
		}
	}
}

// ValidateVirtioSCSIQueues validates FEATURES/VIRTIO_SCSI_QUEUES ("auto" or a positive integer).
func ValidateVirtioSCSIQueues(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if strings.EqualFold(trimmed, "auto") {
		return "auto", nil
	}
	if n, err := strconv.Atoi(trimmed); err == nil && n > 0 {
		return strconv.Itoa(n), nil
	}
	return "", &datastoreConfigError{
		message: fmt.Sprintf("invalid FEATURES/VIRTIO_SCSI_QUEUES %q: expected \"auto\" or a positive integer", raw),
	}
}

// ValidateDiscardParam validates StorageClass/volume "discard" disk values.
func ValidateDiscardParam(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	switch normalized {
	case "":
		return "", nil
	case "unmap", "ignore":
		return normalized, nil
	default:
		return "", &datastoreConfigError{
			message: fmt.Sprintf("unsupported discard parameter %q: expected \"unmap\" or \"ignore\"", raw),
		}
	}
}

// InspectVMVirtioSCSI inspects an OpenNebula VM template for q35 machine type
// and virtio-scsi controller readiness.
func InspectVMVirtioSCSI(vmInfo *vm.VM) VMVirtioSCSIStatus {
	if vmInfo == nil || len(vmInfo.Template.Elements) == 0 {
		return VMVirtioSCSIStatus{}
	}
	status := VMVirtioSCSIStatus{Observed: true}
	if arch, err := vmInfo.Template.GetStrFromVec("OS", "ARCH"); err == nil {
		status.Arch = strings.TrimSpace(arch)
	}
	if machine, err := vmInfo.Template.GetStrFromVec("OS", "MACHINE"); err == nil {
		status.Machine = strings.TrimSpace(machine)
	}
	if status.Machine == "" {
		status.MachineUnset = true
		if status.Arch == "" || strings.EqualFold(status.Arch, "x86_64") || strings.EqualFold(status.Arch, "amd64") {
			status.ImplicitQ35 = true
		}
	} else {
		lower := strings.ToLower(status.Machine)
		status.IsQ35 = lower == "q35" || strings.HasPrefix(lower, "pc-q35")
	}
	if ctxTarget, err := vmInfo.Template.GetStrFromVec("CONTEXT", "TARGET"); err == nil {
		status.LegacyContextHDA = strings.EqualFold(strings.TrimSpace(ctxTarget), "hda")
	}
	if bus, err := vmInfo.Template.GetStrFromVec("OS", "SD_DISK_BUS"); err == nil {
		status.SDDiskBus = strings.TrimSpace(bus)
	}
	if queues, err := vmInfo.Template.GetStrFromVec("FEATURES", "VIRTIO_SCSI_QUEUES"); err == nil {
		status.VirtioSCSIQueues = strings.TrimSpace(queues)
	}
	for _, vec := range vmInfo.Template.GetVectors("RAW") {
		if rawType, err := vec.GetStr("TYPE"); err == nil {
			trimmedType := strings.TrimSpace(rawType)
			if trimmedType != "" && !strings.EqualFold(trimmedType, "kvm") {
				continue
			}
		}
		if data, err := vec.GetStr("DATA"); err == nil && rawContainsVirtioSCSIController(data) {
			status.HasRawVirtioSCSIController = true
			break
		}
	}
	status.HasVirtioSCSIController = strings.EqualFold(status.SDDiskBus, "scsi")
	return status
}

func rawContainsVirtioSCSIController(rawData string) bool {
	cleaned := rawXMLCommentPattern.ReplaceAllString(rawData, "")
	for _, tag := range rawControllerTagPattern.FindAllString(cleaned, -1) {
		if rawSCSITypeAttrPattern.MatchString(tag) && rawVirtioModelAttrRegexp.MatchString(tag) {
			return true
		}
	}
	return false
}
