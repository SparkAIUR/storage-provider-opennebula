package opennebula

import (
	"fmt"
	"regexp"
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

// VMVirtioSCSIStatus summarizes whether an OpenNebula VM exposes a virtio-scsi
// controller for sd* disks instead of falling back to q35's 6-port SATA controller.
type VMVirtioSCSIStatus struct {
	Observed                   bool
	Machine                    string
	IsQ35                      bool
	SDDiskBus                  string
	VirtioSCSIQueues           string
	HasRawVirtioSCSIController bool
	HasVirtioSCSIController    bool
}

// NormalizeQ35SCSIGuardMode normalizes guard mode configuration, defaulting invalid
// or empty values to "warn".
func NormalizeQ35SCSIGuardMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case Q35SCSIGuardModeStrict:
		return Q35SCSIGuardModeStrict
	case Q35SCSIGuardModeOff:
		return Q35SCSIGuardModeOff
	default:
		return Q35SCSIGuardModeWarn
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
	if machine, err := vmInfo.Template.GetStrFromVec("OS", "MACHINE"); err == nil {
		status.Machine = strings.TrimSpace(machine)
		lower := strings.ToLower(status.Machine)
		status.IsQ35 = lower == "q35" || strings.HasPrefix(lower, "pc-q35")
	}
	if bus, err := vmInfo.Template.GetStrFromVec("OS", "SD_DISK_BUS"); err == nil {
		status.SDDiskBus = strings.TrimSpace(bus)
	}
	if queues, err := vmInfo.Template.GetStrFromVec("FEATURES", "VIRTIO_SCSI_QUEUES"); err == nil {
		status.VirtioSCSIQueues = strings.TrimSpace(queues)
	}
	for _, vec := range vmInfo.Template.GetVectors("RAW") {
		if data, err := vec.GetStr("DATA"); err == nil && rawContainsVirtioSCSIController(data) {
			status.HasRawVirtioSCSIController = true
			break
		}
	}
	status.HasVirtioSCSIController = strings.EqualFold(status.SDDiskBus, "scsi") || status.HasRawVirtioSCSIController
	return status
}

func rawContainsVirtioSCSIController(rawData string) bool {
	for _, tag := range rawControllerTagPattern.FindAllString(rawData, -1) {
		if rawSCSITypeAttrPattern.MatchString(tag) && rawVirtioModelAttrRegexp.MatchString(tag) {
			return true
		}
	}
	return false
}
