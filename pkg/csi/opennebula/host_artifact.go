package opennebula

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
)

const HostArtifactConflictClassification = "host_local_lv_conflict"

var hostArtifactLVNamePattern = regexp.MustCompile(`\blv-one-(\d+)-(\d+)\b`)

type HostArtifactAttachmentTarget struct {
	VolumeHandle        string `json:"volumeHandle,omitempty"`
	ImageID             int    `json:"imageID,omitempty"`
	NodeName            string `json:"nodeName,omitempty"`
	VMID                int    `json:"vmID,omitempty"`
	HostID              int    `json:"hostID,omitempty"`
	HostName            string `json:"hostName,omitempty"`
	SystemDatastoreID   int    `json:"systemDatastoreID,omitempty"`
	SystemDatastoreName string `json:"systemDatastoreName,omitempty"`
	SystemDatastoreTM   string `json:"systemDatastoreTM,omitempty"`
	DiskID              int    `json:"diskID,omitempty"`
	Target              string `json:"target,omitempty"`
	LVName              string `json:"lvName,omitempty"`
}

func (t HostArtifactAttachmentTarget) Key() string {
	if t.VMID > 0 && t.DiskID > 0 {
		return fmt.Sprintf("vm-%d.disk-%d", t.VMID, t.DiskID)
	}
	if strings.TrimSpace(t.NodeName) != "" && t.DiskID > 0 {
		return fmt.Sprintf("node-%s.disk-%d", strings.TrimSpace(t.NodeName), t.DiskID)
	}
	if t.VMID > 0 {
		return fmt.Sprintf("vm-%d", t.VMID)
	}
	return strings.TrimSpace(t.NodeName)
}

type HostArtifactAttachmentTargetInspector interface {
	InspectHostArtifactAttachmentTarget(ctx context.Context, volume string, node string, params map[string]string) (*HostArtifactAttachmentTarget, error)
}

type HostArtifactConflictError struct {
	Classification string
	Target         HostArtifactAttachmentTarget
	RawMessage     string
	Cause          error
}

func (e *HostArtifactConflictError) Error() string {
	if e == nil {
		return ""
	}
	classification := strings.TrimSpace(e.Classification)
	if classification == "" {
		classification = HostArtifactConflictClassification
	}
	detail := strings.TrimSpace(e.RawMessage)
	if detail == "" && e.Cause != nil {
		detail = e.Cause.Error()
	}
	fields := []string{
		fmt.Sprintf("classification=%s", classification),
	}
	if e.Target.VMID > 0 {
		fields = append(fields, fmt.Sprintf("vm=%d", e.Target.VMID))
	}
	if strings.TrimSpace(e.Target.NodeName) != "" {
		fields = append(fields, fmt.Sprintf("node=%s", e.Target.NodeName))
	}
	if e.Target.DiskID > 0 {
		fields = append(fields, fmt.Sprintf("disk=%d", e.Target.DiskID))
	}
	if strings.TrimSpace(e.Target.Target) != "" {
		fields = append(fields, fmt.Sprintf("target=%s", e.Target.Target))
	}
	if strings.TrimSpace(e.Target.LVName) != "" {
		fields = append(fields, fmt.Sprintf("lv=%s", e.Target.LVName))
	}
	if detail != "" {
		fields = append(fields, fmt.Sprintf("error=%s", detail))
	}
	return "OpenNebula local host artifact conflict detected: " + strings.Join(fields, " ")
}

func (e *HostArtifactConflictError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func AsHostArtifactConflictError(err error) (*HostArtifactConflictError, bool) {
	var conflict *HostArtifactConflictError
	if errors.As(err, &conflict) && conflict != nil {
		return conflict, true
	}
	return nil, false
}

func HostArtifactConflictFromMessage(raw string, target HostArtifactAttachmentTarget, cause error) (*HostArtifactConflictError, bool) {
	raw = strings.TrimSpace(raw)
	lower := strings.ToLower(raw)
	if raw == "" && cause != nil {
		raw = cause.Error()
		lower = strings.ToLower(raw)
	}
	if raw == "" {
		return nil, false
	}

	if matches := hostArtifactLVNamePattern.FindStringSubmatch(raw); len(matches) == 3 {
		if vmID, err := strconv.Atoi(matches[1]); err == nil && vmID > 0 {
			target.VMID = vmID
		}
		if diskID, err := strconv.Atoi(matches[2]); err == nil && diskID > 0 {
			target.DiskID = diskID
		}
		target.LVName = matches[0]
		return &HostArtifactConflictError{
			Classification: HostArtifactConflictClassification,
			Target:         target,
			RawMessage:     raw,
			Cause:          cause,
		}, true
	}

	hostAttachFailure := strings.Contains(lower, "attachdisk") ||
		strings.Contains(lower, "virsh") ||
		strings.Contains(lower, "logical volume") ||
		strings.Contains(lower, "already exists") ||
		strings.Contains(lower, "lvcreate")
	if !hostAttachFailure {
		return nil, false
	}
	if target.VMID <= 0 && strings.TrimSpace(target.NodeName) == "" {
		return nil, false
	}
	// Do not synthesize a precise disk/LV from a predicted attachment target.
	// OpenNebula often truncates VM ERROR text; if the actual lv-one-<vm>-<disk>
	// name is absent, quarantine the whole VM/node instead of reporting a
	// misleading disk id such as the next free slot computed before attach.
	target.DiskID = 0
	target.Target = ""
	target.LVName = ""
	return &HostArtifactConflictError{
		Classification: HostArtifactConflictClassification,
		Target:         target,
		RawMessage:     raw,
		Cause:          cause,
	}, true
}

// OpenNebula keeps USER_TEMPLATE.ERROR across successful operations. Timestamps
// without a zone use UTC, matching the controller's attempt clock.
var vmErrorTime = regexp.MustCompile(`\b(?:` +
	`[A-Za-z]{3} [A-Za-z]{3} +\d{1,2} \d\d:\d\d:\d\d \d{4}|` +
	`\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:?\d\d)?|` +
	`[A-Za-z]{3}, \d{1,2} [A-Za-z]{3} \d{4} \d\d:\d\d:\d\d (?:GMT|UTC|[+-]\d{4})` +
	`)\b`)

func currentVMError(message, before string, started time.Time) bool {
	if message == "" || message == before {
		return false
	}
	stamp := vmErrorTime.FindString(message)
	if stamp == "" {
		return true
	}
	if stamp[0] >= '0' && stamp[0] <= '9' {
		stamp = strings.Replace(stamp, " ", "T", 1)
	}
	for _, layout := range []string{time.ANSIC, time.RFC3339, "2006-01-02T15:04:05-0700", "2006-01-02T15:04:05", time.RFC1123Z, time.RFC1123} {
		if observed, err := time.Parse(layout, stamp); err == nil {
			return !observed.Before(started.Add(-5 * time.Second))
		}
	}
	return true
}

// QuarantineRecovered requires a consistent attachment census and a fresh read
// of the expected VM. A failed lookup is never evidence of recovery.
func (p *PersistentDiskVolumeProvider) QuarantineRecovered(ctx context.Context, target HostArtifactAttachmentTarget) bool {
	if strings.TrimSpace(target.VolumeHandle) == "" || strings.TrimSpace(target.NodeName) == "" {
		return false
	}
	metadata, err := p.InspectVolumeAttachment(ctx, target.VolumeHandle, target.NodeName)
	if err != nil || metadata.RequestedNodeID <= 0 || (target.VMID > 0 && metadata.RequestedNodeID != target.VMID) ||
		(target.ImageID > 0 && metadata.ImageID != target.ImageID) {
		return false
	}
	fields := vmState | vmDisks
	checkHost := target.HostID != 0 || target.HostName != "" || target.SystemDatastoreID != 0
	if checkHost {
		fields |= vmHistory
	}
	info, err := p.readVMInfo(ctx, metadata.RequestedNodeID, fields)
	if err != nil || info.Name != metadata.requestedVMName {
		return false
	}
	state, lcm, err := info.State()
	if err != nil || state != vm.Active || lcm != vm.Running {
		return false
	}
	slot, disk, err := volumeDiskFromVM(info, metadata.ImageID, info.ID, true)
	if metadata.ImageRunningVMs == 0 {
		// Only metadata drift can be disproven by an empty census. A physical
		// slot may still contain the conflicting LV after detach or PV deletion.
		return target.VMID == 0 && target.DiskID == 0 && target.LVName == "" && target.HostName == "" && target.HostID == 0 && metadata.ImageStateRaw == int(img.Ready) && errors.Is(err, ErrAttachmentNotFound)
	}
	if err != nil || metadata.ImageRunningVMs != 1 || !metadata.AttachedToRequestedNode ||
		(target.DiskID > 0 && target.DiskID != slot) {
		return false
	}
	if checkHost {
		h := latestHistoryRecord(info)
		if h == nil || (target.HostID != 0 && h.HID != target.HostID) || (target.HostName != "" && h.Hostname != target.HostName) || (target.SystemDatastoreID != 0 && h.DSID != target.SystemDatastoreID) {
			return false
		}
	}
	record, err := attachmentDiskRecord(info, info.Template.GetDisks(), *disk, metadata.ImageID)
	return err == nil && !record.ReplacementMarked && record == metadata.DiskRecords[0] &&
		(target.Target == "" || target.Target == record.Target)
}
