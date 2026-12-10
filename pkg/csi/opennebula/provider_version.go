package opennebula

import (
	"context"
	"regexp"
	"slices"
	"strconv"
)

// replacementAttachAdmittedVersions lists the exact one.system.version replies
// admitted to the version-pinned Ceph replacement attach, marker readback and
// release verification paths. Admission is a runtime gate based on a source
// audit. It is not native qualification of that patch or of any deployment.
// The comparison is a literal match per patch, so adjacent patches, display
// strings, whitespace and vendor suffixes stay denied until they are audited
// and added here.
//
// 7.4.0 is the original target. 7.4.2 is admitted because the public one-7.4
// source that reports 7.4.2 keeps the attach, image-state, lifecycle and Ceph
// driver sources byte-identical to 7.4.0; see docs/opennebula-742-candidate.md.
// 7.4.1 has no audited deployment and is intentionally absent.
var replacementAttachAdmittedVersions = []string{"7.4.0", "7.4.2"}

var replacementAttach742Revision = regexp.MustCompile(`^7\.4\.2-([1-9][0-9]*)$`)

func isReplacementAttachVersionAdmitted(version string) bool {
	if slices.Contains(replacementAttachAdmittedVersions, version) {
		return true
	}
	matches := replacementAttach742Revision.FindStringSubmatch(version)
	if matches == nil {
		return false
	}
	_, err := strconv.ParseUint(matches[1], 10, 64)
	return err == nil
}

// replacementAttachProviderAdmitted reads a fresh provider version for every
// decision. A lookup failure or any other reply denies the path.
func (p *PersistentDiskVolumeProvider) replacementAttachProviderAdmitted(ctx context.Context) bool {
	version, err := p.ctrl.SystemVersionContext(ctx)
	return err == nil && isReplacementAttachVersionAdmitted(version)
}
