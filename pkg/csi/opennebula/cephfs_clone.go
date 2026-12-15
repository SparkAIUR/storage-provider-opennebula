package opennebula

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/klog/v2"
)

// CephFS volume clones read from a temporary source snapshot ("seed").
//
// New seeds live in a reserved namespace that CSI CreateSnapshot cannot
// produce: user snapshot names are always sanitized into "one-csi-snap-*",
// while seeds are "one-csi-seed-<digest>", where the digest binds the exact
// clone identity (filesystem, source group and subvolume, target group and
// subvolume). A
// reserved seed is therefore owned by exactly one clone request and may be
// removed once no clone of that request can still read it.
//
// Earlier releases named seeds "one-csi-snap-<target>-seed", inside the user
// snapshot namespace. Such legacy names cannot prove ownership, so they are
// never created, adopted, used to start a clone, or removed. A legacy clone
// already dispatched before an upgrade is resumed only when Ceph binds the
// existing target to this request's source; its legacy seed is left in place.
const cephFSSeedPrefix = "one-csi-seed-"

// cephFSSeedName derives the reserved seed name for one exact clone identity:
// the source filesystem, group and subvolume, and the physical target (its
// effective subvolume group and name).
func cephFSSeedName(source SharedVolumeMetadata, targetGroup, target string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{source.FSName, source.SubvolumeGroup, source.SubvolumeName, targetGroup, sanitizeSubvolumeName(target)}, "\x00")))
	return cephFSSeedPrefix + hex.EncodeToString(sum[:20])
}

// legacyCephFSSeedName is the seed name used before the reserved namespace.
func legacyCephFSSeedName(target string) string {
	return sanitizeCephFSSnapshotName(target + "-seed")
}

func (p *CephFSVolumeProvider) CloneSharedVolume(ctx context.Context, req SharedVolumeCloneRequest) (*SharedVolumeCreateResult, error) {
	if req.Selection.ValidationClaimUID != "" {
		return nil, ErrCephFSInventoryValidationDisabled
	}
	if strings.TrimSpace(req.Name) == "" {
		return nil, fmt.Errorf("shared volume name cannot be empty")
	}
	if strings.TrimSpace(req.SourceVolumeID) == "" && strings.TrimSpace(req.SourceSnapshotID) == "" {
		return nil, &datastoreConfigError{message: "shared filesystem clone requires a source volume or source snapshot"}
	}
	if strings.TrimSpace(req.SourceVolumeID) != "" && strings.TrimSpace(req.SourceSnapshotID) != "" {
		return nil, &datastoreConfigError{message: "shared filesystem clone requires exactly one source reference"}
	}

	releaseName, lockErr := p.acquireSubvolume(sanitizeSubvolumeName(req.Name))
	if lockErr != nil {
		return nil, lockErr
	}
	defer releaseName()

	var (
		sourceMetadata  SharedVolumeMetadata
		sourceDatastore Datastore
		err             error
		plan            cephFSClonePlan
	)

	if strings.TrimSpace(req.SourceSnapshotID) != "" {
		var sourceSnapshot SharedVolumeSnapshotMetadata
		sourceSnapshot, sourceDatastore, err = p.validateSharedSnapshotWith(ctx, req.SourceSnapshotID, true)
		if err != nil {
			return nil, err
		}
		sourceMetadata = SharedVolumeMetadata{
			DatastoreID:    sourceSnapshot.DatastoreID,
			FSName:         sourceSnapshot.FSName,
			SubvolumeGroup: sourceSnapshot.SubvolumeGroup,
			SubvolumeName:  sourceSnapshot.SubvolumeName,
			Backend:        sourceSnapshot.Backend,
			Mode:           SharedVolumeModeDynamic,
		}
		if err := sameCephFSFilesystem(sourceMetadata, sourceDatastore); err != nil {
			return nil, err
		}
		plan = cephFSClonePlan{source: sourceMetadata, snapshot: sourceSnapshot}
	} else {
		sourceMetadata, sourceDatastore, err = p.validateSharedVolumeWith(ctx, req.SourceVolumeID, true)
		if err != nil {
			return nil, err
		}
		if sourceMetadata.Mode != SharedVolumeModeDynamic {
			return nil, &datastoreConfigError{message: fmt.Sprintf("shared volume %q is static and cannot be used as a CephFS clone source", req.SourceVolumeID)}
		}
		if err := sameCephFSFilesystem(sourceMetadata, sourceDatastore); err != nil {
			return nil, err
		}
		plan = cephFSClonePlan{source: sourceMetadata, sourceDatastore: sourceDatastore, sourceVolumeID: req.SourceVolumeID}
	}

	candidates, err := p.resolveProvisioningDatastores(ctx, req.Selection)
	if err != nil {
		return nil, err
	}

	result, release, err := p.cloneIntoCandidates(ctx, req, sourceDatastore, &plan, candidates, sharedFilesystemSubvolumeGroup(req.Parameters))
	if plan.seed != nil && plan.seed.state != cephFSSeedUntouched {
		if seedErr := p.finalizeTemporarySeed(ctx, *plan.seed, release, req); seedErr != nil {
			reported := p.reportRetainedSeed(err, *plan.seed, req.Name, seedErr)
			if err != nil {
				err = reported
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if err := p.verifyCephFSBacking(ctx, &req.Selection, result.Datastore, sourceDatastore); err != nil {
		return nil, err
	}
	if err := req.Selection.CheckProvisioningClaim(ctx); err != nil {
		return nil, err
	}
	return result, nil
}

// cephFSClonePlan describes the clone source. A restore reads snapshot; a
// volume clone (sourceVolumeID set) takes a per-target reserved seed, kept in
// seed once this attempt has created or observed it.
type cephFSClonePlan struct {
	source          SharedVolumeMetadata
	snapshot        SharedVolumeSnapshotMetadata
	sourceDatastore Datastore
	sourceVolumeID  string
	seed            *cephFSTemporarySeed
}

// forTarget returns the snapshot to clone from, the seed to take (volume
// clones only) and the source snapshots an existing target may already be
// cloning from for this request: the reserved seed, or the legacy seed of a
// clone dispatched before upgrade.
func (plan *cephFSClonePlan) forTarget(req SharedVolumeCloneRequest, target SharedVolumeMetadata) (SharedVolumeSnapshotMetadata, *cephFSTemporarySeed, []string) {
	if plan.sourceVolumeID == "" {
		return plan.snapshot, nil, []string{plan.snapshot.SnapshotName}
	}
	seed := &cephFSTemporarySeed{datastore: plan.sourceDatastore, source: plan.source, name: cephFSSeedName(plan.source, target.SubvolumeGroup, req.Name)}
	snapshot := SharedVolumeSnapshotMetadata{
		DatastoreID:    plan.source.DatastoreID,
		Backend:        sharedSnapshotBackendCephFS,
		FSName:         plan.source.FSName,
		SubvolumeGroup: plan.source.SubvolumeGroup,
		SubvolumeName:  plan.source.SubvolumeName,
		SnapshotName:   seed.name,
		SourceVolumeID: plan.sourceVolumeID,
	}
	return snapshot, seed, []string{seed.name, legacyCephFSSeedName(req.Name)}
}

// sameCephFSFilesystem requires the filesystem named by a source handle to be
// the one its datastore currently describes, so inspection, writes and
// cleanup all address the same filesystem.
func sameCephFSFilesystem(source SharedVolumeMetadata, datastore Datastore) error {
	if datastore.CephFS == nil || datastore.CephFS.FSName != source.FSName {
		return fmt.Errorf("%w: CephFS source filesystem %q does not match datastore %d", ErrCloneConflict, source.FSName, datastore.ID)
	}
	return nil
}

// cephFSTemporarySeed is the reserved seed a volume clone takes.
type cephFSTemporarySeed struct {
	datastore Datastore
	source    SharedVolumeMetadata
	name      string
	state     cephFSSeedState
}

type cephFSSeedState int

const (
	// cephFSSeedUntouched means this attempt did not create or observe the seed.
	cephFSSeedUntouched cephFSSeedState = iota
	// cephFSSeedPresent means this attempt observed the reserved seed absent
	// and then created it.
	cephFSSeedPresent
	// cephFSSeedPreexisting means the reserved seed already existed: an
	// earlier attempt of the same clone identity took it, and a clone that
	// attempt dispatched may still read it.
	cephFSSeedPreexisting
	// cephFSSeedUnknown means a create was interrupted and its outcome is
	// unknown; the seed may exist now or later.
	cephFSSeedUnknown
)

// cephFSSeedRelease records whether the seed may be removed after cloning.
type cephFSSeedRelease struct {
	// terminal is true once this attempt observed the target clone complete
	// or terminally failed, so no clone of this request still reads the seed.
	terminal bool
	// retain explains why a clone may still need the seed.
	retain string
	// target is the clone target the seed was taken for.
	target cephFSCloneTarget
}

type cephFSCloneTarget struct {
	datastore Datastore
	metadata  SharedVolumeMetadata
}

type cephFSSeedRetainedError struct {
	cause  error
	detail string
}

func (e *cephFSSeedRetainedError) Error() string {
	return e.cause.Error() + "; " + e.detail
}

func (e *cephFSSeedRetainedError) Unwrap() error {
	return e.cause
}

type cephFSCloneOutcome int

const (
	// cephFSCloneNotStarted means Ceph has no clone for the target.
	cephFSCloneNotStarted cephFSCloneOutcome = iota
	// cephFSCloneComplete means the target clone finished.
	cephFSCloneComplete
	// cephFSCloneTerminal means the target clone failed or was canceled.
	cephFSCloneTerminal
	// cephFSCloneAmbiguous means the clone may still be pending or running.
	cephFSCloneAmbiguous
)

type cephCommandOutcome int

const (
	// cephCommandNotDispatched means the command never started.
	cephCommandNotDispatched cephCommandOutcome = iota
	// cephCommandRejected means Ceph answered with an error.
	cephCommandRejected
	// cephCommandUnknown means the reply was lost; the request may apply.
	cephCommandUnknown
)

// classifyCephCommand settles a failed Ceph command. Only a command that never
// started, or one Ceph answered with an error, is known not to have applied.
func classifyCephCommand(ctx context.Context, err error, output []byte) cephCommandOutcome {
	var configErr *datastoreConfigError
	if errors.Is(err, errCephCommandNotDispatched) || errors.As(err, &configErr) {
		return cephCommandNotDispatched
	}
	if cephCommandInterrupted(ctx, err) {
		return cephCommandUnknown
	}
	answer := string(output) + " " + err.Error()
	for _, lost := range []string{"ETIMEDOUT", "EINTR", "ETIME", "ECONNRESET", "ENOTCONN"} {
		if strings.Contains(answer, "Error "+lost) {
			// The client gave up after sending; the manager may still apply it.
			return cephCommandUnknown
		}
	}
	if strings.Contains(answer, "Error E") {
		return cephCommandRejected
	}
	return cephCommandUnknown
}

// cephCommandInterrupted reports whether a Ceph command ended without a Ceph
// answer: the caller's context ended, or the command's own deadline expired.
// The mutation it carried may still have been applied.
func cephCommandInterrupted(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// reportRetainedSeed logs a seed left in place and attaches its identity to
// cause without changing the cause's classification.
func (p *CephFSVolumeProvider) reportRetainedSeed(cause error, seed cephFSTemporarySeed, target string, detail error) error {
	klog.ErrorS(detail, "Temporary CephFS clone seed was not removed", "datastoreID", seed.datastore.ID, "subvolume", seed.source.SubvolumeName, "snapshotName", seed.name, "target", target)
	if cause == nil {
		return nil
	}
	return &cephFSSeedRetainedError{cause: cause, detail: detail.Error()}
}

func planCephFSCloneTarget(name string, datastore Datastore, overrideGroup string) (SharedVolumeMetadata, error) {
	metadata := SharedVolumeMetadata{
		DatastoreID:    datastore.ID,
		Mode:           SharedVolumeModeDynamic,
		FSName:         datastore.CephFS.FSName,
		SubvolumeGroup: datastore.CephFS.SubvolumeGroup,
		Backend:        sharedBackendCephFS,
		SubvolumeName:  sanitizeSubvolumeName(name),
	}
	if overrideGroup != "" {
		metadata.SubvolumeGroup = overrideGroup
	}
	if metadata.SubvolumeGroup == "" {
		return SharedVolumeMetadata{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d is missing a CephFS subvolume group", datastore.ID)}
	}
	return metadata, nil
}

func noCephFSCloneTargetError(name string, candidateErrors []error, insufficientCapacity []string) error {
	if len(candidateErrors) == 0 && len(insufficientCapacity) == 0 {
		return &datastoreConfigError{message: "no eligible CephFS datastores were available for shared filesystem clone provisioning"}
	}
	return aggregateCandidateErrors(
		"clone shared volume",
		candidateErrors,
		insufficientCapacity,
		fmt.Sprintf("none of the configured CephFS datastores had enough free capacity for clone target %q; attempted datastores: %s", name, strings.Join(insufficientCapacity, ",")),
	)
}

// cloneIntoCandidates admits a destination, binds or starts the clone, and
// reports what the seed's release depends on. Destination authority is
// checked before the seed is taken and rechecked before each later write.
func (p *CephFSVolumeProvider) cloneIntoCandidates(ctx context.Context, req SharedVolumeCloneRequest, sourceDatastore Datastore, plan *cephFSClonePlan, candidates []Datastore, overrideGroup string) (*SharedVolumeCreateResult, cephFSSeedRelease, error) {
	var release cephFSSeedRelease
	attemptedDatastores := make([]int, 0, len(candidates))
	insufficientCapacity := make([]string, 0)
	var candidateErrors []error

	for _, datastore := range candidates {
		attemptedDatastores = append(attemptedDatastores, datastore.ID)
		if err := validateCephFSCloneTarget(sourceDatastore, datastore); err != nil {
			continue
		}
		metadata, err := planCephFSCloneTarget(req.Name, datastore, overrideGroup)
		if err != nil {
			candidateErrors = append(candidateErrors, err)
			continue
		}

		// Admission runs before any backend access for this destination.
		if err := p.authorizeCephFSProvisioning(ctx, req.Selection, datastore, sourceDatastore); err != nil {
			var authErr *candidateAuthorizationError
			if errors.As(err, &authErr) && ctx.Err() == nil {
				p.selectionRuntime.recordResult(datastore.ID, false)
				candidateErrors = append(candidateErrors, authErr.cause)
				continue
			}
			return nil, release, err
		}
		snapshot, seed, bound := plan.forTarget(req, metadata)
		verifySource := cephFSCloneSourceVerifier(plan.source, bound)
		var reportedSnapshot string
		verify := func(status cephFSCloneStatus) error {
			if err := verifySource(status); err != nil {
				return err
			}
			if status.Source != nil {
				reportedSnapshot = status.Source.Snapshot
			}
			return nil
		}
		release = cephFSSeedRelease{target: cephFSCloneTarget{datastore: datastore, metadata: metadata}}

		// Bind an existing target before taking a seed: a retry, or a legacy
		// clone dispatched before upgrade, resumes without a new seed.
		status, exists, err := p.inspectCloneTarget(ctx, datastore, metadata, req.Secrets)
		if err != nil {
			return nil, release, err
		}

		if !exists && datastore.FreeBytes > 0 && req.SizeBytes > datastore.FreeBytes {
			p.selectionRuntime.recordResult(datastore.ID, false)
			insufficientCapacity = append(insufficientCapacity, strconv.Itoa(datastore.ID))
			continue
		}

		var outcome cephFSCloneOutcome
		var acknowledged bool
		finishAttempt := p.selectionRuntime.beginAttempt(datastore.ID)
		if !exists && seed != nil {
			plan.seed = seed
			admit := func() error {
				selection := req.Selection
				if selection.Authorize != nil && datastore.ID != seed.datastore.ID {
					selection.Authorize = func(ctx context.Context, destinationIDs ...int) error {
						return req.Selection.Authorize(ctx, append(destinationIDs, seed.datastore.ID)...)
					}
				}
				return p.authorizeCephFSProvisioning(ctx, selection, datastore, seed.datastore)
			}
			if err := p.createTemporarySeed(ctx, seed, req.Secrets, admit); err != nil {
				finishAttempt()
				return nil, release, err
			}
		}
		verifyRestoreSource := seed == nil && snapshot.hasCreationTime()
		checkSourceQuota := !exists && req.Selection.LimitBytes > 0
		if verifyRestoreSource || checkSourceQuota {
			info, err := p.readSnapshotForMutation(ctx, sourceDatastore, snapshot, req.Secrets)
			if err != nil {
				finishAttempt()
				return nil, release, fmt.Errorf("%w: cannot verify CephFS clone source snapshot: %w", ErrConflictingAttachmentEvidence, err)
			}
			if checkSourceQuota {
				if info.BytesQuota <= 0 {
					finishAttempt()
					return nil, release, fmt.Errorf("%w: CephFS clone source snapshot has no verified finite quota", ErrConflictingAttachmentEvidence)
				}
				if err := checkCephFSProvisionedCapacity(max(info.BytesQuota, req.SizeBytes), req.Selection, false); err != nil {
					finishAttempt()
					return nil, release, err
				}
			}
		}
		if exists {
			if verifyErr := verify(status); verifyErr != nil {
				finishAttempt()
				return nil, release, verifyErr
			}
			outcome, err = p.waitForBoundClone(ctx, datastore, metadata, req.Secrets, verify, seed != nil)
			if seed != nil && reportedSnapshot == seed.name {
				seed.state = cephFSSeedPreexisting
				plan.seed = seed
			}
		} else {
			if err := p.authorizeCephFSProvisioning(ctx, req.Selection, datastore, sourceDatastore); err != nil {
				finishAttempt()
				return nil, release, err
			}
			outcome, acknowledged, err = p.cloneFromSnapshot(ctx, datastore, snapshot, metadata, req.Secrets, verify, seed != nil)
		}
		finishAttempt()
		switch outcome {
		case cephFSCloneComplete, cephFSCloneTerminal:
			if seed != nil {
				release.terminal = reportedSnapshot == seed.name || (reportedSnapshot == "" && acknowledged)
				if !release.terminal {
					release.retain = fmt.Sprintf("terminal status for clone %s on datastore %d is not bound to this seed", metadata.SubvolumeName, datastore.ID)
				}
			}
		case cephFSCloneAmbiguous:
			release.retain = fmt.Sprintf("clone %s on datastore %d may still be in progress", metadata.SubvolumeName, datastore.ID)
		}
		if err == nil {
			switch {
			case !acknowledged && reportedSnapshot == "":
				err = fmt.Errorf("%w: completed CephFS clone %s has no verified source lineage", ErrConflictingAttachmentEvidence, metadata.SubvolumeName)
			case acknowledged && reportedSnapshot != "" && reportedSnapshot != snapshot.SnapshotName:
				err = fmt.Errorf("%w: CephFS clone reported a different snapshot than the acknowledged dispatch", ErrConflictingAttachmentEvidence)
			}
		}
		if err != nil {
			p.selectionRuntime.recordResult(datastore.ID, false)
			return nil, release, err
		}
		p.selectionRuntime.recordResult(datastore.ID, true)

		reused := exists || !acknowledged
		capacityBytes, err := p.readSubvolumeQuota(ctx, datastore, metadata, req.Secrets)
		if err != nil {
			return nil, release, err
		}
		growthBytes := req.SizeBytes
		expectedSnapshot := snapshot.SnapshotName
		if reused {
			growthBytes = req.Selection.RequiredBytes
			expectedSnapshot = reportedSnapshot
		}
		limit := req.Selection.LimitBytes
		if capacityBytes < growthBytes && (limit == 0 || growthBytes <= limit) {
			current, err := p.getCloneStatus(ctx, datastore, metadata, req.Secrets)
			if err != nil {
				return nil, release, fmt.Errorf("%w: cannot recheck CephFS clone target before growth: %v", ErrConflictingAttachmentEvidence, err)
			}
			if err := verifySource(current); err != nil {
				return nil, release, err
			}
			if current.State != "complete" || (current.Source != nil && expectedSnapshot != "" && current.Source.Snapshot != expectedSnapshot) {
				return nil, release, fmt.Errorf("%w: CephFS clone state or lineage changed before growth", ErrConflictingAttachmentEvidence)
			}
			if !reused || current.Source != nil {
				if err := p.authorizeCephFSProvisioning(ctx, req.Selection, datastore, sourceDatastore); err != nil {
					return nil, release, err
				}
				if err := p.resizeDynamicSubvolume(ctx, datastore, metadata, growthBytes, req.Secrets); err != nil {
					return nil, release, err
				}
				capacityBytes, err = p.readSubvolumeQuota(ctx, datastore, metadata, req.Secrets)
				if err != nil {
					return nil, release, err
				}
				if capacityBytes < growthBytes {
					return nil, release, fmt.Errorf("%w: CephFS clone quota did not reach %d bytes after growth", ErrConflictingAttachmentEvidence, growthBytes)
				}
			}
		}
		if err := checkCephFSProvisionedCapacity(capacityBytes, req.Selection, reused); err != nil {
			return nil, release, err
		}

		if err := p.verifyCephFSBacking(ctx, &req.Selection, datastore, sourceDatastore); err != nil {
			return nil, release, err
		}
		subpath, err := p.getSubvolumePath(ctx, datastore, metadata, req.Secrets)
		if err != nil {
			return nil, release, err
		}
		metadata.Subpath = cleanSharedPath(subpath)

		volumeID, err := EncodeSharedVolumeID(metadata)
		if err != nil {
			return nil, release, err
		}

		return &SharedVolumeCreateResult{
			VolumeID:              volumeID,
			CapacityBytes:         capacityBytes,
			Datastore:             datastore,
			Metadata:              metadata,
			Reused:                reused,
			FallbackUsed:          len(attemptedDatastores) > 1,
			AttemptedDatastoreIDs: append([]int(nil), attemptedDatastores...),
		}, release, nil
	}

	return nil, release, noCephFSCloneTargetError(req.Name, candidateErrors, insufficientCapacity)
}

// cephFSCloneSourceVerifier checks the source Ceph reports for a clone. Ceph
// reports it while a clone is pending or running and must name this
// request's source; a finished clone reports none.
func cephFSCloneSourceVerifier(source SharedVolumeMetadata, boundSnapshots []string) func(cephFSCloneStatus) error {
	return func(status cephFSCloneStatus) error {
		reported := status.Source
		if reported == nil {
			if status.State == "pending" || status.State == "in-progress" {
				klog.ErrorS(ErrCloneConflict, "Active CephFS clone does not report its source", "state", status.State, "expectedSnapshots", boundSnapshots)
				return fmt.Errorf("%w: active CephFS clone does not report its source", ErrCloneConflict)
			}
			// Ceph does not report the source of a finished clone.
			return nil
		}
		if strings.TrimSpace(reported.Volume) == "" || strings.TrimSpace(reported.Subvolume) == "" || strings.TrimSpace(reported.Snapshot) == "" {
			return fmt.Errorf("%w: CephFS clone reports incomplete source identity", ErrCloneConflict)
		}
		if reported.Volume == source.FSName && reported.Subvolume == source.SubvolumeName &&
			reported.Group == source.SubvolumeGroup && slices.Contains(boundSnapshots, reported.Snapshot) {
			return nil
		}
		klog.ErrorS(ErrCloneConflict, "CephFS clone target is bound to a different source",
			"expectedFS", source.FSName, "expectedGroup", source.SubvolumeGroup, "expectedSubvolume", source.SubvolumeName, "expectedSnapshots", boundSnapshots,
			"reportedFS", reported.Volume, "reportedGroup", reported.Group, "reportedSubvolume", reported.Subvolume, "reportedSnapshot", reported.Snapshot)
		return fmt.Errorf("%w: CephFS clone target reports source %s/%s/%s@%s, not this request's source", ErrCloneTargetCollision, reported.Volume, reported.Group, reported.Subvolume, reported.Snapshot)
	}
}

// inspectCloneTarget reads the target's clone status without mutating it.
func (p *CephFSVolumeProvider) inspectCloneTarget(ctx context.Context, datastore Datastore, target SharedVolumeMetadata, secrets map[string]string) (cephFSCloneStatus, bool, error) {
	status, err := p.getCloneStatus(ctx, datastore, target, secrets)
	if err != nil {
		if errors.Is(err, errCephSubvolumeNotFound) {
			return cephFSCloneStatus{}, false, nil
		}
		return cephFSCloneStatus{}, false, fmt.Errorf("failed to inspect CephFS clone target %s: %w", target.SubvolumeName, err)
	}
	return status, true, nil
}

// createTemporarySeed creates the reserved seed. Its name binds the exact
// clone identity, so an existing reserved seed belongs to an earlier attempt
// of this same clone; it is reused but released only on a clone outcome.
func (p *CephFSVolumeProvider) createTemporarySeed(ctx context.Context, seed *cephFSTemporarySeed, secrets map[string]string, admit func() error) error {
	// Distinguish a seed this attempt creates from one an earlier attempt
	// left, whose clone dispatch may still be unresolved.
	exists, err := p.seedExists(ctx, *seed, secrets)
	if err != nil {
		return err
	}
	if exists {
		seed.state = cephFSSeedPreexisting
		return nil
	}
	// Admission at the snapshot-create boundary, after every read.
	if err := admit(); err != nil {
		return err
	}
	args := []string{"fs", "subvolume", "snapshot", "create", seed.source.FSName, seed.source.SubvolumeName, seed.name}
	if seed.source.SubvolumeGroup != "" {
		args = append(args, "--group_name", seed.source.SubvolumeGroup)
	}
	output, err := p.runCephCommand(ctx, seed.datastore, secrets, args...)
	if err == nil {
		seed.state = cephFSSeedPresent
		return nil
	}
	if isCephAlreadyExistsError(err, output) {
		seed.state = cephFSSeedPreexisting
		return nil
	}
	if classifyCephCommand(ctx, err, output) != cephCommandUnknown {
		// The create never started, or Ceph answered and rejected it.
		return err
	}
	// The create was interrupted and may have landed; read back with a
	// bounded context that outlives the caller.
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cephFSSeedCleanupTimeout)
	defer cancel()
	exists, probeErr := p.seedExists(probeCtx, *seed, secrets)
	if probeErr == nil && exists {
		seed.state = cephFSSeedPresent
	} else {
		// Unreadable, or absent while the interrupted create may still land.
		seed.state = cephFSSeedUnknown
	}
	return err
}

func (p *CephFSVolumeProvider) seedExists(ctx context.Context, seed cephFSTemporarySeed, secrets map[string]string) (bool, error) {
	_, err := p.getSnapshotInfo(ctx, seed.datastore, SharedVolumeSnapshotMetadata{
		FSName:         seed.source.FSName,
		SubvolumeGroup: seed.source.SubvolumeGroup,
		SubvolumeName:  seed.source.SubvolumeName,
		SnapshotName:   seed.name,
	}, secrets)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, errCephSnapshotNotFound) {
		return false, nil
	}
	return false, err
}

// finalizeTemporarySeed removes the reserved seed once no clone of this
// request can still read it. Removal is bounded and detached from caller
// cancellation. Ceph's own pending-clone protection still applies: the
// removal fails while a clone references the seed. It returns why the seed
// remains when it does.
func (p *CephFSVolumeProvider) finalizeTemporarySeed(ctx context.Context, seed cephFSTemporarySeed, release cephFSSeedRelease, req SharedVolumeCloneRequest) error {
	switch seed.state {
	case cephFSSeedUntouched:
		return nil
	case cephFSSeedUnknown:
		return fmt.Errorf("temporary CephFS seed %s on subvolume %s may exist: its creation outcome is unknown", seed.name, seed.source.SubvolumeName)
	}
	if release.retain != "" {
		return fmt.Errorf("temporary CephFS seed %s on subvolume %s retained: %s", seed.name, seed.source.SubvolumeName, release.retain)
	}
	if seed.state == cephFSSeedPreexisting && !release.terminal {
		// An earlier attempt's dispatch may still land; target absence alone
		// does not prove the seed unused.
		return fmt.Errorf("temporary CephFS seed %s on subvolume %s retained: it predates this attempt and no clone outcome was observed", seed.name, seed.source.SubvolumeName)
	}
	if !release.terminal {
		// No clone outcome was observed; release only when the target has
		// no clone that could still read the seed.
		if p.probeCloneOutcome(ctx, release.target.datastore, release.target.metadata, req.Secrets, nil, false) != cephFSCloneNotStarted {
			return fmt.Errorf("temporary CephFS seed %s on subvolume %s retained: clone %s state is unresolved", seed.name, seed.source.SubvolumeName, release.target.metadata.SubvolumeName)
		}
	}

	args := []string{"fs", "subvolume", "snapshot", "rm", seed.source.FSName, seed.source.SubvolumeName, seed.name}
	if seed.source.SubvolumeGroup != "" {
		args = append(args, "--group_name", seed.source.SubvolumeGroup)
	}
	args = append(args, "--force")

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cephFSSeedCleanupTimeout)
	defer cancel()
	if err := p.authorizeCephFSWrite(cleanupCtx, req.Selection.Authorize, seed.datastore, release.target.datastore); err != nil {
		return fmt.Errorf("temporary CephFS seed %s on subvolume %s retained: source datastore %d cleanup denied: %w", seed.name, seed.source.SubvolumeName, seed.datastore.ID, err)
	}
	if _, err := p.runCephCommand(cleanupCtx, seed.datastore, req.Secrets, args...); err != nil {
		return fmt.Errorf("temporary CephFS seed %s on subvolume %s cleanup failed: %w", seed.name, seed.source.SubvolumeName, err)
	}
	return nil
}

// cloneFromSnapshot starts the clone and waits for it. When probe is set (a
// seed is at stake) an interrupted request or wait is read back with a
// bounded context.
func (p *CephFSVolumeProvider) cloneFromSnapshot(ctx context.Context, datastore Datastore, source SharedVolumeSnapshotMetadata, target SharedVolumeMetadata, secrets map[string]string, verify func(cephFSCloneStatus) error, probe bool) (cephFSCloneOutcome, bool, error) {
	args := []string{"fs", "subvolume", "snapshot", "clone", source.FSName, source.SubvolumeName, source.SnapshotName, target.SubvolumeName}
	if source.SubvolumeGroup != "" {
		args = append(args, "--group_name", source.SubvolumeGroup)
	}
	if target.SubvolumeGroup != "" {
		args = append(args, "--target_group_name", target.SubvolumeGroup)
	}

	output, err := p.runCephCommand(ctx, datastore, secrets, args...)
	if err != nil && !isCephAlreadyExistsError(err, output) {
		outcome := classifyCephCommand(ctx, err, output)
		if outcome == cephCommandNotDispatched {
			return cephFSCloneNotStarted, false, err
		}
		if !probe {
			return cephFSCloneAmbiguous, false, err
		}
		// A request whose reply was lost may still be processed after an
		// absent readback, so absence only proves nothing started when Ceph
		// itself answered and rejected the request.
		return p.probeCloneOutcome(ctx, datastore, target, secrets, verify, outcome == cephCommandUnknown), false, err
	}

	outcome, waitErr := p.waitForBoundClone(ctx, datastore, target, secrets, verify, probe)
	return outcome, err == nil, waitErr
}

// waitForBoundClone waits for the target clone, reading back an interrupted
// wait when a seed is at stake: the clone may have finished meanwhile.
func (p *CephFSVolumeProvider) waitForBoundClone(ctx context.Context, datastore Datastore, target SharedVolumeMetadata, secrets map[string]string, verify func(cephFSCloneStatus) error, probe bool) (cephFSCloneOutcome, error) {
	outcome, err := p.waitForCloneCompletion(ctx, datastore, target, secrets, verify)
	if probe && outcome == cephFSCloneAmbiguous && cephCommandInterrupted(ctx, err) {
		outcome = p.probeCloneOutcome(ctx, datastore, target, secrets, verify, true)
	}
	return outcome, err
}

// probeCloneOutcome classifies a clone whose request or wait was cut short.
func (p *CephFSVolumeProvider) probeCloneOutcome(ctx context.Context, datastore Datastore, target SharedVolumeMetadata, secrets map[string]string, verify func(cephFSCloneStatus) error, interrupted bool) cephFSCloneOutcome {
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cephFSSeedCleanupTimeout)
	defer cancel()
	status, err := p.getCloneStatus(probeCtx, datastore, target, secrets)
	if err != nil {
		if !interrupted && errors.Is(err, errCephSubvolumeNotFound) {
			return cephFSCloneNotStarted
		}
		return cephFSCloneAmbiguous
	}
	if verify != nil && verify(status) != nil {
		return cephFSCloneAmbiguous
	}
	switch status.State {
	case "complete":
		return cephFSCloneComplete
	case "failed", "canceled", "cancelled":
		return cephFSCloneTerminal
	default:
		return cephFSCloneAmbiguous
	}
}

func (p *CephFSVolumeProvider) waitForCloneCompletion(ctx context.Context, datastore Datastore, metadata SharedVolumeMetadata, secrets map[string]string, verify func(cephFSCloneStatus) error) (cephFSCloneOutcome, error) {
	deadline := time.Now().Add(cephFSCloneTimeout)
	for {
		status, err := p.getCloneStatus(ctx, datastore, metadata, secrets)
		if err != nil {
			return cephFSCloneAmbiguous, err
		}
		if verify != nil {
			if err := verify(status); err != nil {
				return cephFSCloneAmbiguous, err
			}
		}

		switch status.State {
		case "complete":
			return cephFSCloneComplete, nil
		case "pending", "in-progress":
		case "failed", "canceled", "cancelled":
			return cephFSCloneTerminal, &datastoreConfigError{message: fmt.Sprintf("CephFS clone for subvolume %s failed: %s", metadata.SubvolumeName, status.Error())}
		default:
			return cephFSCloneAmbiguous, &datastoreConfigError{message: fmt.Sprintf("CephFS clone for subvolume %s entered unexpected state %q", metadata.SubvolumeName, status.State)}
		}

		if time.Now().After(deadline) {
			return cephFSCloneAmbiguous, &datastoreConfigError{message: fmt.Sprintf("timed out waiting for CephFS clone %s to become ready", metadata.SubvolumeName)}
		}

		select {
		case <-ctx.Done():
			return cephFSCloneAmbiguous, ctx.Err()
		case <-time.After(cephFSClonePollInterval):
		}
	}
}
