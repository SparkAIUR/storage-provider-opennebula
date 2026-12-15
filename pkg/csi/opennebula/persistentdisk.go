/*
Copyright 2025, OpenNebula Project, OpenNebula Systems.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package opennebula

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"github.com/OpenNebula/one/src/oca/go/src/goca"
	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	img "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/image"
	"github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	ownerTag           = "OWNER"
	validationClaimTag = "CSI_VALIDATION_CLAIM_UID"

	ValidationImageIDAttribute = "storage-provider.opennebula.sparkaiur.io/validation-image-id"
	sizeConversion             = 1024 * 1024
	fsTypeTag                  = "FS"
	volumeUsedTimeout          = 30 * time.Second
	hotplugPollInterval        = time.Second
)

type PersistentDiskVolumeProvider struct {
	ctrl             *goca.Controller
	bridgeIdentities CephBridgeIdentities
	hotplugPolicy    HotplugTimeoutPolicy
	hotplugPollWait  time.Duration
	selectionRuntime *datastoreSelectionRuntime
	diskBusPolicy    DiskBusPolicy
}

// SetDiskBusPolicy configures default devPrefix, q35 SATA-fallback checks,
// and opt-in vd->sd migration overrides on the volume provider.
func (p *PersistentDiskVolumeProvider) SetDiskBusPolicy(policy DiskBusPolicy) {
	if p == nil {
		return
	}
	policy.DefaultDevPrefix = strings.TrimSpace(policy.DefaultDevPrefix)
	policy.Q35SCSIGuardMode = NormalizeQ35SCSIGuardMode(policy.Q35SCSIGuardMode)
	p.diskBusPolicy = policy
}

// DiskBusPolicy returns the active disk bus policy for the provider.
func (p *PersistentDiskVolumeProvider) DiskBusPolicy() DiskBusPolicy {
	if p == nil {
		return DiskBusPolicy{Q35SCSIGuardMode: Q35SCSIGuardModeWarn}
	}
	policy := p.diskBusPolicy
	policy.Q35SCSIGuardMode = NormalizeQ35SCSIGuardMode(policy.Q35SCSIGuardMode)
	return policy
}

func NewPersistentDiskVolumeProvider(client *OpenNebulaClient, policy HotplugTimeoutPolicy, identities CephBridgeIdentities) (*PersistentDiskVolumeProvider, error) {
	if client == nil {
		return nil, fmt.Errorf("client reference is nil")
	}
	if policy.BaseTimeout <= 0 {
		policy.BaseTimeout = 60 * time.Second
	}
	if policy.MaxTimeout <= 0 || policy.MaxTimeout < policy.BaseTimeout {
		policy.MaxTimeout = policy.BaseTimeout
	}
	if policy.PollInterval <= 0 {
		policy.PollInterval = hotplugPollInterval
	}
	return &PersistentDiskVolumeProvider{
		ctrl:             goca.NewController(client.Client),
		bridgeIdentities: identities,
		hotplugPolicy:    policy,
		hotplugPollWait:  policy.PollInterval,
		selectionRuntime: newDatastoreSelectionRuntime(),
	}, nil
}

func causeMessage(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

type expectedImageIdentity struct{}

type expectedDeletionVMIdentity struct{}

type volumeDeletionAuthorization struct{}

type deletionAdmission struct {
	prepare func(context.Context, int) error
	verify  func(context.Context, int, bool) error
}

func WithVolumeDeletionAuthorization(ctx context.Context, prepare func(context.Context, int) error, verify func(context.Context, int, bool) error) context.Context {
	return context.WithValue(ctx, volumeDeletionAuthorization{}, deletionAdmission{prepare: prepare, verify: verify})
}

func WithExpectedDeletionVMID(ctx context.Context, vmID int) context.Context {
	return context.WithValue(ctx, expectedDeletionVMIdentity{}, vmID)
}

func WithExpectedImageID(ctx context.Context, id int) context.Context {
	return context.WithValue(ctx, expectedImageIdentity{}, id)
}
func IsAuthoritativeVolumeAbsence(err error) bool {
	var response *gocaerrors.ResponseError
	return errors.As(err, &response) && response.Code == gocaerrors.OneNoExistsError
}

var ErrCloneCapacity = errors.New("unsupported clone capacity")
var ErrCloneConflict = errors.New("incompatible or uncertain clone target")
var ErrCloneTargetCollision = fmt.Errorf("%w: target bound to a different source", ErrCloneConflict)

// These errors mean absence observed through a successful provider response, never transport failure.
var ErrVolumeNotFound = errors.New("volume not found")
var ErrAttachmentNotFound = errors.New("volume attachment not found")
var errAttachmentOwnershipLag = errors.New("attachment ownership has not converged")
var ErrConflictingAttachmentEvidence = errors.New("attachment evidence is contradictory or malformed")

func (p *PersistentDiskVolumeProvider) readImagePool(ctx context.Context) (string, error) {
	response, err := p.ctrl.Client.ImagePoolInfo(ctx, parameters.PoolWhoAll, -1, -1)
	CloseClientErrorResponse(err)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if err != nil {
		return "", err
	}
	return string(response.Body()), nil
}

func (p *PersistentDiskVolumeProvider) findPinnedImageInPool(ctx context.Context, name string, imageID int) (string, error) {
	body, err := p.readImagePool(ctx)
	if err != nil {
		return "", err
	}
	var pool struct {
		XMLName xml.Name                 `xml:"IMAGE_POOL"`
		Images  []pinnedImageIdentityXML `xml:"IMAGE"`
	}
	if err := xml.NewDecoder(strings.NewReader(body)).Decode(&pool); err != nil {
		return "", err
	}
	var found *pinnedImageIdentityXML
	for _, row := range pool.Images {
		claimsID := false
		if len(row.IDs) == 0 || len(row.Names) == 0 || slices.ContainsFunc(row.Names, func(raw string) bool {
			return strings.TrimSpace(raw) == ""
		}) {
			return "", fmt.Errorf("%w: image pool row lacks identity evidence", ErrConflictingAttachmentEvidence)
		}
		for _, raw := range row.IDs {
			id, err := strconv.Atoi(strings.TrimSpace(raw))
			if err != nil || id < 0 {
				return "", fmt.Errorf("%w: image pool row lacks valid ID evidence", ErrConflictingAttachmentEvidence)
			}
			claimsID = claimsID || id == imageID
		}
		if !claimsID && !slices.Contains(row.Names, name) {
			continue
		}
		id, valid := row.imageID()
		if found != nil || !valid || id != imageID || len(row.Names) != 1 || row.Names[0] != name {
			return "", fmt.Errorf("%w: image handle or pinned ID is ambiguous in the provider pool", ErrConflictingAttachmentEvidence)
		}
		found = &row
	}
	if found == nil {
		return "", nil
	}
	content := body[found.start:found.end]
	return "<IMAGE>" + content[:strings.LastIndexByte(content, '<')] + "</IMAGE>", nil
}

func (p *PersistentDiskVolumeProvider) lookupImageID(ctx context.Context, name string) (int, error) {
	body, err := p.readImagePool(ctx)
	if err != nil {
		return -1, err
	}
	var pool struct {
		XMLName xml.Name           `xml:"IMAGE_POOL"`
		Images  []imageIdentityXML `xml:"IMAGE"`
	}
	if err := xml.NewDecoder(strings.NewReader(body)).Decode(&pool); err != nil {
		return -1, err
	}
	found := -1
	for _, v := range pool.Images {
		if slices.Contains(v.Names, name) {
			id, valid := v.imageID()
			if !valid || len(v.Names) != 1 {
				return -1, fmt.Errorf("invalid image identity for volume handle")
			}
			if found != -1 {
				return -1, fmt.Errorf("duplicate image name %q", name)
			}
			found = id
		}
	}
	if found < 0 {
		return -1, fmt.Errorf("%w: %s", ErrVolumeNotFound, name)
	}
	return found, nil
}

type imageIdentityXML struct {
	IDs   []string `xml:"ID"`
	Names []string `xml:"NAME"`
}

type pinnedImageIdentityXML struct {
	imageIdentityXML
	start, end int64
}

func (row *pinnedImageIdentityXML) UnmarshalXML(decoder *xml.Decoder, element xml.StartElement) error {
	row.start = decoder.InputOffset()
	if err := decoder.DecodeElement(&row.imageIdentityXML, &element); err != nil {
		return err
	}
	row.end = decoder.InputOffset()
	return nil
}

func (info imageIdentityXML) imageID() (int, bool) {
	if len(info.IDs) != 1 {
		return 0, false
	}
	id, err := strconv.Atoi(strings.TrimSpace(info.IDs[0]))
	return id, err == nil && id >= 0
}

type imageAuthorityField struct {
	XMLName  xml.Name
	Value    string                `xml:",chardata"`
	Children []imageAuthorityField `xml:",any"`
}

func validateImageAuthorityXML(data []byte, required ...string) error {
	var image struct {
		XMLName   xml.Name              `xml:"IMAGE"`
		Fields    []imageAuthorityField `xml:",any"`
		Templates []struct {
			Fields []imageAuthorityField `xml:",any"`
		} `xml:"TEMPLATE"`
	}
	if err := xml.Unmarshal(data, &image); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, field := range image.Fields {
		key := field.XMLName.Local
		switch key {
		case "ID", "NAME", "PERSISTENT", "SIZE", "FS":
		case "STATE", "RUNNING_VMS", "CLONING_OPS", "DATASTORE_ID", "VMS", "SOURCE", "SNAPSHOTS":
		default:
			continue
		}
		if seen[key] {
			return fmt.Errorf("%w: repeated image field %s", ErrConflictingAttachmentEvidence, key)
		}
		if key == "FS" || key == "DATASTORE_ID" || slices.Contains(required, key) || (key == "PERSISTENT" && slices.Contains(required, "SIZE")) {
			invalid := func() error {
				return fmt.Errorf("%w: required image field %s is invalid", ErrConflictingAttachmentEvidence, key)
			}
			switch key {
			case "VMS":
				if strings.TrimSpace(field.Value) != "" {
					return invalid()
				}
				for _, child := range field.Children {
					id, err := strconv.Atoi(strings.TrimSpace(child.Value))
					if child.XMLName.Local != "ID" || len(child.Children) != 0 || err != nil || id < 0 {
						return invalid()
					}
				}
			case "NAME", "FS":
				if field.XMLName.Space != "" || len(field.Children) != 0 || strings.TrimSpace(field.Value) == "" {
					return invalid()
				}
			default:
				value, err := strconv.Atoi(strings.TrimSpace(field.Value))
				if len(field.Children) != 0 || err != nil || value < 0 || (key == "PERSISTENT" && value > 1) {
					return invalid()
				}
			}
		}
		seen[key] = true
	}
	if len(image.Templates) > 1 {
		return fmt.Errorf("%w: repeated image field TEMPLATE", ErrConflictingAttachmentEvidence)
	}
	for _, template := range image.Templates {
		for _, field := range template.Fields {
			key := field.XMLName.Local
			identityField := (key == validationClaimTag || key == ownerTag || key == imageSelfTag || key == cloneParentTag) && slices.Contains(required, key)
			if key != requestedSizeTag && key != "FORCE_DELETE" && !identityField {
				continue
			}
			if slices.Contains(required, key) && len(field.Children) != 0 {
				return fmt.Errorf("%w: required image template field %s is invalid", ErrConflictingAttachmentEvidence, key)
			}
			if seen[key] {
				return fmt.Errorf("%w: repeated image template field %s", ErrConflictingAttachmentEvidence, key)
			}
			if key == requestedSizeTag && slices.Contains(required, "SIZE") {
				value, err := strconv.ParseInt(field.Value, 10, 64)
				if len(field.Children) != 0 || err != nil || value <= 0 {
					return fmt.Errorf("%w: invalid image template capacity", ErrConflictingAttachmentEvidence)
				}
			}
			seen[key] = true
		}
	}
	for _, field := range required {
		if !seen[field] {
			return fmt.Errorf("%w: required image field %s is missing", ErrConflictingAttachmentEvidence, field)
		}
	}
	return nil
}

func (p *PersistentDiskVolumeProvider) readImageInfo(ctx context.Context, imageID int) (*img.Image, error) {
	return p.readScopedImageInfo(ctx, imageID)
}

func (p *PersistentDiskVolumeProvider) readAttachmentImageInfo(ctx context.Context, imageID int, required ...string) (*img.Image, error) {
	info, err := p.readScopedImageInfo(ctx, imageID, append(required, "STATE", "RUNNING_VMS", "VMS", "CLONING_OPS")...)
	if err != nil {
		return nil, err
	}
	return validateAttachmentImage(info)
}

func validateAttachmentImage(info *img.Image) (*img.Image, error) {
	if _, err := info.State(); err != nil {
		return nil, fmt.Errorf("%w: image state is unknown", ErrConflictingAttachmentEvidence)
	}
	if info.CloningOps != 0 || info.RunningVMs != len(info.VMs.ID) {
		return nil, fmt.Errorf("%w: image ownership is inconsistent or unstable", ErrConflictingAttachmentEvidence)
	}
	owners := make(map[int]bool, len(info.VMs.ID))
	for _, id := range info.VMs.ID {
		if owners[id] {
			return nil, fmt.Errorf("%w: image owner is repeated", ErrConflictingAttachmentEvidence)
		}
		owners[id] = true
	}
	return info, verifyImageOwnershipState(img.State(info.StateRaw), info.RunningVMs)
}

func (p *PersistentDiskVolumeProvider) readScopedImageInfo(ctx context.Context, imageID int, required ...string) (*img.Image, error) {
	response, err := p.ctrl.Client.ImageInfo(ctx, imageID, true)
	CloseClientErrorResponse(err)
	if err != nil {
		return nil, err
	}
	return decodeScopedImageInfo([]byte(response.Body()), required...)
}

func decodeScopedImageInfo(data []byte, required ...string) (*img.Image, error) {
	if err := validateImageAuthorityXML(data, required...); err != nil {
		if len(required) != 0 && !errors.Is(err, ErrConflictingAttachmentEvidence) {
			return nil, fmt.Errorf("%w: malformed image authority XML: %v", ErrConflictingAttachmentEvidence, err)
		}
		return nil, err
	}
	var info struct {
		img.Image
		IDs []string `xml:"ID"`
	}
	if err := xml.Unmarshal(data, &info); err != nil {
		if len(required) != 0 {
			return nil, fmt.Errorf("%w: malformed image authority XML: %v", ErrConflictingAttachmentEvidence, err)
		}
		return nil, err
	}
	id, valid := (imageIdentityXML{IDs: info.IDs}).imageID()
	if !valid {
		id = -1
	}
	info.ID = id
	return &info.Image, nil
}

func (p *PersistentDiskVolumeProvider) verifyPinnedVolumeHandle(ctx context.Context, volume string) error {
	id, pinned := ctx.Value(expectedImageIdentity{}).(int)
	if !pinned {
		return nil
	}
	row, err := p.findPinnedImageInPool(ctx, volume, id)
	if err != nil {
		return fmt.Errorf("%w: cannot verify validation image %d in the provider pool: %w", ErrConflictingAttachmentEvidence, id, err)
	}
	if row == "" {
		return fmt.Errorf("%w: validation image %d is absent from the provider pool", ErrConflictingAttachmentEvidence, id)
	}
	return nil
}

func openNebulaLookupNotFound(err error) bool {
	var response *gocaerrors.ResponseError
	return errors.Is(err, ErrVolumeNotFound) || errors.Is(err, ErrAttachmentNotFound) || (errors.As(err, &response) && response.Code == gocaerrors.OneNoExistsError)
}

func isInsufficientCapacityError(err error) bool {
	if err == nil {
		return false
	}

	message := strings.ToLower(err.Error())
	fragments := []string{
		"not enough space",
		"not enough free space",
		"insufficient space",
		"insufficient capacity",
		"no space left",
		"not enough capacity",
	}

	for _, fragment := range fragments {
		if strings.Contains(message, fragment) {
			return true
		}
	}

	return false
}

func isHotplugStateError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "wrong state hotplug")
}

var errDetachVMHotplugBusy = errors.New("VM is busy in non-resize HOTPLUG state")

func isDefinitiveHotplugRefusal(err error) bool {
	var refusal *gocaerrors.ResponseError
	return errors.As(err, &refusal) && refusal.Code == gocaerrors.OneActionError && isHotplugStateError(refusal)
}

func isDetachHotplugDeferral(err error) bool {
	return errors.Is(err, errDetachVMHotplugBusy) || isDefinitiveHotplugRefusal(err)
}

func (p *PersistentDiskVolumeProvider) VolumeReadyWithTimeout(ctx context.Context, volumeID int) (bool, error) {
	err := p.waitForResourceStatusContext(ctx, volumeID, volumeUsedTimeout, p.volumeReadyContext)
	if err != nil {
		return false, fmt.Errorf("failed to wait for volume ready: %w", err)
	}
	return p.volumeReadyContext(ctx, volumeID)
}

func (p *PersistentDiskVolumeProvider) HotplugPolicy() HotplugTimeoutPolicy {
	return p.hotplugPolicy
}

func (p *PersistentDiskVolumeProvider) ComputeHotplugTimeout(sizeBytes int64) time.Duration {
	timeout := p.hotplugPolicy.BaseTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	if sizeBytes > 0 && p.hotplugPolicy.Per100GiB > 0 {
		sizeGi := int64(math.Ceil(float64(sizeBytes) / float64(sizeConversion*1024)))
		increments := int64(math.Ceil(float64(sizeGi) / 100.0))
		if increments < 1 {
			increments = 1
		}
		timeout += time.Duration(increments) * p.hotplugPolicy.Per100GiB
	}

	if p.hotplugPolicy.MaxTimeout > 0 && timeout > p.hotplugPolicy.MaxTimeout {
		timeout = p.hotplugPolicy.MaxTimeout
	}
	if timeout < p.hotplugPolicy.BaseTimeout {
		timeout = p.hotplugPolicy.BaseTimeout
	}

	return timeout
}

func (p *PersistentDiskVolumeProvider) ResolveVolumeSizeBytes(ctx context.Context, volume string) (int64, error) {
	volumeID, sizeBytes, err := p.VolumeExists(ctx, volume)
	if err != nil {
		return 0, err
	}
	if volumeID == -1 {
		return 0, fmt.Errorf("volume %s not found", volume)
	}
	if sizeBytes > 0 {
		return int64(sizeBytes), nil
	}
	return 0, fmt.Errorf("volume %s size is unavailable", volume)
}

func (p *PersistentDiskVolumeProvider) NodeExists(ctx context.Context, node string) (int, error) {
	vmID, _, err := ResolveNodeVMID(ctx, p.ctrl, node)
	if err != nil {
		return -1, fmt.Errorf("Failed to fetch VM: %w", err)
	}

	return vmID, nil
}

func (p *PersistentDiskVolumeProvider) NodeReady(ctx context.Context, node string) (bool, error) {
	nodeID, vmName, _, err := resolveNodeVM(ctx, p.ctrl, node)
	if err != nil {
		return false, err
	}
	return p.nodeReadyContext(ctx, nodeID, vmName)
}

func imageTemplateErrorDetail(image *img.Image, state img.State) string {
	if image != nil {
		if msg, err := image.Template.GetStr("ERROR"); err == nil && strings.TrimSpace(msg) != "" {
			return strings.TrimSpace(msg)
		}
	}
	return state.String()
}

func (p *PersistentDiskVolumeProvider) volumeReadyContext(ctx context.Context, volumeID int) (bool, error) {
	image, err := p.ctrl.Image(volumeID).InfoContext(ctx, true)
	CloseClientErrorResponse(err)
	if err != nil {
		return false, fmt.Errorf("failed to get Disk info: %w", err)
	}

	state, err := image.State()
	if err != nil {
		return false, fmt.Errorf("failed to get Disk state: %w", err)
	}
	if state == img.Error || state == img.Disabled {
		return false, fmt.Errorf("image %d entered %s state: %s", volumeID, state, imageTemplateErrorDetail(image, state))
	}

	return state == img.Ready, nil
}

func (p *PersistentDiskVolumeProvider) volumeDeleted(volumeID int) (bool, error) {
	return p.volumeDeletedContext(context.Background(), volumeID)
}
func (p *PersistentDiskVolumeProvider) volumeDeletedContext(ctx context.Context, volumeID int) (bool, error) {
	info, err := p.readScopedImageInfo(ctx, volumeID, "STATE")
	if err != nil {
		if openNebulaLookupNotFound(err) {
			return true, nil
		}
		return false, err
	}
	if info.ID != volumeID {
		return false, fmt.Errorf("image identity is unverified during deletion readback")
	}
	state, err := info.State()
	if err != nil {
		return false, err
	}
	if state == img.Error {
		return false, fmt.Errorf("backend deletion failed for image %d: %s", volumeID, imageTemplateErrorDetail(info, state))
	}
	return false, nil
}

func (p *PersistentDiskVolumeProvider) nodeReadyContext(ctx context.Context, nodeID int, vmName string) (bool, error) {
	vmInfo, err := p.readVMInfo(ctx, nodeID, vmState)
	if err != nil {
		return false, fmt.Errorf("failed to get VM info: %w", err)
	}
	if err := verifyVMName(vmInfo, vmName); err != nil {
		return false, err
	}
	_, vmLCMState, err := vmInfo.State()
	if err != nil {
		return false, fmt.Errorf("failed to get VM state: %w", err)
	}

	return vmLCMState == vm.Running, nil
}

func (p *PersistentDiskVolumeProvider) waitForResourceStatusContext(parent context.Context, volumeID int, timeout time.Duration, check func(context.Context, int) (bool, error)) error {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	interval := p.hotplugPollWait
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ready, err := check(ctx, volumeID)
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func idleImageState(state img.State) bool {
	return state == img.Ready || state == img.Error
}

func usedImageState(state img.State) bool {
	return state == img.Used || state == img.UsedPers
}
