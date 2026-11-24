package opennebula

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
)

const mib = 1024 * 1024

type DatastoreSelectionPolicy string

const (
	DatastoreSelectionPolicyLeastUsed DatastoreSelectionPolicy = "least-used"
	DatastoreSelectionPolicyOrdered   DatastoreSelectionPolicy = "ordered"
	DatastoreSelectionPolicyAutopilot DatastoreSelectionPolicy = "autopilot"
)

type DatastoreSelectionConfig struct {
	Authorize                func(context.Context, int) error
	CloneRequiredBytes       int64
	CloneLimitBytes          int64
	Identifiers              []string
	Policy                   DatastoreSelectionPolicy
	AllowedTypes             []string
	RequiredSystemDatastores []int
}

type Datastore struct {
	ID                         int
	Name                       string
	Category                   string
	Type                       string
	Backend                    string
	DSMad                      string
	TMMad                      string
	DiskType                   string
	FreeBytes                  int64
	TotalBytes                 int64
	Enabled                    bool
	CompatibleSystemDatastores []int
	Ceph                       *CephDatastoreAttributes
	CephFS                     *CephFSDatastoreAttributes
}

type VolumeCreateResult struct {
	Datastore             Datastore
	CapacityBytes         int64
	FallbackUsed          bool
	AttemptedDatastoreIDs []int
}

type DatastoreSelector interface {
	Sort([]Datastore) []Datastore
}

type datastoreConfigError struct {
	message string
}

func (e *datastoreConfigError) Error() string {
	return e.message
}

type datastoreCapacityError struct {
	message string
}

func (e *datastoreCapacityError) Error() string {
	return e.message
}

type datastoreTopologyError struct {
	message string
}

func (e *datastoreTopologyError) Error() string {
	return e.message
}

func IsDatastoreConfigError(err error) bool {
	var target *datastoreConfigError
	return errors.As(err, &target)
}

func IsDatastoreCapacityError(err error) bool {
	var target *datastoreCapacityError
	return errors.As(err, &target)
}

func IsDatastoreTopologyError(err error) bool {
	var target *datastoreTopologyError
	return errors.As(err, &target)
}

func NewDatastoreConfigError(message string) error {
	return &datastoreConfigError{message: message}
}

func NewDatastoreCapacityError(message string) error {
	return &datastoreCapacityError{message: message}
}

func NormalizeDatastoreSelectionPolicy(policy string) DatastoreSelectionPolicy {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "", string(DatastoreSelectionPolicyLeastUsed):
		return DatastoreSelectionPolicyLeastUsed
	case string(DatastoreSelectionPolicyOrdered):
		return DatastoreSelectionPolicyOrdered
	case string(DatastoreSelectionPolicyAutopilot):
		return DatastoreSelectionPolicyAutopilot
	default:
		return DatastoreSelectionPolicy(strings.ToLower(strings.TrimSpace(policy)))
	}
}

func NewDatastoreSelector(policy DatastoreSelectionPolicy) (DatastoreSelector, error) {
	switch NormalizeDatastoreSelectionPolicy(string(policy)) {
	case DatastoreSelectionPolicyLeastUsed:
		return leastUsedDatastoreSelector{}, nil
	case DatastoreSelectionPolicyOrdered:
		return orderedDatastoreSelector{}, nil
	case DatastoreSelectionPolicyAutopilot:
		return autopilotDatastoreSelector{}, nil
	default:
		return nil, &datastoreConfigError{message: fmt.Sprintf("unsupported datastore selection policy %q", policy)}
	}
}

// ResolveDatastores resolves configured identifiers for read-only callers
// (capacity, preflight, recovery) with the established semantics.
func ResolveDatastores(pool []datastoreSchema.Datastore, selection DatastoreSelectionConfig) ([]Datastore, error) {
	return resolveDatastores(pool, selection, nil)
}

// resolveDatastores additionally refuses, when strict (provisioning and
// cloning), a requested datastore whose ID or "default" alias matches more
// than one pool row.
func resolveDatastores(pool []datastoreSchema.Datastore, selection DatastoreSelectionConfig, authority []datastoreAuthorityXML) ([]Datastore, error) {
	strict := authority != nil
	if len(selection.Identifiers) == 0 {
		return nil, &datastoreConfigError{message: "no datastores configured for provisioning"}
	}

	allowedTypes := normalizeAllowedDatastoreTypes(selection.AllowedTypes)
	poolByID := make(map[int]datastoreSchema.Datastore, len(pool))
	duplicateIDs := make(map[int]struct{})
	var defaultDatastore *datastoreSchema.Datastore
	defaultCount := 0
	for _, candidate := range pool {
		if _, ok := poolByID[candidate.ID]; ok {
			duplicateIDs[candidate.ID] = struct{}{}
		}
		poolByID[candidate.ID] = candidate
		if candidate.Name == "default" {
			candidateCopy := candidate
			defaultDatastore = &candidateCopy
			defaultCount++
		}
	}

	resolved := make([]Datastore, 0, len(selection.Identifiers))
	seen := make(map[int]struct{}, len(selection.Identifiers))
	topologyFiltered := make([]int, 0)
	for _, identifier := range selection.Identifiers {
		if strict && defaultCount > 1 && strings.EqualFold(strings.TrimSpace(identifier), "default") {
			return nil, fmt.Errorf("%w: default datastore alias matches %d datastores", ErrConflictingAttachmentEvidence, defaultCount)
		}
		candidate, err := resolveDatastoreIdentifier(identifier, poolByID, defaultDatastore)
		if err != nil {
			return nil, err
		}
		// Refuse ambiguous provider identity instead of letting the first or
		// last pool row decide which datastore record is authoritative.
		if _, duplicated := duplicateIDs[candidate.ID]; strict && duplicated {
			return nil, fmt.Errorf("%w: datastore %d identity is unverified", ErrConflictingAttachmentEvidence, candidate.ID)
		}

		normalized := datastoreFromSchema(candidate)
		if !normalized.Enabled {
			return nil, &datastoreConfigError{message: fmt.Sprintf("datastore %q is not enabled", identifier)}
		}

		if err := validateProvisioningDatastoreCategory(candidate); err != nil {
			return nil, err
		}

		if _, ok := allowedTypes[normalized.Type]; !ok {
			return nil, &datastoreConfigError{
				message: fmt.Sprintf("datastore %d resolved as type %q, which is not allowed", normalized.ID, normalized.Type),
			}
		}

		profile, err := GetDatastoreBackendProfile(normalized.Type)
		if err != nil {
			return nil, err
		}
		if err := profile.ValidateDatastore(candidate); err != nil {
			return nil, err
		}
		normalized.Backend = profile.Type
		if strict && profile.Type != datastoreTypeCephFS && len(selection.RequiredSystemDatastores) != 0 {
			declared := compatibleSystemDatastores(candidate)
			for _, id := range selection.RequiredSystemDatastores {
				if _, exists := poolByID[id]; !exists || !slices.Contains(declared, id) {
					continue
				}
				system, err := selectDatastoreAuthority(authority, id)
				if err != nil {
					return nil, err
				}
				if normalizeDatastoreCategory(system) != string(datastoreSchema.System) {
					return nil, fmt.Errorf("%w: datastore %d does not identify a system datastore", ErrConflictingAttachmentEvidence, id)
				}
			}
		}
		normalized.CompatibleSystemDatastores = EffectiveCompatibleSystemDatastores(candidate, pool)

		if _, ok := seen[normalized.ID]; ok {
			continue
		}
		if !datastoreSatisfiesRequiredSystemDatastores(normalized, selection.RequiredSystemDatastores) {
			topologyFiltered = append(topologyFiltered, normalized.ID)
			continue
		}
		seen[normalized.ID] = struct{}{}
		resolved = append(resolved, normalized)
	}

	if len(resolved) == 0 {
		if len(topologyFiltered) > 0 {
			return nil, &datastoreTopologyError{message: fmt.Sprintf("no configured datastores are compatible with required system datastores %v; filtered datastores: %v", selection.RequiredSystemDatastores, topologyFiltered)}
		}
		return nil, &datastoreConfigError{message: "no eligible datastores found for provisioning"}
	}

	return resolved, nil
}

func datastoreSatisfiesRequiredSystemDatastores(datastore Datastore, required []int) bool {
	if len(required) == 0 {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(datastore.Backend), datastoreTypeCephFS) {
		return true
	}
	if len(datastore.CompatibleSystemDatastores) == 0 {
		return false
	}
	allowed := make(map[int]struct{}, len(datastore.CompatibleSystemDatastores))
	for _, id := range datastore.CompatibleSystemDatastores {
		allowed[id] = struct{}{}
	}
	for _, id := range required {
		if _, ok := allowed[id]; ok {
			return true
		}
	}
	return false
}

func OrderDatastores(candidates []Datastore, policy DatastoreSelectionPolicy) ([]Datastore, error) {
	selector, err := NewDatastoreSelector(policy)
	if err != nil {
		return nil, err
	}

	return selector.Sort(candidates), nil
}

func SumDatastoreCapacity(candidates []Datastore) int64 {
	var total int64
	for _, candidate := range candidates {
		total += candidate.FreeBytes
	}

	return total
}

func normalizeAllowedDatastoreTypes(values []string) map[string]struct{} {
	if len(values) == 0 {
		values = []string{"local"}
	}

	normalized := make(map[string]struct{}, len(values))
	for _, value := range values {
		normalized[normalizeAllowedDatastoreType(value)] = struct{}{}
	}

	return normalized
}

func resolveDatastoreIdentifier(identifier string, poolByID map[int]datastoreSchema.Datastore, defaultDatastore *datastoreSchema.Datastore) (datastoreSchema.Datastore, error) {
	trimmed := strings.TrimSpace(identifier)
	if trimmed == "" {
		return datastoreSchema.Datastore{}, &datastoreConfigError{message: "datastore identifier cannot be empty"}
	}

	if strings.EqualFold(trimmed, "default") {
		if defaultDatastore == nil {
			return datastoreSchema.Datastore{}, &datastoreConfigError{message: "default datastore alias was requested but no datastore named \"default\" exists"}
		}

		return *defaultDatastore, nil
	}

	id, err := strconv.Atoi(trimmed)
	if err != nil {
		return datastoreSchema.Datastore{}, &datastoreConfigError{
			message: fmt.Sprintf("unsupported datastore identifier %q: use datastore IDs or the default alias", trimmed),
		}
	}

	candidate, ok := poolByID[id]
	if !ok {
		return datastoreSchema.Datastore{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d was not found", id)}
	}

	return candidate, nil
}

// NormalizeDatastore exposes the same provider state and backend attributes to inventory.
func NormalizeDatastore(source datastoreSchema.Datastore) Datastore {
	return datastoreFromSchema(source)
}

func datastoreFromSchema(source datastoreSchema.Datastore) Datastore {
	enabled := false
	if state, err := source.State(); err == nil {
		enabled = state == datastoreSchema.Ready
	}

	return Datastore{
		ID:                         source.ID,
		Name:                       source.Name,
		Category:                   normalizeDatastoreCategory(source),
		Type:                       normalizeAllowedDatastoreType(inferDatastoreType(source)),
		Backend:                    normalizeAllowedDatastoreType(inferDatastoreType(source)),
		DSMad:                      strings.ToLower(strings.TrimSpace(source.DSMad)),
		TMMad:                      strings.ToLower(strings.TrimSpace(source.TMMad)),
		DiskType:                   normalizeDiskType(source),
		FreeBytes:                  int64(source.FreeMB) * mib,
		TotalBytes:                 int64(source.TotalMB) * mib,
		Enabled:                    enabled,
		CompatibleSystemDatastores: compatibleSystemDatastores(source),
		Ceph:                       datastoreCephAttributes(source),
		CephFS:                     datastoreCephFSAttributes(source),
	}
}

func compatibleSystemDatastores(ds datastoreSchema.Datastore) []int {
	raw := getDatastoreAttribute(ds, compatibleSysDSAttr)
	if strings.TrimSpace(raw) == "" {
		return nil
	}

	replacer := strings.NewReplacer(",", " ", ";", " ")
	parts := strings.Fields(replacer.Replace(raw))
	ids := make([]int, 0, len(parts))
	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value == "" {
			continue
		}
		id, err := strconv.Atoi(value)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}

	if len(ids) == 0 {
		return nil
	}

	return ids
}

func EffectiveCompatibleSystemDatastores(imageDS datastoreSchema.Datastore, pool []datastoreSchema.Datastore) []int {
	declared := compatibleSystemDatastores(imageDS)
	if len(declared) == 0 {
		return nil
	}
	byID := make(map[int]datastoreSchema.Datastore, len(pool))
	duplicated := make(map[int]struct{})
	for _, datastore := range pool {
		if _, ok := byID[datastore.ID]; ok {
			duplicated[datastore.ID] = struct{}{}
		}
		byID[datastore.ID] = datastore
	}
	effective := make([]int, 0, len(declared))
	seen := make(map[int]struct{}, len(declared))
	for _, id := range declared {
		if _, ok := seen[id]; ok {
			continue
		}
		systemDS, ok := byID[id]
		if !ok {
			continue
		}
		if _, ambiguous := duplicated[id]; ambiguous {
			// Row order must not decide which duplicate is compatible.
			continue
		}
		if err := ValidateImageSystemDatastoreCompatibility(imageDS, systemDS); err != nil {
			continue
		}
		seen[id] = struct{}{}
		effective = append(effective, id)
	}
	sort.Ints(effective)
	return effective
}

func ValidateImageSystemDatastoreCompatibility(imageDS, systemDS datastoreSchema.Datastore) error {
	if isLocalLVMImageDatastore(imageDS) && isCephSystemDatastore(systemDS) {
		return &datastoreConfigError{message: fmt.Sprintf(
			"local LVM image datastore %d (%s/TM_MAD=%s) is not compatible with Ceph system datastore %d (%s/TM_MAD=%s)",
			imageDS.ID,
			imageDS.Name,
			strings.TrimSpace(imageDS.TMMad),
			systemDS.ID,
			systemDS.Name,
			strings.TrimSpace(systemDS.TMMad),
		)}
	}
	return nil
}

func isLocalLVMImageDatastore(ds datastoreSchema.Datastore) bool {
	if normalizeDatastoreCategory(ds) != string(datastoreSchema.Image) {
		return false
	}
	tmMad := strings.ToLower(strings.TrimSpace(ds.TMMad))
	dsMad := strings.ToLower(strings.TrimSpace(ds.DSMad))
	return strings.Contains(tmMad, "fs_lvm") || strings.Contains(dsMad, "fs_lvm")
}

func isCephSystemDatastore(ds datastoreSchema.Datastore) bool {
	if normalizeDatastoreCategory(ds) != string(datastoreSchema.System) {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(ds.TMMad), datastoreTypeCeph)
}

func datastoreCephAttributes(source datastoreSchema.Datastore) *CephDatastoreAttributes {
	if normalizeAllowedDatastoreType(inferDatastoreType(source)) != datastoreTypeCeph {
		return nil
	}

	attrs := extractCephDatastoreAttributes(source)
	return &attrs
}

func inferDatastoreType(source datastoreSchema.Datastore) string {
	if strings.EqualFold(getDatastoreAttribute(source, sharedBackendAttr), sharedBackendCephFS) {
		return datastoreTypeCephFS
	}

	dsMad := strings.ToLower(strings.TrimSpace(source.DSMad))
	tmMad := strings.ToLower(strings.TrimSpace(source.TMMad))
	category := normalizeDatastoreCategory(source)

	switch dsMad {
	case "fs", "fs_lvm", "fs_lvm_ssh":
		if category == string(datastoreSchema.Image) || category == string(datastoreSchema.File) || tmMad == "ssh" || tmMad == "shared" || tmMad == "local" {
			return datastoreTypeLocal
		}
	case datastoreTypeCeph:
		return datastoreTypeCeph
	}

	values := []string{
		tmMad,
		dsMad,
		strings.ToLower(strings.TrimSpace(source.Type)),
	}

	for _, value := range values {
		switch value {
		case "local", "ceph", "nfs", "nas", "fs_lvm", "fs_lvm_ssh", datastoreTypeCephFS:
			return value
		case "fs":
			if strings.EqualFold(source.TMMad, "local") {
				return "local"
			}
		}
	}

	for _, value := range values {
		if value != "" {
			return value
		}
	}

	return "unknown"
}

func validateProvisioningDatastoreCategory(source datastoreSchema.Datastore) error {
	switch normalizeDatastoreCategory(source) {
	case "", string(datastoreSchema.Image), string(datastoreSchema.File):
		return nil
	default:
		templateType := strings.TrimSpace(getDatastoreAttribute(source, "TYPE"))
		return &datastoreConfigError{
			message: fmt.Sprintf("datastore %d has OpenNebula type %q (template TYPE=%q) and cannot be used for CSI provisioning; select an IMAGE or FILE datastore", source.ID, source.Type, templateType),
		}
	}
}

func normalizeDatastoreCategory(source datastoreSchema.Datastore) string {
	candidates := []string{
		strings.TrimSpace(source.Type),
		getDatastoreAttribute(source, "TYPE"),
	}

	for _, candidate := range candidates {
		switch strings.ToUpper(strings.TrimSpace(candidate)) {
		case "", "-":
			continue
		case string(datastoreSchema.Image), "IMAGE_DS", "IMG", "0":
			return string(datastoreSchema.Image)
		case string(datastoreSchema.System), "SYSTEM_DS", "SYS", "1":
			return string(datastoreSchema.System)
		case string(datastoreSchema.File), "FILE_DS", "FILES", "FIL", "2":
			return string(datastoreSchema.File)
		}
	}

	return strings.ToUpper(strings.TrimSpace(source.Type))
}

func normalizeAllowedDatastoreType(value string) string {
	normalized := strings.ToLower(strings.TrimSpace(value))
	switch normalized {
	case "", "nas":
		return "nfs"
	case "fs", "fs_lvm", "fs_lvm_ssh":
		return "local"
	default:
		return normalized
	}
}

func datastoreCephFSAttributes(source datastoreSchema.Datastore) *CephFSDatastoreAttributes {
	if normalizeAllowedDatastoreType(inferDatastoreType(source)) != datastoreTypeCephFS {
		return nil
	}

	attrs := extractCephFSDatastoreAttributes(source)
	return &attrs
}

type leastUsedDatastoreSelector struct{}

func (leastUsedDatastoreSelector) Sort(candidates []Datastore) []Datastore {
	sorted := append([]Datastore(nil), candidates...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].FreeBytes == sorted[j].FreeBytes {
			return false
		}
		return sorted[i].FreeBytes > sorted[j].FreeBytes
	})
	return sorted
}

type orderedDatastoreSelector struct{}

func (orderedDatastoreSelector) Sort(candidates []Datastore) []Datastore {
	return append([]Datastore(nil), candidates...)
}
