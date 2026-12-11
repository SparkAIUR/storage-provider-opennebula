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
	corev1 "k8s.io/api/core/v1"
)

const mib = 1024 * 1024
const SystemDatastoreTopologyKey = "topology.opennebula.sparkaiur.io/system-ds"

func ParseSystemDatastoreTopologyID(value string) (int, bool) {
	id, err := strconv.Atoi(value)
	return id, err == nil && id >= 0 && strconv.Itoa(id) == value
}

func DatastoreSatisfiesStorageClassTopology(datastore Datastore, terms []corev1.TopologySelectorTerm) bool {
	if len(terms) == 0 {
		return len(datastore.CompatibleSystemDatastores) > 0 ||
			strings.EqualFold(strings.TrimSpace(datastore.Backend), datastoreTypeCephFS)
	}
	var required []int
	for _, term := range terms {
		if len(term.MatchLabelExpressions) != 1 || term.MatchLabelExpressions[0].Key != SystemDatastoreTopologyKey {
			continue
		}
		for _, value := range term.MatchLabelExpressions[0].Values {
			if id, ok := ParseSystemDatastoreTopologyID(value); ok {
				required = append(required, id)
			}
		}
	}
	return len(required) > 0 && DatastoreSatisfiesRequiredSystemDatastores(datastore, required)
}

func DatastoreTypeAllowed(datastore Datastore, types []string) bool {
	_, ok := normalizeAllowedDatastoreTypes(types)[datastore.Type]
	return ok
}

type DatastoreSelectionPolicy string

const (
	DatastoreSelectionPolicyLeastUsed DatastoreSelectionPolicy = "least-used"
	DatastoreSelectionPolicyOrdered   DatastoreSelectionPolicy = "ordered"
	DatastoreSelectionPolicyAutopilot DatastoreSelectionPolicy = "autopilot"
)

type DatastoreSelectionConfig struct {
	Authorize                 func(context.Context, ...int) error
	RecheckProvisioningClaim  func(context.Context) error
	RecheckSelectedTopology   func(context.Context) error
	VerifyProvisionedTopology bool
	RequiredBytes             int64
	LimitBytes                int64
	Identifiers               []string
	Policy                    DatastoreSelectionPolicy
	AllowedTypes              []string
	RequiredSystemDatastores  []int
	PreferredSystemDatastores []int
	ValidationClaimUID        string
	DevPrefix                 string
}

func (s DatastoreSelectionConfig) CheckProvisioningClaim(ctx context.Context) error {
	if s.RecheckProvisioningClaim == nil {
		return nil
	}
	return s.RecheckProvisioningClaim(ctx)
}

func (s DatastoreSelectionConfig) CheckSelectedTopology(ctx context.Context) error {
	if s.RecheckSelectedTopology == nil {
		return nil
	}
	return s.RecheckSelectedTopology(ctx)
}

type Datastore struct {
	ID int
	Name string
	// Category holds the OpenNebula datastore role ("IMAGE", "SYSTEM", or "FILE").
	Category string
	// Type holds the normalized CSI provisioning driver family ("local", "ceph", or "cephfs").
	Type string
	// Backend holds the resolved storage backend profile ("local", "ceph", or "cephfs").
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

// CanonicalCategory returns the normalized OpenNebula datastore category
// ("IMAGE", "SYSTEM", "FILE", or "UNKNOWN" when absent).
func (ds Datastore) CanonicalCategory() string {
	switch category := datastoreCategory(ds.Category); category {
	case string(datastoreSchema.Image), string(datastoreSchema.System), string(datastoreSchema.File):
		return category
	case "":
		return "UNKNOWN"
	default:
		return category
	}
}

// CanonicalBackend returns the canonical storage backend identifier
// ("ceph-rbd", "cephfs", or "local") without mutating Type.
func (ds Datastore) CanonicalBackend() string {
	for _, value := range []string{ds.Backend, ds.Type} {
		switch strings.ToLower(strings.TrimSpace(value)) {
		case "ceph", "rbd", "ceph-rbd":
			return "ceph-rbd"
		case datastoreTypeCephFS:
			return datastoreTypeCephFS
		}
	}
	return datastoreTypeLocal
}

type VolumeCreateResult struct {
	ImageID               *int
	CloneSourceImageID    *int
	Datastore             Datastore
	CapacityBytes         int64
	Reused                bool
	FallbackUsed          bool
	AttemptedDatastoreIDs []int
}

type DatastoreSelector interface {
	Sort([]Datastore) []Datastore
}

type datastoreConfigError struct {
	message  string
	disabled bool
	causes   []error
}

func (e *datastoreConfigError) Error() string {
	return e.message
}

func (e *datastoreConfigError) Unwrap() []error {
	return e.causes
}

type aggregatedDatastoreError struct {
	message string
	causes  []error
}

func (e *aggregatedDatastoreError) Error() string {
	return e.message
}

func (e *aggregatedDatastoreError) Unwrap() []error {
	return e.causes
}

func aggregateCandidateErrors(operation string, candidateErrors []error, insufficientCapacity []string, capacityMsg string) error {
	if len(candidateErrors) == 0 && len(insufficientCapacity) > 0 {
		return &datastoreCapacityError{message: capacityMsg}
	}
	if len(candidateErrors) == 1 && len(insufficientCapacity) == 0 {
		return candidateErrors[0]
	}
	parts := make([]string, 0, len(candidateErrors)+1)
	for _, err := range candidateErrors {
		if err != nil {
			parts = append(parts, err.Error())
		}
	}
	if len(insufficientCapacity) > 0 {
		parts = append(parts, fmt.Sprintf("insufficient free capacity on datastores %s", strings.Join(insufficientCapacity, ",")))
	}
	if len(parts) == 0 {
		return &datastoreConfigError{message: fmt.Sprintf("no eligible datastores succeeded for %s", operation)}
	}
	return &aggregatedDatastoreError{
		message: fmt.Sprintf("all candidate datastores failed for %s: %s", operation, strings.Join(parts, "; ")),
		causes:  candidateErrors,
	}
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
	return newDatastoreSelector(policy, nil)
}

func newDatastoreSelector(policy DatastoreSelectionPolicy, runtime *datastoreSelectionRuntime) (DatastoreSelector, error) {
	switch NormalizeDatastoreSelectionPolicy(string(policy)) {
	case DatastoreSelectionPolicyLeastUsed:
		return leastUsedDatastoreSelector{}, nil
	case DatastoreSelectionPolicyOrdered:
		return orderedDatastoreSelector{}, nil
	case DatastoreSelectionPolicyAutopilot:
		return autopilotDatastoreSelector{runtime: runtime}, nil
	default:
		return nil, &datastoreConfigError{message: fmt.Sprintf("unsupported datastore selection policy %q", policy)}
	}
}

// ResolveDatastores resolves configured identifiers for read-only callers
// (capacity, preflight, recovery) with the established semantics.
func ResolveDatastores(pool []datastoreSchema.Datastore, selection DatastoreSelectionConfig) ([]Datastore, error) {
	return resolveDatastores(pool, selection, nil, false)
}

func resolveDatastores(pool []datastoreSchema.Datastore, selection DatastoreSelectionConfig, authority []datastoreAuthorityXML, forProvisioning bool) ([]Datastore, error) {
	strict := authority != nil
	if len(selection.Identifiers) == 0 {
		return nil, &datastoreConfigError{message: "no datastores configured for provisioning"}
	}

	allowedTypes := normalizeAllowedDatastoreTypes(selection.AllowedTypes)
	poolByID := make(map[int]datastoreSchema.Datastore, len(pool))
	var defaultDatastore *datastoreSchema.Datastore
	for _, candidate := range pool {
		poolByID[candidate.ID] = candidate
		if candidate.Name == "default" {
			candidateCopy := candidate
			defaultDatastore = &candidateCopy
		}
	}
	lookup := func(identifier string) (datastoreSchema.Datastore, error) {
		if strict {
			return selectProvisioningDatastore(authority, identifier)
		}
		return resolveDatastoreIdentifier(identifier, poolByID, defaultDatastore)
	}

	resolved := make([]Datastore, 0, len(selection.Identifiers))
	seen := make(map[int]struct{}, len(selection.Identifiers))
	var topologyConflict error
	var candidateErrors []error
	for _, identifier := range selection.Identifiers {
		candidate, err := lookup(identifier)
		if err != nil {
			return nil, err
		}

		normalized, err := provisioningDatastore(candidate, identifier, allowedTypes, strict)
		if err != nil {
			var cfgErr *datastoreConfigError
			if errors.As(err, &cfgErr) && cfgErr.disabled {
				candidateErrors = append(candidateErrors, err)
				continue
			}
			return nil, err
		}
		if strict {
			declared, err := compatibleSystemDatastores(candidate)
			if err != nil {
				return nil, err
			}
			var conflict error
			normalized.CompatibleSystemDatastores, conflict = verifiedSystemDatastores(candidate, authority, declared, selection.RequiredSystemDatastores)
			if conflict != nil && normalized.Backend != datastoreTypeCephFS {
				topologyConflict = conflict
			}
		} else {
			normalized.CompatibleSystemDatastores = EffectiveCompatibleSystemDatastores(candidate, pool)
		}

		if _, ok := seen[normalized.ID]; ok {
			continue
		}
		seen[normalized.ID] = struct{}{}
		resolved = append(resolved, normalized)
	}

	if forProvisioning || len(selection.RequiredSystemDatastores) != 0 {
		if err := ValidateNoMixedSharedFilesystemCandidates(resolved); err != nil {
			return nil, err
		}
	}

	var topologyFiltered []int
	if len(selection.RequiredSystemDatastores) != 0 {
		resolved = slices.DeleteFunc(resolved, func(candidate Datastore) bool {
			if DatastoreSatisfiesRequiredSystemDatastores(candidate, selection.RequiredSystemDatastores) {
				return false
			}
			topologyFiltered = append(topologyFiltered, candidate.ID)
			return true
		})
	}

	if len(resolved) == 0 {
		if topologyConflict != nil {
			return nil, topologyConflict
		}
		if len(topologyFiltered) > 0 {
			return nil, &datastoreTopologyError{message: fmt.Sprintf("no configured datastores are compatible with required system datastores %v; filtered datastores: %v", selection.RequiredSystemDatastores, topologyFiltered)}
		}
		if len(candidateErrors) == 1 {
			return nil, candidateErrors[0]
		}
		if len(candidateErrors) > 1 {
			msgs := make([]string, 0, len(candidateErrors))
			for _, err := range candidateErrors {
				msgs = append(msgs, err.Error())
			}
			return nil, &datastoreConfigError{
				message: fmt.Sprintf("no eligible datastores found for provisioning: %s", strings.Join(msgs, "; ")),
				causes:  candidateErrors,
			}
		}
		return nil, &datastoreConfigError{message: "no eligible datastores found for provisioning"}
	}

	return resolved, nil
}

func ValidateNoMixedSharedFilesystemCandidates(candidates []Datastore) error {
	hasCephFS, hasDisk := false, false
	for _, candidate := range candidates {
		if strings.EqualFold(candidate.Backend, datastoreTypeCephFS) || strings.EqualFold(candidate.Type, datastoreTypeCephFS) {
			hasCephFS = true
		} else {
			hasDisk = true
		}
	}
	if hasCephFS && hasDisk {
		return &datastoreConfigError{message: "storage class mixes CephFS and disk datastores; use separate StorageClasses for cephfs and image-backed datastores"}
	}
	return nil
}

func provisioningDatastore(candidate datastoreSchema.Datastore, identifier string, allowedTypes map[string]struct{}, strict bool) (Datastore, error) {
	normalized := datastoreFromSchema(candidate)
	if !normalized.Enabled {
		return Datastore{}, &datastoreConfigError{
			message:  fmt.Sprintf("datastore %q is not enabled", identifier),
			disabled: true,
		}
	}

	if err := validateProvisioningDatastoreCategory(candidate, strict); err != nil {
		return Datastore{}, err
	}

	if _, ok := allowedTypes[normalized.Type]; !ok {
		return Datastore{}, &datastoreConfigError{
			message: fmt.Sprintf("datastore %d resolved as type %q, which is not allowed", normalized.ID, normalized.Type),
		}
	}

	profile, err := GetDatastoreBackendProfile(normalized.Type)
	if err != nil {
		return Datastore{}, err
	}
	if err := profile.ValidateDatastore(candidate); err != nil {
		return Datastore{}, err
	}
	normalized.Backend = profile.Type
	return normalized, nil
}

func DatastoreSatisfiesRequiredSystemDatastores(datastore Datastore, required []int) bool {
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
	return orderDatastores(candidates, policy, nil)
}

func orderDatastores(candidates []Datastore, policy DatastoreSelectionPolicy, runtime *datastoreSelectionRuntime) ([]Datastore, error) {
	selector, err := newDatastoreSelector(policy, runtime)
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
	if strings.EqualFold(trimmed, "default") {
		if defaultDatastore == nil {
			return datastoreSchema.Datastore{}, &datastoreConfigError{message: "default datastore alias was requested but no datastore named \"default\" exists"}
		}

		return *defaultDatastore, nil
	}

	id, err := parseDatastoreIdentifier(trimmed)
	if err != nil {
		return datastoreSchema.Datastore{}, err
	}

	candidate, ok := poolByID[id]
	if !ok {
		return datastoreSchema.Datastore{}, &datastoreConfigError{message: fmt.Sprintf("datastore %d was not found", id)}
	}

	return candidate, nil
}

func parseDatastoreIdentifier(identifier string) (int, error) {
	if identifier == "" {
		return 0, &datastoreConfigError{message: "datastore identifier cannot be empty"}
	}
	id, err := strconv.Atoi(identifier)
	if err != nil {
		return 0, &datastoreConfigError{message: fmt.Sprintf("unsupported datastore identifier %q: use datastore IDs or the default alias", identifier)}
	}
	return id, nil
}

// NormalizeDatastore exposes the same provider state and backend attributes to inventory.
func NormalizeDatastore(source datastoreSchema.Datastore) Datastore {
	return datastoreFromSchema(source)
}

func datastoreFromSchema(source datastoreSchema.Datastore) Datastore {
	compatible := advisoryCompatibleSystemDatastores(source)
	enabled := false
	if state, err := source.State(); err == nil {
		enabled = state == datastoreSchema.Ready
	}
	inferredType := normalizeAllowedDatastoreType(inferDatastoreType(source))

	var cephAttrs *CephDatastoreAttributes
	if inferredType == datastoreTypeCeph {
		attrs := extractCephDatastoreAttributes(source)
		cephAttrs = &attrs
	}
	var cephFSAttrs *CephFSDatastoreAttributes
	if inferredType == datastoreTypeCephFS {
		attrs := extractCephFSDatastoreAttributes(source)
		cephFSAttrs = &attrs
	}

	return Datastore{
		ID:                         source.ID,
		Name:                       source.Name,
		Category:                   normalizeDatastoreCategory(source),
		Type:                       inferredType,
		Backend:                    inferredType,
		DSMad:                      strings.ToLower(strings.TrimSpace(source.DSMad)),
		TMMad:                      strings.ToLower(strings.TrimSpace(source.TMMad)),
		DiskType:                   normalizeDiskType(source),
		FreeBytes:                  int64(source.FreeMB) * mib,
		TotalBytes:                 int64(source.TotalMB) * mib,
		Enabled:                    enabled,
		CompatibleSystemDatastores: compatible,
		Ceph:                       cephAttrs,
		CephFS:                     cephFSAttrs,
	}
}

func compatibleSystemDatastores(ds datastoreSchema.Datastore) ([]int, error) {
	var ids []int
	for _, token := range compatibleSystemDatastoreTokens(ds) {
		id, err := strconv.Atoi(token)
		if err != nil || id < 0 {
			return nil, &datastoreConfigError{message: fmt.Sprintf("datastore %d has invalid %s value %q", ds.ID, compatibleSysDSAttr, token)}
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func compatibleSystemDatastoreTokens(ds datastoreSchema.Datastore) []string {
	return strings.Fields(strings.NewReplacer(",", " ", ";", " ").Replace(getDatastoreAttribute(ds, compatibleSysDSAttr)))
}

func advisoryCompatibleSystemDatastores(ds datastoreSchema.Datastore) []int {
	var ids []int
	for _, token := range compatibleSystemDatastoreTokens(ds) {
		if id, err := strconv.Atoi(token); err == nil {
			ids = append(ids, id)
		}
	}
	return ids
}

func EffectiveCompatibleSystemDatastores(imageDS datastoreSchema.Datastore, pool []datastoreSchema.Datastore) []int {
	declared := advisoryCompatibleSystemDatastores(imageDS)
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

func validateProvisioningDatastoreCategory(source datastoreSchema.Datastore, strict bool) error {
	switch normalizeDatastoreCategory(source) {
	case string(datastoreSchema.Image):
		return nil
	case "":
		if !strict {
			return nil
		}
	case string(datastoreSchema.File):
		if !strict || strings.EqualFold(strings.TrimSpace(getDatastoreAttribute(source, sharedBackendAttr)), sharedBackendCephFS) {
			return nil
		}
	}
	templateType := strings.TrimSpace(getDatastoreAttribute(source, "TYPE"))
	return &datastoreConfigError{
		message: fmt.Sprintf("datastore %d has OpenNebula type %q (template TYPE=%q) and cannot be used for CSI provisioning; select an IMAGE datastore or a FILE datastore configured for CephFS", source.ID, source.Type, templateType),
	}
}

func normalizeDatastoreCategory(source datastoreSchema.Datastore) string {
	for _, value := range []string{source.Type, getDatastoreAttribute(source, "TYPE")} {
		category := datastoreCategory(value)
		switch category {
		case string(datastoreSchema.Image), string(datastoreSchema.System), string(datastoreSchema.File):
			return category
		}
	}
	return strings.ToUpper(strings.TrimSpace(source.Type))
}

func datastoreCategory(value string) string {
	category := strings.ToUpper(strings.TrimSpace(value))
	switch category {
	case "", "-":
		return ""
	case string(datastoreSchema.Image), "IMAGE_DS", "IMG", "0":
		return string(datastoreSchema.Image)
	case string(datastoreSchema.System), "SYSTEM_DS", "SYS", "1":
		return string(datastoreSchema.System)
	case string(datastoreSchema.File), "FILE_DS", "FILES", "FIL", "2":
		return string(datastoreSchema.File)
	default:
		return category
	}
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
