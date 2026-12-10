package cache

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	AuthorityModeStrict     = "strict"
	AuthorityModePermissive = "permissive"
)

type DatastoreEligibility struct {
	ID      int
	Enabled bool
	Allowed bool
	Phase   string
	// Conflict records why the inventory authority for this ID is ambiguous.
	Conflict string
	// StatusOnly marks a legacy record that names this ID only through its
	// observed status. Such a record can hold the datastore but never grants
	// authority on its own.
	StatusOnly bool
}

// ErrAmbiguousDatastoreAuthority reports that more than one inventory record,
// or a record whose observed identity contradicts its spec, claims an
// OpenNebula datastore ID. Callers must refuse rather than pick a record.
var ErrAmbiguousDatastoreAuthority = errors.New("ambiguous inventory datastore authority")
var ErrValidationDatastoreHeld = errors.New("validation datastore is held")

// datastoreRecordIDs returns every OpenNebula ID a record is associated with:
// its spec discovery ID, its observed status ID, the observed provider ID of
// its topology projection, and the ID encoded in a controller-generated
// canonical name (ds-<id>). More than one ID means the record's identity is
// contradictory.
func datastoreRecordIDs(item *inventoryv1alpha1.OpenNebulaDatastore) []int {
	ids := make([]int, 0, 4)
	add := func(id int) {
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	for _, id := range []*int{item.Spec.Discovery.OpenNebulaDatastoreID, item.Status.ID, item.Status.OpenNebula.ID} {
		if id != nil {
			add(*id)
		}
	}
	provider := item.Status.OpenNebula
	if provider.ID == nil && (provider.Name != "" || provider.State != "" || provider.DSMad != "" || provider.TMMad != "") {
		add(0)
	}
	if canonicalID, ok := canonicalDatastoreObjectID(item.Name); ok {
		add(canonicalID)
	}
	return ids
}

func DatastoreRecordID(item *inventoryv1alpha1.OpenNebulaDatastore) (int, bool) {
	ids := datastoreRecordIDs(item)
	if len(ids) != 1 || ids[0] < 0 {
		return 0, false
	}
	return ids[0], true
}

// canonicalDatastoreObjectID parses the inventory controller's ds-<id> name.
func canonicalDatastoreObjectID(name string) (int, bool) {
	raw, ok := strings.CutPrefix(name, "ds-")
	if !ok || raw == "" {
		return 0, false
	}
	id, err := strconv.Atoi(raw)
	if err != nil || id < 0 || strconv.Itoa(id) != raw {
		return 0, false
	}
	return id, true
}

// ResolveDatastoreRecord is the single authoritative lookup of the inventory
// record for an OpenNebula datastore ID, shared by mutation admission, the
// eligibility cache and inventory topology reads. Exactly one associated
// record is accepted. Duplicate records, and a record whose spec, observed
// status or canonical name disagree (a stale or re-pointed association), are
// refused so neither the first nor the last record can override another
// record's maintenance or disable hold. found is false only when no record
// claims id. Returned errors omit inventory object names; details are logged.
func ResolveDatastoreRecord(items []inventoryv1alpha1.OpenNebulaDatastore, id int) (record *inventoryv1alpha1.OpenNebulaDatastore, found bool, err error) {
	var names []string
	for i := range items {
		item := &items[i]
		ids := datastoreRecordIDs(item)
		if !slices.Contains(ids, id) {
			continue
		}
		if len(ids) > 1 {
			klog.ErrorS(ErrAmbiguousDatastoreAuthority, "Inventory datastore record has contradictory identity", "datastoreID", id, "record", item.Name, "specID", item.Spec.Discovery.OpenNebulaDatastoreID, "statusID", item.Status.ID, "providerID", item.Status.OpenNebula.ID)
			return nil, true, fmt.Errorf("%w: datastore %d has an inventory record with contradictory identity", ErrAmbiguousDatastoreAuthority, id)
		}
		names = append(names, item.Name)
		record = item
	}
	if len(names) > 1 {
		sort.Strings(names)
		klog.ErrorS(ErrAmbiguousDatastoreAuthority, "Inventory datastore is claimed by more than one record", "datastoreID", id, "records", names)
		return nil, true, fmt.Errorf("%w: datastore %d is claimed by %d inventory records", ErrAmbiguousDatastoreAuthority, id, len(names))
	}
	return record, record != nil, nil
}

func ReadValidationDatastore(ctx context.Context, reader ctrlclient.Reader, id int, expected *inventoryv1alpha1.OpenNebulaDatastore) (*inventoryv1alpha1.OpenNebulaDatastore, error) {
	var list inventoryv1alpha1.OpenNebulaDatastoreList
	if err := reader.List(ctx, &list); err != nil {
		return nil, err
	}
	record, found, err := ResolveDatastoreRecord(list.Items, id)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, apierrors.NewNotFound(schema.GroupResource{
			Group: inventoryv1alpha1.SchemeGroupVersion.Group, Resource: "opennebuladatastores",
		}, strconv.Itoa(id))
	}
	if err := CheckValidationDatastoreRecord(record, id); err != nil {
		return nil, err
	}
	if expected != nil && (record.Name != expected.Name || record.UID != expected.UID || record.Generation != expected.Generation) {
		return nil, fmt.Errorf("%w: datastore %d inventory authority changed", ErrAmbiguousDatastoreAuthority, id)
	}
	return record, nil
}

func CheckValidationDatastoreRecord(record *inventoryv1alpha1.OpenNebulaDatastore, id int) error {
	if statusOnlyRecord(record, id) || record.Namespace != "" || record.Name == "" ||
		record.UID == "" || record.Generation < 1 {
		return fmt.Errorf("%w: datastore %d has no exact inventory identity", ErrAmbiguousDatastoreAuthority, id)
	}
	if err := datastoreHold(record.ProvisioningEnabled(), record.Spec.Discovery.Allowed, record.Status.Phase, id); err != nil {
		return fmt.Errorf("%v: %w", err, ErrValidationDatastoreHeld)
	}
	return nil
}

// statusOnlyRecord reports whether record names id only through legacy status.
func statusOnlyRecord(record *inventoryv1alpha1.OpenNebulaDatastore, id int) bool {
	specID := record.Spec.Discovery.OpenNebulaDatastoreID
	return specID == nil || *specID != id
}

func datastoreHold(enabled, allowed bool, phase string, id int) error {
	if !enabled || !allowed {
		return fmt.Errorf("inventory authority rejected datastore %d", id)
	}
	if phase != "" && phase != inventoryv1alpha1.DatastorePhaseEnabled && phase != inventoryv1alpha1.DatastorePhaseAvailable {
		return fmt.Errorf("datastore %d is unavailable", id)
	}
	return nil
}

func datastoreAuthorityIDs(items []inventoryv1alpha1.OpenNebulaDatastore) []int {
	seen := make(map[int]struct{}, len(items))
	ids := make([]int, 0, len(items))
	for i := range items {
		for _, id := range datastoreRecordIDs(&items[i]) {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				ids = append(ids, id)
			}
		}
	}
	return ids
}

type DatastoreEligibilityProvider interface {
	Start(context.Context) error
	Enabled() bool
	FilterIdentifiers([]string) ([]string, error)
}

type Provider struct {
	client        ctrlclient.Client
	resync        time.Duration
	authorityMode string

	mu      sync.RWMutex
	enabled bool
	entries map[int]DatastoreEligibility
}

func NewProvider(restConfig *rest.Config, resync time.Duration, authorityMode string) (*Provider, error) {
	if restConfig == nil {
		return nil, fmt.Errorf("rest config is required")
	}
	runtimeScheme := runtime.NewScheme()
	if err := inventoryv1alpha1.AddToScheme(runtimeScheme); err != nil {
		return nil, err
	}
	client, err := ctrlclient.New(restConfig, ctrlclient.Options{Scheme: runtimeScheme})
	if err != nil {
		return nil, err
	}
	if resync <= 0 {
		resync = time.Minute
	}
	mode := strings.ToLower(strings.TrimSpace(authorityMode))
	if mode == "" {
		mode = AuthorityModeStrict
	}
	return &Provider{
		client:        client,
		resync:        resync,
		authorityMode: mode,
		enabled:       true,
		entries:       make(map[int]DatastoreEligibility),
	}, nil
}

// NewProviderForClient builds a provider over an existing inventory client.
func NewProviderForClient(client ctrlclient.Client, authorityMode string) *Provider {
	mode := strings.ToLower(strings.TrimSpace(authorityMode))
	if mode == "" {
		mode = AuthorityModeStrict
	}
	return &Provider{client: client, resync: time.Minute, authorityMode: mode, enabled: true, entries: make(map[int]DatastoreEligibility)}
}

func (p *Provider) Start(ctx context.Context) error {
	if p == nil || !p.enabled {
		return nil
	}
	if err := p.refresh(ctx); err != nil {
		return err
	}
	go p.loop(ctx)
	return nil
}

func (p *Provider) Enabled() bool {
	return p != nil && p.enabled
}

func (p *Provider) FilterIdentifiers(identifiers []string) ([]string, error) {
	if p == nil || !p.Enabled() {
		return append([]string(nil), identifiers...), nil
	}

	filtered := make([]string, 0, len(identifiers))
	var rejected []error
	for _, identifier := range identifiers {
		trimmed := strings.TrimSpace(identifier)
		if trimmed == "" {
			continue
		}
		if strings.EqualFold(trimmed, "default") {
			filtered = append(filtered, trimmed)
			continue
		}
		id, err := strconv.Atoi(trimmed)
		if err != nil || id < 0 {
			rejected = append(rejected, fmt.Errorf("inventory authority rejected invalid datastore identifier %q", trimmed))
			continue
		}
		entry, ok := p.lookup(id)
		if ok && entry.Conflict != "" {
			rejected = append(rejected, fmt.Errorf("inventory authority rejected datastore %d: %s", id, entry.Conflict))
			continue
		}
		if ok && (!entry.Enabled || !entry.Allowed || (entry.Phase != "" && entry.Phase != inventoryv1alpha1.DatastorePhaseEnabled && entry.Phase != inventoryv1alpha1.DatastorePhaseAvailable)) {
			rejected = append(rejected, fmt.Errorf("inventory authority rejected datastore %d because provisioning is disabled", id))
			continue
		}
		if (!ok || entry.StatusOnly) && p.authorityMode == AuthorityModeStrict {
			rejected = append(rejected, fmt.Errorf("inventory authority rejected datastore %d because no OpenNebulaDatastore object exists", id))
			continue
		}
		filtered = append(filtered, trimmed)
	}
	if len(filtered) == 0 && len(rejected) > 0 {
		return nil, errors.Join(rejected...)
	}
	if len(rejected) > 0 {
		klog.V(2).InfoS("Filtered ineligible candidate datastores", "kept", filtered, "rejected", errors.Join(rejected...))
	}
	return filtered, nil
}

func (p *Provider) lookup(id int) (DatastoreEligibility, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	entry, ok := p.entries[id]
	return entry, ok
}

func (p *Provider) loop(ctx context.Context) {
	ticker := time.NewTicker(p.resync)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.refresh(ctx); err != nil && ctx.Err() == nil {
				klog.ErrorS(err, "Failed to refresh inventory datastore eligibility cache")
			}
		}
	}
}

func (p *Provider) refresh(ctx context.Context) error {
	list := &inventoryv1alpha1.OpenNebulaDatastoreList{}
	if err := p.client.List(ctx, list); err != nil {
		return err
	}
	entries := make(map[int]DatastoreEligibility, len(list.Items))
	for _, id := range datastoreAuthorityIDs(list.Items) {
		item, _, err := ResolveDatastoreRecord(list.Items, id)
		if err != nil {
			entries[id] = DatastoreEligibility{ID: id, Conflict: err.Error()}
			continue
		}
		entries[id] = DatastoreEligibility{
			ID:         id,
			Enabled:    item.ProvisioningEnabled(),
			Allowed:    item.Spec.Discovery.Allowed,
			Phase:      item.Status.Phase,
			StatusOnly: statusOnlyRecord(item, id),
		}
	}
	p.mu.Lock()
	p.entries = entries
	p.mu.Unlock()
	return nil
}

// AuthorizeDatastore always refreshes mutation authority; cached observations never authorize allocation.
func (p *Provider) AuthorizeDatastore(ctx context.Context, id int) error {
	return p.AuthorizeDatastores(ctx, id)
}

func (p *Provider) AuthorizeDatastores(ctx context.Context, ids ...int) error {
	var list inventoryv1alpha1.OpenNebulaDatastoreList
	if err := p.client.List(ctx, &list); err != nil {
		return fmt.Errorf("inventory authority unavailable: %w", err)
	}
	for _, id := range ids {
		item, found, err := ResolveDatastoreRecord(list.Items, id)
		if err != nil {
			return fmt.Errorf("inventory authority rejected datastore %d: %w", id, err)
		}
		if found {
			if err := datastoreHold(item.ProvisioningEnabled(), item.Spec.Discovery.Allowed, item.Status.Phase, id); err != nil {
				return err
			}
			if !statusOnlyRecord(item, id) {
				continue
			}
			// A legacy status-only record may hold a datastore but cannot grant
			// authority; fall through to the no-record policy.
		}
		if p.authorityMode == AuthorityModeStrict {
			return fmt.Errorf("inventory authority has no datastore %d", id)
		}
	}
	return nil
}
