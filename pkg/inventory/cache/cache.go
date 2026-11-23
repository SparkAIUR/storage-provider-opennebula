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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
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

// datastoreRecordIDs returns the OpenNebula IDs a record is associated with.
// A spec discovery ID is authoritative. A record without one (zero) and a
// non-zero observed status ID is a legacy status-only association.
func datastoreRecordIDs(item *inventoryv1alpha1.OpenNebulaDatastore) []int {
	specID, observedID := item.Spec.Discovery.OpenNebulaDatastoreID, item.Status.ID
	switch {
	case observedID == 0 || observedID == specID:
		return []int{specID}
	case specID == 0:
		return []int{observedID}
	default:
		return []int{specID, observedID}
	}
}

// ResolveDatastoreRecord is the single authoritative lookup of the inventory
// record for an OpenNebula datastore ID, shared by mutation admission, the
// eligibility cache and inventory topology reads. Exactly one associated
// record is accepted. Duplicate records, and a record whose observed status
// names a different datastore than its spec (a stale association), are
// refused so neither the first nor the last record can override another
// record's maintenance or disable hold. found is false only when no record
// claims id.
func ResolveDatastoreRecord(items []inventoryv1alpha1.OpenNebulaDatastore, id int) (record *inventoryv1alpha1.OpenNebulaDatastore, found bool, err error) {
	var names []string
	for i := range items {
		item := &items[i]
		ids := datastoreRecordIDs(item)
		if !slices.Contains(ids, id) {
			continue
		}
		if len(ids) > 1 {
			return nil, true, fmt.Errorf("%w: datastore %d record %q observes datastore %d but is assigned datastore %d", ErrAmbiguousDatastoreAuthority, id, item.Name, item.Status.ID, item.Spec.Discovery.OpenNebulaDatastoreID)
		}
		names = append(names, item.Name)
		record = item
	}
	if len(names) > 1 {
		sort.Strings(names)
		return nil, true, fmt.Errorf("%w: datastore %d is claimed by records %s", ErrAmbiguousDatastoreAuthority, id, strings.Join(names, ", "))
	}
	return record, record != nil, nil
}

// statusOnlyRecord reports whether record names id only through legacy status.
func statusOnlyRecord(record *inventoryv1alpha1.OpenNebulaDatastore, id int) bool {
	return record.Spec.Discovery.OpenNebulaDatastoreID != id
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
	for _, identifier := range identifiers {
		trimmed := strings.TrimSpace(identifier)
		if trimmed == "" {
			continue
		}
		id, err := strconv.Atoi(trimmed)
		if err != nil {
			filtered = append(filtered, trimmed)
			continue
		}
		entry, ok := p.lookup(id)
		if ok && entry.Conflict != "" {
			return nil, fmt.Errorf("inventory authority rejected datastore %d: %s", id, entry.Conflict)
		}
		if ok && (!entry.Enabled || !entry.Allowed || (entry.Phase != "" && entry.Phase != inventoryv1alpha1.DatastorePhaseEnabled && entry.Phase != inventoryv1alpha1.DatastorePhaseAvailable)) {
			return nil, fmt.Errorf("inventory authority rejected datastore %d because provisioning is disabled", id)
		}
		if (!ok || entry.StatusOnly) && p.authorityMode == AuthorityModeStrict {
			return nil, fmt.Errorf("inventory authority rejected datastore %d because no OpenNebulaDatastore object exists", id)
		}
		filtered = append(filtered, trimmed)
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
			_ = p.refresh(ctx)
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
			Enabled:    item.Spec.Enabled && !item.Spec.MaintenanceMode,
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
	var list inventoryv1alpha1.OpenNebulaDatastoreList
	if err := p.client.List(ctx, &list); err != nil {
		return fmt.Errorf("inventory authority unavailable: %w", err)
	}
	item, found, err := ResolveDatastoreRecord(list.Items, id)
	if err != nil {
		return fmt.Errorf("inventory authority rejected datastore %d: %w", id, err)
	}
	if found {
		if err := datastoreHold(item.Spec.Enabled && !item.Spec.MaintenanceMode, item.Spec.Discovery.Allowed, item.Status.Phase, id); err != nil {
			return err
		}
		if !statusOnlyRecord(item, id) {
			return nil
		}
		// A legacy status-only record may hold a datastore but cannot grant
		// authority; fall through to the no-record policy.
	}
	if p.authorityMode == AuthorityModeStrict {
		return fmt.Errorf("inventory authority has no datastore %d", id)
	}
	return nil
}
