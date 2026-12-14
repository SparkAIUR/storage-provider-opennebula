package opennebula

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
)

type datastoreAuthorityIDXML struct {
	Value    string     `xml:",chardata"`
	Children []struct{} `xml:",any"`
}

type datastoreAuthorityXML struct {
	IDs   []datastoreAuthorityIDXML `xml:"ID"`
	Names []string                  `xml:"NAME"`
	Body  string                    `xml:",innerxml"`
}

var errUnscopedDatastoreIdentity = errors.New("datastore pool contains an unscoped identity")

func readDatastoreAuthorityPool(ctx context.Context, ctrl *goca.Controller) ([]datastoreAuthorityXML, error) {
	response, err := ctrl.Client.DatastorePoolInfo(ctx)
	CloseClientErrorResponse(err)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, err
	}
	var pool struct {
		XMLName xml.Name                `xml:"DATASTORE_POOL"`
		Rows    []datastoreAuthorityXML `xml:"DATASTORE"`
	}
	if err := xml.Unmarshal([]byte(response.Body()), &pool); err != nil {
		return nil, err
	}
	for _, row := range pool.Rows {
		if len(row.IDs) == 0 {
			return nil, fmt.Errorf("%w: %w: datastore pool row has no ID", ErrConflictingAttachmentEvidence, errUnscopedDatastoreIdentity)
		}
		for _, raw := range row.IDs {
			id, err := strconv.Atoi(strings.TrimSpace(raw.Value))
			if err != nil || id < 0 || len(raw.Children) != 0 {
				return nil, fmt.Errorf("%w: %w: datastore pool row identity is unverified", ErrConflictingAttachmentEvidence, errUnscopedDatastoreIdentity)
			}
		}
	}
	return pool.Rows, nil
}

func transientDatastorePoolRead(err error) bool {
	var clientErr *gocaerrors.ClientError
	if !errors.As(err, &clientErr) {
		return false
	}
	switch clientErr.Code {
	case gocaerrors.ClientRespHTTP:
		if response := clientErr.GetHTTPResponse(); response != nil {
			switch response.StatusCode {
			case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
				return true
			}
		}
	case gocaerrors.ClientReqHTTP:
		var networkErr net.Error
		return errors.Is(clientErr.Cause(), io.EOF) ||
			(errors.As(clientErr.Cause(), &networkErr) && networkErr.Timeout())
	}
	return false
}

func selectDatastoreAuthority(rows []datastoreAuthorityXML, datastoreID int, requireState bool) (datastoreSchema.Datastore, error) {
	var datastore datastoreSchema.Datastore
	var selected *datastoreAuthorityXML
	for _, row := range rows {
		matching := slices.ContainsFunc(row.IDs, func(raw datastoreAuthorityIDXML) bool {
			id, _ := strconv.Atoi(strings.TrimSpace(raw.Value))
			return id == datastoreID
		})
		if matching && (selected != nil || len(row.IDs) != 1) {
			return datastore, fmt.Errorf("%w: datastore %d identity is unverified", ErrConflictingAttachmentEvidence, datastoreID)
		}
		if matching {
			selected = &row
		}
	}
	if selected == nil {
		return datastore, &datastoreConfigError{message: fmt.Sprintf("datastore %d was not found", datastoreID)}
	}
	data := []byte("<DATASTORE>" + selected.Body + "</DATASTORE>")
	var fields struct {
		Names     []string `xml:"NAME"`
		Types     []string `xml:"TYPE"`
		DSDrivers []string `xml:"DS_MAD"`
		TMDrivers []string `xml:"TM_MAD"`
		DiskTypes []string `xml:"DISK_TYPE"`
		States    []struct {
			Value    string     `xml:",chardata"`
			Children []struct{} `xml:",any"`
		} `xml:"STATE"`
		FreeMB    []string `xml:"FREE_MB"`
		TotalMB   []string `xml:"TOTAL_MB"`
		Templates []struct {
			Fields []struct{ XMLName xml.Name } `xml:",any"`
		} `xml:"TEMPLATE"`
	}
	if err := xml.Unmarshal(data, &fields); err != nil {
		return datastore, err
	}
	if len(fields.Names) > 1 || len(fields.Types) > 1 || len(fields.DSDrivers) > 1 ||
		len(fields.TMDrivers) > 1 || len(fields.DiskTypes) > 1 || len(fields.Templates) > 1 ||
		len(fields.States) > 1 || len(fields.FreeMB) > 1 || len(fields.TotalMB) > 1 {
		return datastore, fmt.Errorf("%w: datastore %d has repeated authority fields", ErrConflictingAttachmentEvidence, datastoreID)
	}
	if requireState && len(fields.States) == 0 {
		return datastore, fmt.Errorf("%w: datastore %d has no explicit state", ErrConflictingAttachmentEvidence, datastoreID)
	}
	var invalidState bool
	if len(fields.States) == 1 {
		state, err := strconv.Atoi(strings.TrimSpace(fields.States[0].Value))
		invalidState = err != nil || len(fields.States[0].Children) != 0 || (state != datastoreSchema.Ready && state != datastoreSchema.Disable)
		if requireState && invalidState {
			return datastore, fmt.Errorf("%w: datastore %d has invalid state", ErrConflictingAttachmentEvidence, datastoreID)
		}
	}
	if len(fields.Templates) == 1 {
		seen := make(map[string]bool)
		for _, field := range fields.Templates[0].Fields {
			name := field.XMLName.Local
			switch name {
			case "TYPE", cephAttrDiskType, compatibleSysDSAttr, sharedBackendAttr, cephAttrPoolName,
				cephAttrHost, cephAttrUser, cephAttrSecret, cephAttrConf, cephAttrKey, cephAttrBridgeList,
				cephAttrRBDFormat, cephAttrECPoolName, cephFSAttrFSName, cephFSAttrRootPath,
				cephFSAttrSubvolumeGroup, cephFSAttrMountOptions:
				if seen[name] {
					return datastore, fmt.Errorf("%w: datastore %d has repeated template authority field %s", ErrConflictingAttachmentEvidence, datastoreID, name)
				}
				seen[name] = true
			}
		}
	}
	if err := xml.Unmarshal(data, &datastore); err != nil {
		return datastore, fmt.Errorf("%w: datastore %d contains invalid authority metadata", ErrConflictingAttachmentEvidence, datastoreID)
	}
	rootCategory := datastoreCategory(datastore.Type)
	templateCategory := datastoreCategory(getDatastoreAttribute(datastore, "TYPE"))
	if rootCategory != "" && templateCategory != "" && rootCategory != templateCategory {
		return datastore, fmt.Errorf("%w: datastore %d has contradictory categories", ErrConflictingAttachmentEvidence, datastoreID)
	}
	category := normalizeDatastoreCategory(datastore)
	if category == string(datastoreSchema.System) && invalidState {
		return datastore, fmt.Errorf("%w: datastore %d has invalid state", ErrConflictingAttachmentEvidence, datastoreID)
	}
	if category == string(datastoreSchema.Image) {
		if err := validateImageDatastoreDrivers(datastore); err != nil {
			return datastore, err
		}
	}
	if (category == string(datastoreSchema.Image) || category == string(datastoreSchema.System)) &&
		(strings.EqualFold(strings.TrimSpace(datastore.DSMad), datastoreTypeCeph) ||
			strings.EqualFold(strings.TrimSpace(datastore.TMMad), datastoreTypeCeph)) {
		rootType := strings.ToUpper(strings.TrimSpace(datastore.DiskType))
		templateRaw, _ := datastore.Template.GetStr(cephAttrDiskType)
		templateType := strings.ToUpper(strings.TrimSpace(templateRaw))
		if (rootType != "" && rootType != "3" && rootType != cephDiskTypeRBD) ||
			(templateType != "" && templateType != cephDiskTypeRBD) {
			return datastore, fmt.Errorf("%w: datastore %d lacks consistent Ceph RBD disk type", ErrConflictingAttachmentEvidence, datastoreID)
		}
		if rootType != "" || templateType != "" {
			datastore.DiskType = cephDiskTypeRBD
		}
	}
	return datastore, nil
}

func validateImageDatastoreDrivers(datastore datastoreSchema.Datastore) error {
	dsMad := strings.ToLower(strings.TrimSpace(datastore.DSMad))
	tmMad := strings.ToLower(strings.TrimSpace(datastore.TMMad))
	backend := normalizeAllowedDatastoreType(dsMad)
	switch dsMad {
	case "ceph", "fs", "local", "fs_lvm", "fs_lvm_ssh":
		if normalizeAllowedDatastoreType(inferDatastoreType(datastore)) == backend &&
			((tmMad == "" && backend == datastoreTypeLocal) || attachmentTransferMatchesBackend(tmMad, backend)) {
			return nil
		}
	}
	return fmt.Errorf("%w: datastore %d has inconsistent or unsupported image drivers", ErrConflictingAttachmentEvidence, datastore.ID)
}

type DatastoreInventory struct {
	Datastores       []datastoreSchema.Datastore
	Topology         map[int][]int
	Provisioning     map[int]Datastore
	Unverified       map[int]bool
	UnscopedIdentity bool
}

var verificationDatastoreTypes = []string{datastoreTypeLocal, datastoreTypeCeph, datastoreTypeCephFS}

func VerifyProvisioningDatastore(ctx context.Context, ctrl *goca.Controller, id int) (Datastore, error) {
	if ctrl == nil {
		return Datastore{}, fmt.Errorf("datastore %d provider connection is unavailable", id)
	}
	datastores, err := resolveProvisioningDatastores(ctx, ctrl, DatastoreSelectionConfig{
		Identifiers:  []string{strconv.Itoa(id)},
		AllowedTypes: verificationDatastoreTypes,
	})
	if err != nil {
		return Datastore{}, err
	}
	return datastores[0], nil
}

func ReadDatastoreInventory(ctx context.Context, ctrl *goca.Controller) (DatastoreInventory, error) {
	rows, err := readDatastoreAuthorityPool(ctx, ctrl)
	if errors.Is(err, errUnscopedDatastoreIdentity) {
		return DatastoreInventory{UnscopedIdentity: true}, nil
	}
	if err != nil {
		return DatastoreInventory{}, err
	}
	inventory := DatastoreInventory{
		Datastores:   make([]datastoreSchema.Datastore, 0, len(rows)),
		Topology:     make(map[int][]int),
		Provisioning: make(map[int]Datastore),
		Unverified:   make(map[int]bool),
	}
	seen := make(map[int]bool, len(rows))
	allowedTypes := normalizeAllowedDatastoreTypes(verificationDatastoreTypes)
	for _, row := range rows {
		for _, value := range row.IDs {
			id, _ := strconv.Atoi(strings.TrimSpace(value.Value))
			if seen[id] {
				continue
			}
			seen[id] = true
			datastore, err := selectDatastoreAuthority(rows, id, true)
			if err != nil {
				inventory.Unverified[id] = true
				continue
			}
			declared, err := compatibleSystemDatastores(datastore)
			if err != nil {
				inventory.Unverified[id] = true
				continue
			}
			inventory.Datastores = append(inventory.Datastores, datastore)
			inventory.Topology[id], _ = verifiedSystemDatastores(datastore, rows, declared, nil)
			if candidate, err := provisioningDatastore(datastore, strconv.Itoa(id), allowedTypes, true); err == nil {
				candidate.CompatibleSystemDatastores = inventory.Topology[id]
				inventory.Provisioning[id] = candidate
			}
		}
	}
	return inventory, nil
}

func ReadProvisioningDatastoreResolver(ctx context.Context, ctrl *goca.Controller) (func(DatastoreSelectionConfig) ([]Datastore, error), error) {
	return readDatastoreResolverWithRuntime(ctx, ctrl, true, nil)
}

func ReadDatastoreAuditResolver(ctx context.Context, ctrl *goca.Controller) (func(DatastoreSelectionConfig) ([]Datastore, error), error) {
	return readDatastoreResolverWithRuntime(ctx, ctrl, false, nil)
}

func readDatastoreResolverWithRuntime(ctx context.Context, ctrl *goca.Controller, forProvisioning bool, runtime *datastoreSelectionRuntime) (func(DatastoreSelectionConfig) ([]Datastore, error), error) {
	rows, err := readDatastoreAuthorityPool(ctx, ctrl)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []datastoreAuthorityXML{}
	}
	return func(selection DatastoreSelectionConfig) ([]Datastore, error) {
		resolved, err := resolveDatastores(nil, selection, rows, forProvisioning)
		if err != nil {
			return nil, err
		}
		ordered, err := orderDatastores(resolved, selection.Policy, runtime)
		if err != nil {
			return nil, err
		}
		preferred := selection.PreferredSystemDatastores
		if len(preferred) > 0 {
			rank := func(candidate Datastore) int {
				for index, id := range preferred {
					if (len(selection.RequiredSystemDatastores) == 0 || slices.Contains(selection.RequiredSystemDatastores, id)) &&
						slices.Contains(candidate.CompatibleSystemDatastores, id) {
						return index
					}
				}
				return len(preferred)
			}
			sort.SliceStable(ordered, func(i, j int) bool { return rank(ordered[i]) < rank(ordered[j]) })
		}
		return ordered, nil
	}, nil
}

func resolveProvisioningDatastores(ctx context.Context, ctrl *goca.Controller, selection DatastoreSelectionConfig) ([]Datastore, error) {
	return resolveProvisioningDatastoresWithRuntime(ctx, ctrl, selection, nil)
}

func resolveProvisioningDatastoresWithRuntime(ctx context.Context, ctrl *goca.Controller, selection DatastoreSelectionConfig, runtime *datastoreSelectionRuntime) ([]Datastore, error) {
	resolve, err := readDatastoreResolverWithRuntime(ctx, ctrl, true, runtime)
	if err != nil {
		return nil, fmt.Errorf("failed to get datastores info: %w", err)
	}
	return resolve(selection)
}

func selectProvisioningDatastore(rows []datastoreAuthorityXML, identifier string) (datastoreSchema.Datastore, error) {
	identifier = strings.TrimSpace(identifier)
	if strings.EqualFold(identifier, "default") {
		id := -1
		for _, row := range rows {
			if !slices.Contains(row.Names, "default") {
				continue
			}
			if id >= 0 || len(row.IDs) != 1 || len(row.Names) != 1 {
				return datastoreSchema.Datastore{}, fmt.Errorf("%w: default datastore alias is ambiguous", ErrConflictingAttachmentEvidence)
			}
			id, _ = strconv.Atoi(strings.TrimSpace(row.IDs[0].Value))
		}
		if id >= 0 {
			return selectDatastoreAuthority(rows, id, true)
		}
		return datastoreSchema.Datastore{}, &datastoreConfigError{message: "default datastore alias was requested but no datastore named \"default\" exists"}
	}
	id, err := parseDatastoreIdentifier(identifier)
	if err != nil {
		return datastoreSchema.Datastore{}, err
	}
	return selectDatastoreAuthority(rows, id, true)
}

func ReadSystemDatastoreResolver(ctx context.Context, ctrl *goca.Controller) (func(int) (datastoreSchema.Datastore, error), error) {
	rows, err := readDatastoreAuthorityPool(ctx, ctrl)
	if err != nil {
		return nil, err
	}
	return func(id int) (datastoreSchema.Datastore, error) {
		return selectSystemDatastoreAuthority(rows, id)
	}, nil
}

func selectSystemDatastoreAuthority(rows []datastoreAuthorityXML, id int) (datastoreSchema.Datastore, error) {
	system, err := selectDatastoreAuthority(rows, id, false)
	if err == nil && (normalizeDatastoreCategory(system) != string(datastoreSchema.System) || strings.TrimSpace(system.TMMad) == "") {
		err = fmt.Errorf("%w: datastore %d lacks system category or transfer driver evidence", ErrConflictingAttachmentEvidence, id)
	}
	return system, err
}

func verifiedSystemDatastores(candidate datastoreSchema.Datastore, rows []datastoreAuthorityXML, declared, required []int) ([]int, error) {
	var effective []int
	var conflict error
	for _, id := range declared {
		system, err := selectSystemDatastoreAuthority(rows, id)
		if err != nil {
			if errors.Is(err, ErrConflictingAttachmentEvidence) && slices.Contains(required, id) {
				conflict = err
			}
			continue
		}
		if validateAttachmentDatastorePair(candidate, system) == nil {
			effective = append(effective, id)
		}
	}
	sort.Ints(effective)
	return slices.Compact(effective), conflict
}

// CloseClientErrorResponse releases HTTP error bodies left open by GOCA.
func CloseClientErrorResponse(err error) {
	var clientErr *gocaerrors.ClientError
	if errors.As(err, &clientErr) {
		if response := clientErr.GetHTTPResponse(); response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
	}
}
