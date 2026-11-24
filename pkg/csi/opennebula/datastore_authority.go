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

type datastoreAuthorityXML struct {
	IDs  []string `xml:"ID"`
	Body string   `xml:",innerxml"`
}

func readDatastoreAuthorityPool(ctx context.Context, ctrl *goca.Controller) ([]datastoreAuthorityXML, error) {
	response, err := ctrl.Client.DatastorePoolInfo(ctx)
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

func selectDatastoreAuthority(rows []datastoreAuthorityXML, datastoreID int) (datastoreSchema.Datastore, error) {
	var datastore datastoreSchema.Datastore
	var selected *datastoreAuthorityXML
	for _, row := range rows {
		matching, unknown := false, len(row.IDs) == 0
		for _, raw := range row.IDs {
			id, err := strconv.Atoi(strings.TrimSpace(raw))
			matching = matching || (err == nil && id == datastoreID)
			unknown = unknown || err != nil || id < 0
		}
		if unknown || (matching && (selected != nil || len(row.IDs) != 1)) {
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
		States    []string `xml:"STATE"`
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
	return datastore, nil
}

// readVerifiedDatastorePool reads the datastore pool once and checks each
// row's raw identity, since GoCA decodes ID and NAME as scalars and would
// silently keep one of several values. identifiers are the numeric IDs and
// aliases the caller will resolve.
//
//   - A row with a missing or unparseable ID could be any datastore, so the
//     whole pool is refused.
//   - A row listing several IDs is refused when one of them, or the requested
//     "default" alias by its name, is requested. A claim on another row's ID is
//     kept as a duplicate of that ID; other claims are dropped as unverified.
//   - When "default" is requested, a row with repeated NAME elements that
//     include "default" is refused because it could decide the alias.
//
// The decoded pool comes from the same response that was verified.
func readVerifiedDatastorePool(ctx context.Context, ctrl *goca.Controller, identifiers []string) ([]datastoreSchema.Datastore, []datastoreAuthorityXML, error) {
	aliasRequested := false
	requested := make(map[int]struct{}, len(identifiers))
	for _, identifier := range identifiers {
		trimmed := strings.TrimSpace(identifier)
		if strings.EqualFold(trimmed, "default") {
			aliasRequested = true
			continue
		}
		if id, err := strconv.Atoi(trimmed); err == nil {
			requested[id] = struct{}{}
		}
	}
	response, err := ctrl.Client.DatastorePoolInfo(ctx)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, nil, ctxErr
	}
	if err != nil {
		return nil, nil, err
	}
	body := []byte(response.Body())
	var raw struct {
		Rows []struct {
			IDs   []string `xml:"ID"`
			Names []string `xml:"NAME"`
			Body  string   `xml:",innerxml"`
		} `xml:"DATASTORE"`
	}
	if err := xml.Unmarshal(body, &raw); err != nil {
		return nil, nil, err
	}
	authority := make([]datastoreAuthorityXML, 0, len(raw.Rows))
	for _, row := range raw.Rows {
		authority = append(authority, datastoreAuthorityXML{IDs: row.IDs, Body: row.Body})
	}
	keep := make([]bool, len(raw.Rows))
	multi := make(map[int][]int)
	for i, row := range raw.Rows {
		if len(row.IDs) == 0 {
			return nil, nil, fmt.Errorf("%w: datastore pool row has no ID", ErrConflictingAttachmentEvidence)
		}
		ids := make([]int, 0, len(row.IDs))
		for _, rawID := range row.IDs {
			id, err := strconv.Atoi(strings.TrimSpace(rawID))
			if err != nil || id < 0 {
				return nil, nil, fmt.Errorf("%w: datastore pool row identity %q is unverified", ErrConflictingAttachmentEvidence, rawID)
			}
			ids = append(ids, id)
		}
		if aliasRequested && slices.Contains(row.Names, "default") && (len(row.Names) > 1 || len(ids) > 1) {
			return nil, nil, fmt.Errorf("%w: datastore %v has repeated identity and may claim the default alias", ErrConflictingAttachmentEvidence, ids)
		}
		if len(ids) > 1 {
			for _, id := range ids {
				if _, ok := requested[id]; ok {
					return nil, nil, fmt.Errorf("%w: datastore %d shares a pool row with IDs %v", ErrConflictingAttachmentEvidence, id, ids)
				}
			}
			multi[i] = ids
			continue
		}
		keep[i] = true
	}
	var pool datastoreSchema.Pool
	if err := xml.Unmarshal(body, &pool); err != nil {
		return nil, nil, err
	}
	if len(pool.Datastores) != len(raw.Rows) {
		return nil, nil, fmt.Errorf("%w: datastore pool rows could not be aligned", ErrConflictingAttachmentEvidence)
	}
	verified := make([]datastoreSchema.Datastore, 0, len(pool.Datastores))
	present := make(map[int]struct{}, len(pool.Datastores))
	for i, datastore := range pool.Datastores {
		if keep[i] {
			verified = append(verified, datastore)
			present[datastore.ID] = struct{}{}
		}
	}
	// A multi-ID row that also claims a real datastore's ID is kept as an
	// explicit duplicate of that ID, so the shared duplicate refusal for
	// requested IDs, the default alias and system-datastore compatibility
	// applies instead of the claim being silently dropped.
	for i, ids := range multi {
		for _, id := range ids {
			if _, ok := present[id]; ok {
				claim := pool.Datastores[i]
				claim.ID = id
				verified = append(verified, claim)
			}
		}
	}
	return verified, authority, nil
}

func verifiedSystemDatastores(candidate datastoreSchema.Datastore, rows []datastoreAuthorityXML, required []int) ([]int, error) {
	var effective []int
	var conflict error
	for _, id := range compatibleSystemDatastores(candidate) {
		system, err := selectDatastoreAuthority(rows, id)
		if err == nil && (normalizeDatastoreCategory(system) != string(datastoreSchema.System) || strings.TrimSpace(system.TMMad) == "") {
			err = fmt.Errorf("%w: datastore %d lacks system category or transfer driver evidence", ErrConflictingAttachmentEvidence, id)
		}
		if err != nil {
			if errors.Is(err, ErrConflictingAttachmentEvidence) && slices.Contains(required, id) {
				conflict = err
			}
			continue
		}
		if ValidateImageSystemDatastoreCompatibility(candidate, system) == nil {
			effective = append(effective, id)
		}
	}
	sort.Ints(effective)
	return slices.Compact(effective), conflict
}

// verifyProvisioningCandidates checks each selected candidate's raw pool row
// for repeated authority fields, so a scalar decoder cannot pick one of
// several backend addresses for a create, clone or cleanup.
func verifyProvisioningCandidates(rows []datastoreAuthorityXML, candidates []Datastore) error {
	for _, candidate := range candidates {
		if _, err := selectDatastoreAuthority(rows, candidate.ID); err != nil {
			return err
		}
	}
	return nil
}
