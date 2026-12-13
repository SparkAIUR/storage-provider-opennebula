package controller

import (
	"context"
	"encoding/xml"
	"fmt"
	"strconv"
	"strings"

	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	datastoreSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/datastore"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	crlog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

func registerOrphanImageGauge() (*prometheus.GaugeVec, error) {
	gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "opennebula_csi_inventory_orphan_images",
		Help: "Idle CSI-owned OpenNebula images without a matching PV in this cluster at the last successful audit.",
	}, []string{"datastore_id", "datastore_name"})
	return gauge, metrics.Registry.Register(gauge)
}

// Orphans are candidates for operator review only. Image pools may span clusters.
func (s *Syncer) auditOrphanImages(ctx context.Context, pvs []corev1.PersistentVolume, datastores map[int]datastoreSchema.Datastore) error {
	response, err := s.ctrl.Client.ImagePoolInfo(ctx, parameters.PoolWhoAll, -1, -1)
	if err != nil {
		return err
	}
	var pool struct {
		XMLName xml.Name `xml:"IMAGE_POOL"`
		Images  []struct {
			ID          *int   `xml:"ID"`
			Name        string `xml:"NAME"`
			Owner       string `xml:"TEMPLATE>OWNER"`
			RunningVMs  *int   `xml:"RUNNING_VMS"`
			DatastoreID *int   `xml:"DATASTORE_ID"`
			Datastore   string `xml:"DATASTORE"`
		} `xml:"IMAGE"`
	}
	if err := xml.Unmarshal([]byte(response.Body()), &pool); err != nil {
		return err
	}
	names := make(map[string]bool, len(pvs))
	ids := make(map[string]bool, len(pvs))
	for i := range pvs {
		pv := &pvs[i]
		names[pv.Name] = true
		if csi := pv.Spec.CSI; csi != nil {
			handle := strings.TrimSpace(csi.VolumeHandle)
			names[handle] = true
			ids[handle] = true
			for _, key := range []string{"imageID", "opennebulaImageID", opennebula.ValidationImageIDAttribute} {
				ids[strings.TrimSpace(csi.VolumeAttributes[key])] = true
			}
		}
	}

	counts := make(map[int]int)
	dsNames := make(map[int]string)
	for id, ds := range datastores {
		dsNames[id] = ds.Name
		if opennebula.NormalizeDatastore(ds).Category == string(datastoreSchema.Image) {
			counts[id] = 0
		}
	}
	var orphans []string
	for _, image := range pool.Images {
		if image.Owner != validationCSIProvisioner {
			continue
		}
		if image.RunningVMs == nil || *image.RunningVMs < 0 || image.ID == nil || *image.ID < 0 || strings.TrimSpace(image.Name) == "" {
			return fmt.Errorf("incomplete identity or RUNNING_VMS for CSI image %q", image.Name)
		}
		if *image.RunningVMs != 0 || names[image.Name] || ids[strconv.Itoa(*image.ID)] {
			continue
		}
		if image.DatastoreID == nil || *image.DatastoreID < 0 {
			return fmt.Errorf("missing datastore ID for CSI image %d", *image.ID)
		}
		id := *image.DatastoreID
		if dsNames[id] == "" {
			dsNames[id] = image.Datastore
		}
		counts[id]++
		orphans = append(orphans, fmt.Sprintf("%d/%s", *image.ID, image.Name))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Remove labels for datastores that were renamed or removed.
	s.orphanImages.Reset()
	for id, count := range counts {
		s.orphanImages.WithLabelValues(strconv.Itoa(id), dsNames[id]).Set(float64(count))
	}
	crlog.FromContext(ctx).Info("audited idle CSI images against cluster PVs", "orphanCount", len(orphans), "orphanImages", orphans)
	return nil
}
