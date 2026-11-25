package controller

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	benchmarkAutoOrigin   = "storage-provider.opennebula.sparkaiur.io/benchmark-auto-origin"
	benchmarkAutoConsumed = "Auto benchmark expanded: "
	benchmarkAutoHandoff  = "storage-provider.opennebula.sparkaiur.io/benchmark-auto-handoff"
)

func autoBenchmarkOrigin(item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) string {
	return fmt.Sprintf("%s/%d", item.UID, item.Generation)
}

func autoBenchmarkName(datastoreID int, origin string) string {
	key := sha256.Sum256([]byte(origin))
	return fmt.Sprintf("ds-%d-%x", datastoreID, key[:12])
}

func autoBenchmarkReceiptUID(item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, name string) (types.UID, error) {
	origin := autoBenchmarkOrigin(item)
	receipt, recorded := strings.CutPrefix(item.Status.Message, benchmarkAutoConsumed+origin+"/")
	if !recorded {
		return "", nil
	}
	childName, uid, found := strings.Cut(receipt, "/")
	if !found || childName != name || uid == "" || strings.Contains(uid, "/") {
		return "", fmt.Errorf("auto benchmark receipt for %s is invalid", origin)
	}
	return types.UID(uid), nil
}

func (s *Syncer) expandAutoBenchmarkRun(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	if !item.DeletionTimestamp.IsZero() {
		return nil
	}
	id := ptr.Deref(item.Spec.DatastoreID, -1)
	if id < 0 {
		return s.recordRejectedBenchmark(ctx, item, "auto benchmark runs require a nonnegative spec.datastoreID")
	}
	if item.UID == "" || item.ResourceVersion == "" {
		return fmt.Errorf("auto benchmark request identity is incomplete")
	}
	origin := autoBenchmarkOrigin(item)
	name := autoBenchmarkName(id, origin)
	if uid, err := autoBenchmarkReceiptUID(item, name); err != nil {
		return err
	} else if uid != "" {
		return s.settleAutoBenchmark(ctx, item, name, uid)
	}

	spec := item.DeepCopy().Spec
	if strings.TrimSpace(spec.Size) == "" {
		spec.Size = "1Gi"
	}
	child := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	key := ctrlclient.ObjectKey{Name: name}
	if err := s.apiReader.Get(ctx, key, child); apierrors.IsNotFound(err) {
		_, message, err := s.admitBenchmarkWrite(ctx, item, nil, nil)
		if errors.Is(err, opennebula.ErrCephFSInventoryValidationDisabled) {
			return s.recordRejectedBenchmark(ctx, item, err.Error())
		}
		if err != nil {
			return err
		}
		if message != "" {
			return s.recordRejectedBenchmark(ctx, item, message)
		}
		child = &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Annotations: map[string]string{benchmarkAutoOrigin: origin},
				Finalizers: []string{benchmarkAutoHandoff},
			},
			Spec: spec,
		}
		if err := s.client.Create(ctx, child); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return err
			}
			if err := s.apiReader.Get(ctx, key, child); err != nil {
				return err
			}
		}
	} else if err != nil {
		return err
	}

	if child.UID == "" || len(child.OwnerReferences) != 0 || child.Annotations[benchmarkAutoOrigin] != origin ||
		!apiequality.Semantic.DeepEqual(child.Spec, spec) {
		return fmt.Errorf("auto benchmark child %s conflicts with request %s; both resources retained", name, origin)
	}
	current := item.DeepCopy()
	current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
		ObservedGeneration: item.Generation,
		Message:            benchmarkAutoConsumed + origin + "/" + name + "/" + string(child.UID),
	}
	if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	return s.settleAutoBenchmark(ctx, current, name, child.UID)
}

func (s *Syncer) settleAutoBenchmark(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, name string, uid types.UID) error {
	child := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: name}, child); err == nil {
		if child.UID != uid || child.Annotations[benchmarkAutoOrigin] != autoBenchmarkOrigin(item) {
			return fmt.Errorf("auto benchmark child %s differs from the recorded receipt", name)
		}
		if err := s.releaseAutoBenchmarkHandoff(ctx, child); err != nil {
			return err
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	return ctrlclient.IgnoreNotFound(s.client.Delete(ctx, item, ctrlclient.Preconditions{UID: &item.UID, ResourceVersion: &item.ResourceVersion}))
}

func (s *Syncer) reconcileHeldAutoBenchmark(ctx context.Context, child *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	origin := child.Annotations[benchmarkAutoOrigin]
	uid, generation, found := strings.Cut(origin, "/")
	gen, err := strconv.ParseInt(generation, 10, 64)
	id, idErr := strconv.Atoi(strings.SplitN(strings.TrimPrefix(child.Name, "ds-"), "-", 2)[0])
	if !found || uid == "" || err != nil || gen < 0 || idErr != nil || id < 0 ||
		child.ResourceVersion == "" || child.Name != autoBenchmarkName(id, origin) || len(child.OwnerReferences) != 0 {
		return fmt.Errorf("auto benchmark child %s has no exact handoff origin", child.Name)
	}
	parent := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: "auto"}, parent); err == nil {
		if parent.UID == "" || parent.ResourceVersion == "" {
			return fmt.Errorf("auto benchmark parent identity is incomplete")
		}
		if autoBenchmarkOrigin(parent) == origin {
			consumed, err := autoBenchmarkReceiptUID(parent, child.Name)
			if err != nil {
				return err
			}
			if consumed == child.UID {
				return s.releaseAutoBenchmarkHandoff(ctx, child)
			}
			if parent.DeletionTimestamp.IsZero() && consumed == "" {
				return nil
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	if child.DeletionTimestamp.IsZero() {
		return ctrlclient.IgnoreNotFound(s.client.Delete(ctx, child, ctrlclient.Preconditions{UID: &child.UID, ResourceVersion: &child.ResourceVersion}))
	}
	return s.releaseAutoBenchmarkHandoff(ctx, child)
}

func (s *Syncer) releaseAutoBenchmarkHandoff(ctx context.Context, child *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	if !hasString(child.Finalizers, benchmarkAutoHandoff) {
		return nil
	}
	current := child.DeepCopy()
	current.Finalizers = removeString(current.Finalizers, benchmarkAutoHandoff)
	return ctrlclient.IgnoreNotFound(s.client.Patch(ctx, current, ctrlclient.MergeFromWithOptions(child, ctrlclient.MergeFromWithOptimisticLock{})))
}
