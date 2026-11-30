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

func isAutoBenchmarkChildName(name, origin string) bool {
	rawID, _, _ := strings.Cut(strings.TrimPrefix(name, "ds-"), "-")
	id, err := strconv.Atoi(rawID)
	return err == nil && id >= 0 && name == autoBenchmarkName(id, origin)
}

type autoBenchmarkReceipt struct {
	origin string
	name   string
	uid    types.UID
}

func readAutoBenchmarkReceipt(item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) (*autoBenchmarkReceipt, error) {
	value, recorded := strings.CutPrefix(item.Status.Message, benchmarkAutoConsumed)
	if !recorded {
		return nil, nil
	}
	generation := item.Status.ObservedGeneration
	origin := fmt.Sprintf("%s/%d", item.UID, generation)
	remainder, matches := strings.CutPrefix(value, origin+"/")
	name, uid, found := strings.Cut(remainder, "/")
	if !matches || !found || generation < 0 || generation > item.Generation ||
		!isAutoBenchmarkChildName(name, origin) || uid == "" || strings.Contains(uid, "/") ||
		(generation == item.Generation && name != autoBenchmarkName(ptr.Deref(item.Spec.DatastoreID, -1), origin)) {
		return nil, fmt.Errorf("auto benchmark receipt for %s is invalid", origin)
	}
	return &autoBenchmarkReceipt{origin: origin, name: name, uid: types.UID(uid)}, nil
}

func (s *Syncer) expandAutoBenchmarkRun(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	if !item.DeletionTimestamp.IsZero() {
		return nil
	}
	if item.UID == "" || item.ResourceVersion == "" {
		return fmt.Errorf("auto benchmark request identity is incomplete")
	}
	origin := autoBenchmarkOrigin(item)
	if receipt, err := readAutoBenchmarkReceipt(item); err != nil {
		return err
	} else if receipt != nil {
		if err := s.settleAutoBenchmark(ctx, item, *receipt); err != nil || receipt.origin == origin {
			return err
		}
	}
	if item.Status.ObservedGeneration == item.Generation && isTerminalValidationPhase(item.Status.Phase) {
		return nil
	}
	id := ptr.Deref(item.Spec.DatastoreID, -1)
	if id < 0 {
		return s.recordRejectedBenchmark(ctx, item, "auto benchmark runs require a nonnegative spec.datastoreID")
	}
	name := autoBenchmarkName(id, origin)

	spec := item.DeepCopy().Spec
	if strings.TrimSpace(spec.Size) == "" {
		spec.Size = "1Gi"
	}
	child := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	key := ctrlclient.ObjectKey{Name: name}
	if err := s.apiReader.Get(ctx, key, child); apierrors.IsNotFound(err) {
		if _, err := canonicalValidationFIOArgs(spec.FioArgs); err != nil {
			return s.recordRejectedBenchmark(ctx, item, err.Error())
		}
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

	cancelled := !child.DeletionTimestamp.IsZero() && hasString(child.Finalizers, benchmarkAutoHandoff)
	if child.UID == "" || child.ResourceVersion == "" || len(child.OwnerReferences) != 0 || child.Annotations[benchmarkAutoOrigin] != origin ||
		(!cancelled && !apiequality.Semantic.DeepEqual(child.Spec, spec)) {
		return fmt.Errorf("auto benchmark child %s conflicts with request %s; both resources retained", name, origin)
	}
	if err := verifyHeldAutoBenchmarkGeneration(child); err != nil {
		return err
	}
	current := item.DeepCopy()
	current.Status = inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRunStatus{
		ObservedGeneration: item.Generation,
		Message:            benchmarkAutoConsumed + origin + "/" + name + "/" + string(child.UID),
	}
	if err := s.client.Status().Patch(ctx, current, ctrlclient.MergeFromWithOptions(item, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	return s.settleAutoBenchmark(ctx, current, autoBenchmarkReceipt{origin: origin, name: name, uid: child.UID})
}

func (s *Syncer) settleAutoBenchmark(ctx context.Context, item *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun, receipt autoBenchmarkReceipt) error {
	child := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: receipt.name}, child); err == nil {
		if child.UID != receipt.uid || child.Annotations[benchmarkAutoOrigin] != receipt.origin || len(child.OwnerReferences) != 0 {
			return fmt.Errorf("auto benchmark child %s differs from the recorded receipt", receipt.name)
		}
		if err := s.releaseAutoBenchmarkHandoff(ctx, child); err != nil {
			return err
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	if receipt.origin != autoBenchmarkOrigin(item) {
		return nil
	}
	return ctrlclient.IgnoreNotFound(s.client.Delete(ctx, item, ctrlclient.Preconditions{UID: &item.UID, ResourceVersion: &item.ResourceVersion}))
}

func (s *Syncer) reconcileHeldAutoBenchmark(ctx context.Context, child *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	origin := child.Annotations[benchmarkAutoOrigin]
	uid, generation, found := strings.Cut(origin, "/")
	gen, err := strconv.ParseInt(generation, 10, 64)
	if !found || uid == "" || err != nil || gen < 0 ||
		child.ResourceVersion == "" || !isAutoBenchmarkChildName(child.Name, origin) || len(child.OwnerReferences) != 0 {
		return fmt.Errorf("auto benchmark child %s has no exact handoff origin", child.Name)
	}
	parent := &inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun{}
	if err := s.apiReader.Get(ctx, ctrlclient.ObjectKey{Name: "auto"}, parent); err == nil {
		if parent.UID == "" || parent.ResourceVersion == "" {
			return fmt.Errorf("auto benchmark parent identity is incomplete")
		}
		receipt, err := readAutoBenchmarkReceipt(parent)
		if err != nil {
			return err
		}
		if receipt != nil && (receipt.origin == origin || receipt.name == child.Name) {
			if receipt.origin != origin || receipt.name != child.Name || receipt.uid != child.UID {
				return fmt.Errorf("auto benchmark child %s differs from the recorded receipt", child.Name)
			}
			return s.releaseAutoBenchmarkHandoff(ctx, child)
		}
		if autoBenchmarkOrigin(parent) == origin && parent.DeletionTimestamp.IsZero() {
			return nil
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	if child.DeletionTimestamp.IsZero() {
		if err := verifyHeldAutoBenchmarkGeneration(child); err != nil {
			return err
		}
		return ctrlclient.IgnoreNotFound(s.client.Delete(ctx, child, ctrlclient.Preconditions{UID: &child.UID, ResourceVersion: &child.ResourceVersion}))
	}
	return s.releaseAutoBenchmarkHandoff(ctx, child)
}

func (s *Syncer) releaseAutoBenchmarkHandoff(ctx context.Context, child *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	if !hasString(child.Finalizers, benchmarkAutoHandoff) {
		return nil
	}
	if err := verifyHeldAutoBenchmarkGeneration(child); err != nil {
		return err
	}
	current := child.DeepCopy()
	current.Finalizers = removeString(current.Finalizers, benchmarkAutoHandoff)
	return ctrlclient.IgnoreNotFound(s.client.Patch(ctx, current, ctrlclient.MergeFromWithOptions(child, ctrlclient.MergeFromWithOptimisticLock{})))
}

func verifyHeldAutoBenchmarkGeneration(child *inventoryv1alpha1.OpenNebulaDatastoreBenchmarkRun) error {
	if child.DeletionTimestamp.IsZero() && child.Generation != 1 && hasString(child.Finalizers, benchmarkAutoHandoff) {
		return fmt.Errorf("auto benchmark child %s changed from its creation generation; resources retained", child.Name)
	}
	return nil
}
