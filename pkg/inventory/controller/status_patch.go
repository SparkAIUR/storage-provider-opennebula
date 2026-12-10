package controller

import (
	"context"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

func (s *Syncer) patchStatusMerge(ctx context.Context, obj, base ctrlclient.Object) error {
	return s.client.Status().Patch(ctx, obj, ctrlclient.MergeFrom(base))
}

func (s *Syncer) patchStatusMergeOptimistic(ctx context.Context, obj, base ctrlclient.Object) error {
	return s.client.Status().Patch(ctx, obj, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{}))
}

func (s *Syncer) patchObjectMergeOptimistic(ctx context.Context, obj, base ctrlclient.Object) error {
	return s.client.Patch(ctx, obj, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{}))
}

func newCondition(conditionType string, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
}

// carryConditionTransitions keeps the recorded lastTransitionTime of every
// condition whose status did not change. newCondition stamps the current time,
// so without this an unchanged observation would report a transition and force
// a status write on every resync.
func carryConditionTransitions(previous, next []metav1.Condition) {
	for i := range next {
		for _, recorded := range previous {
			if recorded.Type == next[i].Type {
				if recorded.Status == next[i].Status && !recorded.LastTransitionTime.IsZero() {
					next[i].LastTransitionTime = recorded.LastTransitionTime
				}
				break
			}
		}
	}
}

func boolCondition(value bool) metav1.ConditionStatus {
	if value {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

func boolReason(value bool, whenTrue, whenFalse string) string {
	if value {
		return whenTrue
	}
	return whenFalse
}

func boolMessage(value bool, whenTrue, whenFalse string) string {
	if value {
		return whenTrue
	}
	return whenFalse
}
