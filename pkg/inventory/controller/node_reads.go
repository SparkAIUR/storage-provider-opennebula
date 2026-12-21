package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	vmSchema "github.com/OpenNebula/one/src/oca/go/src/goca/schemas/vm"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/opennebula"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

const (
	nodeTickTimeout    = 27 * time.Second
	nodePublishReserve = 5 * time.Second
	inventoryVMTimeout = 4 * time.Second
	inventoryVMWorkers = 3
	inventoryVMMethod  = "one.vmpool.infoextended"
)

type inventoryVMJob struct {
	index, id int
	name      string
}
type inventoryVMResult struct {
	vm            *vmSchema.VM
	resolutionErr error
	readErr       error // Unavailable evidence must preserve the last observation.
	integrityErr  error // Contradictory evidence must clear owned topology.
}

func providerError(method, stage string, err error) error {
	return &telemetry.BoundaryError{Source: "opennebula", Operation: method, Stage: stage, Cause: err, Transient: transientInventoryError(err)}
}

func (s *Syncer) readInventoryVM(parent context.Context, job inventoryVMJob) inventoryVMResult {
	// Start the total budget at dequeue, including retries and XML decoding.
	ctx, cancel := context.WithTimeout(parent, inventoryVMTimeout)
	defer cancel()
	body, err := inventoryPointRead(ctx, func(call context.Context) ([]byte, error) {
		response, err := s.ctrl.Client.VMPoolInfoExtended(call, parameters.PoolWhoAll, job.id, job.id, -1, "")
		opennebula.CloseClientErrorResponse(err)
		if call.Err() != nil {
			return nil, call.Err()
		}
		if err != nil {
			return nil, err
		}
		if response == nil {
			return nil, errors.New("empty extended VM pool response")
		}
		return []byte(response.Body()), nil
	})
	if err != nil {
		return inventoryVMResult{readErr: providerError(inventoryVMMethod, "rpc", err)}
	}
	vm, err := opennebula.DecodeInventoryPoolObservation(body, job.id, job.name)
	if ctx.Err() != nil {
		return inventoryVMResult{readErr: providerError(inventoryVMMethod, "decode", ctx.Err())}
	}
	if err != nil {
		return inventoryVMResult{integrityErr: providerError(inventoryVMMethod, "decode", err)}
	}
	return inventoryVMResult{vm: vm}
}

// The caller owns the resolver and all Kubernetes state. Workers only read
// immutable jobs and write their own result slot. No results survive the tick.
func (s *Syncer) readNodeVMs(ctx context.Context, items []inventoryv1alpha1.OpenNebulaNode, nodes map[string]corev1.Node, resolver *vmPoolResolver) []inventoryVMResult {
	results := make([]inventoryVMResult, len(items))
	jobs := make(chan inventoryVMJob, len(items))
	for i, item := range items {
		if _, ok := nodes[item.Name]; !ok {
			continue
		}
		name := item.Spec.OpenNebulaVMName
		if strings.TrimSpace(name) == "" {
			name = item.Name
		}
		id, _, err := resolver.resolve(ctx, name)
		if err != nil {
			var duplicate *opennebula.VMDuplicateNameError
			switch {
			case errors.As(err, &duplicate), errors.Is(err, opennebula.ErrConflictingAttachmentEvidence):
				results[i].integrityErr = providerError("one.vmpool.info", "decode", err)
			case resolver.incompleteNames:
				results[i].readErr = providerError("one.vmpool.info", "decode", fmt.Errorf("unverified VM pool: %w", err))
			default:
				results[i].resolutionErr = err
			}
			continue
		}
		jobs <- inventoryVMJob{index: i, id: id, name: name}
	}
	close(jobs)
	var wg sync.WaitGroup
	for range min(inventoryVMWorkers, len(jobs)) {
		wg.Go(func() {
			for job := range jobs {
				results[job.index] = s.readInventoryVM(ctx, job)
			}
		})
	}
	wg.Wait()
	return results
}
