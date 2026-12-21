package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/OpenNebula/one/src/oca/go/src/goca/parameters"
	"github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/telemetry"
	inventoryv1alpha1 "github.com/SparkAIUR/storage-provider-opennebula/pkg/inventory/apis/storageprovider/v1alpha1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestInventoryReadBudgets(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	_, err := inventoryRead(ctx, func(call context.Context) (int, error) {
		deadline, ok := call.Deadline()
		require.True(t, ok)
		require.Greater(t, time.Until(deadline), 2100*time.Millisecond)
		require.LessOrEqual(t, time.Until(deadline), 10*time.Second)
		return 1, nil
	})
	require.NoError(t, err)
	share, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer stop()
	_, err = inventoryPointRead(share, func(call context.Context) (int, error) {
		deadline, _ := call.Deadline()
		want, _ := share.Deadline()
		require.Equal(t, want, deadline, "the shared cutoff takes precedence")
		return 1, nil
	})
	require.NoError(t, err)
	_, err = inventoryPointRead(ctx, func(call context.Context) (int, error) {
		deadline, ok := call.Deadline()
		require.True(t, ok)
		require.Greater(t, time.Until(deadline), 3*time.Second)
		require.LessOrEqual(t, time.Until(deadline), 4*time.Second)
		return 1, nil
	})
	require.NoError(t, err)
}

func TestInventoryReadRetryPolicy(t *testing.T) {
	for _, tc := range []struct {
		err   error
		calls int
	}{
		{errors.New("invalid XML"), 1},
		{context.Canceled, 1},
		{&gocaerrors.ResponseError{Code: gocaerrors.OneAuthenticationError, Msg: "authentication failed"}, 1},
		{&gocaerrors.ResponseError{Code: gocaerrors.OneActionError, Msg: "invalid action"}, 1},
		{&gocaerrors.ClientError{Code: gocaerrors.ClientReqHTTP, Msg: "x509: unknown authority"}, 1},
		{&gocaerrors.ClientError{Code: gocaerrors.ClientRespHTTP, HttpResp: &http.Response{StatusCode: 403}}, 1},
		{&gocaerrors.ClientError{Code: gocaerrors.ClientRespHTTP, HttpResp: &http.Response{StatusCode: 503}}, 3},
		{fmt.Errorf("lookup: %w", context.DeadlineExceeded), 3},
		{&gocaerrors.ClientError{Code: gocaerrors.ClientReqHTTP, Err: errors.New("lookup one: i/o timeout")}, 3},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			calls := 0
			_, err := inventoryRead(t.Context(), func(context.Context) (int, error) { calls++; return 0, tc.err })
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.calls, calls)
		})
	}
}

type slowPoolClient struct {
	goca.RPCCaller
	calls int
}

func (c *slowPoolClient) VMPoolInfo(ctx context.Context, filter, start, end, state int, query string) (*goca.Response, error) {
	c.calls++
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(2100 * time.Millisecond):
		return c.RPCCaller.VMPoolInfo(ctx, filter, start, end, state, query)
	}
}

func TestNodeSyncSlowPoolSharedAcrossLookups(t *testing.T) {
	s, _, _, _ := statusWriteFixture(t)
	client := &slowPoolClient{RPCCaller: s.ctrl.Client}
	resolver := &vmPoolResolver{ctrl: &goca.Controller{Client: client}}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for range 2 {
		_, _, err := resolver.resolve(ctx, "node-test")
		require.NoError(t, err)
	}
	require.Equal(t, 1, client.calls)
}

type delayedVMInfoClient struct {
	goca.RPCCaller
	delay time.Duration
	calls atomic.Int32
}

func (c *delayedVMInfoClient) VMPoolInfoExtended(ctx context.Context, filter, start, end, state int, query string) (*goca.Response, error) {
	c.calls.Add(1)
	if filter != parameters.PoolWhoAll || start != 11 || end != 11 || state != -1 || query != "" {
		return nil, errors.New("unexpected extended pool filter")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(c.delay):
		return c.RPCCaller.VMPoolInfoExtended(ctx, filter, start, end, state, query)
	}
}

func TestNodeSyncSlowExtendedVM(t *testing.T) {
	s, client, p, _ := statusWriteFixture(t)
	p.validationTopology = true
	p.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>8878</SEQ><DS_ID>104</DS_ID><HID>8</HID><HOSTNAME>hv-8878</HOSTNAME></HISTORY></HISTORY_RECORDS>"
	slow := &delayedVMInfoClient{RPCCaller: s.ctrl.Client, delay: 2500 * time.Millisecond}
	s.ctrl.Client = slow
	require.NoError(t, s.syncNodesOnce(t.Context()))
	require.EqualValues(t, 1, slow.calls.Load())
	var current inventoryv1alpha1.OpenNebulaNode
	require.NoError(t, client.Get(t.Context(), types.NamespacedName{Name: "node-test"}, &current))
	require.Equal(t, inventoryv1alpha1.NodePhaseReady, current.Status.Phase)
	require.Equal(t, "hv-8878", current.Status.OpenNebula.HostName)
	require.Equal(t, "104", current.Status.Storage.TopologySystemDatastore)
	require.False(t, s.lastNodeSync.IsZero())
}

type inventoryReadHook struct {
	goca.RPCCaller
	hook func(context.Context, int)
}

func (c *inventoryReadHook) VMPoolInfoExtended(ctx context.Context, filter, start, end, state int, query string) (*goca.Response, error) {
	response, err := c.RPCCaller.VMPoolInfoExtended(ctx, filter, start, end, state, query)
	c.hook(ctx, start)
	return response, err
}

func TestNodeSyncHungVMDoesNotBlockMigration(t *testing.T) {
	s, client, p, _ := statusWriteFixture(t)
	s.kube = fake.NewSimpleClientset()
	ctx := t.Context()
	name := func(id int) string { return fmt.Sprintf("worker-%03d", id) }
	for id := 125; id < 137; id++ {
		_, err := s.kube.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name(id), UID: types.UID(name(id)), ResourceVersion: "1"}}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	setDS := func(ds int) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.datastorePoolXML = fmt.Sprintf("<DATASTORE_POOL><DATASTORE><ID>%d</ID><NAME>system</NAME><TYPE>SYSTEM</TYPE><TM_MAD>ssh</TM_MAD><STATE>0</STATE></DATASTORE></DATASTORE_POOL>", ds)
		p.vmRows = map[int]string{}
		for id := 125; id < 137; id++ {
			p.vmRows[id] = fmt.Sprintf("<VM><ID>%d</ID><NAME>%s</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE/><HISTORY_RECORDS><HISTORY><SEQ>8878</SEQ><DS_ID>%d</DS_ID><HID>1</HID><HOSTNAME>host-%d</HOSTNAME></HISTORY></HISTORY_RECORDS></VM>", id, name(id), ds, ds)
		}
	}
	setDS(0)
	require.NoError(t, s.syncNodesOnce(ctx))
	last := s.lastNodeSync
	setDS(104)
	var active, peak, calls atomic.Int32
	readersReady := make(chan struct{})
	s.ctrl.Client = &inventoryReadHook{RPCCaller: s.ctrl.Client, hook: func(ctx context.Context, id int) {
		n := active.Add(1)
		call := calls.Add(1)
		defer active.Add(-1)
		for max := peak.Load(); n > max && !peak.CompareAndSwap(max, n); max = peak.Load() {
		}
		if call == 3 {
			close(readersReady)
		}
		select {
		case <-readersReady:
		case <-ctx.Done():
			return
		}
		if id == 125 {
			// Late success must be discarded.
			<-ctx.Done()
			return
		}
	}}
	err := s.syncNodesOnce(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, "opennebula_transport_transient", telemetry.GRPCErrorReason(err))
	require.EqualValues(t, 12, calls.Load())
	require.EqualValues(t, 3, peak.Load())
	require.Equal(t, last, s.lastNodeSync)
	for id := 125; id < 137; id++ {
		ds := "104"
		if id == 125 {
			ds = "0"
		}
		var node inventoryv1alpha1.OpenNebulaNode
		require.NoError(t, client.Get(ctx, types.NamespacedName{Name: name(id)}, &node))
		require.Equal(t, "host-"+ds, node.Status.OpenNebula.HostName)
		require.Equal(t, ds, node.Status.Storage.TopologySystemDatastore)
		live, err := s.kube.CoreV1().Nodes().Get(ctx, name(id), metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, ds, live.Labels[topologySystemDSLabel])
	}
}

func TestNodeSyncRejectsSupersededObservation(t *testing.T) {
	for _, change := range []string{"node", "remap", "replacement", "cancel"} {
		t.Run(change, func(t *testing.T) {
			s, c, p, writes := statusWriteFixture(t)
			p.validationTopology = true
			p.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>1</SEQ><DS_ID>104</DS_ID></HISTORY></HISTORY_RECORDS>"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			nodes := s.kube.CoreV1().Nodes()
			start, done := make(chan struct{}), make(chan struct{})
			s.ctrl.Client = &inventoryReadHook{RPCCaller: s.ctrl.Client, hook: func(ctx context.Context, _ int) {
				close(start)
				select {
				case <-done:
				case <-ctx.Done():
				}
			}}
			result := make(chan error, 1)
			go func() { result <- s.syncNodesOnce(ctx) }()
			select {
			case <-start:
			case err := <-result:
				t.Fatalf("ended before read: %v", err)
			}
			switch change {
			case "cancel":
				cancel()
			case "node":
				require.NoError(t, nodes.Delete(ctx, "node-test", metav1.DeleteOptions{}))
				_, err := nodes.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-test", UID: "new-uid", ResourceVersion: "2"}}, metav1.CreateOptions{})
				require.NoError(t, err)
			default:
				var node inventoryv1alpha1.OpenNebulaNode
				require.NoError(t, c.Get(ctx, types.NamespacedName{Name: "node-test"}, &node))
				if change == "remap" {
					node.Spec.OpenNebulaVMName = "new-name"
					require.NoError(t, c.Update(ctx, &node))
				} else {
					require.NoError(t, c.Delete(ctx, &node))
					node.UID = "new-uid"
					node.ResourceVersion = ""
					require.NoError(t, c.Create(ctx, &node))
				}
			}
			close(done)
			err := <-result
			require.Error(t, err)
			if change == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.Zero(t, *writes)
			n, err := nodes.Get(t.Context(), "node-test", metav1.GetOptions{})
			require.NoError(t, err)
			require.NotContains(t, n.Labels, topologySystemDSLabel)
			obs, err := s.loadHotplugObservationMap(t.Context())
			require.NoError(t, err)
			require.Empty(t, obs)
		})
	}
}

func TestNodeSyncTransientReporting(t *testing.T) {
	now := time.Unix(5000, 0)
	var reasons []string
	s := &Syncer{nowFn: func() time.Time { return now }, nodeFailures: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_node_sync_failures_total"}, []string{"reason"}), captureNodeErrorFn: func(_ context.Context, err error, tags map[string]string) {
		reasons = append(reasons, telemetry.GRPCErrorReason(err))
		require.Equal(t, inventoryVMMethod, tags["rpc_method"])
		if errors.Is(err, context.DeadlineExceeded) {
			require.Equal(t, "rpc", tags["stage"])
		} else {
			require.Equal(t, "decode", tags["stage"])
		}
	}}
	timeout := providerError(inventoryVMMethod, "rpc", context.DeadlineExceeded)
	bad := providerError(inventoryVMMethod, "decode", errors.New("duplicate identity"))
	ctx := t.Context()
	s.observeNodeSync(ctx, errors.Join(timeout, timeout))
	require.Empty(t, reasons)
	s.observeNodeSync(ctx, timeout)
	now = now.Add(14 * time.Minute)
	s.observeNodeSync(ctx, errors.Join(timeout, bad))
	now = now.Add(time.Minute)
	s.observeNodeSync(ctx, timeout)
	s.observeNodeSync(ctx, nil)
	require.Zero(t, s.nodeTransientSince)
	s.observeNodeSync(ctx, timeout)
	const transient = "opennebula_transport_transient"
	require.Equal(t, []string{transient, "opennebula_inventory_invalid", transient}, reasons)
	reg := prometheus.NewRegistry()
	reg.MustRegister(s.nodeFailures)
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	counts := map[string]float64{}
	for _, m := range families[0].Metric {
		counts[m.Label[0].GetValue()] = m.Counter.GetValue()
	}
	require.Equal(t, map[string]float64{transient: 5, "opennebula_inventory_invalid": 1}, counts)
}

func TestInventoryPointReadRetriesShareOneDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts := 0
		_, err := inventoryPointRead(t.Context(), func(ctx context.Context) (int, error) {
			attempts++
			if attempts == 1 {
				time.Sleep(2 * time.Second)
				return 0, context.DeadlineExceeded
			}
			<-ctx.Done()
			return 1, nil
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 2, attempts)
		require.Equal(t, 4*time.Second, time.Since(start))
	})
}

func TestNodeSyncConflictingPoolClearsOwnedTopologyImmediately(t *testing.T) {
	for _, row := range []string{"<VM><ID>11</ID><NAME>other</NAME></VM>", "<VM><ID>12</ID><NAME>node-test</NAME></VM>"} {
		s, c, p, _ := statusWriteFixture(t)
		p.validationTopology = true
		p.vmHistory = "<HISTORY_RECORDS><HISTORY><SEQ>1</SEQ><DS_ID>104</DS_ID></HISTORY></HISTORY_RECORDS>"
		ctx := t.Context()
		require.NoError(t, s.syncNodesOnce(ctx))
		p.mu.Lock()
		p.vmRows = map[int]string{11: "<VM><ID>11</ID><NAME>node-test</NAME></VM>", 12: row}
		p.mu.Unlock()
		var captures int
		s.captureNodeErrorFn = func(_ context.Context, err error, tags map[string]string) {
			captures++
			require.Equal(t, "one.vmpool.info", tags["rpc_method"])
			require.Equal(t, "opennebula_inventory_invalid", telemetry.GRPCErrorReason(err))
		}
		require.NoError(t, s.syncNodesOnce(ctx))
		require.Equal(t, 1, captures)
		var current inventoryv1alpha1.OpenNebulaNode
		require.NoError(t, c.Get(ctx, types.NamespacedName{Name: "node-test"}, &current))
		require.Equal(t, inventoryv1alpha1.NodePhaseDegraded, current.Status.Phase)
		n, err := s.kube.CoreV1().Nodes().Get(ctx, current.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.NotContains(t, n.Labels, topologySystemDSLabel)
	}
}
