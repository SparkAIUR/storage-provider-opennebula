package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	gocaerrors "github.com/OpenNebula/one/src/oca/go/src/goca/errors"
	"github.com/stretchr/testify/require"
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
		require.Equal(t, want, deadline, "the point lookup already has a fair share")
		return 1, nil
	})
	require.NoError(t, err)
	_, err = inventoryPointRead(ctx, func(call context.Context) (int, error) {
		deadline, ok := call.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(deadline), 2*time.Second)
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
	resolver := &vmPoolResolver{ctrl: &goca.Controller{Client: client}, remainingNodes: 100}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for range 2 {
		_, _, err := resolver.resolve(ctx, "node-test")
		require.NoError(t, err)
	}
	require.Equal(t, 1, client.calls)
}
