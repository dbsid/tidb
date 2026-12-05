// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package driver

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type mockTiKVClient struct {
	tikv.Client
	mock.Mock
}

func (c *mockTiKVClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	args := c.Called(ctx, addr, req, timeout)
	var resp *tikvrpc.Response
	if v := args.Get(0); v != nil {
		resp = v.(*tikvrpc.Response)
	}
	return resp, args.Error(1)
}

func TestInjectTracingClient(t *testing.T) {
	cases := []struct {
		name            string
		trace           *tracing.TraceInfo
		existSourceStmt *kvrpcpb.SourceStmt
	}{
		{
			name:  "trace is nil",
			trace: nil,
		},
		{
			name: "trace not nil",
			trace: &tracing.TraceInfo{
				ConnectionID: 123,
				SessionAlias: "alias123",
			},
		},
		{
			name: "only connection id in trace valid",
			trace: &tracing.TraceInfo{
				ConnectionID: 456,
			},
		},
		{
			name: "only session alias in trace valid and sourceStmt exists",
			trace: &tracing.TraceInfo{
				SessionAlias: "alias456",
			},
			existSourceStmt: &kvrpcpb.SourceStmt{},
		},
	}

	cli := &mockTiKVClient{}
	inject := injectTraceClient{Client: cli}
	for _, c := range cases {
		ctx := context.Background()
		if c.trace != nil {
			ctx = tracing.ContextWithTraceInfo(ctx, c.trace)
		}

		req := &tikvrpc.Request{}
		expectedResp := &tikvrpc.Response{}
		verifySendRequest := func(args mock.Arguments) {
			inj := args.Get(2).(*tikvrpc.Request)
			if c.trace == nil {
				require.Nil(t, inj.Context.SourceStmt, c.name)
			} else {
				require.NotNil(t, inj.Context.SourceStmt, c.name)
				require.Equal(t, c.trace.ConnectionID, inj.Context.SourceStmt.ConnectionId, c.name)
				require.Equal(t, c.trace.SessionAlias, inj.Context.SourceStmt.SessionAlias, c.name)
			}
		}

		cli.On("SendRequest", ctx, "addr1", req, time.Second).Return(expectedResp, nil).Once().Run(verifySendRequest)
		resp, err := inject.SendRequest(ctx, "addr1", req, time.Second)
		cli.AssertExpectations(t)
		require.NoError(t, err)
		require.Same(t, expectedResp, resp)

		expectedErr := errors.New("mockErr")
		cli.On("SendRequest", ctx, "addr2", req, time.Minute).Return(nil, expectedErr).Once().Run(verifySendRequest)
		resp, err = inject.SendRequest(ctx, "addr2", req, time.Minute)
		require.Same(t, expectedErr, err)
		require.Nil(t, resp)
	}
}

type noopTiKVClient struct {
	tikv.Client
}

func (*noopTiKVClient) SendRequest(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	if req.Context.SourceStmt != nil {
		// Read fields concurrently to catch any data race with attachTraceSourceStmt.
		_ = req.Context.SourceStmt.ConnectionId
		_ = req.Context.SourceStmt.SessionAlias
	}
	return &tikvrpc.Response{}, nil
}

func TestInjectTracingClientConcurrentRetries(t *testing.T) {
	traceInfo := &tracing.TraceInfo{
		ConnectionID: 77,
		SessionAlias: "conn77",
	}
	ctx := tracing.ContextWithTraceInfo(context.Background(), traceInfo)
	cached := traceInfo.CachedSourceStmt
	require.NotNil(t, cached)

	inject := injectTraceClient{Client: &noopTiKVClient{}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := &tikvrpc.Request{}
			for range 100 {
				// Reusing the same req across retries re-enters attachTraceSourceStmt
				// while req.Context.SourceStmt == cached.
				_, err := inject.SendRequest(ctx, "addr1", req, time.Second)
				require.NoError(t, err)
				require.Same(t, cached, req.Context.SourceStmt)
			}
		}()
	}
	wg.Wait()

	// Different traceInfo on a request already pointing at cached must copy-on-write
	// rather than mutating cached in place.
	otherCtx := tracing.ContextWithTraceInfo(context.Background(), &tracing.TraceInfo{
		ConnectionID: 88,
		SessionAlias: "conn88",
	})
	req := &tikvrpc.Request{}
	req.Context.SourceStmt = cached
	_, err := inject.SendRequest(otherCtx, "addr1", req, time.Second)
	require.NoError(t, err)
	require.NotSame(t, cached, req.Context.SourceStmt)
	require.EqualValues(t, 88, req.Context.SourceStmt.ConnectionId)
	require.Equal(t, "conn88", req.Context.SourceStmt.SessionAlias)
	require.EqualValues(t, 77, cached.ConnectionId)
	require.Equal(t, "conn77", cached.SessionAlias)
}
