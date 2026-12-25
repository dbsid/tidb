// Copyright 2026 PingCAP, Inc.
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

//go:build tidbone

package embedded

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestConfigArgs(t *testing.T) {
	cfg := &Config{
		ConfigFile:          "/tmp/tikv.toml",
		Addr:                "127.0.0.1:23161",
		AdvertiseAddr:       "127.0.0.1:23161",
		StatusAddr:          "127.0.0.1:23181",
		AdvertiseStatusAddr: "127.0.0.1:23181",
		DataDir:             "/tmp/data",
		LogFile:             "/tmp/tikv.log",
		Labels:              "zone=z1,host=n1",
		Capacity:            "50GiB",
		PDEndpoints:         []string{"127.0.0.1:23379"},
	}
	require.Equal(t, []string{
		"--config=/tmp/tikv.toml",
		"--addr=127.0.0.1:23161",
		"--advertise-addr=127.0.0.1:23161",
		"--status-addr=127.0.0.1:23181",
		"--advertise-status-addr=127.0.0.1:23181",
		"--data-dir=/tmp/data",
		"--log-file=/tmp/tikv.log",
		"--labels=zone=z1,host=n1",
		"--capacity=50GiB",
		"--pd-endpoints=127.0.0.1:23379",
	}, cfg.Args())
}

func TestStoreIsLocal(t *testing.T) {
	s := &Store{addr: "127.0.0.1:23161", storeID: 7}
	require.True(t, s.IsLocal("127.0.0.1:23161", 7))
	require.True(t, s.IsLocal("other:9999", 7))
	require.False(t, s.IsLocal("127.0.0.1:23161", 8))
	require.True(t, s.IsLocal("127.0.0.1:23161", 0))
	require.False(t, s.IsLocal("127.0.0.1:23162", 0))
}

func TestABIVersionMatchesStaticLib(t *testing.T) {
	require.Equal(t, uint32(expectedABIVersion), compiledABIVersion())
}

func TestDurationMillisSubMsClamping(t *testing.T) {
	require.EqualValues(t, 0, durationMillis(-time.Second))
	require.EqualValues(t, 0, durationMillis(0))
	require.EqualValues(t, 1, durationMillis(100*time.Microsecond))
	require.EqualValues(t, 250, durationMillis(250*time.Millisecond))
}

func TestFillFastContextAPIV2AndKeyspace(t *testing.T) {
	reqCtx := validFastContext()
	reqCtx.ApiVersion = kvrpcpb.APIVersion_V2
	reqCtx.Keyspace = &kvrpcpb.Context_KeyspaceId{KeyspaceId: 42}
	reqCtx.KeyspaceName = "ks42"
	reqCtx.RequestSource = "internal_txn"
	reqCtx.ResourceControlContext = &kvrpcpb.ResourceControlContext{
		ResourceGroupName: "rg1",
		OverridePriority:  7,
	}
	apiVer, ksID, hasKsID, reqSrc, rgName, ok := inspectFastContextForTest(context.Background(), reqCtx)
	require.True(t, ok)
	require.Equal(t, "internal_txn", reqSrc)
	require.Equal(t, "rg1", rgName)
	require.EqualValues(t, int32(kvrpcpb.APIVersion_V2), apiVer)
	require.True(t, hasKsID)
	require.EqualValues(t, 42, ksID)

	// Unset Keyspace leaves has_keyspace_id == false.
	noKsCtx := validFastContext()
	_, ksID, hasKsID, _, _, ok = inspectFastContextForTest(context.Background(), noKsCtx)
	require.True(t, ok)
	require.False(t, hasKsID)
	require.EqualValues(t, 0, ksID)
}

func TestWaitPendingPrewriteSafetyContracts(t *testing.T) {
	// 1. Timeout bounds wait when ctx has no deadline (F-09).
	s := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok, ch := s.calls.Add()
	var resp tikv.LocalDirectPrewriteResp
	handled, err := s.waitPendingPrewrite(context.Background(), tok, ch, 25*time.Millisecond, &resp)
	require.True(t, handled)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
	// Abandoned call has no waiter left; late callback drops cleanly.
	require.Nil(t, s.calls.Take(tok))
	require.Zero(t, s.calls.InFlight())

	// 2. Store stop during pending wait MUST NOT return ErrLocalStoreUnavailable (F-01).
	s2 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok2, ch2 := s2.calls.Add()
	close(s2.stopCh)
	handled, err = s2.waitPendingPrewrite(context.Background(), tok2, ch2, time.Second, &resp)
	require.True(t, handled)
	require.Error(t, err)
	require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
	require.Nil(t, s2.calls.Take(tok2))
	require.Zero(t, s2.calls.InFlight())

	// 3. Guaranteed-uncommitted codeWouldBlock falls back cleanly (`C-01`),
	// while post-proposal codeUnavailable / codeError MUST NOT fall back (`F-01`).
	sWb := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tokWb, chWb := sWb.calls.Add()
	sWb.calls.Take(tokWb) <- calls.Result{Code: codeWouldBlock}
	handled, err = sWb.waitPendingPrewrite(context.Background(), tokWb, chWb, time.Second, &resp)
	require.False(t, handled)
	require.NoError(t, err)
	require.Zero(t, sWb.calls.InFlight())

	for _, code := range []int32{codeUnavailable, codeError} {
		s3 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
		tok3, ch3 := s3.calls.Add()
		s3.calls.Take(tok3) <- calls.Result{Code: code, Data: []byte("raft error")}
		handled, err = s3.waitPendingPrewrite(context.Background(), tok3, ch3, time.Second, &resp)
		require.True(t, handled)
		require.Error(t, err)
		require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
		require.Zero(t, s3.calls.InFlight())
	}

	// 4. codePrewriteOK populates resp cleanly.
	s4 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok4, ch4 := s4.calls.Add()
	s4.calls.Take(tok4) <- calls.Result{Code: codePrewriteOK, Meta: [8]uint64{42, 100, 50, 40, 10, 1, 1, 8}}
	resp = tikv.LocalDirectPrewriteResp{}
	handled, err = s4.waitPendingPrewrite(context.Background(), tok4, ch4, time.Second, &resp)
	require.True(t, handled)
	require.NoError(t, err)
	require.EqualValues(t, 42, resp.OnePcCommitTS)
	require.Zero(t, s4.calls.InFlight())
}

func TestTryEnterSyncFencedByStopped(t *testing.T) {
	s := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	require.True(t, s.tryEnterSync())
	require.EqualValues(t, 1, s.syncInFlight.Load())
	s.leaveSync()
	require.Zero(t, s.syncInFlight.Load())

	s.stopped.Store(true)
	require.False(t, s.tryEnterSync())
	require.Zero(t, s.syncInFlight.Load())
}

func TestWaitPendingCallFirstPollDrainAndBoundaryDeadline(t *testing.T) {
	// 1. First-poll completion already buffered in ch MUST be delivered even if
	// deadline expired or ctx canceled right before waitPendingCall runs.
	s := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok, ch := s.calls.Add()
	expected := &tikvpb.BatchCommandsResponse_Response{
		Cmd: &tikvpb.BatchCommandsResponse_Response_Commit{
			Commit: &kvrpcpb.CommitResponse{},
		},
	}
	encoded, err := expected.Marshal()
	require.NoError(t, err)
	s.calls.Take(tok) <- calls.Result{Code: codeOK, Data: encoded}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	var got tikvpb.BatchCommandsResponse_Response
	err = s.waitPendingCall(canceledCtx, tok, ch, time.Now().Add(-time.Millisecond), true, &got)
	require.NoError(t, err)
	require.NotNil(t, got.GetCommit())
	require.Zero(t, s.calls.InFlight())

	// 2. Empty ch with already-expired deadline abandons token cleanly.
	tok2, ch2 := s.calls.Add()
	err = s.waitPendingCall(context.Background(), tok2, ch2, time.Now().Add(-time.Millisecond), true, &got)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, s.calls.Take(tok2))
	require.Zero(t, s.calls.InFlight())

	// 3. Store stop while call is pending MUST NOT return ErrLocalStoreUnavailable.
	sStop := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	tok3, ch3 := sStop.calls.Add()
	close(sStop.stopCh)
	err = sStop.waitPendingCall(context.Background(), tok3, ch3, time.Time{}, false, &got)
	require.Error(t, err)
	require.NotErrorIs(t, err, tikv.ErrLocalStoreUnavailable)
	require.Nil(t, sStop.calls.Take(tok3))
	require.Zero(t, sStop.calls.InFlight())
}

func TestVerifyEngineIdentityMatchesStaticLib(t *testing.T) {
	info, err := VerifyEngineIdentity(kerneltype.IsCSE())
	require.NoError(t, err)
	require.Equal(t, uint32(expectedABIVersion), info.ABIVersion)
	require.Equal(t, uint32(expectedAPIVersion), info.APIVersion)
	require.NotEmpty(t, info.EngineGitHash)
	if kerneltype.IsCSE() {
		require.Equal(t, EngineKindCSE, info.EngineKind)
		require.Equal(t, EngineNameCSE, info.EngineName)
		require.Zero(t, info.Capabilities&CapCopMaxKeysRead)
	} else {
		require.Equal(t, EngineKindClassicTiKV, info.EngineKind)
		require.Equal(t, EngineNameClassicTiKV, info.EngineName)
		require.NotZero(t, info.Capabilities&CapCopMaxKeysRead)
	}

	_, mismatchErr := VerifyEngineIdentity(!kerneltype.IsCSE())
	require.Error(t, mismatchErr)
	require.Contains(t, mismatchErr.Error(), "embedded engine artifact mismatch")

	boundedLen, abiErr, layoutErr := checkRawEngineInfoPointerSafetyForTest()
	require.ErrorContains(t, abiErr, "embedded engine info ABI version mismatch")
	require.ErrorContains(t, layoutErr, "embedded engine C ABI struct layout mismatch")
	require.Equal(t, maxEngineInfoStringBytes, boundedLen)
}

func TestStoreDynamicCapabilityGating(t *testing.T) {
	ctx := context.Background()
	reqCtx := validFastContext()

	// Store with only baseline CapFastSyncRead: all optional optimizations fall back cleanly.
	sBase := &Store{
		calls:        &calls.Pending{},
		stopCh:       make(chan struct{}),
		capabilities: CapFastSyncRead,
	}

	var directGetResp tikv.LocalDirectGetResp
	handled, err := sBase.CallGetDirectSync(ctx, &tikv.LocalDirectGetReq{Key: []byte("k")}, &directGetResp)
	require.False(t, handled)
	require.NoError(t, err)

	var directPrewriteResp tikv.LocalDirectPrewriteResp
	pwReq := &tikv.LocalDirectPrewriteReq{
		MutationsLen: 1,
		PrimaryLock:  []byte("k"),
	}
	pwReq.Mutations[0] = tikv.LocalDirectPrewriteMutation{Op: int32(kvrpcpb.Op_Put), Key: []byte("k"), Value: []byte("v")}
	handled, err = sBase.CallPrewriteDirectSync(ctx, pwReq, &directPrewriteResp)
	require.False(t, handled)
	require.NoError(t, err)

	copResp, handled, err := sBase.CallCopSync(ctx, reqCtx, &coprocessor.Request{Tp: 103})
	require.Nil(t, copResp)
	require.False(t, handled)
	require.NoError(t, err)

	fb, dur, err := sBase.HealthFeedback()
	require.Nil(t, fb)
	require.Zero(t, dur)
	require.ErrorIs(t, err, tikv.ErrLocalStoreUnavailable)

	// Missing CapCopMaxKeysRead gates MaxKeysRead != 0 on Store.CallCopSync.
	sCopNoMaxKeys := &Store{
		calls:        &calls.Pending{},
		stopCh:       make(chan struct{}),
		capabilities: CapFastSyncRead | CapFastCopSync,
	}
	copResp, handled, err = sCopNoMaxKeys.CallCopSync(ctx, reqCtx, &coprocessor.Request{Tp: 103, MaxKeysRead: 5})
	require.Nil(t, copResp)
	require.False(t, handled)
	require.NoError(t, err)

	// Missing CapFastSyncRead gates sync Get / BatchGet / PessimisticLock cleanly.
	sNoSync := &Store{
		calls:        &calls.Pending{},
		stopCh:       make(chan struct{}),
		capabilities: 0,
	}
	getResp, handled, err := sNoSync.CallGetSync(ctx, reqCtx, &kvrpcpb.GetRequest{Key: []byte("k"), Version: 1})
	require.Nil(t, getResp)
	require.False(t, handled)
	require.NoError(t, err)

	bgetResp, handled, err := sNoSync.CallBatchGetSync(ctx, reqCtx, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte("k")}, Version: 1})
	require.Nil(t, bgetResp)
	require.False(t, handled)
	require.NoError(t, err)

	pessResp, handled, err := sNoSync.CallPessimisticLockSync(ctx, reqCtx, &kvrpcpb.PessimisticLockRequest{
		PrimaryLock: []byte("k"),
		Mutations:   []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_PessimisticLock, Key: []byte("k")}},
	})
	require.Nil(t, pessResp)
	require.False(t, handled)
	require.NoError(t, err)
}
