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
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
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

func TestStoreSeparateStageCountersAndPhaseCodeCapGating(t *testing.T) {
	s := &Store{
		calls:        &calls.Pending{},
		stopCh:       make(chan struct{}),
		capabilities: CapFastSyncRead | CapDirect1PCPrewrite, // missing CapPrewritePhaseCodes
	}
	var resp tikv.LocalDirectPrewriteResp
	pwReq := &tikv.LocalDirectPrewriteReq{
		MutationsLen: 1,
		PrimaryLock:  []byte("k"),
	}
	pwReq.Mutations[0] = tikv.LocalDirectPrewriteMutation{Op: int32(kvrpcpb.Op_Put), Key: []byte("k"), Value: []byte("v")}
	handled, err := s.CallPrewriteDirectSync(context.Background(), pwReq, &resp)
	require.False(t, handled)
	require.NoError(t, err)
	require.Zero(t, s.LogicalRequests())

	// Verify separate counters without double-counting overlapping submit window.
	require.True(t, s.tryEnterSync())
	tok, _ := s.calls.Add()
	s.submittingAsync.Add(1)
	require.EqualValues(t, 1, s.SyncInFlight())
	require.EqualValues(t, 1, s.AsyncInFlight())
	require.EqualValues(t, 1, s.Waiters())
	require.EqualValues(t, 0, s.AbandonedCount())
	require.EqualValues(t, 1, s.InFlight())
	s.submittingAsync.Add(-1)
	s.leaveSync()
	require.Zero(t, s.SyncInFlight())
	require.EqualValues(t, 1, s.AsyncInFlight())
	require.EqualValues(t, 1, s.InFlight())

	// Timeout / cancel on waitPendingPrewrite wraps BOTH context error and ErrResultUndetermined.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tok2, ch2 := s.calls.Add()
	handled, err = s.waitPendingPrewrite(ctx, tok2, ch2, time.Second, &resp)
	require.True(t, handled)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
	require.EqualValues(t, 1, s.AbandonedCount())

	s.calls.NoCallback(tok)
	require.Equal(t, 1, s.calls.DrainAfterFence())
	require.Zero(t, s.InFlight())
}

func TestWaitPendingPrewriteSimultaneousCompletionAndCancelRace(t *testing.T) {
	// Deterministic race across timer, ctx.Done(), and stopCh: Take(token) has
	// already claimed the waiter right before the cancellation/timeout branch is
	// chosen by select, and delivers its Result slightly afterwards.
	// waitPendingPrewrite MUST observe !Abandon(token), read ch, recycle ch, and
	// return the deterministic completion rather than ErrResultUndetermined.
	for _, mode := range []string{"timer", "ctx_cancel", "store_stop"} {
		t.Run(mode, func(t *testing.T) {
			s := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
			tok, ch := s.calls.Add()
			w := s.calls.Take(tok)
			require.NotNil(t, w)

			ctx := context.Background()
			waitTimeout := time.Second
			switch mode {
			case "timer":
				waitTimeout = 1 * time.Millisecond
			case "ctx_cancel":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "store_stop":
				close(s.stopCh)
			}

			go func() {
				time.Sleep(3 * time.Millisecond)
				w <- calls.Result{Code: codePrewriteOK, Meta: [8]uint64{88, 100, 50, 40, 10, 1, 1, 8}}
			}()

			var resp tikv.LocalDirectPrewriteResp
			handled, err := s.waitPendingPrewrite(ctx, tok, ch, waitTimeout, &resp)
			require.True(t, handled)
			require.NoError(t, err)
			require.EqualValues(t, 88, resp.OnePcCommitTS)
			require.Zero(t, s.calls.InFlight())
			require.Zero(t, s.calls.AbandonedCount())
			require.Zero(t, s.calls.Waiters())
		})
	}

	// Concurrent stress race between dispatchCompletion and simultaneous cancel/timeout.
	var payload [64]byte
	binary.LittleEndian.PutUint64(payload[0:8], 99)
	s := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	for range 200 {
		tok, ch := s.calls.Add()
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			dispatchCompletion(s.calls, tok, codePrewriteOK, payload[:])
		}()
		go func() {
			defer wg.Done()
			cancel()
		}()
		var resp tikv.LocalDirectPrewriteResp
		handled, err := s.waitPendingPrewrite(ctx, tok, ch, 1*time.Millisecond, &resp)
		wg.Wait()
		require.True(t, handled)
		if err == nil {
			require.EqualValues(t, 99, resp.OnePcCommitTS)
		} else {
			require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
		}
		require.Zero(t, s.calls.InFlight())
		require.Zero(t, s.calls.AbandonedCount())
		require.Zero(t, s.calls.Waiters())
	}
}

func TestActivePendingPerStoreIsolationAcrossRestart(t *testing.T) {
	prev := activePending.Swap(nil)
	t.Cleanup(func() { activePending.Store(prev) })

	// Nil activePending drops late callbacks safely without panicking.
	dispatchCompletion(activePending.Load(), 1, codeOK, nil)

	// First Store lifecycle allocates its own *calls.Pending, drains and detaches it on Stop.
	calls1 := &calls.Pending{}
	activePending.Store(calls1)
	tok1, _ := calls1.Add()
	require.True(t, calls1.Abandon(tok1))
	require.Equal(t, 1, calls1.DrainAfterFence())
	require.True(t, activePending.CompareAndSwap(calls1, nil))

	// Second Store allocates a fresh *calls.Pending; calls1 stays permanently fenced.
	calls2 := &calls.Pending{}
	activePending.Store(calls2)
	_, _, ok := calls1.AddIfBelow(10)
	require.False(t, ok)

	tok2, ch2 := calls2.Add()
	payload := make([]byte, 64)
	payload[0] = 42
	dispatchCompletion(activePending.Load(), tok2, codePrewriteOK, payload)
	res := <-ch2
	require.EqualValues(t, codePrewriteOK, res.Code)
	require.EqualValues(t, 42, res.Meta[0])
	require.Zero(t, calls2.AsyncInFlight())
	require.True(t, activePending.CompareAndSwap(calls2, nil))
}

func TestCrossStoreLateCallbackCannotCausePhantom1PCCommit(t *testing.T) {
	prev := activePending.Swap(nil)
	t.Cleanup(func() { activePending.Store(prev) })

	// Store 1 registers a 1PC prewrite t1 that times out and is abandoned, and
	// simulates an unclean/timed-out Stop() where t1 remains in flight in C/Rust.
	s1 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	activePending.Store(s1.calls)
	t1, ch1 := s1.calls.Add()
	var resp1 tikv.LocalDirectPrewriteResp
	handled1, err1 := s1.waitPendingPrewrite(context.Background(), t1, ch1, time.Millisecond, &resp1)
	require.True(t, handled1)
	require.ErrorIs(t, err1, context.DeadlineExceeded)
	require.ErrorIs(t, err1, tikverr.ErrResultUndetermined)
	require.EqualValues(t, 1, s1.AbandonedCount())

	// Store 2 publishes a fresh *calls.Pending and submits an uncommitted 1PC prewrite t2.
	s2 := &Store{calls: &calls.Pending{}, stopCh: make(chan struct{})}
	activePending.Store(s2.calls)
	t2, ch2 := s2.calls.Add()
	require.NotEqual(t, t1, t2)
	require.Greater(t, t2, t1)

	type waitOutcome struct {
		handled bool
		err     error
		commit  uint64
	}
	doneCh := make(chan waitOutcome, 1)
	go func() {
		var resp2 tikv.LocalDirectPrewriteResp
		h, e := s2.waitPendingPrewrite(context.Background(), t2, ch2, 2*time.Second, &resp2)
		doneCh <- waitOutcome{handled: h, err: e, commit: resp2.OnePcCommitTS}
	}()

	// Store 1's late C callback arrives via tidbOneEmbedDone with commitTS=777777:
	// Store 2 must drop it and keep waiting for t2 instead of phantom-committing!
	var stalePayload [64]byte
	binary.LittleEndian.PutUint64(stalePayload[0:8], 777777)
	invokeEmbedDoneFromCForTest(t1, codePrewriteOK, stalePayload[:])

	select {
	case out := <-doneCh:
		t.Fatalf("stale cross-Store callback phantom-completed Store 2 prewrite: %+v", out)
	case <-time.After(25 * time.Millisecond):
	}
	require.EqualValues(t, 1, s2.Waiters())
	require.EqualValues(t, 1, s2.AsyncInFlight())

	// Store 2's genuine C callback arrives for t2 with commitTS=888888.
	var realPayload [64]byte
	binary.LittleEndian.PutUint64(realPayload[0:8], 888888)
	invokeEmbedDoneFromCForTest(t2, codePrewriteOK, realPayload[:])

	out := <-doneCh
	require.True(t, out.handled)
	require.NoError(t, out.err)
	require.EqualValues(t, 888888, out.commit)
	require.Zero(t, s2.Waiters())
	require.Zero(t, s2.AbandonedCount())
	require.Zero(t, s2.AsyncInFlight())

	// Also verify defense-in-depth uncleanStop guard on Start.
	uncleanStop.Store(true)
	t.Cleanup(func() { uncleanStop.Store(false) })
	_, startErr := Start(&Config{}, time.Second)
	require.ErrorContains(t, startErr, "did not stop cleanly")
}

func TestCallPrewriteDirectSyncBeforeSubmitHook(t *testing.T) {
	validReq := func() *tikv.LocalDirectPrewriteReq {
		r := &tikv.LocalDirectPrewriteReq{
			RegionID:               101,
			EpochConfVer:           2,
			EpochVersion:           3,
			PeerID:                 4,
			PeerStoreID:            1,
			ClusterID:              99,
			MaxExecutionDurationMs: 5000,
			PrimaryLock:            []byte("k1"),
			StartVersion:           1000,
			LockTTL:                3000,
			TxnSize:                1,
			MinCommitTS:            1001,
			MutationsLen:           1,
		}
		r.Mutations[0] = tikv.LocalDirectPrewriteMutation{
			Op:    int32(kvrpcpb.Op_Put),
			Key:   []byte("k1"),
			Value: []byte("v1"),
		}
		return r
	}

	s := &Store{
		capabilities: CapDirect1PCPrewrite | CapPrewritePhaseCodes,
		calls:        &calls.Pending{},
		stopCh:       make(chan struct{}),
	}

	// 1. Pre-check rejections (missing capability, unsupported mutation op, or
	// pending slot already occupied at maxCalls == 1) must decline BEFORE
	// invoking RunBeforeSubmit and leave SyncInFlight == 0 and AsyncInFlight == 0.
	hookCalls := 0
	sNoCap := &Store{capabilities: CapDirect1PCPrewrite, calls: &calls.Pending{}, stopCh: make(chan struct{})}
	req0 := validReq()
	var resp tikv.LocalDirectPrewriteResp
	handled, err := sNoCap.callPrewriteDirectSync(context.Background(), &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: req0,
		fn: func() error {
			hookCalls++
			return nil
		},
	}, req0, &resp)
	require.False(t, handled)
	require.NoError(t, err)
	require.Zero(t, hookCalls)
	require.Zero(t, sNoCap.SyncInFlight())

	badOpReq := validReq()
	badOpReq.Mutations[0].Op = int32(kvrpcpb.Op_PessimisticLock)
	handled, err = s.callPrewriteDirectSync(context.Background(), &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: badOpReq,
		fn: func() error {
			hookCalls++
			return nil
		},
	}, badOpReq, &resp)
	require.False(t, handled)
	require.NoError(t, err)
	require.Zero(t, hookCalls)
	require.Zero(t, s.SyncInFlight())

	s.SetMaxInFlight(1)
	heldTok, _, ok := s.calls.AddIfBelow(1)
	require.True(t, ok)
	satReq := validReq()
	handled, err = s.callPrewriteDirectSync(context.Background(), &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: satReq,
		fn: func() error {
			hookCalls++
			return nil
		},
	}, satReq, &resp)
	require.False(t, handled)
	require.NoError(t, err)
	require.Zero(t, hookCalls)
	require.Zero(t, s.SyncInFlight())
	s.calls.NoCallback(heldTok)
	s.SetMaxInFlight(0)
	require.Zero(t, s.InFlight())

	// 2. When CallPrewriteDirectSync enters RunBeforeSubmit with maxCalls == 1,
	// its pending slot is ALREADY reserved (AsyncInFlight == 1, InFlight == 1) so
	// a concurrent AddIfBelow(1) cannot steal the slot, and a hook error/cancel
	// releases the reserved token cleanly back to 0.
	s.SetMaxInFlight(1)
	defer s.SetMaxInFlight(0)
	errThrottle := errors.New("resource group throttled")
	reqErr := validReq()
	var (
		syncDuringHook  int64
		asyncDuringHook int64
		inFlightDuring  int64
		stealSucceeded  bool
	)
	handled, err = s.callPrewriteDirectSync(context.Background(), &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: reqErr,
		fn: func() error {
			hookCalls++
			syncDuringHook = s.SyncInFlight()
			asyncDuringHook = s.AsyncInFlight()
			inFlightDuring = s.InFlight()
			_, _, stealSucceeded = s.calls.AddIfBelow(s.maxCalls.Load())
			return errThrottle
		},
	}, reqErr, &resp)
	require.True(t, handled)
	require.Error(t, err)
	require.Equal(t, 1, hookCalls)
	require.EqualValues(t, 1, syncDuringHook)
	require.EqualValues(t, 1, asyncDuringHook)
	require.EqualValues(t, 1, inFlightDuring)
	require.False(t, stealSucceeded)
	preErr, ok := tikv.UnwrapLocalPreSubmitError(err)
	require.True(t, ok)
	require.ErrorIs(t, preErr, errThrottle)
	require.Zero(t, s.SyncInFlight())
	require.Zero(t, s.AsyncInFlight())
	require.Zero(t, s.Waiters())
	require.Zero(t, s.AbandonedCount())
	require.Zero(t, s.InFlight())

	// 3. RunBeforeSubmit mutations to OverridePriority / Penalty* and elapsed RC
	// wait time are applied BEFORE sc.cCtx construction.
	reqMut := validReq()
	reqMut.MaxExecutionDurationMs = 5000
	dlCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	sc := syncBufPool.Get().(*syncCallScratch)
	defer syncBufPool.Put(sc)
	preSubmitErr := prepareDirectPrewriteSubmit(dlCtx, &testPrewriteReqHookWrapper{
		LocalDirectPrewriteReq: reqMut,
		fn: func() error {
			time.Sleep(35 * time.Millisecond)
			reqMut.OverridePriority = 16
			reqMut.PenaltyTotalCpuTimeMs = 18.75
			reqMut.PenaltyWriteBytes = 8192
			return nil
		},
	}, reqMut, sc)
	require.NoError(t, preSubmitErr)
	require.EqualValues(t, 16, uint64(sc.cCtx.override_priority))
	require.InDelta(t, 18.75, float64(sc.cCtx.penalty_total_cpu_time_ms), 1e-9)
	require.InDelta(t, 8192.0, float64(sc.cCtx.penalty_write_bytes), 1e-9)
	require.LessOrEqual(t, uint64(sc.cCtx.max_execution_duration_ms), uint64(175))
	require.Greater(t, uint64(sc.cCtx.max_execution_duration_ms), uint64(0))
}
