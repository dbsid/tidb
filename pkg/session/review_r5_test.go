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

package session

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/gctuner"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/stretchr/testify/require"
)

func TestReviewR5PeerRollback(t *testing.T) {
	for _, existing := range []bool{true, false} {
		t.Run(fmt.Sprintf("existing_%t", existing), func(t *testing.T) {
			const gib = uint64(1 << 30)
			memory.SetupGlobalMemArbitratorForTest(t.TempDir())
			defer memory.CleanupGlobalMemArbitratorForTest()
			setTotal := installAtomicMemTotalForTest(t, 10*gib)
			origLimit := memory.ServerMemoryLimit.Load()
			origText := memory.ServerMemoryLimitOriginText.Load()
			origSysVar := variable.GetSysVar(vardef.TiDBServerMemoryLimit)
			t.Cleanup(func() {
				memory.ClearEmbeddedMemoryBudget()
				variable.RegisterSysVar(origSysVar)
				memory.ServerMemoryLimit.Store(origLimit)
				memory.ServerMemoryLimitOriginText.Store(origText)
				gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
			})

			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			defer dom.Close()
			if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
				<-h.InitStatsDone
			}
			se, err := createSession(store)
			require.NoError(t, err)
			defer se.Close()
			peer, err := createSession(store)
			require.NoError(t, err)
			defer peer.Close()
			memory.RegisterEmbeddedMemoryBudget(3*gib, false)
			MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
			MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			if !existing {
				MustExec(t, se, "DELETE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
			}
			readBack := func() [][]string {
				rows, err := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				require.NoError(t, err)
				got, err := ResultSetToStringSlice(context.Background(), peer, rows)
				require.NoError(t, err)
				return got
			}
			t.Logf("before SET: %v", readBack())
			var injected atomic.Bool
			hook := *origSysVar
			hook.SetGlobal = func(ctx context.Context, s *variable.SessionVars, val string) error {
				if val == "3GiB" && injected.CompareAndSwap(false, true) {
					t.Logf("before peer: %v", readBack())
					MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE = '1536MiB' WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
					got := readBack()
					require.Equal(t, [][]string{{"1536MiB"}}, got)
					t.Logf("committed by peer: %v", got)
					setTotal(func() (uint64, error) { return 6 * gib, nil })
				}
				return origSysVar.SetGlobal(ctx, s, val)
			}
			variable.RegisterSysVar(&hook)
			_, err = exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
			require.ErrorContains(t, err, "exceeds 85% limit")
			require.True(t, injected.Load())
			t.Logf("SET failed: %v", err)
			variable.RegisterSysVar(origSysVar)
			setTotal(func() (uint64, error) { return 10 * gib, nil })
			dom.NotifyUpdateSysVarCache(true)
			got := readBack()
			cached, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
			require.NoError(t, err)
			t.Logf("after rollback and reload: table=%v cache=%v active=%v", got, cached, memory.ServerMemoryLimitOriginText.Load())
			require.Equal(t, [][]string{{"1536MiB"}}, got)
			require.Equal(t, "1536MiB", cached)
			require.Equal(t, "1536MiB", memory.ServerMemoryLimitOriginText.Load())
		})
	}
}

func TestReviewR5UnpinOnShrink(t *testing.T) {
	runUnpinShrinkSafeDegradationTest(t, "2560MiB", uint64(2560)<<20)
}

func TestReviewR6BUnpinHigherBudgetSafeDegradation(t *testing.T) {
	runUnpinShrinkSafeDegradationTest(t, "5120MiB", uint64(5120)<<20)
}

func runUnpinShrinkSafeDegradationTest(t *testing.T, pinSpec string, pinBytes uint64) {
	t.Helper()
	const gib = uint64(1 << 30)
	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 10*gib)
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(vardef.TiDBServerMemoryLimit)
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}
	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
	MustExec(t, se, fmt.Sprintf("SET INSTANCE tidb_server_memory_limit = '%s'", pinSpec))
	var injected atomic.Bool
	hook := *origSysVar
	hook.SetGlobal = func(ctx context.Context, s *variable.SessionVars, val string) error {
		err := origSysVar.SetGlobal(ctx, s, val)
		if err == nil && memory.IsEmbeddedInstanceLimitApply(ctx) && val == "3GiB" && injected.CompareAndSwap(false, true) {
			setTotal(func() (uint64, error) { return 6 * gib, nil })
			t.Logf("cgroup 10->6 GiB after applying default 3GiB, before unpin")
		}
		return err
	}
	variable.RegisterSysVar(&hook)
	_, err = exec(se, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
	require.ErrorContains(t, err, "exceeds 85% limit")
	require.True(t, injected.Load())
	t.Logf("DEFAULT failed: %v", err)
	variable.RegisterSysVar(origSysVar)

	safeBytes, safeText, ok := memory.MaxSafeEmbeddedServerMemoryLimit()
	require.True(t, ok)

	check := func(label, wantActive string, wantBytes uint64) {
		cached, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
		require.NoError(t, err)
		spec, pinned := memory.EmbeddedInstanceServerMemoryLimit()
		t.Logf("%s: pinned=%v pin=%s cache=%s active=%s arbitrator=%d MiB", label, pinned, spec, cached, memory.ServerMemoryLimitOriginText.Load(), memory.GlobalMemArbitrator().Limit()>>20)
		require.True(t, pinned, label)
		require.Equal(t, pinSpec, spec, label)
		require.Equal(t, wantActive, cached, label)
		require.Equal(t, wantActive, memory.ServerMemoryLimitOriginText.Load(), label)
		require.Equal(t, wantBytes, memory.ServerMemoryLimit.Load(), label)
		require.Equal(t, wantBytes, memory.GlobalMemArbitrator().Limit(), label)
		require.NoError(t, memory.ValidateEmbeddedServerMemoryLimit(memory.ServerMemoryLimit.Load()), label)
	}
	check("after rollback", safeText, safeBytes)
	dom.NotifyUpdateSysVarCache(true)
	check("after reload while 6 GiB", safeText, safeBytes)
	setTotal(func() (uint64, error) { return 10 * gib, nil })
	dom.NotifyUpdateSysVarCache(true)
	check("after reload after capacity recovery", pinSpec, pinBytes)
}

func TestReviewR6BPeerSameOrABA(t *testing.T) {
	for _, scenario := range []struct{ existing, aba bool }{{true, false}, {false, false}, {true, true}, {false, true}} {
		existing, aba := scenario.existing, scenario.aba
		t.Run(fmt.Sprintf("existing_%t_ABA_%t", existing, aba), func(t *testing.T) {
			const gib = uint64(1 << 30)
			memory.SetupGlobalMemArbitratorForTest(t.TempDir())
			defer memory.CleanupGlobalMemArbitratorForTest()
			setTotal := installAtomicMemTotalForTest(t, 10*gib)
			origLimit := memory.ServerMemoryLimit.Load()
			origText := memory.ServerMemoryLimitOriginText.Load()
			origSysVar := variable.GetSysVar(vardef.TiDBServerMemoryLimit)
			t.Cleanup(func() {
				memory.ClearEmbeddedMemoryBudget()
				variable.RegisterSysVar(origSysVar)
				memory.ServerMemoryLimit.Store(origLimit)
				memory.ServerMemoryLimitOriginText.Store(origText)
				gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
			})

			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			defer dom.Close()
			if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
				<-h.InitStatsDone
			}
			se, err := createSession(store)
			require.NoError(t, err)
			defer se.Close()
			peer, err := createSession(store)
			require.NoError(t, err)
			defer peer.Close()
			memory.RegisterEmbeddedMemoryBudget(3*gib, false)
			MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
			MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			if !existing {
				MustExec(t, se, "DELETE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
			}
			readBack := func() [][]string {
				rows, err := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				require.NoError(t, err)
				got, err := ResultSetToStringSlice(context.Background(), peer, rows)
				require.NoError(t, err)
				return got
			}
			t.Logf("before SET: %v", readBack())
			var injected atomic.Bool
			hook := *origSysVar
			hook.SetGlobal = func(ctx context.Context, s *variable.SessionVars, val string) error {
				if val == "3GiB" && injected.CompareAndSwap(false, true) {
					t.Logf("before peer: %v", readBack())
					require.Equal(t, [][]string{{"3GiB"}}, readBack())
					writePeer := func(value string) {
						require.NoError(t, peer.replaceGlobalVariablesTableValue(ctx, vardef.TiDBServerMemoryLimit, value, false))
						got := readBack()
						require.Equal(t, [][]string{{value}}, got)
						t.Logf("peer REPLACE succeeded, readback=%v", got)
					}
					if aba {
						writePeer("1536MiB")
					}
					writePeer("3GiB")
					setTotal(func() (uint64, error) { return 6 * gib, nil })
				}
				return origSysVar.SetGlobal(ctx, s, val)
			}
			variable.RegisterSysVar(&hook)
			_, err = exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
			require.ErrorContains(t, err, "exceeds 85% limit")
			require.True(t, injected.Load())
			t.Logf("SET failed: %v", err)
			variable.RegisterSysVar(origSysVar)
			setTotal(func() (uint64, error) { return 10 * gib, nil })
			dom.NotifyUpdateSysVarCache(true)
			got := readBack()
			cached, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
			require.NoError(t, err)
			t.Logf("after rollback and reload: table=%v cache=%v active=%v", got, cached, memory.ServerMemoryLimitOriginText.Load())
			require.Equal(t, [][]string{{"3GiB"}}, got)
			require.Equal(t, "3GiB", cached)
			require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
		})
	}
}

func TestReviewR6BReadLockFloorAndScopedReplace(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 10*gib)
	total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	peer, err := createSession(store)
	require.NoError(t, err)
	defer peer.Close()

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	ctx := context.Background()

	readTable := func(t *testing.T) [][]string {
		rows, err := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		require.NoError(t, err)
		got, err := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, err)
		return got
	}

	// 1. Peer commit between Session A's unlocked pre-read and write transaction lock
	// (tested via failpoint when compiled with failpoints, and via live pessimistic
	// row-lock contention regardless of failpoint compilation).
	for _, exists := range []bool{true, false} {
		t.Run(fmt.Sprintf("peer_before_write_pessimistic_lock_existing_%t", exists), func(t *testing.T) {
			total(10 * gib)
			defer total(10 * gib)
			MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			if !exists {
				MustExec(t, se, "DELETE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
			}

			var fired atomic.Bool
			hook := *origSysVar
			hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
				if val == "3GiB" && fired.CompareAndSwap(false, true) {
					total(6 * gib)
				}
				return origSysVar.SetGlobal(c, v, val)
			}
			variable.RegisterSysVar(&hook)
			defer variable.RegisterSysVar(origSysVar)

			// Hold the pessimistic row lock on peer before Session A starts SET GLOBAL.
			MustExec(t, peer, "BEGIN PESSIMISTIC")
			if exists {
				MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE = '1536MiB' WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
			} else {
				MustExec(t, peer, "INSERT INTO mysql.global_variables (variable_name, variable_value) VALUES ('tidb_server_memory_limit', '1536MiB')")
			}

			enteredForUpdate := make(chan *session, 1)
			var beforeFired atomic.Bool
			beforeFn := func(innerSe *session) {
				if beforeFired.CompareAndSwap(false, true) {
					enteredForUpdate <- innerSe
				}
			}
			embeddedMemLimitBeforeForUpdateHook.Store(&beforeFn)
			defer embeddedMemLimitBeforeForUpdateHook.Store(nil)

			var (
				afterCaptured       atomic.Bool
				observedStartTS     atomic.Uint64
				observedForUpdateTS atomic.Uint64
				observedLockedVal   atomic.Value
				observedLockedHad   atomic.Bool
			)
			afterFn := func(innerSe *session, prev lockedPrevGlobalVar) {
				if afterCaptured.CompareAndSwap(false, true) {
					observedStartTS.Store(innerSe.GetSessionVars().TxnCtx.StartTS)
					observedForUpdateTS.Store(innerSe.GetSessionVars().TxnCtx.GetForUpdateTS())
					observedLockedVal.Store(prev.val)
					observedLockedHad.Store(prev.had)
				}
			}
			embeddedMemLimitAfterForUpdateHook.Store(&afterFn)
			defer embeddedMemLimitAfterForUpdateHook.Store(nil)

			done := make(chan error, 1)
			var (
				peerTxnClosed atomic.Bool
				workerJoined  atomic.Bool
			)
			go func() {
				_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
				done <- setErr
			}()
			defer func() {
				embeddedMemLimitBeforeForUpdateHook.Store(nil)
				embeddedMemLimitAfterForUpdateHook.Store(nil)
				if peerTxnClosed.CompareAndSwap(false, true) {
					_, _ = exec(peer, "ROLLBACK")
				}
				if !workerJoined.Load() {
					select {
					case <-done:
						workerJoined.Store(true)
					case <-time.After(10 * time.Second):
						t.Error("timed out joining SET GLOBAL worker during cleanup")
					}
				}
			}()

			var innerSe *session
			select {
			case innerSe = <-enteredForUpdate:
			case setErr := <-done:
				workerJoined.Store(true)
				t.Fatalf("SET GLOBAL finished before entering SELECT ... FOR UPDATE: %v", setErr)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for Session A to finish unlocked pre-read and enter SELECT ... FOR UPDATE")
			}
			require.Eventually(t, func() bool {
				ti := innerSe.TxnInfo()
				return ti != nil && ti.State == txninfo.TxnLockAcquiring && ti.BlockStartTime.Valid
			}, 5*time.Second, time.Millisecond, "Session A must enter TxnLockAcquiring on peer lock")
			select {
			case setErr := <-done:
				workerJoined.Store(true)
				t.Fatalf("SET GLOBAL completed before peer COMMIT released row lock: %v", setErr)
			default:
			}
			peerTxnClosed.Store(true)
			MustExec(t, peer, "COMMIT")

			var setErr error
			select {
			case setErr = <-done:
				workerJoined.Store(true)
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for SET GLOBAL worker to finish")
			}
			require.True(t, fired.Load())
			require.ErrorContains(t, setErr, "exceeds 85% limit")
			require.True(t, afterCaptured.Load())
			require.Positive(t, observedStartTS.Load())
			require.Greater(t, observedForUpdateTS.Load(), observedStartTS.Load(), "SELECT ... FOR UPDATE must have blocked on peer lock and refreshed ForUpdateTS")
			require.True(t, observedLockedHad.Load())
			require.Equal(t, "1536MiB", observedLockedVal.Load())

			total(10 * gib)
			variable.RegisterSysVar(origSysVar)
			dom.NotifyUpdateSysVarCache(true)
			cached, err := dom.GetGlobalVar(name)
			require.NoError(t, err)
			require.Equal(t, [][]string{{"1536MiB"}}, readTable(t))
			require.Equal(t, "1536MiB", cached)
			require.Equal(t, "1536MiB", memory.ServerMemoryLimitOriginText.Load())
		})

	}

	// 2. Missing row key or CommitTS token must refuse rollback.
	for _, missing := range []string{"key", "ts"} {
		t.Run("synthetic_missing_"+missing, func(t *testing.T) {
			key, ts, err := se.replaceGlobalVariablesTableValueWithToken(ctx, name, "3GiB", false)
			require.NoError(t, err)
			_, newer, err := peer.replaceGlobalVariablesTableValueWithToken(ctx, name, "3GiB", false)
			require.NoError(t, err)
			require.Greater(t, newer, ts)
			if missing == "key" {
				key = nil
			} else {
				ts = 0
			}
			changed, err := se.rollbackGlobalVariablesTableValueIfOwned(name, key, ts, "3GiB", "2GiB", true)
			require.NoError(t, err)
			require.False(t, changed)
			require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
		})
	}

	// 3. Infeasible cgroup shrink (4 GiB total with 3 GiB TiKV) clamps down to the
	// 512 MiB emergency floor instead of raising back to 5 GiB, then recovers at 6 GiB -> 10 GiB.
	t.Run("no_feasible_cap_floor_and_recovery", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '5120MiB'")

		var fired atomic.Bool
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			err := origSysVar.SetGlobal(c, v, val)
			if err == nil && memory.IsEmbeddedInstanceLimitApply(c) && val == "3GiB" && fired.CompareAndSwap(false, true) {
				total(4 * gib)
			}
			return err
		}
		variable.RegisterSysVar(&hook)
		defer variable.RegisterSysVar(origSysVar)

		_, setErr := exec(se, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
		require.True(t, fired.Load())
		require.ErrorContains(t, setErr, "exceeds 85% limit")

		variable.RegisterSysVar(origSysVar)
		dom.NotifyUpdateSysVarCache(true)
		_, _, ok := memory.MaxSafeEmbeddedServerMemoryLimit()
		require.False(t, ok)
		active := memory.ServerMemoryLimit.Load()
		require.Equal(t, memory.EmbeddedMinTiDBMemoryBytes, active)
		require.LessOrEqual(t, active, 3*gib)
		require.Equal(t, "536870912", memory.ServerMemoryLimitOriginText.Load())
		cached, err := dom.GetGlobalVar(name)
		require.NoError(t, err)
		require.Equal(t, "536870912", cached)
		require.Equal(t, active, memory.GlobalMemArbitrator().Limit())

		total(6 * gib)
		dom.NotifyUpdateSysVarCache(true)
		require.NoError(t, memory.ValidateEmbeddedServerMemoryLimit(memory.ServerMemoryLimit.Load()))

		total(10 * gib)
		dom.NotifyUpdateSysVarCache(true)
		require.Equal(t, 5*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, "5120MiB", memory.ServerMemoryLimitOriginText.Load())
	})

	// 4. Ordinary global variables keep the lightweight single-statement REPLACE path.
	t.Run("scoped_ordinary_global_replace", func(t *testing.T) {
		const ordinaryVar = vardef.TiDBMemQuotaQuery
		MustExec(t, se, "SET GLOBAL tidb_mem_quota_query = 1073741824")
		sysCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnSysVar)
		ver1, err := store.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, err)

		// Capture the row key of tidb_mem_quota_query via a one-time token helper call, then test replaceGlobalVariablesTableValue.
		ordKey, ts1, err := se.replaceGlobalVariablesTableValueWithToken(ctx, ordinaryVar, "1073741824", false)
		require.NoError(t, err)
		require.Greater(t, ts1, ver1.Ver)

		require.NoError(t, se.replaceGlobalVariablesTableValue(ctx, ordinaryVar, "1073741824", false))
		ver2, err := store.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, err)
		entry, err := store.GetSnapshot(ver2).Get(sysCtx, ordKey, kv.WithReturnCommitTS())
		require.NoError(t, err)
		require.Equal(t, ts1, entry.CommitTS, "ordinary global variable same-value REPLACE should not run DELETE+INSERT")

		memKey, memTS1, err := se.replaceGlobalVariablesTableValueWithToken(ctx, name, "3GiB", false)
		require.NoError(t, err)
		require.NoError(t, se.replaceGlobalVariablesTableValue(ctx, name, "3GiB", false))
		ver3, err := store.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, err)
		_, err = store.GetSnapshot(ver3).Get(sysCtx, memKey, kv.WithReturnCommitTS())
		require.True(t, kv.IsErrNotFound(err), "tidb_server_memory_limit same-value replace must run DELETE+INSERT")
		changed, err := se.rollbackGlobalVariablesTableValueIfOwned(name, memKey, memTS1, "3GiB", "2GiB", true)
		require.NoError(t, err)
		require.False(t, changed, "stale token must be invalidated by same-value replaceGlobalVariablesTableValue")
	})
}

func TestReviewR6DOverlappingRejectsAndCompensationRetry(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 10*gib)
	total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	peer, err := createSession(store)
	require.NoError(t, err)
	defer peer.Close()
	third, err := createSession(store)
	require.NoError(t, err)
	defer third.Close()

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	ctx := context.Background()

	readTable := func(t *testing.T) [][]string {
		rows, err := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		require.NoError(t, err)
		got, err := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, err)
		return got
	}

	// 1. Two overlapping rejected writers (both A_first and B_first rollback orders)
	// must restore the last accepted value ('2GiB') rather than A's unaccepted '3GiB'.
	for _, order := range []string{"a_first", "b_first"} {
		t.Run("overlapping_rejected_"+order, func(t *testing.T) {
			total(10 * gib)
			defer total(10 * gib)
			MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			require.Equal(t, [][]string{{"2GiB"}}, readTable(t))

			var (
				fired atomic.Bool
				prev  lockedPrevGlobalVar
				bKey  kv.Key
				bTS   uint64
			)
			rollbackB := func() {
				did, rbErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prev.val, prev.had)
				require.NoError(t, rbErr)
				require.True(t, did)
			}

			hook := *origSysVar
			hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
				if val != "3GiB" || !fired.CompareAndSwap(false, true) {
					return origSysVar.SetGlobal(c, v, val)
				}
				var wErr error
				bKey, bTS, wErr = peer.replaceGlobalVariablesTableValueWithToken(
					context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
					name,
					"4GiB",
					false,
				)
				require.NoError(t, wErr)
				require.True(t, prev.ok && prev.had)
				require.Equal(t, "3GiB", prev.val)
				total(6 * gib)
				aErr := origSysVar.SetGlobal(c, v, val)
				require.ErrorContains(t, aErr, "exceeds 85% limit")
				bErr := origSysVar.SetGlobal(c, peer.sessionVars, "4GiB")
				require.ErrorContains(t, bErr, "exceeds 85% limit")
				if order == "b_first" {
					rollbackB()
				}
				return aErr
			}
			variable.RegisterSysVar(&hook)
			defer variable.RegisterSysVar(origSysVar)

			_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
			require.True(t, fired.Load())
			require.ErrorContains(t, setErr, "exceeds 85% limit")
			if order == "a_first" {
				rollbackB()
			}

			total(10 * gib)
			variable.RegisterSysVar(origSysVar)
			memErr, rebuildErr := dom.RebuildSysVarCacheSync(nil)
			require.NoError(t, rebuildErr)
			require.NoError(t, memErr)
			cached, err := dom.GetGlobalVar(name)
			require.NoError(t, err)
			require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
			require.Equal(t, "2GiB", cached)
			require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
			require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
			require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
		})
	}

	// 2. Third succeeding writer C ('1536MiB', valid even at 6 GiB) must never be
	// overwritten by either earlier failing writer A ('3GiB') or B ('4GiB').
	t.Run("overlapping_rejects_preserve_third_accepted_writer", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var (
			fired      atomic.Bool
			prevB      lockedPrevGlobalVar
			prevC      lockedPrevGlobalVar
			bKey, cKey kv.Key
			bTS, cTS   uint64
		)
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val != "3GiB" || !fired.CompareAndSwap(false, true) {
				return origSysVar.SetGlobal(c, v, val)
			}
			var err error
			bKey, bTS, err = peer.replaceGlobalVariablesTableValueWithToken(
				context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prevB),
				name,
				"4GiB",
				false,
			)
			require.NoError(t, err)
			cKey, cTS, err = third.replaceGlobalVariablesTableValueWithToken(
				context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prevC),
				name,
				"1536MiB",
				false,
			)
			require.NoError(t, err)
			total(6 * gib)
			// C validates and confirms '1536MiB' at 6 GiB (1.5 + 3.0 = 4.5 <= 5.1 GiB).
			require.NoError(t, origSysVar.SetGlobal(c, third.sessionVars, "1536MiB"))
			require.NoError(t, third.confirmEmbeddedGlobalServerMemoryLimit(name, cKey, cTS, "1536MiB"))
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&hook)
		defer variable.RegisterSysVar(origSysVar)

		_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		require.True(t, fired.Load())
		require.ErrorContains(t, setErr, "exceeds 85% limit")

		didB, err := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prevB.val, prevB.had)
		require.NoError(t, err)
		require.False(t, didB)

		total(10 * gib)
		variable.RegisterSysVar(origSysVar)
		memErr, rebuildErr := dom.RebuildSysVarCacheSync(nil)
		require.NoError(t, rebuildErr)
		require.NoError(t, memErr)
		cached, err := dom.GetGlobalVar(name)
		require.NoError(t, err)
		require.Equal(t, [][]string{{"1536MiB"}}, readTable(t))
		require.Equal(t, "1536MiB", cached)
		require.Equal(t, uint64(1536)<<20, memory.ServerMemoryLimit.Load())
	})

	// 3. Transient rollback failure recovers on retry; persistent rollback failure
	// explicitly reports the unresolved compensation failure to the caller.
	t.Run("compensation_transient_retry_and_persistent_error_reporting", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		// 3a. Transient interruption (table temporarily unavailable on attempt 1, deterministically
		// restored on main goroutine after attempt 1 fails, succeeding on attempt 2).
		readyToRename := make(chan struct{})
		renamed := make(chan struct{})
		attempt1Failed := make(chan error, 1)
		tableRestored := make(chan struct{})
		var (
			transientFired    atomic.Bool
			totalAttempts     atomic.Int32
			closeRenamedOnce  sync.Once
			closeRestoredOnce sync.Once
			transJoined       atomic.Bool
		)
		releaseRenamed := func() { closeRenamedOnce.Do(func() { close(renamed) }) }
		releaseRestored := func() { closeRestoredOnce.Do(func() { close(tableRestored) }) }
		t.Cleanup(func() {
			_, _ = exec(peer, "RENAME TABLE mysql.global_variables_hold_transient TO mysql.global_variables")
		})
		rollbackHookFn := func(attempt int, rbErr error) {
			totalAttempts.Store(int32(attempt))
			if attempt == 1 {
				attempt1Failed <- rbErr
				<-tableRestored
			}
		}
		embeddedMemLimitAfterRollbackAttemptHook.Store(&rollbackHookFn)
		defer embeddedMemLimitAfterRollbackAttemptHook.Store(nil)

		transientHook := *origSysVar
		transientHook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val == "3GiB" && transientFired.CompareAndSwap(false, true) {
				total(6 * gib)
				aErr := origSysVar.SetGlobal(c, v, val)
				close(readyToRename)
				<-renamed
				return aErr
			}
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&transientHook)
		transDone := make(chan error, 1)
		go func() {
			_, execErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
			transDone <- execErr
		}()
		defer func() {
			embeddedMemLimitAfterRollbackAttemptHook.Store(nil)
			variable.RegisterSysVar(origSysVar)
			releaseRenamed()
			releaseRestored()
			if !transJoined.Load() {
				select {
				case <-transDone:
					transJoined.Store(true)
				case <-time.After(10 * time.Second):
					t.Error("timed out joining transient rollback worker during cleanup")
				}
			}
			_, _ = exec(peer, "RENAME TABLE mysql.global_variables_hold_transient TO mysql.global_variables")
		}()

		select {
		case <-readyToRename:
		case execErr := <-transDone:
			transJoined.Store(true)
			t.Fatalf("SET GLOBAL returned before rename barrier: %v", execErr)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for SetGlobal rejection barrier")
		}
		MustExec(t, peer, "RENAME TABLE mysql.global_variables TO mysql.global_variables_hold_transient")
		releaseRenamed()

		var attempt1Err error
		select {
		case attempt1Err = <-attempt1Failed:
		case execErr := <-transDone:
			transJoined.Store(true)
			t.Fatalf("SET GLOBAL returned before rollback attempt 1 barrier: %v", execErr)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for rollback attempt 1 failure")
		}
		require.Error(t, attempt1Err, "rollback attempt 1 must genuinely fail while table is renamed away")
		MustExec(t, peer, "RENAME TABLE mysql.global_variables_hold_transient TO mysql.global_variables")
		releaseRestored()

		var transErr error
		select {
		case transErr = <-transDone:
			transJoined.Store(true)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for transient rollback worker to finish")
		}
		embeddedMemLimitAfterRollbackAttemptHook.Store(nil)
		variable.RegisterSysVar(origSysVar)
		require.True(t, transientFired.Load())
		require.Equal(t, int32(2), totalAttempts.Load(), "rollback must succeed on exact attempt 2")
		require.ErrorContains(t, transErr, "exceeds 85% limit")
		require.NotContains(t, transErr.Error(), "rollback of pending global variable")
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))

		// 3b. Persistent failure across all retries surfaces explicit undetermined rollback error,
		// and subsequent reload automatically heals and restores '2GiB' without activating '3GiB'.
		total(10 * gib)
		var persistentFired atomic.Bool
		persistentHook := *origSysVar
		persistentHook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val == "3GiB" && persistentFired.CompareAndSwap(false, true) {
				total(6 * gib)
				aErr := origSysVar.SetGlobal(c, v, val)
				MustExec(t, peer, "RENAME TABLE mysql.global_variables TO mysql.global_variables_hold_persist")
				return aErr
			}
			return origSysVar.SetGlobal(c, v, val)
		}
		t.Cleanup(func() {
			_, _ = exec(peer, "RENAME TABLE mysql.global_variables_hold_persist TO mysql.global_variables")
		})
		variable.RegisterSysVar(&persistentHook)
		_, persistErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		MustExec(t, peer, "RENAME TABLE mysql.global_variables_hold_persist TO mysql.global_variables")
		require.True(t, persistentFired.Load())
		require.ErrorContains(t, persistErr, "exceeds 85% limit")
		require.ErrorContains(t, persistErr, "rollback of pending global variable tidb_server_memory_limit failed")
		{
			total(10 * gib)
			mErr, rErr := dom.RebuildSysVarCacheSync(nil)
			require.NoError(t, mErr)
			require.NoError(t, rErr)
			cVal, gErr := dom.GetGlobalVar(name)
			require.NoError(t, gErr)
			require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
			require.Equal(t, "2GiB", cVal)
			require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
			require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
		}
	})
}

type errInjectingSnapshot struct {
	kv.Snapshot
	failCalls atomic.Int32
	err       error
}

func (s *errInjectingSnapshot) Get(ctx context.Context, k kv.Key, options ...kv.GetOption) (kv.ValueEntry, error) {
	if rem := s.failCalls.Load(); rem > 0 {
		s.failCalls.Add(-1)
		return kv.ValueEntry{}, s.err
	}
	return s.Snapshot.Get(ctx, k, options...)
}

func TestReviewR6DNewerRejectConfirmFailRecoveryAndErrors(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 10*gib)
	total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	origSnapGetter := embeddedMemLimitSnapshotGetter
	var customSnapGetter atomic.Pointer[func(*session) (kv.Snapshot, error)]
	embeddedMemLimitSnapshotGetter = func(target *session) (kv.Snapshot, error) {
		if fn := customSnapGetter.Load(); fn != nil {
			return (*fn)(target)
		}
		return origSnapGetter(target)
	}
	t.Cleanup(func() {
		embeddedMemLimitSnapshotGetter = origSnapGetter
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	peer, err := createSession(store)
	require.NoError(t, err)
	defer peer.Close()

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	ctx := context.Background()

	readTable := func(t *testing.T) [][]string {
		rows, err := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		require.NoError(t, err)
		got, err := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, err)
		return got
	}

	// 1. E4: Newer rejected write B ('4GiB') rolling back while older valid write A ('3GiB')
	// is still in flight must restore A's '3GiB' rather than '2GiB', and A's confirmation
	// must survive subsequent reloads.
	t.Run("e4_newer_reject_preserves_inflight_older_success", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var fired atomic.Bool
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val != "3GiB" || !fired.CompareAndSwap(false, true) {
				return origSysVar.SetGlobal(c, v, val)
			}
			var prev lockedPrevGlobalVar
			bKey, bTS, wErr := peer.replaceGlobalVariablesTableValueWithToken(
				context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
				name,
				"4GiB",
				false,
			)
			require.NoError(t, wErr)
			require.Equal(t, "3GiB", prev.val)
			total(8 * gib)
			require.ErrorContains(t, origSysVar.SetGlobal(c, peer.sessionVars, "4GiB"), "exceeds 85% limit")
			did, rbErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prev.val, prev.had)
			require.NoError(t, rbErr)
			require.True(t, did)
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&hook)
		defer variable.RegisterSysVar(origSysVar)
		_, aErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		require.True(t, fired.Load())
		require.NoError(t, aErr)
		require.Equal(t, [][]string{{"3GiB"}}, readTable(t))

		total(10 * gib)
		mErr, rErr := dom.RebuildSysVarCacheSync(nil)
		require.NoError(t, mErr)
		require.NoError(t, rErr)
		cached, gErr := dom.GetGlobalVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "3GiB", cached)
		require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 3*gib, memory.GlobalMemArbitrator().Limit())
	})

	// 2. E5 & Standards #2: Transient non-ErrNotFound KV snapshot error during confirmation
	// triggers retry and succeeds; persistent confirmation failure across all 3 attempts
	// returns an explicit error and reverts table/cache/runtime/arbitrator to '2GiB'.
	t.Run("e5_confirm_retry_and_exhaustion_rollback", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		kvErr := errors.New("injected tikv region unavailable")
		var (
			failRemaining      atomic.Int32
			armConfirmFailures atomic.Int32
		)
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			err := origSysVar.SetGlobal(c, v, val)
			if err == nil && val == "3GiB" {
				if n := armConfirmFailures.Swap(0); n > 0 {
					failRemaining.Store(n)
				}
			}
			return err
		}
		snapFn := func(target *session) (kv.Snapshot, error) {
			snap, sErr := origSnapGetter(target)
			if sErr != nil {
				return nil, sErr
			}
			if rem := failRemaining.Load(); rem > 0 {
				failRemaining.Add(-1)
				w := &errInjectingSnapshot{Snapshot: snap, err: kvErr}
				w.failCalls.Store(1)
				return w, nil
			}
			return snap, nil
		}
		customSnapGetter.Store(&snapFn)
		defer customSnapGetter.Store(nil)

		// 2a. Single transient KV snapshot error during confirm retries and succeeds.
		armConfirmFailures.Store(1)
		variable.RegisterSysVar(&hook)
		_, oneErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		require.NoError(t, oneErr)
		require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
		require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())

		// 2b. Persistent confirmation failure across all 3 attempts fails closed and reverts to '2GiB'.
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
		armConfirmFailures.Store(3)
		variable.RegisterSysVar(&hook)
		_, threeErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		failRemaining.Store(0)
		require.ErrorContains(t, threeErr, "confirm global variable tidb_server_memory_limit failed")
		require.ErrorContains(t, threeErr, "read embedded memory limit MVCC key")
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
		cached, gErr := dom.GetGlobalVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "2GiB", cached)
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
	})

	// 3. E9: Ordinary reload while an unconfirmed pending write is in mysql.global_variables
	// activates the confirmed '2GiB' baseline rather than the unconfirmed '3GiB' write.
	t.Run("e9_unconfirmed_pending_ignored_on_ordinary_reload", func(t *testing.T) {
		total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var prev lockedPrevGlobalVar
		pKey, pTS, wErr := peer.replaceGlobalVariablesTableValueWithToken(
			context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
			name,
			"3GiB",
			false,
		)
		require.NoError(t, wErr)
		require.Equal(t, [][]string{{"3GiB"}}, readTable(t))

		mErr, rErr := dom.RebuildSysVarCacheSync(nil)
		require.NoError(t, mErr)
		require.NoError(t, rErr)
		cached, gErr := dom.GetGlobalVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "2GiB", cached)
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())

		did, rbErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, pKey, pTS, "3GiB", prev.val, prev.had)
		require.NoError(t, rbErr)
		require.True(t, did)
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
	})

	// 4. Standards #2 (AGENTS.md:157): Corrupt JSON in mysql.tidb state row surfaces
	// actionable errors instead of being silently treated as missing and overwritten.
	t.Run("standards_corrupt_persist_state_propagates_error", func(t *testing.T) {
		total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		MustExec(
			t,
			peer,
			fmt.Sprintf(
				"REPLACE INTO mysql.tidb (variable_name, variable_value, comment) VALUES ('%s', '{corrupt-json', 'test')",
				memory.EmbeddedMemoryLimitStateKey,
			),
		)
		t.Cleanup(func() {
			_, _ = exec(
				peer,
				fmt.Sprintf("DELETE FROM mysql.tidb WHERE variable_name = '%s'", memory.EmbeddedMemoryLimitStateKey),
			)
		})

		_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		require.ErrorContains(t, setErr, "corrupt tidb_one_server_memory_limit_state state in mysql.tidb")
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))

		_, rebuildErr := dom.RebuildSysVarCacheSync(nil)
		require.ErrorContains(t, rebuildErr, "corrupt tidb_one_server_memory_limit_state state in mysql.tidb")

		// Cleanup corrupt state and verify normal operation resumes.
		MustExec(t, peer, fmt.Sprintf("DELETE FROM mysql.tidb WHERE variable_name = '%s'", memory.EmbeddedMemoryLimitStateKey))
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	})

	// 5. H4: When a strictly newer write B ('4GiB') commits and confirms before older
	// write A ('3GiB') confirms, A must recognize it was superseded rather than falsely
	// claiming '3GiB' was "persisted and confirmed" when post-confirm rebuild fails, and
	// must converge cleanly to '4GiB' when rebuild succeeds.
	t.Run("h4_superseded_write_distinguished_from_confirmed", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		// 5a. Post-confirm rebuild fails all 3 attempts after B confirmed '4GiB'.
		var fired atomic.Bool
		var tries atomic.Int32
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val == "3GiB" && fired.CompareAndSwap(false, true) {
				var prev lockedPrevGlobalVar
				k, ts, wErr := peer.replaceGlobalVariablesTableValueWithToken(
					context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
					name,
					"4GiB",
					false,
				)
				if wErr != nil {
					return wErr
				}
				if cErr := peer.confirmEmbeddedGlobalServerMemoryLimit(name, k, ts, "4GiB"); cErr != nil {
					return cErr
				}
			}
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&hook)
		defer variable.RegisterSysVar(origSysVar)
		postFail := func(*domain.Domain) (error, error) {
			tries.Add(1)
			return nil, errors.New("injected read error")
		}
		embeddedMemLimitRebuildSysVarCacheHook.Store(&postFail)
		defer embeddedMemLimitRebuildSysVarCacheHook.Store(nil)

		_, aErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		embeddedMemLimitRebuildSysVarCacheHook.Store(nil)
		variable.RegisterSysVar(origSysVar)
		require.True(t, fired.Load())
		require.Equal(t, int32(3), tries.Load())
		require.Error(t, aErr)
		require.ErrorContains(t, aErr, "was superseded by a newer update")
		require.ErrorContains(t, aErr, "4GiB")
		require.ErrorContains(t, aErr, "injected read error")
		require.NotContains(t, aErr.Error(), `3GiB" persisted and confirmed`)
		require.Equal(t, [][]string{{"4GiB"}}, readTable(t))

		rows, qErr := exec(peer, fmt.Sprintf("SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		st, decErr := memory.DecodeEmbeddedMemoryLimitPersistState(got[0][0])
		require.NoError(t, decErr)
		require.Equal(t, "4GiB", st.AcceptedVal)
		require.Empty(t, st.Pending)

		// Subsequent reload converges cleanly to 4GiB.
		mErr, rErr := dom.RebuildSysVarCacheSync(nil)
		require.NoError(t, mErr)
		require.NoError(t, rErr)
		require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 4*gib, memory.ServerMemoryLimit.Load())

		// 5b. When post-confirm rebuild succeeds after supersession, A returns nil
		// and local node converges cleanly to peer's newer value ('3584MiB').
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
		var firedOK atomic.Bool
		hookOK := *origSysVar
		hookOK.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val == "3GiB" && firedOK.CompareAndSwap(false, true) {
				var prev lockedPrevGlobalVar
				k, ts, wErr := peer.replaceGlobalVariablesTableValueWithToken(
					context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
					name,
					"3584MiB",
					false,
				)
				if wErr != nil {
					return wErr
				}
				if cErr := peer.confirmEmbeddedGlobalServerMemoryLimit(name, k, ts, "3584MiB"); cErr != nil {
					return cErr
				}
			}
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&hookOK)
		defer variable.RegisterSysVar(origSysVar)
		_, aOKErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		require.True(t, firedOK.Load())
		require.NoError(t, aOKErr)
		require.Equal(t, [][]string{{"3584MiB"}}, readTable(t))
		require.Equal(t, "3584MiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, uint64(3584)<<20, memory.ServerMemoryLimit.Load())
	})

	// 6. I7: Real SET GLOBAL SQL completion after durable late confirmation across
	// same (no B), same_pending (unconfirmed B in Pending), and superseded (confirmed B),
	// with both succeeding and failing post-confirm cache rebuilds.
	for _, mode := range []string{"same", "same_pending", "superseded"} {
		for _, postFails := range []bool{false, true} {
			t.Run(fmt.Sprintf("i7_sql_%s_postFails_%t", mode, postFails), func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				stateOf := func() (memory.EmbeddedMemoryLimitPersistState, error) {
					rows, e := exec(peer, fmt.Sprintf("SELECT variable_value FROM mysql.tidb WHERE variable_name='%s'", memory.EmbeddedMemoryLimitStateKey))
					if e != nil {
						return memory.EmbeddedMemoryLimitPersistState{}, e
					}
					got, e := ResultSetToStringSlice(ctx, peer, rows)
					if e != nil {
						return memory.EmbeddedMemoryLimitPersistState{}, e
					}
					if len(got) != 1 {
						return memory.EmbeddedMemoryLimitPersistState{}, fmt.Errorf("state rows=%d", len(got))
					}
					return memory.DecodeEmbeddedMemoryLimitPersistState(got[0][0])
				}

				var attempted atomic.Uint64
				var fired atomic.Bool
				var calls, posts atomic.Int32
				var bKey kv.Key
				var bTS uint64
				var bPrev lockedPrevGlobalVar
				hook := *origSysVar
				hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
					if e := origSysVar.SetGlobal(c, v, val); e != nil {
						return e
					}
					if val != "3GiB" || !fired.CompareAndSwap(false, true) {
						return nil
					}
					st, e := stateOf()
					if e != nil {
						return e
					}
					if len(st.Pending) != 1 {
						return fmt.Errorf("unexpected pending %d", len(st.Pending))
					}
					a := st.Pending[0]
					attempted.Store(a.OrigCommitTS)
					key, e := hex.DecodeString(a.OrigKeyHex)
					if e != nil {
						return e
					}
					if mode != "superseded" {
						if e = peer.confirmEmbeddedGlobalServerMemoryLimit(name, key, a.OrigCommitTS, val); e != nil {
							return e
						}
					}
					if mode != "same" {
						bKey, bTS, e = peer.replaceGlobalVariablesTableValueWithToken(
							context.WithValue(ctx, lockedPrevGlobalVarKey{}, &bPrev),
							name,
							"4GiB",
							false,
						)
						if e != nil {
							return e
						}
						if mode == "superseded" {
							if e = peer.confirmEmbeddedGlobalServerMemoryLimit(name, bKey, bTS, "4GiB"); e != nil {
								return e
							}
						}
					}
					fn := func(target *session) (kv.Snapshot, error) {
						if calls.Add(1) <= 3 {
							return nil, errors.New("injected confirm read failure")
						}
						return origSnapGetter(target)
					}
					customSnapGetter.Store(&fn)
					return nil
				}
				variable.RegisterSysVar(&hook)
				defer variable.RegisterSysVar(origSysVar)
				defer customSnapGetter.Store(nil)
				refresh := func(d *domain.Domain) (error, error) {
					posts.Add(1)
					if postFails {
						return nil, errors.New("injected refresh failure")
					}
					return d.RebuildSysVarCacheSync(nil)
				}
				embeddedMemLimitRebuildSysVarCacheHook.Store(&refresh)
				defer embeddedMemLimitRebuildSysVarCacheHook.Store(nil)

				_, sqlErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
				variable.RegisterSysVar(origSysVar)
				customSnapGetter.Store(nil)
				embeddedMemLimitRebuildSysVarCacheHook.Store(nil)

				st, e := stateOf()
				require.NoError(t, e)
				require.True(t, fired.Load())
				require.NotZero(t, attempted.Load())
				immediateRuntime := memory.ServerMemoryLimitOriginText.Load()
				require.Equal(t, int32(4), calls.Load())
				if postFails {
					require.Equal(t, int32(3), posts.Load())
				} else {
					require.Equal(t, int32(1), posts.Load())
				}

				if mode == "superseded" {
					require.Greater(t, st.AcceptedTS, attempted.Load())
					require.Equal(t, "4GiB", st.AcceptedVal)
					require.ErrorContains(t, sqlErr, "injected confirm read failure")
					require.NotContains(t, sqlErr.Error(), `3GiB" persisted and confirmed`)
				} else {
					require.Equal(t, attempted.Load(), st.AcceptedTS)
					require.Equal(t, "3GiB", st.AcceptedVal)
					// In BOTH same and same_pending, runtime MUST stay 3GiB (NEVER revert to 2GiB)!
					require.Equal(t, "3GiB", immediateRuntime)
					if postFails {
						require.ErrorContains(t, sqlErr, "persisted and confirmed, but synchronous local apply failed")
					} else {
						require.NoError(t, sqlErr)
					}
				}

				if mode == "same_pending" {
					did, confirmed, rbErr := peer.rollbackGlobalVariablesTableValueIfOwnedEx(name, bKey, bTS, "4GiB", bPrev.val, bPrev.had)
					require.NoError(t, rbErr)
					require.True(t, did)
					require.False(t, confirmed)
				}
				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, st.AcceptedVal, memory.ServerMemoryLimitOriginText.Load())
			})
		}
	}
}

func TestReviewR6FClusteredPKGlobalVariablesE4(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 10*gib)
	total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	peer, err := createSession(store)
	require.NoError(t, err)
	defer peer.Close()

	// Recreate mysql.global_variables with a CLUSTERED primary key so every write to
	// 'tidb_server_memory_limit' shares the exact same physical KV record key (kA == kB).
	MustExec(t, se, "CREATE TABLE mysql.global_variables_clustered_tmp LIKE mysql.global_variables")
	MustExec(t, se, "INSERT INTO mysql.global_variables_clustered_tmp SELECT * FROM mysql.global_variables")
	MustExec(t, se, "DROP TABLE mysql.global_variables")
	MustExec(
		t,
		se,
		"CREATE TABLE mysql.global_variables (VARIABLE_NAME VARCHAR(64) NOT NULL PRIMARY KEY /*T![clustered_index] CLUSTERED */, VARIABLE_VALUE VARCHAR(16383) DEFAULT NULL)",
	)
	MustExec(t, se, "INSERT INTO mysql.global_variables SELECT * FROM mysql.global_variables_clustered_tmp")
	MustExec(t, se, "DROP TABLE mysql.global_variables_clustered_tmp")

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	ctx := context.Background()

	readTable := func(t *testing.T) [][]string {
		rows, err := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		require.NoError(t, err)
		got, err := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, err)
		return got
	}

	// Verify kA == kB on the clustered-PK table.
	k1, ts1, err := se.replaceGlobalVariablesTableValueWithToken(ctx, name, "2GiB", false)
	require.NoError(t, err)
	k2, ts2, err := peer.replaceGlobalVariablesTableValueWithToken(ctx, name, "2GiB", false)
	require.NoError(t, err)
	require.Equal(t, k1, k2, "clustered PK must produce identical record keys (kA == kB)")
	require.Greater(t, ts2, ts1)

	// 1. E4 on clustered PK: A('3GiB') valid at 8 GiB + B('4GiB') rejected at 8 GiB
	// -> B rolls back to '3GiB', A confirms '3GiB', reload keeps '3GiB'.
	t.Run("clustered_pk_a_valid_b_rejected_preserves_3gib", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var fired atomic.Bool
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val != "3GiB" || !fired.CompareAndSwap(false, true) {
				return origSysVar.SetGlobal(c, v, val)
			}
			var prev lockedPrevGlobalVar
			bKey, bTS, wErr := peer.replaceGlobalVariablesTableValueWithToken(
				context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
				name,
				"4GiB",
				false,
			)
			require.NoError(t, wErr)
			require.Equal(t, k1, bKey)
			require.Equal(t, "3GiB", prev.val)
			total(8 * gib)
			require.ErrorContains(t, origSysVar.SetGlobal(c, peer.sessionVars, "4GiB"), "exceeds 85% limit")
			did, rbErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prev.val, prev.had)
			require.NoError(t, rbErr)
			require.True(t, did)
			require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&hook)
		defer variable.RegisterSysVar(origSysVar)
		_, aErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		require.True(t, fired.Load())
		require.NoError(t, aErr)
		require.Equal(t, [][]string{{"3GiB"}}, readTable(t))

		total(10 * gib)
		mErr, rErr := dom.RebuildSysVarCacheSync(nil)
		require.NoError(t, mErr)
		require.NoError(t, rErr)
		cached, gErr := dom.GetGlobalVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "3GiB", cached)
		require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 3*gib, memory.GlobalMemArbitrator().Limit())
	})

	// 2. D7 on clustered PK: A('3GiB') rejected at 6 GiB + B('4GiB') rejected at 6 GiB
	// -> B rolls back to pending '3GiB', A rolls back to accepted '2GiB', reload keeps '2GiB'.
	t.Run("clustered_pk_both_rejected_restores_2gib", func(t *testing.T) {
		total(10 * gib)
		defer total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var fired atomic.Bool
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val != "3GiB" || !fired.CompareAndSwap(false, true) {
				return origSysVar.SetGlobal(c, v, val)
			}
			var prev lockedPrevGlobalVar
			bKey, bTS, wErr := peer.replaceGlobalVariablesTableValueWithToken(
				context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
				name,
				"4GiB",
				false,
			)
			require.NoError(t, wErr)
			require.Equal(t, k1, bKey)
			require.Equal(t, "3GiB", prev.val)
			total(6 * gib)
			require.ErrorContains(t, origSysVar.SetGlobal(c, peer.sessionVars, "4GiB"), "exceeds 85% limit")
			did, rbErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prev.val, prev.had)
			require.NoError(t, rbErr)
			require.True(t, did)
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&hook)
		defer variable.RegisterSysVar(origSysVar)
		_, aErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		require.True(t, fired.Load())
		require.ErrorContains(t, aErr, "exceeds 85% limit")
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))

		total(10 * gib)
		mErr, rErr := dom.RebuildSysVarCacheSync(nil)
		require.NoError(t, mErr)
		require.NoError(t, rErr)
		cached, gErr := dom.GetGlobalVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "2GiB", cached)
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
	})

	// 3. InPlaceABA on clustered PK remains airtight (!tip.Restored enforces origTS == myCommitTS).
	t.Run("clustered_pk_inplace_aba_still_refuses_stale_rollback", func(t *testing.T) {
		total(10 * gib)
		var prev lockedPrevGlobalVar
		aKey, aTS, wErr := se.replaceGlobalVariablesTableValueWithToken(
			context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
			name,
			"3GiB",
			false,
		)
		require.NoError(t, wErr)
		require.Equal(t, k1, aKey)
		MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		did, rbErr := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey, aTS, "3GiB", "2GiB", true)
		require.NoError(t, rbErr)
		require.False(t, did)
		require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
	})
}

func TestReviewR6FPostConfirmRebuildAndBroadcast(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 12*gib)
	total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	origSnapGetter := embeddedMemLimitSnapshotGetter
	t.Cleanup(func() {
		embeddedMemLimitSnapshotGetter = origSnapGetter
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	total(12 * gib)
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '4GiB'")
	require.Equal(t, 4*gib, memory.ServerMemoryLimit.Load())

	// Simulate an etcd watcher / background ordinary rebuild racing strictly between
	// RebuildSysVarCacheSyncForEmbeddedLimit (candidate == "6GiB") and CONFIRM
	// committing {AcceptedVal: "6GiB", Pending: nil}. While Pending is still non-empty,
	// the ordinary rebuild resolves to AcceptedVal ("4GiB"); post-confirm rebuild +
	// broadcast must re-lock "6GiB" locally before SET GLOBAL returns and allow peers
	// to load "6GiB".
	candidateValidated := make(chan struct{})
	watcherRebuiltWhilePending := make(chan struct{})
	testDone := make(chan struct{})
	bgDone := make(chan error, 1)
	var (
		closeValidatedOnce sync.Once
		closeWatcherOnce   sync.Once
		closeTestDoneOnce  sync.Once
		bgJoined           atomic.Bool
	)
	releaseValidated := func() { closeValidatedOnce.Do(func() { close(candidateValidated) }) }
	releaseWatcher := func() { closeWatcherOnce.Do(func() { close(watcherRebuiltWhilePending) }) }
	closeTestDone := func() { closeTestDoneOnce.Do(func() { close(testDone) }) }

	var hookFired atomic.Bool
	hook := *origSysVar
	hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
		callErr := origSysVar.SetGlobal(c, v, val)
		if callErr == nil && val == "6GiB" && hookFired.CompareAndSwap(false, true) {
			releaseValidated()
		}
		return callErr
	}
	variable.RegisterSysVar(&hook)

	var confirmPaused atomic.Bool
	embeddedMemLimitSnapshotGetter = func(innerSe *session) (kv.Snapshot, error) {
		if hookFired.Load() && confirmPaused.CompareAndSwap(false, true) {
			select {
			case <-watcherRebuiltWhilePending:
			case <-testDone:
			}
		}
		return origSnapGetter(innerSe)
	}

	go func() {
		defer releaseWatcher()
		select {
		case <-candidateValidated:
		case <-testDone:
			bgDone <- nil
			return
		}
		mErr, rErr := dom.RebuildSysVarCacheSync(nil)
		releaseWatcher()
		if rErr != nil {
			bgDone <- rErr
			return
		}
		bgDone <- mErr
	}()
	defer func() {
		closeTestDone()
		releaseValidated()
		releaseWatcher()
		embeddedMemLimitSnapshotGetter = origSnapGetter
		variable.RegisterSysVar(origSysVar)
		if !bgJoined.Load() {
			select {
			case <-bgDone:
				bgJoined.Store(true)
			case <-time.After(10 * time.Second):
				t.Error("timed out joining background watcher goroutine during cleanup")
			}
		}
	}()

	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '6GiB'")
	if !hookFired.Load() {
		closeTestDone()
	}
	var bgErr error
	select {
	case bgErr = <-bgDone:
		bgJoined.Store(true)
	case <-time.After(10 * time.Second):
		closeTestDone()
		t.Fatal("timed out waiting for background watcher goroutine")
	}
	require.NoError(t, bgErr)
	require.True(t, hookFired.Load())
	require.True(t, confirmPaused.Load())

	// Immediately upon SET GLOBAL returning nil, local runtime, arbitrator, and
	// sysvar cache must reflect the confirmed 6GiB (not clobbered back to 4GiB).
	require.Equal(t, 6*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 6*gib, memory.GlobalMemArbitrator().Limit())
	cached, err := dom.GetGlobalVar(name)
	require.NoError(t, err)
	require.Equal(t, "6GiB", cached)

	// Peer ordinary reload after post-confirm broadcast must also observe 6GiB.
	mErr, rErr := dom.RebuildSysVarCacheSync(nil)
	require.NoError(t, rErr)
	require.NoError(t, mErr)
	require.Equal(t, 6*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 6*gib, memory.GlobalMemArbitrator().Limit())
	peerCached, err := dom.GetGlobalVar(name)
	require.NoError(t, err)
	require.Equal(t, "6GiB", peerCached)
}

func TestReviewR6GE9SingleSnapshotReloadBarrier(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 10*gib)
	total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	peer, err := createSession(store)
	require.NoError(t, err)
	defer peer.Close()

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	ctx := context.Background()

	readTable := func(t *testing.T) [][]string {
		rows, qErr := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		return got
	}
	readState := func(t *testing.T) memory.EmbeddedMemoryLimitPersistState {
		rows, qErr := exec(peer, fmt.Sprintf("SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		require.Len(t, got, 1)
		st, decErr := memory.DecodeEmbeddedMemoryLimitPersistState(got[0][0])
		require.NoError(t, decErr)
		return st
	}

	for _, iso := range []string{"REPEATABLE-READ", "READ-COMMITTED"} {
		t.Run("isolation_"+iso, func(t *testing.T) {
			total(10 * gib)
			MustExec(t, se, fmt.Sprintf("SET GLOBAL transaction_isolation = '%s'", iso))
			MustExec(t, se, fmt.Sprintf("SET SESSION transaction_isolation = '%s'", iso))
			MustExec(t, peer, fmt.Sprintf("SET SESSION transaction_isolation = '%s'", iso))
			defer func() {
				MustExec(t, se, "SET GLOBAL transaction_isolation = 'REPEATABLE-READ'")
				MustExec(t, se, "SET SESSION transaction_isolation = 'REPEATABLE-READ'")
				MustExec(t, peer, "SET SESSION transaction_isolation = 'REPEATABLE-READ'")
			}()

			MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
			require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())

			// Node A writes tentative '3GiB' (Pending=[3GiB], Accepted=2GiB).
			var prev lockedPrevGlobalVar
			aKey, aTS, wErr := se.replaceGlobalVariablesTableValueWithToken(
				context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
				name,
				"3GiB",
				false,
			)
			require.NoError(t, wErr)
			require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
			require.Len(t, readState(t).Pending, 1)

			// Pause Node B's ordinary reload right AFTER reading mysql.global_variables (3GiB)
			// and strictly BEFORE reading mysql.tidb.
			betweenReads := make(chan struct{})
			releaseNodeB := make(chan struct{})
			var (
				pausedOnce   atomic.Bool
				releaseOnce  sync.Once
				workerJoined atomic.Bool
			)
			releaseWorker := func() { releaseOnce.Do(func() { close(releaseNodeB) }) }
			restoreHook := domain.SetEmbeddedSysVarReloadBetweenReadsHookForTest(func() {
				if pausedOnce.CompareAndSwap(false, true) {
					close(betweenReads)
					<-releaseNodeB
				}
			})

			type reloadRes struct {
				memErr error
				rebErr error
			}
			nodeBDone := make(chan reloadRes, 1)
			go func() {
				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				nodeBDone <- reloadRes{memErr: mErr, rebErr: rErr}
			}()
			// Registered AFTER the outer transaction_isolation restore defer so LIFO
			// releases and joins Node B (freeing rebuildLock) BEFORE any outer defer
			// executes SET GLOBAL / NotifyUpdateSysVarCache even if an assertion fails.
			defer func() {
				releaseWorker()
				restoreHook()
				if !workerJoined.Load() {
					select {
					case <-nodeBDone:
						workerJoined.Store(true)
					case <-time.After(10 * time.Second):
						t.Error("timed out joining Node B reload worker during cleanup")
					}
				}
			}()

			select {
			case <-betweenReads:
			case res := <-nodeBDone:
				workerJoined.Store(true)
				t.Fatalf("Node B finished before between-reads barrier: memErr=%v rebErr=%v", res.memErr, res.rebErr)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for Node B between-reads barrier")
			}

			// While Node B is paused between reading mysql.global_variables and mysql.tidb,
			// Node A completes a full rollback 3GiB -> 2GiB and clears Pending.
			did, rbErr := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey, aTS, "3GiB", prev.val, prev.had)
			require.NoError(t, rbErr)
			require.True(t, did)
			require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
			require.Empty(t, readState(t).Pending)

			releaseWorker()
			var res reloadRes
			select {
			case res = <-nodeBDone:
				workerJoined.Store(true)
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for Node B reload worker")
			}
			restoreHook()
			require.True(t, pausedOnce.Load())
			require.NoError(t, res.rebErr)
			require.NoError(t, res.memErr)

			// Node B MUST have read both tables from one MVCC snapshot and stayed at 2GiB.
			cached, gErr := dom.GetGlobalVar(name)
			require.NoError(t, gErr)
			require.Equal(t, "2GiB", cached)
			require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
			require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
			require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
		})
	}

	// Red-Team check: SET INSTANCE DEFAULT on another node while a peer holds an unconfirmed
	// tentative 3GiB write (Pending=[3GiB], Accepted=2GiB) must resolve to confirmed 2GiB.
	t.Run("set_instance_default_ignores_unconfirmed_pending", func(t *testing.T) {
		total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
		MustExec(t, peer, "SET INSTANCE tidb_server_memory_limit = '1536MiB'")

		var prev lockedPrevGlobalVar
		aKey, aTS, wErr := se.replaceGlobalVariablesTableValueWithToken(
			context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
			name,
			"3GiB",
			false,
		)
		require.NoError(t, wErr)
		require.Equal(t, [][]string{{"3GiB"}}, readTable(t))

		// At 7 GiB total (85% = 5.95 GiB), 3GiB + 3GiB = 6GiB would fail, while 2GiB + 3GiB = 5GiB succeeds.
		total(7 * gib)
		defer total(10 * gib)
		MustExec(t, peer, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
		_, pinned := memory.EmbeddedInstanceServerMemoryLimit()
		require.False(t, pinned)
		require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())

		did, rbErr := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey, aTS, "3GiB", prev.val, prev.had)
		require.NoError(t, rbErr)
		require.True(t, did)
	})
}

func TestReviewR6GE4ExactRestoreCommitTS(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	layouts := []struct {
		name           string
		clusteredGV    bool
		clusteredTD    bool
		utf8mb4GenCI   bool
		newCollationOn bool
	}{
		{name: "non_clustered_pk", clusteredGV: false, clusteredTD: false},
		{name: "clustered_pk_global_variables", clusteredGV: true, clusteredTD: false},
		{name: "clustered_pk_both_tables", clusteredGV: true, clusteredTD: true},
		{name: "clustered_pk_utf8mb4_general_ci_new_collation", clusteredGV: true, clusteredTD: true, utf8mb4GenCI: true, newCollationOn: true},
	}

	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			if layout.newCollationOn {
				oldNewCol := config.GetGlobalConfig().NewCollationsEnabledOnFirstBootstrap
				config.UpdateGlobal(func(c *config.Config) {
					c.NewCollationsEnabledOnFirstBootstrap = true
				})
				defer config.UpdateGlobal(func(c *config.Config) {
					c.NewCollationsEnabledOnFirstBootstrap = oldNewCol
				})
			}

			memory.SetupGlobalMemArbitratorForTest(t.TempDir())
			defer memory.CleanupGlobalMemArbitratorForTest()
			setTotal := installAtomicMemTotalForTest(t, 10*gib)
			total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

			origLimit := memory.ServerMemoryLimit.Load()
			origText := memory.ServerMemoryLimitOriginText.Load()
			origSysVar := variable.GetSysVar(name)
			t.Cleanup(func() {
				memory.ClearEmbeddedMemoryBudget()
				variable.RegisterSysVar(origSysVar)
				memory.ServerMemoryLimit.Store(origLimit)
				memory.ServerMemoryLimitOriginText.Store(origText)
				gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
			})

			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			defer dom.Close()
			if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
				<-h.InitStatsDone
			}

			se, err := createSession(store)
			require.NoError(t, err)
			defer se.Close()
			peer, err := createSession(store)
			require.NoError(t, err)
			defer peer.Close()
			third, err := createSession(store)
			require.NoError(t, err)
			defer third.Close()

			if layout.newCollationOn {
				require.True(t, collate.NewCollationEnabled())
			}
			colSuffix := ""
			if layout.utf8mb4GenCI {
				colSuffix = " CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"
			}
			if layout.clusteredGV {
				MustExec(t, se, "RENAME TABLE mysql.global_variables TO mysql.global_variables_r6g_tmp")
				MustExec(t, se, "CREATE TABLE mysql.global_variables (VARIABLE_NAME VARCHAR(64) NOT NULL PRIMARY KEY /*T![clustered_index] CLUSTERED */, VARIABLE_VALUE VARCHAR(16383) DEFAULT NULL)"+colSuffix)
				MustExec(t, se, "INSERT INTO mysql.global_variables SELECT * FROM mysql.global_variables_r6g_tmp")
				MustExec(t, se, "DROP TABLE mysql.global_variables_r6g_tmp")
			}
			if layout.clusteredTD {
				MustExec(t, se, "RENAME TABLE mysql.tidb TO mysql.tidb_r6g_tmp")
				MustExec(t, se, "CREATE TABLE mysql.tidb (VARIABLE_NAME VARCHAR(64) NOT NULL PRIMARY KEY /*T![clustered_index] CLUSTERED */, VARIABLE_VALUE VARCHAR(1024) DEFAULT NULL, COMMENT VARCHAR(1024))"+colSuffix)
				MustExec(t, se, "INSERT INTO mysql.tidb SELECT * FROM mysql.tidb_r6g_tmp")
				MustExec(t, se, "DROP TABLE mysql.tidb_r6g_tmp")
			}

			memory.RegisterEmbeddedMemoryBudget(3*gib, false)
			MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
			ctx := context.Background()

			readTable := func(t *testing.T) [][]string {
				rows, qErr := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				require.NoError(t, qErr)
				got, sErr := ResultSetToStringSlice(ctx, peer, rows)
				require.NoError(t, sErr)
				return got
			}
			readState := func(t *testing.T) memory.EmbeddedMemoryLimitPersistState {
				rows, qErr := exec(peer, fmt.Sprintf("SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				require.NoError(t, qErr)
				got, sErr := ResultSetToStringSlice(ctx, peer, rows)
				require.NoError(t, sErr)
				require.Len(t, got, 1)
				st, decErr := memory.DecodeEmbeddedMemoryLimitPersistState(got[0][0])
				require.NoError(t, decErr)
				return st
			}
			writeTentative := func(t *testing.T, s *session, val string) (kv.Key, uint64, lockedPrevGlobalVar) {
				var prev lockedPrevGlobalVar
				k, ts, wErr := s.replaceGlobalVariablesTableValueWithToken(
					context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
					name,
					val,
					false,
				)
				require.NoError(t, wErr)
				require.NotEmpty(t, k)
				require.Positive(t, ts)
				return k, ts, prev
			}

			// 1. B rolls back restoring different-value predecessor A (3GiB); external SQL
			// then performs A(3GiB) -> C(1536MiB) -> A(3GiB). Both A's confirm AND A's rollback
			// must detect actTS != C_restore and refuse to claim/clobber the external row.
			t.Run("restored_pred_external_aba_refuses_confirm_and_rollback", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				aKey, aTS, _ := writeTentative(t, se, "3GiB")
				bKey, bTS, prevB := writeTentative(t, peer, "4GiB")
				didB, rbErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prevB.val, prevB.had)
				require.NoError(t, rbErr)
				require.True(t, didB)
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))

				// External SQL: A(3GiB) -> C(1536MiB) -> A(3GiB)
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")

				// Confirm must fail closed.
				confirmErr := se.confirmEmbeddedGlobalServerMemoryLimit(name, aKey, aTS, "3GiB")
				require.ErrorContains(t, confirmErr, "pending tip row modified externally")
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))

				// Rollback must refuse to overwrite, preserve external 3GiB, and clear Pending.
				didA, rbAErr := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey, aTS, "3GiB", "2GiB", true)
				require.NoError(t, rbAErr)
				require.False(t, didA)
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
				require.Empty(t, readState(t).Pending)
			})

			// 2. B rolls back restoring different-value predecessor A (3GiB) with NO external write:
			// A's confirm succeeds AND (in a fresh cycle) A's rollback succeeds restoring 2GiB.
			t.Run("restored_pred_no_external_write_confirm_and_rollback", func(t *testing.T) {
				total(10 * gib)
				// 2a. Confirm succeeds.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				aKey, aTS, _ := writeTentative(t, se, "3GiB")
				bKey, bTS, prevB := writeTentative(t, peer, "4GiB")
				didB, rbErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prevB.val, prevB.had)
				require.NoError(t, rbErr)
				require.True(t, didB)
				require.NoError(t, se.confirmEmbeddedGlobalServerMemoryLimit(name, aKey, aTS, "3GiB"))
				require.Empty(t, readState(t).Pending)
				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())

				// 2b. Rollback succeeds restoring 2GiB.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				aKey2, aTS2, prevA2 := writeTentative(t, se, "3GiB")
				bKey2, bTS2, prevB2 := writeTentative(t, peer, "4GiB")
				didB2, rbErr2 := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey2, bTS2, "4GiB", prevB2.val, prevB2.had)
				require.NoError(t, rbErr2)
				require.True(t, didB2)
				didA2, rbAErr2 := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey2, aTS2, "3GiB", prevA2.val, prevA2.had)
				require.NoError(t, rbAErr2)
				require.True(t, didA2)
				require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
				require.Empty(t, readState(t).Pending)
			})

			// 3. 3-deep stack [C, A, B]: B rolls back restoring A, then non-tip C rolls back
			// (advancing mysql.tidb's CommitTS while durably hydrating A.ActiveCommitTS = C_restore).
			t.Run("three_deep_stack_non_tip_rollback_preserves_exact_restore_ts", func(t *testing.T) {
				total(10 * gib)
				// 3a. No external write -> A still matches C_restore and confirms cleanly.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				cKey, cTS, prevC := writeTentative(t, third, "2560MiB")
				aKey, aTS, _ := writeTentative(t, se, "3GiB")
				bKey, bTS, prevB := writeTentative(t, peer, "4GiB")
				didB, rbBErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prevB.val, prevB.had)
				require.NoError(t, rbBErr)
				require.True(t, didB)
				// Non-tip C rolls back (modifies mysql.tidb without touching mysql.global_variables).
				didC, rbCErr := third.rollbackGlobalVariablesTableValueIfOwned(name, cKey, cTS, "2560MiB", prevC.val, prevC.had)
				require.NoError(t, rbCErr)
				require.False(t, didC)
				stAfterC := readState(t)
				require.Len(t, stAfterC.Pending, 1)
				require.Positive(t, stAfterC.Pending[0].ActiveCommitTS, "non-tip rollback must durably stamp A.ActiveCommitTS == C_restore")
				require.NoError(t, se.confirmEmbeddedGlobalServerMemoryLimit(name, aKey, aTS, "3GiB"))
				require.Empty(t, readState(t).Pending)

				// 3b. External A->X->A after non-tip C rollback -> A rejects both confirm and rollback.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				cKey2, cTS2, prevC2 := writeTentative(t, third, "2560MiB")
				aKey2, aTS2, prevA2 := writeTentative(t, se, "3GiB")
				bKey2, bTS2, prevB2 := writeTentative(t, peer, "4GiB")
				didB2, rbBErr2 := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey2, bTS2, "4GiB", prevB2.val, prevB2.had)
				require.NoError(t, rbBErr2)
				require.True(t, didB2)
				didC2, rbCErr2 := third.rollbackGlobalVariablesTableValueIfOwned(name, cKey2, cTS2, "2560MiB", prevC2.val, prevC2.had)
				require.NoError(t, rbCErr2)
				require.False(t, didC2)
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")

				require.ErrorContains(t, se.confirmEmbeddedGlobalServerMemoryLimit(name, aKey2, aTS2, "3GiB"), "pending tip row modified externally")
				didA2, rbAErr2 := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey2, aTS2, "3GiB", prevA2.val, prevA2.had)
				require.NoError(t, rbAErr2)
				require.False(t, didA2)
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
				require.Empty(t, readState(t).Pending)
			})

			// 4. healRejectedEmbeddedMemoryLimit checks exact commitTS before overwriting:
			// external A->X->A after rejection is preserved and Pending is cleared.
			t.Run("heal_rejected_preserves_external_aba", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				aKey, aTS, _ := writeTentative(t, se, "3GiB")
				se.markEmbeddedMemoryLimitPendingRejected(aKey, aTS, "3GiB")
				require.True(t, readState(t).Pending[0].Rejected)

				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")

				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
				require.Empty(t, readState(t).Pending)
				require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
			})

			// 5. G6: Physical table replacement (RENAME TABLE mysql.global_variables TO gv_old,
			// gv_new TO mysql.global_variables) must NEVER allow stale rollback, confirm, or
			// heal to claim or overwrite the replacement table using gv_old's record key.
			for _, rewriteNew := range []bool{false, true} {
				subName := "physical_table_replacement_plain"
				if rewriteNew {
					subName = "physical_table_replacement_rewritten_aba"
				}
				t.Run(subName, func(t *testing.T) {
					total(10 * gib)
					MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

					// 5a. Restored predecessor path (B rolls back restoring A's 3GiB, then table swap).
					aKey, aTS, prevA := writeTentative(t, se, "3GiB")
					bKey, bTS, prevB := writeTentative(t, peer, "4GiB")
					didB, rbBErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prevB.val, prevB.had)
					require.NoError(t, rbBErr)
					require.True(t, didB)

					MustExec(t, third, "DROP TABLE IF EXISTS mysql.gv_new, mysql.gv_old")
					MustExec(t, third, "CREATE TABLE mysql.gv_new LIKE mysql.global_variables")
					MustExec(t, third, "INSERT INTO mysql.gv_new SELECT * FROM mysql.global_variables")
					MustExec(t, third, "RENAME TABLE mysql.global_variables TO mysql.gv_old, mysql.gv_new TO mysql.global_variables")
					t.Cleanup(func() {
						_, _ = exec(third, "DROP TABLE IF EXISTS mysql.gv_old, mysql.gv_new")
					})
					if rewriteNew {
						MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
						MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
					}

					require.ErrorContains(t, se.confirmEmbeddedGlobalServerMemoryLimit(name, aKey, aTS, "3GiB"), "pending tip row modified externally")
					didA, rbAErr := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey, aTS, "3GiB", prevA.val, prevA.had)
					require.NoError(t, rbAErr)
					require.False(t, didA, "stale rollback must refuse to mutate replaced mysql.global_variables")
					require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
					require.Empty(t, readState(t).Pending)

					// 5b. Direct (non-restored) rejected tip + table swap: heal must preserve gv_new.
					MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
					cKey, cTS, _ := writeTentative(t, se, "3GiB")
					se.markEmbeddedMemoryLimitPendingRejected(cKey, cTS, "3GiB")
					MustExec(t, third, "DROP TABLE IF EXISTS mysql.gv_new2, mysql.gv_old2")
					MustExec(t, third, "CREATE TABLE mysql.gv_new2 LIKE mysql.global_variables")
					MustExec(t, third, "INSERT INTO mysql.gv_new2 SELECT * FROM mysql.global_variables")
					MustExec(t, third, "RENAME TABLE mysql.global_variables TO mysql.gv_old2, mysql.gv_new2 TO mysql.global_variables")
					t.Cleanup(func() {
						_, _ = exec(third, "DROP TABLE IF EXISTS mysql.gv_old2, mysql.gv_new2")
					})
					if rewriteNew {
						MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
						MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
					}

					mErr, rErr := dom.RebuildSysVarCacheSync(nil)
					require.NoError(t, mErr)
					require.NoError(t, rErr)
					require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
					require.Empty(t, readState(t).Pending)
					require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
				})
			}

			// 6. H5: Physical table replacement while a 2-deep pending stack [A(3GiB), B(4GiB)]
			// exists must NEVER let non-tip A's confirm or rollback promote stale state or let
			// ordinary reloads mask the replacement table's value.
			t.Run("h5_older_confirm_rollback_and_reload_after_table_swap", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				// 6a. Non-tip A confirms after table swap + rewrite 4GiB -> 1536MiB -> 4GiB.
				aKey, aTS, _ := writeTentative(t, se, "3GiB")
				bKey, bTS, prevB := writeTentative(t, peer, "4GiB")

				MustExec(t, third, "DROP TABLE IF EXISTS mysql.gv_h5_prior, mysql.gv_h5_copy")
				MustExec(t, third, "CREATE TABLE mysql.gv_h5_copy LIKE mysql.global_variables")
				MustExec(t, third, "INSERT INTO mysql.gv_h5_copy SELECT * FROM mysql.global_variables")
				MustExec(t, third, "RENAME TABLE mysql.global_variables TO mysql.gv_h5_prior, mysql.gv_h5_copy TO mysql.global_variables")
				t.Cleanup(func() {
					_, _ = exec(third, "DROP TABLE IF EXISTS mysql.gv_h5_prior, mysql.gv_h5_copy")
				})
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='4GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")

				// Even before A confirms or B rolls back, ordinary reload and direct resolved read
				// must NOT mask the replacement table's 4GiB with stale 2GiB.
				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())
				resolvedVal, hasResolved, resErr := peer.getResolvedEmbeddedGlobalServerMemoryLimit(ctx)
				require.NoError(t, resErr)
				require.True(t, hasResolved)
				require.Equal(t, "4GiB", resolvedVal)

				// Non-tip A's confirm must fail closed, clear stale Pending, and NEVER promote 3GiB.
				confirmErr := se.confirmEmbeddedGlobalServerMemoryLimit(name, aKey, aTS, "3GiB")
				require.ErrorContains(t, confirmErr, "pending tip row modified externally")
				stAfterA := readState(t)
				require.Empty(t, stAfterA.Pending)
				require.Equal(t, "4GiB", stAfterA.AcceptedVal)
				for range 2 {
					mErr, rErr = dom.RebuildSysVarCacheSync(nil)
					require.NoError(t, mErr)
					require.NoError(t, rErr)
					require.Equal(t, [][]string{{"4GiB"}}, readTable(t))
					require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())
				}

				// Stale B rollback must not mutate replacement table.
				didB, rbBErr := peer.rollbackGlobalVariablesTableValueIfOwned(name, bKey, bTS, "4GiB", prevB.val, prevB.had)
				require.NoError(t, rbBErr)
				require.False(t, didB)
				require.Equal(t, [][]string{{"4GiB"}}, readTable(t))
				MustExec(t, third, "DROP TABLE mysql.gv_h5_prior")

				// 6b. Non-tip A rolls back after table swap: clears stale Pending preserving 4GiB.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				aKey2, aTS2, prevA2 := writeTentative(t, se, "3GiB")
				_, _, _ = writeTentative(t, peer, "4GiB")
				MustExec(t, third, "DROP TABLE IF EXISTS mysql.gv_h5_prior2, mysql.gv_h5_copy2")
				MustExec(t, third, "CREATE TABLE mysql.gv_h5_copy2 LIKE mysql.global_variables")
				MustExec(t, third, "INSERT INTO mysql.gv_h5_copy2 SELECT * FROM mysql.global_variables")
				MustExec(t, third, "RENAME TABLE mysql.global_variables TO mysql.gv_h5_prior2, mysql.gv_h5_copy2 TO mysql.global_variables")
				t.Cleanup(func() {
					_, _ = exec(third, "DROP TABLE IF EXISTS mysql.gv_h5_prior2, mysql.gv_h5_copy2")
				})
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='4GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")

				didA2, rbAErr2 := se.rollbackGlobalVariablesTableValueIfOwned(name, aKey2, aTS2, "3GiB", prevA2.val, prevA2.had)
				require.NoError(t, rbAErr2)
				require.False(t, didA2)
				require.Empty(t, readState(t).Pending)
				require.Equal(t, "4GiB", readState(t).AcceptedVal)
				mErr, rErr = dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())
				MustExec(t, third, "DROP TABLE mysql.gv_h5_prior2")
			})

			// 7. H6: COMMENT-only metadata maintenance on mysql.tidb must NEVER promote an
			// unconfirmed pending value to Accepted — CommitTS is bound immediately after
			// commit, and tampering during a simulated unbound crash window fails closed.
			t.Run("h6_comment_metadata_edit_and_unbound_tamper_guard", func(t *testing.T) {
				total(10 * gib)
				// 7a. Normal path (immediate CommitTS binding): COMMENT edit has zero effect;
				// B chains cleanly, B and A both roll back restoring 2GiB.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				aKey, aTS, prevA := writeTentative(t, se, "3GiB")
				before := readState(t)
				require.Len(t, before.Pending, 1)
				require.Equal(t, aTS, before.Pending[0].OrigCommitTS)
				require.Equal(t, aTS, before.Pending[0].ActiveCommitTS)

				MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='maintenance annotation' WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				require.Equal(t, before, readState(t))

				bKey, bTS, prevB := writeTentative(t, peer, "4GiB")
				mid := readState(t)
				require.Equal(t, "2GiB", mid.AcceptedVal, "COMMENT-only edit must NEVER promote unconfirmed 3GiB to Accepted")
				require.Len(t, mid.Pending, 2)

				didB, cb, rbBErr := peer.rollbackGlobalVariablesTableValueIfOwnedEx(name, bKey, bTS, "4GiB", prevB.val, prevB.had)
				require.NoError(t, rbBErr)
				require.True(t, didB)
				require.False(t, cb)

				didA, ca, rbAErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, aKey, aTS, "3GiB", prevA.val, prevA.had)
				require.NoError(t, rbAErr)
				require.True(t, didA)
				require.False(t, ca)

				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
				require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())

				// 7b. Simulated unbound crash window (SkipBindCommitTS=true): external COMMENT
				// tamper, COMMENT edit+restore, and mysql.tidb table copy/swap MUST all fail
				// closed without promoting unconfirmed 3GiB to Accepted, while untampered
				// unbound state and legitimate mysql.global_variables table swap (H5) still
				// work accurately (S1b: restoreSkip deferred immediately in scoped helper).
				writeUnbound := func(t *testing.T, val string) (kv.Key, uint64, lockedPrevGlobalVar) {
					t.Helper()
					restoreSkip := domain.SetEmbeddedMemLimitSkipBindCommitTSForTest(true)
					defer restoreSkip()
					return writeTentative(t, se, val)
				}

				// 7b-1: Bound comment edit + restore to canonical comment stays 2GiB.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				boundK, boundTS, boundPrev := writeTentative(t, se, "3GiB")
				boundSt := readState(t)
				require.Len(t, boundSt.Pending, 1)
				require.NotZero(t, boundSt.Pending[0].ActiveCommitTS)
				MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='maintenance annotation' WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='%s' WHERE VARIABLE_NAME='%s'", memory.FormatEmbeddedMemoryLimitStateComment(boundSt.StateSeq), memory.EmbeddedMemoryLimitStateKey))
				mErr, rErr = dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
				didBound, alreadyBound, rbBoundErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, boundK, boundTS, "3GiB", boundPrev.val, boundPrev.had)
				require.NoError(t, rbBoundErr)
				require.True(t, didBound)
				require.False(t, alreadyBound)

				// 7b-2: Unbound with no metadata change resolves cleanly to 2GiB and rolls back.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				unK, unTS, unPrev := writeUnbound(t, "3GiB")
				unSt := readState(t)
				require.Len(t, unSt.Pending, 1)
				require.Equal(t, uint64(0), unSt.Pending[0].ActiveCommitTS)
				mErr, rErr = dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
				didUn, alreadyUn, rbUnErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, unK, unTS, "3GiB", unPrev.val, unPrev.had)
				require.NoError(t, rbUnErr)
				require.True(t, didUn)
				require.False(t, alreadyUn)

				// 7b-3: Unbound tampering variants (different comment, comment edit+restore to
				// canonical string, and mysql.tidb table copy/swap) MUST all fail closed across
				// reload, tentative write, confirm, rollback, resolved read, and heal.
				for _, tamperCase := range []string{"unbound_old_comment", "unbound_comment_restore", "unbound_state_copy"} {
					t.Run(tamperCase, func(t *testing.T) {
						MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
						aKey2, aTS2, aPrev2 := writeUnbound(t, "3GiB")
						unboundState := readState(t)
						require.Len(t, unboundState.Pending, 1)
						require.Equal(t, uint64(0), unboundState.Pending[0].ActiveCommitTS)

						switch tamperCase {
						case "unbound_old_comment":
							MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='tampered while unbound' WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
						case "unbound_comment_restore":
							MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='maintenance annotation' WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
							MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='%s' WHERE VARIABLE_NAME='%s'", memory.FormatEmbeddedMemoryLimitStateComment(unboundState.StateSeq), memory.EmbeddedMemoryLimitStateKey))
						case "unbound_state_copy":
							MustExec(t, third, "DROP TABLE IF EXISTS mysql.tidb_i8_before, mysql.tidb_i8_snap")
							MustExec(t, third, "CREATE TABLE mysql.tidb_i8_snap LIKE mysql.tidb")
							MustExec(t, third, "INSERT INTO mysql.tidb_i8_snap SELECT * FROM mysql.tidb")
							MustExec(t, third, "RENAME TABLE mysql.tidb TO mysql.tidb_i8_before, mysql.tidb_i8_snap TO mysql.tidb")
							t.Cleanup(func() {
								_, _ = exec(third, "DROP TABLE IF EXISTS mysql.tidb_i8_before, mysql.tidb_i8_snap")
							})
						}

						var prevB2 lockedPrevGlobalVar
						_, _, bErr := peer.replaceGlobalVariablesTableValueWithToken(
							context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prevB2),
							name,
							"4GiB",
							false,
						)
						require.ErrorContains(t, bErr, "metadata modified externally")
						if tamperCase != "unbound_old_comment" {
							require.ErrorContains(t, bErr, "state row commitTS exceeds unbound pending business write")
						}
						require.Equal(t, "2GiB", readState(t).AcceptedVal, "tampered unbound state must NOT promote 3GiB to Accepted")
						require.Equal(t, [][]string{{"3GiB"}}, readTable(t))

						_, reloadErr := dom.RebuildSysVarCacheSync(nil)
						require.ErrorContains(t, reloadErr, "metadata modified externally")
						require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load(), "tampered unbound reload must NOT publish 3GiB")

						require.ErrorContains(t, se.confirmEmbeddedGlobalServerMemoryLimit(name, aKey2, aTS2, "3GiB"), "metadata modified externally")
						_, _, rbTamperErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, aKey2, aTS2, "3GiB", aPrev2.val, aPrev2.had)
						require.ErrorContains(t, rbTamperErr, "metadata modified externally")
						_, _, resErr := se.getResolvedEmbeddedGlobalServerMemoryLimit(ctx)
						require.ErrorContains(t, resErr, "metadata modified externally")
						_, _, _, healErr := dom.HealRejectedEmbeddedMemoryLimitForTest()
						require.ErrorContains(t, healErr, "metadata modified externally")

						// Clean up for subsequent subtests by resetting mysql.tidb state row and setting 2GiB.
						MustExec(t, third, fmt.Sprintf("DELETE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
						MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
						require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
						if tamperCase == "unbound_state_copy" {
							MustExec(t, third, "DROP TABLE IF EXISTS mysql.tidb_i8_before")
						}
					})
				}

				// 7b-4: Unbound legitimate mysql.global_variables table swap (H5 preserved!):
				// swapping mysql.global_variables with a new physical table holding 4GiB MUST
				// NOT trigger a false tampering error and must publish swapped table's 4GiB.
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				swapK, swapTS, swapPrev := writeUnbound(t, "3GiB")
				require.Equal(t, uint64(0), readState(t).Pending[0].ActiveCommitTS)
				MustExec(t, third, "DROP TABLE IF EXISTS mysql.gv_i8_prior, mysql.gv_i8_copy")
				MustExec(t, third, "CREATE TABLE mysql.gv_i8_copy LIKE mysql.global_variables")
				MustExec(t, third, "INSERT INTO mysql.gv_i8_copy SELECT * FROM mysql.global_variables")
				MustExec(t, third, "RENAME TABLE mysql.global_variables TO mysql.gv_i8_prior, mysql.gv_i8_copy TO mysql.global_variables")
				t.Cleanup(func() {
					_, _ = exec(third, "DROP TABLE IF EXISTS mysql.gv_i8_prior, mysql.gv_i8_copy")
				})
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='4GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				mErr, rErr = dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())
				didSwap, alreadySwap, rbSwapErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, swapK, swapTS, "3GiB", swapPrev.val, swapPrev.had)
				require.NoError(t, rbSwapErr)
				require.False(t, didSwap)
				require.False(t, alreadySwap)
				require.Equal(t, [][]string{{"4GiB"}}, readTable(t))
				MustExec(t, third, "DROP TABLE IF EXISTS mysql.gv_i8_prior")
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			})

			// 8. I5: Idempotent same-value rollback retry (2-deep, 3-deep, post-confirm,
			// and different-value control) must NEVER publish an unconfirmed predecessor A
			// into AcceptedVal or revert A's subsequent confirmation.
			t.Run("i5_same_value_rollback_retry_preserves_unconfirmed_predecessor", func(t *testing.T) {
				total(10 * gib)
				for _, bval := range []string{"4GiB", "3GiB"} {
					t.Run("2deep_"+bval, func(t *testing.T) {
						MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
						ak, at, ap := writeTentative(t, se, "3GiB")
						bk, bt, bp := writeTentative(t, peer, bval)
						require.Equal(t, "3GiB", bp.val)
						require.Greater(t, bt, at)

						var afterFirst memory.EmbeddedMemoryLimitPersistState
						for attempt := 1; attempt <= 2; attempt++ {
							did, confirmed, rbErr := peer.rollbackGlobalVariablesTableValueIfOwnedEx(name, bk, bt, bval, bp.val, bp.had)
							require.NoError(t, rbErr)
							require.False(t, confirmed)
							if attempt == 1 && bval == "4GiB" {
								require.True(t, did)
							} else {
								require.False(t, did)
							}
							mErr, rErr := dom.RebuildSysVarCacheSync(nil)
							require.NoError(t, mErr)
							require.NoError(t, rErr)
							st := readState(t)
							if attempt == 1 {
								afterFirst = st
							} else {
								require.Equal(t, afterFirst, st, "duplicate rollback retry must be a strict no-op")
							}
							require.Len(t, st.Pending, 1)
							require.Equal(t, at, st.Pending[0].OrigCommitTS)
							require.Equal(t, "2GiB", st.AcceptedVal)
							require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
						}

						// Stale late confirm of already-rolled-back B must also fail rather than publishing A!
						if bval == "3GiB" {
							_, _, staleConfirmErr := peer.confirmEmbeddedGlobalServerMemoryLimitEx(name, bk, bt, bval)
							require.ErrorContains(t, staleConfirmErr, "pending state lost or tentative lease expired")
							require.Len(t, readState(t).Pending, 1)
							require.Equal(t, "2GiB", readState(t).AcceptedVal)
						}

						didA, alreadyA, rbAErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, ak, at, "3GiB", ap.val, ap.had)
						require.NoError(t, rbAErr)
						require.True(t, didA)
						require.False(t, alreadyA)
						mErr, rErr := dom.RebuildSysVarCacheSync(nil)
						require.NoError(t, mErr)
						require.NoError(t, rErr)
						require.Empty(t, readState(t).Pending)
						require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
						require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
					})
				}

				// 2-deep same-value B retry AFTER A confirms: must never revert A's 3GiB confirmation.
				t.Run("2deep_same_value_retry_after_a_confirms", func(t *testing.T) {
					MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
					ak, at, _ := writeTentative(t, se, "3GiB")
					bk, bt, bp := writeTentative(t, peer, "3GiB")

					did1, c1, err1 := peer.rollbackGlobalVariablesTableValueIfOwnedEx(name, bk, bt, "3GiB", bp.val, bp.had)
					require.NoError(t, err1)
					require.False(t, did1)
					require.False(t, c1)

					require.NoError(t, se.confirmEmbeddedGlobalServerMemoryLimit(name, ak, at, "3GiB"))
					mErr, rErr := dom.RebuildSysVarCacheSync(nil)
					require.NoError(t, mErr)
					require.NoError(t, rErr)
					require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())

					// Late duplicate rollback retry of B after A already confirmed.
					did2, c2, err2 := peer.rollbackGlobalVariablesTableValueIfOwnedEx(name, bk, bt, "3GiB", bp.val, bp.had)
					require.NoError(t, err2)
					require.False(t, did2)
					require.False(t, c2)
					st := readState(t)
					require.Empty(t, st.Pending)
					require.Equal(t, at, st.AcceptedTS)
					require.Equal(t, "3GiB", st.AcceptedVal)
					require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
					mErr, rErr = dom.RebuildSysVarCacheSync(nil)
					require.NoError(t, mErr)
					require.NoError(t, rErr)
					require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
				})

				// 3-deep same-value rollback retry (A=3GiB, B=3GiB, C=3GiB): every step retries twice
				// without ever publishing 3GiB before confirmation.
				t.Run("3deep_same_value_retries", func(t *testing.T) {
					MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
					ak, at, ap := writeTentative(t, se, "3GiB")
					bk, bt, bp := writeTentative(t, peer, "3GiB")
					ck, ct, cp := writeTentative(t, third, "3GiB")

					// C rolls back twice -> [A, B(active=ct)]
					for range 2 {
						did, conf, e := third.rollbackGlobalVariablesTableValueIfOwnedEx(name, ck, ct, "3GiB", cp.val, cp.had)
						require.NoError(t, e)
						require.False(t, did)
						require.False(t, conf)
						mErr, rErr := dom.RebuildSysVarCacheSync(nil)
						require.NoError(t, mErr)
						require.NoError(t, rErr)
						require.Len(t, readState(t).Pending, 2)
						require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
					}
					// B rolls back twice -> [A(active=ct)]
					for range 2 {
						did, conf, e := peer.rollbackGlobalVariablesTableValueIfOwnedEx(name, bk, bt, "3GiB", bp.val, bp.had)
						require.NoError(t, e)
						require.False(t, did)
						require.False(t, conf)
						mErr, rErr := dom.RebuildSysVarCacheSync(nil)
						require.NoError(t, mErr)
						require.NoError(t, rErr)
						require.Len(t, readState(t).Pending, 1)
						require.Equal(t, at, readState(t).Pending[0].OrigCommitTS)
						require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
					}
					// A rolls back twice -> [] and table restored to 2GiB
					for attempt := 1; attempt <= 2; attempt++ {
						did, conf, e := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, ak, at, "3GiB", ap.val, ap.had)
						require.NoError(t, e)
						require.Equal(t, attempt == 1, did)
						require.False(t, conf)
						mErr, rErr := dom.RebuildSysVarCacheSync(nil)
						require.NoError(t, mErr)
						require.NoError(t, rErr)
						require.Empty(t, readState(t).Pending)
						require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
						require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
					}
				})
			})

			// 9. I7: Unified same-commit alreadyConfirmed judgment across confirm and rollback
			// regardless of whether a newer unconfirmed pending write B exists in Pending.
			t.Run("i7_same_commit_already_confirmed_with_pending_successor", func(t *testing.T) {
				total(10 * gib)
				for _, withPendingB := range []bool{false, true} {
					t.Run(fmt.Sprintf("internal_pendingB_%t", withPendingB), func(t *testing.T) {
						MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
						ak, at, ap := writeTentative(t, se, "3GiB")
						require.NoError(t, se.confirmEmbeddedGlobalServerMemoryLimit(name, ak, at, "3GiB"))
						var bk kv.Key
						var bt uint64
						var bp lockedPrevGlobalVar
						if withPendingB {
							bk, bt, bp = writeTentative(t, third, "4GiB")
						}
						st := readState(t)
						require.Equal(t, at, st.AcceptedTS)
						require.Equal(t, "3GiB", st.AcceptedVal)

						did, already, rbErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, ak, at, "3GiB", ap.val, ap.had)
						require.NoError(t, rbErr)
						require.False(t, did)
						require.True(t, already, "rollback must recognize same-commit confirmation even when a newer unconfirmed write B sits in Pending")

						out, _, cErr := se.confirmEmbeddedGlobalServerMemoryLimitEx(name, ak, at, "3GiB")
						require.NoError(t, cErr)
						require.Equal(t, embeddedConfirmConfirmed, out)

						if withPendingB {
							didB, _, rbBErr := third.rollbackGlobalVariablesTableValueIfOwnedEx(name, bk, bt, "4GiB", bp.val, bp.had)
							require.NoError(t, rbBErr)
							require.True(t, didB)
						}
						mErr, rErr := dom.RebuildSysVarCacheSync(nil)
						require.NoError(t, mErr)
						require.NoError(t, rErr)
						require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
						require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
					})
				}
			})

			// 10. I9: Closed local pending writer entries are reconciled away once an
			// authoritative committed mysql.tidb snapshot no longer contains them, while
			// live local writers remain tracked as Alive.
			t.Run("i9_reconcile_closed_writers_on_authoritative_snapshot", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				var closedTSs []uint64
				var closedWriters []*session
				for range 2 {
					w, cErr := createSession(store)
					require.NoError(t, cErr)
					_, ts, _ := writeTentative(t, w, "3GiB")
					closedTSs = append(closedTSs, ts)
					closedWriters = append(closedWriters, w)
				}
				liveWriter, cErr := createSession(store)
				require.NoError(t, cErr)
				defer liveWriter.Close()
				liveK, liveTS, livePrev := writeTentative(t, liveWriter, "4GiB")

				for _, w := range closedWriters {
					w.Close()
				}
				for _, ts := range closedTSs {
					require.Equal(t, memory.LocalPendingWriterClosed, memory.GetLocalEmbeddedPendingWriterStatus(ts))
				}
				require.Equal(t, memory.LocalPendingWriterAlive, memory.GetLocalEmbeddedPendingWriterStatus(liveTS))

				// While closedTSs are still in mysql.tidb Pending, reload must KEEP them as Closed.
				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				for _, ts := range closedTSs {
					require.Equal(t, memory.LocalPendingWriterClosed, memory.GetLocalEmbeddedPendingWriterStatus(ts))
				}
				require.Equal(t, memory.LocalPendingWriterAlive, memory.GetLocalEmbeddedPendingWriterStatus(liveTS))

				// Simulate a remote node clearing Pending in storage (without calling local Unregister).
				MustExec(t, third, fmt.Sprintf("DELETE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				// Closed entries <= snapshotTS absent from mysql.tidb must be reconciled to Unknown on reload,
				// while the open live local writer stays Alive.
				mErr, rErr = dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				for _, ts := range closedTSs {
					require.Equal(t, memory.LocalPendingWriterUnknown, memory.GetLocalEmbeddedPendingWriterStatus(ts))
				}
				require.Equal(t, memory.LocalPendingWriterAlive, memory.GetLocalEmbeddedPendingWriterStatus(liveTS))

				// Clean up live writer and restore 2GiB baseline.
				_, _, rbLiveErr := liveWriter.rollbackGlobalVariablesTableValueIfOwnedEx(name, liveK, liveTS, "4GiB", livePrev.val, livePrev.had)
				require.NoError(t, rbLiveErr)
				require.Equal(t, memory.LocalPendingWriterUnknown, memory.GetLocalEmbeddedPendingWriterStatus(liveTS))
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			})

			// 11. Maintenance #2: UNION fallback verifies full ownership (OwnsPendingEntryLiveRowAtSnapshot
			// + I8 unbound tampering fail-closed + H5 table swap non-ownership) across all 3 PK layouts.
			t.Run("maintenance_union_fallback_full_ownership_and_i8", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				// 11a. Normal pending write -> UNION fallback recognizes tipOwnsLive=true.
				ak, at, ap := writeTentative(t, se, "3GiB")
				tblVals, st, hasSt, owns, uErr := dom.FetchTableValuesAndEmbeddedLimitStateUnionForTest(peer)
				require.NoError(t, uErr)
				require.True(t, hasSt)
				require.True(t, owns)
				require.Equal(t, "3GiB", tblVals[name])
				require.Equal(t, "2GiB", st.AcceptedVal)
				didA, _, rbErr := se.rollbackGlobalVariablesTableValueIfOwnedEx(name, ak, at, "3GiB", ap.val, ap.had)
				require.NoError(t, rbErr)
				require.True(t, didA)

				// 11b. Unbound comment edit+restore -> UNION fallback fails closed (I8).
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				func() {
					restoreSkip := domain.SetEmbeddedMemLimitSkipBindCommitTSForTest(true)
					defer restoreSkip()
					_, _, _ = writeTentative(t, se, "3GiB")
				}()
				uSt := readState(t)
				MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='maintenance annotation' WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				MustExec(t, third, fmt.Sprintf("UPDATE mysql.tidb SET COMMENT='%s' WHERE VARIABLE_NAME='%s'", memory.FormatEmbeddedMemoryLimitStateComment(uSt.StateSeq), memory.EmbeddedMemoryLimitStateKey))
				_, _, _, _, tamperUnionErr := dom.FetchTableValuesAndEmbeddedLimitStateUnionForTest(peer)
				require.ErrorContains(t, tamperUnionErr, "state row commitTS exceeds unbound pending business write")

				MustExec(t, third, fmt.Sprintf("DELETE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				// 11c. External in-place ABA (3GiB -> 1536MiB -> 3GiB) -> UNION fallback detects
				// MVCC CommitTS mismatch and returns tipOwnsLive=false (NOT TableID-only!).
				ak2, at2, ap2 := writeTentative(t, se, "3GiB")
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				MustExec(t, third, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				_, _, hasSt2, owns2, uErr2 := dom.FetchTableValuesAndEmbeddedLimitStateUnionForTest(peer)
				require.NoError(t, uErr2)
				require.True(t, hasSt2)
				require.False(t, owns2, "UNION fallback must check full MVCC CommitTS ownership, not TableID only")
				_, _, _ = se.rollbackGlobalVariablesTableValueIfOwnedEx(name, ak2, at2, "3GiB", ap2.val, ap2.had)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
			})
		})
	}
}

func TestReviewR6GE5CompensationRebuildRetryAndErrorReporting(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	setTotal := installAtomicMemTotalForTest(t, 10*gib)
	total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	origSnapGetter := embeddedMemLimitSnapshotGetter
	var customSnapGetter atomic.Pointer[func(*session) (kv.Snapshot, error)]
	embeddedMemLimitSnapshotGetter = func(target *session) (kv.Snapshot, error) {
		if fn := customSnapGetter.Load(); fn != nil {
			return (*fn)(target)
		}
		return origSnapGetter(target)
	}
	t.Cleanup(func() {
		embeddedMemLimitSnapshotGetter = origSnapGetter
		embeddedMemLimitRebuildSysVarCacheHook.Store(nil)
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	peer, err := createSession(store)
	require.NoError(t, err)
	defer peer.Close()

	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	ctx := context.Background()

	readTable := func(t *testing.T) [][]string {
		rows, qErr := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		return got
	}

	kvErr := errors.New("injected confirm kv error")
	compInjectedErr := errors.New("injected compensation rebuild failure")

	armConfirmExhaustion := func(armConfirm *atomic.Int32, failRemaining *atomic.Int32) *variable.SysVar {
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			callErr := origSysVar.SetGlobal(c, v, val)
			if callErr == nil && val == "3GiB" {
				if n := armConfirm.Swap(0); n > 0 {
					failRemaining.Store(n)
				}
			}
			return callErr
		}
		return &hook
	}

	// 1. Transient compensation rebuild failure (attempt 1 fails, attempt 2 succeeds).
	t.Run("transient_compensation_rebuild_retries_and_recovers", func(t *testing.T) {
		total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var armConfirm, failRemaining, rebuildCalls atomic.Int32
		snapFn := func(target *session) (kv.Snapshot, error) {
			snap, sErr := origSnapGetter(target)
			if sErr != nil {
				return nil, sErr
			}
			if rem := failRemaining.Load(); rem > 0 {
				failRemaining.Add(-1)
				w := &errInjectingSnapshot{Snapshot: snap, err: kvErr}
				w.failCalls.Store(1)
				return w, nil
			}
			return snap, nil
		}
		customSnapGetter.Store(&snapFn)
		defer customSnapGetter.Store(nil)

		rebuildHook := func(d *domain.Domain) (error, error) {
			if rebuildCalls.Add(1) == 1 {
				return nil, compInjectedErr
			}
			return d.RebuildSysVarCacheSync(nil)
		}
		embeddedMemLimitRebuildSysVarCacheHook.Store(&rebuildHook)
		defer embeddedMemLimitRebuildSysVarCacheHook.Store(nil)

		armConfirm.Store(3)
		variable.RegisterSysVar(armConfirmExhaustion(&armConfirm, &failRemaining))
		defer variable.RegisterSysVar(origSysVar)
		_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		failRemaining.Store(0)

		require.Equal(t, int32(2), rebuildCalls.Load(), "transient compensation rebuild must retry once and succeed on attempt 2")
		require.ErrorContains(t, setErr, "confirm global variable tidb_server_memory_limit failed")
		require.NotContains(t, setErr.Error(), "compensation sysvar cache rebuild failed")
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
		cached, gErr := dom.GetGlobalVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "2GiB", cached)
		require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
	})

	// 2. Persistent compensation rebuild failure across all 3 attempts after confirm exhaustion:
	// must report BOTH confirm error AND compensation rebuild error, and MUST revert local
	// runtime/arbitrator/cache away from failed candidate 3GiB back to 2GiB.
	t.Run("persistent_compensation_rebuild_reports_both_errors_and_reverts_runtime", func(t *testing.T) {
		total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var armConfirm, failRemaining, rebuildCalls atomic.Int32
		snapFn := func(target *session) (kv.Snapshot, error) {
			snap, sErr := origSnapGetter(target)
			if sErr != nil {
				return nil, sErr
			}
			if rem := failRemaining.Load(); rem > 0 {
				failRemaining.Add(-1)
				w := &errInjectingSnapshot{Snapshot: snap, err: kvErr}
				w.failCalls.Store(1)
				return w, nil
			}
			return snap, nil
		}
		customSnapGetter.Store(&snapFn)
		defer customSnapGetter.Store(nil)

		rebuildHook := func(_ *domain.Domain) (error, error) {
			rebuildCalls.Add(1)
			return nil, compInjectedErr
		}
		embeddedMemLimitRebuildSysVarCacheHook.Store(&rebuildHook)
		defer embeddedMemLimitRebuildSysVarCacheHook.Store(nil)

		armConfirm.Store(3)
		variable.RegisterSysVar(armConfirmExhaustion(&armConfirm, &failRemaining))
		defer variable.RegisterSysVar(origSysVar)
		_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		failRemaining.Store(0)

		require.Equal(t, int32(3), rebuildCalls.Load(), "persistent compensation rebuild must exhaust all 3 attempts")
		require.ErrorContains(t, setErr, "confirm global variable tidb_server_memory_limit failed")
		require.ErrorContains(t, setErr, "compensation sysvar cache rebuild failed")
		require.ErrorContains(t, setErr, compInjectedErr.Error())
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
		cached, gErr := dom.GetGlobalVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "2GiB", cached)
		require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
	})

	// 3. Persistent compensation rebuild failure on the failedErr != nil (budget rejection) path.
	t.Run("failed_candidate_path_persistent_compensation_rebuild_reports_both_errors", func(t *testing.T) {
		total(10 * gib)
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

		var rebuildCalls atomic.Int32
		rebuildHook := func(_ *domain.Domain) (error, error) {
			rebuildCalls.Add(1)
			return nil, compInjectedErr
		}
		embeddedMemLimitRebuildSysVarCacheHook.Store(&rebuildHook)
		defer embeddedMemLimitRebuildSysVarCacheHook.Store(nil)

		var fired atomic.Bool
		hook := *origSysVar
		hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
			if val == "3GiB" && fired.CompareAndSwap(false, true) {
				total(6 * gib)
			}
			return origSysVar.SetGlobal(c, v, val)
		}
		variable.RegisterSysVar(&hook)
		defer variable.RegisterSysVar(origSysVar)
		_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		variable.RegisterSysVar(origSysVar)
		total(10 * gib)

		require.True(t, fired.Load())
		require.Equal(t, int32(3), rebuildCalls.Load())
		require.ErrorContains(t, setErr, "exceeds 85% limit")
		require.ErrorContains(t, setErr, "compensation sysvar cache rebuild failed")
		require.ErrorContains(t, setErr, compInjectedErr.Error())
		require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
		require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
	})

	// 4. G3: If a peer commits and publishes a newer value ('4GiB', or even same-value '3GiB')
	// locally before compensation rebuild exhausts retries, defensive fallback MUST be a no-op
	// and MUST NOT overwrite the newer peer publication back to '2GiB'.
	for _, peerVal := range []struct {
		label string
		val   string
		bytes uint64
	}{
		{label: "peer_newer_value_4gib", val: "4GiB", bytes: 4 * gib},
		{label: "peer_same_value_3gib", val: "3GiB", bytes: 3 * gib},
	} {
		t.Run("compensation_fallback_preserves_"+peerVal.label, func(t *testing.T) {
			total(10 * gib)
			MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

			var armConfirm, failRemaining, rebuildCalls atomic.Int32
			snapFn := func(target *session) (kv.Snapshot, error) {
				snap, sErr := origSnapGetter(target)
				if sErr != nil {
					return nil, sErr
				}
				if rem := failRemaining.Load(); rem > 0 {
					failRemaining.Add(-1)
					w := &errInjectingSnapshot{Snapshot: snap, err: kvErr}
					w.failCalls.Store(1)
					return w, nil
				}
				return snap, nil
			}
			customSnapGetter.Store(&snapFn)
			defer customSnapGetter.Store(nil)

			var (
				published       string
				intermediateErr error
			)
			rebuildHook := func(d *domain.Domain) (error, error) {
				// Between failed attempts #2 and #3, execute a peer commit and one ordinary local reload.
				if rebuildCalls.Add(1) == 3 {
					var prev lockedPrevGlobalVar
					k, ts, e := peer.replaceGlobalVariablesTableValueWithToken(
						context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
						name,
						peerVal.val,
						false,
					)
					if e == nil {
						e = peer.confirmEmbeddedGlobalServerMemoryLimit(name, k, ts, peerVal.val)
					}
					if e == nil {
						m, r := d.RebuildSysVarCacheSync(nil)
						e = errors.Join(m, r)
					}
					if e == nil {
						published, e = d.GetGlobalVar(name)
					}
					intermediateErr = e
				}
				return nil, compInjectedErr
			}
			embeddedMemLimitRebuildSysVarCacheHook.Store(&rebuildHook)
			defer embeddedMemLimitRebuildSysVarCacheHook.Store(nil)

			armConfirm.Store(3)
			variable.RegisterSysVar(armConfirmExhaustion(&armConfirm, &failRemaining))
			defer variable.RegisterSysVar(origSysVar)
			_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
			variable.RegisterSysVar(origSysVar)
			failRemaining.Store(0)

			require.NoError(t, intermediateErr)
			require.Equal(t, peerVal.val, published)
			require.Equal(t, int32(3), rebuildCalls.Load())
			require.ErrorContains(t, setErr, "confirm global variable tidb_server_memory_limit failed")
			require.ErrorContains(t, setErr, "compensation sysvar cache rebuild failed")
			require.Equal(t, [][]string{{peerVal.val}}, readTable(t))
			cached, gErr := dom.GetGlobalVar(name)
			require.NoError(t, gErr)
			require.Equal(t, peerVal.val, cached, "failed operation must not overwrite a newer peer publication")
			require.Equal(t, peerVal.val, memory.ServerMemoryLimitOriginText.Load())
			require.Equal(t, peerVal.bytes, memory.ServerMemoryLimit.Load())
			require.Equal(t, peerVal.bytes, memory.GlobalMemArbitrator().Limit())
		})
	}
}

func TestReviewR6GHealRejectedExternalRaceBetweenSnapshots(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	for _, clustered := range []bool{false, true} {
		layoutName := "non_clustered_pk"
		if clustered {
			layoutName = "clustered_pk"
		}
		t.Run(layoutName, func(t *testing.T) {
			memory.SetupGlobalMemArbitratorForTest(t.TempDir())
			defer memory.CleanupGlobalMemArbitratorForTest()
			setTotal := installAtomicMemTotalForTest(t, 10*gib)
			total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

			origLimit := memory.ServerMemoryLimit.Load()
			origText := memory.ServerMemoryLimitOriginText.Load()
			origSysVar := variable.GetSysVar(name)
			t.Cleanup(func() {
				memory.ClearEmbeddedMemoryBudget()
				variable.RegisterSysVar(origSysVar)
				memory.ServerMemoryLimit.Store(origLimit)
				memory.ServerMemoryLimitOriginText.Store(origText)
				gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
			})

			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			defer dom.Close()
			if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
				<-h.InitStatsDone
			}

			se, err := createSession(store)
			require.NoError(t, err)
			defer se.Close()
			peer, err := createSession(store)
			require.NoError(t, err)
			defer peer.Close()

			if clustered {
				MustExec(t, se, "RENAME TABLE mysql.global_variables TO mysql.global_variables_r6g_heal_tmp")
				MustExec(t, se, "CREATE TABLE mysql.global_variables (VARIABLE_NAME VARCHAR(64) NOT NULL PRIMARY KEY /*T![clustered_index] CLUSTERED */, VARIABLE_VALUE VARCHAR(16383) DEFAULT NULL)")
				MustExec(t, se, "INSERT INTO mysql.global_variables SELECT * FROM mysql.global_variables_r6g_heal_tmp")
				MustExec(t, se, "DROP TABLE mysql.global_variables_r6g_heal_tmp")
			}

			memory.RegisterEmbeddedMemoryBudget(3*gib, false)
			MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
			ctx := context.Background()

			readTable := func(t *testing.T) [][]string {
				rows, qErr := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				require.NoError(t, qErr)
				got, sErr := ResultSetToStringSlice(ctx, peer, rows)
				require.NoError(t, sErr)
				return got
			}
			readState := func(t *testing.T) memory.EmbeddedMemoryLimitPersistState {
				rows, qErr := exec(peer, fmt.Sprintf("SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				require.NoError(t, qErr)
				got, sErr := ResultSetToStringSlice(ctx, peer, rows)
				require.NoError(t, sErr)
				require.Len(t, got, 1)
				st, decErr := memory.DecodeEmbeddedMemoryLimitPersistState(got[0][0])
				require.NoError(t, decErr)
				return st
			}
			setupRejected3GiB := func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
				var prev lockedPrevGlobalVar
				aKey, aTS, wErr := se.replaceGlobalVariablesTableValueWithToken(
					context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
					name,
					"3GiB",
					false,
				)
				require.NoError(t, wErr)
				se.markEmbeddedMemoryLimitPendingRejected(aKey, aTS, "3GiB")
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
				st := readState(t)
				require.Len(t, st.Pending, 1)
				require.True(t, st.Pending[0].Rejected)
			}

			runWithBetweenT1AndT2Hook := func(t *testing.T, externalAction func(t *testing.T)) (error, error) {
				paused := make(chan struct{})
				release := make(chan struct{})
				var (
					fired        atomic.Bool
					releaseOnce  sync.Once
					workerJoined atomic.Bool
				)
				releaseWorker := func() { releaseOnce.Do(func() { close(release) }) }
				restore := domain.SetEmbeddedSysVarBeforeHealRejectedHookForTest(func() {
					if fired.CompareAndSwap(false, true) {
						close(paused)
						<-release
					}
				})

				type res struct {
					mErr error
					rErr error
				}
				done := make(chan res, 1)
				go func() {
					mErr, rErr := dom.RebuildSysVarCacheSync(nil)
					done <- res{mErr: mErr, rErr: rErr}
				}()
				defer func() {
					releaseWorker()
					restore()
					if !workerJoined.Load() {
						select {
						case <-done:
							workerJoined.Store(true)
						case <-time.After(10 * time.Second):
							t.Error("timed out joining before-heal rebuild worker during cleanup")
						}
					}
				}()

				select {
				case <-paused:
				case r := <-done:
					workerJoined.Store(true)
					t.Fatalf("rebuild finished before heal barrier: mErr=%v rErr=%v", r.mErr, r.rErr)
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for before-heal barrier")
				}

				externalAction(t)
				releaseWorker()

				var r res
				select {
				case r = <-done:
					workerJoined.Store(true)
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for before-heal rebuild worker")
				}
				restore()
				require.True(t, fired.Load())
				return r.mErr, r.rErr
			}

			// 1. External UPDATE to a different value ('3GiB' -> '1536MiB') between T1 and heal T2:
			// must activate '1536MiB' (NEVER stale rejected '3GiB' from T1!).
			t.Run("external_update_different_value", func(t *testing.T) {
				setupRejected3GiB(t)
				mErr, rErr := runWithBetweenT1AndT2Hook(t, func(t *testing.T) {
					MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				})
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, [][]string{{"1536MiB"}}, readTable(t))
				require.Empty(t, readState(t).Pending)
				cached, gErr := dom.GetGlobalVar(name)
				require.NoError(t, gErr)
				require.Equal(t, "1536MiB", cached)
				require.Equal(t, "1536MiB", memory.ServerMemoryLimitOriginText.Load())
				require.Equal(t, uint64(1536)<<20, memory.ServerMemoryLimit.Load())
				require.Equal(t, uint64(1536)<<20, memory.GlobalMemArbitrator().Limit())
			})

			// 2. External DELETE between T1 and heal T2:
			// must clear tableContents[TiDBServerMemoryLimit] and revert to default (NEVER stale rejected '3GiB'!).
			t.Run("external_delete", func(t *testing.T) {
				withValidDefault := *origSysVar
				withValidDefault.Value = "1GiB"
				variable.RegisterSysVar(&withValidDefault)
				defer variable.RegisterSysVar(origSysVar)

				setupRejected3GiB(t)
				mErr, rErr := runWithBetweenT1AndT2Hook(t, func(t *testing.T) {
					MustExec(t, peer, "DELETE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				})
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Empty(t, readTable(t))
				require.Empty(t, readState(t).Pending)
				cached, gErr := dom.GetGlobalVar(name)
				require.NoError(t, gErr)
				require.Equal(t, "1GiB", cached)
				require.Equal(t, "1GiB", memory.ServerMemoryLimitOriginText.Load())
				require.Equal(t, 1*gib, memory.ServerMemoryLimit.Load())
				require.Equal(t, 1*gib, memory.GlobalMemArbitrator().Limit())
			})

			// 3. External same-value ABA ('3GiB' -> '1536MiB' -> '3GiB') between T1 and heal T2:
			// must preserve external '3GiB' and clear Pending.
			t.Run("external_same_value_aba", func(t *testing.T) {
				setupRejected3GiB(t)
				mErr, rErr := runWithBetweenT1AndT2Hook(t, func(t *testing.T) {
					MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
					MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE='3GiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				})
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
				require.Empty(t, readState(t).Pending)
				cached, gErr := dom.GetGlobalVar(name)
				require.NoError(t, gErr)
				require.Equal(t, "3GiB", cached)
				require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
				require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
				require.Equal(t, 3*gib, memory.GlobalMemArbitrator().Limit())
			})

			// 4. G5: Two concurrent healers interleaving — another node heals and clears Pending
			// (preserving external '1536MiB') between Node 1's snapshot T1 and heal T2. Node 1
			// MUST immediately publish '1536MiB' rather than stale T1 baseline '2GiB'.
			t.Run("two_healers_external_update_1536mib", func(t *testing.T) {
				setupRejected3GiB(t)
				mErr, rErr := runWithBetweenT1AndT2Hook(t, func(t *testing.T) {
					MustExec(t, peer, "UPDATE mysql.global_variables SET VARIABLE_VALUE='1536MiB' WHERE VARIABLE_NAME='tidb_server_memory_limit'")
					resolved, had, val, hErr := dom.HealRejectedEmbeddedMemoryLimitForTest()
					require.NoError(t, hErr)
					require.True(t, resolved && had)
					require.Equal(t, "1536MiB", val)
				})
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, [][]string{{"1536MiB"}}, readTable(t))
				st := readState(t)
				require.Empty(t, st.Pending)
				require.Equal(t, "1536MiB", st.AcceptedVal)
				cached, gErr := dom.GetGlobalVar(name)
				require.NoError(t, gErr)
				require.Equal(t, "1536MiB", cached)
				require.Equal(t, "1536MiB", memory.ServerMemoryLimitOriginText.Load())
				require.Equal(t, uint64(1536)<<20, memory.ServerMemoryLimit.Load())
				require.Equal(t, uint64(1536)<<20, memory.GlobalMemArbitrator().Limit())
			})

			// 5. G5: Two concurrent healers interleaving after external DELETE.
			t.Run("two_healers_external_delete", func(t *testing.T) {
				withValidDefault := *origSysVar
				withValidDefault.Value = "1GiB"
				variable.RegisterSysVar(&withValidDefault)
				defer variable.RegisterSysVar(origSysVar)

				setupRejected3GiB(t)
				mErr, rErr := runWithBetweenT1AndT2Hook(t, func(t *testing.T) {
					MustExec(t, peer, "DELETE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
					resolved, had, val, hErr := dom.HealRejectedEmbeddedMemoryLimitForTest()
					require.NoError(t, hErr)
					require.True(t, resolved)
					require.False(t, had)
					require.Empty(t, val)
				})
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Empty(t, readTable(t))
				require.Empty(t, readState(t).Pending)
				cached, gErr := dom.GetGlobalVar(name)
				require.NoError(t, gErr)
				require.Equal(t, "1GiB", cached)
				require.Equal(t, "1GiB", memory.ServerMemoryLimitOriginText.Load())
				require.Equal(t, 1*gib, memory.ServerMemoryLimit.Load())
				require.Equal(t, 1*gib, memory.GlobalMemArbitrator().Limit())
			})
		})
	}
}

func TestReviewR6HG1PersistStateCapacityAndCollations(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	layouts := []struct {
		name           string
		clustered      bool
		utf8mb4GenCI   bool
		newCollationOn bool
	}{
		{name: "non_clustered_pk", clustered: false},
		{name: "clustered_pk_default", clustered: true},
		{name: "clustered_pk_utf8mb4_general_ci_new_collation", clustered: true, utf8mb4GenCI: true, newCollationOn: true},
	}

	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			if layout.newCollationOn {
				oldNewCol := config.GetGlobalConfig().NewCollationsEnabledOnFirstBootstrap
				config.UpdateGlobal(func(c *config.Config) {
					c.NewCollationsEnabledOnFirstBootstrap = true
				})
				defer config.UpdateGlobal(func(c *config.Config) {
					c.NewCollationsEnabledOnFirstBootstrap = oldNewCol
				})
			}

			memory.SetupGlobalMemArbitratorForTest(t.TempDir())
			defer memory.CleanupGlobalMemArbitratorForTest()
			setTotal := installAtomicMemTotalForTest(t, 10*gib)
			total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

			origLimit := memory.ServerMemoryLimit.Load()
			origText := memory.ServerMemoryLimitOriginText.Load()
			origSysVar := variable.GetSysVar(name)
			t.Cleanup(func() {
				memory.ClearEmbeddedMemoryBudget()
				variable.RegisterSysVar(origSysVar)
				memory.ServerMemoryLimit.Store(origLimit)
				memory.ServerMemoryLimitOriginText.Store(origText)
				gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
			})

			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			defer dom.Close()
			if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
				<-h.InitStatsDone
			}

			se, err := createSession(store)
			require.NoError(t, err)
			defer se.Close()
			peer, err := createSession(store)
			require.NoError(t, err)
			defer peer.Close()
			third, err := createSession(store)
			require.NoError(t, err)
			defer third.Close()

			if layout.newCollationOn {
				require.True(t, collate.NewCollationEnabled())
			}
			if layout.clustered {
				suffix := ""
				if layout.utf8mb4GenCI {
					suffix = " CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"
				}
				MustExec(t, se, "RENAME TABLE mysql.global_variables TO mysql.global_variables_g1_tmp")
				MustExec(t, se, "CREATE TABLE mysql.global_variables (VARIABLE_NAME VARCHAR(64) NOT NULL PRIMARY KEY /*T![clustered_index] CLUSTERED */, VARIABLE_VALUE VARCHAR(16383) DEFAULT NULL)"+suffix)
				MustExec(t, se, "INSERT INTO mysql.global_variables SELECT * FROM mysql.global_variables_g1_tmp")
				MustExec(t, se, "DROP TABLE mysql.global_variables_g1_tmp")

				MustExec(t, se, "RENAME TABLE mysql.tidb TO mysql.tidb_g1_tmp")
				MustExec(t, se, "CREATE TABLE mysql.tidb (VARIABLE_NAME VARCHAR(64) NOT NULL PRIMARY KEY /*T![clustered_index] CLUSTERED */, VARIABLE_VALUE VARCHAR(1024) DEFAULT NULL, COMMENT VARCHAR(1024))"+suffix)
				MustExec(t, se, "INSERT INTO mysql.tidb SELECT * FROM mysql.tidb_g1_tmp")
				MustExec(t, se, "DROP TABLE mysql.tidb_g1_tmp")
			}

			memory.RegisterEmbeddedMemoryBudget(3*gib, false)
			MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
			ctx := context.Background()

			readTable := func(t *testing.T) [][]string {
				rows, qErr := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
				require.NoError(t, qErr)
				got, sErr := ResultSetToStringSlice(ctx, peer, rows)
				require.NoError(t, sErr)
				return got
			}
			assertStateValidAndBounded := func(t *testing.T) {
				t.Helper()
				rows, qErr := exec(peer, fmt.Sprintf("SELECT CHAR_LENGTH(variable_value), JSON_VALID(variable_value) FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				require.NoError(t, qErr)
				got, sErr := ResultSetToStringSlice(ctx, peer, rows)
				require.NoError(t, sErr)
				require.Len(t, got, 1)
				require.Equal(t, "1", got[0][1], "mysql.tidb state JSON must always remain valid (length=%s)", got[0][0])
			}

			// 1. Exact G1 sql.log reproducer: depth-3 full SQL SET GLOBAL = '4GiB'
			// on clustered utf8mb4_general_ci (75-byte keys) succeeds cleanly without truncation.
			t.Run("third_sql_writer", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				var p1, p2 lockedPrevGlobalVar
				_, _, wErr1 := third.replaceGlobalVariablesTableValueWithToken(context.WithValue(ctx, lockedPrevGlobalVarKey{}, &p1), name, "2560MiB", false)
				require.NoError(t, wErr1)
				_, _, wErr2 := peer.replaceGlobalVariablesTableValueWithToken(context.WithValue(ctx, lockedPrevGlobalVarKey{}, &p2), name, "3GiB", false)
				require.NoError(t, wErr2)

				_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '4GiB'")
				require.NoError(t, setErr)
				assertStateValidAndBounded(t)
				require.Equal(t, [][]string{{"4GiB"}}, readTable(t))

				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				require.Equal(t, 4*gib, memory.ServerMemoryLimit.Load())

				_, nextErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				require.NoError(t, nextErr)
				assertStateValidAndBounded(t)
				require.Equal(t, [][]string{{"2GiB"}}, readTable(t))
			})

			// 2. Exact G1 storage.log reproducer: pump depth 1..10. Every write either succeeds
			// with valid JSON <= 1024 chars OR rejects BEFORE commit leaving global_variables
			// unchanged and state JSON valid; all subsequent rollback, reload, and SET GLOBAL succeed.
			t.Run("storage_bound_depth_1_to_10", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
				sessions := []*session{third, se, peer}

				type pendingToken struct {
					sess *session
					key  kv.Key
					ts   uint64
					val  string
					prev lockedPrevGlobalVar
				}
				var written []pendingToken
				lastVal := "2GiB"
				hitCapacity := false

				for depth := 1; depth <= 10; depth++ {
					val := fmt.Sprintf("%dMiB", 2048+depth*128)
					var prev lockedPrevGlobalVar
					sess := sessions[(depth-1)%len(sessions)]
					k, ts, wErr := sess.replaceGlobalVariablesTableValueWithToken(
						context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
						name,
						val,
						false,
					)
					assertStateValidAndBounded(t)
					if wErr != nil {
						require.ErrorContains(t, wErr, "embedded memory limit pending state capacity exceeded")
						require.Equal(t, [][]string{{lastVal}}, readTable(t), "rejected overflow must roll back mysql.global_variables atomically")
						hitCapacity = true
						continue
					}
					require.Equal(t, [][]string{{val}}, readTable(t))
					lastVal = val
					written = append(written, pendingToken{sess: sess, key: k, ts: ts, val: val, prev: prev})
				}
				require.True(t, hitCapacity, "depth 1..10 should exercise capacity guard before truncation")
				require.GreaterOrEqual(t, len(written), 3, "compact encoding must admit at least depth 3 across all layouts")

				// Even at peak pending depth, marking the tip rejected fits within 1024 chars.
				tip := written[len(written)-1]
				tip.sess.markEmbeddedMemoryLimitPendingRejected(tip.key, tip.ts, tip.val)
				assertStateValidAndBounded(t)

				// Rolling back every pending writer in reverse order restores '2GiB' cleanly.
				for i := len(written) - 1; i >= 0; i-- {
					w := written[i]
					_, rbErr := w.sess.rollbackGlobalVariablesTableValueIfOwned(name, w.key, w.ts, w.val, w.prev.val, w.prev.had)
					require.NoError(t, rbErr)
					assertStateValidAndBounded(t)
				}
				require.Equal(t, [][]string{{"2GiB"}}, readTable(t))

				// Reload and subsequent SET GLOBAL both succeed cleanly.
				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				require.NoError(t, mErr)
				require.NoError(t, rErr)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
				assertStateValidAndBounded(t)
				require.Equal(t, [][]string{{"3GiB"}}, readTable(t))
				require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
			})

			// 3. H3: Abandoned local writers filling Pending to capacity (all writer sessions
			// closed without confirming or rolling back) must be provably reclaimed so ordinary
			// SET GLOBAL recovers immediately, while live open sessions are never silently evicted.
			t.Run("h3_abandoned_local_writers_reclaimed", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				var openWriters []*session
				defer func() {
					for _, w := range openWriters {
						w.Close()
					}
				}()
				hitCap := false
				for i := 1; i <= 10; i++ {
					w, cErr := createSession(store)
					require.NoError(t, cErr)
					var prev lockedPrevGlobalVar
					_, _, wErr := w.replaceGlobalVariablesTableValueWithToken(
						context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
						name,
						fmt.Sprintf("%dGiB", 3+i%2),
						false,
					)
					if wErr != nil {
						w.Close()
						require.ErrorContains(t, wErr, "embedded memory limit pending state capacity exceeded")
						hitCap = true
						break
					}
					openWriters = append(openWriters, w)
					mErr, rErr := dom.RebuildSysVarCacheSync(nil)
					require.NoError(t, mErr)
					require.NoError(t, rErr)
					require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
				}
				require.True(t, hitCap, "live open sessions must hit capacity without silent eviction")
				require.GreaterOrEqual(t, len(openWriters), 3)

				// Close ONE writer while keeping all others live: next tentative write reclaims
				// ONLY the closed writer and keeps the remaining live writers intact.
				openWriters[0].Close()
				openWriters = openWriters[1:]
				liveCountBefore := len(openWriters)
				reclaimSess, cErr := createSession(store)
				require.NoError(t, cErr)
				var prevOne lockedPrevGlobalVar
				_, _, reclaimErr := reclaimSess.replaceGlobalVariablesTableValueWithToken(
					context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prevOne),
					name,
					"3GiB",
					false,
				)
				require.NoError(t, reclaimErr)
				openWriters = append(openWriters, reclaimSess)
				rows, qErr := exec(peer, fmt.Sprintf("SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='%s'", memory.EmbeddedMemoryLimitStateKey))
				require.NoError(t, qErr)
				got, sErr := ResultSetToStringSlice(ctx, peer, rows)
				require.NoError(t, sErr)
				midState, decErr := memory.DecodeEmbeddedMemoryLimitPersistState(got[0][0])
				require.NoError(t, decErr)
				require.Equal(t, liveCountBefore+1, len(midState.Pending), "live open writers must remain untouched when reclaiming one abandoned writer")

				// Now close ALL remaining pending writer sessions without confirming/rolling back.
				for _, w := range openWriters {
					w.Close()
				}
				openWriters = nil

				// Ordinary SET GLOBAL from fresh sessions must recover immediately across all target values.
				for _, attempt := range []string{"3GiB", "2GiB", "1536MiB"} {
					fresh, fErr := createSession(store)
					require.NoError(t, fErr)
					_, setErr := exec(fresh, "SET GLOBAL tidb_server_memory_limit = '"+attempt+"'")
					fresh.Close()
					require.NoError(t, setErr, "ordinary SET GLOBAL = %s must recover after abandoned writers close", attempt)
					assertStateValidAndBounded(t)
					require.Equal(t, [][]string{{attempt}}, readTable(t))
					require.Equal(t, attempt, memory.ServerMemoryLimitOriginText.Load())
				}
			})

			// 4. H3 + I6: Open live local sessions are NEVER evicted by TTL regardless of age,
			// while unknown (remote node / post-restart) writers still reclaim cleanly after
			// PD TSO tentative-lease TTL and receive an explicit lease-expired error on late confirm.
			t.Run("h3_remote_crash_tso_ttl_reclamation", func(t *testing.T) {
				total(10 * gib)
				MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

				// First use a generous TTL (5s) so filling capacity under -race never
				// races with TTL expiry.
				restoreTTL := memory.SetEmbeddedMemoryLimitPendingTTLForTest(5 * time.Second)
				defer restoreTTL()

				type liveWriterRec struct {
					sess *session
					key  kv.Key
					ts   uint64
					val  string
				}
				var openWriters []liveWriterRec
				defer func() {
					for _, w := range openWriters {
						w.sess.Close()
					}
				}()
				hitCap := false
				for i := 1; i <= 10; i++ {
					w, cErr := createSession(store)
					require.NoError(t, cErr)
					val := fmt.Sprintf("%dGiB", 3+i%2)
					var prev lockedPrevGlobalVar
					k, ts, wErr := w.replaceGlobalVariablesTableValueWithToken(
						context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
						name,
						val,
						false,
					)
					if wErr != nil {
						w.Close()
						require.ErrorContains(t, wErr, "embedded memory limit pending state capacity exceeded")
						hitCap = true
						break
					}
					openWriters = append(openWriters, liveWriterRec{sess: w, key: k, ts: ts, val: val})
				}
				require.True(t, hitCap, "fresh open writers must hit capacity cleanly")
				require.NotEmpty(t, openWriters)

				// I6: Configure a short 50ms TTL and sleep past it while all local writers remain
				// open (LocalPendingWriterAlive). Capacity overflow MUST NOT evict any live local writer!
				func() {
					restoreShortTTL := memory.SetEmbeddedMemoryLimitPendingTTLForTest(50 * time.Millisecond)
					defer restoreShortTTL()
					time.Sleep(75 * time.Millisecond)

					for _, w := range openWriters {
						require.Equal(t, memory.LocalPendingWriterAlive, memory.GetLocalEmbeddedPendingWriterStatus(w.ts))
					}
					var probePrev lockedPrevGlobalVar
					_, _, probeErr := third.replaceGlobalVariablesTableValueWithToken(
						context.WithValue(ctx, lockedPrevGlobalVarKey{}, &probePrev),
						name,
						"4GiB",
						false,
					)
					require.ErrorContains(t, probeErr, "embedded memory limit pending state capacity exceeded", "live open local writers must NEVER be evicted by TTL")

					// Simulate remote crashed writers (not tracked in this node's local writer registry)
					// by unregistering them locally so status becomes LocalPendingWriterUnknown.
					for _, w := range openWriters {
						memory.UnregisterLocalEmbeddedPendingWriter(w.ts)
						require.Equal(t, memory.LocalPendingWriterUnknown, memory.GetLocalEmbeddedPendingWriterStatus(w.ts))
					}

					// Unknown remote writers older than TTL MUST be reclaimed cleanly by ordinary SET GLOBAL.
					for _, attempt := range []string{"3GiB", "2GiB", "1536MiB"} {
						fresh, fErr := createSession(store)
						require.NoError(t, fErr)
						_, setErr := exec(fresh, "SET GLOBAL tidb_server_memory_limit = '"+attempt+"'")
						fresh.Close()
						require.NoError(t, setErr, "ordinary SET GLOBAL = %s must reclaim TSO-TTL-expired unknown pending entries", attempt)
						assertStateValidAndBounded(t)
						require.Equal(t, [][]string{{attempt}}, readTable(t))
						require.Equal(t, attempt, memory.ServerMemoryLimitOriginText.Load())
					}

					// If a simulated expired remote writer tries to confirm after being evicted
					// (before a higher AcceptedTS superseded it? Here AcceptedTS > tip.ts, so test
					// a fresh unknown writer evicted by an unconfirmed peer write to verify exact error).
					MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
					var expWriters []liveWriterRec
					defer func() {
						for _, w := range expWriters {
							w.sess.Close()
						}
					}()
					for i := 1; i <= 10; i++ {
						w, cErr := createSession(store)
						require.NoError(t, cErr)
						var prev lockedPrevGlobalVar
						k, ts, wErr := w.replaceGlobalVariablesTableValueWithToken(
							context.WithValue(ctx, lockedPrevGlobalVarKey{}, &prev),
							name,
							"3GiB",
							false,
						)
						if wErr != nil {
							w.Close()
							break
						}
						expWriters = append(expWriters, liveWriterRec{sess: w, key: k, ts: ts, val: "3GiB"})
					}
					require.NotEmpty(t, expWriters)
					for _, w := range expWriters {
						memory.UnregisterLocalEmbeddedPendingWriter(w.ts)
					}
					time.Sleep(75 * time.Millisecond)
					var repPrev lockedPrevGlobalVar
					repK, repTS, repErr := third.replaceGlobalVariablesTableValueWithToken(
						context.WithValue(ctx, lockedPrevGlobalVarKey{}, &repPrev),
						name,
						"4GiB",
						false,
					)
					require.NoError(t, repErr)
					didRep, _, rbRepErr := third.rollbackGlobalVariablesTableValueIfOwnedEx(name, repK, repTS, "4GiB", repPrev.val, repPrev.had)
					require.NoError(t, rbRepErr)
					require.True(t, didRep)

					expiredTip := expWriters[len(expWriters)-1]
					_, _, lateConfirmErr := expiredTip.sess.confirmEmbeddedGlobalServerMemoryLimitWithRetry(name, expiredTip.key, expiredTip.ts, expiredTip.val)
					require.ErrorContains(t, lateConfirmErr, "pending state lost or tentative lease expired before confirmation")
				}()
			})
		})
	}
}

func TestReviewR6HG4PostConfirmRebuildExhaustedReturnsExplicitError(t *testing.T) {
	const gib = uint64(1 << 30)
	const name = vardef.TiDBServerMemoryLimit

	for _, shrink := range []bool{false, true} {
		subName := "transient_read_failure"
		if shrink {
			subName = "live_capacity_shrink"
		}
		t.Run(subName, func(t *testing.T) {
			memory.SetupGlobalMemArbitratorForTest(t.TempDir())
			defer memory.CleanupGlobalMemArbitratorForTest()
			setTotal := installAtomicMemTotalForTest(t, 12*gib)
			total := func(size uint64) { setTotal(func() (uint64, error) { return size, nil }) }

			origLimit := memory.ServerMemoryLimit.Load()
			origText := memory.ServerMemoryLimitOriginText.Load()
			origSysVar := variable.GetSysVar(name)
			origSnapGetter := embeddedMemLimitSnapshotGetter
			t.Cleanup(func() {
				embeddedMemLimitSnapshotGetter = origSnapGetter
				embeddedMemLimitRebuildSysVarCacheHook.Store(nil)
				memory.ClearEmbeddedMemoryBudget()
				variable.RegisterSysVar(origSysVar)
				memory.ServerMemoryLimit.Store(origLimit)
				memory.ServerMemoryLimitOriginText.Store(origText)
				gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
			})

			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			defer dom.Close()
			if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
				<-h.InitStatsDone
			}

			se, err := createSession(store)
			require.NoError(t, err)
			defer se.Close()

			memory.RegisterEmbeddedMemoryBudget(3*gib, false)
			MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
			total(12 * gib)
			MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '4GiB'")
			require.Equal(t, 4*gib, memory.ServerMemoryLimit.Load())

			candidateValidated := make(chan struct{})
			watcherRebuiltWhilePending := make(chan struct{})
			testDone := make(chan struct{})
			bgDone := make(chan error, 1)
			var (
				closeValidatedOnce sync.Once
				closeWatcherOnce   sync.Once
				closeTestDoneOnce  sync.Once
				bgJoined           atomic.Bool
			)
			releaseValidated := func() { closeValidatedOnce.Do(func() { close(candidateValidated) }) }
			releaseWatcher := func() { closeWatcherOnce.Do(func() { close(watcherRebuiltWhilePending) }) }
			closeTestDone := func() { closeTestDoneOnce.Do(func() { close(testDone) }) }

			var hookFired atomic.Bool
			hook := *origSysVar
			hook.SetGlobal = func(c context.Context, v *variable.SessionVars, val string) error {
				callErr := origSysVar.SetGlobal(c, v, val)
				if callErr == nil && val == "6GiB" && hookFired.CompareAndSwap(false, true) {
					releaseValidated()
				}
				return callErr
			}
			variable.RegisterSysVar(&hook)

			var confirmPaused atomic.Bool
			embeddedMemLimitSnapshotGetter = func(innerSe *session) (kv.Snapshot, error) {
				if hookFired.Load() && confirmPaused.CompareAndSwap(false, true) {
					select {
					case <-watcherRebuiltWhilePending:
					case <-testDone:
					}
					if shrink {
						total(9 * gib)
					}
				}
				return origSnapGetter(innerSe)
			}

			go func() {
				defer releaseWatcher()
				select {
				case <-candidateValidated:
				case <-testDone:
					bgDone <- nil
					return
				}
				mErr, rErr := dom.RebuildSysVarCacheSync(nil)
				releaseWatcher()
				if rErr != nil {
					bgDone <- rErr
					return
				}
				bgDone <- mErr
			}()
			defer func() {
				closeTestDone()
				releaseValidated()
				releaseWatcher()
				embeddedMemLimitRebuildSysVarCacheHook.Store(nil)
				embeddedMemLimitSnapshotGetter = origSnapGetter
				variable.RegisterSysVar(origSysVar)
				if !bgJoined.Load() {
					select {
					case <-bgDone:
						bgJoined.Store(true)
					case <-time.After(10 * time.Second):
						t.Error("timed out joining background watcher goroutine during cleanup")
					}
				}
			}()

			var tries atomic.Int32
			postHook := func(d *domain.Domain) (error, error) {
				tries.Add(1)
				if shrink {
					return d.RebuildSysVarCacheSync(nil)
				}
				return nil, errors.New("simulated transient post-confirm read failure")
			}
			embeddedMemLimitRebuildSysVarCacheHook.Store(&postHook)

			_, setErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '6GiB'")
			if !hookFired.Load() {
				closeTestDone()
			}
			var bgErr error
			select {
			case bgErr = <-bgDone:
				bgJoined.Store(true)
			case <-time.After(10 * time.Second):
				closeTestDone()
				t.Fatalf("timed out waiting for background watcher goroutine (setErr=%v, hookFired=%v)", setErr, hookFired.Load())
			}
			require.NoError(t, bgErr)
			require.True(t, hookFired.Load())
			require.True(t, confirmPaused.Load())
			require.Equal(t, int32(3), tries.Load())

			// G4: SET GLOBAL must NOT silently return nil when post-confirm local apply fails;
			// it must distinguish durable persistence/confirmation from synchronous local apply,
			// and MUST NOT roll back the durably confirmed '6GiB' row.
			require.ErrorContains(t, setErr, "persisted and confirmed, but synchronous local apply failed")
			if shrink {
				require.ErrorContains(t, setErr, "exceeds 85% limit")
			} else {
				require.ErrorContains(t, setErr, "simulated transient post-confirm read failure")
			}

			rows, qErr := exec(se, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_server_memory_limit'")
			require.NoError(t, qErr)
			tableVals, sErr := ResultSetToStringSlice(context.Background(), se, rows)
			require.NoError(t, sErr)
			require.Equal(t, [][]string{{"6GiB"}}, tableVals, "durably confirmed value must NOT be rolled back")

			// Once transient read error clears or host capacity recovers, subsequent reload converges to 6GiB.
			embeddedMemLimitRebuildSysVarCacheHook.Store(nil)
			variable.RegisterSysVar(origSysVar)
			total(12 * gib)
			mErr, rErr := dom.RebuildSysVarCacheSync(nil)
			require.NoError(t, mErr)
			require.NoError(t, rErr)
			cached, gErr := dom.GetGlobalVar(name)
			require.NoError(t, gErr)
			require.Equal(t, "6GiB", cached)
			require.Equal(t, "6GiB", memory.ServerMemoryLimitOriginText.Load())
			require.Equal(t, 6*gib, memory.ServerMemoryLimit.Load())
			require.Equal(t, 6*gib, memory.GlobalMemArbitrator().Limit())
		})
	}
}

func TestReviewR6KNonEmbeddedModeInertness(t *testing.T) {
	const (
		mib  = uint64(1 << 20)
		gib  = uint64(1 << 30)
		name = vardef.TiDBServerMemoryLimit
	)

	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	origSysVar := variable.GetSysVar(name)
	defer func() {
		memory.ClearEmbeddedMemoryBudget()
		variable.RegisterSysVar(origSysVar)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	}()
	memory.ClearEmbeddedMemoryBudget()
	require.False(t, memory.IsEmbeddedMemoryBudgetActive())

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()
	// Configure 6 GiB total memory so that 3 GiB TiDB + 3 GiB embedded TiKV would
	// violate the 85% budget (5.1 GiB) if embedded mode were active, while
	// non-embedded mode must allow 3 GiB cleanly and step (c) can immediately
	// verify 85% enforcement upon activating a 3 GiB embedded TiKV budget.
	_ = installAtomicMemTotalForTest(t, 6*gib)

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	if h := dom.StatsHandle(); intest.InTest && h != nil && h.InitStatsDone != nil {
		<-h.InitStatsDone
	}

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	peer, err := createSession(store)
	require.NoError(t, err)
	defer peer.Close()

	require.False(t, memory.IsEmbeddedMemoryBudgetActive())
	ctx := context.Background()
	sysCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnSysVar)

	readGVTable := func(t *testing.T) string {
		t.Helper()
		rows, qErr := exec(peer, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		require.Len(t, got, 1)
		return got[0][0]
	}

	readGlobalSQL := func(t *testing.T) string {
		t.Helper()
		rows, qErr := exec(peer, "SELECT @@GLOBAL.tidb_server_memory_limit")
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		require.Len(t, got, 1)
		return got[0][0]
	}

	readRawStateRows := func(t *testing.T) [][]string {
		t.Helper()
		rows, qErr := exec(peer, fmt.Sprintf(
			"SELECT VARIABLE_VALUE, IFNULL(COMMENT, ''), _tidb_rowid FROM mysql.tidb WHERE VARIABLE_NAME = '%s'",
			memory.EmbeddedMemoryLimitStateKey,
		))
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		return got
	}

	readLiveGVKeyAndCommitTS := func(t *testing.T) (kv.Key, uint64) {
		t.Helper()
		rows, qErr := exec(peer, "SELECT VARIABLE_VALUE, _tidb_rowid FROM mysql.global_variables WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
		require.NoError(t, qErr)
		got, sErr := ResultSetToStringSlice(ctx, peer, rows)
		require.NoError(t, sErr)
		require.Len(t, got, 1)
		rowID, pErr := strconv.ParseInt(got[0][1], 10, 64)
		require.NoError(t, pErr)
		gvTbl, lErr := domain.LookupSystemTableInfo(sysCtx, peer, dom.InfoSchema(), mysql.GlobalVariablesTable, "r6k-gv")
		require.NoError(t, lErr)
		gvKey, keyErr := domain.EncodeSystemTableVarRowKey(peer, gvTbl, name, rowID)
		require.NoError(t, keyErr)
		ver, vErr := store.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, vErr)
		entry, gErr := store.GetSnapshot(ver).Get(sysCtx, gvKey, kv.WithReturnCommitTS())
		require.NoError(t, gErr)
		return gvKey, entry.CommitTS
	}

	readLiveStateCommitTS := func(t *testing.T, rowIDStr string) uint64 {
		t.Helper()
		rowID, pErr := strconv.ParseInt(rowIDStr, 10, 64)
		require.NoError(t, pErr)
		tidbTbl, lErr := domain.LookupSystemTableInfo(sysCtx, peer, dom.InfoSchema(), mysql.TiDBTable, "r6k-tidb")
		require.NoError(t, lErr)
		stKey, keyErr := domain.EncodeEmbeddedMemoryLimitStateRowKey(peer, tidbTbl, rowID)
		require.NoError(t, keyErr)
		ver, vErr := store.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, vErr)
		entry, gErr := store.GetSnapshot(ver).Get(sysCtx, stKey, kv.WithReturnCommitTS())
		require.NoError(t, gErr)
		return entry.CommitTS
	}

	// (a) With embedded budget INACTIVE: SET GLOBAL, SetGlobalSysVarOnly, and
	// SetGlobalFromHook all succeed, update mysql.global_variables and runtime
	// @@GLOBAL.tidb_server_memory_limit, and create ZERO state rows in mysql.tidb.
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
	require.Equal(t, "2GiB", readGVTable(t))
	require.Equal(t, "2GiB", readGlobalSQL(t))
	gVal, err := se.GetGlobalSysVar(name)
	require.NoError(t, err)
	require.Equal(t, "2GiB", gVal)
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Empty(t, readRawStateRows(t), "non-embedded SET GLOBAL must create zero mysql.tidb state rows")

	require.NoError(t, se.SetGlobalSysVarOnly(ctx, name, "2560MiB", true))
	require.Equal(t, "2560MiB", readGVTable(t))
	require.Equal(t, "2560MiB", readGlobalSQL(t))
	gVal, err = se.GetGlobalSysVar(name)
	require.NoError(t, err)
	require.Equal(t, "2560MiB", gVal)
	require.Equal(t, "2560MiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2560*mib, memory.ServerMemoryLimit.Load())
	require.Empty(t, readRawStateRows(t), "non-embedded SetGlobalSysVarOnly must create zero mysql.tidb state rows")

	sv := variable.GetSysVar(name)
	require.NotNil(t, sv)
	require.NoError(t, sv.SetGlobalFromHook(ctx, se.GetSessionVars(), "2GiB", false))
	require.Equal(t, "2GiB", readGlobalSQL(t))
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Empty(t, readRawStateRows(t), "non-embedded SetGlobalFromHook must create zero mysql.tidb state rows")

	// Reset mysql.global_variables back to '2GiB' before planting hostile state rows.
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
	require.Empty(t, readRawStateRows(t))

	verifyAllNonEmbeddedOpsLeaveStateUntouched := func(t *testing.T, wantRawVal, wantComment string, wantCommitTS uint64) {
		t.Helper()
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		require.Equal(t, "3GiB", readGVTable(t))
		require.Equal(t, "3GiB", readGlobalSQL(t))

		gotSysVar, gErr := se.GetGlobalSysVar(name)
		require.NoError(t, gErr)
		require.Equal(t, "3GiB", gotSysVar)

		resolvedVal, hasResolved, resErr := se.getResolvedEmbeddedGlobalServerMemoryLimit(ctx)
		require.NoError(t, resErr)
		require.True(t, hasResolved)
		require.Equal(t, "3GiB", resolvedVal)

		memErr, rebuildErr := dom.RebuildSysVarCacheSync(nil)
		require.NoError(t, rebuildErr)
		require.NoError(t, memErr)
		cached, cErr := dom.GetGlobalVar(name)
		require.NoError(t, cErr)
		require.Equal(t, "3GiB", cached)
		require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())

		unionVals, unionState, hasUnionState, tipOwns, unionErr := dom.FetchTableValuesAndEmbeddedLimitStateUnionForTest(peer)
		require.NoError(t, unionErr)
		require.False(t, hasUnionState)
		require.False(t, tipOwns)
		require.Empty(t, unionState.Pending)
		require.Equal(t, "3GiB", unionVals[name])

		afterRows := readRawStateRows(t)
		require.Len(t, afterRows, 1)
		require.Equal(t, wantRawVal, afterRows[0][0], "mysql.tidb VARIABLE_VALUE must remain byte-for-byte untouched")
		require.Equal(t, wantComment, afterRows[0][1], "mysql.tidb COMMENT must remain byte-for-byte untouched")
		require.Equal(t, wantCommitTS, readLiveStateCommitTS(t, afterRows[0][2]), "mysql.tidb row MVCC CommitTS must remain untouched")
	}

	// (b)(i) Pre-plant a hostile unbound pending tip JSON with tampered/non-canonical
	// COMMENT and stateRowCommitTS > gvCommitTS. Test both cross-value ('2GiB' -> '3GiB')
	// and same-value ('3GiB' -> '3GiB', where stateRowCommitTS > gvCommitTS remains true
	// throughout SET GLOBAL, GetGlobalSysVar, RebuildSysVarCacheSync, and UNION fallback).
	gvKey2, gvTS2 := readLiveGVKeyAndCommitTS(t)
	unbound2JSON, err := memory.EncodeEmbeddedMemoryLimitPersistState(memory.EmbeddedMemoryLimitPersistState{
		StateSeq:    7,
		AcceptedHad: true,
		AcceptedVal: "1GiB",
		AcceptedTS:  1,
		Pending: []memory.PendingEmbeddedMemoryLimitEntry{
			{
				OrigKeyHex:     hex.EncodeToString(gvKey2),
				OrigCommitTS:   0,
				ActiveKeyHex:   hex.EncodeToString(gvKey2),
				ActiveCommitTS: 0,
				Val:            "2GiB",
			},
		},
	})
	require.NoError(t, err)
	const tamperedComment1 = "tampered-non-canonical-comment-v1"
	MustExec(t, peer, fmt.Sprintf(
		"REPLACE INTO mysql.tidb (variable_name, variable_value, comment) VALUES ('%s', '%s', '%s')",
		memory.EmbeddedMemoryLimitStateKey,
		unbound2JSON,
		tamperedComment1,
	))
	planted1 := readRawStateRows(t)
	require.Len(t, planted1, 1)
	planted1TS := readLiveStateCommitTS(t, planted1[0][2])
	require.Greater(t, planted1TS, gvTS2)
	verifyAllNonEmbeddedOpsLeaveStateUntouched(t, unbound2JSON, tamperedComment1, planted1TS)

	gvKey3, gvTS3 := readLiveGVKeyAndCommitTS(t)
	unbound3JSON, err := memory.EncodeEmbeddedMemoryLimitPersistState(memory.EmbeddedMemoryLimitPersistState{
		StateSeq:    8,
		AcceptedHad: true,
		AcceptedVal: "1GiB",
		AcceptedTS:  1,
		Pending: []memory.PendingEmbeddedMemoryLimitEntry{
			{
				OrigKeyHex:     hex.EncodeToString(gvKey3),
				OrigCommitTS:   0,
				ActiveKeyHex:   hex.EncodeToString(gvKey3),
				ActiveCommitTS: 0,
				Val:            "3GiB",
			},
		},
	})
	require.NoError(t, err)
	const tamperedComment2 = "tampered-non-canonical-comment-v2"
	MustExec(t, peer, fmt.Sprintf(
		"REPLACE INTO mysql.tidb (variable_name, variable_value, comment) VALUES ('%s', '%s', '%s')",
		memory.EmbeddedMemoryLimitStateKey,
		unbound3JSON,
		tamperedComment2,
	))
	planted2 := readRawStateRows(t)
	require.Len(t, planted2, 1)
	planted2TS := readLiveStateCommitTS(t, planted2[0][2])
	require.Greater(t, planted2TS, gvTS3)
	verifyAllNonEmbeddedOpsLeaveStateUntouched(t, unbound3JSON, tamperedComment2, planted2TS)
	_, gvTS3After := readLiveGVKeyAndCommitTS(t)
	require.Greater(t, planted2TS, gvTS3After, "stateRowCommitTS > gvCommitTS must still hold after same-value non-embedded SET GLOBAL")

	// (b)(ii) Pre-plant corrupt invalid JSON "corrupt-not-json" in mysql.tidb and
	// verify SET GLOBAL ('2GiB' -> '3GiB'), SetGlobalSysVarOnly, GetGlobalSysVar,
	// RebuildSysVarCacheSync, and FetchTableValuesAndEmbeddedLimitStateUnionForTest
	// all succeed cleanly, publish '3GiB', and leave mysql.tidb byte-for-byte untouched.
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
	const (
		corruptRaw     = "corrupt-not-json"
		corruptComment = "corrupt-state-comment"
	)
	MustExec(t, peer, fmt.Sprintf(
		"REPLACE INTO mysql.tidb (variable_name, variable_value, comment) VALUES ('%s', '%s', '%s')",
		memory.EmbeddedMemoryLimitStateKey,
		corruptRaw,
		corruptComment,
	))
	plantedCorrupt := readRawStateRows(t)
	require.Len(t, plantedCorrupt, 1)
	corruptTS := readLiveStateCommitTS(t, plantedCorrupt[0][2])
	verifyAllNonEmbeddedOpsLeaveStateUntouched(t, corruptRaw, corruptComment, corruptTS)
	require.NoError(t, se.SetGlobalSysVarOnly(ctx, name, "3GiB", true))
	afterOnly := readRawStateRows(t)
	require.Len(t, afterOnly, 1)
	require.Equal(t, corruptRaw, afterOnly[0][0])
	require.Equal(t, corruptComment, afterOnly[0][1])
	require.Equal(t, corruptTS, readLiveStateCommitTS(t, afterOnly[0][2]))

	// (c) Control: clean the corrupt row, lower baseline to '1GiB' so current runtime
	// fits within 85% of 6 GiB alongside 3 GiB embedded TiKV (1 + 3 = 4 <= 5.1 GiB),
	// re-activate embedded budget with S1b immediate defer, and verify embedded SET GLOBAL
	// immediately resumes writing/validating tidb_one_server_memory_limit_state and
	// enforcing the 85% combined memory budget guard.
	MustExec(t, peer, fmt.Sprintf("DELETE FROM mysql.tidb WHERE VARIABLE_NAME = '%s'", memory.EmbeddedMemoryLimitStateKey))
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '1GiB'")
	require.Empty(t, readRawStateRows(t))

	func() {
		defer memory.ClearEmbeddedMemoryBudget()
		memory.RegisterEmbeddedMemoryBudget(3*gib, false)
		require.True(t, memory.IsEmbeddedMemoryBudgetActive())

		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '1536MiB'")
		require.Equal(t, "1536MiB", readGVTable(t))
		require.Equal(t, "1536MiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 1536*mib, memory.ServerMemoryLimit.Load())

		stRows := readRawStateRows(t)
		require.Len(t, stRows, 1, "active embedded SET GLOBAL must persist tidb_one_server_memory_limit_state")
		decoded, decErr := memory.DecodeEmbeddedMemoryLimitPersistState(stRows[0][0])
		require.NoError(t, decErr)
		require.True(t, decoded.AcceptedHad)
		require.Equal(t, "1536MiB", decoded.AcceptedVal)
		require.Empty(t, decoded.Pending)
		require.Equal(t, memory.FormatEmbeddedMemoryLimitStateComment(decoded.StateSeq), stRows[0][1])

		_, overErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		require.ErrorContains(t, overErr, "exceeds 85% limit")
		require.Equal(t, "1536MiB", readGVTable(t))
		require.Equal(t, "1536MiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 1536*mib, memory.ServerMemoryLimit.Load())

		// Verify embedded mode also resumes validating tidb_one_server_memory_limit_state.
		MustExec(t, peer, fmt.Sprintf(
			"REPLACE INTO mysql.tidb (variable_name, variable_value, comment) VALUES ('%s', '%s', '%s')",
			memory.EmbeddedMemoryLimitStateKey,
			corruptRaw,
			corruptComment,
		))
		_, corruptSetErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
		require.ErrorContains(t, corruptSetErr, "corrupt tidb_one_server_memory_limit_state state in mysql.tidb")
		MustExec(t, peer, fmt.Sprintf("DELETE FROM mysql.tidb WHERE VARIABLE_NAME = '%s'", memory.EmbeddedMemoryLimitStateKey))
	}()
	require.False(t, memory.IsEmbeddedMemoryBudgetActive())
}
