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
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/gctuner"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/stretchr/testify/require"
)

func installAtomicMemTotalForTest(t *testing.T, initial uint64) func(func() (uint64, error)) {
	t.Helper()
	origMemTotal := memory.MemTotal
	var ptr atomic.Pointer[func() (uint64, error)]
	initFn := func() (uint64, error) { return initial, nil }
	ptr.Store(&initFn)
	memory.MemTotal = func() (uint64, error) {
		return (*ptr.Load())()
	}
	t.Cleanup(func() {
		memory.MemTotal = origMemTotal
	})
	return func(fn func() (uint64, error)) {
		ptr.Store(&fn)
	}
}

func TestTiDBOneEmbeddedServerMemoryLimitOnlineGuard(t *testing.T) {
	const (
		mib = uint64(1 << 20)
		gib = uint64(1 << 30)
	)

	defer memory.CleanupGlobalMemArbitratorForTest()

	_ = installAtomicMemTotalForTest(t, 8*gib)
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	ctx := context.Background()

	// Simulate an 8 GiB node running embedded TiKV with a 3 GiB budget (max combined = 6.8 GiB).
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)

	// 1. Online SET GLOBAL to 3GiB (3 + 3 = 6 <= 6.8 GiB) succeeds.
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
	require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
	tblVal, err := se.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "3GiB", tblVal)

	// 2. Online SET GLOBAL and SET INSTANCE to 5GiB (5 + 3 = 8 > 6.8 GiB) or 0 fail cleanly
	// without mutating ServerMemoryLimit, ServerMemoryLimitOriginText, or mysql.global_variables.
	for _, sql := range []string{
		"SET GLOBAL tidb_server_memory_limit = '5GiB'",
		"SET INSTANCE tidb_server_memory_limit = '5GiB'",
		"SET GLOBAL tidb_server_memory_limit = 0",
		"SET INSTANCE tidb_server_memory_limit = 0",
	} {
		_, execErr := exec(se, sql)
		require.ErrorContains(t, execErr, "embedded resource guard", sql)
		require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
	}
	rows, err := exec(se, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
	require.NoError(t, err)
	chkRows, err := ResultSetToStringSlice(ctx, se, rows)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"3GiB"}}, chkRows)

	// 3. Mixed-spec cluster reload: if a larger node wrote '16GiB' into mysql.global_variables,
	// rebuilding the sysvar cache on this 8 GiB embedded node rejects '16GiB' and keeps '3GiB'.
	MustExec(t, se, "UPDATE mysql.global_variables SET VARIABLE_VALUE = '16GiB' WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
	dom.NotifyUpdateSysVarCache(true)
	require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
	// Rejected remote value must not poison dom.GetGlobalVar / GetGlobalSysVar cache.
	cachedVal, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "3GiB", cachedVal)
	tblVal, err = se.GetGlobalSysVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "3GiB", tblVal)

	// 4. Online SET INSTANCE to 2560MiB (2.5 + 3 = 5.5 <= 6.8 GiB) pins this instance's limit
	// and survives subsequent sysvar cache rebuilds without altering mysql.global_variables.
	MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '2560MiB'")
	require.Equal(t, 2560*mib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "2560MiB", memory.ServerMemoryLimitOriginText.Load())
	dom.NotifyUpdateSysVarCache(true)
	require.Equal(t, 2560*mib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "2560MiB", memory.ServerMemoryLimitOriginText.Load())
}

func TestTiDBOneStandaloneConfigInitedSysVarParity(t *testing.T) {
	defer memory.CleanupGlobalMemArbitratorForTest()
	memory.ClearEmbeddedMemoryBudget()

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()

	// SET GLOBAL still runs the hook of a config-initialized variable when no
	// embedded engine is active, as in standalone TiDB. (The cache reload that
	// follows reapplies the config value, also as in standalone TiDB.)
	const name = "tidb_r3_test_inited_from_config"
	var (
		mu      sync.Mutex
		applied []string
	)
	variable.RegisterSysVar(&variable.SysVar{
		Scope: vardef.ScopeGlobal, Name: name, Value: "1", Type: vardef.TypeInt, MinValue: 0, MaxValue: 100,
		IsInitedFromConfig: true,
		SetGlobal: func(_ context.Context, _ *variable.SessionVars, val string) error {
			mu.Lock()
			defer mu.Unlock()
			applied = append(applied, val)
			return nil
		},
	})
	t.Cleanup(func() { variable.UnregisterSysVar(name) })
	MustExec(t, se, "SET GLOBAL "+name+" = 7")
	mu.Lock()
	require.Contains(t, applied, "7")
	mu.Unlock()

	// SET INSTANCE of a config-initialized tidb_server_memory_limit neither pins
	// the value nor replaces the registered config value.
	old := variable.GetSysVar(vardef.TiDBServerMemoryLimit)
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	tmp := *old
	tmp.Value = "3GiB"
	tmp.IsInitedFromConfig = true
	variable.RegisterSysVar(&tmp)
	t.Cleanup(func() {
		variable.RegisterSysVar(old)
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})
	MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '2GiB'")
	require.Equal(t, "3GiB", variable.GetSysVar(vardef.TiDBServerMemoryLimit).Value)
	_, pinned := memory.EmbeddedInstanceServerMemoryLimit()
	require.False(t, pinned)
}

func TestTiDBOneEmbeddedServerMemoryLimitPersistenceFailureRollback(t *testing.T) {
	const gib = uint64(1 << 30)

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()

	_ = installAtomicMemTotalForTest(t, 10*gib)
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()

	// 10 GiB node with 3 GiB embedded TiKV -> max combined = 8.5 GiB (both 3GiB and 2GiB are valid).
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)

	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
	require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
	require.NotNil(t, memory.GlobalMemArbitrator())
	require.Equal(t, 3*gib, memory.GlobalMemArbitrator().Limit())

	prevTunerEnabled := gctuner.EnableGOGCTuner.Swap(false)
	t.Cleanup(func() { gctuner.EnableGOGCTuner.Store(prevTunerEnabled) })
	beforeGoMemLimit := debug.SetMemoryLimit(-1)
	beforeGOGC := gctuner.GetGOGC()

	// Drop mysql.global_variables so persistence fails after validation passes for 2GiB.
	MustExec(t, se, "DROP TABLE mysql.global_variables")
	t.Cleanup(func() {
		_, _ = exec(se, "CREATE TABLE IF NOT EXISTS mysql.global_variables (VARIABLE_NAME varchar(64) NOT NULL PRIMARY KEY, VARIABLE_VALUE varchar(1024) DEFAULT NULL)")
	})

	_, execErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
	require.Error(t, execErr)
	require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, beforeGoMemLimit, debug.SetMemoryLimit(-1))
	require.Equal(t, beforeGOGC, gctuner.GetGOGC())
	require.Equal(t, 3*gib, memory.GlobalMemArbitrator().Limit())
}

func TestTiDBOneEmbeddedServerMemoryLimitConcurrentPinAndCacheRebuild(t *testing.T) {
	const gib = uint64(1 << 30)

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()

	_ = installAtomicMemTotalForTest(t, 10*gib)
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	ctx := context.Background()

	// 10 GiB node with 3 GiB embedded TiKV -> max combined = 8.5 GiB (2GiB, 3GiB, 4GiB all fit).
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")

	// 1. Deterministic interleaving: SysVarCacheValues snapshots "4GiB" right before
	// SET INSTANCE = "2GiB", then rebuildSysVarCache calls sv.SetGlobal(..., "4GiB").
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '4GiB'")
	require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 4*gib, memory.ServerMemoryLimit.Load())

	_, staleGlobal := variable.SysVarCacheValues(map[string]string{vardef.TiDBServerMemoryLimit: "4GiB"})
	require.Equal(t, "4GiB", staleGlobal[vardef.TiDBServerMemoryLimit])

	MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '2GiB'")
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())

	sv := variable.GetSysVar(vardef.TiDBServerMemoryLimit)
	require.NotNil(t, sv)
	require.NoError(t, sv.SetGlobal(ctx, se.GetSessionVars(), staleGlobal[vardef.TiDBServerMemoryLimit]))
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())

	// 2. Concurrent unpinned SET GLOBAL + NotifyUpdateSysVarCache(true): effective
	// memory limit, OriginText, and MemArbitrator must match the committed table value.
	memory.ClearEmbeddedMemoryBudget()
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)

	specBytes := map[string]uint64{
		"2GiB": 2 * gib,
		"3GiB": 3 * gib,
		"4GiB": 4 * gib,
	}
	specs := []string{"2GiB", "3GiB", "4GiB"}
	globalSessions := make([]*session, len(specs))
	for i := range specs {
		s, createErr := createSession(store)
		require.NoError(t, createErr)
		defer s.Close()
		globalSessions[i] = s
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	globalErrs := make([]error, len(specs))
	for i, spec := range specs {
		idx := i
		sess := globalSessions[i]
		targetSpec := spec
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 10 {
				if _, execErr := exec(sess, fmt.Sprintf("SET GLOBAL tidb_server_memory_limit = '%s'", targetSpec)); execErr != nil {
					globalErrs[idx] = execErr
					return
				}
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 10 {
				dom.NotifyUpdateSysVarCache(true)
			}
		}()
	}
	close(start)
	wg.Wait()
	for _, wErr := range globalErrs {
		require.NoError(t, wErr)
	}

	rows, err := exec(se, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
	require.NoError(t, err)
	chkRows, err := ResultSetToStringSlice(ctx, se, rows)
	require.NoError(t, err)
	require.Len(t, chkRows, 1)
	persistedSpec := chkRows[0][0]
	expectedBytes, ok := specBytes[persistedSpec]
	require.True(t, ok, "unexpected persisted spec %q", persistedSpec)
	require.Equal(t, persistedSpec, memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, expectedBytes, memory.ServerMemoryLimit.Load())
	require.Equal(t, expectedBytes, memory.GlobalMemArbitrator().Limit())

	// 3. Concurrent SET INSTANCE = '2GiB' + SET GLOBAL ('3GiB'/'4GiB') + NotifyUpdateSysVarCache(true):
	// once SET INSTANCE pins '2GiB', no concurrent SET GLOBAL or cache rebuild can clobber it.
	instSe, err := createSession(store)
	require.NoError(t, err)
	defer instSe.Close()

	startPin := make(chan struct{})
	pinErrs := make([]error, 3)
	for i, spec := range []string{"3GiB", "4GiB"} {
		idx := i
		sess := globalSessions[i]
		targetSpec := spec
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startPin
			for range 12 {
				if _, execErr := exec(sess, fmt.Sprintf("SET GLOBAL tidb_server_memory_limit = '%s'", targetSpec)); execErr != nil {
					pinErrs[idx] = execErr
					return
				}
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startPin
			for range 12 {
				dom.NotifyUpdateSysVarCache(true)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-startPin
		for range 12 {
			if _, execErr := exec(instSe, "SET INSTANCE tidb_server_memory_limit = '2GiB'"); execErr != nil {
				pinErrs[2] = execErr
				return
			}
		}
	}()
	close(startPin)
	wg.Wait()
	for _, wErr := range pinErrs {
		require.NoError(t, wErr)
	}

	pinnedSpec, pinned := memory.EmbeddedInstanceServerMemoryLimit()
	require.True(t, pinned)
	require.Equal(t, "2GiB", pinnedSpec)
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
}

func TestTiDBOneEmbeddedServerMemoryLimitSetInstanceDefaultUnpin(t *testing.T) {
	const (
		mib = uint64(1 << 20)
		gib = uint64(1 << 30)
	)

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()

	setMemTotal := installAtomicMemTotalForTest(t, 10*gib)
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

	se, err := createSession(store)
	require.NoError(t, err)
	defer se.Close()
	ctx := context.Background()

	// 10 GiB node with 3 GiB embedded TiKV -> max combined = 8.5 GiB.
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, se, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")

	t.Run("config-inited unpin restores SysVar.Value without clobbering it", func(t *testing.T) {
		cfgSV := *origSysVar
		cfgSV.Value = "3GiB"
		cfgSV.IsInitedFromConfig = true
		variable.RegisterSysVar(&cfgSV)
		t.Cleanup(func() {
			memory.UnpinEmbeddedInstanceServerMemoryLimit()
			variable.RegisterSysVar(origSysVar)
		})
		require.NoError(t, cfgSV.SetGlobal(ctx, se.GetSessionVars(), "3GiB"))
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '4GiB'")

		// SET INSTANCE pins 2GiB while keeping SysVar.Value == "3GiB" intact.
		MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '2GiB'")
		require.Equal(t, "3GiB", variable.GetSysVar(vardef.TiDBServerMemoryLimit).Value)
		require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
		pinnedSpec, pinned := memory.EmbeddedInstanceServerMemoryLimit()
		require.True(t, pinned)
		require.Equal(t, "2GiB", pinnedSpec)
		cachedVal, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
		require.NoError(t, err)
		require.Equal(t, "2GiB", cachedVal)

		// SET INSTANCE = DEFAULT unpins and restores config-initialized "3GiB" (not global "4GiB").
		MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
		_, pinned = memory.EmbeddedInstanceServerMemoryLimit()
		require.False(t, pinned)
		require.Equal(t, "3GiB", variable.GetSysVar(vardef.TiDBServerMemoryLimit).Value)
		require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 3*gib, memory.GlobalMemArbitrator().Limit())
		cachedVal, err = dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
		require.NoError(t, err)
		require.Equal(t, "3GiB", cachedVal)

		rows, err := exec(se, "SELECT @@GLOBAL.tidb_server_memory_limit")
		require.NoError(t, err)
		chkRows, err := ResultSetToStringSlice(ctx, se, rows)
		require.NoError(t, err)
		require.Equal(t, [][]string{{"3GiB"}}, chkRows)
	})

	t.Run("persisted-global unpin bypasses 80% default rejection and fails closed on invalid global", func(t *testing.T) {
		// Use 8 GiB node with 3 GiB TiKV (max combined = 6.8 GiB), so built-in "80%"
		// (6.4 + 3 = 9.4 GiB) exceeds budget and would fail if not bypassed.
		setMemTotal(func() (uint64, error) { return 8 * gib, nil })
		t.Cleanup(func() {
			memory.UnpinEmbeddedInstanceServerMemoryLimit()
			setMemTotal(func() (uint64, error) { return 10 * gib, nil })
		})
		require.False(t, variable.GetSysVar(vardef.TiDBServerMemoryLimit).IsInitedFromConfig)

		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
		MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '2GiB'")
		pinnedSpec, pinned := memory.EmbeddedInstanceServerMemoryLimit()
		require.True(t, pinned)
		require.Equal(t, "2GiB", pinnedSpec)
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())

		// SET INSTANCE = DEFAULT must resolve persisted '3GiB' from mysql.global_variables.
		MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
		_, pinned = memory.EmbeddedInstanceServerMemoryLimit()
		require.False(t, pinned)
		require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 3*gib, memory.GlobalMemArbitrator().Limit())
		cachedVal, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
		require.NoError(t, err)
		require.Equal(t, "3GiB", cachedVal)

		// Once unpinned, subsequent SET GLOBAL applies locally again.
		MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '3584MiB'")
		require.Equal(t, "3584MiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 3584*mib, memory.ServerMemoryLimit.Load())

		// If mysql.global_variables holds an overcommitted value from a larger node,
		// SET INSTANCE = DEFAULT must fail closed and preserve the existing pin.
		MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '2GiB'")
		MustExec(t, se, "UPDATE mysql.global_variables SET VARIABLE_VALUE = '16GiB' WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
		_, execErr := exec(se, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
		require.ErrorContains(t, execErr, "embedded resource guard")
		pinnedSpec, pinned = memory.EmbeddedInstanceServerMemoryLimit()
		require.True(t, pinned)
		require.Equal(t, "2GiB", pinnedSpec)
		require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
		cachedVal, err = dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
		require.NoError(t, err)
		require.Equal(t, "2GiB", cachedVal)
	})
}

func TestTiDBOneEmbeddedServerMemoryLimitRebuildErrorPropagationAndPercentShrink(t *testing.T) {
	const gib = uint64(1 << 30)

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()

	var currentTotal atomic.Uint64
	currentTotal.Store(10 * gib)
	setMemTotal := installAtomicMemTotalForTest(t, 10*gib)
	setMemTotal(func() (uint64, error) { return currentTotal.Load(), nil })
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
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
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())

	// 1. Live cgroup shrink between SetExecutor/SetGlobalSysVar validation (4 MemTotal
	// calls total) and RebuildSysVarCacheSync during SET GLOBAL on an unpinned,
	// non-config-inited node must propagate the error, roll back mysql.global_variables
	// to '2GiB', and keep '2GiB' even after headroom returns and the cache reloads.
	ctx := context.Background()
	var calls atomic.Int32
	setMemTotal(func() (uint64, error) {
		// SetExecutor.getVarValue + session.SetGlobalSysVar each validate once
		// (2 RefreshMemTotal calls per Validate = 4 calls before persistence).
		if calls.Add(1) <= 4 {
			return 10 * gib, nil
		}
		return 6 * gib, nil
	})
	_, execErr := exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
	require.ErrorContains(t, execErr, "exceeds 85% limit")
	require.GreaterOrEqual(t, calls.Load(), int32(6))
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
	cachedVal, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "2GiB", cachedVal)
	rows, err := exec(se, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
	require.NoError(t, err)
	chkRows, err := ResultSetToStringSlice(ctx, se, rows)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"2GiB"}}, chkRows)

	// Restoring 10 GiB headroom + cache reload must NOT resurrect the rejected '3GiB'.
	currentTotal.Store(10 * gib)
	setMemTotal(func() (uint64, error) { return currentTotal.Load(), nil })
	dom.NotifyUpdateSysVarCache(true)
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 2*gib, memory.GlobalMemArbitrator().Limit())
	cachedVal, err = dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "2GiB", cachedVal)

	// 1b. When no prior mysql.global_variables row existed, rollback deletes the
	// newly inserted row so later reloads do not observe the rejected value.
	MustExec(t, se, "DELETE FROM mysql.global_variables WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
	calls.Store(0)
	setMemTotal(func() (uint64, error) {
		if calls.Add(1) <= 4 {
			return 10 * gib, nil
		}
		return 6 * gib, nil
	})
	_, execErr = exec(se, "SET GLOBAL tidb_server_memory_limit = '3GiB'")
	require.ErrorContains(t, execErr, "exceeds 85% limit")
	rows, err = exec(se, "SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
	require.NoError(t, err)
	chkRows, err = ResultSetToStringSlice(ctx, se, rows)
	require.NoError(t, err)
	require.Empty(t, chkRows)
	currentTotal.Store(10 * gib)
	setMemTotal(func() (uint64, error) { return currentTotal.Load(), nil })
	MustExec(t, se, "SET GLOBAL tidb_server_memory_limit = '2GiB'")

	// 2. Pinned percentage limit recomputes bytes and arbitrator limit on live cgroup shrink.
	currentTotal.Store(10 * gib)
	setMemTotal(func() (uint64, error) { return currentTotal.Load(), nil })
	MustExec(t, se, "SET INSTANCE tidb_server_memory_limit = '35%'")
	require.Equal(t, "35%", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, (10*gib)*35/100, memory.ServerMemoryLimit.Load())
	require.Equal(t, (10*gib)*35/100, memory.GlobalMemArbitrator().Limit())

	currentTotal.Store(8 * gib)
	dom.NotifyUpdateSysVarCache(true)
	require.Equal(t, "35%", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, (8*gib)*35/100, memory.ServerMemoryLimit.Load())
	require.Equal(t, (8*gib)*35/100, memory.GlobalMemArbitrator().Limit())
}

func TestTiDBOneEmbeddedServerMemoryLimitConcurrentInstancePinVsDefaultAndPeerOvercommit(t *testing.T) {
	const (
		mib = uint64(1 << 20)
		gib = uint64(1 << 30)
	)

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()

	_ = installAtomicMemTotalForTest(t, 10*gib)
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

	sePin, err := createSession(store)
	require.NoError(t, err)
	defer sePin.Close()
	seUnpin, err := createSession(store)
	require.NoError(t, err)
	defer seUnpin.Close()
	sePeer, err := createSession(store)
	require.NoError(t, err)
	defer sePeer.Close()

	// 10 GiB node with 3 GiB embedded TiKV -> max combined = 8.5 GiB.
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)
	MustExec(t, sePin, "SET GLOBAL tidb_mem_arbitrator_mode = 'standard'")
	MustExec(t, sePin, "SET GLOBAL tidb_server_memory_limit = '1536MiB'")

	// 1a. Deterministic interleaving: SET INSTANCE = DEFAULT enters first and pauses
	// inside SetGlobal while SET INSTANCE = '2560MiB' is launched concurrently.
	// Because LockEmbeddedServerMemoryLimitOp serializes both full operations,
	// '2560MiB' waits until DEFAULT finishes and cannot be clobbered afterward.
	MustExec(t, sePin, "SET INSTANCE tidb_server_memory_limit = '2048MiB'")
	inDefaultHook := make(chan struct{})
	releaseDefaultHook := make(chan struct{})
	testDone := make(chan struct{})
	var trapOnce atomic.Bool
	trapOnce.Store(true)
	var (
		releaseDefaultOnce sync.Once
		closeTestDoneOnce  sync.Once
		defaultJoined      atomic.Bool
		pinJoined          atomic.Bool
		pinLaunched        atomic.Bool
	)
	releaseDefault := func() { releaseDefaultOnce.Do(func() { close(releaseDefaultHook) }) }
	closeTestDone := func() { closeTestDoneOnce.Do(func() { close(testDone) }) }
	orderSV := *origSysVar
	orderSV.SetGlobal = func(ctx context.Context, s *variable.SessionVars, val string) error {
		err := origSysVar.SetGlobal(ctx, s, val)
		if err == nil && val == "1536MiB" && trapOnce.CompareAndSwap(true, false) {
			close(inDefaultHook)
			select {
			case <-releaseDefaultHook:
			case <-testDone:
			}
		}
		return err
	}
	variable.RegisterSysVar(&orderSV)

	defaultDone := make(chan error, 1)
	pinDone := make(chan error, 1)
	defer func() {
		closeTestDone()
		releaseDefault()
		variable.RegisterSysVar(origSysVar)
		if !defaultJoined.Load() {
			select {
			case <-defaultDone:
				defaultJoined.Store(true)
			case <-time.After(10 * time.Second):
				t.Error("timed out joining SET INSTANCE DEFAULT worker during cleanup")
			}
		}
		if pinLaunched.Load() && !pinJoined.Load() {
			select {
			case <-pinDone:
				pinJoined.Store(true)
			case <-time.After(10 * time.Second):
				t.Error("timed out joining SET INSTANCE pin worker during cleanup")
			}
		}
	}()
	go func() {
		_, e := exec(seUnpin, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
		defaultDone <- e
	}()
	select {
	case <-inDefaultHook:
	case e := <-defaultDone:
		defaultJoined.Store(true)
		t.Fatalf("SET INSTANCE DEFAULT completed before entering SetGlobal hook: %v", e)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for SET INSTANCE DEFAULT to enter SetGlobal hook")
	}

	pinLaunched.Store(true)
	go func() {
		_, e := exec(sePin, "SET INSTANCE tidb_server_memory_limit = '2560MiB'")
		pinDone <- e
	}()
	select {
	case e := <-pinDone:
		pinJoined.Store(true)
		t.Fatalf("SET INSTANCE completed while DEFAULT still held op lock: %v", e)
	case <-time.After(30 * time.Millisecond):
	}
	releaseDefault()
	var defErr error
	select {
	case defErr = <-defaultDone:
		defaultJoined.Store(true)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for SET INSTANCE DEFAULT worker to finish")
	}
	require.NoError(t, defErr)
	var pinErr error
	select {
	case pinErr = <-pinDone:
		pinJoined.Store(true)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for SET INSTANCE pin worker to finish")
	}
	require.NoError(t, pinErr)
	variable.RegisterSysVar(origSysVar)

	pinnedSpec, pinned := memory.EmbeddedInstanceServerMemoryLimit()
	require.True(t, pinned)
	require.Equal(t, "2560MiB", pinnedSpec)
	require.Equal(t, "2560MiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2560*mib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 2560*mib, memory.GlobalMemArbitrator().Limit())

	// 1b. Concurrent stress: SET INSTANCE = '2560MiB' vs SET INSTANCE = DEFAULT.
	var wg sync.WaitGroup
	start := make(chan struct{})
	stressErrs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for range 20 {
			if _, execErr := exec(sePin, "SET INSTANCE tidb_server_memory_limit = '2560MiB'"); execErr != nil {
				stressErrs[0] = execErr
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for range 20 {
			if _, execErr := exec(seUnpin, "SET INSTANCE tidb_server_memory_limit = DEFAULT"); execErr != nil {
				stressErrs[1] = execErr
				return
			}
		}
	}()
	close(start)
	wg.Wait()
	for _, wErr := range stressErrs {
		require.NoError(t, wErr)
	}

	pinnedSpec, pinned = memory.EmbeddedInstanceServerMemoryLimit()
	if pinned {
		require.Equal(t, "2560MiB", pinnedSpec)
		require.Equal(t, "2560MiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 2560*mib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 2560*mib, memory.GlobalMemArbitrator().Limit())
	} else {
		require.Equal(t, "1536MiB", memory.ServerMemoryLimitOriginText.Load())
		require.Equal(t, 1536*mib, memory.ServerMemoryLimit.Load())
		require.Equal(t, 1536*mib, memory.GlobalMemArbitrator().Limit())
	}
	cachedVal, err := dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, memory.ServerMemoryLimitOriginText.Load(), cachedVal)

	// 2. Peer over-budget mysql.global_variables ('16GiB') arriving right before
	// SET INSTANCE = DEFAULT's RebuildSysVarCacheSync must fail closed and restore
	// the '2560MiB' safety pin instead of discarding memLimitErr.
	MustExec(t, sePin, "SET GLOBAL tidb_server_memory_limit = '1536MiB'")
	MustExec(t, sePin, "SET INSTANCE tidb_server_memory_limit = '2560MiB'")

	var injectPeerWrite atomic.Bool
	injectPeerWrite.Store(true)
	hookSV := *origSysVar
	hookSV.SetGlobal = func(ctx context.Context, s *variable.SessionVars, val string) error {
		err := origSysVar.SetGlobal(ctx, s, val)
		if err == nil && val == "1536MiB" && injectPeerWrite.CompareAndSwap(true, false) {
			// Simulate a larger peer node committing '16GiB' to mysql.global_variables
			// after DEFAULT read '1536MiB' and before RebuildSysVarCacheSync runs.
			MustExec(t, sePeer, "UPDATE mysql.global_variables SET VARIABLE_VALUE = '16GiB' WHERE VARIABLE_NAME = 'tidb_server_memory_limit'")
		}
		return err
	}
	variable.RegisterSysVar(&hookSV)
	defer variable.RegisterSysVar(origSysVar)

	_, execErr := exec(seUnpin, "SET INSTANCE tidb_server_memory_limit = DEFAULT")
	require.ErrorContains(t, execErr, "embedded resource guard")
	variable.RegisterSysVar(origSysVar)

	pinnedSpec, pinned = memory.EmbeddedInstanceServerMemoryLimit()
	require.True(t, pinned)
	require.Equal(t, "2560MiB", pinnedSpec)
	require.Equal(t, "2560MiB", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, 2560*mib, memory.ServerMemoryLimit.Load())
	require.Equal(t, 2560*mib, memory.GlobalMemArbitrator().Limit())
	cachedVal, err = dom.GetGlobalVar(vardef.TiDBServerMemoryLimit)
	require.NoError(t, err)
	require.Equal(t, "2560MiB", cachedVal)
}
