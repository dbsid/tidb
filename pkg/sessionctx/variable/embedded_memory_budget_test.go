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

package variable

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/gctuner"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/stretchr/testify/require"
)

func TestEmbeddedServerMemoryLimitBudgetGuard(t *testing.T) {
	const gib = uint64(1 << 30)

	origMemTotal := memory.MemTotal
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	t.Cleanup(func() {
		memory.CleanupGlobalMemArbitratorForTest()
		memory.ClearEmbeddedMemoryBudget()
		memory.MemTotal = origMemTotal
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	memory.MemTotal = func() (uint64, error) { return 8 * gib, nil }
	sv := GetSysVar(vardef.TiDBServerMemoryLimit)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	ctx := context.Background()

	// Activate embedded engine budget: 8 GiB node, 3 GiB TiKV budget -> max combined 6.8 GiB.
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)

	// 1. Valid 3GiB passes both Validate and SetGlobalFromHook.
	val, err := sv.Validate(vars, "3GiB", vardef.ScopeGlobal)
	require.NoError(t, err)
	require.Equal(t, "3GiB", val)
	require.NoError(t, sv.SetGlobalFromHook(ctx, vars, val, false))
	require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())

	// 2. Overcommitted 5GiB, 64% (~5.12GiB), and 0 (disabled) are rejected in both
	// GLOBAL and INSTANCE scopes without mutating prior 3GiB state.
	for _, scope := range []vardef.ScopeFlag{vardef.ScopeGlobal, vardef.ScopeInstance} {
		for _, bad := range []string{"5GiB", "64%", "0"} {
			_, err = sv.Validate(vars, bad, scope)
			require.ErrorContains(t, err, "embedded resource guard", "scope=%v val=%s", scope, bad)
			require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
			require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())
		}
	}

	// Direct SetGlobalFromHook (e.g. sysvar cache rebuild from mixed-spec global table)
	// also rejects overcommitted values without mutating local limit.
	err = sv.SetGlobalFromHook(ctx, vars, "16GiB", false)
	require.ErrorContains(t, err, "exceeds 85% limit")
	require.Equal(t, 3*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "3GiB", memory.ServerMemoryLimitOriginText.Load())

	// 3. Percentage within budget (35% of 8GiB = 2.8GiB; 2.8 + 3.0 = 5.8 <= 6.8GiB) succeeds.
	val, err = sv.Validate(vars, "35%", vardef.ScopeInstance)
	require.NoError(t, err)
	require.Equal(t, "35%", val)
	require.NoError(t, sv.SetGlobalFromHook(ctx, vars, val, false))
	require.Equal(t, (8*gib)*35/100, memory.ServerMemoryLimit.Load())
	require.Equal(t, "35%", memory.ServerMemoryLimitOriginText.Load())
}

func TestEmbeddedServerMemoryLimitSetGlobalPreservesInstancePin(t *testing.T) {
	const (
		mib = uint64(1 << 20)
		gib = uint64(1 << 30)
	)

	origMemTotal := memory.MemTotal
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	t.Cleanup(func() {
		memory.CleanupGlobalMemArbitratorForTest()
		memory.ClearEmbeddedMemoryBudget()
		memory.MemTotal = origMemTotal
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	// 10 GiB node with 3 GiB embedded TiKV -> max combined = 8.5 GiB.
	memory.MemTotal = func() (uint64, error) { return 10 * gib, nil }
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)

	sv := GetSysVar(vardef.TiDBServerMemoryLimit)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	ctx := context.Background()

	require.NoError(t, sv.SetGlobal(ctx, vars, "4GiB"))
	require.Equal(t, 4*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "4GiB", memory.ServerMemoryLimitOriginText.Load())

	// Snapshot SysVarCacheValues before SET INSTANCE pins 2GiB.
	_, staleGlobal := SysVarCacheValues(map[string]string{vardef.TiDBServerMemoryLimit: "4GiB"})
	require.Equal(t, "4GiB", staleGlobal[vardef.TiDBServerMemoryLimit])

	// Apply SET INSTANCE = 2GiB under the publication lock.
	func() {
		memory.LockEmbeddedServerMemoryLimitPublish()
		defer memory.UnlockEmbeddedServerMemoryLimitPublish()
		require.NoError(t, sv.SetGlobalFromHook(memory.WithEmbeddedInstanceLimitApply(ctx), vars, "2GiB", false))
		memory.PinEmbeddedInstanceServerMemoryLimit("2GiB")
	}()
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())

	// A late sysvar cache rebuild delivering the pre-pin "4GiB" snapshot must not clobber "2GiB".
	require.NoError(t, sv.SetGlobal(ctx, vars, staleGlobal[vardef.TiDBServerMemoryLimit]))
	require.Equal(t, 2*gib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "2GiB", memory.ServerMemoryLimitOriginText.Load())

	// If the pinned spec differs from OriginText, SetGlobal applies the pinned spec rather than the stale input.
	memory.PinEmbeddedInstanceServerMemoryLimit("2560MiB")
	require.NoError(t, sv.SetGlobal(ctx, vars, "4GiB"))
	require.Equal(t, 2560*mib, memory.ServerMemoryLimit.Load())
	require.Equal(t, "2560MiB", memory.ServerMemoryLimitOriginText.Load())
}

func TestEmbeddedServerMemoryLimitPinnedPercentageRecomputesOnCgroupShrink(t *testing.T) {
	const gib = uint64(1 << 30)

	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	defer memory.CleanupGlobalMemArbitratorForTest()

	origMemTotal := memory.MemTotal
	origLimit := memory.ServerMemoryLimit.Load()
	origText := memory.ServerMemoryLimitOriginText.Load()
	t.Cleanup(func() {
		memory.ClearEmbeddedMemoryBudget()
		memory.MemTotal = origMemTotal
		memory.ServerMemoryLimit.Store(origLimit)
		memory.ServerMemoryLimitOriginText.Store(origText)
		gctuner.GlobalMemoryLimitTuner.UpdateMemoryLimit()
	})

	// 10 GiB container + 3 GiB TiKV (max combined = 8.5 GiB).
	currentTotal := 10 * gib
	memory.MemTotal = func() (uint64, error) { return currentTotal, nil }
	memory.RegisterEmbeddedMemoryBudget(3*gib, false)

	sv := GetSysVar(vardef.TiDBServerMemoryLimit)
	require.NotNil(t, sv)
	vars := NewSessionVars(nil)
	ctx := context.Background()

	require.NoError(t, GetSysVar(vardef.TiDBMemArbitratorMode).SetGlobal(ctx, vars, "standard"))

	// Pin 35% of 10 GiB = 3.5 GiB.
	func() {
		memory.LockEmbeddedServerMemoryLimitPublish()
		defer memory.UnlockEmbeddedServerMemoryLimitPublish()
		require.NoError(t, sv.SetGlobalFromHook(memory.WithEmbeddedInstanceLimitApply(ctx), vars, "35%", false))
		memory.PinEmbeddedInstanceServerMemoryLimit("35%")
	}()
	require.Equal(t, "35%", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, (10*gib)*35/100, memory.ServerMemoryLimit.Load())
	require.Equal(t, (10*gib)*35/100, memory.GlobalMemArbitrator().Limit())

	// Live cgroup shrink to 8 GiB: sysvar cache reload delivering any stale global
	// spec must NOT short-circuit the "%" pin and must recompute 35% of 8 GiB = 2.8 GiB.
	currentTotal = 8 * gib
	require.NoError(t, sv.SetGlobal(ctx, vars, "4GiB"))
	require.Equal(t, "35%", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, (8*gib)*35/100, memory.ServerMemoryLimit.Load())
	require.Equal(t, (8*gib)*35/100, memory.GlobalMemArbitrator().Limit())

	// Live cgroup shrink to 4 GiB (max combined = 3.4 GiB): even the 512 MiB TiDB floor
	// plus 3 GiB TiKV exceeds 85%, so reload returns the budget error and clamps the
	// effective runtime limit down to the 512 MiB emergency floor until headroom recovers.
	currentTotal = 4 * gib
	err := sv.SetGlobal(ctx, vars, "4GiB")
	require.ErrorContains(t, err, "exceeds 85% limit")
	require.Equal(t, "536870912", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, memory.EmbeddedMinTiDBMemoryBytes, memory.ServerMemoryLimit.Load())
	require.Equal(t, memory.EmbeddedMinTiDBMemoryBytes, memory.GlobalMemArbitrator().Limit())

	// Capacity recovery back to 8 GiB restores the 35% pin automatically.
	currentTotal = 8 * gib
	require.NoError(t, sv.SetGlobal(ctx, vars, "4GiB"))
	require.Equal(t, "35%", memory.ServerMemoryLimitOriginText.Load())
	require.Equal(t, (8*gib)*35/100, memory.ServerMemoryLimit.Load())
	require.Equal(t, (8*gib)*35/100, memory.GlobalMemArbitrator().Limit())
}
