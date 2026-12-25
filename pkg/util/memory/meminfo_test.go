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

package memory

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/shirou/gopsutil/v3/mem"
	"github.com/stretchr/testify/require"
)

func saveMemoryHooks(t *testing.T) {
	t.Helper()
	origClock := memClockNow
	origReadVM := readVirtualMemory
	origInContainer := detectInContainer
	origReadCgLimit := readCgroupLimit
	origReadCgUsage := readCgroupUsage
	origRegisterCap := registerSysMemCap
	origMemTotal := MemTotal
	origMemUsed := MemUsed
	t.Cleanup(func() {
		ClearEmbeddedMemoryBudget()
		memClockNow = origClock
		readVirtualMemory = origReadVM
		detectInContainer = origInContainer
		readCgroupLimit = origReadCgLimit
		readCgroupUsage = origReadCgUsage
		registerSysMemCap = origRegisterCap
		MemTotal = origMemTotal
		MemUsed = origMemUsed
		resetMemoryCaches()
	})
}

func TestMemoryHookCacheIsolationAndExpiry(t *testing.T) {
	const gib = uint64(1 << 30)

	for _, inContainer := range []bool{false, true} {
		t.Run(fmt.Sprintf("InContainer=%t_systemd_cgroup_8GiB_on_64GiB_host", inContainer), func(t *testing.T) {
			saveMemoryHooks(t)

			fakeNow := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)
			hostTotal := 64 * gib
			hostUsed := 3 * gib
			cgLimit := 8 * gib
			cgUsed := 1 * gib
			var registeredCapFn func() (uint64, error)

			memClockNow = func() time.Time { return fakeNow }
			readVirtualMemory = func() (*mem.VirtualMemoryStat, error) {
				return &mem.VirtualMemoryStat{Total: hostTotal, Used: hostUsed}, nil
			}
			detectInContainer = func() bool { return inContainer }
			readCgroupLimit = func() (uint64, error) { return cgLimit, nil }
			readCgroupUsage = func() (uint64, error) { return cgUsed, nil }
			registerSysMemCap = func(fn func() (uint64, error)) { registeredCapFn = fn }
			resetMemoryCaches()

			// Simulate package init() having populated the physical cache before InitMemoryHook()
			// on systemd bare-metal / VM environments (InContainer == false).
			if !inContainer {
				MemTotal = MemTotalNormal
				MemUsed = MemUsedNormal
				preTotal, err := MemTotal()
				require.NoError(t, err)
				require.Equal(t, 64*gib, preTotal)
				preUsed, err := MemUsed()
				require.NoError(t, err)
				require.Equal(t, 3*gib, preUsed)
			}

			require.NoError(t, InitMemoryHook())
			require.NotNil(t, registeredCapFn)

			// 1. Immediate preflight read must observe 8 GiB cgroup limit, never 64 GiB host RAM.
			first, err := MemTotal()
			require.NoError(t, err)
			require.Equal(t, 8*gib, first)

			usedFirst, err := MemUsed()
			require.NoError(t, err)
			require.Equal(t, 1*gib, usedFirst)

			regCap, err := registeredCapFn()
			require.NoError(t, err)
			require.Equal(t, 8*gib, regCap)

			// Under 8 GiB effective RAM + 3 GiB embedded TiKV, 5 GiB TiDB overcommits (100% > 85%)
			// immediately at preflight, while 3 GiB TiDB passes (75% <= 85%).
			RegisterEmbeddedMemoryBudget(3*gib, false)
			require.ErrorContains(t, ValidateEmbeddedServerMemoryLimit(5*gib), "exceeds 85% limit")
			require.NoError(t, ValidateEmbeddedServerMemoryLimit(3*gib))

			// 2. Repeated read within 60s hits cgroup cache cleanly; physical reader remains isolated.
			second, err := MemTotal()
			require.NoError(t, err)
			require.Equal(t, 8*gib, second)

			physTotal, err := MemTotalNormal()
			require.NoError(t, err)
			require.Equal(t, 64*gib, physTotal)
			afterPhysCall, err := MemTotal()
			require.NoError(t, err)
			require.Equal(t, 8*gib, afterPhysCall)

			// 3. Post-61s cache expiry refreshes from cgroup reader (and picks up dynamic cgroup updates).
			cgLimit = 6 * gib
			cgUsed = 2 * gib
			fakeNow = fakeNow.Add(61 * time.Second)
			afterExpiry, err := MemTotal()
			require.NoError(t, err)
			require.Equal(t, 6*gib, afterExpiry)
			usedAfterExpiry, err := MemUsed()
			require.NoError(t, err)
			require.Equal(t, 2*gib, usedAfterExpiry)
		})
	}

	t.Run("bare_metal_without_cgroup_cap_uses_physical_memory", func(t *testing.T) {
		saveMemoryHooks(t)

		fakeNow := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
		memClockNow = func() time.Time { return fakeNow }
		readVirtualMemory = func() (*mem.VirtualMemoryStat, error) {
			return &mem.VirtualMemoryStat{Total: 64 * gib, Used: 12 * gib}, nil
		}
		detectInContainer = func() bool { return false }
		readCgroupLimit = func() (uint64, error) { return math.MaxUint64, nil }
		readCgroupUsage = func() (uint64, error) { return 1 * gib, nil }
		registerSysMemCap = func(func() (uint64, error)) {}
		resetMemoryCaches()

		require.NoError(t, InitMemoryHook())
		total, err := MemTotal()
		require.NoError(t, err)
		require.Equal(t, 64*gib, total)
		used, err := MemUsed()
		require.NoError(t, err)
		require.Equal(t, 12*gib, used)
	})
}

func TestValidateEmbeddedServerMemoryLimit(t *testing.T) {
	saveMemoryHooks(t)

	const (
		mib = uint64(1 << 20)
		gib = uint64(1 << 30)
	)
	MemTotal = func() (uint64, error) { return 8 * gib, nil }

	// Standalone TiDB (no embedded engine registered) is completely unrestricted.
	ClearEmbeddedMemoryBudget()
	require.NoError(t, ValidateEmbeddedServerMemoryLimit(0))
	require.NoError(t, ValidateEmbeddedServerMemoryLimit(6*gib))

	// Active embedded TiKV with 3 GiB budget under 8 GiB effective RAM (85% = 6.8 GiB).
	RegisterEmbeddedMemoryBudget(3*gib, false)
	require.ErrorContains(t, ValidateEmbeddedServerMemoryLimit(0), "cannot be disabled (0)")
	require.ErrorContains(t, ValidateEmbeddedServerMemoryLimit(5*gib), "exceeds 85% limit")
	require.NoError(t, ValidateEmbeddedServerMemoryLimit(3*gib))
	require.NoError(t, ValidateEmbeddedServerMemoryLimit(2560*mib))

	// Sub-512MiB values are clamped to 512MiB before combined budget check.
	RegisterEmbeddedMemoryBudget(6500*mib, false) // 6500 MiB + 512 MiB = 7012 MiB > floor(0.85 * 8192 MiB) = 6963.2 MiB
	require.ErrorContains(t, ValidateEmbeddedServerMemoryLimit(128*mib), "exceeds 85% limit")

	// Explicit AllowOvercommit relaxes only the memory check.
	RegisterEmbeddedMemoryBudget(3*gib, true)
	require.NoError(t, ValidateEmbeddedServerMemoryLimit(5*gib))
}

func TestValidateEmbeddedServerMemoryLimitSeesLiveLimitReduction(t *testing.T) {
	const gib = uint64(1 << 30)
	saveMemoryHooks(t)

	fakeNow := time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC)
	cgLimit := 16 * gib
	memClockNow = func() time.Time { return fakeNow }
	readVirtualMemory = func() (*mem.VirtualMemoryStat, error) {
		return &mem.VirtualMemoryStat{Total: 64 * gib, Used: 3 * gib}, nil
	}
	detectInContainer = func() bool { return true }
	readCgroupLimit = func() (uint64, error) { return cgLimit, nil }
	readCgroupUsage = func() (uint64, error) { return gib, nil }
	registerSysMemCap = func(func() (uint64, error)) {}
	resetMemoryCaches()
	require.NoError(t, InitMemoryHook())
	RegisterEmbeddedMemoryBudget(3*gib, false)

	total, err := MemTotal()
	require.NoError(t, err)
	require.Equal(t, 16*gib, total)
	require.NoError(t, ValidateEmbeddedServerMemoryLimit(5*gib))

	// The cgroup limit drops to 8 GiB within the 60 s cache window: 5 + 3 GiB
	// must be rejected against floor(0.85 * 8 GiB) at once.
	cgLimit = 8 * gib
	require.ErrorContains(t, ValidateEmbeddedServerMemoryLimit(5*gib), "exceeds 85% limit")
	require.NoError(t, ValidateEmbeddedServerMemoryLimit(3*gib))
	// The refresh also updates the cache that percentage parsing reads.
	total, err = MemTotal()
	require.NoError(t, err)
	require.Equal(t, 8*gib, total)
}

func TestEmbeddedInstancePinUnpinAndDefaultUnpinContext(t *testing.T) {
	t.Cleanup(ClearEmbeddedMemoryBudget)

	RegisterEmbeddedMemoryBudget(3<<30, false)
	PinEmbeddedInstanceServerMemoryLimit("2GiB")
	spec, pinned := EmbeddedInstanceServerMemoryLimit()
	require.True(t, pinned)
	require.Equal(t, "2GiB", spec)

	UnpinEmbeddedInstanceServerMemoryLimit()
	spec, pinned = EmbeddedInstanceServerMemoryLimit()
	require.False(t, pinned)
	require.Empty(t, spec)

	require.False(t, IsEmbeddedInstanceDefaultUnpin(context.Background()))
	require.True(t, IsEmbeddedInstanceDefaultUnpin(WithEmbeddedInstanceDefaultUnpin(context.Background())))
	require.True(t, IsEmbeddedInstanceDefaultUnpin(WithEmbeddedInstanceDefaultUnpin(nil)))
}

func TestEmbeddedMemoryLimitPersistStateEncodingAndCapacity(t *testing.T) {
	// 1. Monotonic publish sequence counter.
	s0 := CurrentEmbeddedServerMemoryLimitPublishSeq()
	s1 := NextEmbeddedServerMemoryLimitPublishSeq()
	s2 := NextEmbeddedServerMemoryLimitPublishSeq()
	require.Greater(t, s1, s0)
	require.Greater(t, s2, s1)
	require.Equal(t, s2, CurrentEmbeddedServerMemoryLimitPublishSeq())

	// 2. Compact base64 encoding omits ActiveKey when equal to OrigKey and round-trips losslessly.
	key75 := make([]byte, 75)
	for i := range key75 {
		key75[i] = byte(i + 1)
	}
	key75Hex := hex.EncodeToString(key75)
	stateClustered3 := EmbeddedMemoryLimitPersistState{
		StateSeq:    42,
		AcceptedHad: true,
		AcceptedVal: "2GiB",
		AcceptedTS:  456789012345678901,
		Pending: []PendingEmbeddedMemoryLimitEntry{
			{OrigKeyHex: key75Hex, ActiveKeyHex: key75Hex, Val: "2560MiB"},
			{OrigKeyHex: key75Hex, ActiveKeyHex: key75Hex, Val: "3GiB"},
			{OrigKeyHex: key75Hex, ActiveKeyHex: key75Hex, Val: "4GiB"},
		},
	}
	encoded, err := EncodeEmbeddedMemoryLimitPersistState(stateClustered3)
	require.NoError(t, err)
	require.LessOrEqual(t, utf8.RuneCountInString(encoded), MaxEmbeddedMemoryLimitStateChars)
	require.NotContains(t, encoded, `"a":`, "equal ActiveKey must be omitted from compact JSON")
	require.NoError(t, ValidateEmbeddedMemoryLimitPersistStateCapacity(stateClustered3))

	decoded, err := DecodeEmbeddedMemoryLimitPersistState(encoded)
	require.NoError(t, err)
	require.Equal(t, stateClustered3, decoded)

	// 3. Distinct OrigKey vs ActiveKey (non-clustered restored predecessor) preserves both keys.
	key19A := hex.EncodeToString([]byte("0123456789abcdef012"))
	key19B := hex.EncodeToString([]byte("fedcba9876543210987"))
	stateDiff := EmbeddedMemoryLimitPersistState{
		StateSeq:    7,
		AcceptedHad: true,
		AcceptedVal: "2GiB",
		Pending: []PendingEmbeddedMemoryLimitEntry{
			{
				OrigKeyHex:     key19A,
				OrigCommitTS:   100,
				ActiveKeyHex:   key19B,
				ActiveCommitTS: 200,
				Restored:       true,
				Val:            "3GiB",
				Rejected:       true,
			},
		},
	}
	encodedDiff, err := EncodeEmbeddedMemoryLimitPersistState(stateDiff)
	require.NoError(t, err)
	require.Contains(t, encodedDiff, `"a":`)
	decodedDiff, err := DecodeEmbeddedMemoryLimitPersistState(encodedDiff)
	require.NoError(t, err)
	require.Equal(t, stateDiff, decodedDiff)

	// 4. Backwards-compatible decoding of legacy hex format ("ok"/"ak").
	legacyJSON := fmt.Sprintf(`{"seq":3,"ah":true,"av":"2GiB","pd":[{"ok":"%s","ak":"%s","ot":11,"at":22,"rb":true,"v":"3GiB"}]}`, key19A, key19B)
	legacyDecoded, err := DecodeEmbeddedMemoryLimitPersistState(legacyJSON)
	require.NoError(t, err)
	require.Len(t, legacyDecoded.Pending, 1)
	require.Equal(t, key19A, legacyDecoded.Pending[0].OrigKeyHex)
	require.Equal(t, key19B, legacyDecoded.Pending[0].ActiveKeyHex)
	require.Equal(t, uint64(11), legacyDecoded.Pending[0].OrigCommitTS)
	require.Equal(t, uint64(22), legacyDecoded.Pending[0].ActiveCommitTS)
	require.True(t, legacyDecoded.Pending[0].Restored)

	// 5. Capacity validation rejects overflow BEFORE write and preserves headroom for worst-case expansion.
	overflowClustered := stateClustered3
	overflowClustered.Pending = append(
		overflowClustered.Pending,
		PendingEmbeddedMemoryLimitEntry{OrigKeyHex: key75Hex, ActiveKeyHex: key75Hex, Val: "5GiB"},
		PendingEmbeddedMemoryLimitEntry{OrigKeyHex: key75Hex, ActiveKeyHex: key75Hex, Val: "6GiB"},
	)
	err = ValidateEmbeddedMemoryLimitPersistStateCapacity(overflowClustered)
	require.ErrorContains(t, err, "embedded memory limit pending state capacity exceeded")

	// 6. Corrupt JSON error remains fail-closed and includes actionable recovery hint.
	_, err = DecodeEmbeddedMemoryLimitPersistState("{truncated")
	require.ErrorContains(t, err, "corrupt tidb_one_server_memory_limit_state state in mysql.tidb")
	require.ErrorContains(t, err, "delete mysql.tidb row tidb_one_server_memory_limit_state")

	// 7. EncodeEmbeddedMemoryLimitPersistState strictly blocks any payload > 1024 chars.
	hugeVal := strings.Repeat("x", MaxEmbeddedMemoryLimitStateChars)
	_, err = EncodeEmbeddedMemoryLimitPersistState(EmbeddedMemoryLimitPersistState{
		AcceptedHad: true,
		AcceptedVal: hugeVal,
	})
	require.ErrorContains(t, err, "embedded memory limit pending state capacity exceeded")

	// 8. Red-Team G1 headroom regression: HTML-escaped AcceptedVal (13 raw bytes -> 78 JSON
	// payload bytes via \u003c) MUST NOT be shrunk by a longer raw ASCII Pending[i].Val
	// ("10000000000000", 14 raw bytes -> 14 JSON payload bytes).
	nonClustered6 := make([]PendingEmbeddedMemoryLimitEntry, 6)
	for i := range nonClustered6 {
		k := fmt.Sprintf("0123456789abcdef0%02d", i)
		keyHex := hex.EncodeToString([]byte(k))
		val := "2GiB"
		if i == 5 {
			val = "10000000000000"
		}
		nonClustered6[i] = PendingEmbeddedMemoryLimitEntry{
			OrigKeyHex:   keyHex,
			ActiveKeyHex: keyHex,
			Val:          val,
		}
	}
	htmlEscapedState := EmbeddedMemoryLimitPersistState{
		StateSeq:    1,
		AcceptedHad: true,
		AcceptedVal: strings.Repeat("<", 13),
		AcceptedTS:  100,
		Pending:     nonClustered6,
	}
	// Immediate encoding fits (<1024), but post-write hydration + markRejected overflows 1024.
	_, err = EncodeEmbeddedMemoryLimitPersistState(htmlEscapedState)
	require.NoError(t, err)
	postHydrateOverflow := htmlEscapedState
	postHydrateOverflow.StateSeq = math.MaxUint64
	postHydrateOverflow.AcceptedTS = math.MaxUint64
	postHydrateOverflow.Pending = make([]PendingEmbeddedMemoryLimitEntry, len(nonClustered6))
	for i, p := range nonClustered6 {
		p.OrigCommitTS = math.MaxUint64
		p.ActiveCommitTS = math.MaxUint64
		p.Restored = true
		p.Rejected = true
		if i < len(nonClustered6)-1 {
			p.ActiveKeyHex = nonClustered6[i+1].OrigKeyHex
		}
		postHydrateOverflow.Pending[i] = p
	}
	_, err = EncodeEmbeddedMemoryLimitPersistState(postHydrateOverflow)
	require.ErrorContains(t, err, "embedded memory limit pending state capacity exceeded")
	// ValidateEmbeddedMemoryLimitPersistStateCapacity must reject upfront before commit.
	err = ValidateEmbeddedMemoryLimitPersistStateCapacity(htmlEscapedState)
	require.ErrorContains(t, err, "embedded memory limit pending state capacity exceeded")

	// Mirror case: HTML-escaped Pending[i].Val with shorter ASCII AcceptedVal also budgets
	// the larger JSON-encoded length.
	mirrorPending := append([]PendingEmbeddedMemoryLimitEntry(nil), nonClustered6...)
	mirrorPending[5].Val = strings.Repeat("&", 13)
	mirrorState := EmbeddedMemoryLimitPersistState{
		StateSeq:    1,
		AcceptedHad: true,
		AcceptedVal: "10000000000000",
		AcceptedTS:  100,
		Pending:     mirrorPending,
	}
	err = ValidateEmbeddedMemoryLimitPersistStateCapacity(mirrorState)
	require.ErrorContains(t, err, "embedded memory limit pending state capacity exceeded")

	// 9. Red-Team G1 AcceptedHad=false 1-byte boundary ("ah":false is 1 byte longer than "ah":true):
	// construct exact 1024-byte and 1025-byte worst-case states with AcceptedHad=false.
	probeState := EmbeddedMemoryLimitPersistState{
		StateSeq:    math.MaxUint64,
		AcceptedHad: false,
		AcceptedVal: "x",
		AcceptedTS:  math.MaxUint64,
		Pending: []PendingEmbeddedMemoryLimitEntry{
			{
				OrigKeyHex:     key19A,
				OrigCommitTS:   math.MaxUint64,
				ActiveKeyHex:   key19A,
				ActiveCommitTS: math.MaxUint64,
				Restored:       true,
				Val:            "2GiB",
				Rejected:       true,
			},
		},
	}
	probeEnc, err := EncodeEmbeddedMemoryLimitPersistState(probeState)
	require.NoError(t, err)
	padFor1024 := MaxEmbeddedMemoryLimitStateChars - len(probeEnc)
	require.Positive(t, padFor1024)

	exact1024 := EmbeddedMemoryLimitPersistState{
		StateSeq:    1,
		AcceptedHad: false,
		AcceptedVal: strings.Repeat("x", 1+padFor1024),
		AcceptedTS:  1,
		Pending: []PendingEmbeddedMemoryLimitEntry{
			{OrigKeyHex: key19A, ActiveKeyHex: key19A, Val: "2GiB"},
		},
	}
	require.NoError(t, ValidateEmbeddedMemoryLimitPersistStateCapacity(exact1024))
	exact1024Worst := probeState
	exact1024Worst.AcceptedVal = exact1024.AcceptedVal
	exact1024Enc, err := EncodeEmbeddedMemoryLimitPersistState(exact1024Worst)
	require.NoError(t, err)
	require.Equal(t, MaxEmbeddedMemoryLimitStateChars, len(exact1024Enc))

	overflow1025 := exact1024
	overflow1025.AcceptedVal = strings.Repeat("x", 2+padFor1024)
	// With "ah":true this would have been 1024 bytes, but with "ah":false it is 1025 bytes -> MUST reject!
	err = ValidateEmbeddedMemoryLimitPersistStateCapacity(overflow1025)
	require.ErrorContains(t, err, "embedded memory limit pending state capacity exceeded")
	require.ErrorContains(t, err, "TTL")
	require.ErrorContains(t, err, EmbeddedMemoryLimitStateKey)

	// 10. H3/H6/I6/I9 helpers: canonical comment, TTL override (immediately deferred),
	// 3-state local pending writer liveness, and closed-entry reconciliation.
	require.Equal(t, "tidb_one_mem_limit_state:seq=9", FormatEmbeddedMemoryLimitStateComment(9))
	require.Equal(t, DefaultEmbeddedMemoryLimitPendingTTL, EmbeddedMemoryLimitPendingTTL())
	func() {
		restoreTTL := SetEmbeddedMemoryLimitPendingTTLForTest(50 * time.Millisecond)
		defer restoreTTL()
		require.Equal(t, 50*time.Millisecond, EmbeddedMemoryLimitPendingTTL())
	}()
	require.Equal(t, DefaultEmbeddedMemoryLimitPendingTTL, EmbeddedMemoryLimitPendingTTL())

	t.Cleanup(func() {
		UnregisterLocalEmbeddedPendingWriter(12345)
		UnregisterLocalEmbeddedPendingWriter(20001)
		UnregisterLocalEmbeddedPendingWriter(20002)
		UnregisterLocalEmbeddedPendingWriter(20003)
		UnregisterLocalEmbeddedPendingWriter(20004)
	})
	closedFlag := new(atomic.Bool)
	require.Equal(t, LocalPendingWriterUnknown, GetLocalEmbeddedPendingWriterStatus(12345))
	require.Equal(t, LocalPendingWriterUnknown, GetLocalEmbeddedPendingWriterStatus(0))
	RegisterLocalEmbeddedPendingWriter(12345, closedFlag)
	require.Equal(t, LocalPendingWriterAlive, GetLocalEmbeddedPendingWriterStatus(12345))
	require.False(t, IsLocalEmbeddedPendingWriterAbandoned(12345))
	require.False(t, IsLocalEmbeddedPendingWriterAbandoned(99999))
	closedFlag.Store(true)
	require.Equal(t, LocalPendingWriterClosed, GetLocalEmbeddedPendingWriterStatus(12345))
	require.True(t, IsLocalEmbeddedPendingWriterAbandoned(12345))
	UnregisterLocalEmbeddedPendingWriter(12345)
	require.Equal(t, LocalPendingWriterUnknown, GetLocalEmbeddedPendingWriterStatus(12345))
	require.False(t, IsLocalEmbeddedPendingWriterAbandoned(12345))

	// ReconcileLocalEmbeddedPendingWriters removes only closed entries <= snapshotTS
	// absent from activePendingOrigCommitTS, preserving live, still-pending, and newer entries.
	closedOldAbsent := new(atomic.Bool)
	closedOldAbsent.Store(true)
	closedOldStillActive := new(atomic.Bool)
	closedOldStillActive.Store(true)
	closedNewerThanSnap := new(atomic.Bool)
	closedNewerThanSnap.Store(true)
	liveOldAbsent := new(atomic.Bool)

	RegisterLocalEmbeddedPendingWriter(20001, closedOldAbsent)
	RegisterLocalEmbeddedPendingWriter(20002, closedOldStillActive)
	RegisterLocalEmbeddedPendingWriter(20003, closedNewerThanSnap)
	RegisterLocalEmbeddedPendingWriter(20004, liveOldAbsent)

	// Zero snapshotTS is a no-op.
	ReconcileLocalEmbeddedPendingWriters(0, nil)
	require.Equal(t, LocalPendingWriterClosed, GetLocalEmbeddedPendingWriterStatus(20001))

	ReconcileLocalEmbeddedPendingWriters(20002, []uint64{20002})
	require.Equal(t, LocalPendingWriterUnknown, GetLocalEmbeddedPendingWriterStatus(20001), "closed entry <= snapshotTS absent from active set must be pruned")
	require.Equal(t, LocalPendingWriterClosed, GetLocalEmbeddedPendingWriterStatus(20002), "closed entry still in active pending set must be kept")
	require.Equal(t, LocalPendingWriterClosed, GetLocalEmbeddedPendingWriterStatus(20003), "closed entry > snapshotTS must be kept")
	require.Equal(t, LocalPendingWriterAlive, GetLocalEmbeddedPendingWriterStatus(20004), "live local writer must never be pruned by reconciliation")

	ReconcileLocalEmbeddedPendingWriters(20005, nil)
	require.Equal(t, LocalPendingWriterUnknown, GetLocalEmbeddedPendingWriterStatus(20002))
	require.Equal(t, LocalPendingWriterUnknown, GetLocalEmbeddedPendingWriterStatus(20003))
	require.Equal(t, LocalPendingWriterAlive, GetLocalEmbeddedPendingWriterStatus(20004))
}
