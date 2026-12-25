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

package main

import (
	"context"
	"errors"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/stretchr/testify/require"
	"github.com/tikv/pd/client/opt"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestEmbeddedShutdownBudgetResolutionAndPolicy(t *testing.T) {
	require.Equal(t, 45*time.Second, resolveEmbeddedShutdownBudget(defaultEmbeddedShutdownBudget, false, ""))
	require.Equal(t, 18*time.Second, resolveEmbeddedShutdownBudget(defaultEmbeddedShutdownBudget, false, "18s"))
	require.Equal(t, 25*time.Second, resolveEmbeddedShutdownBudget(defaultEmbeddedShutdownBudget, false, "25"))
	require.Equal(t, 30*time.Second, resolveEmbeddedShutdownBudget(30*time.Second, true, "18s"))
	require.Equal(t, 45*time.Second, resolveEmbeddedShutdownBudget(defaultEmbeddedShutdownBudget, false, "invalid"))

	// Default 45s policy: fits 120s Pod grace alongside <= 65s preStop, reserves
	// 10s KV floor, and bounds no-quorum domain timeout (5s) + KV stop (10s) = 15s < 20s.
	pol := buildEmbeddedShutdownPolicy(defaultEmbeddedShutdownBudget, time.Minute, 15*time.Second)
	require.Equal(t, 45*time.Second, pol.TotalBudget)
	require.Equal(t, 3*time.Second, pol.HTTPCloseMax)
	require.Equal(t, 5*time.Second, pol.DomainCloseMax)
	require.Equal(t, 10*time.Second, pol.KVReservedFloor)
	require.Equal(t, 10*time.Second, pol.NoQuorumKVMax)
	require.Less(t, pol.DomainCloseMax+pol.NoQuorumKVMax, 20*time.Second)

	// Tight --tikv.stop-timeout caps both KVReservedFloor and NoQuorumKVMax.
	tightPol := buildEmbeddedShutdownPolicy(defaultEmbeddedShutdownBudget, 7*time.Second, 15*time.Second)
	require.Equal(t, 7*time.Second, tightPol.KVReservedFloor)
	require.Equal(t, 7*time.Second, tightPol.NoQuorumKVMax)

	// Production KV stop hard cap adds +500ms fence headroom over kvBudget,
	// and always guarantees at least 250ms headroom even for small budgets.
	require.Equal(t, 10*time.Second+500*time.Millisecond, embeddedKVStopHardCap(10*time.Second))
	require.Equal(t, 250*time.Millisecond, embeddedKVStopFenceGrace(100*time.Millisecond))
	require.Equal(t, 350*time.Millisecond, embeddedKVStopHardCap(100*time.Millisecond))
	require.Equal(t, 300*time.Millisecond, embeddedKVStopFenceGrace(600*time.Millisecond))
	require.Equal(t, 900*time.Millisecond, embeddedKVStopHardCap(600*time.Millisecond))
}

func TestEmbeddedShutdownCleanPhasesAndLogging(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	pol := buildEmbeddedShutdownPolicy(600*time.Millisecond, time.Second, 100*time.Millisecond)
	var order []string
	var gotDrainWait, gotCancelWait time.Duration
	var gotKVGraceful bool
	var gotKVBudget time.Duration
	var gotAllowDirUnlock bool

	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error {
			order = append(order, shutdownPhaseHTTPAndListeners)
			return nil
		},
		DrainSQLClients: func(drainWait, cancelWait time.Duration) error {
			order = append(order, shutdownPhaseSQLClientDrain)
			gotDrainWait = drainWait
			gotCancelWait = cancelWait
			return nil
		},
		CloseDomainAndStorage: func() error {
			order = append(order, shutdownPhaseDomainAndStorageClose)
			return nil
		},
		PostDomainLocalClean: func(allowDirUnlock bool) {
			order = append(order, "post_domain_local_clean")
			gotAllowDirUnlock = allowDirUnlock
		},
		StopEmbeddedKV: func(graceful bool, timeout time.Duration) error {
			order = append(order, shutdownPhaseEmbeddedKVStop)
			gotKVGraceful = graceful
			gotKVBudget = timeout
			return nil
		},
	})

	require.True(t, summary.Clean)
	require.Empty(t, summary.TimedOutPhases)
	require.NoError(t, summary.FirstErr)
	require.Equal(t, []string{
		shutdownPhaseHTTPAndListeners,
		shutdownPhaseSQLClientDrain,
		shutdownPhaseDomainAndStorageClose,
		shutdownPhaseEmbeddedKVStop,
		"post_domain_local_clean",
	}, order)
	require.True(t, gotAllowDirUnlock)
	require.Greater(t, gotDrainWait, time.Duration(0))
	require.Greater(t, gotCancelWait, time.Duration(0))
	require.True(t, gotKVGraceful)
	require.GreaterOrEqual(t, gotKVBudget, pol.KVReservedFloor)
	require.Equal(t, exitCodeOK, exitCodeForEmbeddedShutdown(syscall.SIGTERM, summary.Clean, summary.FirstErr))
	require.Equal(t, 5, logs.FilterMessage("embedded shutdown phase completed").Len())
	require.Equal(t, 1, logs.FilterMessage("embedded graceful shutdown completed").Len())
}

func TestEmbeddedShutdownReservedKVFloorOnEarlierPhaseOverrun(t *testing.T) {
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	pol := embeddedShutdownPolicy{
		TotalBudget:           400 * time.Millisecond,
		HTTPCloseMax:          80 * time.Millisecond,
		ConfiguredClientDrain: 300 * time.Millisecond,
		ClientCancelWait:      30 * time.Millisecond,
		DomainCloseMax:        100 * time.Millisecond,
		KVReservedFloor:       150 * time.Millisecond,
		NoQuorumKVMax:         150 * time.Millisecond,
		KVStopTimeout:         time.Second,
	}

	var observedDrain, observedCancel, observedKVBudget time.Duration
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error {
			time.Sleep(40 * time.Millisecond)
			return nil
		},
		DrainSQLClients: func(drainWait, cancelWait time.Duration) error {
			// Drain uses its full capped share while preserving DomainCloseMax and phase margin.
			observedDrain = drainWait
			observedCancel = cancelWait
			time.Sleep(drainWait + cancelWait)
			return nil
		},
		CloseDomainAndStorage: func() error {
			time.Sleep(55 * time.Millisecond)
			return nil
		},
		StopEmbeddedKV: func(graceful bool, timeout time.Duration) error {
			observedKVBudget = timeout
			return nil
		},
	})

	require.True(t, summary.Clean, "unexpected phase failure: %v (timedOut=%v)", summary.FirstErr, summary.TimedOutPhases)
	require.True(t, summary.KVGraceful)
	require.Less(t, observedDrain+observedCancel, pol.ConfiguredClientDrain)
	require.GreaterOrEqual(t, observedKVBudget, pol.KVReservedFloor)
}

func TestEmbeddedShutdownNoQuorumDomainTimeoutFastExitAndUncleanCode(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	hangCh := make(chan struct{})
	t.Cleanup(func() { close(hangCh) })

	pol := embeddedShutdownPolicy{
		TotalBudget:           450 * time.Millisecond,
		HTTPCloseMax:          50 * time.Millisecond,
		ConfiguredClientDrain: 100 * time.Millisecond,
		ClientCancelWait:      20 * time.Millisecond,
		DomainCloseMax:        90 * time.Millisecond,
		KVReservedFloor:       150 * time.Millisecond,
		NoQuorumKVMax:         150 * time.Millisecond,
		KVStopTimeout:         5 * time.Second,
	}

	// The timed-out domain hook keeps running while later phases run, so the
	// phase order is recorded under a lock.
	var orderMu sync.Mutex
	var order []string
	recordOrder := func(phase string) {
		orderMu.Lock()
		defer orderMu.Unlock()
		order = append(order, phase)
	}
	var kvCalled bool
	var kvGraceful bool
	var kvTimeout time.Duration
	var postCleanCalled bool
	var postCleanAllowUnlock bool
	start := time.Now()
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error {
			recordOrder(shutdownPhaseDomainAndStorageClose)
			<-hangCh
			return nil
		},
		PostDomainLocalClean: func(allowDirUnlock bool) {
			recordOrder("post_domain_local_clean")
			postCleanCalled = true
			postCleanAllowUnlock = allowDirUnlock
		},
		StopEmbeddedKV: func(graceful bool, timeout time.Duration) error {
			recordOrder(shutdownPhaseEmbeddedKVStop)
			kvCalled = true
			kvGraceful = graceful
			kvTimeout = timeout
			return nil
		},
	})
	elapsed := time.Since(start)
	orderMu.Lock()
	gotOrder := append([]string(nil), order...)
	orderMu.Unlock()

	require.True(t, kvCalled, "embedded_kv_stop must still execute after domain_and_storage_close times out")
	require.False(t, kvGraceful, "no-quorum shutdown must skip leader transfer (graceful=false)")
	require.Equal(t, pol.NoQuorumKVMax, kvTimeout)
	require.True(t, postCleanCalled)
	require.False(t, postCleanAllowUnlock, "unclean domain timeout must not unlock _dir.lock early")
	require.Equal(t, []string{
		shutdownPhaseDomainAndStorageClose,
		shutdownPhaseEmbeddedKVStop,
		"post_domain_local_clean",
	}, gotOrder)
	require.False(t, summary.Clean)
	require.Equal(t, []string{shutdownPhaseDomainAndStorageClose}, summary.TimedOutPhases)
	require.Less(t, elapsed, 20*time.Second)
	require.Less(t, elapsed, 2*time.Second)

	// Verify structured timeout log identifies domain_and_storage_close and exit code is non-zero.
	timedOutLogs := logs.FilterMessage("embedded shutdown phase timed out").All()
	require.Len(t, timedOutLogs, 1)
	require.Equal(t, shutdownPhaseDomainAndStorageClose, timedOutLogs[0].ContextMap()["phase"])
	require.Equal(t, 1, logs.FilterMessage("embedded graceful shutdown finished uncleanly").Len())
	require.Equal(t, exitCodeErr, exitCodeForEmbeddedShutdown(syscall.SIGTERM, summary.Clean, summary.FirstErr))
	require.Equal(t, exitCodeInt, exitCodeForEmbeddedShutdown(syscall.SIGINT, summary.Clean, summary.FirstErr))
}

func TestEmbeddedShutdownKVStopFailureMarksUncleanExitAndKeepsGuardsArmed(t *testing.T) {
	t.Cleanup(func() {
		storageguard.ClearStorageDirs()
		memory.ClearEmbeddedMemoryBudget()
	})
	storageguard.RegisterStorageDirs([]storageguard.DirEntry{
		{Name: "data-dir", Raw: "/tmp/kv", Path: "/tmp/kv"},
	})
	memory.RegisterEmbeddedMemoryBudget(1<<30, false)

	core, logs := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	pol := buildEmbeddedShutdownPolicy(300*time.Millisecond, time.Second, 50*time.Millisecond)
	stopBoom := errors.New("stop embedded TiKV: code 4 (syncInFlight=1)")
	var postCleanAllowUnlock = true
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean: func(allowDirUnlock bool) {
			postCleanAllowUnlock = allowDirUnlock
		},
		StopEmbeddedKV: func(bool, time.Duration) error {
			finalizeEmbeddedGuardsAfterStop(stopBoom)
			return stopBoom
		},
	})

	require.False(t, summary.Clean)
	require.False(t, postCleanAllowUnlock)
	require.ErrorIs(t, summary.FirstErr, stopBoom)
	require.True(t, storageguard.IsActive(), "storageguard must remain armed when embedded KV fails to stop")
	require.True(t, memory.IsEmbeddedMemoryBudgetActive(), "memory budget guard must remain armed when embedded KV fails to stop")
	require.Equal(t, exitCodeErr, exitCodeForEmbeddedShutdown(syscall.SIGTERM, summary.Clean, summary.FirstErr))
	failedLogs := logs.FilterMessage("embedded shutdown phase failed").All()
	require.Len(t, failedLogs, 1)
	require.Equal(t, shutdownPhaseEmbeddedKVStop, failedLogs[0].ContextMap()["phase"])

	finalizeEmbeddedGuardsAfterStop(nil)
	require.False(t, storageguard.IsActive())
	require.False(t, memory.IsEmbeddedMemoryBudgetActive())
}

func TestEmbeddedShutdownKVStopFenceHeadroom(t *testing.T) {
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	pol := embeddedShutdownPolicy{
		TotalBudget:           240 * time.Millisecond,
		HTTPCloseMax:          30 * time.Millisecond,
		ConfiguredClientDrain: 30 * time.Millisecond,
		ClientCancelWait:      10 * time.Millisecond,
		DomainCloseMax:        30 * time.Millisecond,
		KVReservedFloor:       80 * time.Millisecond,
		NoQuorumKVMax:         80 * time.Millisecond,
		KVStopTimeout:         80 * time.Millisecond,
	}

	// StopEmbeddedKV taking kvBudget + 30ms (simulating Rust's post-timeout
	// disable_and_drain_callbacks fence) completes within the outer fence grace
	// and surfaces StopEmbeddedKV's real return value instead of getting preempted
	// at kvBudget + 0ms.
	realStopErr := errors.New("stop embedded TiKV: timeout after callback fence")
	var gotKVBudget time.Duration
	var allowUnlock = true
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean: func(allowDirUnlock bool) {
			allowUnlock = allowDirUnlock
		},
		StopEmbeddedKV: func(_ bool, timeout time.Duration) error {
			gotKVBudget = timeout
			time.Sleep(timeout + 30*time.Millisecond)
			return realStopErr
		},
	})

	require.Equal(t, 80*time.Millisecond, gotKVBudget)
	require.Empty(t, summary.TimedOutPhases, "outer phase timer must not preempt StopEmbeddedKV during post-timeout callback fence")
	require.ErrorIs(t, summary.FirstErr, realStopErr)
	require.False(t, allowUnlock)
}

func TestEmbeddedShutdownSQLDrainTimeoutKeepsDirLocked(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	hangCh := make(chan struct{})
	t.Cleanup(func() { close(hangCh) })

	pol := embeddedShutdownPolicy{
		TotalBudget:           500 * time.Millisecond,
		HTTPCloseMax:          40 * time.Millisecond,
		ConfiguredClientDrain: 60 * time.Millisecond,
		ClientCancelWait:      20 * time.Millisecond,
		DomainCloseMax:        100 * time.Millisecond,
		KVReservedFloor:       150 * time.Millisecond,
		NoQuorumKVMax:         150 * time.Millisecond,
		KVStopTimeout:         time.Second,
	}

	var postCleanCalled bool
	var postCleanAllowUnlock = true
	var kvGraceful = true
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients: func(time.Duration, time.Duration) error {
			<-hangCh
			return nil
		},
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean: func(allowDirUnlock bool) {
			postCleanCalled = true
			postCleanAllowUnlock = allowDirUnlock
		},
		StopEmbeddedKV: func(graceful bool, _ time.Duration) error {
			kvGraceful = graceful
			return nil
		},
	})

	require.False(t, summary.Clean)
	require.Equal(t, []string{shutdownPhaseSQLClientDrain}, summary.TimedOutPhases)
	require.False(t, kvGraceful, "KV stop should switch to non-graceful after SQL drain timeout")
	require.True(t, postCleanCalled)
	require.False(t, postCleanAllowUnlock, "SQL client drain timeout must keep allowDirUnlock=false")
	require.Equal(t, exitCodeErr, exitCodeForEmbeddedShutdown(syscall.SIGTERM, summary.Clean, summary.FirstErr))
	require.Equal(t, 1, logs.FilterMessage("embedded graceful shutdown finished uncleanly").Len())
}

func TestEmbeddedShutdownKVFenceMinGraceAndTotalBudgetCeiling(t *testing.T) {
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	t.Run("100ms kvBudget gets >=250ms fence grace covering Rust 200ms drain", func(t *testing.T) {
		pol := embeddedShutdownPolicy{
			TotalBudget:           500 * time.Millisecond,
			HTTPCloseMax:          30 * time.Millisecond,
			ConfiguredClientDrain: 30 * time.Millisecond,
			ClientCancelWait:      10 * time.Millisecond,
			DomainCloseMax:        30 * time.Millisecond,
			KVReservedFloor:       100 * time.Millisecond,
			NoQuorumKVMax:         100 * time.Millisecond,
			KVStopTimeout:         100 * time.Millisecond,
		}

		realStopErr := errors.New("stop embedded TiKV: timeout after 200ms callback fence")
		var gotKVBudget time.Duration
		summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
			CloseHTTPAndListeners: func() error { return nil },
			DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
			CloseDomainAndStorage: func() error { return nil },
			StopEmbeddedKV: func(_ bool, timeout time.Duration) error {
				gotKVBudget = timeout
				// Simulate 100ms stop timeout + 210ms post-timeout Rust callback fence.
				time.Sleep(timeout + 210*time.Millisecond)
				return realStopErr
			},
		})

		require.Equal(t, 100*time.Millisecond, gotKVBudget)
		require.Len(t, summary.Phases, 4)
		require.GreaterOrEqual(t, summary.Phases[3].Budget-gotKVBudget, 250*time.Millisecond)
		require.Empty(t, summary.TimedOutPhases, "outer phase timer must not preempt StopEmbeddedKV during 200ms post-timeout fence")
		require.ErrorIs(t, summary.FirstErr, realStopErr)
	})

	t.Run("carves fence grace from kvBudget to stay strictly within TotalBudget", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			total      time.Duration
			kvFloor    time.Duration
			kvStopCap  time.Duration
			preKVDelay time.Duration
		}{
			{
				name:      "default-45s-regime-500ms-grace",
				total:     45 * time.Second,
				kvFloor:   10 * time.Second,
				kvStopCap: 60 * time.Second,
			},
			{
				name:      "middle-1200ms-proportional-grace",
				total:     1200 * time.Millisecond,
				kvFloor:   300 * time.Millisecond,
				kvStopCap: 5 * time.Second,
			},
			{
				name:       "small-700ms-250ms-min-grace",
				total:      700 * time.Millisecond,
				kvFloor:    200 * time.Millisecond,
				kvStopCap:  5 * time.Second,
				preKVDelay: 50 * time.Millisecond,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pol := buildEmbeddedShutdownPolicy(tc.total, tc.kvStopCap, 0)
				pol.KVReservedFloor = tc.kvFloor

				var gotKVBudget time.Duration
				var preKVElapsed time.Duration
				start := time.Now()
				summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
					CloseHTTPAndListeners: func() error {
						if tc.preKVDelay > 0 {
							time.Sleep(tc.preKVDelay)
						}
						return nil
					},
					DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
					CloseDomainAndStorage: func() error { return nil },
					StopEmbeddedKV: func(_ bool, timeout time.Duration) error {
						preKVElapsed = time.Since(start)
						gotKVBudget = timeout
						return nil
					},
				})

				require.True(t, summary.Clean)
				require.Len(t, summary.Phases, 4)
				kvHardCap := summary.Phases[3].Budget
				require.GreaterOrEqual(t, gotKVBudget, pol.KVReservedFloor)
				require.GreaterOrEqual(t, kvHardCap-gotKVBudget, 250*time.Millisecond)
				require.LessOrEqual(t, kvHardCap, tc.total-tc.preKVDelay,
					"kvHardCap(%s) must fit inside remaining TotalBudget(%s - %s)", kvHardCap, tc.total, tc.preKVDelay)
				require.LessOrEqual(t, preKVElapsed+kvHardCap, tc.total+50*time.Millisecond,
					"preKVElapsed(%s) + kvHardCap(%s) must stay within TotalBudget(%s)", preKVElapsed, kvHardCap, tc.total)
			})
		}
	})
}

func TestEmbeddedShutdownSlowLocalCleanupIsUncleanAndBounded(t *testing.T) {
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	pol := embeddedShutdownPolicy{
		TotalBudget:           400 * time.Millisecond,
		HTTPCloseMax:          20 * time.Millisecond,
		ConfiguredClientDrain: 20 * time.Millisecond,
		ClientCancelWait:      10 * time.Millisecond,
		DomainCloseMax:        20 * time.Millisecond,
		KVReservedFloor:       100 * time.Millisecond,
		NoQuorumKVMax:         100 * time.Millisecond,
		KVStopTimeout:         time.Second,
	}
	release := make(chan struct{})
	timer := time.AfterFunc(1500*time.Millisecond, func() { close(release) })
	t.Cleanup(func() {
		if timer.Stop() {
			close(release)
		}
	})

	start := time.Now()
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean:  func(bool) { <-release },
		StopEmbeddedKV:        func(bool, time.Duration) error { return nil },
	})
	elapsed := time.Since(start)

	require.Less(t, elapsed, time.Second, "final local cleanup must be bounded by the shutdown budget")
	require.False(t, summary.Clean)
	require.Contains(t, summary.TimedOutPhases, shutdownPhaseLocalCleanup)
	require.Equal(t, exitCodeErr, exitCodeForEmbeddedShutdown(syscall.SIGTERM, summary.Clean, summary.FirstErr))
}

func TestEmbeddedShutdownPolicyReservesLocalCleanup(t *testing.T) {
	pol := buildEmbeddedShutdownPolicy(defaultEmbeddedShutdownBudget, time.Minute, 15*time.Second)
	require.Equal(t, time.Second, pol.LocalCleanupMax)
	require.Equal(t, 100*time.Millisecond, buildEmbeddedShutdownPolicy(2*time.Second, time.Minute, 0).LocalCleanupMax)

	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)
	small := buildEmbeddedShutdownPolicy(3*time.Second, time.Minute, 0)
	start := time.Now()
	var gotKVBudget time.Duration
	summary := runEmbeddedShutdown(logger, small, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean:  func(bool) {},
		StopEmbeddedKV: func(_ bool, timeout time.Duration) error {
			gotKVBudget = timeout
			return nil
		},
	})
	require.True(t, summary.Clean, "%+v", summary)
	require.Len(t, summary.Phases, 5)
	require.Equal(t, shutdownPhaseLocalCleanup, summary.Phases[4].Phase)
	// KV stop plus its fence grace leaves the local cleanup reserve inside the budget.
	require.LessOrEqual(t, embeddedKVStopHardCap(gotKVBudget)+small.LocalCleanupMax, small.TotalBudget-time.Since(start)+summary.TotalElapsed)
}

func TestEmbeddedLocalCleanupKeepsGuardsArmedAfterUncleanShutdown(t *testing.T) {
	t.Cleanup(func() {
		storageguard.ClearStorageDirs()
		memory.ClearEmbeddedMemoryBudget()
	})
	storageguard.RegisterStorageDirs([]storageguard.DirEntry{{Name: "data-dir", Raw: "/kv", Path: "/kv"}})
	memory.RegisterEmbeddedMemoryBudget(1<<30, false)

	embeddedLocalCleanup(false)
	require.True(t, storageguard.IsActive())
	require.True(t, memory.IsEmbeddedMemoryBudgetActive())

	embeddedLocalCleanup(true)
	require.False(t, storageguard.IsActive())
	require.False(t, memory.IsEmbeddedMemoryBudgetActive())
}

func TestEmbeddedShutdownAdapterErrorsAreUnclean(t *testing.T) {
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)
	pol := buildEmbeddedShutdownPolicy(2*time.Second, time.Second, 0)

	drainErr := errors.New("some sessions did not quit within 1s after being killed")
	storageErr := errors.New("close storage: region cache still busy")
	for _, tc := range []struct {
		name    string
		drain   error
		storage error
		want    error
	}{
		{name: "drain", drain: drainErr, want: drainErr},
		{name: "storage", storage: storageErr, want: storageErr},
		{name: "both", drain: drainErr, storage: storageErr, want: drainErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allowUnlock := true
			summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
				CloseHTTPAndListeners: func() error { return nil },
				DrainSQLClients:       func(time.Duration, time.Duration) error { return tc.drain },
				CloseDomainAndStorage: func() error { return tc.storage },
				PostDomainLocalClean:  func(allow bool) { allowUnlock = allow },
				StopEmbeddedKV:        func(bool, time.Duration) error { return nil },
			})
			require.False(t, summary.Clean)
			require.Empty(t, summary.TimedOutPhases)
			require.ErrorIs(t, summary.FirstErr, tc.want)
			require.False(t, allowUnlock, "an adapter error must keep the temp-storage lock and guards")
			require.Equal(t, exitCodeErr, exitCodeForEmbeddedShutdown(syscall.SIGTERM, summary.Clean, summary.FirstErr))
		})
	}
}

type stubQuorumPDClient struct {
	stores []*metapb.Store
	err    error
	block  bool
}

func (s *stubQuorumPDClient) GetAllStores(ctx context.Context, _ ...opt.GetStoreOption) ([]*metapb.Store, error) {
	if s.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.stores, s.err
}

func TestEmbeddedShutdownNoQuorumDetectionAndCaps(t *testing.T) {
	// 1. nil storage assumes quorum.
	hasQuorum, voterAddrs := detectEmbeddedStoreQuorum(nil)
	require.True(t, hasQuorum)
	require.Empty(t, voterAddrs)

	openTCP := func(t *testing.T) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		return ln.Addr().String()
	}
	closedTCP := func(t *testing.T) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := ln.Addr().String()
		require.NoError(t, ln.Close())
		return addr
	}
	defaultDial := func(addr string, timeout time.Duration) bool {
		c, err := net.DialTimeout("tcp", addr, timeout)
		if err != nil {
			return false
		}
		_ = c.Close()
		return true
	}

	alive1 := openTCP(t)
	alive2 := openTCP(t)
	dead1 := closedTCP(t)
	dead2 := closedTCP(t)

	// 2. Single active voter store (+ TiFlash + Tombstone + NodeState_Removed) always has quorum.
	singleCli := &stubQuorumPDClient{
		stores: []*metapb.Store{
			{Id: 1, Address: alive1, State: metapb.StoreState_Up},
			{Id: 2, Address: dead1, State: metapb.StoreState_Up, Labels: []*metapb.StoreLabel{{Key: "engine", Value: "tiflash"}}},
			{Id: 3, Address: dead2, State: metapb.StoreState_Tombstone},
			{Id: 4, Address: dead2, State: metapb.StoreState_Up, NodeState: metapb.NodeState_Removed},
		},
	}
	hasQuorum, voterAddrs = detectEmbeddedStoreQuorumWith(singleCli, defaultDial)
	require.True(t, hasQuorum)
	require.Equal(t, []string{alive1}, voterAddrs)

	// 3. 3-node voter cluster: 2/3 reachable has quorum; 1/3 reachable loses quorum.
	quorumCli := &stubQuorumPDClient{
		stores: []*metapb.Store{
			{Id: 1, Address: alive1, State: metapb.StoreState_Up},
			{Id: 2, Address: alive2, State: metapb.StoreState_Up},
			{Id: 3, Address: dead1, State: metapb.StoreState_Up},
		},
	}
	hasQuorum, voterAddrs = detectEmbeddedStoreQuorumWith(quorumCli, defaultDial)
	require.True(t, hasQuorum)
	require.Equal(t, []string{alive1, alive2, dead1}, voterAddrs)

	noQuorumCli := &stubQuorumPDClient{
		stores: []*metapb.Store{
			{Id: 1, Address: alive1, State: metapb.StoreState_Up},
			{Id: 2, Address: dead1, State: metapb.StoreState_Up},
			{Id: 3, Address: dead2, State: metapb.StoreState_Up},
		},
	}
	hasQuorum, voterAddrs = detectEmbeddedStoreQuorumWith(noQuorumCli, defaultDial)
	require.False(t, hasQuorum)
	require.Equal(t, []string{alive1, dead1, dead2}, voterAddrs)

	// 4. Hung PD client times out quickly within <= 450ms and reports no quorum.
	probeStart := time.Now()
	hasQuorum, voterAddrs = detectEmbeddedStoreQuorumWith(&stubQuorumPDClient{block: true}, defaultDial)
	require.False(t, hasQuorum)
	require.Empty(t, voterAddrs)
	require.Less(t, time.Since(probeStart), 600*time.Millisecond)

	// 5. Verify worst-case ceiling of no-quorum caps stays strictly under 20s even if
	// every single phase and the pre-shutdown quorum probe hit their caps simultaneously.
	capped := applyNoQuorumEmbeddedShutdownCaps(buildEmbeddedShutdownPolicy(defaultEmbeddedShutdownBudget, time.Minute, 15*time.Second))
	require.True(t, capped.NoQuorum)
	require.Equal(t, 18*time.Second, capped.TotalBudget)
	_, _, drainHardCap := allocateSQLDrainBudgets(8500*time.Millisecond, capped.ConfiguredClientDrain, capped.ClientCancelWait)
	worstCaseSum := defaultEmbeddedQuorumDetectBudget +
		capped.HTTPCloseMax +
		drainHardCap +
		capped.DomainCloseMax +
		embeddedKVStopHardCap(capped.NoQuorumKVMax) +
		capped.LocalCleanupMax
	require.Less(t, worstCaseSum, 20*time.Second)

	// 6. Clean sequential last-node teardown (NoQuorum=true, all phases return nil):
	// skips Raft leader transfer (KVGraceful=false) while keeping summary.Clean=true (exit code 0).
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)
	var gotGraceful = true
	var gotAllowUnlock bool
	summary := runEmbeddedShutdown(logger, capped, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean:  func(allow bool) { gotAllowUnlock = allow },
		StopEmbeddedKV: func(graceful bool, _ time.Duration) error {
			gotGraceful = graceful
			return nil
		},
	})
	require.True(t, summary.NoQuorumDetected)
	require.False(t, gotGraceful)
	require.False(t, summary.KVGraceful)
	require.LessOrEqual(t, summary.KVStopBudget, capped.NoQuorumKVMax)
	require.True(t, summary.Clean)
	require.True(t, gotAllowUnlock)
	require.Equal(t, exitCodeOK, exitCodeForEmbeddedShutdown(syscall.SIGTERM, summary.Clean, summary.FirstErr))
}

func TestEmbeddedShutdownDrainErrorSwitchesKVStopToNonGraceful(t *testing.T) {
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)
	pol := buildEmbeddedShutdownPolicy(defaultEmbeddedShutdownBudget, time.Minute, 15*time.Second)

	drainErr := errors.New("some sessions did not quit within 1s after being killed")
	var gotKVGraceful = true
	var gotKVBudget time.Duration
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return drainErr },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean:  func(bool) {},
		StopEmbeddedKV: func(graceful bool, timeout time.Duration) error {
			gotKVGraceful = graceful
			gotKVBudget = timeout
			return nil
		},
	})
	require.False(t, summary.Clean)
	require.Empty(t, summary.TimedOutPhases)
	require.False(t, gotKVGraceful, "DrainClientsWithin error must switch embedded KV stop to non-graceful")
	require.False(t, summary.KVGraceful)
	require.LessOrEqual(t, gotKVBudget, pol.NoQuorumKVMax)
}

func TestEmbeddedShutdownTightFloorAndCleanupStayWithinTotalBudget(t *testing.T) {
	core, _ := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	// Configure TotalBudget=2100ms, KVReservedFloor=1500ms, LocalCleanupMax=200ms
	// (preKV budget = 400ms), and spend 350ms in Phase 1 so remaining time before
	// cleanupReserve is ~1550ms (< embeddedKVStopHardCap(1500ms) = 2000ms). Phase 4
	// must carve the 500ms fence grace out of KVReservedFloor (kvBudget ~ 1050ms ->
	// kvHardCap ~ 1550ms), and Phase 5 must clamp cleanupBudget within remaining
	// time rather than exceeding TotalBudget.
	pol := embeddedShutdownPolicy{
		TotalBudget:     2100 * time.Millisecond,
		HTTPCloseMax:    400 * time.Millisecond,
		DomainCloseMax:  50 * time.Millisecond,
		KVReservedFloor: 1500 * time.Millisecond,
		NoQuorumKVMax:   1500 * time.Millisecond,
		KVStopTimeout:   5 * time.Second,
		LocalCleanupMax: 200 * time.Millisecond,
	}

	var gotKVBudget time.Duration
	summary := runEmbeddedShutdown(logger, pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error {
			time.Sleep(350 * time.Millisecond)
			return nil
		},
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean:  func(bool) {},
		StopEmbeddedKV: func(_ bool, timeout time.Duration) error {
			gotKVBudget = timeout
			return nil
		},
	})

	require.True(t, summary.Clean, "unexpected phase error: %v (timedOut=%v)", summary.FirstErr, summary.TimedOutPhases)
	require.Len(t, summary.Phases, 5)
	kvHardCap := summary.Phases[3].Budget
	cleanupBudget := summary.Phases[4].Budget
	require.Less(t, gotKVBudget, pol.KVReservedFloor)
	require.LessOrEqual(t, kvHardCap, 1600*time.Millisecond)
	require.LessOrEqual(t, cleanupBudget, pol.LocalCleanupMax)
	require.LessOrEqual(t, 350*time.Millisecond+kvHardCap+cleanupBudget, pol.TotalBudget+25*time.Millisecond)
}

func TestEmbeddedShutdownPreKVReprobeDetectsMidShutdownPeerLoss(t *testing.T) {
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln1.Close() }()
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln2.Close() }()
	ln3, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	dead3 := ln3.Addr().String()
	require.NoError(t, ln3.Close())

	pdCli := &stubQuorumPDClient{
		stores: []*metapb.Store{
			{Id: 1, Address: ln1.Addr().String(), State: metapb.StoreState_Up},
			{Id: 2, Address: ln2.Addr().String(), State: metapb.StoreState_Up},
			{Id: 3, Address: dead3, State: metapb.StoreState_Up},
		},
	}
	// At t=0, 2/3 peers are reachable so initial quorum probe passes.
	hasQuorum, voterAddrs := detectEmbeddedStoreQuorumWith(pdCli, dialEmbeddedStoreTCP)
	require.True(t, hasQuorum)
	require.Len(t, voterAddrs, 3)

	// 1. When 2/3 peers stay up through Phases 1-3, pre-Phase-4 TCP re-probe keeps
	// kvGraceful=true and grants full KVStopTimeout budget.
	pol := embeddedShutdownPolicy{
		TotalBudget:           2 * time.Second,
		HTTPCloseMax:          200 * time.Millisecond,
		ConfiguredClientDrain: 200 * time.Millisecond,
		ClientCancelWait:      100 * time.Millisecond,
		DomainCloseMax:        200 * time.Millisecond,
		KVReservedFloor:       300 * time.Millisecond,
		NoQuorumKVMax:         400 * time.Millisecond,
		KVStopTimeout:         900 * time.Millisecond,
		LocalCleanupMax:       100 * time.Millisecond,
	}
	var gotGraceful bool
	var gotKVBudget time.Duration
	core, _ := observer.New(zapcore.InfoLevel)
	summary := runEmbeddedShutdown(zap.New(core), pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error { return nil },
		PostDomainLocalClean:  func(bool) {},
		ReprobeKVQuorum: func(budget time.Duration) bool {
			require.LessOrEqual(t, budget, defaultEmbeddedQuorumDialTimeout)
			return probeEmbeddedVoterAddrsQuorum(voterAddrs, budget, dialEmbeddedStoreTCP)
		},
		StopEmbeddedKV: func(graceful bool, timeout time.Duration) error {
			gotGraceful = graceful
			gotKVBudget = timeout
			return nil
		},
	})
	require.True(t, summary.Clean)
	require.False(t, summary.NoQuorumDetected)
	require.True(t, gotGraceful)
	require.True(t, summary.KVGraceful)
	require.Greater(t, gotKVBudget, pol.NoQuorumKVMax)

	// 2. Peer 2 goes down during Phase 3 (after storage.Close(), with no PD RPC needed):
	// pre-Phase-4 TCP re-probe detects 1/3 reachable, flips kvGraceful=false, caps
	// KV stop at NoQuorumKVMax, sets NoQuorumDetected=true, and stays Clean=true.
	core2, logs2 := observer.New(zapcore.WarnLevel)
	summary2 := runEmbeddedShutdown(zap.New(core2), pol, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error { return nil },
		DrainSQLClients:       func(time.Duration, time.Duration) error { return nil },
		CloseDomainAndStorage: func() error {
			return ln2.Close()
		},
		PostDomainLocalClean: func(bool) {},
		ReprobeKVQuorum: func(budget time.Duration) bool {
			require.LessOrEqual(t, budget, defaultEmbeddedQuorumDialTimeout)
			return probeEmbeddedVoterAddrsQuorum(voterAddrs, budget, dialEmbeddedStoreTCP)
		},
		StopEmbeddedKV: func(graceful bool, timeout time.Duration) error {
			gotGraceful = graceful
			gotKVBudget = timeout
			return nil
		},
	})
	require.True(t, summary2.Clean)
	require.True(t, summary2.NoQuorumDetected)
	require.False(t, gotGraceful)
	require.False(t, summary2.KVGraceful)
	require.LessOrEqual(t, gotKVBudget, pol.NoQuorumKVMax)
	require.Equal(t, 1, logs2.FilterMessage("embedded shutdown pre-KV TCP re-probe detected lost Raft store quorum; switching embedded KV stop to non-graceful").Len())
}
