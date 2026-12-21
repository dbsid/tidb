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
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/plugin"
	"github.com/pingcap/tidb/pkg/resourcemanager"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"github.com/pingcap/tidb/pkg/util/cgmon"
	"github.com/pingcap/tidb/pkg/util/disk"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/topsql"
	repository "github.com/pingcap/tidb/pkg/util/workloadrepo"
	"github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"go.uber.org/zap"
)

const (
	embeddedShutdownBudgetEnv = "TIDB_ONE_SHUTDOWN_BUDGET"

	// Default SIGTERM budget (45s) fits comfortably inside a 120s Kubernetes Pod
	// terminationGracePeriodSeconds alongside preStop drain (<= 65s).
	defaultEmbeddedShutdownBudget   = 45 * time.Second
	defaultEmbeddedHTTPCloseMax     = 3 * time.Second
	defaultEmbeddedDomainCloseMax   = 5 * time.Second
	defaultEmbeddedKVReservedFloor  = 10 * time.Second
	defaultEmbeddedNoQuorumKVMax    = 10 * time.Second
	defaultEmbeddedKVFenceGraceMin  = 250 * time.Millisecond
	defaultEmbeddedKVFenceGrace     = 500 * time.Millisecond
	defaultEmbeddedClientCancelWait = time.Second
	defaultEmbeddedLocalCleanupMax  = time.Second
	// minEmbeddedLocalCleanup is the least time the final local cleanup gets
	// when earlier phases used the whole budget.
	minEmbeddedLocalCleanup = 50 * time.Millisecond

	// No-quorum SIGTERM caps ensure that even if every phase hits its ceiling
	// simultaneously after the <= 450ms pre-shutdown quorum probe, total exit
	// completes in <= 18.9s (< 20s).
	noQuorumEmbeddedShutdownBudget  = 18 * time.Second
	noQuorumEmbeddedHTTPCloseMax    = time.Second
	noQuorumEmbeddedClientDrainMax  = 2 * time.Second
	noQuorumEmbeddedClientCancelMax = time.Second
	noQuorumEmbeddedDomainCloseMax  = 3 * time.Second
	noQuorumEmbeddedKVReservedFloor = 5 * time.Second
	noQuorumEmbeddedKVMax           = 10 * time.Second
	noQuorumEmbeddedLocalCleanupMax = 500 * time.Millisecond

	defaultEmbeddedQuorumDetectBudget = 450 * time.Millisecond
	defaultEmbeddedQuorumPDTimeout    = 300 * time.Millisecond
	defaultEmbeddedQuorumDialTimeout  = 200 * time.Millisecond

	shutdownPhaseHTTPAndListeners      = "http_and_listeners"
	shutdownPhaseSQLClientDrain        = "sql_client_drain"
	shutdownPhaseDomainAndStorageClose = "domain_and_storage_close"
	shutdownPhaseEmbeddedKVStop        = "embedded_kv_stop"
	shutdownPhaseLocalCleanup          = "local_cleanup"
)

type embeddedShutdownPolicy struct {
	TotalBudget           time.Duration
	HTTPCloseMax          time.Duration
	ConfiguredClientDrain time.Duration
	ClientCancelWait      time.Duration
	DomainCloseMax        time.Duration
	KVReservedFloor       time.Duration
	NoQuorumKVMax         time.Duration
	KVStopTimeout         time.Duration
	// LocalCleanupMax is reserved at the end of TotalBudget for the final
	// local cleanup (temp-storage lock, statement summary, cgroup monitor).
	LocalCleanupMax time.Duration
	// NoQuorum indicates pre-shutdown quorum detection found Raft store quorum
	// unavailable, skipping futile Raft leader eviction while keeping Clean=true
	// when all phases succeed without error.
	NoQuorum bool
}

type embeddedShutdownHooks struct {
	CloseHTTPAndListeners func() error
	DrainSQLClients       func(drainWait, cancelWait time.Duration) error
	CloseDomainAndStorage func() error
	PostDomainLocalClean  func(allowDirUnlock bool)
	// ReprobeKVQuorum, when non-nil and Phase 4 would otherwise run gracefully,
	// runs a bounded (<= 200ms) TCP re-probe of the voter store endpoints
	// discovered at t=0 without requiring PD RPCs after storage.Close().
	ReprobeKVQuorum func(budget time.Duration) bool
	StopEmbeddedKV  func(graceful bool, timeout time.Duration) error
}

type embeddedPhaseReport struct {
	Phase    string
	Budget   time.Duration
	Elapsed  time.Duration
	TimedOut bool
	Err      error
}

type embeddedShutdownSummary struct {
	Clean            bool
	NoQuorumDetected bool
	TotalBudget      time.Duration
	TotalElapsed     time.Duration
	KVGraceful       bool
	KVStopBudget     time.Duration
	Phases           []embeddedPhaseReport
	TimedOutPhases   []string
	FirstErr         error
}

type embeddedQuorumPDClient interface {
	GetAllStores(ctx context.Context, opts ...opt.GetStoreOption) ([]*metapb.Store, error)
}

func resolveEmbeddedShutdownBudget(flagVal time.Duration, flagExplicit bool, envRaw string) time.Duration {
	if flagExplicit {
		if flagVal > 0 {
			return flagVal
		}
		return defaultEmbeddedShutdownBudget
	}
	if s := strings.TrimSpace(envRaw); s != "" {
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			return d
		}
		if secs, err := strconv.ParseInt(s, 10, 64); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
		logutil.BgLogger().Warn("ignoring invalid TIDB_ONE_SHUTDOWN_BUDGET; using default",
			zap.String("env", s),
			zap.Duration("default", defaultEmbeddedShutdownBudget))
	}
	if flagVal > 0 {
		return flagVal
	}
	return defaultEmbeddedShutdownBudget
}

func buildEmbeddedShutdownPolicy(totalBudget, kvStopTimeout, configuredClientDrain time.Duration) embeddedShutdownPolicy {
	if totalBudget <= 0 {
		totalBudget = defaultEmbeddedShutdownBudget
	}
	if configuredClientDrain < 0 {
		configuredClientDrain = 0
	}

	kvFloor := min(defaultEmbeddedKVReservedFloor, totalBudget/3)
	if kvStopTimeout > 0 && kvFloor > kvStopTimeout {
		kvFloor = kvStopTimeout
	}
	localCleanupMax := min(defaultEmbeddedLocalCleanupMax, totalBudget/20)
	preKV := max(time.Duration(0), totalBudget-kvFloor-localCleanupMax)

	httpMax := min(defaultEmbeddedHTTPCloseMax, preKV/5)
	if httpMax <= 0 && preKV > 0 {
		httpMax = preKV
	}
	domainMax := min(defaultEmbeddedDomainCloseMax, preKV/2)
	if domainMax <= 0 && preKV > 0 {
		domainMax = preKV
	}
	cancelWait := min(defaultEmbeddedClientCancelWait, preKV/4)
	noQuorumKVMax := min(defaultEmbeddedNoQuorumKVMax, max(kvFloor, totalBudget/3))
	if kvStopTimeout > 0 && noQuorumKVMax > kvStopTimeout {
		noQuorumKVMax = kvStopTimeout
	}

	return embeddedShutdownPolicy{
		TotalBudget:           totalBudget,
		HTTPCloseMax:          httpMax,
		ConfiguredClientDrain: configuredClientDrain,
		ClientCancelWait:      cancelWait,
		DomainCloseMax:        domainMax,
		KVReservedFloor:       kvFloor,
		NoQuorumKVMax:         noQuorumKVMax,
		KVStopTimeout:         kvStopTimeout,
		LocalCleanupMax:       localCleanupMax,
	}
}

func applyNoQuorumEmbeddedShutdownCaps(policy embeddedShutdownPolicy) embeddedShutdownPolicy {
	policy.NoQuorum = true
	policy.TotalBudget = min(policy.TotalBudget, noQuorumEmbeddedShutdownBudget)
	policy.HTTPCloseMax = min(policy.HTTPCloseMax, noQuorumEmbeddedHTTPCloseMax)
	policy.ConfiguredClientDrain = min(policy.ConfiguredClientDrain, noQuorumEmbeddedClientDrainMax)
	policy.ClientCancelWait = min(policy.ClientCancelWait, noQuorumEmbeddedClientCancelMax)
	policy.DomainCloseMax = min(policy.DomainCloseMax, noQuorumEmbeddedDomainCloseMax)
	policy.KVReservedFloor = min(policy.KVReservedFloor, noQuorumEmbeddedKVReservedFloor)
	policy.NoQuorumKVMax = min(policy.NoQuorumKVMax, noQuorumEmbeddedKVMax)
	policy.LocalCleanupMax = min(policy.LocalCleanupMax, noQuorumEmbeddedLocalCleanupMax)
	return policy
}

func extractEmbeddedPDClient(storage kv.Storage) pd.Client {
	if storage == nil {
		return nil
	}
	if withPD, ok := storage.(interface{ GetPDClient() pd.Client }); ok {
		if cli := withPD.GetPDClient(); cli != nil {
			return cli
		}
	}
	if tikvStore, ok := storage.(tikv.Storage); ok {
		if rc := tikvStore.GetRegionCache(); rc != nil {
			return rc.PDClient()
		}
	}
	return nil
}

func isEmbeddedVoterStore(store *metapb.Store) bool {
	if store == nil ||
		store.GetState() == metapb.StoreState_Tombstone ||
		store.GetNodeState() == metapb.NodeState_Removed {
		return false
	}
	if strings.TrimSpace(store.GetAddress()) == "" {
		return false
	}
	for _, label := range store.GetLabels() {
		if strings.EqualFold(label.GetKey(), "engine") &&
			(strings.EqualFold(label.GetValue(), "tiflash") || strings.EqualFold(label.GetValue(), "tiflash_compute")) {
			return false
		}
	}
	return true
}

func dialEmbeddedStoreTCP(addr string, timeout time.Duration) bool {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func probeEmbeddedVoterAddrsQuorum(voterAddrs []string, budget time.Duration, dialFn func(addr string, timeout time.Duration) bool) bool {
	if len(voterAddrs) <= 1 {
		return true
	}
	if budget <= 0 {
		return false
	}
	if dialFn == nil {
		dialFn = dialEmbeddedStoreTCP
	}
	dialTimeout := min(defaultEmbeddedQuorumDialTimeout, budget)
	needed := len(voterAddrs)/2 + 1
	results := make(chan bool, len(voterAddrs))
	for _, addr := range voterAddrs {
		target := addr
		go func() {
			results <- dialFn(target, dialTimeout)
		}()
	}

	guardTimer := time.NewTimer(budget)
	defer guardTimer.Stop()

	reachable := 0
	unreachable := 0
	for range voterAddrs {
		select {
		case ok := <-results:
			if ok {
				reachable++
				if reachable >= needed {
					return true
				}
			} else {
				unreachable++
				if len(voterAddrs)-unreachable < needed {
					return false
				}
			}
		case <-guardTimer.C:
			return reachable >= needed
		}
	}
	return reachable >= needed
}

func detectEmbeddedStoreQuorum(storage kv.Storage) (bool, []string) {
	pdCli := extractEmbeddedPDClient(storage)
	if pdCli == nil {
		return true, nil
	}
	return detectEmbeddedStoreQuorumWith(pdCli, dialEmbeddedStoreTCP)
}

func detectEmbeddedStoreQuorumWith(pdCli embeddedQuorumPDClient, dialFn func(addr string, timeout time.Duration) bool) (bool, []string) {
	if pdCli == nil {
		return true, nil
	}
	probeDeadline := time.Now().Add(defaultEmbeddedQuorumDetectBudget)
	pdCtx, cancel := context.WithTimeout(context.Background(), defaultEmbeddedQuorumPDTimeout)
	defer cancel()

	type storesResult struct {
		stores []*metapb.Store
		err    error
	}
	pdCh := make(chan storesResult, 1)
	go func() {
		stores, err := pdCli.GetAllStores(pdCtx, opt.WithExcludeTombstone())
		pdCh <- storesResult{stores: stores, err: err}
	}()

	var stores []*metapb.Store
	select {
	case res := <-pdCh:
		if res.err != nil {
			return false, nil
		}
		stores = res.stores
	case <-pdCtx.Done():
		return false, nil
	}

	voterAddrs := make([]string, 0, len(stores))
	for _, st := range stores {
		if isEmbeddedVoterStore(st) {
			voterAddrs = append(voterAddrs, strings.TrimSpace(st.GetAddress()))
		}
	}
	if len(voterAddrs) <= 1 {
		return true, voterAddrs
	}

	rem := time.Until(probeDeadline)
	return probeEmbeddedVoterAddrsQuorum(voterAddrs, rem, dialFn), voterAddrs
}

func allocateSQLDrainBudgets(available, configuredDrain, configuredCancel time.Duration) (drainWait, cancelWait, hardCap time.Duration) {
	if available <= 0 {
		return 0, 0, 0
	}
	if configuredDrain <= 0 && configuredCancel <= 0 {
		return 0, 0, available
	}
	// Reserve headroom inside available so DrainClients(drainWait, cancelWait)
	// finishes before the outer phase timer (hardCap) fires when drain is capped.
	margin := min(500*time.Millisecond, available/5)
	usable := available - margin
	if usable <= 0 {
		usable = available
	}
	if usable <= configuredCancel {
		return 0, usable, available
	}
	cancelWait = configuredCancel
	drainWait = min(configuredDrain, usable-cancelWait)
	hardCap = min(available, drainWait+cancelWait+margin)
	return drainWait, cancelWait, hardCap
}

func embeddedKVStopFenceGrace(kvBudget time.Duration) time.Duration {
	if kvBudget <= 0 {
		return 0
	}
	// Always grant at least 250ms of outer headroom above kvBudget so Rust's
	// 200ms post-timeout disable_and_drain_callbacks fence can finish even for
	// small KV stop budgets.
	return min(defaultEmbeddedKVFenceGrace, max(defaultEmbeddedKVFenceGraceMin, kvBudget/2))
}

func embeddedKVStopHardCap(kvBudget time.Duration) time.Duration {
	if kvBudget <= 0 {
		return 0
	}
	return kvBudget + embeddedKVStopFenceGrace(kvBudget)
}

func maxKVBudgetForHardCap(hardCapLimit time.Duration) time.Duration {
	switch {
	case hardCapLimit >= 3*defaultEmbeddedKVFenceGrace:
		return hardCapLimit - defaultEmbeddedKVFenceGrace
	case hardCapLimit >= 3*defaultEmbeddedKVFenceGraceMin:
		return (hardCapLimit * 2) / 3
	case hardCapLimit > defaultEmbeddedKVFenceGraceMin:
		return hardCapLimit - defaultEmbeddedKVFenceGraceMin
	default:
		return 0
	}
}

func finalizeEmbeddedGuardsAfterStop(stopErr error) {
	if stopErr != nil {
		return
	}
	storageguard.ClearStorageDirs()
	memory.ClearEmbeddedMemoryBudget()
}

func runBoundedShutdownPhase(logger *zap.Logger, phase string, budget time.Duration, fn func() error) embeddedPhaseReport {
	start := time.Now()
	logger.Info("embedded shutdown phase started",
		zap.String("phase", phase),
		zap.Duration("budget", budget))

	done := make(chan error, 1)
	go func() {
		if fn == nil {
			done <- nil
			return
		}
		done <- fn()
	}()

	waitDur := max(time.Duration(0), budget)
	timer := time.NewTimer(waitDur)
	defer timer.Stop()

	select {
	case err := <-done:
		elapsed := time.Since(start)
		if err != nil {
			logger.Error("embedded shutdown phase failed",
				zap.String("phase", phase),
				zap.Duration("budget", budget),
				zap.Duration("elapsed", elapsed),
				zap.Error(err))
			return embeddedPhaseReport{Phase: phase, Budget: budget, Elapsed: elapsed, Err: err}
		}
		logger.Info("embedded shutdown phase completed",
			zap.String("phase", phase),
			zap.Duration("budget", budget),
			zap.Duration("elapsed", elapsed))
		return embeddedPhaseReport{Phase: phase, Budget: budget, Elapsed: elapsed}
	case <-timer.C:
		// Give an already-finished goroutine priority over an expired zero timer.
		select {
		case err := <-done:
			elapsed := time.Since(start)
			if err != nil {
				logger.Error("embedded shutdown phase failed",
					zap.String("phase", phase),
					zap.Duration("budget", budget),
					zap.Duration("elapsed", elapsed),
					zap.Error(err))
				return embeddedPhaseReport{Phase: phase, Budget: budget, Elapsed: elapsed, Err: err}
			}
			logger.Info("embedded shutdown phase completed",
				zap.String("phase", phase),
				zap.Duration("budget", budget),
				zap.Duration("elapsed", elapsed))
			return embeddedPhaseReport{Phase: phase, Budget: budget, Elapsed: elapsed}
		default:
		}
		elapsed := time.Since(start)
		timeoutErr := fmt.Errorf("embedded shutdown phase %q timed out after %s (budget %s)", phase, elapsed, budget)
		logger.Error("embedded shutdown phase timed out",
			zap.String("phase", phase),
			zap.Duration("budget", budget),
			zap.Duration("elapsed", elapsed))
		return embeddedPhaseReport{
			Phase:    phase,
			Budget:   budget,
			Elapsed:  elapsed,
			TimedOut: true,
			Err:      timeoutErr,
		}
	}
}

func runEmbeddedShutdown(logger *zap.Logger, policy embeddedShutdownPolicy, hooks embeddedShutdownHooks) embeddedShutdownSummary {
	if logger == nil {
		logger = logutil.BgLogger()
	}
	start := time.Now()
	totalDeadline := start.Add(policy.TotalBudget)
	cleanupReserve := time.Duration(0)
	if hooks.PostDomainLocalClean != nil && policy.LocalCleanupMax > 0 {
		cleanupReserve = policy.LocalCleanupMax
	}
	// KV stop (including its callback-fence grace) and the final local cleanup
	// must both end by totalDeadline.
	kvDeadline := totalDeadline.Add(-cleanupReserve)
	kvFloorReserve := policy.KVReservedFloor
	if kvBudgetSpan := policy.TotalBudget - cleanupReserve; kvBudgetSpan >= 2*embeddedKVStopHardCap(policy.KVReservedFloor) {
		kvFloorReserve = embeddedKVStopHardCap(policy.KVReservedFloor)
	}
	preKVDeadline := kvDeadline.Add(-kvFloorReserve)

	summary := embeddedShutdownSummary{
		Clean:            true,
		NoQuorumDetected: policy.NoQuorum,
		TotalBudget:      policy.TotalBudget,
		Phases:           make([]embeddedPhaseReport, 0, 5),
	}
	record := func(rep embeddedPhaseReport) {
		summary.Phases = append(summary.Phases, rep)
		if rep.TimedOut {
			summary.Clean = false
			summary.TimedOutPhases = append(summary.TimedOutPhases, rep.Phase)
		}
		if rep.Err != nil {
			summary.Clean = false
			if summary.FirstErr == nil {
				summary.FirstErr = rep.Err
			}
		}
	}

	// Phase 1: Close HTTP status server, SQL/gRPC listeners, and external workload hooks.
	preKVRem := max(time.Duration(0), time.Until(preKVDeadline))
	httpBudget := min(policy.HTTPCloseMax, preKVRem)
	record(runBoundedShutdownPhase(logger, shutdownPhaseHTTPAndListeners, httpBudget, hooks.CloseHTTPAndListeners))

	// Phase 2: Drain SQL clients while reserving DomainCloseMax for domain/storage close.
	preKVRem = max(time.Duration(0), time.Until(preKVDeadline))
	domainReserve := min(policy.DomainCloseMax, preKVRem/2)
	if policy.DomainCloseMax > 0 && preKVRem > policy.DomainCloseMax {
		domainReserve = policy.DomainCloseMax
	}
	drainAvailable := max(time.Duration(0), preKVRem-domainReserve)
	drainWait, cancelWait, drainHardCap := allocateSQLDrainBudgets(drainAvailable, policy.ConfiguredClientDrain, policy.ClientCancelWait)
	record(runBoundedShutdownPhase(logger, shutdownPhaseSQLClientDrain, drainHardCap, func() error {
		if hooks.DrainSQLClients == nil {
			return nil
		}
		return hooks.DrainSQLClients(drainWait, cancelWait)
	}))

	// Phase 3: Close DDL owner manager, domain, and TiKV client storage.
	// Bounded so lost PD/Raft quorum cannot stall process exit before embedded KV stop.
	preKVRem = max(time.Duration(0), time.Until(preKVDeadline))
	domainBudget := min(policy.DomainCloseMax, preKVRem)
	domainReport := runBoundedShutdownPhase(logger, shutdownPhaseDomainAndStorageClose, domainBudget, hooks.CloseDomainAndStorage)
	record(domainReport)

	// Phase 4: Stop embedded KV engine with a guaranteed minimum budget floor.
	// When pre-shutdown quorum detection found no Raft store quorum, when a quick
	// pre-Phase-4 TCP re-probe shows voter quorum disappeared during Phases 1-3,
	// or when an earlier phase failed or timed out, skip Raft leader transfer
	// (graceful=false) and cap KV stop to NoQuorumKVMax so total SIGTERM exit
	// completes under 20s while still flushing local RocksDB/RaftEngine cleanly.
	kvGraceful := !policy.NoQuorum && summary.Clean && len(summary.TimedOutPhases) == 0
	if kvGraceful && hooks.ReprobeKVQuorum != nil {
		reprobeBudget := defaultEmbeddedQuorumDialTimeout
		if rem := max(time.Duration(0), time.Until(totalDeadline)-cleanupReserve); rem < reprobeBudget {
			reprobeBudget = rem
		}
		if !hooks.ReprobeKVQuorum(reprobeBudget) {
			kvGraceful = false
			summary.NoQuorumDetected = true
			logger.Warn("embedded shutdown pre-KV TCP re-probe detected lost Raft store quorum; switching embedded KV stop to non-graceful",
				zap.Duration("no-quorum-kv-max", policy.NoQuorumKVMax))
		}
	}

	kvHardCapLimit := max(time.Duration(0), time.Until(totalDeadline)-cleanupReserve)
	kvBudget := max(kvHardCapLimit, policy.KVReservedFloor)
	if policy.KVStopTimeout > 0 && kvBudget > policy.KVStopTimeout {
		kvBudget = policy.KVStopTimeout
	}
	if !kvGraceful && policy.NoQuorumKVMax > 0 && kvBudget > policy.NoQuorumKVMax {
		kvBudget = policy.NoQuorumKVMax
	}
	if embeddedKVStopHardCap(kvBudget) > kvHardCapLimit {
		// Carve the outer callback-fence grace out of kvBudget (including when
		// remaining time equals KVReservedFloor on >= 750ms budgets) so
		// kvHardCap + cleanupBudget stays within TotalBudget, while preserving
		// sub-750ms unit-test floors where the fixed 250ms C-ABI fence dominates.
		carved := maxKVBudgetForHardCap(kvHardCapLimit)
		if policy.KVReservedFloor < 3*defaultEmbeddedKVFenceGraceMin {
			carved = max(policy.KVReservedFloor, carved)
		}
		if carved > 0 && carved < kvBudget {
			kvBudget = carved
		}
	}
	summary.KVGraceful = kvGraceful
	summary.KVStopBudget = kvBudget

	kvHardCap := embeddedKVStopHardCap(kvBudget)
	kvReport := runBoundedShutdownPhase(logger, shutdownPhaseEmbeddedKVStop, kvHardCap, func() error {
		if hooks.StopEmbeddedKV == nil {
			return nil
		}
		return hooks.StopEmbeddedKV(kvGraceful, kvBudget)
	})
	record(kvReport)

	// Phase 5: Final local cleanup, bounded within remaining TotalBudget and counted
	// in Clean. The temp-storage lock and guards are released only after a clean shutdown.
	allowDirUnlock := summary.Clean
	if hooks.PostDomainLocalClean != nil {
		cleanupBudget := max(time.Duration(0), time.Until(totalDeadline))
		if policy.LocalCleanupMax > 0 {
			cleanupBudget = min(cleanupBudget, policy.LocalCleanupMax)
		}
		cleanupBudget = max(cleanupBudget, minEmbeddedLocalCleanup)
		record(runBoundedShutdownPhase(logger, shutdownPhaseLocalCleanup, cleanupBudget, func() error {
			hooks.PostDomainLocalClean(allowDirUnlock)
			return nil
		}))
	}

	summary.TotalElapsed = time.Since(start)
	if summary.Clean {
		logger.Info("embedded graceful shutdown completed",
			zap.Duration("total-budget", policy.TotalBudget),
			zap.Duration("elapsed", summary.TotalElapsed),
			zap.Bool("no-quorum", summary.NoQuorumDetected))
	} else {
		logger.Error("embedded graceful shutdown finished uncleanly",
			zap.Duration("total-budget", policy.TotalBudget),
			zap.Duration("elapsed", summary.TotalElapsed),
			zap.Bool("no-quorum", summary.NoQuorumDetected),
			zap.Strings("timed-out-phases", summary.TimedOutPhases),
			zap.Error(summary.FirstErr))
	}
	return summary
}

func executeEmbeddedServerShutdown(svr *server.Server, storage kv.Storage, dom *domain.Domain, closeExtWorkload func()) embeddedShutdownSummary {
	cfg := config.GetGlobalConfig()
	configuredDrain := time.Duration(cfg.GracefulCloseConnectionsTimeout) * time.Second
	if deploymode.IsStarter() && svr.GetForceShutdown() {
		configuredDrain = 0
	}
	totalBudget, kvStopTimeout := configuredEmbeddedShutdownBudget()
	policy := buildEmbeddedShutdownPolicy(totalBudget, kvStopTimeout, configuredDrain)
	hasQuorum, voterAddrs := detectEmbeddedStoreQuorum(storage)
	if !hasQuorum {
		policy = applyNoQuorumEmbeddedShutdownCaps(policy)
		logutil.BgLogger().Warn("embedded shutdown detected no Raft store quorum; applying fast no-quorum phase caps",
			zap.Duration("total-budget", policy.TotalBudget),
			zap.Duration("no-quorum-kv-max", policy.NoQuorumKVMax))
	}
	var reprobeKVQuorum func(budget time.Duration) bool
	if len(voterAddrs) > 1 {
		reprobeKVQuorum = func(budget time.Duration) bool {
			return probeEmbeddedVoterAddrsQuorum(voterAddrs, budget, dialEmbeddedStoreTCP)
		}
	}

	return runEmbeddedShutdown(logutil.BgLogger(), policy, embeddedShutdownHooks{
		CloseHTTPAndListeners: func() error {
			// Cap graceful-wait-before-shutdown so the listeners close within
			// this phase; otherwise Server.Run keeps the process alive.
			svr.CloseWithin(policy.HTTPCloseMax / 2)
			resourcemanager.InstanceResourceManager.Stop()
			if closeExtWorkload != nil {
				closeExtWorkload()
			}
			return nil
		},
		DrainSQLClients: func(drainWait, cancelWait time.Duration) error {
			dom.StopAutoAnalyze()
			err := svr.DrainClientsWithin(drainWait, cancelWait)
			svr.KillSysProcesses()
			return err
		},
		CloseDomainAndStorage: func() error {
			plugin.Shutdown(context.Background())
			repository.StopRepository()
			topsql.Close()
			return closeDDLOwnerMgrDomainAndStorageWithErr(storage, dom)
		},
		PostDomainLocalClean: embeddedLocalCleanup,
		ReprobeKVQuorum:      reprobeKVQuorum,
		StopEmbeddedKV: func(graceful bool, timeout time.Duration) error {
			return stopEmbeddedTiKVWithBudget(graceful, timeout)
		},
	})
}

// embeddedLocalCleanup releases the temp-storage lock and the storage and
// memory guards only after a clean shutdown. After an unclean one, SQL or
// import work may still be running, so they stay armed until the process exits.
func embeddedLocalCleanup(allowDirUnlock bool) {
	if allowDirUnlock {
		disk.CleanUp()
		finalizeEmbeddedGuardsAfterStop(nil)
	} else {
		logutil.BgLogger().Warn("unclean embedded shutdown: keeping the temp-storage lock and storage guards until process exit")
	}
	closeStmtSummary()
	cgmon.StopCgroupMonitor()
}

func exitCodeForEmbeddedShutdown(sig os.Signal, clean bool, stopErr error) int {
	code := exitCodeForSignal(sig)
	if (!clean || stopErr != nil) && code == exitCodeOK {
		return exitCodeErr
	}
	return code
}
