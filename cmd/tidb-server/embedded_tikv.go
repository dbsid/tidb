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

package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/embedded"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
)

// Server labels that tell a proxy which TiKV store runs in this process.
const (
	storeAddrLabel = "tidb_one_store_addr"
	storeIDLabel   = "tidb_one_store_id"
)

// tidb-one: TiDB and TiKV in one process. The embedded TiKV starts when
// --tikv.addr is set; it joins the PD cluster given by --path.
var (
	embeddedTiKVConfig          = new(embedded.Config)
	embeddedTiKVReadyWait       *time.Duration
	embeddedTiKVStopTimeout     *time.Duration
	embeddedTiKVShutdownTimeout *time.Duration
	embeddedTiKVShutdownFlagSet *flag.FlagSet
	embeddedTiKVLocalCall       *bool
	embeddedTiKVMaxInFlight     *int64
	embeddedTiKVSyncWait        *time.Duration
	embeddedTiKVAllowOvercommit *bool
	embeddedTiKVStore           *embedded.Store
	embeddedTiKVStopOnce        sync.Once
	embeddedTiKVStopErr         error
)

func registerEmbeddedTiKVFlags(fset *flag.FlagSet) {
	c := embeddedTiKVConfig
	fset.StringVar(&c.ConfigFile, "tikv.config", "", "embedded TiKV: config file")
	fset.StringVar(&c.Addr, "tikv.addr", "", "embedded TiKV: gRPC listening address; setting it enables the embedded TiKV")
	fset.StringVar(&c.AdvertiseAddr, "tikv.advertise-addr", "", "embedded TiKV: advertised gRPC address")
	fset.StringVar(&c.StatusAddr, "tikv.status-addr", "", "embedded TiKV: status listening address")
	fset.StringVar(&c.AdvertiseStatusAddr, "tikv.advertise-status-addr", "", "embedded TiKV: advertised status address")
	fset.StringVar(&c.DataDir, "tikv.data-dir", "", "embedded TiKV: data directory")
	fset.StringVar(&c.LogFile, "tikv.log-file", "", "embedded TiKV: log file")
	fset.StringVar(&c.Labels, "tikv.labels", "", "embedded TiKV: store labels, k=v,k=v")
	fset.StringVar(&c.Capacity, "tikv.capacity", "", "embedded TiKV: store capacity")
	embeddedTiKVShutdownFlagSet = fset
	embeddedTiKVReadyWait = fset.Duration("tikv.ready-timeout", 10*time.Minute, "embedded TiKV: startup timeout")
	embeddedTiKVStopTimeout = fset.Duration("tikv.stop-timeout", time.Minute, "embedded TiKV: shutdown timeout")
	embeddedTiKVShutdownTimeout = fset.Duration("tikv.shutdown-timeout", defaultEmbeddedShutdownBudget,
		"embedded TiKV: coordinated total SIGTERM shutdown budget across HTTP, SQL drain, domain/storage close, and KV stop (or env TIDB_ONE_SHUTDOWN_BUDGET)")
	embeddedTiKVLocalCall = fset.Bool("tikv.local-call", true,
		"embedded TiKV: serve requests for the local store in process; false sends them over loopback gRPC (for comparison)")
	embeddedTiKVMaxInFlight = fset.Int64("tikv.local-max-inflight", embedded.DefaultMaxInFlight,
		"embedded TiKV: cap on in-flight local requests; requests above it use gRPC (0: no cap)")
	embeddedTiKVSyncWait = fset.Duration("tikv.local-sync-wait", embedded.DefaultSyncWait,
		"embedded TiKV: deprecated no-op (fast sync commands use the zero-protobuf C ABI directly)")
	embeddedTiKVAllowOvercommit = fset.Bool("tikv.allow-overcommit-memory", false,
		"embedded TiKV: bypass P2 startup check requiring tidb_server_memory_limit + tikv.memory-usage-limit <= 85% of container/host RAM (not for production)")
}

// preflightEmbeddedTiKV must run before disk.InitializeTempDir, which can
// delete existing files. Return nil for ordinary TiDB startup.
func preflightEmbeddedTiKV(cfg *config.Config) *embeddedGuardResult {
	// Always verify the linked static library identity, ABI layout, and baseline
	// capabilities before any spill/DDL/import directory cleanup can run, even on
	// --config-check or when --tikv.addr is omitted.
	engineInfo := mustVerifyEmbeddedEngineIdentity(kerneltype.IsCSE())
	c := embeddedTiKVConfig
	if c.Addr == "" {
		return nil
	}
	if cfg.Store != config.StoreTypeTiKV {
		fmt.Fprintln(os.Stderr, "embedded TiKV requires --store=tikv")
		os.Exit(exitCodeErr)
	}
	// Use the same cgroup-aware limit as the server, including under systemd.
	if err := memory.InitMemoryHook(); err != nil {
		fmt.Fprintln(os.Stderr, "embedded TiKV memory initialization failed:", err)
		os.Exit(exitCodeErr)
	}
	totalMem, err := memory.MemTotal()
	if err != nil {
		fmt.Fprintln(os.Stderr, "embedded TiKV failed to read total memory:", err)
		os.Exit(exitCodeErr)
	}
	in := buildEmbeddedGuardInput(cfg, totalMem, c.ConfigFile, c.DataDir)
	if in.IsCSE {
		if membership, err := os.ReadFile("/proc/self/cgroup"); err == nil {
			in.TotalMemBytes = cseMemoryTotal(totalMem, "/sys/fs/cgroup", string(membership))
		}
	}
	in.AllowOvercommit = *embeddedTiKVAllowOvercommit
	res := mustPassEmbeddedGuard(in)
	// Freeze percentage limits in bytes when SQL would use a larger leaf quota.
	if in.TotalMemBytes < totalMem && (res.SyncedTiDBLimitSpec == "25%" || strings.HasSuffix(strings.TrimSpace(in.TiDBMemoryLimitSpec), "%")) {
		res.SyncedTiDBLimitSpec = fmt.Sprint(res.TiDBBudgetBytes)
	}
	res.EngineInfo = engineInfo
	return res
}

// startEmbeddedTiKV starts the embedded TiKV and routes local requests to it.
// It must run before the TiKV storage is opened.
func startEmbeddedTiKV(guardRes *embeddedGuardResult) {
	if guardRes == nil {
		return
	}
	if len(guardRes.ProtectedDirs) > 0 {
		storageguard.RegisterStorageDirs(guardRes.ProtectedDirs)
	}
	memory.RegisterEmbeddedMemoryBudget(guardRes.TiKVBudgetBytes, guardRes.AllowOvercommit)
	c := embeddedTiKVConfig
	if guardRes.SyncedTiDBLimitSpec != "" {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.Instance.ServerMemoryLimit = guardRes.SyncedTiDBLimitSpec
		})
		if sv := variable.GetSysVar(vardef.TiDBServerMemoryLimit); sv != nil {
			tmp := *sv
			tmp.Value = guardRes.SyncedTiDBLimitSpec
			tmp.IsInitedFromConfig = true
			variable.RegisterSysVar(&tmp)
		}
		memory.ServerMemoryLimitOriginText.Store(guardRes.SyncedTiDBLimitSpec)
		memory.ServerMemoryLimit.Store(guardRes.TiDBBudgetBytes)
	}
	if guardRes.Overcommitted {
		logutil.BgLogger().Warn("combined memory budget exceeds limit; continuing due to --tikv.allow-overcommit-memory",
			zap.Float64("combined-ratio", guardRes.CombinedRatio))
	} else {
		logutil.BgLogger().Info("embedded resource guard (P2) passed",
			zap.String("tidb-budget", formatBytesIEC(guardRes.TiDBBudgetBytes)),
			zap.String("tikv-budget", formatBytesIEC(guardRes.TiKVBudgetBytes)),
			zap.String("total-mem", formatBytesIEC(guardRes.TotalMemBytes)),
			zap.Float64("combined-ratio", guardRes.CombinedRatio))
	}
	if kerneltype.IsCSE() {
		c.OneMemoryBytes = guardRes.TotalMemBytes
	}
	c.PDEndpoints = strings.Split(config.GetGlobalConfig().Path, ",")
	start := time.Now()
	logutil.BgLogger().Info("starting embedded TiKV", zap.Strings("args", c.Args()))
	s, err := embedded.Start(c, *embeddedTiKVReadyWait)
	if err != nil {
		logutil.BgLogger().Error("embedded TiKV failed to start", zap.Error(err))
		os.Exit(exitCodeErr)
	}
	embeddedTiKVStore = s
	s.SetMaxInFlight(*embeddedTiKVMaxInFlight)
	if *embeddedTiKVSyncWait > 0 {
		logutil.BgLogger().Warn(
			"embedded TiKV --tikv.local-sync-wait is deprecated and ignored; fast sync reads, locks, and coprocessor calls run directly over the zero-protobuf C ABI",
			zap.Duration("local-sync-wait", *embeddedTiKVSyncWait),
		)
	}
	s.SetSyncWait(*embeddedTiKVSyncWait)
	if *embeddedTiKVLocalCall {
		tikv.SetDefaultLocalStore(s)
	} else {
		logutil.BgLogger().Warn("embedded TiKV local call is disabled; local requests use gRPC")
	}
	// Publish the co-located store in the server labels (visible in
	// /info/all and the etcd topology) so a proxy can send a transaction to
	// the TiDB that runs next to the Region leader it touches.
	config.UpdateGlobal(func(conf *config.Config) {
		labels := make(map[string]string, len(conf.Labels)+2)
		for k, v := range conf.Labels {
			labels[k] = v
		}
		labels[storeAddrLabel] = s.Addr()
		labels[storeIDLabel] = strconv.FormatUint(s.StoreID(), 10)
		conf.Labels = labels
	})
	info := s.EngineInfo()
	logutil.BgLogger().Info("embedded TiKV is ready",
		zap.Uint64("store-id", s.StoreID()),
		zap.String("addr", s.Addr()),
		zap.String("engine", info.EngineName),
		zap.String("engine-git-hash", info.EngineGitHash),
		zap.Uint32("abi-version", info.ABIVersion),
		zap.Uint64("capabilities", info.Capabilities),
		zap.Duration("took", time.Since(start)))
}

func isEmbeddedTiKVActive() bool {
	return embeddedTiKVStore != nil
}

func configuredEmbeddedShutdownBudget() (time.Duration, time.Duration) {
	flagVal := defaultEmbeddedShutdownBudget
	if embeddedTiKVShutdownTimeout != nil {
		flagVal = *embeddedTiKVShutdownTimeout
	}
	explicit := false
	if embeddedTiKVShutdownFlagSet != nil {
		embeddedTiKVShutdownFlagSet.Visit(func(f *flag.Flag) {
			if f.Name == "tikv.shutdown-timeout" {
				explicit = true
			}
		})
	}
	stopTimeout := time.Minute
	if embeddedTiKVStopTimeout != nil {
		stopTimeout = *embeddedTiKVStopTimeout
	}
	return resolveEmbeddedShutdownBudget(flagVal, explicit, os.Getenv(embeddedShutdownBudgetEnv)), stopTimeout
}

// stopEmbeddedTiKV stops the embedded TiKV after TiDB has closed its storage.
func stopEmbeddedTiKV() error {
	stopTimeout := time.Minute
	if embeddedTiKVStopTimeout != nil {
		stopTimeout = *embeddedTiKVStopTimeout
	}
	err := stopEmbeddedTiKVWithBudget(true, stopTimeout)
	finalizeEmbeddedGuardsAfterStop(err)
	return err
}

func stopEmbeddedTiKVWithBudget(graceful bool, timeout time.Duration) error {
	// The guards are not cleared here: the coordinated shutdown clears them
	// only after every phase finished cleanly (embeddedLocalCleanup).
	embeddedTiKVStopOnce.Do(func() {
		if embeddedTiKVStore == nil {
			return
		}
		tikv.SetDefaultLocalStore(nil)
		if err := embeddedTiKVStore.Stop(graceful, timeout); err != nil {
			embeddedTiKVStopErr = err
			logutil.BgLogger().Error("embedded TiKV did not stop cleanly",
				zap.Bool("graceful", graceful),
				zap.Duration("timeout", timeout),
				zap.Error(err))
		}
	})
	return embeddedTiKVStopErr
}
