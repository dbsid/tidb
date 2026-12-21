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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/store/embedded"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"github.com/pingcap/tidb/pkg/util/memory"
)

const (
	// P2 embedded safety invariants: TiDB and embedded TiKV share one OS process
	// and cgroup memory limit. Without explicit caps their defaults (80% + 75%
	// = 155%) overcommit container RAM and trigger OOM kills.
	embeddedDefaultTiDBMemoryRatio   = 0.80
	embeddedDefaultTiKVMemoryRatio   = 0.75
	embeddedClassicBlockCacheRatio   = 0.45
	embeddedRaftV2BlockCacheRatio    = 0.30
	embeddedClassicWriteBufferRatio  = 0.20
	embeddedCSEBlockCacheRatio       = 0.35
	embeddedMaxCombinedMemoryRatio   = 0.85
	embeddedDefaultServerMemoryLabel = "80%"
	embeddedMinTiDBMemoryBytes       = uint64(512 << 20)
	// WRITE_BUFFER_MEMORY_LIMIT_MAX in TiKV src/config/mod.rs.
	embeddedRaftV2MaxWriteBufferBytes = uint64(8 << 30)

	embeddedDefaultMaxWalkDepth       = 32
	embeddedDefaultMaxStorageWalkDirs = 32768
	embeddedDefaultMaxSpillWalkDirs   = 8192
)

type embeddedWalkLimits struct {
	maxDepth       int
	maxStorageDirs int
	maxSpillDirs   int
}

var defaultEmbeddedWalkLimits = embeddedWalkLimits{
	maxDepth:       embeddedDefaultMaxWalkDepth,
	maxStorageDirs: embeddedDefaultMaxStorageWalkDirs,
	maxSpillDirs:   embeddedDefaultMaxSpillWalkDirs,
}

// embeddedPreflight runs before disk.InitializeTempDir and under
// --config-check. Builds without the embedded store replace it in tests to
// check that ordering without the static library.
var embeddedPreflight = preflightEmbeddedTiKV

// verifyEmbeddedEngineIdentity verifies that the linked libtikv_embed.a matches
// the Go binary flavor, ABI version, struct layout sizes, and baseline
// capabilities before any startup cleanup touches disk.
var verifyEmbeddedEngineIdentity = embedded.VerifyEngineIdentity

func mustVerifyEmbeddedEngineIdentity(expectCSE bool) embedded.EngineInfo {
	info, err := verifyEmbeddedEngineIdentity(expectCSE)
	if err != nil {
		fmt.Fprintln(os.Stderr, "embedded TiKV startup rejected by engine identity check:", err)
		os.Exit(exitCodeErr)
	}
	return info
}

type embeddedGuardInput struct {
	TotalMemBytes       uint64
	TiDBMemoryLimitSpec string
	GoMemLimitEnv       string
	TiDBTempDir         string
	TiDBIngestTempDir   string
	TiDBImportTempDir   string
	TiDBTmpStoragePath  string
	TiKVConfigFile      string
	TiKVDataDirFlag     string
	IsCSE               bool
	AllowOvercommit     bool
}

type embeddedGuardResult struct {
	TotalMemBytes       uint64
	TiDBBudgetBytes     uint64
	TiKVBudgetBytes     uint64
	BlockCacheBytes     uint64
	CombinedRatio       float64
	SyncedTiDBLimitSpec string
	Overcommitted       bool
	AllowOvercommit     bool
	ProtectedDirs       []storageguard.DirEntry
	EngineInfo          embedded.EngineInfo
}

type embeddedCFBlockCache struct {
	BlockCacheSize any `toml:"block-cache-size"`
}

type embeddedDBPaths struct {
	WALDir           string               `toml:"wal-dir"`
	InfoLogDir       string               `toml:"info-log-dir"`
	WriteBufferLimit any                  `toml:"write-buffer-limit"`
	DefaultCF        embeddedCFBlockCache `toml:"defaultcf"`
	WriteCF          embeddedCFBlockCache `toml:"writecf"`
	LockCF           embeddedCFBlockCache `toml:"lockcf"`
	Titan            struct {
		Dirname string `toml:"dirname"`
	} `toml:"titan"`
}

type tikvGuardTOML struct {
	MemoryUsageLimit     any     `toml:"memory-usage-limit"`
	MemoryUsageHighWater float64 `toml:"memory-usage-high-water"`
	Storage              struct {
		DataDir    string `toml:"data-dir"`
		Engine     string `toml:"engine"`
		BlockCache struct {
			Shared   *bool `toml:"shared"`
			Capacity any   `toml:"capacity"`
		} `toml:"block-cache"`
	} `toml:"storage"`
	RocksDB   embeddedDBPaths `toml:"rocksdb"`
	RaftDB    embeddedDBPaths `toml:"raftdb"`
	RaftStore struct {
		RaftDBPath string `toml:"raftdb-path"`
	} `toml:"raftstore"`
	RaftEngine struct {
		Dir      string `toml:"dir"`
		SpillDir string `toml:"spill-dir"`
	} `toml:"raft-engine"`
	RFEngine struct {
		WALSyncDir      string `toml:"wal-sync-dir"`
		WALSecondaryDir string `toml:"wal-secondary-dir"`
	} `toml:"rfengine"`
	KVEngine struct {
		ExtraDirs []string `toml:"extra-dirs"`
	} `toml:"kvengine"`
	Import struct {
		ImportDir string `toml:"import-dir"`
	} `toml:"import"`
	LogBackup struct {
		TempPath string `toml:"temp-path"`
	} `toml:"log-backup"`
	BackupStream struct {
		TempPath string `toml:"temp-path"`
	} `toml:"backup-stream"`
	Backup struct {
		TempPath string `toml:"temp-path"`
	} `toml:"backup"`
}

// mustPassEmbeddedGuard exits before startup changes any file when the
// embedded configuration is unsafe.
func mustPassEmbeddedGuard(in embeddedGuardInput) *embeddedGuardResult {
	result, err := validateEmbeddedResourceGuard(in)
	if err != nil {
		fmt.Fprintln(os.Stderr, "embedded TiKV startup rejected by P2 resource guard:", err)
		os.Exit(exitCodeErr)
	}
	if configCheck == nil || !*configCheck {
		storageguard.RegisterStorageDirs(result.ProtectedDirs)
		memory.RegisterEmbeddedMemoryBudget(result.TiKVBudgetBytes, result.AllowOvercommit)
	}
	return &result
}

func validateEmbeddedResourceGuard(in embeddedGuardInput) (embeddedGuardResult, error) {
	var res embeddedGuardResult
	if in.TotalMemBytes == 0 {
		return res, fmt.Errorf("embedded resource guard (P2): unable to determine container/host memory total")
	}
	res.TotalMemBytes = in.TotalMemBytes
	res.AllowOvercommit = in.AllowOvercommit

	// 1. Resolve TiKV memory limit, block-cache capacity, and data-dir from tikv.toml.
	var (
		kvCfg          tikvGuardTOML
		highWaterIsSet bool
	)
	if in.TiKVConfigFile != "" {
		raw, err := os.ReadFile(in.TiKVConfigFile)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): read --tikv.config %q: %w", in.TiKVConfigFile, err)
		}
		md, err := toml.Decode(string(raw), &kvCfg)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): parse --tikv.config %q: %w", in.TiKVConfigFile, err)
		}
		if err := validateEmbeddedEngineTOMLSections(md, in.TiKVConfigFile, in.IsCSE); err != nil {
			return res, err
		}
		highWaterIsSet = md.IsDefined("memory-usage-high-water")
	}

	res.ProtectedDirs = buildEmbeddedProtectedStorageDirs(in, &kvCfg)
	if err := validateEmbeddedStoragePaths(in, &kvCfg); err != nil {
		return res, err
	}

	// In both Classic TiKV and CSE, memory-usage-high-water is an eviction trigger
	// ratio on top of memory-usage-limit, never the memory budget itself.
	if highWaterIsSet && (math.IsNaN(kvCfg.MemoryUsageHighWater) || kvCfg.MemoryUsageHighWater <= 0 || kvCfg.MemoryUsageHighWater > 1.0) {
		return res, fmt.Errorf("embedded resource guard (P2): invalid tikv memory-usage-high-water %v: must be in (0, 1]", kvCfg.MemoryUsageHighWater)
	}

	var err error
	// CSE's memory-usage-limit is a ReadableSize without percentages.
	allowEnginePct := !in.IsCSE
	if kvCfg.Storage.BlockCache.Capacity != nil {
		// Both engines accept a percentage here (Classic ReadableSizeOrPercent,
		// CSE AbsoluteOrPercentSize).
		res.BlockCacheBytes, err = parseEmbeddedByteSpecWithMode(kvCfg.Storage.BlockCache.Capacity, in.TotalMemBytes, true, false)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid tikv storage.block-cache.capacity: %w", err)
		}
	}
	var writeBufBytes uint64
	if kvCfg.RocksDB.WriteBufferLimit != nil {
		writeBufBytes, err = parseEmbeddedByteSpecWithMode(kvCfg.RocksDB.WriteBufferLimit, in.TotalMemBytes, false, false)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid tikv rocksdb.write-buffer-limit: %w", err)
		}
	}

	if kvCfg.MemoryUsageLimit != nil {
		res.TiKVBudgetBytes, err = parseEmbeddedByteSpecWithMode(kvCfg.MemoryUsageLimit, in.TotalMemBytes, allowEnginePct, false)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid tikv memory-usage-limit: %w", err)
		}
		if res.TiKVBudgetBytes > in.TotalMemBytes {
			return res, fmt.Errorf(
				"embedded resource guard (P2): tikv memory-usage-limit (%s) exceeds container/host memory (%s)",
				formatBytesIEC(res.TiKVBudgetBytes), formatBytesIEC(in.TotalMemBytes),
			)
		}
	}

	if !in.IsCSE {
		// TiKV applies legacy CF settings first, even if the shared capacity
		// was also provided. An incomplete triple does not trigger conversion.
		db := &kvCfg.RocksDB
		raftV2 := strings.EqualFold(strings.TrimSpace(kvCfg.Storage.Engine), "partitioned-raft-kv")
		switch {
		case db.DefaultCF.BlockCacheSize != nil && db.WriteCF.BlockCacheSize != nil && db.LockCF.BlockCacheSize != nil:
			res.BlockCacheBytes, err = sumEmbeddedCFBlockCaches(in.TotalMemBytes, &kvCfg, false)
			if err != nil {
				return res, err
			}
		case kvCfg.Storage.BlockCache.Capacity == nil:
			rate := embeddedClassicBlockCacheRatio
			if raftV2 {
				rate = embeddedRaftV2BlockCacheRatio
			}
			res.BlockCacheBytes = uint64(float64(in.TotalMemBytes) * rate)
			if kvCfg.MemoryUsageLimit != nil {
				capped := uint64(float64(res.TiKVBudgetBytes) * (rate / embeddedDefaultTiKVMemoryRatio))
				res.BlockCacheBytes = min(res.BlockCacheBytes, capped)
			}
		}
		if raftV2 && db.WriteBufferLimit == nil {
			writeBufBytes = min(uint64(float64(in.TotalMemBytes)*embeddedClassicWriteBufferRatio), embeddedRaftV2MaxWriteBufferBytes)
		}
	}
	if kvCfg.MemoryUsageLimit == nil {
		res.TiKVBudgetBytes, err = estimateDefaultEmbeddedTiKVBudget(in.TotalMemBytes, in.IsCSE, &kvCfg, res.BlockCacheBytes, writeBufBytes)
		if err != nil {
			return res, err
		}
	}

	if res.BlockCacheBytes > 0 && res.BlockCacheBytes >= res.TiKVBudgetBytes {
		return res, fmt.Errorf(
			"embedded resource guard (P2): tikv storage.block-cache.capacity (%s) must be strictly less than tikv memory-usage-limit (%s)",
			formatBytesIEC(res.BlockCacheBytes), formatBytesIEC(res.TiKVBudgetBytes),
		)
	}
	if writeBufBytes > res.TiKVBudgetBytes-res.BlockCacheBytes {
		return res, fmt.Errorf(
			"embedded resource guard (P2): storage.block-cache.capacity (%s) + rocksdb.write-buffer-limit (%s) exceeds tikv memory-usage-limit (%s)",
			formatBytesIEC(res.BlockCacheBytes), formatBytesIEC(writeBufBytes), formatBytesIEC(res.TiKVBudgetBytes),
		)
	}

	// 2. Resolve effective TiDB memory budget.
	// Explicit tidb_server_memory_limit (other than the stock 80% default) takes
	// precedence; otherwise GOMEMLIMIT is used and synced into tidb_server_memory_limit
	// so TiDB's query memory arbitrator enforces the same embedded cap.
	tidbSpec := strings.TrimSpace(in.TiDBMemoryLimitSpec)
	goMemEnv := strings.TrimSpace(in.GoMemLimitEnv)
	isDefaultTiDBSpec := tidbSpec == "" || tidbSpec == "0" || tidbSpec == embeddedDefaultServerMemoryLabel
	if !isDefaultTiDBSpec {
		res.TiDBBudgetBytes, err = parseEmbeddedByteSpecWithMode(tidbSpec, in.TotalMemBytes, true, true)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid tidb_server_memory_limit %q: %w", tidbSpec, err)
		}
		res.TiDBBudgetBytes = clampEmbeddedTiDBMinBudget(res.TiDBBudgetBytes, in.TotalMemBytes)
		if !isNativeTiDBMemoryLimitSpec(tidbSpec, in.TotalMemBytes, res.TiDBBudgetBytes) {
			res.SyncedTiDBLimitSpec = strconv.FormatUint(res.TiDBBudgetBytes, 10)
		}
	} else if goMemEnv != "" && !strings.EqualFold(goMemEnv, "off") {
		res.TiDBBudgetBytes, err = parseEmbeddedByteSpec(goMemEnv, in.TotalMemBytes)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid GOMEMLIMIT %q: %w", goMemEnv, err)
		}
		res.TiDBBudgetBytes = clampEmbeddedTiDBMinBudget(res.TiDBBudgetBytes, in.TotalMemBytes)
		res.SyncedTiDBLimitSpec = strconv.FormatUint(res.TiDBBudgetBytes, 10)
	} else {
		res.TiDBBudgetBytes = clampEmbeddedTiDBMinBudget(
			uint64(math.Round(embeddedDefaultTiDBMemoryRatio*float64(in.TotalMemBytes))),
			in.TotalMemBytes,
		)
	}

	// 3. Enforce combined TiDB + TiKV memory budget <= 85% of container/host RAM.
	combined := res.TiDBBudgetBytes + res.TiKVBudgetBytes
	if combined < res.TiDBBudgetBytes {
		combined = math.MaxUint64
	}
	res.CombinedRatio = float64(combined) / float64(in.TotalMemBytes)
	maxCombined := uint64(math.Floor(embeddedMaxCombinedMemoryRatio * float64(in.TotalMemBytes)))
	res.Overcommitted = combined > maxCombined
	if res.Overcommitted && !in.AllowOvercommit {
		return res, fmt.Errorf(
			"embedded resource guard (P2): combined memory budget TiDB (%s) + TiKV (%s) = %s (%.1f%% of %s) exceeds %.0f%% limit (%s); set explicit [instance] tidb_server_memory_limit (or GOMEMLIMIT) and top-level tikv.toml memory-usage-limit whose sum is <= 85%% of container RAM",
			formatBytesIEC(res.TiDBBudgetBytes),
			formatBytesIEC(res.TiKVBudgetBytes),
			formatBytesIEC(combined),
			res.CombinedRatio*100,
			formatBytesIEC(in.TotalMemBytes),
			embeddedMaxCombinedMemoryRatio*100,
			formatBytesIEC(maxCombined),
		)
	}

	return res, nil
}

func validateEmbeddedEngineTOMLSections(md toml.MetaData, path string, isCSE bool) error {
	if !isCSE {
		for _, sec := range []string{"dfs", "kvengine", "rfengine"} {
			if md.IsDefined(sec) {
				return fmt.Errorf(
					"embedded resource guard: --tikv.config %q defines CSE section [%s], but this binary (tidb-one-tikv) was built without -tags tidbone_cse; use tidb-one-cse instead",
					path, sec,
				)
			}
		}
		return nil
	}
	for _, sec := range []string{"titan", "raft-engine"} {
		if md.IsDefined(sec) {
			return fmt.Errorf(
				"embedded resource guard: --tikv.config %q defines Classic TiKV section [%s], but this binary (tidb-one-cse) was built with -tags tidbone_cse; use tidb-one-tikv or a CSE config instead",
				path, sec,
			)
		}
	}
	return nil
}

func buildEmbeddedGuardInput(cfg *config.Config, totalMem uint64, tikvConfigFile, tikvDataDir string) embeddedGuardInput {
	// Match disk.InitializeTempDir without changing the base used by startup.
	tmp := *cfg
	tmp.UpdateTempStoragePath()
	return embeddedGuardInput{
		TotalMemBytes:       totalMem,
		TiDBMemoryLimitSpec: cfg.Instance.ServerMemoryLimit,
		GoMemLimitEnv:       os.Getenv("GOMEMLIMIT"),
		TiDBTempDir:         cfg.TempDir,
		TiDBIngestTempDir:   cfg.IngestTempDataDir(),
		TiDBImportTempDir:   cfg.ImportTempDataDir(),
		TiDBTmpStoragePath:  tmp.TempStoragePath,
		TiKVConfigFile:      tikvConfigFile,
		TiKVDataDirFlag:     tikvDataDir,
		IsCSE:               kerneltype.IsCSE(),
	}
}

func effectiveEmbeddedImportTempDir(in embeddedGuardInput) string {
	if in.TiDBImportTempDir != "" {
		return in.TiDBImportTempDir
	}
	if in.TiDBTempDir != "" && in.TiDBIngestTempDir != "" {
		const prefix = "tmp_ddl-"
		base := filepath.Base(in.TiDBIngestTempDir)
		if strings.HasPrefix(base, prefix) {
			if port, err := strconv.ParseUint(strings.TrimPrefix(base, prefix), 10, 32); err == nil {
				c := config.Config{TempDir: in.TiDBTempDir, Port: uint(port)}
				return c.ImportTempDataDir()
			}
		}
	}
	return ""
}

type embeddedDirEntry struct {
	name string
	raw  string
	path string
}

type resolvedEmbeddedDir struct {
	name     string
	raw      string
	resolved string
}

func validateEmbeddedStoragePaths(in embeddedGuardInput, cfg *tikvGuardTOML) error {
	return validateEmbeddedStoragePathsWithLimits(in, cfg, defaultEmbeddedWalkLimits)
}

func buildEmbeddedStorageEntries(in embeddedGuardInput, cfg *tikvGuardTOML) []embeddedDirEntry {
	// Both engines default to the working directory. Explicit raft and
	// WAL directories need not be under the effective storage.data-dir.
	// Concatenate with filepath.Separator rather than filepath.Join so
	// resolveEmbeddedDir walks components in order and follows symlinks
	// before applying "..".
	joinSub := func(base, sub string) string {
		return base + string(filepath.Separator) + sub
	}
	dataDir := in.TiKVDataDirFlag
	if dataDir == "" {
		dataDir = cfg.Storage.DataDir
	}
	if dataDir == "" {
		dataDir = "."
	}
	dbDir := joinSub(dataDir, "db")
	raftEntry := embeddedDirEntry{"data-dir/raft", joinSub(dataDir, "raft"), joinSub(dataDir, "raft")}
	if cfg.RaftStore.RaftDBPath != "" {
		raftEntry = embeddedDirEntry{"raftstore.raftdb-path", cfg.RaftStore.RaftDBPath, cfg.RaftStore.RaftDBPath}
	}
	rocksTitanEntry := embeddedDirEntry{"data-dir/db/titandb", joinSub(dbDir, "titandb"), joinSub(dbDir, "titandb")}
	if cfg.RocksDB.Titan.Dirname != "" {
		p := cfg.RocksDB.Titan.Dirname
		if !filepath.IsAbs(p) {
			p = joinSub(dbDir, p)
		}
		rocksTitanEntry = embeddedDirEntry{"rocksdb.titan.dirname", cfg.RocksDB.Titan.Dirname, p}
	}
	raftTitanEntry := embeddedDirEntry{raftEntry.name + "/titandb", joinSub(raftEntry.path, "titandb"), joinSub(raftEntry.path, "titandb")}
	if cfg.RaftDB.Titan.Dirname != "" {
		p := cfg.RaftDB.Titan.Dirname
		if !filepath.IsAbs(p) {
			p = joinSub(raftEntry.path, p)
		}
		raftTitanEntry = embeddedDirEntry{"raftdb.titan.dirname", cfg.RaftDB.Titan.Dirname, p}
	}
	var raftEngineEntry embeddedDirEntry
	switch {
	case cfg.RaftEngine.Dir != "":
		raftEngineEntry = embeddedDirEntry{"raft-engine.dir", cfg.RaftEngine.Dir, cfg.RaftEngine.Dir}
	case !in.IsCSE && cfg.RaftStore.RaftDBPath != "":
		// Classic TiKV inherits raftstore.raftdb-path/raft-engine when
		// raftstore.raftdb-path is explicit and raft-engine.dir is omitted.
		p := joinSub(cfg.RaftStore.RaftDBPath, "raft-engine")
		raftEngineEntry = embeddedDirEntry{"raftstore.raftdb-path/raft-engine", p, p}
	case !in.IsCSE:
		p := joinSub(dataDir, "raft-engine")
		raftEngineEntry = embeddedDirEntry{"data-dir/raft-engine", p, p}
	}
	importEntry := embeddedDirEntry{"data-dir/import", joinSub(dataDir, "import"), joinSub(dataDir, "import")}
	if cfg.Import.ImportDir != "" {
		importEntry = embeddedDirEntry{"import.import-dir", cfg.Import.ImportDir, cfg.Import.ImportDir}
	}
	expandDataDir := func(p string) string {
		if p == "" {
			return ""
		}
		return strings.ReplaceAll(p, "${data-dir}", dataDir)
	}
	storage := []embeddedDirEntry{
		{"data-dir", dataDir, dataDir},
		{"data-dir/db", dbDir, dbDir},
		{"data-dir/snap", joinSub(dataDir, "snap"), joinSub(dataDir, "snap")},
		{"data-dir/log-backup-temp", joinSub(dataDir, "log-backup-temp"), joinSub(dataDir, "log-backup-temp")},
		raftEntry,
		raftEngineEntry,
		{"rocksdb.wal-dir", cfg.RocksDB.WALDir, cfg.RocksDB.WALDir},
		{"raftdb.wal-dir", cfg.RaftDB.WALDir, cfg.RaftDB.WALDir},
		{"rocksdb.info-log-dir", cfg.RocksDB.InfoLogDir, cfg.RocksDB.InfoLogDir},
		{"raftdb.info-log-dir", cfg.RaftDB.InfoLogDir, cfg.RaftDB.InfoLogDir},
		rocksTitanEntry,
		raftTitanEntry,
		{"raft-engine.spill-dir", cfg.RaftEngine.SpillDir, cfg.RaftEngine.SpillDir},
		{"rfengine.wal-sync-dir", cfg.RFEngine.WALSyncDir, expandDataDir(cfg.RFEngine.WALSyncDir)},
		{"rfengine.wal-secondary-dir", cfg.RFEngine.WALSecondaryDir, expandDataDir(cfg.RFEngine.WALSecondaryDir)},
		importEntry,
		{"log-backup.temp-path", cfg.LogBackup.TempPath, cfg.LogBackup.TempPath},
		{"backup-stream.temp-path", cfg.BackupStream.TempPath, cfg.BackupStream.TempPath},
		{"backup.temp-path", cfg.Backup.TempPath, cfg.Backup.TempPath},
	}
	if !in.IsCSE {
		storage = append(storage, embeddedDirEntry{"data-dir/tablets", joinSub(dataDir, "tablets"), joinSub(dataDir, "tablets")})
	}
	for _, path := range cfg.KVEngine.ExtraDirs {
		storage = append(storage, embeddedDirEntry{"kvengine.extra-dirs", path, path})
	}
	return storage
}

func buildEmbeddedProtectedStorageDirs(in embeddedGuardInput, cfg *tikvGuardTOML) []storageguard.DirEntry {
	entries := buildEmbeddedStorageEntries(in, cfg)
	out := make([]storageguard.DirEntry, 0, len(entries))
	for _, e := range entries {
		if e.path == "" {
			continue
		}
		path := e.path
		if !filepath.IsAbs(path) {
			if cwd, err := os.Getwd(); err == nil {
				path = cwd + string(filepath.Separator) + path
			}
		}
		out = append(out, storageguard.DirEntry{
			Name: e.name,
			Raw:  e.raw,
			Path: path,
		})
	}
	return out
}

func validateEmbeddedStoragePathsWithLimits(in embeddedGuardInput, cfg *tikvGuardTOML, limits embeddedWalkLimits) error {
	importTempDir := effectiveEmbeddedImportTempDir(in)
	if in.TiDBTempDir == "" && in.TiDBIngestTempDir == "" && importTempDir == "" && in.TiDBTmpStoragePath == "" {
		return nil
	}
	storage := buildEmbeddedStorageEntries(in, cfg)

	roots := make([]resolvedEmbeddedDir, 0, len(storage))
	for _, kv := range storage {
		if kv.path == "" {
			continue
		}
		path, err := resolveEmbeddedDir(kv.path)
		if err != nil {
			return fmt.Errorf("embedded resource guard: resolve TiKV %s %q: %w", kv.name, kv.raw, err)
		}
		roots = append(roots, resolvedEmbeddedDir{kv.name, kv.raw, path})
	}
	resolvedStorage := make([]resolvedEmbeddedDir, len(roots), len(roots)+16)
	copy(resolvedStorage, roots)
	seenOut := make(map[string]struct{}, len(roots)+16)
	for _, r := range roots {
		seenOut[filepath.Clean(r.resolved)] = struct{}{}
	}
	visitedRemaining := make(map[string]int, len(roots)+16)
	walkedDirs := 0
	// Walk specific child roots (e.g. data-dir/db, data-dir/raft) before generic
	// data-dir so nested overlaps report the specific storage root and receive
	// the full depth budget from that root, while remaining-depth deduplication
	// avoids redundant rescans unless a later root has deeper remaining budget.
	walkOrder := make([]resolvedEmbeddedDir, 0, len(roots))
	if len(roots) > 1 && roots[0].name == "data-dir" {
		walkOrder = append(walkOrder, roots[1:]...)
		walkOrder = append(walkOrder, roots[0])
	} else {
		walkOrder = append(walkOrder, roots...)
	}
	for _, root := range walkOrder {
		if err := collectEmbeddedSubDirs(
			root.name, root.raw, root.resolved,
			true, limits.maxDepth, limits,
			&walkedDirs, visitedRemaining, seenOut, &resolvedStorage,
		); err != nil {
			return err
		}
	}

	stats := newEmbeddedStatCache()
	// The temp-dir base can be shared. Walk only the instance-specific
	// cleanup roots, including bind mounts and links below them.
	for _, tmp := range []embeddedDirEntry{
		{"temp-dir", in.TiDBTempDir, in.TiDBTempDir},
		{"DDL ingest", in.TiDBIngestTempDir, in.TiDBIngestTempDir},
		{"IMPORT INTO", importTempDir, importTempDir},
		{"tmp-storage-path", in.TiDBTmpStoragePath, in.TiDBTmpStoragePath},
	} {
		if tmp.path == "" {
			continue
		}
		spill, err := resolveEmbeddedDir(tmp.path)
		if err != nil {
			return fmt.Errorf("embedded resource guard: resolve TiDB %s %q: %w", tmp.name, tmp.raw, err)
		}
		spillDirs := []string{spill}
		if tmp.name != "temp-dir" {
			spillDirs, err = collectExistingSpillSubDirs(tmp.name, tmp.raw, spill, limits.maxDepth, limits.maxSpillDirs)
			if err != nil {
				return err
			}
		}
		idx := buildEmbeddedSpillIndex(spillDirs, stats)
		for _, kv := range resolvedStorage {
			if sp, ok := idx.findOverlap(kv.resolved); ok {
				return fmt.Errorf("embedded resource guard: TiDB %s (%s) overlaps embedded TiKV %s (%s); place TiDB temporary directories outside embedded storage",
					tmp.name, describeEmbeddedDir(tmp.raw, sp), kv.name, describeEmbeddedDir(kv.raw, kv.resolved))
			}
		}
	}
	return nil
}

type embeddedStatCache struct {
	byPath map[string]embeddedStatEntry
}

type embeddedStatEntry struct {
	info os.FileInfo
	ok   bool
}

func newEmbeddedStatCache() *embeddedStatCache {
	return &embeddedStatCache{byPath: make(map[string]embeddedStatEntry, 64)}
}

func (c *embeddedStatCache) stat(cleanPath string) (os.FileInfo, bool) {
	if e, seen := c.byPath[cleanPath]; seen {
		return e.info, e.ok
	}
	info, err := os.Stat(cleanPath)
	e := embeddedStatEntry{info: info, ok: err == nil}
	c.byPath[cleanPath] = e
	return e.info, e.ok
}

type embeddedNamedInfo struct {
	path string
	info os.FileInfo
}

// Index both path and identity. A path may not exist on first boot, and
// distinct paths may name the same directory through a bind mount.
type embeddedDirIndex struct {
	paths map[string]string
	byID  map[[2]uint64][]embeddedNamedInfo
}

func newEmbeddedDirIndex() embeddedDirIndex {
	return embeddedDirIndex{
		paths: make(map[string]string),
		byID:  make(map[[2]uint64][]embeddedNamedInfo),
	}
}

func (idx embeddedDirIndex) add(path, spill string, stats *embeddedStatCache) {
	idx.paths[path] = spill
	if info, ok := stats.stat(path); ok {
		key := embeddedIdentityKey(info)
		idx.byID[key] = append(idx.byID[key], embeddedNamedInfo{path: spill, info: info})
	}
}

func (idx embeddedDirIndex) lookup(path string, stats *embeddedStatCache) string {
	if sp := idx.paths[path]; sp != "" {
		return sp
	}
	if info, ok := stats.stat(path); ok {
		for _, candidate := range idx.byID[embeddedIdentityKey(info)] {
			if os.SameFile(info, candidate.info) {
				return candidate.path
			}
		}
	}
	return ""
}

type embeddedSpillIndex struct {
	dirs         embeddedDirIndex
	ancestors    embeddedDirIndex
	stats        *embeddedStatCache
	dirMatchMemo map[string]string
}

func buildEmbeddedSpillIndex(spillDirs []string, stats *embeddedStatCache) *embeddedSpillIndex {
	idx := &embeddedSpillIndex{
		dirs:         newEmbeddedDirIndex(),
		ancestors:    newEmbeddedDirIndex(),
		stats:        stats,
		dirMatchMemo: make(map[string]string, 64),
	}
	for _, raw := range spillDirs {
		sp := filepath.Clean(raw)
		if idx.dirs.paths[sp] != "" {
			continue
		}
		idx.dirs.add(sp, sp, stats)
		for dir := sp; idx.ancestors.paths[dir] == ""; dir = filepath.Dir(dir) {
			idx.ancestors.add(dir, sp, stats)
		}
	}
	return idx
}

func (idx *embeddedSpillIndex) dirOrAncestorMatchesSpill(cleanDir string) string {
	if hit, seen := idx.dirMatchMemo[cleanDir]; seen {
		return hit
	}
	hit := idx.dirs.lookup(cleanDir, idx.stats)
	if parent := filepath.Dir(cleanDir); hit == "" && parent != cleanDir {
		hit = idx.dirOrAncestorMatchesSpill(parent)
	}
	idx.dirMatchMemo[cleanDir] = hit
	return hit
}

func (idx *embeddedSpillIndex) findOverlap(kvResolved string) (string, bool) {
	kv := filepath.Clean(kvResolved)
	if sp := idx.dirOrAncestorMatchesSpill(kv); sp != "" {
		return sp, true
	}
	sp := idx.ancestors.lookup(kv, idx.stats)
	return sp, sp != ""
}

// collectEmbeddedSubDirs inspects existing subdirectories and symlinks under a
// resolved storage directory so nested symlinks or bind-mounted subdirectories
// pointing into TiDB temporary storage are rejected before spill cleanup.
// Regular SST/WAL files are skipped via DirEntry.Type() without extra stats.
// Any incomplete traversal (depth limit, directory budget, or read/stat error)
// fails closed before disk.InitializeTempDir can delete files.
func collectEmbeddedSubDirs(
	name, rawDir, resolvedDir string,
	isRoot bool,
	remDepth int,
	limits embeddedWalkLimits,
	walked *int,
	visitedRemaining map[string]int,
	seenOut map[string]struct{},
	out *[]resolvedEmbeddedDir,
) error {
	clean := filepath.Clean(resolvedDir)
	if prevRem, seen := visitedRemaining[clean]; seen && prevRem >= remDepth {
		return nil
	}
	info, err := os.Lstat(clean)
	if err != nil {
		if isRoot && os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("embedded resource guard: stat TiKV %s %q: %w", name, rawDir, err)
	}
	if !info.IsDir() {
		return nil
	}
	if _, seen := visitedRemaining[clean]; !seen {
		if *walked >= limits.maxStorageDirs {
			return fmt.Errorf(
				"embedded resource guard: cannot verify TiKV %s %q before spill cleanup: directory scan budget (%d directories) exhausted at %q",
				name, rawDir, limits.maxStorageDirs, rawDir,
			)
		}
		*walked++
	}
	visitedRemaining[clean] = remDepth
	entries, err := os.ReadDir(clean)
	if err != nil {
		return fmt.Errorf("embedded resource guard: read TiKV %s %q: %w", name, rawDir, err)
	}
	for _, entry := range entries {
		typ := entry.Type()
		if typ&os.ModeSymlink == 0 && !typ.IsDir() {
			continue
		}
		childRaw := rawDir + string(filepath.Separator) + entry.Name()
		if remDepth <= 0 {
			return fmt.Errorf(
				"embedded resource guard: cannot verify TiKV %s %q before spill cleanup: directory tree exceeds scan depth limit (%d) at %q",
				name, rawDir, limits.maxDepth, childRaw,
			)
		}
		childPath := filepath.Join(clean, entry.Name())
		if typ&os.ModeSymlink != 0 {
			resolvedChild, err := resolveEmbeddedDir(childPath)
			if err != nil {
				return fmt.Errorf("embedded resource guard: resolve TiKV %s %q: %w", name, childRaw, err)
			}
			cleanTarget := filepath.Clean(resolvedChild)
			if _, recorded := seenOut[cleanTarget]; !recorded {
				seenOut[cleanTarget] = struct{}{}
				*out = append(*out, resolvedEmbeddedDir{name, childRaw, resolvedChild})
			}
			if err := collectEmbeddedSubDirs(name, childRaw, resolvedChild, false, remDepth-1, limits, walked, visitedRemaining, seenOut, out); err != nil {
				return err
			}
			continue
		}
		cleanChild := filepath.Clean(childPath)
		if _, recorded := seenOut[cleanChild]; !recorded {
			seenOut[cleanChild] = struct{}{}
			*out = append(*out, resolvedEmbeddedDir{name, childRaw, childPath})
		}
		if err := collectEmbeddedSubDirs(name, childRaw, childPath, false, remDepth-1, limits, walked, visitedRemaining, seenOut, out); err != nil {
			return err
		}
	}
	return nil
}

// collectExistingSpillSubDirs returns spill itself plus existing subdirectories
// and resolved symlink targets inside tmp-storage-path so a bind mount of an
// embedded storage directory placed inside tmp-storage-path is caught before
// disk.InitializeTempDir removes tmp-storage-path entries. Fails closed on
// read errors, broken symlinks, or exceeded scan budgets.
func collectExistingSpillSubDirs(name, rawSpill, spill string, maxDepth, maxDirs int) ([]string, error) {
	cleanSpill := filepath.Clean(spill)
	info, err := os.Lstat(cleanSpill)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{cleanSpill}, nil
		}
		return nil, fmt.Errorf("embedded resource guard: stat TiDB %s %q: %w", name, rawSpill, err)
	}
	if !info.IsDir() {
		return []string{cleanSpill}, nil
	}
	out := []string{cleanSpill}
	type item struct {
		dir   string
		raw   string
		depth int
	}
	visited := map[string]struct{}{cleanSpill: {}}
	walkedDirs := 1
	queue := []item{{cleanSpill, rawSpill, 0}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		entries, err := os.ReadDir(cur.dir)
		if err != nil {
			return nil, fmt.Errorf("embedded resource guard: read TiDB %s %q: %w", name, cur.raw, err)
		}
		for _, entry := range entries {
			typ := entry.Type()
			if typ&os.ModeSymlink == 0 && !typ.IsDir() {
				continue
			}
			childRaw := cur.raw + string(filepath.Separator) + entry.Name()
			if cur.depth >= maxDepth {
				return nil, fmt.Errorf(
					"embedded resource guard: cannot verify TiDB %s %q before spill cleanup: directory tree exceeds scan depth limit (%d) at %q",
					name, rawSpill, maxDepth, childRaw,
				)
			}
			child := filepath.Join(cur.dir, entry.Name())
			if typ&os.ModeSymlink != 0 {
				target, err := resolveEmbeddedDir(child)
				if err != nil {
					return nil, fmt.Errorf("embedded resource guard: resolve TiDB %s %q: %w", name, childRaw, err)
				}
				cleanTarget := filepath.Clean(target)
				out = append(out, cleanTarget)
				targetInfo, statErr := os.Lstat(cleanTarget)
				if statErr != nil {
					if os.IsNotExist(statErr) {
						continue
					}
					return nil, fmt.Errorf("embedded resource guard: stat TiDB %s %q: %w", name, childRaw, statErr)
				}
				if targetInfo.IsDir() {
					if _, seen := visited[cleanTarget]; !seen {
						if walkedDirs >= maxDirs {
							return nil, fmt.Errorf(
								"embedded resource guard: cannot verify TiDB %s %q before spill cleanup: directory scan budget (%d directories) exhausted at %q",
								name, rawSpill, maxDirs, childRaw,
							)
						}
						visited[cleanTarget] = struct{}{}
						walkedDirs++
						queue = append(queue, item{cleanTarget, childRaw, cur.depth + 1})
					}
				}
				continue
			}
			clean := filepath.Clean(child)
			if _, seen := visited[clean]; seen {
				continue
			}
			if walkedDirs >= maxDirs {
				return nil, fmt.Errorf(
					"embedded resource guard: cannot verify TiDB %s %q before spill cleanup: directory scan budget (%d directories) exhausted at %q",
					name, rawSpill, maxDirs, childRaw,
				)
			}
			visited[clean] = struct{}{}
			walkedDirs++
			out = append(out, clean)
			queue = append(queue, item{clean, childRaw, cur.depth + 1})
		}
	}
	return out, nil
}

// Resolve existing links without creating directories during --config-check.
// Walk components in order so ".." after a symlink follows its actual target.
// Missing directories are normal on first boot, but a broken link is not.
func resolveEmbeddedDir(path string) (string, error) {
	if !filepath.IsAbs(path) {
		cwd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		path = cwd + string(filepath.Separator) + path
	}
	vol := filepath.VolumeName(path)
	resolved := vol + string(filepath.Separator)
	for _, part := range strings.Split(path[len(vol):], string(filepath.Separator)) {
		resolved = filepath.Join(resolved, part)
		info, err := os.Lstat(resolved)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			resolved, err = filepath.EvalSymlinks(resolved)
			if err != nil {
				return "", err
			}
		}
	}
	return resolved, nil
}

// describeEmbeddedDir shows how a configured directory was resolved, such
// as the working directory for the default TiKV data-dir ".".
func describeEmbeddedDir(raw, resolved string) string {
	if raw == resolved {
		return strconv.Quote(raw)
	}
	return fmt.Sprintf("%q resolved to %q", raw, resolved)
}

// estimateDefaultEmbeddedTiKVBudget mirrors how the engine derives
// memory-usage-limit when tikv.toml omits it:
//
//   - Classic TiKV (src/config/mod.rs): capacity / BLOCK_CACHE_RATE (0.45) *
//     0.75, where an omitted capacity defaults to 45% of memory (30% for
//     partitioned-raft-kv). partitioned-raft-kv also takes the larger of that
//     and write-buffer-limit / 0.2 * 0.75, with write-buffer-limit defaulting
//     to min(20% of memory, 8GiB). storage.block-cache.shared is deprecated:
//     the cache is always shared.
//   - CSE (src/config.rs): with a shared cache, an absolute capacity gives
//     capacity / BLOCK_CACHE_RATE (0.35) * 0.75 and a percentage or omitted
//     capacity gives 75% of memory; with shared = false, the per-CF caches
//     replace the capacity.
//
// Both engines cap the derived limit at the container/host memory.
func estimateDefaultEmbeddedTiKVBudget(totalMem uint64, isCSE bool, cfg *tikvGuardTOML, blockCacheBytes, writeBufBytes uint64) (uint64, error) {
	total := float64(totalMem)
	var limit float64
	if isCSE {
		switch {
		case cfg.Storage.BlockCache.Shared != nil && !*cfg.Storage.BlockCache.Shared:
			cfCap, err := sumEmbeddedCFBlockCaches(totalMem, cfg, true)
			if err != nil {
				return 0, err
			}
			limit = float64(cfCap) / embeddedCSEBlockCacheRatio * embeddedDefaultTiKVMemoryRatio
		case blockCacheBytes > 0 && !isEmbeddedPercentSpec(cfg.Storage.BlockCache.Capacity):
			limit = float64(blockCacheBytes) / embeddedCSEBlockCacheRatio * embeddedDefaultTiKVMemoryRatio
		default:
			limit = embeddedDefaultTiKVMemoryRatio * total
		}
	} else {
		limit = float64(blockCacheBytes) / embeddedClassicBlockCacheRatio * embeddedDefaultTiKVMemoryRatio
		if strings.EqualFold(strings.TrimSpace(cfg.Storage.Engine), "partitioned-raft-kv") {
			limit = math.Max(limit, float64(writeBufBytes)/embeddedClassicWriteBufferRatio*embeddedDefaultTiKVMemoryRatio)
		}
		return uint64(math.Min(limit, total)), nil
	}
	return uint64(math.Round(math.Min(limit, total))), nil
}

// Classic adds the optional raftdb cache only when specified. CSE uses
// memory_limit_for_cf defaults for all unspecified unshared caches.
func sumEmbeddedCFBlockCaches(totalMem uint64, cfg *tikvGuardTOML, isCSE bool) (uint64, error) {
	const mib = uint64(1 << 20)
	defaultFor := func(ratio float64, lo, hi uint64) uint64 {
		if !isCSE {
			return 0
		}
		v := uint64(float64(totalMem) * ratio)
		v = min(max(v, lo), hi)
		return v / mib * mib
	}
	resolveCF := func(label string, raw any, fallback uint64) (uint64, error) {
		if raw == nil {
			return fallback, nil
		}
		v, err := parseEmbeddedByteSpecWithMode(raw, totalMem, false, false)
		if err != nil {
			return 0, fmt.Errorf("embedded resource guard (P2): invalid tikv %s: %w", label, err)
		}
		return v, nil
	}
	var sum uint64
	for _, cf := range []struct {
		label    string
		raw      any
		fallback uint64
	}{
		{"rocksdb.defaultcf.block-cache-size", cfg.RocksDB.DefaultCF.BlockCacheSize, defaultFor(0.25, 0, math.MaxUint64)},
		{"rocksdb.writecf.block-cache-size", cfg.RocksDB.WriteCF.BlockCacheSize, defaultFor(0.15, 0, math.MaxUint64)},
		{"rocksdb.lockcf.block-cache-size", cfg.RocksDB.LockCF.BlockCacheSize, defaultFor(0.02, 256*mib, 1024*mib)},
		{"raftdb.defaultcf.block-cache-size", cfg.RaftDB.DefaultCF.BlockCacheSize, defaultFor(0.02, 256*mib, 2048*mib)},
	} {
		v, err := resolveCF(cf.label, cf.raw, cf.fallback)
		if err != nil {
			return 0, err
		}
		if v > math.MaxUint64-sum {
			return 0, fmt.Errorf("embedded resource guard (P2): tikv CF block cache sizes overflow")
		}
		sum += v
	}
	return sum, nil
}

// isEmbeddedPercentSpec reports whether a size from tikv.toml is a percentage.
func isEmbeddedPercentSpec(raw any) bool {
	s, ok := raw.(string)
	return ok && strings.HasSuffix(strings.TrimSpace(s), "%")
}

func clampEmbeddedTiDBMinBudget(budget, totalMem uint64) uint64 {
	if budget > 0 && budget < embeddedMinTiDBMemoryBytes && totalMem >= embeddedMinTiDBMemoryBytes {
		return embeddedMinTiDBMemoryBytes
	}
	return budget
}

// isNativeTiDBMemoryLimitSpec reports whether TiDB's sysvar parser
// (parseMemoryLimit in pkg/sessionctx/variable/varsutil.go) natively parses s
// to the same effective budget without clamping or decimal/unit rejection.
func isNativeTiDBMemoryLimitSpec(s string, totalMem, effectiveBudget uint64) bool {
	if effectiveBudget < embeddedMinTiDBMemoryBytes {
		return false
	}
	if strings.HasSuffix(s, "%") {
		num := strings.TrimSuffix(s, "%")
		pct, err := strconv.ParseUint(num, 10, 64)
		if err != nil || pct == 0 || pct >= 100 || strconv.FormatUint(pct, 10) != num {
			return false
		}
		native := totalMem * pct / 100
		return native >= embeddedMinTiDBMemoryBytes && native == effectiveBudget
	}
	for _, u := range []struct {
		suffix string
		shift  uint
	}{
		{"KiB", 10}, {"KB", 10},
		{"MiB", 20}, {"MB", 20},
		{"GiB", 30}, {"GB", 30},
		{"TiB", 40}, {"TB", 40},
		{"", 0},
	} {
		if !strings.HasSuffix(s, u.suffix) {
			continue
		}
		num := strings.TrimSuffix(s, u.suffix)
		val, err := strconv.ParseUint(num, 10, 64)
		if err != nil || val == 0 || strconv.FormatUint(val, 10) != num {
			return false
		}
		if u.shift > 0 && val > math.MaxUint64>>u.shift {
			return false
		}
		bytes := val << u.shift
		return bytes >= embeddedMinTiDBMemoryBytes && bytes == effectiveBudget
	}
	return false
}

func parseEmbeddedByteSpec(raw any, totalMem uint64) (uint64, error) {
	return parseEmbeddedByteSpecWithMode(raw, totalMem, true, false)
}

func parseEmbeddedByteSpecWithMode(raw any, totalMem uint64, allowPercent, strictSub100Pct bool) (uint64, error) {
	switch v := raw.(type) {
	case int64:
		if v <= 0 {
			return 0, fmt.Errorf("must be positive, got %d", v)
		}
		return uint64(v), nil
	case uint64:
		if v == 0 {
			return 0, fmt.Errorf("must be positive, got 0")
		}
		return v, nil
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return 0, fmt.Errorf("empty size")
		}
		if strings.HasSuffix(s, "%") {
			if !allowPercent {
				return 0, fmt.Errorf("percentage %q is not supported by this engine; use an explicit byte size", v)
			}
			pctStr := strings.TrimSpace(strings.TrimSuffix(s, "%"))
			if strictSub100Pct {
				if intPct, err := strconv.ParseUint(pctStr, 10, 64); err == nil && intPct > 0 && intPct < 100 && strconv.FormatUint(intPct, 10) == pctStr {
					n := totalMem/100*intPct + totalMem%100*intPct/100
					if n == 0 {
						return 0, fmt.Errorf("percentage %q resolves to zero bytes", v)
					}
					return n, nil
				}
			}
			pct, err := strconv.ParseFloat(pctStr, 64)
			if err != nil || math.IsNaN(pct) || pct <= 0 || pct > 100 || (strictSub100Pct && pct >= 100) {
				return 0, fmt.Errorf("invalid percentage %q", v)
			}
			return checkedEmbeddedBytes((pct / 100.0) * float64(totalMem))
		}
		// Split numeric prefix and unit suffix (supports decimal values like 3.5GiB).
		idx := 0
		for idx < len(s) && ((s[idx] >= '0' && s[idx] <= '9') || s[idx] == '.') {
			idx++
		}
		if idx == 0 {
			return 0, fmt.Errorf("invalid byte size %q", v)
		}
		num, err := strconv.ParseFloat(s[:idx], 64)
		if err != nil || num <= 0 || math.IsNaN(num) || math.IsInf(num, 0) {
			return 0, fmt.Errorf("invalid byte size %q", v)
		}
		unit := strings.ToLower(strings.TrimSpace(s[idx:]))
		var mult float64
		switch unit {
		case "", "b":
			mult = 1
		case "k", "kb", "ki", "kib":
			mult = 1024
		case "m", "mb", "mi", "mib":
			mult = 1024 * 1024
		case "g", "gb", "gi", "gib":
			mult = 1024 * 1024 * 1024
		case "t", "tb", "ti", "tib":
			mult = 1024 * 1024 * 1024 * 1024
		default:
			return 0, fmt.Errorf("unknown byte unit %q in %q", unit, v)
		}
		return checkedEmbeddedBytes(num * mult)
	default:
		return 0, fmt.Errorf("unsupported value type %T", raw)
	}
}

// Zero can disable the runtime memory limit. Reject sub-byte or overflowing
// sizes before converting them to uint64 or syncing them to the sysvar.
func checkedEmbeddedBytes(bytes float64) (uint64, error) {
	if bytes < 1 || bytes >= float64(math.MaxUint64) || math.IsNaN(bytes) {
		return 0, fmt.Errorf("size must be at least one byte and fit in uint64")
	}
	return uint64(math.Round(bytes)), nil
}

func formatBytesIEC(b uint64) string {
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case b >= gib:
		return fmt.Sprintf("%.2fGiB", float64(b)/float64(gib))
	case b >= mib:
		return fmt.Sprintf("%.1fMiB", float64(b)/float64(mib))
	case b >= kib:
		return fmt.Sprintf("%.1fKiB", float64(b)/float64(kib))
	default:
		return fmt.Sprintf("%dB", b)
	}
}
