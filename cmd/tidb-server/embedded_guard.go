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

type embeddedGuardInput struct {
	TotalMemBytes       uint64
	TiDBMemoryLimitSpec string
	GoMemLimitEnv       string
	TiDBTempDir         string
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
	return &result
}

func validateEmbeddedResourceGuard(in embeddedGuardInput) (embeddedGuardResult, error) {
	var res embeddedGuardResult
	if in.TotalMemBytes == 0 {
		return res, fmt.Errorf("embedded resource guard (P2): unable to determine container/host memory total")
	}
	res.TotalMemBytes = in.TotalMemBytes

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
	} else {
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
	if writeBufBytes > 0 && res.BlockCacheBytes+writeBufBytes > res.TiKVBudgetBytes {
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
		TiDBTmpStoragePath:  tmp.TempStoragePath,
		TiKVConfigFile:      tikvConfigFile,
		TiKVDataDirFlag:     tikvDataDir,
		IsCSE:               kerneltype.IsCSE(),
	}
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

func validateEmbeddedStoragePathsWithLimits(in embeddedGuardInput, cfg *tikvGuardTOML, limits embeddedWalkLimits) error {
	if in.TiDBTempDir == "" && in.TiDBTmpStoragePath == "" {
		return nil
	}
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
	for _, tmp := range []embeddedDirEntry{{"temp-dir", in.TiDBTempDir, in.TiDBTempDir}, {"tmp-storage-path", in.TiDBTmpStoragePath, in.TiDBTmpStoragePath}} {
		if tmp.path == "" {
			continue
		}
		spill, err := resolveEmbeddedDir(tmp.path)
		if err != nil {
			return fmt.Errorf("embedded resource guard: resolve TiDB %s %q: %w", tmp.name, tmp.raw, err)
		}
		spillDirs := []string{spill}
		if tmp.name == "tmp-storage-path" {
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

type embeddedSpillIndex struct {
	dirs          []string
	spillInfos    []embeddedNamedInfo
	ancestorInfos []embeddedNamedInfo
	stats         *embeddedStatCache
	dirMatchMemo  map[string]string
}

func buildEmbeddedSpillIndex(spillDirs []string, stats *embeddedStatCache) *embeddedSpillIndex {
	idx := &embeddedSpillIndex{
		dirs:         make([]string, 0, len(spillDirs)),
		stats:        stats,
		dirMatchMemo: make(map[string]string, 64),
	}
	seenDir := make(map[string]struct{}, len(spillDirs))
	seenAnc := make(map[string]struct{}, len(spillDirs)*4)
	for _, raw := range spillDirs {
		sp := filepath.Clean(raw)
		if _, dup := seenDir[sp]; dup {
			continue
		}
		seenDir[sp] = struct{}{}
		idx.dirs = append(idx.dirs, sp)
		if info, ok := stats.stat(sp); ok {
			idx.spillInfos = append(idx.spillInfos, embeddedNamedInfo{path: sp, info: info})
		}
		for dir := sp; ; dir = filepath.Dir(dir) {
			if _, seen := seenAnc[dir]; !seen {
				seenAnc[dir] = struct{}{}
				if info, ok := stats.stat(dir); ok {
					idx.ancestorInfos = append(idx.ancestorInfos, embeddedNamedInfo{path: sp, info: info})
				}
			}
			parent := filepath.Dir(dir)
			if dir == parent {
				break
			}
		}
	}
	return idx
}

func (idx *embeddedSpillIndex) dirOrAncestorMatchesSpill(cleanDir string) string {
	if hit, seen := idx.dirMatchMemo[cleanDir]; seen {
		return hit
	}
	if info, ok := idx.stats.stat(cleanDir); ok {
		for _, sp := range idx.spillInfos {
			if os.SameFile(sp.info, info) {
				idx.dirMatchMemo[cleanDir] = sp.path
				return sp.path
			}
		}
	}
	parent := filepath.Dir(cleanDir)
	if parent == cleanDir {
		idx.dirMatchMemo[cleanDir] = ""
		return ""
	}
	hit := idx.dirOrAncestorMatchesSpill(parent)
	idx.dirMatchMemo[cleanDir] = hit
	return hit
}

func (idx *embeddedSpillIndex) findOverlap(kvResolved string) (string, bool) {
	kv := filepath.Clean(kvResolved)
	for _, sp := range idx.dirs {
		if isSubPath(sp, kv) || isSubPath(kv, sp) {
			return sp, true
		}
	}
	if sp := idx.dirOrAncestorMatchesSpill(kv); sp != "" {
		return sp, true
	}
	if kvInfo, ok := idx.stats.stat(kv); ok {
		for _, anc := range idx.ancestorInfos {
			if os.SameFile(kvInfo, anc.info) {
				return anc.path, true
			}
		}
	}
	return "", false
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

// isSameDirOrAncestor reports whether an existing ancestor of target, or
// target itself, is the same directory as base. Unlike isSubPath it also
// catches a bind mount that exposes one directory under two paths.
func isSameDirOrAncestor(base, target string) bool {
	baseInfo, err := os.Stat(base)
	if err != nil {
		return false
	}
	for dir := target; ; dir = filepath.Dir(dir) {
		if info, err := os.Stat(dir); err == nil && os.SameFile(baseInfo, info) {
			return true
		}
		if dir == filepath.Dir(dir) {
			return false
		}
	}
}

func isSubPath(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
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
			cfCap, err := sumUnsharedCSECFBlockCaches(totalMem, cfg)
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
		isRaftV2 := strings.EqualFold(strings.TrimSpace(cfg.Storage.Engine), "partitioned-raft-kv")
		capacity := float64(blockCacheBytes)
		if blockCacheBytes == 0 {
			rate := embeddedClassicBlockCacheRatio
			if isRaftV2 {
				rate = embeddedRaftV2BlockCacheRatio
			}
			capacity = rate * total
		}
		limit = capacity / embeddedClassicBlockCacheRatio * embeddedDefaultTiKVMemoryRatio
		if isRaftV2 {
			writeBuf := float64(writeBufBytes)
			if writeBufBytes == 0 {
				writeBuf = math.Min(embeddedClassicWriteBufferRatio*total, float64(embeddedRaftV2MaxWriteBufferBytes))
			}
			limit = math.Max(limit, writeBuf/embeddedClassicWriteBufferRatio*embeddedDefaultTiKVMemoryRatio)
		}
	}
	return uint64(math.Round(math.Min(limit, total))), nil
}

// sumUnsharedCSECFBlockCaches adds the per-CF block caches CSE allocates with
// storage.block-cache.shared = false, using CSE's memory_limit_for_cf defaults.
func sumUnsharedCSECFBlockCaches(totalMem uint64, cfg *tikvGuardTOML) (uint64, error) {
	const mib = uint64(1 << 20)
	defaultFor := func(ratio float64, lo, hi uint64) uint64 {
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
					return totalMem * intPct / 100, nil
				}
			}
			pct, err := strconv.ParseFloat(pctStr, 64)
			if err != nil || pct <= 0 || pct > 100 || (strictSub100Pct && pct >= 100) {
				return 0, fmt.Errorf("invalid percentage %q", v)
			}
			return uint64(math.Round((pct / 100.0) * float64(totalMem))), nil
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
		return uint64(math.Round(num * mult)), nil
	default:
		return 0, fmt.Errorf("unsupported value type %T", raw)
	}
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
