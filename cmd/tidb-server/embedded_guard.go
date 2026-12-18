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
	embeddedMaxCombinedMemoryRatio   = 0.85
	embeddedDefaultServerMemoryLabel = "80%"
)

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

type embeddedDBPaths struct {
	WALDir     string `toml:"wal-dir"`
	InfoLogDir string `toml:"info-log-dir"`
	Titan      struct {
		Dirname string `toml:"dirname"`
	} `toml:"titan"`
}

type tikvGuardTOML struct {
	MemoryUsageLimit     any     `toml:"memory-usage-limit"`
	MemoryUsageHighWater float64 `toml:"memory-usage-high-water"`
	Storage              struct {
		DataDir    string `toml:"data-dir"`
		BlockCache struct {
			Capacity any `toml:"capacity"`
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
	var kvCfg tikvGuardTOML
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
	}

	if err := validateEmbeddedStoragePaths(in, &kvCfg); err != nil {
		return res, err
	}

	var err error
	if kvCfg.MemoryUsageLimit != nil {
		res.TiKVBudgetBytes, err = parseEmbeddedByteSpec(kvCfg.MemoryUsageLimit, in.TotalMemBytes)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid tikv memory-usage-limit: %w", err)
		}
	} else {
		ratio := embeddedDefaultTiKVMemoryRatio
		if kvCfg.MemoryUsageHighWater > 0 && kvCfg.MemoryUsageHighWater <= 1.0 {
			ratio = kvCfg.MemoryUsageHighWater
		}
		res.TiKVBudgetBytes = uint64(math.Round(ratio * float64(in.TotalMemBytes)))
	}

	if kvCfg.Storage.BlockCache.Capacity != nil {
		res.BlockCacheBytes, err = parseEmbeddedByteSpec(kvCfg.Storage.BlockCache.Capacity, in.TotalMemBytes)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid tikv storage.block-cache.capacity: %w", err)
		}
		if res.BlockCacheBytes > 0 && res.BlockCacheBytes >= res.TiKVBudgetBytes {
			return res, fmt.Errorf(
				"embedded resource guard (P2): tikv storage.block-cache.capacity (%s) must be strictly less than tikv memory-usage-limit (%s)",
				formatBytesIEC(res.BlockCacheBytes), formatBytesIEC(res.TiKVBudgetBytes),
			)
		}
	}

	// 2. Resolve effective TiDB memory budget.
	// Explicit tidb_server_memory_limit (other than the stock 80% default) takes
	// precedence; otherwise GOMEMLIMIT is used and synced into tidb_server_memory_limit
	// so TiDB's query memory arbitrator enforces the same embedded cap.
	tidbSpec := strings.TrimSpace(in.TiDBMemoryLimitSpec)
	goMemEnv := strings.TrimSpace(in.GoMemLimitEnv)
	isDefaultTiDBSpec := tidbSpec == "" || tidbSpec == "0" || tidbSpec == embeddedDefaultServerMemoryLabel
	if !isDefaultTiDBSpec {
		res.TiDBBudgetBytes, err = parseEmbeddedByteSpec(tidbSpec, in.TotalMemBytes)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid tidb_server_memory_limit %q: %w", tidbSpec, err)
		}
	} else if goMemEnv != "" && !strings.EqualFold(goMemEnv, "off") {
		res.TiDBBudgetBytes, err = parseEmbeddedByteSpec(goMemEnv, in.TotalMemBytes)
		if err != nil {
			return res, fmt.Errorf("embedded resource guard (P2): invalid GOMEMLIMIT %q: %w", goMemEnv, err)
		}
		res.SyncedTiDBLimitSpec = strconv.FormatUint(res.TiDBBudgetBytes, 10)
	} else {
		res.TiDBBudgetBytes = uint64(math.Round(embeddedDefaultTiDBMemoryRatio * float64(in.TotalMemBytes)))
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
	visitedDirs := make(map[string]struct{}, len(roots))
	const (
		maxWalkDepth = 6
		maxWalkDirs  = 4096
	)
	walkedDirs := 0
	for _, root := range roots {
		if err := collectEmbeddedSubDirs(root.name, root.raw, root.resolved, 0, maxWalkDepth, maxWalkDirs, &walkedDirs, visitedDirs, &resolvedStorage); err != nil {
			return err
		}
	}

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
			spillDirs = collectExistingSpillSubDirs(spill, maxWalkDepth, 1024)
		}
		for _, kv := range resolvedStorage {
			for _, sp := range spillDirs {
				if overlapsEmbeddedDir(sp, kv.resolved) {
					return fmt.Errorf("embedded resource guard: TiDB %s (%s) overlaps embedded TiKV %s (%s); place TiDB temporary directories outside embedded storage",
						tmp.name, describeEmbeddedDir(tmp.raw, sp), kv.name, describeEmbeddedDir(kv.raw, kv.resolved))
				}
			}
		}
	}
	return nil
}

func overlapsEmbeddedDir(a, b string) bool {
	return isSubPath(a, b) || isSubPath(b, a) || isSameDirOrAncestor(a, b) || isSameDirOrAncestor(b, a)
}

// collectEmbeddedSubDirs inspects existing subdirectories and symlinks under a
// resolved storage directory so nested symlinks or bind-mounted subdirectories
// pointing into TiDB temporary storage are rejected before spill cleanup.
// Regular SST/WAL files are skipped via DirEntry.Type() without extra stats.
func collectEmbeddedSubDirs(
	name, rawDir, resolvedDir string,
	depth, maxDepth, maxDirs int,
	walked *int,
	visited map[string]struct{},
	out *[]resolvedEmbeddedDir,
) error {
	if depth >= maxDepth || *walked >= maxDirs {
		return nil
	}
	clean := filepath.Clean(resolvedDir)
	if _, seen := visited[clean]; seen {
		return nil
	}
	info, err := os.Lstat(clean)
	if err != nil || !info.IsDir() {
		return nil
	}
	visited[clean] = struct{}{}
	*walked++
	entries, err := os.ReadDir(clean)
	if err != nil {
		return fmt.Errorf("embedded resource guard: read TiKV %s %q: %w", name, rawDir, err)
	}
	for _, entry := range entries {
		if *walked >= maxDirs {
			break
		}
		typ := entry.Type()
		if typ&os.ModeSymlink == 0 && !typ.IsDir() {
			continue
		}
		childRaw := rawDir + string(filepath.Separator) + entry.Name()
		childPath := filepath.Join(clean, entry.Name())
		if typ&os.ModeSymlink != 0 {
			resolvedChild, err := resolveEmbeddedDir(childPath)
			if err != nil {
				return fmt.Errorf("embedded resource guard: resolve TiKV %s %q: %w", name, childRaw, err)
			}
			*out = append(*out, resolvedEmbeddedDir{name, childRaw, resolvedChild})
			if err := collectEmbeddedSubDirs(name, childRaw, resolvedChild, depth+1, maxDepth, maxDirs, walked, visited, out); err != nil {
				return err
			}
			continue
		}
		*out = append(*out, resolvedEmbeddedDir{name, childRaw, childPath})
		if err := collectEmbeddedSubDirs(name, childRaw, childPath, depth+1, maxDepth, maxDirs, walked, visited, out); err != nil {
			return err
		}
	}
	return nil
}

// collectExistingSpillSubDirs returns spill itself plus existing subdirectories
// and resolved symlink targets inside tmp-storage-path so a bind mount of an
// embedded storage directory placed inside tmp-storage-path is caught before
// disk.InitializeTempDir removes tmp-storage-path entries.
func collectExistingSpillSubDirs(spill string, maxDepth, maxDirs int) []string {
	out := []string{spill}
	type item struct {
		dir   string
		depth int
	}
	visited := map[string]struct{}{filepath.Clean(spill): {}}
	queue := []item{{filepath.Clean(spill), 0}}
	for len(queue) > 0 && len(out) < maxDirs {
		cur := queue[0]
		queue = queue[1:]
		if cur.depth >= maxDepth {
			continue
		}
		entries, err := os.ReadDir(cur.dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if len(out) >= maxDirs {
				break
			}
			typ := entry.Type()
			child := filepath.Join(cur.dir, entry.Name())
			if typ&os.ModeSymlink != 0 {
				if target, err := filepath.EvalSymlinks(child); err == nil {
					out = append(out, target)
				}
				continue
			}
			if !typ.IsDir() {
				continue
			}
			clean := filepath.Clean(child)
			if _, seen := visited[clean]; seen {
				continue
			}
			visited[clean] = struct{}{}
			out = append(out, clean)
			queue = append(queue, item{clean, cur.depth + 1})
		}
	}
	return out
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

func parseEmbeddedByteSpec(raw any, totalMem uint64) (uint64, error) {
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
			pctStr := strings.TrimSpace(strings.TrimSuffix(s, "%"))
			pct, err := strconv.ParseFloat(pctStr, 64)
			if err != nil || pct <= 0 || pct > 100 {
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
