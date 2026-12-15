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

type embeddedGuardInput struct {
	TotalMemBytes       uint64
	TiDBMemoryLimitSpec string
	GoMemLimitEnv       string
	TiDBTempDir         string
	TiDBTmpStoragePath  string
	TiKVConfigFile      string
	TiKVDataDirFlag     string
	IsCSE               bool
}

type embeddedGuardResult struct {
	TotalMemBytes       uint64
	TiDBBudgetBytes     uint64
	TiKVBudgetBytes     uint64
	BlockCacheBytes     uint64
	CombinedRatio       float64
	SyncedTiDBLimitSpec string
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
	if combined > maxCombined {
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

	// 4. Reject TiDB temp-dir / tmp-storage-path overlapping TiKV data-dir.
	tikvDataDir := strings.TrimSpace(in.TiKVDataDirFlag)
	if tikvDataDir == "" {
		tikvDataDir = strings.TrimSpace(kvCfg.Storage.DataDir)
	}
	if tikvDataDir != "" {
		for _, pair := range []struct {
			name string
			path string
		}{
			{"temp-dir", strings.TrimSpace(in.TiDBTempDir)},
			{"tmp-storage-path", strings.TrimSpace(in.TiDBTmpStoragePath)},
		} {
			if pair.path == "" {
				continue
			}
			if pathsOverlap(pair.path, tikvDataDir) {
				return res, fmt.Errorf(
					"embedded resource guard (P2): TiDB %s (%q) overlaps embedded TiKV data-dir (%q); place TiDB temporary spill/ingest directories outside TiKV data-dir",
					pair.name, pair.path, tikvDataDir,
				)
			}
		}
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
	return embeddedGuardInput{
		TotalMemBytes:       totalMem,
		TiDBMemoryLimitSpec: cfg.Instance.ServerMemoryLimit,
		GoMemLimitEnv:       os.Getenv("GOMEMLIMIT"),
		TiDBTempDir:         cfg.TempDir,
		TiDBTmpStoragePath:  cfg.TempStoragePath,
		TiKVConfigFile:      tikvConfigFile,
		TiKVDataDirFlag:     tikvDataDir,
		IsCSE:               kerneltype.IsCSE(),
	}
}

func pathsOverlap(a, b string) bool {
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	if errA != nil {
		absA = filepath.Clean(a)
	}
	if errB != nil {
		absB = filepath.Clean(b)
	}
	if absA == absB {
		return true
	}
	return isSubPath(absA, absB) || isSubPath(absB, absA)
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
