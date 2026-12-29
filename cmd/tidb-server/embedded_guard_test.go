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
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/stretchr/testify/require"
)

func TestEmbeddedP2ResourceGuard(t *testing.T) {
	const gib = uint64(1024 * 1024 * 1024)

	writeTOML := func(content string) string {
		p := filepath.Join(t.TempDir(), "tikv.toml")
		require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
		return p
	}

	t.Run("rejects stock defaults (80% + 75% = 155%)", func(t *testing.T) {
		_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       8 * gib,
			TiDBMemoryLimitSpec: "80%",
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/tikv",
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds 85% limit")
	})

	t.Run("rejects overcommitted explicit limits (50% + 40% = 90%)", func(t *testing.T) {
		kvToml := writeTOML("memory-usage-limit = \"40%\"\n")
		_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       16 * gib,
			TiDBMemoryLimitSpec: "50%",
			TiKVConfigFile:      kvToml,
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/tikv",
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds 85% limit")
	})

	t.Run("accepts Tier-S GOMEMLIMIT + tikv memory-usage-limit (75.0%) and syncs tidb limit", func(t *testing.T) {
		kvToml := writeTOML("memory-usage-limit = \"3.5GiB\"\n[storage.block-cache]\ncapacity = \"2GiB\"\n")
		res, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       8 * gib,
			TiDBMemoryLimitSpec: "80%",
			GoMemLimitEnv:       "2560MiB",
			TiKVConfigFile:      kvToml,
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/tikv",
		})
		require.NoError(t, err)
		require.InDelta(t, 0.75, res.CombinedRatio, 0.001)
		require.NotEmpty(t, res.SyncedTiDBLimitSpec)
		require.Equal(t, uint64(2560*1024*1024), res.TiDBBudgetBytes)
		require.Equal(t, uint64(3.5*float64(gib)), res.TiKVBudgetBytes)
	})

	t.Run("accepts Tier-L explicit limits (80.8%)", func(t *testing.T) {
		kvToml := writeTOML("memory-usage-limit = \"14GiB\"\n[storage.block-cache]\ncapacity = \"9GiB\"\n")
		res, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       26 * gib,
			TiDBMemoryLimitSpec: "7GiB",
			TiKVConfigFile:      kvToml,
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/tikv",
		})
		require.NoError(t, err)
		require.InDelta(t, 21.0/26.0, res.CombinedRatio, 0.001)
		require.Empty(t, res.SyncedTiDBLimitSpec)
	})

	t.Run("rejects block-cache capacity >= tikv memory-usage-limit", func(t *testing.T) {
		kvToml := writeTOML("memory-usage-limit = \"3.5GiB\"\n[storage.block-cache]\ncapacity = \"3.5GiB\"\n")
		_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       8 * gib,
			TiDBMemoryLimitSpec: "2GiB",
			TiKVConfigFile:      kvToml,
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/tikv",
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "block-cache.capacity")
	})

	t.Run("rejects temp-dir overlapping tikv data-dir", func(t *testing.T) {
		kvToml := writeTOML("memory-usage-limit = \"3GiB\"\n")
		_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       8 * gib,
			TiDBMemoryLimitSpec: "2GiB",
			TiKVConfigFile:      kvToml,
			TiDBTempDir:         "/var/lib/tikv/tidb-tmp",
			TiKVDataDirFlag:     "/var/lib/tikv",
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "overlaps embedded TiKV data-dir")
	})

	t.Run("enforces binary flavor vs TOML engine section matching", func(t *testing.T) {
		cseToml := writeTOML("memory-usage-limit = \"3GiB\"\n[dfs]\nbackend = \"s3\"\n[kvengine]\nremote-worker-addr = \"\"\n")
		_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       8 * gib,
			TiDBMemoryLimitSpec: "2GiB",
			TiKVConfigFile:      cseToml,
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/cse",
			IsCSE:               false,
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "defines CSE section [dfs]")

		_, err = validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       8 * gib,
			TiDBMemoryLimitSpec: "2GiB",
			TiKVConfigFile:      cseToml,
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/cse",
			IsCSE:               true,
		})
		require.NoError(t, err)

		tikvOnlyToml := writeTOML("memory-usage-limit = \"3GiB\"\n[raft-engine]\nenable = true\n")
		_, err = validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       8 * gib,
			TiDBMemoryLimitSpec: "2GiB",
			TiKVConfigFile:      tikvOnlyToml,
			TiDBTempDir:         "/tmp/tidb",
			TiKVDataDirFlag:     "/var/lib/tikv",
			IsCSE:               true,
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "defines Classic TiKV section [raft-engine]")
	})
}

func TestEmbeddedStoragePaths(t *testing.T) {
	root := t.TempDir()
	spill := filepath.Join(root, "spill")
	alias := filepath.Join(root, "link")
	require.NoError(t, os.Mkdir(spill, 0o700))
	require.NoError(t, os.Symlink(spill, alias))
	configFile := filepath.Join(root, "tikv.toml")
	in := embeddedGuardInput{
		TotalMemBytes:       8 << 30,
		TiDBMemoryLimitSpec: "5%",
		TiDBTmpStoragePath:  filepath.Join(spill, "missing"),
		TiKVConfigFile:      configFile,
	}
	require.NoError(t, os.WriteFile(configFile, []byte("[storage]\ndata-dir = '"+alias+"/missing/db'\n"), 0o600))
	_, err := validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")

	// The CLI wins over storage.data-dir. Siblings with a common prefix are safe.
	in.TiKVDataDirFlag = filepath.Join(spill, "missing-other")
	_, err = validateEmbeddedResourceGuard(in)
	require.NoError(t, err)
	require.NoDirExists(t, in.TiDBTmpStoragePath)

	// A dangling link cannot be safely resolved by stripping absent suffixes.
	broken := filepath.Join(root, "broken")
	require.NoError(t, os.Symlink(filepath.Join(root, "absent"), broken))
	in.TiKVDataDirFlag = filepath.Join(broken, "db")
	_, err = validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "resolve TiKV data-dir")

	// Resolving ".." before following the link would point outside spill.
	child := filepath.Join(spill, "child")
	require.NoError(t, os.Mkdir(child, 0o700))
	childLink := filepath.Join(root, "child-link")
	require.NoError(t, os.Symlink(child, childLink))
	in.TiKVDataDirFlag = childLink + "/../missing"
	_, err = validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")
	in.TiKVDataDirFlag = filepath.Join(root, "data")

	for _, tc := range []struct {
		key string
		cse bool
	}{
		{"raftstore.raftdb-path", false},
		{"raft-engine.dir", false},
		{"raft-engine.spill-dir", false},
		{"rocksdb.titan.dirname", false},
		{"raftdb.titan.dirname", false},
		{"rocksdb.wal-dir", false},
		{"raftdb.wal-dir", false},
		{"rfengine.wal-sync-dir", true},
		{"rfengine.wal-secondary-dir", true},
		{"kvengine.extra-dirs", true},
		{"import.import-dir", false},
	} {
		t.Run(tc.key, func(t *testing.T) {
			dir := "'" + alias + "/missing/wal'"
			if tc.key == "kvengine.extra-dirs" {
				dir = "['other', " + dir + "]"
			}
			require.NoError(t, os.WriteFile(configFile, []byte(tc.key+" = "+dir+"\n"), 0o600))
			in.IsCSE = tc.cse
			_, err := validateEmbeddedResourceGuard(in)
			require.ErrorContains(t, err, tc.key)
		})
	}
}

func TestEmbeddedMemoryOverride(t *testing.T) {
	root := t.TempDir()
	in := embeddedGuardInput{
		TotalMemBytes:   8 << 30,
		AllowOvercommit: true,
		GoMemLimitEnv:   "4GiB",
		TiDBTempDir:     filepath.Join(root, "tmp"),
		TiKVDataDirFlag: filepath.Join(root, "data"),
	}
	res, err := validateEmbeddedResourceGuard(in)
	require.NoError(t, err)
	require.True(t, res.Overcommitted)
	require.NotEmpty(t, res.SyncedTiDBLimitSpec)

	in.TiKVConfigFile = filepath.Join(root, "kv.toml")
	for _, tc := range []struct{ toml, want string }{
		{"[", "parse --tikv.config"},
		{"[dfs]", "defines CSE section"},
		{"memory-usage-limit = -1", "invalid tikv memory-usage-limit"},
		// Both engines reject a block cache that does not fit an explicit limit.
		{"memory-usage-limit = '4GiB'\nstorage.block-cache.capacity = '5GiB'", "block-cache.capacity"},
	} {
		require.NoError(t, os.WriteFile(in.TiKVConfigFile, []byte(tc.toml), 0o600))
		_, err := validateEmbeddedResourceGuard(in)
		require.ErrorContains(t, err, tc.want)
	}
}

func TestEmbeddedPreflightTempPath(t *testing.T) {
	cfg := config.NewConfig()
	cfg.TempStoragePath = t.TempDir()
	cfg.Port++
	effective := *cfg
	effective.UpdateTempStoragePath()

	// A sibling under the configured base must remain usable. Only the
	// instance-specific path is owned and cleaned by disk.InitializeTempDir.
	in := buildEmbeddedGuardInput(cfg, 8<<30, "", filepath.Join(cfg.TempStoragePath, "tikv"))
	require.Equal(t, effective.TempStoragePath, in.TiDBTmpStoragePath)
	require.NotEqual(t, cfg.TempStoragePath, in.TiDBTmpStoragePath)
	in.TiDBMemoryLimitSpec = "5%"
	_, err := validateEmbeddedResourceGuard(in)
	require.NoError(t, err)

	in.TiKVDataDirFlag = filepath.Join(effective.TempStoragePath, "tikv")
	_, err = validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")
}

func TestEmbeddedStorageSameDirectory(t *testing.T) {
	root := t.TempDir()
	spill := filepath.Join(root, "spill")
	require.NoError(t, os.Mkdir(spill, 0o700))
	alias := filepath.Join(root, "alias")
	require.NoError(t, os.Symlink(spill, alias))

	// A bind mount behaves like this unresolved alias: different text, same
	// directory. Only identity checks of existing ancestors can see it.
	idx := buildEmbeddedSpillIndex([]string{spill}, newEmbeddedStatCache())
	_, overlap := idx.findOverlap(filepath.Join(alias, "missing", "db"))
	require.True(t, overlap)
	_, overlap = idx.findOverlap(spill)
	require.True(t, overlap)
	_, overlap = idx.findOverlap(filepath.Join(root, "absent"))
	require.False(t, overlap)
	_, overlap = idx.findOverlap(root)
	require.True(t, overlap)
	idx = buildEmbeddedSpillIndex([]string{filepath.Join(alias, "missing")}, newEmbeddedStatCache())
	_, overlap = idx.findOverlap(spill)
	require.True(t, overlap)

	// The default data-dir "." is the working directory; show what it became.
	t.Chdir(spill)
	in := embeddedGuardInput{
		TotalMemBytes:       8 << 30,
		TiDBMemoryLimitSpec: "5%",
		TiDBTmpStoragePath:  filepath.Join(spill, "tmp"),
	}
	_, err := validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, `data-dir ("." resolved to `)

	// Relative Titan dirnames are resolved under <data-dir>/db and <raftdb-path>
	// (default <data-dir>/raft), not against os.Getwd().
	dataDir := filepath.Join(root, "tikv-data")
	configFile := filepath.Join(root, "titan.toml")
	require.NoError(t, os.WriteFile(configFile, []byte(
		"rocksdb.titan.dirname = 'titandb'\nraftdb.titan.dirname = 'titandb'\n",
	), 0o600))
	in.TiKVDataDirFlag = dataDir
	in.TiKVConfigFile = configFile
	_, err = validateEmbeddedResourceGuard(in)
	require.NoError(t, err)

	// A relative Titan dirname escaping <data-dir>/db into spill must be rejected.
	require.NoError(t, os.WriteFile(configFile, []byte(
		"rocksdb.titan.dirname = '../../spill/tmp/titan'\n",
	), 0o600))
	_, err = validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "rocksdb.titan.dirname")

	// A relative raftdb.titan.dirname escaping <raftdb-path> into spill must be rejected.
	require.NoError(t, os.WriteFile(configFile, []byte(
		"raftstore.raftdb-path = '"+filepath.Join(root, "custom-raft")+"'\n"+
			"raftdb.titan.dirname = '../spill/tmp/raft-titan'\n",
	), 0o600))
	_, err = validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "raftdb.titan.dirname")

	// Symlinked default subdirectories (db, raft, raft-engine, snap, import,
	// tablets, log-backup-temp) and nested symlinks under data-dir must be rejected.
	in.TiKVConfigFile = ""
	spillSub := filepath.Join(spill, "tmp", "kv")
	require.NoError(t, os.MkdirAll(spillSub, 0o700))
	for _, sub := range []string{"db", "raft", "raft-engine", "snap", "import", "tablets", "log-backup-temp", filepath.Join("db", "txn")} {
		store := filepath.Join(root, "store-"+filepath.Base(sub))
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(store, sub)), 0o700))
		require.NoError(t, os.Symlink(spillSub, filepath.Join(store, sub)))
		in.TiKVDataDirFlag = store
		_, err = validateEmbeddedResourceGuard(in)
		require.ErrorContains(t, err, "overlaps embedded TiKV")
	}

	// CSE ${data-dir} variable interpolation in rfengine WAL paths and backup temp paths.
	cleanStore := filepath.Join(root, "cse-store")
	require.NoError(t, os.MkdirAll(cleanStore, 0o700))
	in.TiKVDataDirFlag = cleanStore
	in.IsCSE = true
	in.TiKVConfigFile = configFile
	require.NoError(t, os.WriteFile(configFile, []byte(
		"rfengine.wal-sync-dir = '${data-dir}/../spill/tmp/rf-wal'\n",
	), 0o600))
	_, err = validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "rfengine.wal-sync-dir")

	require.NoError(t, os.WriteFile(configFile, []byte(
		"[backup-stream]\ntemp-path = '"+filepath.Join(spill, "tmp", "bs")+"'\n",
	), 0o600))
	_, err = validateEmbeddedResourceGuard(in)
	require.ErrorContains(t, err, "backup-stream.temp-path")
}

func TestEmbeddedHighWaterAndEngineMemoryDefaults(t *testing.T) {
	const gib = uint64(1024 * 1024 * 1024)
	root := t.TempDir()
	writeTOML := func(name, content string) string {
		p := filepath.Join(root, name)
		require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
		return p
	}

	t.Run("CSE inherited quota", func(t *testing.T) {
		dir := filepath.Join(root, "parent", "child")
		require.NoError(t, os.MkdirAll(dir, 0700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.max"), []byte("max"), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(root, "parent", "memory.max"), []byte("4096\n"), 0600))
		require.Equal(t, uint64(4096), cseMemoryTotal(8192, root, "0::/parent/child\n"))
		require.Equal(t, uint64(2048), cseMemoryTotal(2048, root, "0::/parent/child"))
		require.Equal(t, uint64(8192), cseMemoryTotal(8192, root, "0::/../../parent"))
	})

	t.Run("CSE direct startup", func(t *testing.T) {
		in := embeddedGuardInput{IsCSE: true, TotalMemBytes: 100 * gib}
		res, err := validateEmbeddedResourceGuard(in)
		require.NoError(t, err)
		require.Equal(t, "25%", res.SyncedTiDBLimitSpec)
		require.Equal(t, 25*gib, res.TiDBBudgetBytes)
		require.Equal(t, 55*gib, res.TiKVBudgetBytes)
		require.Equal(t, 30*gib, res.BlockCacheBytes)
		in.TiKVConfigFile = writeTOML("partial.toml", "memory-usage-limit='11GiB'")
		in.GoMemLimitEnv = "3GiB"
		res, err = validateEmbeddedResourceGuard(in)
		require.NoError(t, err)
		require.Equal(t, 3*gib, res.TiDBBudgetBytes)
		require.Equal(t, 11*gib, res.TiKVBudgetBytes)
		require.Equal(t, 6*gib, res.BlockCacheBytes)
		in.TiDBMemoryLimitSpec = "2GiB"
		res, err = validateEmbeddedResourceGuard(in)
		require.NoError(t, err)
		require.Equal(t, 2*gib, res.TiDBBudgetBytes)
		in.TiDBMemoryLimitSpec = "80%"
		_, err = validateEmbeddedResourceGuard(in)
		require.ErrorContains(t, err, "exceeds 85% limit")
	})

	// Classic TiKV converts complete legacy CF settings to a shared cache
	// before deriving the limit. Partial settings must keep the default.
	const legacy = "rocksdb.defaultcf.block-cache-size='40GiB'\nrocksdb.writecf.block-cache-size='40GiB'\nrocksdb.lockcf.block-cache-size='16GiB'\n"
	for _, tc := range []struct {
		name string
		toml string
		want string
	}{
		{"classic legacy cache", legacy, "exceeds 85% limit"},
		{"classic shared cache", "storage.block-cache.capacity='96GiB'", "exceeds 85% limit"},
		{"classic legacy cache overrides shared", legacy + "storage.block-cache.capacity='1GiB'", "exceeds 85% limit"},
		{"classic implicit cache", "memory-usage-limit='1GiB'\nrocksdb.write-buffer-limit='512MiB'", "rocksdb.write-buffer-limit"},
		{"classic explicit cache", "memory-usage-limit='1GiB'\nrocksdb.write-buffer-limit='512MiB'\nstorage.block-cache.capacity='614MiB'", "rocksdb.write-buffer-limit"},
		{"raft v2 implicit write buffer", "storage.engine='partitioned-raft-kv'\nmemory-usage-limit='1GiB'", "rocksdb.write-buffer-limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
				TotalMemBytes:       187 * gib,
				TiDBMemoryLimitSpec: "9%",
				TiKVConfigFile:      writeTOML("kv.toml", tc.toml),
			})
			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("classic optional raft cache and exact write buffer boundary", func(t *testing.T) {
		result, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       187 * gib,
			TiDBMemoryLimitSpec: "9%",
			TiKVConfigFile:      writeTOML("kv.toml", legacy+"raftdb.defaultcf.block-cache-size='1GiB'\nmemory-usage-limit='98GiB'\nrocksdb.write-buffer-limit='1GiB'"),
		})
		require.NoError(t, err)
		require.Equal(t, 97*gib, result.BlockCacheBytes)
	})

	for _, isCSE := range []bool{false, true} {
		t.Run(fmt.Sprintf("tiny budget cse=%t", isCSE), func(t *testing.T) {
			for _, spec := range []string{"0.1B", "0.0000000001%", "NaN%", "18446744073709551616B"} {
				_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
					TotalMemBytes:       8 * gib,
					TiDBMemoryLimitSpec: spec,
					IsCSE:               isCSE,
					AllowOvercommit:     true,
				})
				require.ErrorContains(t, err, "invalid tidb_server_memory_limit", spec)
			}
		})
	}

	// F4 regression: memory-usage-high-water is an eviction ratio on top of
	// memory-usage-limit, never the budget itself. 31% TiDB + either default
	// engine budget must still be rejected on both Classic TiKV and CSE.
	highWaterTOML := writeTOML("hw.toml", "memory-usage-high-water = 0.5\n")
	for _, isCSE := range []bool{false, true} {
		_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:       16 * gib,
			TiDBMemoryLimitSpec: "31%",
			TiKVConfigFile:      highWaterTOML,
			TiDBTempDir:         filepath.Join(root, "tmp"),
			TiKVDataDirFlag:     filepath.Join(root, "kv"),
			IsCSE:               isCSE,
		})
		require.ErrorContains(t, err, "exceeds 85% limit")
	}

	// Out-of-range memory-usage-high-water is rejected even with AllowOvercommit.
	badHW := writeTOML("bad-hw.toml", "memory-usage-high-water = 1.5\n")
	_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:   16 * gib,
		AllowOvercommit: true,
		TiKVConfigFile:  badHW,
		TiDBTempDir:     filepath.Join(root, "tmp"),
		TiKVDataDirFlag: filepath.Join(root, "kv"),
	})
	require.ErrorContains(t, err, "invalid tikv memory-usage-high-water")

	// Block-cache-derived engine memory limit when memory-usage-limit is omitted:
	// Classic TiKV uses BLOCK_CACHE_RATE=0.45 (3.6GiB / 0.45 * 0.75 = 6GiB),
	// whereas CSE uses 55% of the quota independently of cache capacity.
	bcTOML := writeTOML("bc.toml", "[storage.block-cache]\ncapacity = '3686MiB'\n")
	classicRes, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:       10 * gib,
		TiDBMemoryLimitSpec: "2GiB",
		TiKVConfigFile:      bcTOML,
		TiDBTempDir:         filepath.Join(root, "tmp"),
		TiKVDataDirFlag:     filepath.Join(root, "kv"),
		IsCSE:               false,
	})
	require.NoError(t, err)
	require.LessOrEqual(t, classicRes.CombinedRatio, 0.85)

	cseRes, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:       10 * gib,
		TiDBMemoryLimitSpec: "2GiB",
		TiKVConfigFile:      bcTOML,
		TiDBTempDir:         filepath.Join(root, "tmp"),
		TiKVDataDirFlag:     filepath.Join(root, "kv"),
		IsCSE:               true,
	})
	require.NoError(t, err)
	require.Equal(t, 55*gib/10, cseRes.TiKVBudgetBytes)
	require.Equal(t, uint64(3686<<20), cseRes.BlockCacheBytes)

	// Classic TiKV partitioned-raft-kv: block cache defaults to 30% (-> 50%), but
	// the default write-buffer-limit min(20%, 8GiB) / 0.2 * 0.75 wins below 40GiB,
	// so the engine takes 75% and TiDB 30% overcommits.
	raftV2TOML := writeTOML("v2.toml", "[storage]\nengine = 'partitioned-raft-kv'\n")
	v2In := embeddedGuardInput{
		TotalMemBytes:       10 * gib,
		TiDBMemoryLimitSpec: "30%",
		TiKVConfigFile:      raftV2TOML,
		TiDBTempDir:         filepath.Join(root, "tmp"),
		TiKVDataDirFlag:     filepath.Join(root, "kv"),
	}
	_, err = validateEmbeddedResourceGuard(v2In)
	require.ErrorContains(t, err, "exceeds 85% limit")
	v2In.AllowOvercommit = true
	v2Res, err := validateEmbeddedResourceGuard(v2In)
	require.NoError(t, err)
	require.Equal(t, uint64(7.5*float64(gib)), v2Res.TiKVBudgetBytes)
	// With 64GiB the write buffer is capped at 8GiB (-> 30GiB), so the 30% block
	// cache (-> 32GiB) decides.
	v2In.TotalMemBytes, v2In.TiDBMemoryLimitSpec, v2In.AllowOvercommit = 64*gib, "16GiB", false
	v2Res, err = validateEmbeddedResourceGuard(v2In)
	require.NoError(t, err)
	// TiKV truncates to whole bytes at both the cache and limit steps.
	require.Equal(t, 32*gib-2, v2Res.TiKVBudgetBytes)

	// TiKV ignores the deprecated storage.block-cache.shared = false: per-CF
	// caches do not change the derived limit.
	unsharedTOML := writeTOML("unshared.toml", "[storage.block-cache]\nshared = false\n[rocksdb.defaultcf]\nblock-cache-size = '1GiB'\n")
	unsharedRes, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:   16 * gib,
		AllowOvercommit: true,
		TiKVConfigFile:  unsharedTOML,
		TiDBTempDir:     filepath.Join(root, "tmp"),
		TiKVDataDirFlag: filepath.Join(root, "kv"),
	})
	require.NoError(t, err)
	require.Equal(t, 12*gib-2, unsharedRes.TiKVBudgetBytes)
	// Do not inject a shared cache when it was explicitly disabled.
	unsharedRes, err = validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:   16 * gib,
		AllowOvercommit: true,
		TiKVConfigFile:  writeTOML("cse-unshared.toml", "[storage.block-cache]\nshared = false\n"),
		TiDBTempDir:     filepath.Join(root, "tmp"),
		TiKVDataDirFlag: filepath.Join(root, "kv"),
		IsCSE:           true,
	})
	require.NoError(t, err)
	require.Zero(t, unsharedRes.BlockCacheBytes)
	require.Equal(t, 16*gib*55/100, unsharedRes.TiKVBudgetBytes)

	// CSE accepts a percentage block cache (AbsoluteOrPercentSize); the limit
	// then stays at 55% of memory.
	csePctRes, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:   16 * gib,
		AllowOvercommit: true,
		TiKVConfigFile:  writeTOML("cse-pct.toml", "[storage.block-cache]\ncapacity = '30%'\n"),
		TiDBTempDir:     filepath.Join(root, "tmp"),
		TiKVDataDirFlag: filepath.Join(root, "kv"),
		IsCSE:           true,
	})
	require.NoError(t, err)
	require.Equal(t, 16*gib*55/100, csePctRes.TiKVBudgetBytes)
	require.Equal(t, uint64(math.Round(0.3*float64(16*gib))), csePctRes.BlockCacheBytes)

	// A cache above CSE's implicit cap is rejected even with allow-overcommit.
	// Classic still derives the budget and caps it at the host.
	for _, isCSE := range []bool{false, true} {
		bigRes, err := validateEmbeddedResourceGuard(embeddedGuardInput{
			TotalMemBytes:   10 * gib,
			AllowOvercommit: true,
			TiKVConfigFile:  writeTOML("big-bc.toml", "[storage.block-cache]\ncapacity = '7GiB'\n"),
			TiDBTempDir:     filepath.Join(root, "tmp"),
			TiKVDataDirFlag: filepath.Join(root, "kv"),
			IsCSE:           isCSE,
		})
		if isCSE {
			require.ErrorContains(t, err, "strictly less")
			continue
		}
		require.NoError(t, err)
		require.Equal(t, 10*gib, bigRes.TiKVBudgetBytes)
	}

	// Decimal tidb_server_memory_limit ("2.5GiB") and sub-512MiB values ("128MiB")
	// sync integer byte specs for TiDB's runtime sysvar parser and enforce the 512MiB floor.
	fixedKVTOML := writeTOML("fixed.toml", "memory-usage-limit = '3GiB'\n")
	decRes, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:       8 * gib,
		TiDBMemoryLimitSpec: "2.5GiB",
		TiKVConfigFile:      fixedKVTOML,
		TiDBTempDir:         filepath.Join(root, "tmp"),
		TiKVDataDirFlag:     filepath.Join(root, "kv"),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2.5*float64(gib)), decRes.TiDBBudgetBytes)
	require.Equal(t, strconv.FormatUint(decRes.TiDBBudgetBytes, 10), decRes.SyncedTiDBLimitSpec)

	floorRes, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:       8 * gib,
		TiDBMemoryLimitSpec: "128MiB",
		TiKVConfigFile:      fixedKVTOML,
		TiDBTempDir:         filepath.Join(root, "tmp"),
		TiKVDataDirFlag:     filepath.Join(root, "kv"),
	})
	require.NoError(t, err)
	require.Equal(t, embeddedMinTiDBMemoryBytes, floorRes.TiDBBudgetBytes)
	require.Equal(t, strconv.FormatUint(embeddedMinTiDBMemoryBytes, 10), floorRes.SyncedTiDBLimitSpec)
}

func TestEmbeddedDeepWideAndFailClosedTraversal(t *testing.T) {
	root := t.TempDir()
	spill := filepath.Join(root, "spill", "instance", "tmp-storage")
	spillEngine := filepath.Join(spill, "engine")
	require.NoError(t, os.MkdirAll(spillEngine, 0o700))

	// 1. Deep symlink (db/a/b/c/d/e/live -> spill/engine, 7 levels below db).
	deepStore := filepath.Join(root, "deep-store")
	deepParent := filepath.Join(deepStore, "db", "a", "b", "c", "d", "e")
	require.NoError(t, os.MkdirAll(deepParent, 0o700))
	require.NoError(t, os.Symlink(spillEngine, filepath.Join(deepParent, "live")))
	_, err := validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:       8 << 30,
		TiDBMemoryLimitSpec: "5%",
		AllowOvercommit:     true,
		TiDBTmpStoragePath:  spill,
		TiKVDataDirFlag:     deepStore,
	})
	require.ErrorContains(t, err, "overlaps embedded TiKV data-dir/db")

	// 2. Wide directory (4,096 numbered subdirs + zlive symlink, plus regular SST files).
	wideStore := filepath.Join(root, "wide-store")
	wideDB := filepath.Join(wideStore, "db")
	require.NoError(t, os.MkdirAll(wideDB, 0o700))
	for i := range 4096 {
		require.NoError(t, os.Mkdir(filepath.Join(wideDB, fmt.Sprintf("%04d", i)), 0o700))
	}
	for i := range 128 {
		require.NoError(t, os.WriteFile(filepath.Join(wideDB, fmt.Sprintf("%06d.sst", i)), []byte("sst"), 0o600))
	}
	require.NoError(t, os.Symlink(spillEngine, filepath.Join(wideDB, "zlive")))
	_, err = validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:       8 << 30,
		TiDBMemoryLimitSpec: "5%",
		AllowOvercommit:     true,
		TiDBTmpStoragePath:  spill,
		TiKVDataDirFlag:     wideStore,
	})
	require.ErrorContains(t, err, "overlaps embedded TiKV data-dir/db")

	// Both trees can be wide. The overlap index should avoid comparing
	// every storage directory against every spill directory.
	require.NoError(t, os.Remove(filepath.Join(wideDB, "zlive")))
	wideSpill := filepath.Join(root, "wide-spill")
	require.NoError(t, os.Mkdir(wideSpill, 0o700))
	for i := range 4096 {
		require.NoError(t, os.Mkdir(filepath.Join(wideSpill, fmt.Sprintf("%04d", i)), 0o700))
	}
	_, err = validateEmbeddedResourceGuard(embeddedGuardInput{
		TotalMemBytes:       8 << 30,
		TiDBMemoryLimitSpec: "5%",
		AllowOvercommit:     true,
		TiDBTmpStoragePath:  wideSpill,
		TiKVDataDirFlag:     wideStore,
	})
	require.NoError(t, err)

	// 3. Fail-closed truncation: exceeding depth or directory budget on either
	// storage or spill side rejects startup even with AllowOvercommit=true.
	var emptyCfg tikvGuardTOML
	in := embeddedGuardInput{
		TotalMemBytes:      8 << 30,
		AllowOvercommit:    true,
		TiDBTmpStoragePath: spill,
		TiKVDataDirFlag:    deepStore,
	}
	// Remove the symlink and replace with a plain directory so only depth truncation triggers.
	require.NoError(t, os.Remove(filepath.Join(deepParent, "live")))
	require.NoError(t, os.Mkdir(filepath.Join(deepParent, "plain"), 0o700))
	err = validateEmbeddedStoragePathsWithLimits(in, &emptyCfg, embeddedWalkLimits{
		maxDepth:       4,
		maxStorageDirs: 1024,
		maxSpillDirs:   1024,
	})
	require.ErrorContains(t, err, "exceeds scan depth limit (4)")

	in.TiKVDataDirFlag = wideStore
	err = validateEmbeddedStoragePathsWithLimits(in, &emptyCfg, embeddedWalkLimits{
		maxDepth:       16,
		maxStorageDirs: 32,
		maxSpillDirs:   1024,
	})
	require.ErrorContains(t, err, "directory scan budget (32 directories) exhausted")

	// Spill-side depth and budget exhaustion also fail closed.
	require.NoError(t, os.MkdirAll(filepath.Join(spill, "s1", "s2", "s3"), 0o700))
	safeStore := filepath.Join(root, "safe-store")
	require.NoError(t, os.MkdirAll(safeStore, 0o700))
	in.TiKVDataDirFlag = safeStore
	err = validateEmbeddedStoragePathsWithLimits(in, &emptyCfg, embeddedWalkLimits{
		maxDepth:       2,
		maxStorageDirs: 1024,
		maxSpillDirs:   1024,
	})
	require.ErrorContains(t, err, "cannot verify TiDB tmp-storage-path")
	require.ErrorContains(t, err, "exceeds scan depth limit (2)")

	err = validateEmbeddedStoragePathsWithLimits(in, &emptyCfg, embeddedWalkLimits{
		maxDepth:       16,
		maxStorageDirs: 1024,
		maxSpillDirs:   2,
	})
	require.ErrorContains(t, err, "cannot verify TiDB tmp-storage-path")
	require.ErrorContains(t, err, "directory scan budget (2 directories) exhausted")

	if os.Geteuid() != 0 {
		lockedDir := filepath.Join(safeStore, "db", "unreadable")
		require.NoError(t, os.MkdirAll(lockedDir, 0o700))
		require.NoError(t, os.Chmod(lockedDir, 0o000))
		t.Cleanup(func() { _ = os.Chmod(lockedDir, 0o700) })
		_, err = validateEmbeddedResourceGuard(in)
		require.ErrorContains(t, err, "read TiKV data-dir/db")
		require.NoError(t, os.Chmod(lockedDir, 0o700))

		lockedSpill := filepath.Join(spill, "unreadable-spill")
		require.NoError(t, os.MkdirAll(lockedSpill, 0o700))
		require.NoError(t, os.Chmod(lockedSpill, 0o000))
		t.Cleanup(func() { _ = os.Chmod(lockedSpill, 0o700) })
		_, err = validateEmbeddedResourceGuard(in)
		require.ErrorContains(t, err, "read TiDB tmp-storage-path")
		require.NoError(t, os.Chmod(lockedSpill, 0o700))
	}
}

func TestEmbeddedImportIntoStorageProtection(t *testing.T) {
	for _, isCSE := range []bool{false, true} {
		t.Run(fmt.Sprintf("IsCSE=%t", isCSE), func(t *testing.T) {
			root := t.TempDir()
			tmp := filepath.Join(root, "tmp")
			storageParent := filepath.Join(root, "storage")
			data := filepath.Join(storageParent, "1")
			require.NoError(t, os.MkdirAll(tmp, 0o700))
			require.NoError(t, os.MkdirAll(data, 0o700))
			marker := filepath.Join(data, "kv.marker")
			require.NoError(t, os.WriteFile(marker, []byte("live-kv"), 0o600))

			cfg := config.NewConfig()
			cfg.TempDir = tmp
			cfg.Port = 4000
			cfg.TempStoragePath = filepath.Join(root, "tmp-storage")
			cfg.Instance.ServerMemoryLimit = "5%"

			// Single source of truth between config and importer.GetImportRootDir.
			importRoot := importer.GetImportRootDir(cfg)
			require.Equal(t, cfg.ImportTempDataDir(), importRoot)

			buildIn := func(dataDir string) embeddedGuardInput {
				in := buildEmbeddedGuardInput(cfg, 8<<30, "", dataDir)
				in.IsCSE = isCSE
				// Memory exemption must never relax storage path protection.
				in.AllowOvercommit = true
				return in
			}

			// 1. Safe sibling baseline passes.
			_, err := validateEmbeddedResourceGuard(buildIn(data))
			require.NoError(t, err)

			// 2. Exact import_identity.py scenario: import-4000 -> storage parent, task 1 -> storage/1.
			require.NoError(t, os.Symlink(storageParent, importRoot))
			sortDir := filepath.Join(importRoot, strconv.FormatInt(1, 10))
			aInfo, err := os.Stat(data)
			require.NoError(t, err)
			bInfo, err := os.Stat(sortDir)
			require.NoError(t, err)
			require.True(t, os.SameFile(aInfo, bInfo))

			_, err = validateEmbeddedResourceGuard(buildIn(data))
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")
			require.FileExists(t, marker)

			// Also rejected when caller omits TiDBImportTempDir but supplies TiDBTempDir + TiDBIngestTempDir.
			_, err = validateEmbeddedResourceGuard(embeddedGuardInput{
				TotalMemBytes:      8 << 30,
				AllowOvercommit:    true,
				TiDBTempDir:        tmp,
				TiDBIngestTempDir:  cfg.IngestTempDataDir(),
				TiDBTmpStoragePath: filepath.Join(root, "other-tmp-storage"),
				TiKVDataDirFlag:    data,
				IsCSE:              isCSE,
			})
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.NoError(t, os.Remove(importRoot))

			// 3. Same directory: import-4000 resolves to the exact same directory as data-dir.
			require.NoError(t, os.Symlink(data, importRoot))
			_, err = validateEmbeddedResourceGuard(buildIn(data))
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.NoError(t, os.Remove(importRoot))
			// Direct data-dir == temp-dir/import-4000 is also rejected before cleanup.
			_, err = validateEmbeddedResourceGuard(buildIn(importRoot))
			require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")

			// 4. Parent/child: data-dir nested inside absent import-4000 target on first boot.
			firstBootImport := filepath.Join(root, "first-boot-import")
			require.NoError(t, os.MkdirAll(firstBootImport, 0o700))
			require.NoError(t, os.Symlink(firstBootImport, importRoot))
			_, err = validateEmbeddedResourceGuard(buildIn(filepath.Join(firstBootImport, "1")))
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.NoError(t, os.Remove(importRoot))

			// 5. Child/parent: import-4000 symlinked inside data-dir.
			require.NoError(t, os.Symlink(filepath.Join(data, "import-sub"), importRoot))
			_, err = validateEmbeddedResourceGuard(buildIn(data))
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.NoError(t, os.Remove(importRoot))

			// 6. Parent symlink alias (simulating symlink/mount aliasing of storage parent).
			realShared := filepath.Join(root, "real-shared")
			require.NoError(t, os.MkdirAll(realShared, 0o700))
			aliasShared := filepath.Join(root, "alias-shared")
			require.NoError(t, os.Symlink(realShared, aliasShared))
			require.NoError(t, os.Symlink(filepath.Join(aliasShared, "import-vol"), importRoot))
			_, err = validateEmbeddedResourceGuard(buildIn(filepath.Join(realShared, "import-vol", "kv")))
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.NoError(t, os.Remove(importRoot))

			// 7. Leaf symlink inside import-4000 pointing to data-dir/db.
			dbDir := filepath.Join(data, "db")
			require.NoError(t, os.MkdirAll(dbDir, 0o700))
			require.NoError(t, os.MkdirAll(importRoot, 0o700))
			require.NoError(t, os.Symlink(dbDir, filepath.Join(importRoot, "1")))
			_, err = validateEmbeddedResourceGuard(buildIn(data))
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")
			require.NoError(t, os.Remove(filepath.Join(importRoot, "1")))

			// 8. Broken symlink inside import-4000 fails closed.
			require.NoError(t, os.Symlink(filepath.Join(root, "missing-target"), filepath.Join(importRoot, "broken")))
			_, err = validateEmbeddedResourceGuard(buildIn(data))
			require.ErrorContains(t, err, "resolve TiDB IMPORT INTO")
			require.NoError(t, os.Remove(filepath.Join(importRoot, "broken")))

			// 9. Shared temp-dir with another instance's import-4001 symlink is not walked by port 4000.
			otherPortLink := filepath.Join(tmp, "import-4001")
			require.NoError(t, os.Symlink(data, otherPortLink))
			_, err = validateEmbeddedResourceGuard(buildIn(data))
			require.NoError(t, err)
			require.FileExists(t, marker)
		})
	}
}

func TestEmbeddedCgroupBudgetAndAllowOvercommitPathInvariance(t *testing.T) {
	const gib = uint64(1 << 30)

	for _, isCSE := range []bool{false, true} {
		t.Run(fmt.Sprintf("IsCSE=%t", isCSE), func(t *testing.T) {
			root := t.TempDir()
			kvTOML := filepath.Join(root, "tikv.toml")
			require.NoError(t, os.WriteFile(kvTOML, []byte("memory-usage-limit = '3GiB'\n[storage.block-cache]\ncapacity = '1GiB'\n"), 0o600))

			cfg := config.NewConfig()
			cfg.TempDir = filepath.Join(root, "tmp")
			cfg.TempStoragePath = filepath.Join(root, "tmp-storage")
			cfg.Port = 4000
			kvDir := filepath.Join(root, "kv")

			// Under 8 GiB effective cgroup limit + 3 GiB TiKV: 5GiB TiDB (100%) is rejected, 3GiB (75%) passes.
			cfg.Instance.ServerMemoryLimit = "5GiB"
			in := buildEmbeddedGuardInput(cfg, 8*gib, kvTOML, kvDir)
			in.IsCSE = isCSE
			_, err := validateEmbeddedResourceGuard(in)
			require.ErrorContains(t, err, "exceeds 85% limit")

			cfg.Instance.ServerMemoryLimit = "3GiB"
			in = buildEmbeddedGuardInput(cfg, 8*gib, kvTOML, kvDir)
			in.IsCSE = isCSE
			res, err := validateEmbeddedResourceGuard(in)
			require.NoError(t, err)
			require.Equal(t, 3*gib, res.TiDBBudgetBytes)
			require.Equal(t, 3*gib, res.TiKVBudgetBytes)

			// Illegal IMPORT INTO storage overlap is still rejected even when AllowOvercommit is enabled.
			require.NoError(t, os.MkdirAll(cfg.TempDir, 0o700))
			require.NoError(t, os.MkdirAll(kvDir, 0o700))
			require.NoError(t, os.Symlink(kvDir, cfg.ImportTempDataDir()))
			in.AllowOvercommit = true
			_, err = validateEmbeddedResourceGuard(in)
			require.ErrorContains(t, err, "TiDB IMPORT INTO")
			require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")
		})
	}
}
