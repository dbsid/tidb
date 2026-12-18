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
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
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
		{"storage.block-cache.capacity = '7GiB'", "block-cache.capacity"},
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
	require.False(t, isSubPath(spill, filepath.Join(alias, "db")))
	require.True(t, isSameDirOrAncestor(spill, filepath.Join(alias, "missing", "db")))
	require.True(t, isSameDirOrAncestor(spill, spill))
	require.False(t, isSameDirOrAncestor(filepath.Join(root, "absent"), spill))
	require.False(t, isSameDirOrAncestor(spill, root))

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
