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
