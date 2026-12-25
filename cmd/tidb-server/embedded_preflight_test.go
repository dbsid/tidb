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
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/store/embedded"
	"github.com/stretchr/testify/require"
)

const embeddedGuardDataDirEnv = "TIDB_TEST_EMBEDDED_GUARD_DATA_DIR"

// The embedded store needs a static library, but the ordering in main() does
// not. Replace only the flag plumbing, so every build checks that the guard
// runs before spill cleanup, at startup and under --config-check.
func TestEmbeddedGuardBeforeCleanup(t *testing.T) {
	if dataDir, ok := os.LookupEnv(embeddedGuardDataDirEnv); ok {
		embeddedPreflight = func(cfg *config.Config) *embeddedGuardResult {
			in := buildEmbeddedGuardInput(cfg, 8<<30, "", dataDir)
			in.AllowOvercommit = true
			return mustPassEmbeddedGuard(in)
		}
		os.Args = append([]string{os.Args[0]}, flag.Args()...)
		main()
		t.Fatal("expected process to exit")
	}
	root := t.TempDir()
	tidbConfig := filepath.Join(root, "tidb.toml")
	temp := filepath.Join(root, "temp")
	require.NoError(t, os.Mkdir(temp, 0o700))
	require.NoError(t, os.WriteFile(tidbConfig, []byte("tmp-storage-path = '"+root+"'\ntemp-dir = '"+temp+"'\n"), 0o600))
	cfg := config.NewConfig()
	cfg.TempStoragePath = root
	cfg.Port = 27211
	cfg.UpdateTempStoragePath()
	kv := filepath.Join(cfg.TempStoragePath, "demo-kv")
	require.NoError(t, os.MkdirAll(kv, 0o700))
	marker := filepath.Join(kv, "marker")
	require.NoError(t, os.WriteFile(marker, nil, 0o600))
	// Together with the lock file, this reaches the cleanup threshold.
	require.NoError(t, os.WriteFile(filepath.Join(cfg.TempStoragePath, "second-item"), nil, 0o600))

	run := func(dataDir string, args ...string) (string, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEmbeddedGuardBeforeCleanup$", "--",
			"--config="+tidbConfig, "--store=tikv", "--path=127.0.0.1:27200", "-P", "27211")
		cmd.Args = append(cmd.Args, args...)
		cmd.Env = append(os.Environ(), embeddedGuardDataDirEnv+"="+dataDir)
		output, err := cmd.CombinedOutput()
		require.NoError(t, ctx.Err(), string(output))
		return string(output), err
	}
	output, err := run(filepath.Join(root, "sibling"), "--config-check")
	require.NoError(t, err, output)
	require.Contains(t, output, "config check successful")

	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(kv, args...)
		require.Error(t, err, output)
		require.Contains(t, output, "overlaps embedded TiKV data-dir")
		require.FileExists(t, marker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}

	// F3 regression: data-dir itself is outside spill, but data-dir/db (or a
	// deeply nested symlink db/a/b/c/d/e/live) points into spill. Both
	// --config-check and startup must reject before InitializeTempDir deletes marker.
	store := filepath.Join(root, "store")
	require.NoError(t, os.MkdirAll(store, 0o700))
	require.NoError(t, os.Symlink(kv, filepath.Join(store, "db")))
	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(store, args...)
		require.Error(t, err, output)
		require.Contains(t, output, "overlaps embedded TiKV data-dir/db")
		require.FileExists(t, marker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}

	deepStore := filepath.Join(root, "deep-store")
	deepDir := filepath.Join(deepStore, "db", "a", "b", "c", "d", "e")
	require.NoError(t, os.MkdirAll(deepDir, 0o700))
	require.NoError(t, os.Symlink(kv, filepath.Join(deepDir, "live")))
	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(deepStore, args...)
		require.Error(t, err, output)
		require.Contains(t, output, "overlaps embedded TiKV data-dir/db")
		require.FileExists(t, marker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}

	// DDL ingest periodically removes numeric job directories under the
	// effective SQL port's temp-dir/tmp_ddl-{port}, even through a symlink.
	slots := filepath.Join(root, "slots")
	job := filepath.Join(slots, "987654321")
	require.NoError(t, os.MkdirAll(job, 0o700))
	jobMarker := filepath.Join(job, "marker")
	require.NoError(t, os.WriteFile(jobMarker, nil, 0o600))
	require.NoError(t, os.Symlink(slots, filepath.Join(temp, "tmp_ddl-27211")))
	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(job, args...)
		require.Error(t, err, output)
		require.Contains(t, output, "tmp_ddl-27211")
		require.Contains(t, output, "overlaps embedded TiKV data-dir")
		require.FileExists(t, jobMarker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}
	// IMPORT INTO cleans task directories under temp-dir/import-{port}.
	importSlots := filepath.Join(root, "import-slots")
	importTaskDir := filepath.Join(importSlots, "1")
	require.NoError(t, os.MkdirAll(importTaskDir, 0o700))
	importMarker := filepath.Join(importTaskDir, "marker")
	require.NoError(t, os.WriteFile(importMarker, nil, 0o600))
	require.NoError(t, os.Symlink(importSlots, filepath.Join(temp, "import-27211")))
	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(importTaskDir, args...)
		require.Error(t, err, output)
		require.Contains(t, output, "import-27211")
		require.Contains(t, output, "overlaps embedded TiKV data-dir")
		require.FileExists(t, importMarker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}
	require.NoError(t, os.Remove(filepath.Join(temp, "import-27211")))

	// Other ports may use the shared temp-dir. Do not walk their trees.
	sibling := filepath.Join(root, "sibling")
	require.NoError(t, os.Mkdir(sibling, 0o700))
	require.NoError(t, os.Symlink(sibling, filepath.Join(temp, "tmp_ddl-27212")))
	require.NoError(t, os.Symlink(sibling, filepath.Join(temp, "import-27212")))
	output, err = run(sibling, "--config-check")
	require.NoError(t, err, output)
	require.Contains(t, output, "config check successful")
}

const embeddedIdentityMismatchEnv = "TIDB_TEST_EMBEDDED_IDENTITY_MISMATCH"

func TestEmbeddedEngineIdentityMismatchBeforeCleanup(t *testing.T) {
	if msg, ok := os.LookupEnv(embeddedIdentityMismatchEnv); ok {
		verifyEmbeddedEngineIdentity = func(expectCSE bool) (embedded.EngineInfo, error) {
			return embedded.EngineInfo{}, errors.New(msg)
		}
		embeddedPreflight = func(cfg *config.Config) *embeddedGuardResult {
			_ = mustVerifyEmbeddedEngineIdentity(kerneltype.IsCSE())
			return nil
		}
		os.Args = append([]string{os.Args[0]}, flag.Args()...)
		main()
		t.Fatal("expected process to exit")
	}

	root := t.TempDir()
	tidbConfig := filepath.Join(root, "tidb.toml")
	temp := filepath.Join(root, "temp")
	require.NoError(t, os.Mkdir(temp, 0o700))
	require.NoError(t, os.WriteFile(tidbConfig, []byte("tmp-storage-path = '"+root+"'\ntemp-dir = '"+temp+"'\n"), 0o600))

	cfg := config.NewConfig()
	cfg.TempStoragePath = root
	cfg.Port = 27213
	cfg.UpdateTempStoragePath()

	kv := filepath.Join(cfg.TempStoragePath, "demo-kv")
	require.NoError(t, os.MkdirAll(kv, 0o700))
	marker := filepath.Join(kv, "marker")
	require.NoError(t, os.WriteFile(marker, []byte("keep-me"), 0o600))
	secondItem := filepath.Join(cfg.TempStoragePath, "second-item")
	require.NoError(t, os.WriteFile(secondItem, []byte("keep-second"), 0o600))

	ddlJobDir := filepath.Join(temp, "tmp_ddl-27213", "12345")
	require.NoError(t, os.MkdirAll(ddlJobDir, 0o700))
	ddlMarker := filepath.Join(ddlJobDir, "ddl-marker")
	require.NoError(t, os.WriteFile(ddlMarker, []byte("keep-ddl"), 0o600))

	run := func(args ...string) (string, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEmbeddedEngineIdentityMismatchBeforeCleanup$", "--",
			"--config="+tidbConfig, "--store=tikv", "--path=127.0.0.1:27200", "-P", "27213")
		cmd.Args = append(cmd.Args, args...)
		cmd.Env = append(os.Environ(), embeddedIdentityMismatchEnv+"=embedded engine artifact mismatch: wrong staticlib")
		output, err := cmd.CombinedOutput()
		require.NoError(t, ctx.Err(), string(output))
		return string(output), err
	}

	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err := run(args...)
		require.Error(t, err, output)
		require.Contains(t, output, "embedded TiKV startup rejected by engine identity check")
		require.Contains(t, output, "embedded engine artifact mismatch: wrong staticlib")
		require.FileExists(t, marker)
		require.FileExists(t, secondItem)
		require.FileExists(t, ddlMarker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}
}
