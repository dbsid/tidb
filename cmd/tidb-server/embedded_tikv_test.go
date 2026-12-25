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
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

// Both startup and --config-check exit the process. Use real flags and the
// real temp directory initialisation so this test detects ordering regressions.
func TestEmbeddedPreflightBeforeCleanup(t *testing.T) {
	if os.Getenv("TIDB_TEST_EMBEDDED_PREFLIGHT") == "1" {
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
	cfg.Port = 27210
	cfg.UpdateTempStoragePath()
	kv := filepath.Join(cfg.TempStoragePath, "demo-kv")
	require.NoError(t, os.MkdirAll(kv, 0o700))
	marker := filepath.Join(kv, "marker")
	require.NoError(t, os.WriteFile(marker, nil, 0o600))
	// Together with the lock file, this reaches the cleanup threshold.
	require.NoError(t, os.WriteFile(filepath.Join(cfg.TempStoragePath, "second-item"), nil, 0o600))

	run := func(args ...string) (string, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEmbeddedPreflightBeforeCleanup$", "--",
			"--config="+tidbConfig, "--store=tikv", "--path=127.0.0.1:27200", "-P", "27210",
			"--tikv.addr=127.0.0.1:27230", "--tikv.allow-overcommit-memory")
		cmd.Args = append(cmd.Args, args...)
		cmd.Env = append(os.Environ(), "TIDB_TEST_EMBEDDED_PREFLIGHT=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, ctx.Err(), string(output))
		return string(output), err
	}
	output, err := run("--config-check", "--tikv.data-dir="+filepath.Join(root, "sibling"))
	require.NoError(t, err, output)
	require.Contains(t, output, "config check successful")

	missing := "--tikv.config=" + filepath.Join(root, "missing.toml")
	output, err = run("--config-check", "--tikv.addr=", missing)
	require.NoError(t, err, output)
	require.Contains(t, output, "config check successful")

	output, err = run("--config-check", missing)
	require.Error(t, err, output)
	require.Contains(t, output, "read --tikv.config")

	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(append(args, "--tikv.data-dir="+kv)...)
		require.Error(t, err, output)
		require.Contains(t, output, "overlaps embedded TiKV data-dir")
		require.FileExists(t, marker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}

	store := filepath.Join(root, "store")
	require.NoError(t, os.MkdirAll(store, 0o700))
	require.NoError(t, os.Symlink(kv, filepath.Join(store, "db")))
	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(append(args, "--tikv.data-dir="+store)...)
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
		output, err = run(append(args, "--tikv.data-dir="+deepStore)...)
		require.Error(t, err, output)
		require.Contains(t, output, "overlaps embedded TiKV data-dir/db")
		require.FileExists(t, marker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}

	importSlots := filepath.Join(root, "import-slots")
	importTaskDir := filepath.Join(importSlots, "1")
	require.NoError(t, os.MkdirAll(importTaskDir, 0o700))
	importMarker := filepath.Join(importTaskDir, "marker")
	require.NoError(t, os.WriteFile(importMarker, nil, 0o600))
	require.NoError(t, os.Symlink(importSlots, filepath.Join(temp, "import-27210")))
	for _, args := range [][]string{{"--config-check"}, {}} {
		output, err = run(append(args, "--tikv.data-dir="+importTaskDir)...)
		require.Error(t, err, output)
		require.Contains(t, output, "import-27210")
		require.Contains(t, output, "overlaps embedded TiKV data-dir")
		require.FileExists(t, importMarker)
		require.NoFileExists(t, filepath.Join(cfg.TempStoragePath, "_dir.lock"))
	}
}
