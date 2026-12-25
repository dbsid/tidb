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

package storageguard

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVerifyImportDirsDetectsPostStartupSymlinkAndOverlap(t *testing.T) {
	t.Cleanup(ClearStorageDirs)

	root := t.TempDir()
	storageParent := filepath.Join(root, "storage")
	kvData := filepath.Join(storageParent, "1")
	require.NoError(t, os.MkdirAll(filepath.Join(kvData, "db"), 0o700))

	RegisterStorageDirs([]DirEntry{
		{Name: "data-dir", Raw: kvData, Path: kvData},
		{Name: "data-dir/db", Raw: filepath.Join(kvData, "db"), Path: filepath.Join(kvData, "db")},
	})
	require.True(t, IsActive())

	safeImport := filepath.Join(root, "tmp", "import-4000")
	require.NoError(t, VerifyImportDirs(safeImport, filepath.Join(safeImport, "1")))

	// Post-startup symlink swap: import-4000 -> storage parent, task 1 -> storage/1.
	require.NoError(t, os.MkdirAll(filepath.Dir(safeImport), 0o700))
	require.NoError(t, os.Symlink(storageParent, safeImport))
	err := VerifyImportDirs(safeImport, filepath.Join(safeImport, "1"))
	require.ErrorContains(t, err, "TiDB IMPORT INTO")
	require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")

	// Leaf symlink inside sortDir pointing to data-dir/db.
	require.NoError(t, os.Remove(safeImport))
	sortDir := filepath.Join(safeImport, "42")
	require.NoError(t, os.MkdirAll(sortDir, 0o700))
	require.NoError(t, os.Symlink(filepath.Join(kvData, "db"), filepath.Join(sortDir, "nested-link")))
	err = VerifyImportDirs(safeImport, sortDir)
	require.ErrorContains(t, err, "overlaps embedded TiKV data-dir")
}

func TestVerifyImportDirsRejectsEmptyPaths(t *testing.T) {
	t.Cleanup(ClearStorageDirs)

	root := t.TempDir()
	validImport := filepath.Join(root, "import-4000")
	validSort := filepath.Join(validImport, "1")

	for _, active := range []bool{false, true} {
		if active {
			kvData := filepath.Join(root, "kv")
			require.NoError(t, os.MkdirAll(kvData, 0o700))
			RegisterStorageDirs([]DirEntry{{Name: "data-dir", Raw: kvData, Path: kvData}})
		} else {
			ClearStorageDirs()
		}
		for _, empty := range []string{"", "   ", "\t"} {
			err := VerifyImportDirs(empty, validSort)
			require.ErrorContains(t, err, "empty TiDB IMPORT INTO directory")
			err = VerifyImportDirs(validImport, empty)
			require.ErrorContains(t, err, "empty TiDB IMPORT INTO sort directory")
		}
	}
}

func TestCollectStorageSubDirsTransientENOENTAndFailClosed(t *testing.T) {
	t.Cleanup(ClearStorageDirs)

	root := t.TempDir()
	kvData := filepath.Join(root, "kv")
	snapDir := filepath.Join(kvData, "snap")
	require.NoError(t, os.MkdirAll(snapDir, 0o700))
	safeImport := filepath.Join(root, "tmp", "import-4000")
	safeSort := filepath.Join(safeImport, "1")

	// 1. Direct unit check: vanished non-symlink child is tolerated, while vanished symlink target fails closed.
	walked := 0
	visited := make(map[string]int)
	seenOut := make(map[string]struct{})
	var out []resolvedDir
	vanished := filepath.Join(snapDir, "vanished-tmp-dir")
	require.NoError(t, collectStorageSubDirs("data-dir", vanished, vanished, false, false, DefaultMaxWalkDepth, DefaultWalkLimits, &walked, visited, seenOut, &out))
	err := collectStorageSubDirs("data-dir", vanished, vanished, false, true, DefaultMaxWalkDepth, DefaultWalkLimits, &walked, visited, seenOut, &out)
	require.Error(t, err)
	require.ErrorIs(t, err, os.ErrNotExist)

	// 2. Live concurrent subdirectory churn inside registered data-dir does not fail VerifyImportDirs.
	RegisterStorageDirs([]DirEntry{{Name: "data-dir", Raw: kvData, Path: kvData}})
	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopCh:
				return
			default:
			}
			d := filepath.Join(snapDir, fmt.Sprintf("tmp-%d", i%8))
			_ = os.Mkdir(d, 0o700)
			_ = os.Mkdir(filepath.Join(d, "nested"), 0o700)
			_ = os.RemoveAll(d)
		}
	}()
	for range 100 {
		require.NoError(t, VerifyImportDirs(safeImport, safeSort))
	}
	close(stopCh)
	wg.Wait()

	// 3. Broken symlink inside registered data-dir still fails closed via ResolveDir.
	brokenLink := filepath.Join(kvData, "broken-sub")
	require.NoError(t, os.Symlink(filepath.Join(root, "does-not-exist"), brokenLink))
	err = VerifyImportDirs(safeImport, safeSort)
	require.ErrorContains(t, err, "resolve TiKV data-dir")
	require.NoError(t, os.Remove(brokenLink))

	// 4. Permission-denied subdirectory inside registered data-dir still fails closed.
	if os.Geteuid() != 0 {
		noPermDir := filepath.Join(kvData, "no-perm")
		require.NoError(t, os.Mkdir(noPermDir, 0o700))
		require.NoError(t, os.Chmod(noPermDir, 0o000))
		t.Cleanup(func() { _ = os.Chmod(noPermDir, 0o700) })
		err = VerifyImportDirs(safeImport, safeSort)
		require.ErrorContains(t, err, "read TiKV data-dir")
		require.NoError(t, os.Chmod(noPermDir, 0o700))
		require.NoError(t, os.Remove(noPermDir))
	}
}

func TestCollectExistingSpillSubDirsConcurrentVanishedChildAndSymlinkFailClosed(t *testing.T) {
	t.Cleanup(ClearStorageDirs)

	root := t.TempDir()
	kvData := filepath.Join(root, "kv")
	require.NoError(t, os.MkdirAll(kvData, 0o700))
	RegisterStorageDirs([]DirEntry{{Name: "data-dir", Raw: kvData, Path: kvData}})

	importDir := filepath.Join(root, "import-4000")
	sortDir := filepath.Join(importDir, "task-1")
	require.NoError(t, os.MkdirAll(sortDir, 0o700))

	// Concurrent non-symlink child directory churn under sortDir must not fail
	// CollectExistingSpillSubDirs or VerifyImportDirs.
	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopCh:
				return
			default:
			}
			d := filepath.Join(sortDir, fmt.Sprintf("tmp-engine-%d", i%8))
			_ = os.Mkdir(d, 0o700)
			_ = os.Mkdir(filepath.Join(d, "nested"), 0o700)
			_ = os.RemoveAll(d)
		}
	}()
	for range 120 {
		_, err := CollectExistingSpillSubDirs("sort dir", sortDir, sortDir, DefaultMaxWalkDepth, DefaultMaxSpillWalkDirs)
		require.NoError(t, err)
		require.NoError(t, VerifyImportDirs(importDir, sortDir))
	}
	close(stopCh)
	wg.Wait()

	// Broken symlink inside sortDir still fails closed.
	brokenLink := filepath.Join(sortDir, "broken-link")
	require.NoError(t, os.Symlink(filepath.Join(root, "missing-target"), brokenLink))
	_, err := CollectExistingSpillSubDirs("sort dir", sortDir, sortDir, DefaultMaxWalkDepth, DefaultMaxSpillWalkDirs)
	require.ErrorContains(t, err, "resolve TiDB sort dir")
	require.NoError(t, os.Remove(brokenLink))

	// Unreadable symlink target inside sortDir still fails closed.
	if os.Geteuid() != 0 {
		noPermTarget := filepath.Join(root, "no-perm-target")
		require.NoError(t, os.Mkdir(noPermTarget, 0o700))
		require.NoError(t, os.Chmod(noPermTarget, 0o000))
		t.Cleanup(func() { _ = os.Chmod(noPermTarget, 0o700) })
		link := filepath.Join(sortDir, "no-perm-link")
		require.NoError(t, os.Symlink(noPermTarget, link))
		_, err = CollectExistingSpillSubDirs("sort dir", sortDir, sortDir, DefaultMaxWalkDepth, DefaultMaxSpillWalkDirs)
		require.ErrorContains(t, err, "read TiDB sort dir")
		require.NoError(t, os.Remove(link))
		require.NoError(t, os.Chmod(noPermTarget, 0o700))
	}
}
