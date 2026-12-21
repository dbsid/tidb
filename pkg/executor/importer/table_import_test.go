// Copyright 2023 PingCAP, Inc.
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

package importer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/metapb"
	tidb "github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ingestor/ingestctrl"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"github.com/pingcap/tidb/pkg/util/syncutil"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/zap"
)

func TestPrepareSortDir(t *testing.T) {
	dir := t.TempDir()
	tidbCfg := &tidb.Config{
		Port:    4000,
		TempDir: dir,
	}
	e := &LoadDataController{
		logger: zap.NewNop(),
	}
	importDir := filepath.Join(dir, "import-4000")
	require.Equal(t, tidbCfg.ImportTempDataDir(), GetImportRootDir(tidbCfg))

	// 1. importDir does not exist: creates it and writes root ownership marker.
	sortDir, err := prepareSortDir(e, "1", tidbCfg)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(importDir, "1"), sortDir)
	info, err := os.Stat(importDir)
	require.NoError(t, err)
	require.True(t, info.IsDir())
	require.FileExists(t, filepath.Join(importDir, ImportOwnerMarkerFileName))
	info, err = os.Stat(sortDir)
	require.True(t, os.IsNotExist(err))
	require.Nil(t, info)

	// 2. importDir is a regular file: reject and preserve existing file without deleting it.
	require.NoError(t, os.RemoveAll(importDir))
	require.NoError(t, os.WriteFile(importDir, []byte("keep-me"), 0o600))
	_, err = prepareSortDir(e, "2", tidbCfg)
	require.ErrorContains(t, err, "exists as a non-directory")
	kept, err := os.ReadFile(importDir)
	require.NoError(t, err)
	require.Equal(t, "keep-me", string(kept))
	require.NoError(t, os.Remove(importDir))

	// 3. Re-create importDir cleanly; owned existing importDir succeeds.
	sortDir, err = prepareSortDir(e, "3", tidbCfg)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(importDir, "3"), sortDir)

	// 4. Empty pre-existing sortDir inside owned importDir is removed cleanly.
	require.NoError(t, os.Mkdir(sortDir, 0o755))
	sortDir, err = prepareSortDir(e, "3", tidbCfg)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(importDir, "3"), sortDir)
	_, err = os.Stat(sortDir)
	require.True(t, os.IsNotExist(err))

	// 5. Owned non-empty sortDir (carrying valid task marker) is removed on retry.
	require.NoError(t, os.Mkdir(sortDir, 0o700))
	require.NoError(t, WriteImportTaskOwnerMarker(importDir, sortDir, tidbCfg.Port, "3"))
	staleSST := filepath.Join(sortDir, "0001.sst")
	require.NoError(t, os.WriteFile(staleSST, []byte("sst"), 0o600))
	sortDir, err = prepareSortDir(e, "3", tidbCfg)
	require.NoError(t, err)
	_, err = os.Stat(sortDir)
	require.True(t, os.IsNotExist(err))
}

func TestPrepareSortDirEmbeddedAndOwnershipGuard(t *testing.T) {
	t.Cleanup(storageguard.ClearStorageDirs)

	e := &LoadDataController{logger: zap.NewNop()}

	t.Run("rejects unsafe task IDs", func(t *testing.T) {
		tidbCfg := &tidb.Config{Port: 4000, TempDir: t.TempDir()}
		for _, badID := range []string{"", ".", "..", "../1", "1/2", ImportOwnerMarkerFileName, "a\x00b"} {
			_, err := prepareSortDir(e, badID, tidbCfg)
			require.Error(t, err, "badID=%q", badID)
		}
	})

	t.Run("preserves symlink target and unowned directories", func(t *testing.T) {
		root := t.TempDir()
		tmp := filepath.Join(root, "tmp")
		storageParent := filepath.Join(root, "storage")
		kvTaskSlot := filepath.Join(storageParent, "1")
		require.NoError(t, os.MkdirAll(tmp, 0o700))
		require.NoError(t, os.MkdirAll(kvTaskSlot, 0o700))
		kvFile := filepath.Join(kvTaskSlot, "000005.ldb")
		require.NoError(t, os.WriteFile(kvFile, []byte(" precious-kv-data "), 0o600))

		tidbCfg := &tidb.Config{Port: 4000, TempDir: tmp}
		importDir := GetImportRootDir(tidbCfg)

		// Case A: import-4000 is a symlink to storageParent (exact import_identity.py layout).
		require.NoError(t, os.Symlink(storageParent, importDir))
		_, err := prepareSortDir(e, "1", tidbCfg)
		require.ErrorContains(t, err, "is a symbolic link")
		require.FileExists(t, kvFile)
		linkInfo, err := os.Lstat(importDir)
		require.NoError(t, err)
		require.NotZero(t, linkInfo.Mode()&os.ModeSymlink)
		require.NoError(t, os.Remove(importDir))

		// Case B: import-4000 is a real dir without marker containing unowned files (e.g. bind mount / legacy dir).
		require.NoError(t, os.MkdirAll(filepath.Join(importDir, "1"), 0o700))
		unowned := filepath.Join(importDir, "1", "unowned.sst")
		require.NoError(t, os.WriteFile(unowned, []byte("unowned"), 0o600))
		_, err = prepareSortDir(e, "2", tidbCfg)
		require.ErrorContains(t, err, "without TiDB ownership marker")
		require.FileExists(t, unowned)

		// Case C: import-4000 has valid root marker, but sortDir 1 has unowned files without task marker.
		require.NoError(t, ensureImportRootOwnerMarker(importDir, tidbCfg.Port))
		_, err = prepareSortDir(e, "1", tidbCfg)
		require.ErrorContains(t, err, "already exists with unowned files")
		require.FileExists(t, unowned)

		// Case D: sortDir has a task marker from a different task ID or port -> rejected & preserved.
		require.NoError(t, WriteImportTaskOwnerMarker(importDir, filepath.Join(importDir, "1"), 4001, "1"))
		_, err = prepareSortDir(e, "1", tidbCfg)
		require.ErrorContains(t, err, "ownership marker mismatch")
		require.FileExists(t, unowned)

		// Case E: sortDir itself is a symlink inside owned import-4000 -> rejected & target preserved.
		require.NoError(t, os.Symlink(kvTaskSlot, filepath.Join(importDir, "99")))
		_, err = prepareSortDir(e, "99", tidbCfg)
		require.ErrorContains(t, err, "is a symbolic link")
		require.FileExists(t, kvFile)
	})

	t.Run("detects post-startup symlink swap against registered embedded storage", func(t *testing.T) {
		for _, mode := range []string{"classic", "cse"} {
			t.Run(mode, func(t *testing.T) {
				t.Cleanup(storageguard.ClearStorageDirs)
				root := t.TempDir()
				storageDir := filepath.Join(root, "kv-"+mode)
				dbDir := filepath.Join(storageDir, "db")
				walDir := filepath.Join(storageDir, "rf-wal")
				require.NoError(t, os.MkdirAll(dbDir, 0o700))
				require.NoError(t, os.MkdirAll(walDir, 0o700))
				kvMarker := filepath.Join(dbDir, "CURRENT")
				require.NoError(t, os.WriteFile(kvMarker, []byte("MANIFEST-000001"), 0o600))

				protected := []storageguard.DirEntry{
					{Name: "data-dir", Raw: storageDir, Path: storageDir},
					{Name: "data-dir/db", Raw: dbDir, Path: dbDir},
				}
				if mode == "cse" {
					protected = append(protected, storageguard.DirEntry{
						Name: "rfengine.wal-sync-dir", Raw: walDir, Path: walDir,
					})
				}
				storageguard.RegisterStorageDirs(protected)

				// Startup began with safe temp-dir, then temp-dir was swapped to point inside storageDir.
				tmpParent := filepath.Join(root, "runtime")
				require.NoError(t, os.MkdirAll(tmpParent, 0o700))
				tempAlias := filepath.Join(tmpParent, "tidb-temp")
				require.NoError(t, os.Symlink(storageDir, tempAlias))

				tidbCfg := &tidb.Config{Port: 4000, TempDir: tempAlias}
				_, err := prepareSortDir(e, "1", tidbCfg)
				require.ErrorContains(t, err, "TiDB IMPORT INTO")
				require.ErrorContains(t, err, "overlaps embedded TiKV")
				require.FileExists(t, kvMarker)
				require.NoDirExists(t, filepath.Join(storageDir, "import-4000"))
			})
		}
	})
}

func TestPrepareSortDirConcurrentFirstBoot(t *testing.T) {
	t.Cleanup(storageguard.ClearStorageDirs)

	e := &LoadDataController{logger: zap.NewNop()}
	for _, preCreateEmptyRoot := range []bool{false, true} {
		name := "brand-new-root"
		if preCreateEmptyRoot {
			name = "pre-existing-empty-root"
		}
		t.Run(name, func(t *testing.T) {
			for iter := range 16 {
				tidbCfg := &tidb.Config{Port: 4000, TempDir: t.TempDir()}
				importDir := GetImportRootDir(tidbCfg)
				if preCreateEmptyRoot {
					require.NoError(t, os.MkdirAll(importDir, 0o700))
				}

				const workers = 16
				startCh := make(chan struct{})
				errs := make([]error, workers)
				dirs := make([]string, workers)
				var wg sync.WaitGroup
				wg.Add(workers)
				for i := range workers {
					go func(idx int) {
						defer wg.Done()
						<-startCh
						dirs[idx], errs[idx] = prepareSortDir(e, fmt.Sprintf("%d", idx+1), tidbCfg)
					}(i)
				}
				close(startCh)
				wg.Wait()

				for i := range workers {
					require.NoErrorf(t, errs[i], "iter=%d worker=%d", iter, i)
					require.Equal(t, filepath.Join(importDir, fmt.Sprintf("%d", i+1)), dirs[i])
				}
				require.NoError(t, verifyImportRootOwnerMarker(importDir, tidbCfg.Port))
				entries, err := os.ReadDir(importDir)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				require.Equal(t, ImportOwnerMarkerFileName, entries[0].Name())
			}
		})
	}
}

func TestCalculateSubtaskCnt(t *testing.T) {
	tests := []struct {
		totalSize       int64
		maxEngineSize   config.ByteSize
		executeNodeCnt  int
		cloudStorageURL string
		want            int
	}{
		{1, 500, 0, "", 1},
		{499, 500, 1, "", 1},
		{500, 500, 2, "", 1},
		{749, 500, 3, "", 1},
		{750, 500, 4, "", 2},
		{1249, 500, 5, "", 2},
		{1250, 500, 6, "", 3},
		{100, 30, 7, "", 3},

		{1, 500, 0, "url", 1},
		{499, 500, 1, "url", 1},
		{500, 500, 2, "url", 2},
		{749, 500, 3, "url", 3},
		{750, 500, 4, "url", 4},
		{1249, 500, 5, "url", 5},
		{1250, 500, 6, "url", 6},
		{100, 30, 2, "url", 4},
		{400, 99, 3, "url", 6},
		{500, 100, 5, "url", 5},
		{500, 200, 5, "url", 5},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d/%d", tt.totalSize, tt.maxEngineSize), func(t *testing.T) {
			e := &LoadDataController{
				Plan: &Plan{
					MaxEngineSize:   tt.maxEngineSize,
					CloudStorageURI: tt.cloudStorageURL,
				},
				TotalRealSize: tt.totalSize,
			}
			e.SetExecuteNodeCnt(tt.executeNodeCnt)
			if got := e.calculateSubtaskCnt(); got != tt.want {
				t.Errorf("calculateSubtaskCnt() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCalculateSubtaskCntUsesRealSizeNotFileSize(t *testing.T) {
	// Regression: compressed imports can have TotalFileSize << TotalRealSize.
	// Subtask planning must use decoded footprint (TotalRealSize), not on-disk bytes.
	e := &LoadDataController{
		Plan: &Plan{
			MaxEngineSize: 500,
			TotalFileSize: 100,
		},
		TotalRealSize: 1500,
	}
	require.Equal(t, 3, e.calculateSubtaskCnt())
	require.Equal(t, int64(500), e.getAdjustedMaxEngineSize())

	e.Plan.TotalFileSize = 1500
	e.TotalRealSize = 100
	require.Equal(t, 1, e.calculateSubtaskCnt())
	require.Equal(t, int64(100), e.getAdjustedMaxEngineSize())
}

func TestLoadDataControllerGetAdjustedMaxEngineSize(t *testing.T) {
	tests := []struct {
		totalSize       int64
		maxEngineSize   config.ByteSize
		executeNodeCnt  int
		cloudStorageURL string
		want            int64
	}{
		{1, 500, 0, "", 1},
		{499, 500, 1, "", 499},
		{500, 500, 2, "", 500},
		{749, 500, 3, "", 749},
		{750, 500, 4, "", 375},
		{1249, 500, 5, "", 625},
		{1250, 500, 6, "", 417},
		// ceil(100/3)
		{100, 30, 7, "", 34},

		{1, 500, 0, "url", 1},
		{499, 500, 1, "url", 499},
		{500, 500, 2, "url", 250},
		{749, 500, 3, "url", 250},
		{750, 500, 4, "url", 188},
		{1249, 500, 5, "url", 250},
		{1250, 500, 6, "url", 209},
		{100, 30, 2, "url", 25},
		{400, 99, 3, "url", 67},
		{500, 100, 5, "url", 100},
		{500, 200, 5, "url", 100},
		{500, 100, 1, "url", 100},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d/%d", tt.totalSize, tt.maxEngineSize), func(t *testing.T) {
			e := &LoadDataController{
				Plan: &Plan{
					MaxEngineSize:   tt.maxEngineSize,
					CloudStorageURI: tt.cloudStorageURL,
				},
				TotalRealSize: tt.totalSize,
			}
			e.SetExecuteNodeCnt(tt.executeNodeCnt)
			if got := e.getAdjustedMaxEngineSize(); got != tt.want {
				t.Errorf("getAdjustedMaxEngineSize() = %v, want %v", got, tt.want)
			}
		})
	}
}

type mockPDClient struct {
	pd.Client
}

// GetAllStores return fake stores.
func (c *mockPDClient) GetAllStores(context.Context, ...opt.GetStoreOption) ([]*metapb.Store, error) {
	return nil, nil
}

func (c *mockPDClient) Close() {
}

func (c *mockPDClient) WithCallerComponent(_ caller.Component) pd.Client {
	return c
}

func TestGetRegionSplitSizeKeys(t *testing.T) {
	bak := NewClientWithAPIContext
	t.Cleanup(func() {
		NewClientWithAPIContext = bak
	})
	NewClientWithAPIContext = func(_ context.Context, _ pd.APIContext, _ caller.Component, _ []string, _ pd.SecurityOption, _ ...opt.ClientOption) (pd.Client, error) {
		return nil, errors.New("mock error")
	}
	_, _, err := GetRegionSplitSizeKeys(context.Background())
	require.ErrorContains(t, err, "mock error")

	NewClientWithAPIContext = func(_ context.Context, _ pd.APIContext, _ caller.Component, _ []string, _ pd.SecurityOption, _ ...opt.ClientOption) (pd.Client, error) {
		return &mockPDClient{}, nil
	}
	_, _, err = GetRegionSplitSizeKeys(context.Background())
	require.ErrorContains(t, err, "get region split size and keys failed")
	// no positive case, more complex to mock it
}

type recordingEngineWriter struct {
	appended int
}

func (w *recordingEngineWriter) AppendRows(context.Context, []string, encode.Rows) error {
	w.appended++
	return nil
}

func (*recordingEngineWriter) IsSynced() bool { return true }

func (*recordingEngineWriter) Close(context.Context) (common.ChunkFlushStatus, error) {
	return nil, nil
}

func TestDataDeliverStopsOnSortDirOwnershipError(t *testing.T) {
	ti := &TableImporter{}
	require.NoError(t, ti.OwnershipErr())
	ownErr := &ingestctrl.LocalStoreOwnershipError{Err: errors.New("owner marker changed")}
	ti.recordOwnershipErr(ownErr)
	ti.recordOwnershipErr(errors.New("later error"))
	require.Same(t, ownErr, ti.OwnershipErr())

	dataWriter, indexWriter := &recordingEngineWriter{}, &recordingEngineWriter{}
	deliver := &dataDeliver{
		logger:        zap.NewNop(),
		kvBatch:       make(chan *encodedKVGroupBatch, 1),
		diskQuotaLock: new(syncutil.RWMutex),
		dataWriter:    dataWriter,
		indexWriter:   indexWriter,
		ownershipErr:  ti.OwnershipErr,
	}
	deliver.kvBatch <- &encodedKVGroupBatch{}
	err := deliver.deliverLoop(context.Background())
	require.True(t, ingestctrl.IsLocalStoreOwnershipError(err), "%v", err)
	require.False(t, common.IsRetryableError(err))
	require.Zero(t, dataWriter.appended)
	require.Zero(t, indexWriter.appended)

	_, err = ti.ImportAndCleanup(context.Background(), nil)
	require.Same(t, ownErr, err)
}

func TestSetImportSortDirHooksBindTaskOwnership(t *testing.T) {
	tempDir := t.TempDir()
	tidbCfg := &tidb.Config{TempDir: tempDir, Port: 4000}
	var cfg ingestctrl.BackendConfig
	setImportSortDirHooks(&cfg, tidbCfg, "42")
	sortDir := filepath.Join(GetImportRootDir(tidbCfg), "42")
	require.NoError(t, os.MkdirAll(sortDir, 0o700))
	require.NoError(t, cfg.OnSortDirCreated(sortDir))
	require.NoError(t, cfg.VerifySortDirBeforeCleanup(sortDir))
	var other ingestctrl.BackendConfig
	setImportSortDirHooks(&other, tidbCfg, "43")
	require.ErrorContains(t, other.VerifySortDirBeforeCleanup(sortDir), "ownership marker mismatch")
}

func TestSortDirGuardConcurrentVanishedChildAndTrailingSlashSymlink(t *testing.T) {
	t.Cleanup(storageguard.ClearStorageDirs)

	root := t.TempDir()
	importDir := filepath.Join(root, "import-4000")
	sortDir := filepath.Join(importDir, "task-1")
	require.NoError(t, os.MkdirAll(sortDir, 0o700))
	require.NoError(t, WriteImportTaskOwnerMarker(importDir, sortDir, 4000, "task-1"))

	// 1. verifyNoSymlinksInOwnedTree tolerates concurrent vanished non-root child
	// directories while remaining fail-closed if the root itself does not exist.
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
			d := filepath.Join(sortDir, fmt.Sprintf("pebble-%d", i%8))
			_ = os.Mkdir(d, 0o700)
			_ = os.Mkdir(filepath.Join(d, "sub"), 0o700)
			_ = os.RemoveAll(d)
		}
	}()
	for range 120 {
		require.NoError(t, verifyNoSymlinksInOwnedTree(sortDir))
		require.NoError(t, VerifyImportSortDirForCleanup(importDir, sortDir, 4000, "task-1"))
	}
	close(stopCh)
	wg.Wait()

	missingRoot := filepath.Join(importDir, "does-not-exist")
	err := verifyNoSymlinksInOwnedTree(missingRoot)
	require.ErrorIs(t, err, os.ErrNotExist)

	// 2. Trailing slashes must not bypass symlink rejection in
	// VerifyImportSortDirForCleanup or writeMarkerAtomically.
	externalDir := filepath.Join(root, "external-target")
	require.NoError(t, os.MkdirAll(externalDir, 0o700))
	symlinkDir := filepath.Join(importDir, "task-link")
	require.NoError(t, os.Symlink(externalDir, symlinkDir))

	err = writeMarkerAtomically(symlinkDir+string(filepath.Separator), formatImportOwnerMarker(importOwnerMarkerKindTask, 4000, "task-link"))
	require.ErrorContains(t, err, "not a real directory")
	require.NoFileExists(t, filepath.Join(externalDir, ImportOwnerMarkerFileName))

	// Even if externalDir has a matching marker file, trailing slash must not bypass symlink check.
	require.NoError(t, os.WriteFile(
		filepath.Join(externalDir, ImportOwnerMarkerFileName),
		formatImportOwnerMarker(importOwnerMarkerKindTask, 4000, "task-link"),
		0o600,
	))
	err = VerifyImportSortDirForCleanup(importDir+string(filepath.Separator), symlinkDir+string(filepath.Separator), 4000, "task-link")
	require.ErrorContains(t, err, "not a regular directory")
}
