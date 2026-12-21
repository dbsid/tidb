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

package ingestctrl

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/br/pkg/mock/mocklocal"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func getBackendConfig(t *testing.T) BackendConfig {
	return BackendConfig{
		MemTableSize:                config.DefaultEngineMemCacheSize,
		MaxOpenFiles:                1000,
		DisableAutomaticCompactions: true,
		LocalStoreDir:               path.Join(t.TempDir(), "sorted-kv"),
		DupeDetectEnabled:           false,
		DuplicateDetectOpt:          common.DupDetectOpt{},
		WorkerConcurrency:           toAtomic(8),
		LocalWriterMemCacheSize:     config.DefaultLocalWriterMemCacheSize,
		CheckpointEnabled:           false,
	}
}

func TestEngineManager(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	storeHelper := mocklocal.NewMockStoreHelper(ctrl)
	ctx := context.Background()
	syncMapLen := func(m *sync.Map) int {
		count := 0
		m.Range(func(key, value any) bool {
			count++
			return true
		})
		return count
	}
	isEmptyDir := func(name string) bool {
		f, err := os.Open(name)
		require.NoError(t, err)
		defer f.Close()
		_, err = f.Readdirnames(1) // Or f.Readdir(1)
		if err == io.EOF {
			return true
		}
		require.Fail(t, err.Error())
		return false
	}

	backendConfig := getBackendConfig(t)
	em, err := newEngineManager(backendConfig, storeHelper, log.L())
	require.NoError(t, err)
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	engine1ID := uuid.New()
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engine1ID))
	require.Equal(t, 1, syncMapLen(&em.engines))
	_, ok := em.engines.Load(engine1ID)
	require.True(t, ok)
	require.True(t, ctrl.Satisfied())
	require.Len(t, em.engineFileSizes(), 1)

	require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, engine1ID))
	require.Equal(t, 0, int(em.getImportedKVCount(engine1ID)))
	// close non-existent engine
	require.ErrorContains(t, em.closeEngine(ctx, &backend.EngineConfig{}, uuid.New()), "does not exist")

	// reset non-existent engine should work
	require.NoError(t, em.resetEngine(ctx, uuid.New(), false))
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	require.NoError(t, em.resetEngine(ctx, engine1ID, false))
	require.Equal(t, 1, syncMapLen(&em.engines))
	_, ok = em.engines.Load(engine1ID)
	require.True(t, ok)
	require.True(t, ctrl.Satisfied())

	require.NoError(t, em.cleanupEngine(ctx, uuid.New()))
	require.NoError(t, em.cleanupEngine(ctx, engine1ID))
	require.Equal(t, 0, syncMapLen(&em.engines))

	require.True(t, isEmptyDir(backendConfig.LocalStoreDir))
	em.close()
}

func TestCleanupAllLocalEnginesLogsErrorOnly(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	storeHelper := mocklocal.NewMockStoreHelper(ctrl)

	observedCore, observedLogs := observer.New(zapcore.DebugLevel)
	backendConfig := getBackendConfig(t)
	em, err := newEngineManager(backendConfig, storeHelper, log.Wrap(zap.New(observedCore)))
	require.NoError(t, err)

	ctx := context.Background()
	engineID := uuid.New()
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(0), int64(0), nil)
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engineID))

	engineVal, ok := em.engines.Load(engineID)
	require.True(t, ok)
	engineVal.(*Engine).ingestErr.Set(errors.New("injected finishWrite error"))

	em.cleanupAllLocalEngines(ctx)
	require.Empty(t, em.engineFileSizes())

	logEntries := observedLogs.FilterMessage("cleanup all local engines failed").All()
	require.Len(t, logEntries, 1)
	require.Contains(t, logEntries[0].ContextMap()["error"], "injected finishWrite error")

	em.close()
}

func TestEngineManagerCloseRefusesMidTaskSymlinkOrUnownedSwap(t *testing.T) {
	t.Cleanup(storageguard.ClearStorageDirs)

	t.Run("mid-task symlink swap to protected storage", func(t *testing.T) {
		t.Cleanup(storageguard.ClearStorageDirs)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		protectedKV := filepath.Join(root, "kv-data")
		require.NoError(t, os.MkdirAll(protectedKV, 0o700))
		sentinel := filepath.Join(protectedKV, "CURRENT")
		require.NoError(t, os.WriteFile(sentinel, []byte("MANIFEST-000001"), 0o600))
		storageguard.RegisterStorageDirs([]storageguard.DirEntry{
			{Name: "data-dir", Raw: protectedKV, Path: protectedKV},
		})

		cfg := getBackendConfig(t)
		cfg.LocalStoreDir = filepath.Join(root, "sort-slot")
		em, err := newEngineManager(cfg, storeHelper, log.L())
		require.NoError(t, err)

		// Simulate an external mid-task swap replacing LocalStoreDir with a symlink to protectedKV.
		require.NoError(t, os.RemoveAll(cfg.LocalStoreDir))
		require.NoError(t, os.Symlink(protectedKV, cfg.LocalStoreDir))

		em.close()
		require.FileExists(t, sentinel)
	})

	t.Run("mid-task directory swap or missing import owner marker", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		cfg := getBackendConfig(t)
		cfg.LocalStoreDir = filepath.Join(root, "sort-owned")
		cfg.OnSortDirCreated = func(createdDir string) error {
			return os.WriteFile(filepath.Join(createdDir, importOwnerMarkerFileName), []byte("magic=tidb-import-owner-v1\nkind=task\nport=4000\ntask_id=1\n"), 0o600)
		}
		em, err := newEngineManager(cfg, storeHelper, log.L())
		require.NoError(t, err)

		// Replace the owned marker or swap directory with an unowned directory before close().
		require.NoError(t, os.Remove(filepath.Join(cfg.LocalStoreDir, importOwnerMarkerFileName)))
		unowned := filepath.Join(cfg.LocalStoreDir, "unowned.sst")
		require.NoError(t, os.WriteFile(unowned, []byte("keep"), 0o600))

		em.close()
		require.FileExists(t, unowned)
	})
}

func TestEngineManagerOpenAndResetRefuseMidTaskSymlinkOrUnownedSwap(t *testing.T) {
	t.Cleanup(storageguard.ClearStorageDirs)
	ctx := context.Background()

	t.Run("openEngine refuses mid-task symlink swap to protected storage", func(t *testing.T) {
		t.Cleanup(storageguard.ClearStorageDirs)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		protectedKV := filepath.Join(root, "kv-data")
		engineID := uuid.New()
		protectedSST := engineSSTDir(protectedKV, engineID)
		require.NoError(t, os.MkdirAll(protectedSST, 0o700))
		sentinel := filepath.Join(protectedKV, "CURRENT")
		protectedFile := filepath.Join(protectedSST, "keep.sst")
		require.NoError(t, os.WriteFile(sentinel, []byte("MANIFEST-000001"), 0o600))
		require.NoError(t, os.WriteFile(protectedFile, []byte("do-not-delete"), 0o600))
		storageguard.RegisterStorageDirs([]storageguard.DirEntry{
			{Name: "data-dir", Raw: protectedKV, Path: protectedKV},
		})

		cfg := getBackendConfig(t)
		cfg.LocalStoreDir = filepath.Join(root, "sort-open-symlink")
		em, err := newEngineManager(cfg, storeHelper, log.L())
		require.NoError(t, err)
		defer em.close()

		require.NoError(t, os.RemoveAll(cfg.LocalStoreDir))
		require.NoError(t, os.Symlink(protectedKV, cfg.LocalStoreDir))

		err = em.openEngine(ctx, &backend.EngineConfig{}, engineID)
		require.ErrorContains(t, err, "not a regular directory")
		require.FileExists(t, sentinel)
		require.FileExists(t, protectedFile)
		require.NoDirExists(t, filepath.Join(protectedKV, engineID.String()))
	})

	t.Run("openEngine refuses symlink sstDir", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		externalDir := filepath.Join(root, "external-target")
		require.NoError(t, os.MkdirAll(externalDir, 0o700))
		externalFile := filepath.Join(externalDir, "keep.dat")
		require.NoError(t, os.WriteFile(externalFile, []byte("keep"), 0o600))

		cfg := getBackendConfig(t)
		cfg.LocalStoreDir = filepath.Join(root, "sort-open-sst-link")
		em, err := newEngineManager(cfg, storeHelper, log.L())
		require.NoError(t, err)
		defer em.close()

		engineID := uuid.New()
		sstDir := engineSSTDir(cfg.LocalStoreDir, engineID)
		require.NoError(t, os.Symlink(externalDir, sstDir))

		err = em.openEngine(ctx, &backend.EngineConfig{}, engineID)
		require.ErrorContains(t, err, "symbolic link")
		require.FileExists(t, externalFile)
		linkInfo, statErr := os.Lstat(sstDir)
		require.NoError(t, statErr)
		require.NotZero(t, linkInfo.Mode()&os.ModeSymlink)
	})

	t.Run("openEngine refuses missing import owner marker", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		cfg := getBackendConfig(t)
		cfg.LocalStoreDir = filepath.Join(root, "sort-open-unowned")
		cfg.OnSortDirCreated = func(createdDir string) error {
			return os.WriteFile(filepath.Join(createdDir, importOwnerMarkerFileName), []byte("magic=tidb-import-owner-v1\nkind=task\nport=4000\ntask_id=7\n"), 0o600)
		}
		em, err := newEngineManager(cfg, storeHelper, log.L())
		require.NoError(t, err)
		defer em.close()

		engineID := uuid.New()
		sstDir := engineSSTDir(cfg.LocalStoreDir, engineID)
		require.NoError(t, os.MkdirAll(sstDir, 0o700))
		keepFile := filepath.Join(sstDir, "keep.sst")
		require.NoError(t, os.WriteFile(keepFile, []byte("keep"), 0o600))
		require.NoError(t, os.Remove(filepath.Join(cfg.LocalStoreDir, importOwnerMarkerFileName)))

		err = em.openEngine(ctx, &backend.EngineConfig{}, engineID)
		require.ErrorContains(t, err, importOwnerMarkerFileName)
		require.FileExists(t, keepFile)
	})

	t.Run("resetEngine refuses mid-task symlink swap to protected storage", func(t *testing.T) {
		t.Cleanup(storageguard.ClearStorageDirs)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		protectedKV := filepath.Join(root, "kv-reset-data")
		engineID := uuid.New()
		protectedSST := engineSSTDir(protectedKV, engineID)
		require.NoError(t, os.MkdirAll(protectedSST, 0o700))
		require.NoError(t, os.MkdirAll(filepath.Join(protectedKV, engineID.String()), 0o700))
		sentinel := filepath.Join(protectedKV, "CURRENT")
		protectedSSTFile := filepath.Join(protectedSST, "keep.sst")
		protectedDBFile := filepath.Join(protectedKV, engineID.String(), "keep.db")
		require.NoError(t, os.WriteFile(sentinel, []byte("MANIFEST-000001"), 0o600))
		require.NoError(t, os.WriteFile(protectedSSTFile, []byte("do-not-delete"), 0o600))
		require.NoError(t, os.WriteFile(protectedDBFile, []byte("do-not-delete"), 0o600))
		storageguard.RegisterStorageDirs([]storageguard.DirEntry{
			{Name: "data-dir", Raw: protectedKV, Path: protectedKV},
		})

		cfg := getBackendConfig(t)
		cfg.LocalStoreDir = filepath.Join(root, "sort-reset-symlink")
		em, err := newEngineManager(cfg, storeHelper, log.L())
		require.NoError(t, err)
		defer em.close()

		storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(1), int64(1), nil)
		require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engineID))
		require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, engineID))

		backupDir := filepath.Join(root, "moved-sort")
		require.NoError(t, os.Rename(cfg.LocalStoreDir, backupDir))
		require.NoError(t, os.Symlink(protectedKV, cfg.LocalStoreDir))

		err = em.resetEngine(ctx, engineID, true)
		require.ErrorContains(t, err, "not a regular directory")
		require.FileExists(t, sentinel)
		require.FileExists(t, protectedSSTFile)
		require.FileExists(t, protectedDBFile)
	})

	t.Run("resetEngine refuses unowned directory swap or missing owner marker", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		cfg := getBackendConfig(t)
		cfg.LocalStoreDir = filepath.Join(root, "sort-reset-unowned")
		cfg.OnSortDirCreated = func(createdDir string) error {
			return os.WriteFile(filepath.Join(createdDir, importOwnerMarkerFileName), []byte("magic=tidb-import-owner-v1\nkind=task\nport=4000\ntask_id=8\n"), 0o600)
		}
		em, err := newEngineManager(cfg, storeHelper, log.L())
		require.NoError(t, err)
		defer em.close()

		engineID := uuid.New()
		storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(1), int64(1), nil)
		require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engineID))
		require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, engineID))

		sstKeep := filepath.Join(engineSSTDir(cfg.LocalStoreDir, engineID), "keep.sst")
		require.NoError(t, os.WriteFile(sstKeep, []byte("keep"), 0o600))
		require.NoError(t, os.Remove(filepath.Join(cfg.LocalStoreDir, importOwnerMarkerFileName)))

		err = em.resetEngine(ctx, engineID, true)
		require.ErrorContains(t, err, importOwnerMarkerFileName)
		require.FileExists(t, sstKeep)
	})

	t.Run("verifyLocalStoreDirForCleanup fails closed when localStoreDirInfo is nil", func(t *testing.T) {
		dir := t.TempDir()
		keepFile := filepath.Join(dir, "precious.dat")
		require.NoError(t, os.WriteFile(keepFile, []byte("keep"), 0o600))

		em := &engineManager{
			BackendConfig: BackendConfig{LocalStoreDir: dir},
			bufferPool:    membuf.NewPool(),
			logger:        log.L(),
		}
		exists, err := em.verifyLocalStoreDirForCleanup()
		require.False(t, exists)
		require.ErrorContains(t, err, "identity snapshot is missing")

		em.close()
		require.FileExists(t, keepFile)
	})
}

func TestResetEngineOwnershipFailureKeepsEngineOpenAndIsTerminal(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	storeHelper := mocklocal.NewMockStoreHelper(ctrl)

	root := t.TempDir()
	cfg := getBackendConfig(t)
	cfg.LocalStoreDir = filepath.Join(root, "sort-reset-terminal")
	cfg.OnSortDirCreated = func(createdDir string) error {
		return os.WriteFile(filepath.Join(createdDir, importOwnerMarkerFileName), []byte("magic=tidb-import-owner-v1\nkind=task\nport=4000\ntask_id=9\n"), 0o600)
	}
	em, err := newEngineManager(cfg, storeHelper, log.L())
	require.NoError(t, err)
	defer em.close()

	engineID := uuid.New()
	storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(1), int64(1), nil)
	require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engineID))
	require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, engineID))
	sstKeep := filepath.Join(engineSSTDir(cfg.LocalStoreDir, engineID), "keep.sst")
	require.NoError(t, os.WriteFile(sstKeep, []byte("keep"), 0o600))
	require.NoError(t, os.Remove(filepath.Join(cfg.LocalStoreDir, importOwnerMarkerFileName)))

	err = em.resetEngine(ctx, engineID, true)
	require.ErrorContains(t, err, importOwnerMarkerFileName)
	require.True(t, IsLocalStoreOwnershipError(err), "%+v", err)
	require.False(t, common.IsRetryableError(err))
	// The rejected reset must not close the engine: writers and the final
	// import still use its DB until the task fails.
	engineI, ok := em.engines.Load(engineID)
	require.True(t, ok)
	require.NotNil(t, engineI.(*Engine).getDB())
	require.FileExists(t, sstKeep)
	require.DirExists(t, filepath.Join(cfg.LocalStoreDir, engineID.String()))

	err = em.cleanupEngine(ctx, engineID)
	require.True(t, IsLocalStoreOwnershipError(err), "%+v", err)
	require.FileExists(t, sstKeep)
	err = em.openEngine(ctx, &backend.EngineConfig{}, uuid.New())
	require.True(t, IsLocalStoreOwnershipError(err), "%+v", err)
}

func TestEngineManagerTrailingSlashSymlinkAndAllCleanupPaths(t *testing.T) {
	ctx := context.Background()

	t.Run("trailing slash cannot bypass symlink rejection", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		storeHelper := mocklocal.NewMockStoreHelper(ctrl)

		root := t.TempDir()
		externalDir := filepath.Join(root, "external-kv")
		require.NoError(t, os.MkdirAll(externalDir, 0o700))
		sentinel := filepath.Join(externalDir, "KEEP")
		require.NoError(t, os.WriteFile(sentinel, []byte("precious"), 0o600))

		symlinkDir := filepath.Join(root, "sort-symlink")
		require.NoError(t, os.Symlink(externalDir, symlinkDir))
		trailing := symlinkDir + string(filepath.Separator)

		require.ErrorContains(t, verifyPathNotSymlink(trailing), "symbolic link")

		for _, cp := range []bool{false, true} {
			cfg := getBackendConfig(t)
			cfg.CheckpointEnabled = cp
			cfg.LocalStoreDir = trailing
			_, err := newEngineManager(cfg, storeHelper, log.L())
			require.Error(t, err)
			require.FileExists(t, sentinel)
		}
	})

	t.Run("resetEngine and cleanupEngine reject symlinks on all four engine cleanup paths", func(t *testing.T) {
		for _, op := range []string{"reset", "cleanup"} {
			for _, targetKind := range []string{"sstDir", "dbDir", "dupDetect", "dupResult"} {
				t.Run(op+"/"+targetKind, func(t *testing.T) {
					ctrl := gomock.NewController(t)
					defer ctrl.Finish()
					storeHelper := mocklocal.NewMockStoreHelper(ctrl)

					root := t.TempDir()
					externalDir := filepath.Join(root, "external-target")
					require.NoError(t, os.MkdirAll(externalDir, 0o700))
					sentinel := filepath.Join(externalDir, "MANIFEST")
					require.NoError(t, os.WriteFile(sentinel, []byte("do-not-delete"), 0o600))

					cfg := getBackendConfig(t)
					cfg.LocalStoreDir = filepath.Join(root, "sort")
					em, err := newEngineManager(cfg, storeHelper, log.L())
					require.NoError(t, err)
					defer em.close()

					engineID := uuid.New()
					storeHelper.EXPECT().GetTS(gomock.Any()).Return(int64(1), int64(1), nil)
					require.NoError(t, em.openEngine(ctx, &backend.EngineConfig{}, engineID))
					require.NoError(t, em.closeEngine(ctx, &backend.EngineConfig{}, engineID))

					uuidStr := engineID.String()
					var victimPath string
					switch targetKind {
					case "sstDir":
						victimPath = engineSSTDir(cfg.LocalStoreDir, engineID)
						require.NoError(t, os.RemoveAll(victimPath))
					case "dbDir":
						victimPath = filepath.Join(cfg.LocalStoreDir, uuidStr)
						// Move the existing db directory aside so we can place a symlink at dbDir.
						require.NoError(t, os.Rename(victimPath, filepath.Join(root, "moved-db")))
					case "dupDetect":
						victimPath = filepath.Join(cfg.LocalStoreDir, uuidStr+DupDetectDirSuffix)
					case "dupResult":
						victimPath = filepath.Join(cfg.LocalStoreDir, uuidStr+DupResultDirSuffix)
					}
					require.NoError(t, os.Symlink(externalDir, victimPath))

					if op == "reset" {
						err = em.resetEngine(ctx, engineID, true)
					} else {
						err = em.cleanupEngine(ctx, engineID)
					}
					require.ErrorContains(t, err, "symbolic link")
					require.True(t, IsLocalStoreOwnershipError(err), "%+v", err)
					require.FileExists(t, sentinel)
					// Restore moved db dir for deferred em.close() if needed.
					_ = os.Remove(victimPath)
					if targetKind == "dbDir" {
						_ = os.Rename(filepath.Join(root, "moved-db"), victimPath)
					}
				})
			}
		}
	})
}
