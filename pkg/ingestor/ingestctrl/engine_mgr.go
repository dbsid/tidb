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
	"bytes"
	"context"
	goerrors "errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/docker/go-units"
	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/manual"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/tikv/client-go/v2/oracle"
	tikvclient "github.com/tikv/client-go/v2/tikv"
	"go.uber.org/atomic"
	"go.uber.org/multierr"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

var (
	// RunInTest indicates whether the current process is running in test.
	RunInTest bool
	// LastAlloc is the last ID allocator.
	LastAlloc atomic.Pointer[manual.Allocator]
)

// StoreHelper have some api to help encode or store KV data
type StoreHelper interface {
	GetTS(ctx context.Context) (physical, logical int64, err error)
	GetTiKVCodec() tikvclient.Codec
}

// engineManager manages local engines. External engines are owned by their
// callers, see Backend.IngestExternalEngine.
const (
	importOwnerMarkerFileName = ".tidb-import-owner"
	maxImportOwnerMarkerBytes = 4096
)

type engineManager struct {
	BackendConfig
	StoreHelper
	engines                sync.Map // sync version of map[uuid.UUID]*Engine
	bufferPool             *membuf.Pool
	duplicateDB            *pebble.DB
	keyAdapter             common.KeyAdapter
	logger                 log.Logger
	localStoreDirInfo      os.FileInfo
	hasImportOwnerMarker   bool
	importOwnerMarkerBytes []byte
}

var inMemTest = false

func newEngineManager(config BackendConfig, storeHelper StoreHelper, logger log.Logger) (_ *engineManager, err error) {
	if strings.TrimSpace(config.LocalStoreDir) == "" {
		return nil, common.ErrInvalidSortedKVDir.GenWithStackByArgs(config.LocalStoreDir)
	}
	config.LocalStoreDir = filepath.Clean(config.LocalStoreDir)

	var duplicateDB *pebble.DB
	defer func() {
		if err != nil && duplicateDB != nil {
			_ = duplicateDB.Close()
		}
	}()

	if err = prepareSortDir(config); err != nil {
		return nil, err
	}
	localStoreDirInfo, hasOwnerMarker, ownerMarkerBytes, err := snapshotLocalStoreDirIdentity(config.LocalStoreDir)
	if err != nil {
		return nil, err
	}

	keyAdapter := common.KeyAdapter(common.NoopKeyAdapter{})
	if config.DupeDetectEnabled {
		duplicateDB, err = openDuplicateDB(config.LocalStoreDir)
		if err != nil {
			return nil, common.ErrOpenDuplicateDB.Wrap(err).GenWithStackByArgs()
		}
		keyAdapter = common.DupDetectKeyAdapter{}
	}
	alloc := manual.Allocator{}
	if RunInTest {
		alloc.RefCnt = new(atomic.Int64)
		LastAlloc.Store(&alloc)
	}
	var opts = make([]membuf.Option, 0, 1)
	if !inMemTest {
		// otherwise, we use the default allocator that can be tracked by golang runtime.
		opts = append(opts, membuf.WithAllocator(alloc))
	}
	return &engineManager{
		BackendConfig:          config,
		StoreHelper:            storeHelper,
		engines:                sync.Map{},
		bufferPool:             membuf.NewPool(opts...),
		duplicateDB:            duplicateDB,
		keyAdapter:             keyAdapter,
		logger:                 logger,
		localStoreDirInfo:      localStoreDirInfo,
		hasImportOwnerMarker:   hasOwnerMarker,
		importOwnerMarkerBytes: ownerMarkerBytes,
	}, nil
}

// rlock read locks a local file and returns the Engine instance if it exists.
func (em *engineManager) rLockEngine(engineID uuid.UUID) *Engine {
	if e, ok := em.engines.Load(engineID); ok {
		engine := e.(*Engine)
		engine.rLock()
		return engine
	}
	return nil
}

// lock locks a local file and returns the Engine instance if it exists.
func (em *engineManager) lockEngine(engineID uuid.UUID, state importMutexState) *Engine {
	if e, ok := em.engines.Load(engineID); ok {
		engine := e.(*Engine)
		engine.lock(state)
		return engine
	}
	return nil
}

// tryRLockAllEngines tries to read lock all engines, return all `Engine`s that are successfully locked.
func (em *engineManager) tryRLockAllEngines() []*Engine {
	var allEngines []*Engine
	em.engines.Range(func(_, v any) bool {
		engine := v.(*Engine)
		// skip closed engine
		if engine.tryRLock() {
			if !engine.closed.Load() {
				allEngines = append(allEngines, engine)
			} else {
				engine.rUnlock()
			}
		}
		return true
	})
	return allEngines
}

// lockAllEnginesUnless tries to lock all engines, unless those which are already locked in the
// state given by ignoreStateMask. Returns the list of locked engines.
func (em *engineManager) lockAllEnginesUnless(newState, ignoreStateMask importMutexState) []*Engine {
	var allEngines []*Engine
	em.engines.Range(func(_, v any) bool {
		engine := v.(*Engine)
		if engine.lockUnless(newState, ignoreStateMask) {
			allEngines = append(allEngines, engine)
		}
		return true
	})
	return allEngines
}

// flushEngine ensure the written data is saved successfully, to make sure no data lose after restart
func (em *engineManager) flushEngine(ctx context.Context, engineID uuid.UUID) error {
	engine := em.rLockEngine(engineID)

	// the engine cannot be deleted after while we've acquired the lock identified by UUID.
	if engine == nil {
		return errors.Errorf("engine '%s' not found", engineID)
	}
	defer engine.rUnlock()
	if engine.closed.Load() {
		return nil
	}
	return engine.flushEngineWithoutLock(ctx)
}

// flushAllEngines flush all engines.
func (em *engineManager) flushAllEngines(parentCtx context.Context) (err error) {
	allEngines := em.tryRLockAllEngines()
	defer func() {
		for _, engine := range allEngines {
			engine.rUnlock()
		}
	}()

	eg, ctx := errgroup.WithContext(parentCtx)
	for _, engine := range allEngines {
		e := engine
		eg.Go(func() error {
			return e.flushEngineWithoutLock(ctx)
		})
	}
	return eg.Wait()
}

func (em *engineManager) openEngineDB(engineUUID uuid.UUID, readOnly bool) (*pebble.DB, error) {
	opt := &pebble.Options{
		MemTableSize: uint64(em.MemTableSize),
		// the default threshold value may cause write stall.
		MemTableStopWritesThreshold: 8,
		MaxConcurrentCompactions:    func() int { return 16 },
		// set threshold to half of the max open files to avoid trigger compaction
		L0CompactionThreshold: math.MaxInt32,
		L0StopWritesThreshold: math.MaxInt32,
		LBaseMaxBytes:         16 * units.TiB,
		MaxOpenFiles:          em.MaxOpenFiles,
		DisableWAL:            true,
		ReadOnly:              readOnly,
		TablePropertyCollectors: []func() pebble.TablePropertyCollector{
			newRangePropertiesCollector,
		},
		DisableAutomaticCompactions: em.DisableAutomaticCompactions,
	}
	// set level target file size to avoid pebble auto triggering compaction that split ingest SST files into small SST.
	opt.Levels = []pebble.LevelOptions{
		{
			TargetFileSize: 16 * units.GiB,
			BlockSize:      em.BlockSize,
		},
	}

	dbPath := filepath.Join(em.LocalStoreDir, engineUUID.String())
	db, err := pebble.Open(dbPath, opt)
	return db, errors.Trace(err)
}

// openEngine must be called with holding mutex of Engine.
func (em *engineManager) openEngine(ctx context.Context, cfg *backend.EngineConfig, engineUUID uuid.UUID) (err error) {
	if err := em.requireOwnedLocalStoreDir(); err != nil {
		return err
	}

	db, err := em.openEngineDB(engineUUID, false)
	if err != nil {
		return err
	}
	dbStored := false
	defer func() {
		if err != nil && !dbStored {
			_ = db.Close()
		}
	}()

	sstDir := engineSSTDir(em.LocalStoreDir, engineUUID)
	if !cfg.KeepSortDir {
		if exists, verifyErr := em.verifyLocalStoreDirForCleanup(); verifyErr != nil {
			return verifyErr
		} else if exists {
			if err := verifyPathNotSymlink(sstDir); err != nil {
				return ownershipError(err)
			}
			if err := os.RemoveAll(sstDir); err != nil {
				return errors.Trace(err)
			}
		}
	} else if err := verifyPathNotSymlink(sstDir); err != nil {
		return ownershipError(err)
	}
	if !common.IsDirExists(sstDir) {
		if err := os.Mkdir(sstDir, 0o750); err != nil {
			return errors.Trace(err)
		}
	}
	engineCtx, cancel := context.WithCancel(ctx)

	e, _ := em.engines.LoadOrStore(engineUUID, &Engine{
		UUID:               engineUUID,
		sstDir:             sstDir,
		sstMetasChan:       make(chan metaOrFlush, 64),
		ctx:                engineCtx,
		cancel:             cancel,
		config:             cfg.Local,
		tableInfo:          cfg.TableInfo,
		duplicateDetection: em.DupeDetectEnabled,
		dupDetectOpt:       em.DuplicateDetectOpt,
		duplicateDB:        em.duplicateDB,
		keyAdapter:         em.keyAdapter,
		logger:             log.Wrap(logutil.Logger(ctx)),
	})
	engine := e.(*Engine)
	engine.lock(importMutexStateOpen)
	defer engine.unlock()
	engine.db.Store(db)
	dbStored = true
	engine.sstIngester = dbSSTIngester{e: engine}
	if err = engine.loadEngineMeta(); err != nil {
		return errors.Trace(err)
	}
	if engine.TS == 0 && cfg.TS > 0 {
		engine.TS = cfg.TS
		// we don't saveEngineMeta here, we can rely on the caller use the same TS to
		// open the engine again.
	}
	if err = em.allocateTSIfNotExists(ctx, engine); err != nil {
		return errors.Trace(err)
	}
	engine.wg.Add(1)
	go engine.ingestSSTLoop()
	return nil
}

// closeEngine closes backend engine by uuid.
func (em *engineManager) closeEngine(
	ctx context.Context,
	cfg *backend.EngineConfig,
	engineUUID uuid.UUID,
) error {
	// flush mem table to storage, to free memory,
	// ask others' advise, looks like unnecessary, but with this we can control memory precisely.
	engineI, ok := em.engines.Load(engineUUID)
	if !ok {
		// recovery mode, we should reopen this engine file
		db, err := em.openEngineDB(engineUUID, true)
		if err != nil {
			return err
		}
		engine := &Engine{
			UUID:               engineUUID,
			sstMetasChan:       make(chan metaOrFlush),
			tableInfo:          cfg.TableInfo,
			keyAdapter:         em.keyAdapter,
			duplicateDetection: em.DupeDetectEnabled,
			dupDetectOpt:       em.DuplicateDetectOpt,
			duplicateDB:        em.duplicateDB,
			logger:             log.Wrap(logutil.Logger(ctx)),
		}
		engine.db.Store(db)
		engine.sstIngester = dbSSTIngester{e: engine}
		if err = engine.loadEngineMeta(); err != nil {
			return errors.Trace(err)
		}
		em.engines.Store(engineUUID, engine)
		return nil
	}

	engine := engineI.(*Engine)
	return engine.finishWrite(ctx)
}

// getImportedKVCount returns the number of imported KV pairs of some engine.
func (em *engineManager) getImportedKVCount(engineUUID uuid.UUID) int64 {
	v, ok := em.engines.Load(engineUUID)
	if !ok {
		// we get it after import, but before clean up, so this should not happen
		// todo: return error
		return 0
	}
	e := v.(*Engine)
	return e.importedKVCount.Load()
}

// resetEngine reset the engine and reclaim the space.
func (em *engineManager) resetEngine(
	ctx context.Context,
	engineUUID uuid.UUID,
	skipAllocTS bool,
) error {
	// the only way to reset the engine + reclaim the space is to delete and reopen it 🤷
	localEngine := em.lockEngine(engineUUID, importMutexStateClose)
	if localEngine == nil {
		logutil.Logger(ctx).Warn("could not find engine in cleanupEngine", zap.Stringer("uuid", engineUUID))
		return nil
	}
	defer localEngine.unlock()
	// Verify before closing the DB, so a rejected reset leaves the engine open:
	// writers and flushes keep a valid DB until the terminal error fails the task.
	if err := em.requireOwnedLocalStoreDir(em.engineCleanupPaths(localEngine)...); err != nil {
		return err
	}
	if err := localEngine.Close(); err != nil {
		return err
	}
	if err := localEngine.Cleanup(em.LocalStoreDir); err != nil {
		return err
	}
	db, err := em.openEngineDB(engineUUID, false)
	if err == nil {
		localEngine.db.Store(db)
		localEngine.engineMeta = engineMeta{}
		if !common.IsDirExists(localEngine.sstDir) {
			if err := os.Mkdir(localEngine.sstDir, 0o750); err != nil {
				return errors.Trace(err)
			}
		}
		if !skipAllocTS {
			if err = em.allocateTSIfNotExists(ctx, localEngine); err != nil {
				return errors.Trace(err)
			}
		}
	}
	localEngine.pendingFileSize.Store(0)

	return err
}

func (em *engineManager) allocateTSIfNotExists(ctx context.Context, engine *Engine) error {
	if engine.TS > 0 {
		return nil
	}
	physical, logical, err := em.GetTS(ctx)
	if err != nil {
		return err
	}
	ts := oracle.ComposeTS(physical, logical)
	engine.TS = ts
	return engine.saveEngineMeta()
}

// cleanupEngine cleanup the engine and reclaim the space.
func (em *engineManager) cleanupEngine(ctx context.Context, engineUUID uuid.UUID) error {
	localEngine := em.lockEngine(engineUUID, importMutexStateClose)
	// release this engine after import success
	if localEngine == nil {
		logutil.Logger(ctx).Warn("could not find engine in cleanupEngine", zap.Stringer("uuid", engineUUID))
		return nil
	}
	defer localEngine.unlock()

	// since closing the engine causes all subsequent operations on it panic,
	// we make sure to delete it from the engine map before calling Close().
	// (note that Close() returning error does _not_ mean the pebble DB
	// remains open/usable.)
	em.engines.Delete(engineUUID)
	err := localEngine.Close()
	if err != nil {
		return err
	}
	if exists, verifyErr := em.verifyLocalStoreDirForCleanup(); verifyErr != nil {
		return verifyErr
	} else if exists {
		for _, path := range em.engineCleanupPaths(localEngine) {
			if err := verifyPathNotSymlink(path); err != nil {
				return ownershipError(err)
			}
		}
		err = localEngine.Cleanup(em.LocalStoreDir)
		if err != nil {
			return err
		}
	}
	localEngine.TotalSize.Store(0)
	localEngine.Length.Store(0)
	return nil
}

// cleanupAllLocalEngines performs best-effort cleanup for all local engines.
// Failures are logged internally and not returned to the caller.
func (em *engineManager) cleanupAllLocalEngines(ctx context.Context) {
	var (
		retErr  error
		engines []*Engine
	)
	em.engines.Range(func(_, v any) bool {
		engines = append(engines, v.(*Engine))
		return true
	})
	task := em.logger.With(zap.Int("engineCount", len(engines))).Begin(zap.InfoLevel, "cleanup all local engines")
	defer func() {
		task.End(zap.ErrorLevel, retErr)
	}()
	for _, eng := range engines {
		if err := eng.finishWrite(ctx); err != nil {
			retErr = multierr.Append(retErr, errors.Annotatef(err,
				"finish write failed, engine id=%s, uuid=%s", eng.ID(), eng.UUID))
		}
		if err := em.cleanupEngine(ctx, eng.UUID); err != nil {
			retErr = multierr.Append(retErr, errors.Annotatef(err,
				"cleanup failed, engine id=%s, uuid=%s", eng.ID(), eng.UUID))
		}
	}
}

// LocalWriter returns a new local writer.
func (em *engineManager) localWriter(_ context.Context, cfg *backend.LocalWriterConfig, engineUUID uuid.UUID) (backend.EngineWriter, error) {
	e, ok := em.engines.Load(engineUUID)
	if !ok {
		return nil, errors.Errorf("could not find engine for %s", engineUUID.String())
	}
	engine := e.(*Engine)
	memCacheSize := em.LocalWriterMemCacheSize
	if cfg.Local.MemCacheSize > 0 {
		memCacheSize = cfg.Local.MemCacheSize
	}
	return openLocalWriter(cfg, engine, em.GetTiKVCodec(), memCacheSize, em.bufferPool.NewBuffer())
}

func (em *engineManager) engineFileSizes() (res []backend.EngineFileSize) {
	em.engines.Range(func(_, v any) bool {
		engine := v.(*Engine)
		res = append(res, engine.getEngineFileSize())
		return true
	})
	return
}

func (em *engineManager) close() {
	allLocalEngines := em.lockAllEnginesUnless(importMutexStateClose, 0)
	for _, e := range allLocalEngines {
		if err := e.Close(); err != nil {
			em.logger.Warn("close local engine failed", zap.String("id", e.ID()), zap.Error(err))
		}
		e.unlock()
	}
	em.engines = sync.Map{}
	em.bufferPool.Destroy()

	if em.duplicateDB != nil {
		// Check if there are duplicates that are not collected.
		iter, err := em.duplicateDB.NewIter(&pebble.IterOptions{})
		if err != nil {
			em.logger.Panic("fail to create iterator")
		}
		hasDuplicates := iter.First()
		allIsWell := true
		if err := iter.Error(); err != nil {
			em.logger.Warn("iterate duplicate db failed", zap.Error(err))
			allIsWell = false
		}
		if err := iter.Close(); err != nil {
			em.logger.Warn("close duplicate db iter failed", zap.Error(err))
			allIsWell = false
		}
		if err := em.duplicateDB.Close(); err != nil {
			em.logger.Warn("close duplicate db failed", zap.Error(err))
			allIsWell = false
		}
		// If checkpoint is disabled, or we don't detect any duplicate, then this duplicate
		// db dir will be useless, so we clean up this dir.
		if allIsWell && (!em.CheckpointEnabled || !hasDuplicates) {
			if exists, verifyErr := em.verifyLocalStoreDirForCleanup(); verifyErr != nil {
				em.logger.Warn("refuse to remove duplicate db dir on close", zap.String("dir", em.LocalStoreDir), zap.Error(verifyErr))
			} else if exists {
				dupDir := filepath.Join(em.LocalStoreDir, duplicateDBName)
				if dupInfo, statErr := os.Lstat(dupDir); statErr == nil {
					if dupInfo.Mode()&os.ModeSymlink != 0 {
						em.logger.Warn("refuse to remove symlink duplicate db dir on close", zap.String("dir", dupDir))
					} else if err := os.RemoveAll(dupDir); err != nil {
						em.logger.Warn("remove duplicate db file failed", zap.Error(err))
					}
				} else if !os.IsNotExist(statErr) {
					em.logger.Warn("lstat duplicate db dir failed", zap.String("dir", dupDir), zap.Error(statErr))
				}
			}
		}
		em.duplicateDB = nil
	}

	// if checkpoint is disabled, or we finish load all data successfully, then files in this
	// dir will be useless, so we clean up this dir and all files in it.
	if exists, verifyErr := em.verifyLocalStoreDirForCleanup(); verifyErr != nil {
		em.logger.Warn("refuse to remove local store dir on close", zap.String("dir", em.LocalStoreDir), zap.Error(verifyErr))
	} else if exists && (!em.CheckpointEnabled || common.IsEmptyDir(em.LocalStoreDir)) {
		err := os.RemoveAll(em.LocalStoreDir)
		if err != nil {
			em.logger.Warn("remove local db file failed", zap.Error(err))
		}
	}
}

func (em *engineManager) totalMemoryConsume() int64 {
	var memConsume int64
	em.engines.Range(func(_, v any) bool {
		e := v.(*Engine)
		if e != nil {
			memConsume += e.TotalMemorySize()
		}
		return true
	})
	return memConsume + em.bufferPool.TotalSize()
}

func (em *engineManager) getDuplicateDB() *pebble.DB {
	return em.duplicateDB
}

func (em *engineManager) getKeyAdapter() common.KeyAdapter {
	return em.keyAdapter
}

func (em *engineManager) getBufferPool() *membuf.Pool {
	return em.bufferPool
}

// only used in tests
type slowCreateFS struct {
	vfs.FS
}

// WaitRMFolderChForTest is a channel for testing.
var WaitRMFolderChForTest = make(chan struct{})

func (s slowCreateFS) Create(name string) (vfs.File, error) {
	if strings.Contains(name, "temporary") {
		select {
		case <-WaitRMFolderChForTest:
		case <-time.After(1 * time.Second):
			logutil.BgLogger().Info("no one removes folder")
		}
	}
	return s.FS.Create(name)
}

func openDuplicateDB(storeDir string) (*pebble.DB, error) {
	dbPath := filepath.Join(storeDir, duplicateDBName)
	// TODO: Optimize the opts for better write.
	opts := &pebble.Options{
		TablePropertyCollectors: []func() pebble.TablePropertyCollector{
			newRangePropertiesCollector,
		},
	}
	failpoint.Inject("slowCreateFS", func() {
		opts.FS = slowCreateFS{vfs.Default}
	})
	return pebble.Open(dbPath, opts)
}

// LocalStoreOwnershipError reports that the local sort directory failed an
// identity, ownership or storage-overlap check before files under it were
// created or removed. It is terminal: retrying cannot make the directory owned
// again, so callers must fail the task instead of retrying.
type LocalStoreOwnershipError struct {
	Err error
}

// Error implements the error interface.
func (e *LocalStoreOwnershipError) Error() string {
	return "local sort directory ownership check failed: " + e.Err.Error()
}

// Unwrap returns the underlying check failure.
func (e *LocalStoreOwnershipError) Unwrap() error {
	return e.Err
}

// IsLocalStoreOwnershipError reports whether err contains a
// LocalStoreOwnershipError.
func IsLocalStoreOwnershipError(err error) bool {
	var target *LocalStoreOwnershipError
	return goerrors.As(err, &target)
}

func ownershipError(err error) error {
	if err == nil || IsLocalStoreOwnershipError(err) {
		return err
	}
	return &LocalStoreOwnershipError{Err: err}
}

func snapshotLocalStoreDirIdentity(localStoreDir string) (os.FileInfo, bool, []byte, error) {
	if strings.TrimSpace(localStoreDir) == "" {
		return nil, false, nil, errors.New("empty local store directory")
	}
	localStoreDir = filepath.Clean(localStoreDir)
	dirInfo, err := os.Lstat(localStoreDir)
	if err != nil {
		return nil, false, nil, errors.Trace(err)
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return nil, false, nil, errors.Errorf("local store directory %q is not a regular directory (mode %s)", localStoreDir, dirInfo.Mode())
	}
	markerPath := filepath.Join(localStoreDir, importOwnerMarkerFileName)
	markerInfo, markerErr := os.Lstat(markerPath)
	if markerErr != nil {
		if os.IsNotExist(markerErr) {
			return dirInfo, false, nil, nil
		}
		return nil, false, nil, errors.Trace(markerErr)
	}
	if !markerInfo.Mode().IsRegular() || markerInfo.Size() <= 0 || markerInfo.Size() > maxImportOwnerMarkerBytes {
		return nil, false, nil, errors.Errorf("local store directory %q has invalid %q ownership marker", localStoreDir, importOwnerMarkerFileName)
	}
	raw, err := os.ReadFile(markerPath)
	if err != nil {
		return nil, false, nil, errors.Trace(err)
	}
	return dirInfo, true, raw, nil
}

func verifyPathNotSymlink(path string) error {
	if path == "" {
		return nil
	}
	path = filepath.Clean(path)
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.Trace(err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.Errorf("local engine path %q is a symbolic link; refusing cleanup", path)
	}
	return nil
}

func (em *engineManager) engineCleanupPaths(localEngine *Engine) []string {
	uuidStr := localEngine.UUID.String()
	paths := make([]string, 0, 4)
	if localEngine.sstDir != "" {
		paths = append(paths, localEngine.sstDir)
	}
	paths = append(paths,
		filepath.Join(em.LocalStoreDir, uuidStr),
		filepath.Join(em.LocalStoreDir, uuidStr+DupDetectDirSuffix),
		filepath.Join(em.LocalStoreDir, uuidStr+DupResultDirSuffix),
	)
	return paths
}

// verifyLocalStoreDirForCleanup re-verifies LocalStoreDir before the manager
// creates or removes files under it. It reports false with no error when the
// directory is gone, and wraps every rejection in LocalStoreOwnershipError.
func (em *engineManager) verifyLocalStoreDirForCleanup() (bool, error) {
	exists, err := em.checkLocalStoreDirForCleanup()
	return exists, ownershipError(err)
}

// requireOwnedLocalStoreDir is verifyLocalStoreDirForCleanup for operations
// that need LocalStoreDir to exist, and also rejects symlinks at paths.
func (em *engineManager) requireOwnedLocalStoreDir(paths ...string) error {
	exists, err := em.verifyLocalStoreDirForCleanup()
	if err != nil {
		return err
	}
	if !exists {
		return ownershipError(errors.Errorf("local store directory %q does not exist", em.LocalStoreDir))
	}
	for _, path := range paths {
		if err := verifyPathNotSymlink(path); err != nil {
			return ownershipError(err)
		}
	}
	return nil
}

func (em *engineManager) checkLocalStoreDirForCleanup() (bool, error) {
	if strings.TrimSpace(em.LocalStoreDir) == "" {
		return false, errors.New("empty local store directory")
	}
	localStoreDir := filepath.Clean(em.LocalStoreDir)
	if em.localStoreDirInfo == nil {
		return false, errors.Errorf("local store directory %q identity snapshot is missing; refusing cleanup", localStoreDir)
	}
	info, err := os.Lstat(localStoreDir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, errors.Trace(err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return false, errors.Errorf("local store directory %q is not a regular directory (mode %s); refusing cleanup", em.LocalStoreDir, info.Mode())
	}
	if !os.SameFile(em.localStoreDirInfo, info) {
		return false, errors.Errorf("local store directory %q identity changed mid-task; refusing cleanup", em.LocalStoreDir)
	}
	if protected := storageguard.ProtectedStorageDirs(); len(protected) > 0 {
		cleanup := []storageguard.DirEntry{{
			Name:        "local sort dir",
			Raw:         em.LocalStoreDir,
			Path:        em.LocalStoreDir,
			WalkSubtree: true,
		}}
		if err := storageguard.VerifyNoOverlapWithLimits(protected, cleanup, storageguard.DefaultWalkLimits); err != nil {
			return false, err
		}
	}
	if em.hasImportOwnerMarker {
		markerPath := filepath.Join(em.LocalStoreDir, importOwnerMarkerFileName)
		markerInfo, markerErr := os.Lstat(markerPath)
		if markerErr != nil {
			return false, errors.Annotatef(markerErr, "local store directory %q missing %q before cleanup", em.LocalStoreDir, importOwnerMarkerFileName)
		}
		if !markerInfo.Mode().IsRegular() || markerInfo.Size() != int64(len(em.importOwnerMarkerBytes)) {
			return false, errors.Errorf("local store directory %q ownership marker %q changed type or size; refusing cleanup", em.LocalStoreDir, importOwnerMarkerFileName)
		}
		raw, readErr := os.ReadFile(markerPath)
		if readErr != nil {
			return false, errors.Trace(readErr)
		}
		if !bytes.Equal(raw, em.importOwnerMarkerBytes) {
			return false, errors.Errorf("local store directory %q ownership marker %q content changed; refusing cleanup", em.LocalStoreDir, importOwnerMarkerFileName)
		}
	}
	if em.VerifySortDirBeforeCleanup != nil {
		if err := em.VerifySortDirBeforeCleanup(em.LocalStoreDir); err != nil {
			return false, err
		}
	}
	return true, nil
}

func prepareSortDir(config BackendConfig) error {
	if strings.TrimSpace(config.LocalStoreDir) == "" {
		return common.ErrInvalidSortedKVDir.GenWithStackByArgs(config.LocalStoreDir)
	}
	config.LocalStoreDir = filepath.Clean(config.LocalStoreDir)
	shouldCreate := true
	if config.CheckpointEnabled {
		if info, err := os.Lstat(config.LocalStoreDir); err != nil {
			if !os.IsNotExist(err) {
				return err
			}
		} else if info.Mode()&os.ModeSymlink != 0 {
			return common.ErrInvalidSortedKVDir.GenWithStackByArgs(config.LocalStoreDir)
		} else if info.IsDir() {
			shouldCreate = false
		}
	}

	if shouldCreate {
		err := os.Mkdir(config.LocalStoreDir, 0o700)
		if err != nil {
			return common.ErrInvalidSortedKVDir.Wrap(err).GenWithStackByArgs(config.LocalStoreDir)
		}
		if config.OnSortDirCreated != nil {
			if err := config.OnSortDirCreated(config.LocalStoreDir); err != nil {
				return err
			}
		}
	}
	return nil
}
