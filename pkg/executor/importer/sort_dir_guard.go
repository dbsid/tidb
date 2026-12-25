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

package importer

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pingcap/errors"
	tidb "github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/tidbone/storageguard"
	"go.uber.org/zap"
)

const (
	// ImportOwnerMarkerFileName marks instance-owned IMPORT INTO root and task sort directories.
	ImportOwnerMarkerFileName = ".tidb-import-owner"

	importOwnerMarkerMagic    = "tidb-import-owner-v1"
	importOwnerMarkerKindRoot = "root"
	importOwnerMarkerKindTask = "task"
	maxOwnerMarkerBytes       = 4096
)

var (
	importMarkerTmpSeq atomic.Uint64
	importRootInitMu   sync.Mutex
)

func validateImportSortID(id string) error {
	if id == "" || id == "." || id == ".." || id == ImportOwnerMarkerFileName {
		return errors.Errorf("invalid import sort directory id %q", id)
	}
	if strings.ContainsRune(id, '/') || strings.ContainsRune(id, filepath.Separator) || strings.ContainsRune(id, '\x00') {
		return errors.Errorf("invalid import sort directory id %q: must be a single path component", id)
	}
	if filepath.Base(id) != id {
		return errors.Errorf("invalid import sort directory id %q", id)
	}
	return nil
}

func formatImportOwnerMarker(kind string, port uint, taskID string) []byte {
	var b strings.Builder
	b.WriteString("magic=")
	b.WriteString(importOwnerMarkerMagic)
	b.WriteByte('\n')
	b.WriteString("kind=")
	b.WriteString(kind)
	b.WriteByte('\n')
	b.WriteString("port=")
	b.WriteString(strconv.FormatUint(uint64(port), 10))
	b.WriteByte('\n')
	if taskID != "" {
		b.WriteString("task_id=")
		b.WriteString(taskID)
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

func parseImportOwnerMarker(raw []byte) map[string]string {
	fields := make(map[string]string, 4)
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil
		}
		fields[k] = v
	}
	return fields
}

func readRegularMarkerFile(markerPath string) (map[string]string, error) {
	info, err := os.Lstat(markerPath)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("ownership marker %q is not a regular file (mode %s)", markerPath, info.Mode())
	}
	if info.Size() <= 0 || info.Size() > maxOwnerMarkerBytes {
		return nil, fmt.Errorf("ownership marker %q has invalid size %d", markerPath, info.Size())
	}
	raw, err := os.ReadFile(markerPath)
	if err != nil {
		return nil, err
	}
	fields := parseImportOwnerMarker(raw)
	if fields == nil || fields["magic"] != importOwnerMarkerMagic {
		return nil, fmt.Errorf("ownership marker %q has invalid format", markerPath)
	}
	return fields, nil
}

func verifyImportRootOwnerMarker(importDir string, port uint) error {
	markerPath := filepath.Join(importDir, ImportOwnerMarkerFileName)
	fields, err := readRegularMarkerFile(markerPath)
	if err != nil {
		return fmt.Errorf(
			"import root directory %q has invalid ownership marker %q (%w); refusing to modify or delete files, please inspect and clean %q manually",
			importDir, ImportOwnerMarkerFileName, err, importDir,
		)
	}
	wantPort := strconv.FormatUint(uint64(port), 10)
	if fields["kind"] != importOwnerMarkerKindRoot || fields["port"] != wantPort {
		return fmt.Errorf(
			"import root directory %q ownership marker belongs to kind=%q port=%q (expected root port=%s); refusing to use or clean %q, please inspect manually",
			importDir, fields["kind"], fields["port"], wantPort, importDir,
		)
	}
	return nil
}

func verifyImportTaskOwnerMarker(sortDir string, port uint, taskID string) error {
	markerPath := filepath.Join(sortDir, ImportOwnerMarkerFileName)
	fields, err := readRegularMarkerFile(markerPath)
	if err != nil {
		return fmt.Errorf(
			"import task sort directory %q already exists with unowned files (missing or invalid %q: %w); refusing to delete existing files, please verify %q does not contain storage data and clean it manually before retrying IMPORT INTO",
			sortDir, ImportOwnerMarkerFileName, err, sortDir,
		)
	}
	wantPort := strconv.FormatUint(uint64(port), 10)
	if fields["kind"] != importOwnerMarkerKindTask || fields["port"] != wantPort || fields["task_id"] != taskID {
		return fmt.Errorf(
			"import task sort directory %q ownership marker mismatch (got kind=%q port=%q task_id=%q, expected task port=%s task_id=%s); refusing to delete existing files, please inspect %q manually",
			sortDir, fields["kind"], fields["port"], fields["task_id"], wantPort, taskID, sortDir,
		)
	}
	return nil
}

// writeMarkerAtomically writes content to a temporary regular file in dir and
// hard-links it to ImportOwnerMarkerFileName so readers never observe partial
// writes and symlinks/existing files at the marker path are never overwritten.
func writeMarkerAtomically(dir string, content []byte) error {
	if strings.TrimSpace(dir) == "" {
		return fmt.Errorf("empty target directory")
	}
	dir = filepath.Clean(dir)
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("target directory %q is not a real directory (mode %s)", dir, info.Mode())
	}
	seq := importMarkerTmpSeq.Add(1)
	tmpPath := filepath.Join(dir, fmt.Sprintf("%s.tmp.%d.%d", ImportOwnerMarkerFileName, os.Getpid(), seq))
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		_ = os.Remove(tmpPath)
	}()
	if _, err := f.Write(content); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	markerPath := filepath.Join(dir, ImportOwnerMarkerFileName)
	return os.Link(tmpPath, markerPath)
}

func ensureImportRootOwnerMarker(importDir string, port uint) error {
	content := formatImportOwnerMarker(importOwnerMarkerKindRoot, port, "")
	err := writeMarkerAtomically(importDir, content)
	if err != nil {
		if os.IsExist(err) {
			return verifyImportRootOwnerMarker(importDir, port)
		}
		return err
	}
	return nil
}

// WriteImportTaskOwnerMarker verifies createdDir against embedded storage
// protection and writes the task ownership marker inside createdDir.
func WriteImportTaskOwnerMarker(importDir, createdDir string, port uint, taskID string) error {
	if err := validateImportSortID(taskID); err != nil {
		return err
	}
	if strings.TrimSpace(importDir) != "" {
		importDir = filepath.Clean(importDir)
	}
	if strings.TrimSpace(createdDir) != "" {
		createdDir = filepath.Clean(createdDir)
	}
	if err := storageguard.VerifyImportDirs(importDir, createdDir); err != nil {
		return err
	}
	content := formatImportOwnerMarker(importOwnerMarkerKindTask, port, taskID)
	if err := writeMarkerAtomically(createdDir, content); err != nil {
		return fmt.Errorf("write import task ownership marker in %q: %w", createdDir, err)
	}
	return nil
}

// VerifyImportSortDirForCleanup re-verifies sortDir via Lstat, ownership marker,
// symlink-free subtree check, and embedded storage non-overlap before removal.
func VerifyImportSortDirForCleanup(importDir, sortDir string, port uint, taskID string) error {
	if err := validateImportSortID(taskID); err != nil {
		return err
	}
	if strings.TrimSpace(importDir) == "" {
		return fmt.Errorf("empty import root directory")
	}
	if strings.TrimSpace(sortDir) == "" {
		return fmt.Errorf("empty import task sort directory")
	}
	importDir = filepath.Clean(importDir)
	sortDir = filepath.Clean(sortDir)
	info, err := os.Lstat(sortDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("import task sort directory %q is not a regular directory (%s); refusing automatic cleanup", sortDir, info.Mode())
	}
	if err := verifyImportTaskOwnerMarker(sortDir, port, taskID); err != nil {
		return err
	}
	if err := verifyNoSymlinksInOwnedTree(sortDir); err != nil {
		return err
	}
	return storageguard.VerifyImportDirs(importDir, sortDir)
}

func verifyNoSymlinksInOwnedTree(root string) error {
	root = filepath.Clean(root)
	type item struct {
		path  string
		depth int
	}
	queue := []item{{path: root, depth: 0}}
	walked := 0
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		info, err := os.Lstat(cur.path)
		if err != nil {
			if cur.depth > 0 && os.IsNotExist(err) {
				continue
			}
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("import task sort directory %q contains unexpected symbolic link %q; refusing automatic cleanup, please inspect manually", root, cur.path)
		}
		if !info.IsDir() {
			continue
		}
		walked++
		if walked > storageguard.DefaultMaxSpillWalkDirs {
			return fmt.Errorf("import task sort directory %q exceeds scan budget (%d directories); refusing automatic cleanup", root, storageguard.DefaultMaxSpillWalkDirs)
		}
		entries, err := os.ReadDir(cur.path)
		if err != nil {
			if cur.depth > 0 && os.IsNotExist(err) {
				continue
			}
			return err
		}
		for _, entry := range entries {
			child := filepath.Join(cur.path, entry.Name())
			typ := entry.Type()
			if typ&os.ModeSymlink != 0 {
				return fmt.Errorf("import task sort directory %q contains unexpected symbolic link %q; refusing automatic cleanup, please inspect manually", root, child)
			}
			if typ.IsDir() {
				if cur.depth >= storageguard.DefaultMaxWalkDepth {
					return fmt.Errorf("import task sort directory %q exceeds scan depth limit (%d) at %q; refusing automatic cleanup", root, storageguard.DefaultMaxWalkDepth, child)
				}
				queue = append(queue, item{path: child, depth: cur.depth + 1})
			}
		}
	}
	return nil
}

func ensureImportRootDir(importDir, sortDir string, port uint, logger *zap.Logger) error {
	importDir = filepath.Clean(importDir)
	sortDir = filepath.Clean(sortDir)
	importRootInitMu.Lock()
	defer importRootInitMu.Unlock()

	// 1. Inspect importDir and sortDir via Lstat before following links or touching files.
	importInfo, err := os.Lstat(importDir)
	if err != nil && !os.IsNotExist(err) {
		logger.Error("lstat import dir failed", zap.String("import_dir", importDir), zap.Error(err))
		return errors.Trace(err)
	}
	if importInfo != nil {
		if importInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf(
				"import root directory %q is a symbolic link; refusing to remove or use it automatically, please inspect and clean %q manually",
				importDir, importDir,
			)
		}
		if !importInfo.IsDir() {
			return fmt.Errorf(
				"import root directory %q exists as a non-directory (%s); refusing to remove it automatically, please inspect and clean %q manually",
				importDir, importInfo.Mode(), importDir,
			)
		}

		sortInfo, sortErr := os.Lstat(sortDir)
		if sortErr != nil && !os.IsNotExist(sortErr) {
			logger.Error("lstat sort dir failed", zap.String("sort_dir", sortDir), zap.Error(sortErr))
			return errors.Trace(sortErr)
		}
		if sortInfo != nil {
			if sortInfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf(
					"import task sort directory %q is a symbolic link; refusing to remove or use it automatically, please inspect and clean %q manually",
					sortDir, sortDir,
				)
			}
			if !sortInfo.IsDir() {
				return fmt.Errorf(
					"import task sort directory %q exists as a non-directory (%s); refusing to remove it automatically, please inspect and clean %q manually",
					sortDir, sortInfo.Mode(), sortDir,
				)
			}
		}
	}

	// 2. Re-verify resolved paths and directory identities against embedded storage.
	if err := storageguard.VerifyImportDirs(importDir, sortDir); err != nil {
		return err
	}

	// 3. Create or verify instance ownership of importDir.
	if importInfo == nil {
		logger.Info("import dir not exists, create it", zap.String("import_dir", importDir))
		if err := os.MkdirAll(importDir, 0o700); err != nil {
			logger.Error("failed to make dir", zap.String("import_dir", importDir), zap.Error(err))
			return errors.Trace(err)
		}
		createdInfo, statErr := os.Lstat(importDir)
		if statErr != nil {
			return errors.Trace(statErr)
		}
		if createdInfo.Mode()&os.ModeSymlink != 0 || !createdInfo.IsDir() {
			return fmt.Errorf("import root directory %q is not a real directory after creation", importDir)
		}
		if err := storageguard.VerifyImportDirs(importDir, sortDir); err != nil {
			return err
		}
		if err := ensureImportRootOwnerMarker(importDir, port); err != nil {
			return err
		}
	} else {
		markerPath := filepath.Join(importDir, ImportOwnerMarkerFileName)
		if _, markerErr := os.Lstat(markerPath); markerErr == nil {
			if err := verifyImportRootOwnerMarker(importDir, port); err != nil {
				return err
			}
		} else if os.IsNotExist(markerErr) {
			entries, readErr := os.ReadDir(importDir)
			if readErr != nil {
				return errors.Trace(readErr)
			}
			if len(entries) > 0 {
				return fmt.Errorf(
					"import root directory %q contains existing entries without TiDB ownership marker %q (possibly an unowned directory or legacy temporary directory); refusing to modify or delete existing files, please verify %q does not contain storage data and clean it manually before retrying IMPORT INTO",
					importDir, ImportOwnerMarkerFileName, importDir,
				)
			}
			if err := ensureImportRootOwnerMarker(importDir, port); err != nil {
				return err
			}
		} else {
			return errors.Trace(markerErr)
		}
	}
	return nil
}

// prepareSortDir validates and prepares the import root directory and cleans any
// previously interrupted TiDB-owned sort directory for id. It never removes
// symlinks, non-directories, unowned directories, or directories overlapping
// embedded TiKV/CSE storage.
func prepareSortDir(e *LoadDataController, id string, tidbCfg *tidb.Config) (string, error) {
	if tidbCfg == nil || strings.TrimSpace(tidbCfg.TempDir) == "" {
		return "", errors.New("invalid TiDB temporary directory configuration for IMPORT INTO")
	}
	if err := validateImportSortID(id); err != nil {
		return "", err
	}
	logger := zap.NewNop()
	if e != nil && e.logger != nil {
		logger = e.logger
	}

	importDir := GetImportRootDir(tidbCfg)
	sortDir := filepath.Join(importDir, id)

	if err := ensureImportRootDir(importDir, sortDir, tidbCfg.Port, logger); err != nil {
		return "", err
	}

	// 4. Clean pre-existing sortDir only when proven safe and owned (or empty).
	sortInfo, err := os.Lstat(sortDir)
	if err != nil {
		if !os.IsNotExist(err) {
			logger.Error("lstat sort dir failed", zap.String("sort_dir", sortDir), zap.Error(err))
			return "", errors.Trace(err)
		}
		return sortDir, nil
	}
	if sortInfo.Mode()&os.ModeSymlink != 0 || !sortInfo.IsDir() {
		return "", fmt.Errorf(
			"import task sort directory %q is not a regular directory (%s); refusing automatic removal, please inspect manually",
			sortDir, sortInfo.Mode(),
		)
	}
	entries, err := os.ReadDir(sortDir)
	if err != nil {
		return "", errors.Trace(err)
	}
	if len(entries) == 0 {
		logger.Warn("empty sort dir already exists, remove it", zap.String("sort_dir", sortDir))
		if err := os.Remove(sortDir); err != nil {
			return "", errors.Trace(err)
		}
		return sortDir, nil
	}
	if err := verifyImportTaskOwnerMarker(sortDir, tidbCfg.Port, id); err != nil {
		return "", err
	}
	if err := verifyNoSymlinksInOwnedTree(sortDir); err != nil {
		return "", err
	}
	if err := storageguard.VerifyImportDirs(importDir, sortDir); err != nil {
		return "", err
	}
	logger.Warn("owned sort dir already exists, remove it", zap.String("sort_dir", sortDir))
	if err := os.RemoveAll(sortDir); err != nil {
		return "", errors.Trace(err)
	}
	return sortDir, nil
}
