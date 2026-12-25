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
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	// DefaultMaxWalkDepth bounds recursive directory resolution under storage or temp roots.
	DefaultMaxWalkDepth = 32
	// DefaultMaxStorageWalkDirs bounds total storage directories scanned before failing closed.
	DefaultMaxStorageWalkDirs = 32768
	// DefaultMaxSpillWalkDirs bounds total cleanup/spill directories scanned before failing closed.
	DefaultMaxSpillWalkDirs = 8192
)

// WalkLimits bounds filesystem traversal during storage overlap verification.
type WalkLimits struct {
	MaxDepth       int
	MaxStorageDirs int
	MaxSpillDirs   int
}

// DefaultWalkLimits is the production directory scan budget.
var DefaultWalkLimits = WalkLimits{
	MaxDepth:       DefaultMaxWalkDepth,
	MaxStorageDirs: DefaultMaxStorageWalkDirs,
	MaxSpillDirs:   DefaultMaxSpillWalkDirs,
}

// DirEntry describes a configured storage or temporary cleanup path.
type DirEntry struct {
	Name string
	Raw  string
	Path string
	// WalkSubtree controls whether existing subdirectories and symlinks under Path
	// are recursively resolved and indexed (false for shared bases like temp-dir).
	WalkSubtree bool
}

type resolvedDir struct {
	name     string
	raw      string
	resolved string
}

var (
	registryMu       sync.RWMutex
	protectedStorage []DirEntry
)

// RegisterStorageDirs installs the embedded storage directories protected from
// TiDB temporary/import directory creation and cleanup.
func RegisterStorageDirs(dirs []DirEntry) {
	registryMu.Lock()
	defer registryMu.Unlock()
	protectedStorage = slices.Clone(dirs)
}

// ClearStorageDirs clears any registered embedded storage directories.
func ClearStorageDirs() {
	registryMu.Lock()
	defer registryMu.Unlock()
	protectedStorage = nil
}

// ProtectedStorageDirs returns a snapshot of the registered embedded storage directories.
func ProtectedStorageDirs() []DirEntry {
	registryMu.RLock()
	defer registryMu.RUnlock()
	return slices.Clone(protectedStorage)
}

// IsActive reports whether embedded storage path protection is registered in this process.
func IsActive() bool {
	registryMu.RLock()
	defer registryMu.RUnlock()
	return len(protectedStorage) > 0
}

// VerifyImportDirs resolves importDir and sortDir and, when embedded storage
// protection is active, re-verifies against the live filesystem that neither
// importDir nor sortDir (nor any existing subdirectory/symlink under sortDir)
// overlaps any protected embedded storage path.
func VerifyImportDirs(importDir, sortDir string) error {
	return VerifyImportDirsWithLimits(importDir, sortDir, DefaultWalkLimits)
}

// VerifyImportDirsWithLimits is VerifyImportDirs with explicit traversal budgets.
func VerifyImportDirsWithLimits(importDir, sortDir string, limits WalkLimits) error {
	if strings.TrimSpace(importDir) == "" {
		return fmt.Errorf("embedded resource guard: empty TiDB IMPORT INTO directory")
	}
	if strings.TrimSpace(sortDir) == "" {
		return fmt.Errorf("embedded resource guard: empty TiDB IMPORT INTO sort directory")
	}
	if _, err := ResolveDir(importDir); err != nil {
		return fmt.Errorf("embedded resource guard: resolve TiDB IMPORT INTO %q: %w", importDir, err)
	}
	if _, err := ResolveDir(sortDir); err != nil {
		return fmt.Errorf("embedded resource guard: resolve TiDB IMPORT INTO sort dir %q: %w", sortDir, err)
	}
	storage := ProtectedStorageDirs()
	if len(storage) == 0 {
		return nil
	}
	cleanup := []DirEntry{
		{Name: "IMPORT INTO", Raw: importDir, Path: importDir, WalkSubtree: false},
		{Name: "IMPORT INTO", Raw: sortDir, Path: sortDir, WalkSubtree: true},
	}
	return VerifyNoOverlapWithLimits(storage, cleanup, limits)
}

// VerifyNoOverlapWithLimits verifies that none of cleanupEntries overlap any of
// storageEntries by resolved real path, ancestor/descendant containment, or
// os.SameFile directory identity (catching symlinks and bind mounts).
func VerifyNoOverlapWithLimits(storageEntries, cleanupEntries []DirEntry, limits WalkLimits) error {
	roots := make([]resolvedDir, 0, len(storageEntries))
	for _, kv := range storageEntries {
		if kv.Path == "" {
			continue
		}
		path, err := ResolveDir(kv.Path)
		if err != nil {
			return fmt.Errorf("embedded resource guard: resolve TiKV %s %q: %w", kv.Name, kv.Raw, err)
		}
		roots = append(roots, resolvedDir{kv.Name, kv.Raw, path})
	}
	resolvedStorage := make([]resolvedDir, len(roots), len(roots)+16)
	copy(resolvedStorage, roots)
	seenOut := make(map[string]struct{}, len(roots)+16)
	for _, r := range roots {
		seenOut[filepath.Clean(r.resolved)] = struct{}{}
	}
	visitedRemaining := make(map[string]int, len(roots)+16)
	walkedDirs := 0
	walkOrder := make([]resolvedDir, 0, len(roots))
	if len(roots) > 1 && roots[0].name == "data-dir" {
		walkOrder = append(walkOrder, roots[1:]...)
		walkOrder = append(walkOrder, roots[0])
	} else {
		walkOrder = append(walkOrder, roots...)
	}
	for _, root := range walkOrder {
		if err := collectStorageSubDirs(
			root.name, root.raw, root.resolved,
			true, false, limits.MaxDepth, limits,
			&walkedDirs, visitedRemaining, seenOut, &resolvedStorage,
		); err != nil {
			return err
		}
	}

	stats := newStatCache()
	for _, tmp := range cleanupEntries {
		if tmp.Path == "" {
			continue
		}
		spill, err := ResolveDir(tmp.Path)
		if err != nil {
			return fmt.Errorf("embedded resource guard: resolve TiDB %s %q: %w", tmp.Name, tmp.Raw, err)
		}
		spillDirs := []string{spill}
		if tmp.WalkSubtree {
			spillDirs, err = CollectExistingSpillSubDirs(tmp.Name, tmp.Raw, spill, limits.MaxDepth, limits.MaxSpillDirs)
			if err != nil {
				return err
			}
		}
		idx := buildSpillIndex(spillDirs, stats)
		for _, kv := range resolvedStorage {
			if sp, ok := idx.findOverlap(kv.resolved); ok {
				return fmt.Errorf("embedded resource guard: TiDB %s (%s) overlaps embedded TiKV %s (%s); place TiDB temporary directories outside embedded storage",
					tmp.Name, DescribeDir(tmp.Raw, sp), kv.name, DescribeDir(kv.raw, kv.resolved))
			}
		}
	}
	return nil
}

type statCache struct {
	byPath map[string]statEntry
}

type statEntry struct {
	info os.FileInfo
	ok   bool
}

func newStatCache() *statCache {
	return &statCache{byPath: make(map[string]statEntry, 64)}
}

func (c *statCache) stat(cleanPath string) (os.FileInfo, bool) {
	if e, seen := c.byPath[cleanPath]; seen {
		return e.info, e.ok
	}
	info, err := os.Stat(cleanPath)
	e := statEntry{info: info, ok: err == nil}
	c.byPath[cleanPath] = e
	return e.info, e.ok
}

type namedInfo struct {
	path string
	info os.FileInfo
}

type dirIndex struct {
	paths map[string]string
	byID  map[[2]uint64][]namedInfo
}

func newDirIndex() dirIndex {
	return dirIndex{
		paths: make(map[string]string),
		byID:  make(map[[2]uint64][]namedInfo),
	}
}

func (idx dirIndex) add(path, spill string, stats *statCache) {
	idx.paths[path] = spill
	if info, ok := stats.stat(path); ok {
		key := identityKey(info)
		idx.byID[key] = append(idx.byID[key], namedInfo{path: spill, info: info})
	}
}

func (idx dirIndex) lookup(path string, stats *statCache) string {
	if sp := idx.paths[path]; sp != "" {
		return sp
	}
	if info, ok := stats.stat(path); ok {
		for _, candidate := range idx.byID[identityKey(info)] {
			if os.SameFile(info, candidate.info) {
				return candidate.path
			}
		}
	}
	return ""
}

type spillIndex struct {
	dirs         dirIndex
	ancestors    dirIndex
	stats        *statCache
	dirMatchMemo map[string]string
}

func buildSpillIndex(spillDirs []string, stats *statCache) *spillIndex {
	idx := &spillIndex{
		dirs:         newDirIndex(),
		ancestors:    newDirIndex(),
		stats:        stats,
		dirMatchMemo: make(map[string]string, 64),
	}
	for _, raw := range spillDirs {
		sp := filepath.Clean(raw)
		if idx.dirs.paths[sp] != "" {
			continue
		}
		idx.dirs.add(sp, sp, stats)
		for dir := sp; idx.ancestors.paths[dir] == ""; dir = filepath.Dir(dir) {
			idx.ancestors.add(dir, sp, stats)
		}
	}
	return idx
}

func (idx *spillIndex) dirOrAncestorMatchesSpill(cleanDir string) string {
	if hit, seen := idx.dirMatchMemo[cleanDir]; seen {
		return hit
	}
	hit := idx.dirs.lookup(cleanDir, idx.stats)
	if parent := filepath.Dir(cleanDir); hit == "" && parent != cleanDir {
		hit = idx.dirOrAncestorMatchesSpill(parent)
	}
	idx.dirMatchMemo[cleanDir] = hit
	return hit
}

func (idx *spillIndex) findOverlap(kvResolved string) (string, bool) {
	kv := filepath.Clean(kvResolved)
	if sp := idx.dirOrAncestorMatchesSpill(kv); sp != "" {
		return sp, true
	}
	sp := idx.ancestors.lookup(kv, idx.stats)
	return sp, sp != ""
}

func collectStorageSubDirs(
	name, rawDir, resolvedPath string,
	isRoot, fromSymlink bool,
	remDepth int,
	limits WalkLimits,
	walked *int,
	visitedRemaining map[string]int,
	seenOut map[string]struct{},
	out *[]resolvedDir,
) error {
	clean := filepath.Clean(resolvedPath)
	if prevRem, seen := visitedRemaining[clean]; seen && prevRem >= remDepth {
		return nil
	}
	info, err := os.Lstat(clean)
	if err != nil {
		if !fromSymlink && os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("embedded resource guard: stat TiKV %s %q: %w", name, rawDir, err)
	}
	if !info.IsDir() {
		return nil
	}
	if _, seen := visitedRemaining[clean]; !seen {
		if *walked >= limits.MaxStorageDirs {
			return fmt.Errorf(
				"embedded resource guard: cannot verify TiKV %s %q before spill cleanup: directory scan budget (%d directories) exhausted at %q",
				name, rawDir, limits.MaxStorageDirs, rawDir,
			)
		}
		*walked++
	}
	visitedRemaining[clean] = remDepth
	entries, err := os.ReadDir(clean)
	if err != nil {
		if !isRoot && !fromSymlink && os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("embedded resource guard: read TiKV %s %q: %w", name, rawDir, err)
	}
	for _, entry := range entries {
		typ := entry.Type()
		if typ&os.ModeSymlink == 0 && !typ.IsDir() {
			continue
		}
		childRaw := rawDir + string(filepath.Separator) + entry.Name()
		if remDepth <= 0 {
			return fmt.Errorf(
				"embedded resource guard: cannot verify TiKV %s %q before spill cleanup: directory tree exceeds scan depth limit (%d) at %q",
				name, rawDir, limits.MaxDepth, childRaw,
			)
		}
		childPath := filepath.Join(clean, entry.Name())
		if typ&os.ModeSymlink != 0 {
			resolvedChild, err := ResolveDir(childPath)
			if err != nil {
				return fmt.Errorf("embedded resource guard: resolve TiKV %s %q: %w", name, childRaw, err)
			}
			cleanTarget := filepath.Clean(resolvedChild)
			if _, recorded := seenOut[cleanTarget]; !recorded {
				seenOut[cleanTarget] = struct{}{}
				*out = append(*out, resolvedDir{name, childRaw, resolvedChild})
			}
			if err := collectStorageSubDirs(name, childRaw, resolvedChild, false, true, remDepth-1, limits, walked, visitedRemaining, seenOut, out); err != nil {
				return err
			}
			continue
		}
		cleanChild := filepath.Clean(childPath)
		if _, recorded := seenOut[cleanChild]; !recorded {
			seenOut[cleanChild] = struct{}{}
			*out = append(*out, resolvedDir{name, childRaw, childPath})
		}
		if err := collectStorageSubDirs(name, childRaw, childPath, false, false, remDepth-1, limits, walked, visitedRemaining, seenOut, out); err != nil {
			return err
		}
	}
	return nil
}

// CollectExistingSpillSubDirs returns spill itself plus existing subdirectories
// and resolved symlink targets inside spill. Fails closed on read errors,
// broken symlinks, or exceeded scan budgets.
func CollectExistingSpillSubDirs(name, rawSpill, spill string, maxDepth, maxDirs int) ([]string, error) {
	cleanSpill := filepath.Clean(spill)
	info, err := os.Lstat(cleanSpill)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{cleanSpill}, nil
		}
		return nil, fmt.Errorf("embedded resource guard: stat TiDB %s %q: %w", name, rawSpill, err)
	}
	if !info.IsDir() {
		return []string{cleanSpill}, nil
	}
	out := []string{cleanSpill}
	type item struct {
		dir         string
		raw         string
		depth       int
		fromSymlink bool
	}
	visited := map[string]struct{}{cleanSpill: {}}
	walkedDirs := 1
	queue := []item{{dir: cleanSpill, raw: rawSpill, depth: 0, fromSymlink: false}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		entries, err := os.ReadDir(cur.dir)
		if err != nil {
			if cur.depth > 0 && !cur.fromSymlink && os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("embedded resource guard: read TiDB %s %q: %w", name, cur.raw, err)
		}
		for _, entry := range entries {
			typ := entry.Type()
			if typ&os.ModeSymlink == 0 && !typ.IsDir() {
				continue
			}
			childRaw := cur.raw + string(filepath.Separator) + entry.Name()
			if cur.depth >= maxDepth {
				return nil, fmt.Errorf(
					"embedded resource guard: cannot verify TiDB %s %q before spill cleanup: directory tree exceeds scan depth limit (%d) at %q",
					name, rawSpill, maxDepth, childRaw,
				)
			}
			child := filepath.Join(cur.dir, entry.Name())
			if typ&os.ModeSymlink != 0 {
				target, err := ResolveDir(child)
				if err != nil {
					return nil, fmt.Errorf("embedded resource guard: resolve TiDB %s %q: %w", name, childRaw, err)
				}
				cleanTarget := filepath.Clean(target)
				out = append(out, cleanTarget)
				targetInfo, statErr := os.Lstat(cleanTarget)
				if statErr != nil {
					return nil, fmt.Errorf("embedded resource guard: stat TiDB %s %q: %w", name, childRaw, statErr)
				}
				if targetInfo.IsDir() {
					if _, seen := visited[cleanTarget]; !seen {
						if walkedDirs >= maxDirs {
							return nil, fmt.Errorf(
								"embedded resource guard: cannot verify TiDB %s %q before spill cleanup: directory scan budget (%d directories) exhausted at %q",
								name, rawSpill, maxDirs, childRaw,
							)
						}
						visited[cleanTarget] = struct{}{}
						walkedDirs++
						queue = append(queue, item{dir: cleanTarget, raw: childRaw, depth: cur.depth + 1, fromSymlink: true})
					}
				}
				continue
			}
			clean := filepath.Clean(child)
			if _, seen := visited[clean]; seen {
				continue
			}
			if walkedDirs >= maxDirs {
				return nil, fmt.Errorf(
					"embedded resource guard: cannot verify TiDB %s %q before spill cleanup: directory scan budget (%d directories) exhausted at %q",
					name, rawSpill, maxDirs, childRaw,
				)
			}
			visited[clean] = struct{}{}
			walkedDirs++
			out = append(out, clean)
			queue = append(queue, item{dir: clean, raw: childRaw, depth: cur.depth + 1, fromSymlink: cur.fromSymlink})
		}
	}
	return out, nil
}

// ResolveDir resolves existing symlinks component-by-component without creating
// directories. Missing directories are preserved relative to resolved ancestors,
// while broken symlinks fail closed.
func ResolveDir(path string) (string, error) {
	if !filepath.IsAbs(path) {
		cwd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		path = cwd + string(filepath.Separator) + path
	}
	vol := filepath.VolumeName(path)
	resolved := vol + string(filepath.Separator)
	for _, part := range strings.Split(path[len(vol):], string(filepath.Separator)) {
		resolved = filepath.Join(resolved, part)
		info, err := os.Lstat(resolved)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			resolved, err = filepath.EvalSymlinks(resolved)
			if err != nil {
				return "", err
			}
		}
	}
	return resolved, nil
}

// DescribeDir formats how a raw directory path was resolved.
func DescribeDir(raw, resolved string) string {
	if raw == resolved {
		return strconv.Quote(raw)
	}
	return fmt.Sprintf("%q resolved to %q", raw, resolved)
}
