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

// Package embedded runs TiKV inside the TiDB process.
//
// TiKV is linked as a static library (tikv/cmd/tikv-embed) through cgo. After
// Start, requests whose target is the local store are handed to TiKV in
// process:
//   - Fast point reads, single/multi-key pessimistic locks, and single-region
//     unary DAG coprocessor requests (including paged Coprocessor and API V1/V2
//     keyspaces) run synchronously on the calling thread via zero-outer-protobuf
//     C ABI calls (CallGetDirectSync, CallGetSync, CallBatchGetSync,
//     CallPessimisticLockSync, CallCopSync), subject to a bounded synchronous
//     concurrency cap so OS threads cannot be exhausted.
//   - Optimistic 1PC prewrites submit directly via CallPrewriteDirectSync
//     (tikv_embed_prewrite_submit) without blocking Go OS threads during Raft
//     replication.
//   - Other write commands (2PC Prewrite, Commit, etc.) and any request that
//     would block on lock waits, lease misses, admission control, or heavy
//     scans fall back to Call (tikv_embed_submit), which completes via the
//     borrowed-buffer completion callback while the caller waits on a channel.
//     Cancellation (KILL), request timeouts, and context deadlines end the wait
//     as they do for gRPC.
//
// Total in-flight local calls (synchronous + asynchronous) are bounded by
// SetMaxInFlight; requests above the cap fall back to gRPC. Requests for other
// stores keep using gRPC.
package embedded

/*
#include <stdlib.h>
#include <string.h>
#include "tikv_embed.h"

static inline size_t tidbOneStrnlen(const char *s, size_t max_len) {
	return s ? strnlen(s, max_len) : 0;
}
static inline const char *tidbOneInvalidCStrForTest(void) {
	return (const char *)(uintptr_t)1;
}

extern void tidbOneEmbedDone(uint64_t token, int32_t code, uint8_t *resp, size_t resp_len);
static void tidbOneEmbedDoneBridge(uint64_t token, int32_t code, const uint8_t *resp, size_t resp_len) {
	tidbOneEmbedDone(token, code, (uint8_t *)resp, resp_len);
}
static inline void tidbOneEmbedRegisterDone(void) {
	tikv_embed_set_done_v2(tidbOneEmbedDoneBridge);
}
*/
import "C"

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/tikv"
)

// Compile-time checks that codec.go's constants match tikv_embed.h.
var (
	_ [expectedABIVersion - C.TIKV_EMBED_ABI_VERSION]byte
	_ [C.TIKV_EMBED_ABI_VERSION - expectedABIVersion]byte
	_ [expectedAPIVersion - C.TIKV_EMBED_API_VERSION]byte
	_ [C.TIKV_EMBED_API_VERSION - expectedAPIVersion]byte
)

const (
	syncScratchBufSize  = 16 * 1024
	syncScratchKeysSize = 16 * 1024
)

type syncCallScratch struct {
	buf     [syncScratchBufSize]byte
	keysBuf [syncScratchKeysSize]byte
	cCtx    C.tikv_embed_ctx_t
	meta    C.tikv_embed_sync_meta_t
	outLen  C.size_t
	heapOut *C.uint8_t
}

var syncBufPool = sync.Pool{
	New: func() any {
		return new(syncCallScratch)
	},
}

// Config describes the embedded TiKV. Fields map to tikv-server flags.
type Config struct {
	ConfigFile          string
	OneMemoryBytes      uint64 // TiDB One CSE only. Zero preserves the legacy CLI.
	Addr                string
	AdvertiseAddr       string
	StatusAddr          string
	AdvertiseStatusAddr string
	DataDir             string
	LogFile             string
	Labels              string
	Capacity            string
	PDEndpoints         []string
}

// Args returns the tikv-server style arguments for cfg.
func (cfg *Config) Args() []string {
	var args []string
	add := func(name, value string) {
		if value != "" {
			args = append(args, fmt.Sprintf("--%s=%s", name, value))
		}
	}
	add("config", cfg.ConfigFile)
	if cfg.OneMemoryBytes != 0 {
		args = append(args, fmt.Sprintf("--one-memory-bytes=%d", cfg.OneMemoryBytes))
	}
	add("addr", cfg.Addr)
	add("advertise-addr", cfg.AdvertiseAddr)
	add("status-addr", cfg.StatusAddr)
	add("advertise-status-addr", cfg.AdvertiseStatusAddr)
	add("data-dir", cfg.DataDir)
	add("log-file", cfg.LogFile)
	add("labels", cfg.Labels)
	add("capacity", cfg.Capacity)
	add("pd-endpoints", strings.Join(cfg.PDEndpoints, ","))
	return args
}

// DefaultMaxInFlight is the default cap on in-flight local calls.
const DefaultMaxInFlight = 8192

// DefaultSyncWait is retained as a backwards-compatible deprecated constant
// (always 0). Synchronous fast paths use the zero-protobuf C ABI directly, and
// asynchronous calls complete via tikv_embed_set_done_v2 without pinning Go OS
// threads on a Condvar.
const DefaultSyncWait = time.Duration(0)

func compiledABIVersion() uint32 { return uint32(C.tikv_embed_abi_version()) }

func hostABILayoutSizes() abiLayoutSizes {
	return abiLayoutSizes{
		InfoSize:     uint32(C.sizeof_tikv_embed_engine_info_t),
		CtxSize:      uint32(C.sizeof_tikv_embed_ctx_t),
		SyncMetaSize: uint32(C.sizeof_tikv_embed_sync_meta_t),
	}
}

const maxEngineInfoStringBytes = 256

func cBoundedStringOrEmpty(p *C.char, maxBytes int) string {
	if p == nil || maxBytes <= 0 {
		return ""
	}
	n := C.tidbOneStrnlen(p, C.size_t(maxBytes))
	if n == 0 {
		return ""
	}
	return C.GoStringN(p, C.int(n))
}

func verifyRawEngineInfo(compiledABI uint32, cInfo C.tikv_embed_engine_info_t, expectCSE bool, hostSizes abiLayoutSizes) (EngineInfo, error) {
	info := EngineInfo{
		ABIVersion:   uint32(cInfo.abi_version),
		APIVersion:   uint32(cInfo.api_version),
		EngineKind:   uint32(cInfo.engine_kind),
		InfoSize:     uint32(cInfo.info_size),
		CtxSize:      uint32(cInfo.ctx_size),
		SyncMetaSize: uint32(cInfo.sync_meta_size),
		Capabilities: uint64(cInfo.capabilities),
	}
	// Only dereference trailing string pointers after confirming ABI version and
	// struct layout sizes match the Go host definition, and bound reads via strnlen.
	if compiledABI == expectedABIVersion &&
		info.ABIVersion == expectedABIVersion &&
		info.InfoSize == hostSizes.InfoSize &&
		info.CtxSize == hostSizes.CtxSize &&
		info.SyncMetaSize == hostSizes.SyncMetaSize {
		info.EngineName = cBoundedStringOrEmpty(cInfo.engine_name, maxEngineInfoStringBytes)
		info.EngineGitHash = cBoundedStringOrEmpty(cInfo.engine_git_hash, maxEngineInfoStringBytes)
	}
	if err := validateEngineInfo(compiledABI, info, expectCSE, hostSizes); err != nil {
		return info, err
	}
	return info, nil
}

func checkRawEngineInfoPointerSafetyForTest() (boundedLen int, abiErr, layoutErr error) {
	hostSizes := hostABILayoutSizes()
	badPtr := C.tidbOneInvalidCStrForTest()

	cABIMismatch := C.tikv_embed_engine_info_t{
		abi_version:     C.uint32_t(expectedABIVersion - 1),
		api_version:     C.uint32_t(expectedAPIVersion),
		info_size:       C.uint32_t(hostSizes.InfoSize),
		ctx_size:        C.uint32_t(hostSizes.CtxSize),
		sync_meta_size:  C.uint32_t(hostSizes.SyncMetaSize),
		engine_name:     badPtr,
		engine_git_hash: badPtr,
	}
	_, abiErr = verifyRawEngineInfo(expectedABIVersion, cABIMismatch, false, hostSizes)

	cTruncated := C.tikv_embed_engine_info_t{
		abi_version:     C.uint32_t(expectedABIVersion),
		api_version:     C.uint32_t(expectedAPIVersion),
		info_size:       C.uint32_t(hostSizes.InfoSize - 8),
		ctx_size:        C.uint32_t(hostSizes.CtxSize),
		sync_meta_size:  C.uint32_t(hostSizes.SyncMetaSize),
		engine_name:     badPtr,
		engine_git_hash: badPtr,
	}
	_, layoutErr = verifyRawEngineInfo(expectedABIVersion, cTruncated, false, hostSizes)

	const rawCap = maxEngineInfoStringBytes + 64
	rawBuf := (*C.char)(C.malloc(C.size_t(rawCap)))
	defer C.free(unsafe.Pointer(rawBuf))
	C.memset(unsafe.Pointer(rawBuf), C.int('x'), C.size_t(rawCap))
	boundedLen = len(cBoundedStringOrEmpty(rawBuf, maxEngineInfoStringBytes))
	return boundedLen, abiErr, layoutErr
}

// VerifyEngineIdentity queries the linked libtikv_embed.a static library for its
// ABI version, struct layout sizes, engine kind/name, git hash, and capability
// bitmask, rejecting any mismatch before startup touches local directories.
func VerifyEngineIdentity(expectCSE bool) (EngineInfo, error) {
	compiledABI := compiledABIVersion()
	if compiledABI != expectedABIVersion {
		return EngineInfo{ABIVersion: compiledABI}, errors.Errorf(
			"embedded engine ABI version mismatch: got %d, want %d",
			compiledABI, expectedABIVersion,
		)
	}
	var cInfo C.tikv_embed_engine_info_t
	if rc := C.tikv_embed_engine_info(&cInfo); rc != codeOK {
		return EngineInfo{}, errors.Errorf("query embedded engine info failed: code %d", int(rc))
	}
	return verifyRawEngineInfo(compiledABI, cInfo, expectCSE, hostABILayoutSizes())
}

// Store is a handle to the in-process TiKV. It implements tikv.LocalStore,
// tikv.LocalHealthReporter, tikv.LocalFastSyncStore, tikv.LocalFastCopSyncStore,
// tikv.LocalDirectGetStore, and tikv.LocalDirectPrewriteStore.
type Store struct {
	addr            string
	storeID         uint64
	engineInfo      EngineInfo
	capabilities    uint64
	stopped         atomic.Bool
	stopOnce        sync.Once
	stopCh          chan struct{}
	calls           *calls.Pending
	logicalInFlight atomic.Int64
	syncInFlight    atomic.Int64
	submittingAsync atomic.Int64
	maxCalls        atomic.Int64
}

// EngineInfo returns the verified static library metadata for this Store.
func (s *Store) EngineInfo() EngineInfo { return s.engineInfo }

// Capabilities returns the active capability bitmask of this Store.
func (s *Store) Capabilities() uint64 { return s.capabilities }

func (s *Store) hasCap(mask uint64) bool { return s.capabilities&mask == mask }

var (
	_ tikv.LocalStore               = (*Store)(nil)
	_ tikv.LocalHealthReporter      = (*Store)(nil)
	_ tikv.LocalFastSyncStore       = (*Store)(nil)
	_ tikv.LocalFastCopSyncStore    = (*Store)(nil)
	_ tikv.LocalDirectGetStore      = (*Store)(nil)
	_ tikv.LocalDirectPrewriteStore = (*Store)(nil)
)

// uncleanStop is latched if Stop returns before the Rust shutdown callback fence
// and in-flight synchronous cgo calls have drained cleanly, preventing a second
// Start in a process whose previous embedded engine may still have background threads.
var uncleanStop atomic.Bool

// Start launches TiKV and blocks until it serves requests or readyTimeout
// passes. Only one Store can run in a process.
func Start(cfg *Config, readyTimeout time.Duration) (*Store, error) {
	if uncleanStop.Load() {
		return nil, errors.New("start embedded TiKV: previous embedded store did not stop cleanly")
	}
	engineInfo, err := VerifyEngineIdentity(kerneltype.IsCSE())
	if err != nil {
		return nil, err
	}
	args := cfg.Args()
	cArgs := make([]*C.char, len(args))
	for i, a := range args {
		cArgs[i] = C.CString(a)
	}
	defer func() {
		for _, p := range cArgs {
			C.free(unsafe.Pointer(p))
		}
	}()
	var argv **C.char
	if len(cArgs) > 0 {
		argv = (**C.char)(C.malloc(C.size_t(len(cArgs)) * C.size_t(unsafe.Sizeof(uintptr(0)))))
		if argv == nil {
			return nil, errors.New("start embedded TiKV: out of memory allocating argv")
		}
		defer C.free(unsafe.Pointer(argv))
		copy(unsafe.Slice(argv, len(cArgs)), cArgs)
	}
	if rc := C.tikv_embed_start(argv, C.int32_t(len(cArgs))); rc != codeOK {
		return nil, errors.Errorf("start embedded TiKV: code %d", int(rc))
	}
	switch rc := C.tikv_embed_wait_ready(C.uint64_t(durationMillis(readyTimeout))); rc {
	case codeOK:
	case codeTimeout:
		_ = C.tikv_embed_stop(C.bool(false), C.uint64_t(5000))
		return nil, errors.Errorf("embedded TiKV is not ready after %s", readyTimeout)
	case codeExited:
		return nil, errors.New("embedded TiKV exited before becoming ready")
	default:
		_ = C.tikv_embed_stop(C.bool(false), C.uint64_t(5000))
		return nil, errors.Errorf("wait for embedded TiKV: code %d", int(rc))
	}
	addr := cfg.AdvertiseAddr
	if addr == "" {
		addr = cfg.Addr
	}
	// Use direct completion callback for async calls (Prewrite only; point Get
	// runs synchronously on the calling goroutine via tikv_embed_get_sync).
	// Direct callback avoids the extra poller thread hop (~100-145us on 1PC
	// prewrites) while keeping callback rate low (~4.5k/s/pod, zero Get storm).
	storeCalls := &calls.Pending{}
	activePending.Store(storeCalls)
	C.tidbOneEmbedRegisterDone()
	s := &Store{
		addr:         addr,
		storeID:      uint64(C.tikv_embed_store_id()),
		engineInfo:   engineInfo,
		capabilities: engineInfo.Capabilities,
		calls:        storeCalls,
		stopCh:       make(chan struct{}),
	}
	s.maxCalls.Store(DefaultMaxInFlight)
	s.SetSyncWait(DefaultSyncWait)
	return s, nil
}

// SetSyncWait is retained as a no-op for CLI flag compatibility.
//
// Deprecated: Asynchronous local calls never block Go OS threads on a Condvar.
func (s *Store) SetSyncWait(time.Duration) {}

// SetMaxInFlight caps in-flight local calls; requests above the cap use
// gRPC. n <= 0 removes the cap.
func (s *Store) SetMaxInFlight(n int64) { s.maxCalls.Store(n) }

// LogicalRequests returns the number of active logical caller invocations
// currently executing inside Store methods.
func (s *Store) LogicalRequests() int64 { return s.logicalInFlight.Load() }

// Waiters returns the number of callers currently waiting on an async local
// completion callback.
func (s *Store) Waiters() int64 {
	if s.calls == nil {
		return 0
	}
	return s.calls.Waiters()
}

// SyncInFlight returns the number of goroutines currently inside a synchronous
// cgo FFI call.
func (s *Store) SyncInFlight() int64 { return s.syncInFlight.Load() }

// AsyncInFlight returns the number of registered async callbacks still pending
// completion in Rust (Waiters + AbandonedCount).
func (s *Store) AsyncInFlight() int64 {
	if s.calls == nil {
		return 0
	}
	return s.calls.AsyncInFlight()
}

// AbandonedCount returns the number of async tokens whose Go caller stopped
// waiting while Rust has not yet delivered the callback.
func (s *Store) AbandonedCount() int64 {
	if s.calls == nil {
		return 0
	}
	return s.calls.AbandonedCount()
}

// InFlight returns the number of distinct local work items not yet completed by
// Rust, deduplicating the brief cgo submission window where an async request
// holds both SyncInFlight and an AsyncInFlight token.
func (s *Store) InFlight() int64 {
	async := s.AsyncInFlight()
	sync := s.syncInFlight.Load()
	overlap := s.submittingAsync.Load()
	total := async + sync - overlap
	if total < 0 {
		return 0
	}
	return total
}

func (s *Store) syncLimit() int64 {
	limit := int64(max(256, 8*runtime.GOMAXPROCS(0)))
	if maxCalls := s.maxCalls.Load(); maxCalls > 0 && maxCalls < limit {
		return maxCalls
	}
	return limit
}

func (s *Store) tryEnterSync() bool {
	if s.stopped.Load() {
		return false
	}
	limit := s.syncLimit()
	for {
		if s.stopped.Load() {
			return false
		}
		cur := s.syncInFlight.Load()
		if cur >= limit {
			return false
		}
		if maxCalls := s.maxCalls.Load(); maxCalls > 0 && s.AsyncInFlight()+cur-s.submittingAsync.Load() >= maxCalls {
			return false
		}
		if s.syncInFlight.CompareAndSwap(cur, cur+1) {
			if s.stopped.Load() {
				s.syncInFlight.Add(-1)
				return false
			}
			return true
		}
	}
}

// tryEnterCallCGO tracks an active CGO call in Store.Call so Stop() drains
// in-flight C.tikv_embed_submit entries before calling C.tikv_embed_stop.
func (s *Store) tryEnterCallCGO() bool {
	if s.stopped.Load() {
		return false
	}
	s.syncInFlight.Add(1)
	if s.stopped.Load() {
		s.syncInFlight.Add(-1)
		return false
	}
	return true
}

func (s *Store) leaveSync() {
	s.syncInFlight.Add(-1)
}

// StoreID returns the ID of the local store.
func (s *Store) StoreID() uint64 { return s.storeID }

// Addr returns the advertised gRPC address of the local store.
func (s *Store) Addr() string { return s.addr }

// IsLocal implements tikv.LocalStore.
func (s *Store) IsLocal(addr string, storeID uint64) bool {
	if storeID != 0 {
		return storeID == s.storeID
	}
	return addr == s.addr
}

func copyAndFreeHeapOut(heapOut *C.uint8_t, outLen C.size_t) ([]byte, bool) {
	defer C.tikv_embed_free(heapOut, outLen)
	return copyCBytes(heapOut, outLen)
}

func scratchSlice(sc *syncCallScratch, outLen C.size_t) ([]byte, bool) {
	if outLen > C.size_t(len(sc.buf)) {
		return nil, false
	}
	return sc.buf[:outLen], true
}

func syncErrMessage(sc *syncCallScratch, heapOut *C.uint8_t, outLen C.size_t) string {
	if heapOut != nil {
		if b, ok := copyAndFreeHeapOut(heapOut, outLen); ok {
			return string(b)
		}
		return fmt.Sprintf("embedded TiKV returned out-of-bounds heap error length %d", uint64(outLen))
	}
	if b, ok := scratchSlice(sc, outLen); ok {
		return string(b)
	}
	return fmt.Sprintf("embedded TiKV returned out-of-bounds error length %d", uint64(outLen))
}

func boolToU8(b bool) C.uint8_t {
	if b {
		return 1
	}
	return 0
}

func stringDataPtr(s string) *C.uint8_t {
	if len(s) == 0 {
		return nil
	}
	return (*C.uint8_t)(unsafe.Pointer(unsafe.StringData(s)))
}

func bytesDataPtr(b []byte) *C.uint8_t {
	if len(b) == 0 {
		return nil
	}
	return (*C.uint8_t)(unsafe.Pointer(&b[0]))
}

func fillFastContext(ctx context.Context, c *kvrpcpb.Context, out *C.tikv_embed_ctx_t) (reqSrc, rgName string, ok bool) {
	maxExecMs, ok := effectiveMaxExecutionDurationMs(ctx, c.MaxExecutionDurationMs)
	if !ok {
		return "", "", false
	}
	var (
		overridePriority      uint64
		penaltyTotalCPUTimeMs float64
		penaltyWriteBytes     float64
	)
	if rc := c.ResourceControlContext; rc != nil {
		rgName = rc.ResourceGroupName
		overridePriority = rc.OverridePriority
		if p := rc.Penalty; p != nil {
			penaltyTotalCPUTimeMs = p.TotalCpuTimeMs
			penaltyWriteBytes = p.WriteBytes
		}
	}
	var resolvedLocks [4]C.uint64_t
	for i, ts := range c.ResolvedLocks {
		resolvedLocks[i] = C.uint64_t(ts)
	}
	var (
		keyspaceID    C.uint32_t
		hasKeyspaceID C.uint8_t
	)
	if ks, ok := c.Keyspace.(*kvrpcpb.Context_KeyspaceId); ok && ks != nil {
		keyspaceID = C.uint32_t(ks.KeyspaceId)
		hasKeyspaceID = 1
	}
	*out = C.tikv_embed_ctx_t{
		region_id:                 C.uint64_t(c.RegionId),
		epoch_conf_ver:            C.uint64_t(c.RegionEpoch.ConfVer),
		epoch_version:             C.uint64_t(c.RegionEpoch.Version),
		peer_id:                   C.uint64_t(c.Peer.Id),
		peer_store_id:             C.uint64_t(c.Peer.StoreId),
		peer_role:                 C.int32_t(c.Peer.Role),
		term:                      C.uint64_t(c.Term),
		cluster_id:                C.uint64_t(c.ClusterId),
		max_execution_duration_ms: C.uint64_t(maxExecMs),
		override_priority:         C.uint64_t(overridePriority),
		buckets_version:           C.uint64_t(c.BucketsVersion),
		task_id:                   C.uint64_t(c.TaskId),
		resolved_locks:            resolvedLocks,
		penalty_total_cpu_time_ms: C.double(penaltyTotalCPUTimeMs),
		penalty_write_bytes:       C.double(penaltyWriteBytes),
		priority:                  C.int32_t(c.Priority),
		isolation_level:           C.int32_t(c.IsolationLevel),
		api_version:               C.int32_t(c.ApiVersion),
		request_origin:            C.int32_t(c.RequestOrigin),
		busy_threshold_ms:         C.uint32_t(c.BusyThresholdMs),
		keyspace_id:               keyspaceID,
		not_fill_cache:            boolToU8(c.NotFillCache),
		sync_log:                  boolToU8(c.SyncLog),
		record_time_stat:          boolToU8(c.RecordTimeStat),
		record_scan_stat:          boolToU8(c.RecordScanStat),
		resolved_locks_len:        C.uint8_t(len(c.ResolvedLocks)),
		has_keyspace_id:           hasKeyspaceID,
	}
	return c.RequestSource, rgName, true
}

func inspectFastContextForTest(ctx context.Context, c *kvrpcpb.Context) (apiVer int32, keyspaceID uint32, hasKeyspaceID bool, reqSrc, rgName string, ok bool) {
	var out C.tikv_embed_ctx_t
	reqSrc, rgName, ok = fillFastContext(ctx, c, &out)
	return int32(out.api_version), uint32(out.keyspace_id), out.has_keyspace_id != 0, reqSrc, rgName, ok
}

// CallGetSync executes a point Get synchronously over the zero-protobuf C ABI
// directly on the calling OS thread (zero thread hops, single RocksDB lookup).
// When handled is false, the caller falls back to the protobuf local path.
func (s *Store) CallGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	s.logicalInFlight.Add(1)
	defer s.logicalInFlight.Add(-1)
	if !s.hasCap(CapFastSyncRead) || req == nil || !canUseFastContext(reqCtx) {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return nil, true, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return nil, false, nil
	}
	defer s.leaveSync()
	sc := syncBufPool.Get().(*syncCallScratch)
	reqSrc, rgName, ok := fillFastContext(ctx, reqCtx, &sc.cCtx)
	if !ok {
		syncBufPool.Put(sc)
		return nil, true, errors.WithStack(context.DeadlineExceeded)
	}
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_get_sync(
		&sc.cCtx,
		stringDataPtr(reqSrc), C.size_t(len(reqSrc)),
		stringDataPtr(rgName), C.size_t(len(rgName)),
		bytesDataPtr(req.Key), C.size_t(len(req.Key)),
		C.uint64_t(req.Version),
		boolToU8(req.NeedCommitTs),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])), C.size_t(syncScratchBufSize),
		&outLen, &heapOut, &sc.meta,
	)
	switch rc {
	case codeOK:
		meta := sc.meta
		var val []byte
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			val, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds heap get value length %d", uint64(outLen))
			}
			if val == nil && meta.not_found == 0 {
				val = []byte{}
			}
		} else if meta.not_found == 0 {
			if outLen > 0 {
				src, ok := scratchSlice(sc, outLen)
				if !ok {
					syncBufPool.Put(sc)
					return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds get value length %d", uint64(outLen))
				}
				val = make([]byte, len(src))
				copy(val, src)
			} else {
				val = []byte{}
			}
			syncBufPool.Put(sc)
		} else {
			syncBufPool.Put(sc)
		}
		return buildFastGetResponse(
			val, meta.not_found != 0, uint64(meta.commit_ts),
			uint64(meta.total_rpc_wall_time_ns), uint64(meta.process_wall_time_ns),
			uint64(meta.wait_wall_time_ns), uint64(meta.get_snapshot_nanos),
			uint64(meta.total_versions), uint64(meta.processed_versions),
			uint64(meta.processed_versions_size),
		), true, nil
	case codeWouldBlock:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, false, nil
	case codeUnavailable:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, true, tikv.ErrLocalStoreUnavailable
	case codeError:
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), msg)
	default:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
}

func buildFastGetResponse(
	val []byte, notFound bool, commitTS,
	totalNs, procNs, waitNs, getSnapNs,
	totalVersions, processedVersions, processedVersionsSize uint64,
) *kvrpcpb.GetResponse {
	b := &fastGetRespBundle{}
	b.resp.Value = val
	b.resp.NotFound = notFound
	b.resp.CommitTs = commitTS
	b.td.ProcessWallTimeMs = procNs / 1_000_000
	b.td.WaitWallTimeMs = waitNs / 1_000_000
	b.td.KvReadWallTimeMs = totalNs / 1_000_000
	b.td.TotalRpcWallTimeNs = totalNs
	b.tdv2.ProcessWallTimeNs = procNs
	b.tdv2.WaitWallTimeNs = waitNs
	b.tdv2.KvReadWallTimeNs = totalNs
	b.tdv2.TotalRpcWallTimeNs = totalNs
	b.sd.TotalVersions = totalVersions
	b.sd.ProcessedVersions = processedVersions
	b.sd.ProcessedVersionsSize = processedVersionsSize
	b.sd.GetSnapshotNanos = getSnapNs
	b.ruv2.StorageProcessedKeysGet = 1
	b.det.TimeDetail = &b.td
	b.det.TimeDetailV2 = &b.tdv2
	b.det.ScanDetailV2 = &b.sd
	b.det.RuV2 = &b.ruv2
	b.resp.ExecDetailsV2 = &b.det
	return &b.resp
}

// CallGetDirectSync executes a point Get synchronously over the zero-protobuf
// C ABI directly from flat stack structs on the calling OS thread.
func (s *Store) CallGetDirectSync(ctx context.Context, req *tikv.LocalDirectGetReq, resp *tikv.LocalDirectGetResp) (bool, error) {
	s.logicalInFlight.Add(1)
	defer s.logicalInFlight.Add(-1)
	if !s.hasCap(CapDirectGet) || req == nil || resp == nil || topsqlstate.TopSQLEnabled() {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return true, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return false, nil
	}
	defer s.leaveSync()
	sc := syncBufPool.Get().(*syncCallScratch)
	maxExecMs, ok := effectiveMaxExecutionDurationMs(ctx, req.MaxExecutionDurationMs)
	if !ok {
		syncBufPool.Put(sc)
		return true, errors.WithStack(context.DeadlineExceeded)
	}
	c := &sc.cCtx
	*c = C.tikv_embed_ctx_t{
		region_id:                 C.uint64_t(req.RegionID),
		epoch_conf_ver:            C.uint64_t(req.EpochConfVer),
		epoch_version:             C.uint64_t(req.EpochVersion),
		peer_id:                   C.uint64_t(req.PeerID),
		peer_store_id:             C.uint64_t(req.PeerStoreID),
		peer_role:                 C.int32_t(req.PeerRole),
		cluster_id:                C.uint64_t(req.ClusterID),
		max_execution_duration_ms: C.uint64_t(maxExecMs),
		override_priority:         C.uint64_t(req.OverridePriority),
		task_id:                   C.uint64_t(req.TaskID),
		penalty_total_cpu_time_ms: C.double(req.PenaltyTotalCpuTimeMs),
		penalty_write_bytes:       C.double(req.PenaltyWriteBytes),
		priority:                  C.int32_t(req.Priority),
		isolation_level:           C.int32_t(req.IsolationLevel),
		api_version:               0,
		request_origin:            C.int32_t(req.RequestOrigin),
		busy_threshold_ms:         C.uint32_t(req.BusyThresholdMs),
		not_fill_cache:            boolToU8(req.NotFillCache),
		record_time_stat:          boolToU8(req.RecordTimeStat),
		record_scan_stat:          boolToU8(req.RecordScanStat),
		resolved_locks_len:        C.uint8_t(req.ResolvedLocksLen),
	}
	for i := uint8(0); i < req.ResolvedLocksLen && i < 4; i++ {
		c.resolved_locks[i] = C.uint64_t(req.ResolvedLocks[i])
	}
	sc.outLen = 0
	sc.heapOut = nil
	rc := C.tikv_embed_get_sync(
		c,
		stringDataPtr(req.RequestSource), C.size_t(len(req.RequestSource)),
		stringDataPtr(req.ResourceGroupName), C.size_t(len(req.ResourceGroupName)),
		bytesDataPtr(req.Key), C.size_t(len(req.Key)),
		C.uint64_t(req.Version),
		boolToU8(req.NeedCommitTS),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])), C.size_t(syncScratchBufSize),
		&sc.outLen, &sc.heapOut, &sc.meta,
	)
	outLen, heapOut := sc.outLen, sc.heapOut
	sc.heapOut = nil
	sc.outLen = 0
	switch rc {
	case codeOK:
		meta := sc.meta
		var val []byte
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			val, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return true, errors.Errorf("embedded TiKV returned out-of-bounds heap get value length %d", uint64(outLen))
			}
			if val == nil && meta.not_found == 0 {
				val = []byte{}
			}
		} else if meta.not_found == 0 {
			if outLen > 0 {
				src, ok := scratchSlice(sc, outLen)
				if !ok {
					syncBufPool.Put(sc)
					return true, errors.Errorf("embedded TiKV returned out-of-bounds get value length %d", uint64(outLen))
				}
				if cap(resp.ValueBuf) >= len(src) {
					val = resp.ValueBuf[:len(src)]
				} else {
					val = make([]byte, len(src))
				}
				copy(val, src)
			} else {
				val = []byte{}
			}
			syncBufPool.Put(sc)
		} else {
			syncBufPool.Put(sc)
		}
		resp.Value = val
		resp.CommitTS = uint64(meta.commit_ts)
		resp.NotFound = meta.not_found != 0
		resp.TotalRPCWallTimeNs = uint64(meta.total_rpc_wall_time_ns)
		resp.ProcessWallTimeNs = uint64(meta.process_wall_time_ns)
		resp.WaitWallTimeNs = uint64(meta.wait_wall_time_ns)
		resp.GetSnapshotNanos = uint64(meta.get_snapshot_nanos)
		resp.TotalVersions = uint64(meta.total_versions)
		resp.ProcessedVersions = uint64(meta.processed_versions)
		resp.ProcessedVersionsSize = uint64(meta.processed_versions_size)
		return true, nil
	case codeWouldBlock:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return false, nil
	case codeUnavailable:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return true, tikv.ErrLocalStoreUnavailable
	case codeError:
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		return true, errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), msg)
	default:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return true, errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
}

// CallBatchGetSync executes a BatchGet synchronously over the zero-protobuf C ABI.
// When handled is false, the caller falls back to the protobuf local path.
func (s *Store) CallBatchGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	s.logicalInFlight.Add(1)
	defer s.logicalInFlight.Add(-1)
	if !s.hasCap(CapFastSyncRead) || req == nil || !canUseFastContext(reqCtx) {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return nil, true, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return nil, false, nil
	}
	defer s.leaveSync()
	sc := syncBufPool.Get().(*syncCallScratch)
	packedKeys, ok := packBatchGetKeys(req.Keys, sc.keysBuf[:])
	if !ok {
		syncBufPool.Put(sc)
		return nil, false, nil
	}
	reqSrc, rgName, ok := fillFastContext(ctx, reqCtx, &sc.cCtx)
	if !ok {
		syncBufPool.Put(sc)
		return nil, true, errors.WithStack(context.DeadlineExceeded)
	}
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_batch_get_sync(
		&sc.cCtx,
		stringDataPtr(reqSrc), C.size_t(len(reqSrc)),
		stringDataPtr(rgName), C.size_t(len(rgName)),
		bytesDataPtr(packedKeys), C.size_t(len(packedKeys)), C.size_t(len(req.Keys)),
		C.uint64_t(req.Version),
		boolToU8(req.NeedCommitTs),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])), C.size_t(syncScratchBufSize),
		&outLen, &heapOut, &sc.meta,
	)
	switch rc {
	case codeOK:
		meta := sc.meta
		var raw []byte
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			raw, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds heap batch get length %d", uint64(outLen))
			}
		} else {
			src, ok := scratchSlice(sc, outLen)
			if !ok {
				syncBufPool.Put(sc)
				return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds batch get length %d", uint64(outLen))
			}
			raw = make([]byte, len(src))
			copy(raw, src)
			syncBufPool.Put(sc)
		}
		b := &fastBatchGetRespBundle{}
		if err := decodeBatchGetPairs(raw, b); err != nil {
			return nil, true, err
		}
		totalNs := uint64(meta.total_rpc_wall_time_ns)
		procNs := uint64(meta.process_wall_time_ns)
		waitNs := uint64(meta.wait_wall_time_ns)
		b.td.ProcessWallTimeMs = procNs / 1_000_000
		b.td.WaitWallTimeMs = waitNs / 1_000_000
		b.td.KvReadWallTimeMs = totalNs / 1_000_000
		b.td.TotalRpcWallTimeNs = totalNs
		b.tdv2.ProcessWallTimeNs = procNs
		b.tdv2.WaitWallTimeNs = waitNs
		b.tdv2.KvReadWallTimeNs = totalNs
		b.tdv2.TotalRpcWallTimeNs = totalNs
		b.sd.TotalVersions = uint64(meta.total_versions)
		b.sd.ProcessedVersions = uint64(meta.processed_versions)
		b.sd.ProcessedVersionsSize = uint64(meta.processed_versions_size)
		b.sd.GetSnapshotNanos = uint64(meta.get_snapshot_nanos)
		b.ruv2.StorageProcessedKeysBatchGet = uint64(len(req.Keys))
		b.det.TimeDetail = &b.td
		b.det.TimeDetailV2 = &b.tdv2
		b.det.ScanDetailV2 = &b.sd
		b.det.RuV2 = &b.ruv2
		b.resp.ExecDetailsV2 = &b.det
		return &b.resp, true, nil
	case codeWouldBlock:
		syncBufPool.Put(sc)
		return nil, false, nil
	case codeUnavailable:
		syncBufPool.Put(sc)
		return nil, true, tikv.ErrLocalStoreUnavailable
	case codeError:
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), msg)
	default:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
}

// CallPessimisticLockSync executes a single-key or multi-key exclusive
// PessimisticLock synchronously over the zero-protobuf C ABI. When handled is
// false, the caller falls back to the protobuf local path.
func (s *Store) CallPessimisticLockSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.PessimisticLockRequest) (*kvrpcpb.PessimisticLockResponse, bool, error) {
	s.logicalInFlight.Add(1)
	defer s.logicalInFlight.Add(-1)
	if !s.hasCap(CapFastSyncRead) || req == nil || len(req.Mutations) == 0 || req.Force || !canUseFastContext(reqCtx) {
		return nil, false, nil
	}
	if len(req.Mutations) > 1 {
		return s.callPessimisticLockBatchSync(ctx, reqCtx, req)
	}
	mut := req.Mutations[0]
	if mut == nil || mut.Op != kvrpcpb.Op_PessimisticLock {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return nil, true, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return nil, false, nil
	}
	defer s.leaveSync()
	sc := syncBufPool.Get().(*syncCallScratch)
	reqSrc, rgName, ok := fillFastContext(ctx, reqCtx, &sc.cCtx)
	if !ok {
		syncBufPool.Put(sc)
		return nil, true, errors.WithStack(context.DeadlineExceeded)
	}
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_pessimistic_lock_sync(
		&sc.cCtx,
		stringDataPtr(reqSrc), C.size_t(len(reqSrc)),
		stringDataPtr(rgName), C.size_t(len(rgName)),
		bytesDataPtr(mut.Key), C.size_t(len(mut.Key)),
		boolToU8(mut.Assertion == kvrpcpb.Assertion_NotExist),
		bytesDataPtr(req.PrimaryLock), C.size_t(len(req.PrimaryLock)),
		C.uint64_t(req.StartVersion),
		C.uint64_t(req.LockTtl),
		C.uint64_t(req.ForUpdateTs),
		C.int64_t(req.WaitTimeout),
		C.uint64_t(req.MinCommitTs),
		C.int32_t(req.WakeUpMode),
		boolToU8(req.IsFirstLock),
		boolToU8(req.ReturnValues),
		boolToU8(req.CheckExistence),
		boolToU8(req.LockOnlyIfExists),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])), C.size_t(syncScratchBufSize),
		&outLen, &heapOut, &sc.meta,
	)
	switch rc {
	case codeOK:
		meta := sc.meta
		var val []byte
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			val, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds heap pessimistic lock length %d", uint64(outLen))
			}
			if val == nil && (meta.key_result_type == pessResValue || meta.key_result_type == pessResLockedWithConflict) && meta.not_found == 0 {
				val = []byte{}
			}
		} else {
			if outLen > 0 {
				src, ok := scratchSlice(sc, outLen)
				if !ok {
					syncBufPool.Put(sc)
					return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds pessimistic lock length %d", uint64(outLen))
				}
				val = make([]byte, len(src))
				copy(val, src)
			} else if (meta.key_result_type == pessResValue || meta.key_result_type == pessResLockedWithConflict) && meta.not_found == 0 {
				val = []byte{}
			}
			syncBufPool.Put(sc)
		}
		b := &fastPessLockRespBundle{}
		if req.WakeUpMode == kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock {
			switch meta.key_result_type {
			case pessResEmpty:
				b.keyRes.Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
			case pessResValue:
				b.keyRes.Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
				b.keyRes.Existence = meta.key_existence != 0
				b.keyRes.Value = val
			case pessResExistence:
				b.keyRes.Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
				b.keyRes.Existence = meta.key_existence != 0
			case pessResLockedWithConflict:
				b.keyRes.Type = kvrpcpb.PessimisticLockKeyResultType_LockResultLockedWithConflict
				b.keyRes.Existence = meta.key_existence != 0
				b.keyRes.Value = val
				b.keyRes.LockedWithConflictTs = uint64(meta.locked_with_conflict_ts)
			default:
				return nil, true, errors.Errorf("malformed embedded pessimistic lock response: unknown result type %d", meta.key_result_type)
			}
			b.keyResSlice[0] = &b.keyRes
			b.resp.Results = b.keyResSlice[:]
		} else {
			switch meta.key_result_type {
			case pessResEmpty:
			case pessResExistence:
				b.notFounds[0] = meta.key_existence == 0
				b.resp.NotFounds = b.notFounds[:]
			case pessResValue:
				b.vals[0] = val
				b.notFounds[0] = meta.not_found != 0
				b.resp.Values = b.vals[:]
				b.resp.NotFounds = b.notFounds[:]
			default:
				return nil, true, errors.Errorf("malformed embedded pessimistic lock response: unexpected result type %d", meta.key_result_type)
			}
		}
		totalNs := uint64(meta.total_rpc_wall_time_ns)
		b.td.TotalRpcWallTimeNs = totalNs
		b.tdv2.TotalRpcWallTimeNs = totalNs
		b.sd.TotalVersions = uint64(meta.total_versions)
		b.sd.ProcessedVersions = uint64(meta.processed_versions)
		b.sd.ProcessedVersionsSize = uint64(meta.processed_versions_size)
		b.sd.GetSnapshotNanos = uint64(meta.get_snapshot_nanos)
		b.wd.ProcessNanos = uint64(meta.process_wall_time_ns)
		b.det.TimeDetail = &b.td
		b.det.TimeDetailV2 = &b.tdv2
		b.det.ScanDetailV2 = &b.sd
		b.det.WriteDetail = &b.wd
		b.resp.ExecDetailsV2 = &b.det
		return &b.resp, true, nil
	case codeWouldBlock:
		syncBufPool.Put(sc)
		return nil, false, nil
	case codeUnavailable:
		syncBufPool.Put(sc)
		return nil, true, tikv.ErrLocalStoreUnavailable
	case codeError:
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), msg)
	default:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
}

func (s *Store) callPessimisticLockBatchSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.PessimisticLockRequest) (*kvrpcpb.PessimisticLockResponse, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return nil, true, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return nil, false, nil
	}
	defer s.leaveSync()
	sc := syncBufPool.Get().(*syncCallScratch)
	packedKeys, ok := packPessLockMutations(req.Mutations, sc.keysBuf[:])
	if !ok {
		syncBufPool.Put(sc)
		return nil, false, nil
	}
	reqSrc, rgName, ok := fillFastContext(ctx, reqCtx, &sc.cCtx)
	if !ok {
		syncBufPool.Put(sc)
		return nil, true, errors.WithStack(context.DeadlineExceeded)
	}
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_pessimistic_lock_batch_sync(
		&sc.cCtx,
		stringDataPtr(reqSrc), C.size_t(len(reqSrc)),
		stringDataPtr(rgName), C.size_t(len(rgName)),
		bytesDataPtr(packedKeys), C.size_t(len(packedKeys)), C.size_t(len(req.Mutations)),
		bytesDataPtr(req.PrimaryLock), C.size_t(len(req.PrimaryLock)),
		C.uint64_t(req.StartVersion),
		C.uint64_t(req.LockTtl),
		C.uint64_t(req.ForUpdateTs),
		C.int64_t(req.WaitTimeout),
		C.uint64_t(req.MinCommitTs),
		C.int32_t(req.WakeUpMode),
		boolToU8(req.IsFirstLock),
		boolToU8(req.ReturnValues),
		boolToU8(req.CheckExistence),
		boolToU8(req.LockOnlyIfExists),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])), C.size_t(syncScratchBufSize),
		&outLen, &heapOut, &sc.meta,
	)
	switch rc {
	case codeOK:
		meta := sc.meta
		var raw []byte
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			raw, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds heap pessimistic lock batch length %d", uint64(outLen))
			}
		} else {
			src, ok := scratchSlice(sc, outLen)
			if !ok {
				syncBufPool.Put(sc)
				return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds pessimistic lock batch length %d", uint64(outLen))
			}
			raw = make([]byte, len(src))
			copy(raw, src)
			syncBufPool.Put(sc)
		}
		b := &fastPessLockBatchRespBundle{}
		if err := decodePessLockBatch(raw, len(req.Mutations), req.WakeUpMode, b); err != nil {
			return nil, true, err
		}
		totalNs := uint64(meta.total_rpc_wall_time_ns)
		b.td.TotalRpcWallTimeNs = totalNs
		b.tdv2.TotalRpcWallTimeNs = totalNs
		b.sd.TotalVersions = uint64(meta.total_versions)
		b.sd.ProcessedVersions = uint64(meta.processed_versions)
		b.sd.ProcessedVersionsSize = uint64(meta.processed_versions_size)
		b.sd.GetSnapshotNanos = uint64(meta.get_snapshot_nanos)
		b.wd.ProcessNanos = uint64(meta.process_wall_time_ns)
		b.det.TimeDetail = &b.td
		b.det.TimeDetailV2 = &b.tdv2
		b.det.ScanDetailV2 = &b.sd
		b.det.WriteDetail = &b.wd
		b.resp.ExecDetailsV2 = &b.det
		return &b.resp, true, nil
	case codeWouldBlock:
		syncBufPool.Put(sc)
		return nil, false, nil
	case codeUnavailable:
		syncBufPool.Put(sc)
		return nil, true, tikv.ErrLocalStoreUnavailable
	case codeError:
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), msg)
	default:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
}

// CallCopSync executes a single-region unary DAG Coprocessor request (including
// paged requests) synchronously over the zero-outer-protobuf C ABI. When
// handled is false, the caller falls back to the protobuf local path.
func (s *Store) CallCopSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *coprocessor.Request) (*coprocessor.Response, bool, error) {
	s.logicalInFlight.Add(1)
	defer s.logicalInFlight.Add(-1)
	if !canUseFastCopRequestWithCaps(reqCtx, req, s.capabilities) {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return nil, true, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return nil, false, nil
	}
	defer s.leaveSync()
	sc := syncBufPool.Get().(*syncCallScratch)
	packedRanges, ok := packCopRanges(req.Ranges, sc.keysBuf[:])
	if !ok {
		syncBufPool.Put(sc)
		return nil, false, nil
	}
	reqSrc, rgName, ok := fillFastContext(ctx, reqCtx, &sc.cCtx)
	if !ok {
		syncBufPool.Put(sc)
		return nil, true, errors.WithStack(context.DeadlineExceeded)
	}
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_cop_sync(
		&sc.cCtx,
		stringDataPtr(reqSrc), C.size_t(len(reqSrc)),
		stringDataPtr(rgName), C.size_t(len(rgName)),
		C.int64_t(req.Tp),
		bytesDataPtr(req.Data), C.size_t(len(req.Data)),
		bytesDataPtr(packedRanges), C.size_t(len(packedRanges)), C.size_t(len(req.Ranges)),
		C.uint64_t(req.StartTs),
		boolToU8(req.IsCacheEnabled),
		C.uint64_t(req.CacheIfMatchVersion),
		C.uint64_t(req.PagingSize),
		C.uint64_t(req.MaxKeysRead),
		C.uint64_t(req.PagingSizeBytes),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])), C.size_t(syncScratchBufSize),
		&outLen, &heapOut, &sc.meta,
	)
	switch rc {
	case codeOK:
		meta := sc.meta
		var data []byte
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			data, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds heap cop response length %d", uint64(outLen))
			}
		} else {
			if outLen > 0 {
				src, ok := scratchSlice(sc, outLen)
				if !ok {
					syncBufPool.Put(sc)
					return nil, true, errors.Errorf("embedded TiKV returned out-of-bounds cop response length %d", uint64(outLen))
				}
				data = make([]byte, len(src))
				copy(data, src)
			}
			syncBufPool.Put(sc)
		}
		b := &fastCopRespBundle{}
		if err := decodeFastCopPayload(
			data,
			meta.has_cop_range != 0,
			uint32(meta.cop_range_start_len),
			uint32(meta.cop_range_end_len),
			b,
		); err != nil {
			return nil, true, err
		}
		b.resp.IsCacheHit = meta.is_cache_hit != 0
		b.resp.CanBeCached = meta.can_be_cached != 0
		b.resp.CacheLastVersion = uint64(meta.cache_last_version)
		b.resp.LatestBucketsVersion = uint64(meta.latest_buckets_version)
		totalNs := uint64(meta.total_rpc_wall_time_ns)
		procNs := uint64(meta.process_wall_time_ns)
		waitNs := uint64(meta.wait_wall_time_ns)
		kvReadNs := uint64(meta.kv_read_wall_time_ns)
		b.td.ProcessWallTimeMs = procNs / 1_000_000
		b.td.WaitWallTimeMs = waitNs / 1_000_000
		b.td.KvReadWallTimeMs = kvReadNs / 1_000_000
		b.td.TotalRpcWallTimeNs = totalNs
		b.tdv2.ProcessWallTimeNs = procNs
		b.tdv2.WaitWallTimeNs = waitNs
		b.tdv2.KvReadWallTimeNs = kvReadNs
		b.tdv2.TotalRpcWallTimeNs = totalNs
		b.sd.TotalVersions = uint64(meta.total_versions)
		b.sd.ProcessedVersions = uint64(meta.processed_versions)
		b.sd.ProcessedVersionsSize = uint64(meta.processed_versions_size)
		b.sd.GetSnapshotNanos = uint64(meta.get_snapshot_nanos)
		b.det.TimeDetail = &b.td
		b.det.TimeDetailV2 = &b.tdv2
		b.det.ScanDetailV2 = &b.sd
		b.det.RuV2 = &b.ruv2
		b.resp.ExecDetailsV2 = &b.det
		return &b.resp, true, nil
	case codeWouldBlock:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, false, nil
	case codeUnavailable:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, true, tikv.ErrLocalStoreUnavailable
	case codeError:
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), msg)
	default:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return nil, true, errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
}

func prepareDirectPrewriteSubmit(
	ctx context.Context,
	hookTarget any,
	req *tikv.LocalDirectPrewriteReq,
	sc *syncCallScratch,
) error {
	if err := runPrewriteBeforeSubmitHook(ctx, hookTarget); err != nil {
		return err
	}
	maxExecMs, ok := effectiveMaxExecutionDurationMs(ctx, req.MaxExecutionDurationMs)
	if !ok {
		return tikv.WrapLocalPreSubmitError(errors.WithStack(context.DeadlineExceeded))
	}
	sc.cCtx = C.tikv_embed_ctx_t{
		region_id:                 C.uint64_t(req.RegionID),
		epoch_conf_ver:            C.uint64_t(req.EpochConfVer),
		epoch_version:             C.uint64_t(req.EpochVersion),
		peer_id:                   C.uint64_t(req.PeerID),
		peer_store_id:             C.uint64_t(req.PeerStoreID),
		peer_role:                 C.int32_t(req.PeerRole),
		cluster_id:                C.uint64_t(req.ClusterID),
		max_execution_duration_ms: C.uint64_t(maxExecMs),
		override_priority:         C.uint64_t(req.OverridePriority),
		penalty_total_cpu_time_ms: C.double(req.PenaltyTotalCpuTimeMs),
		penalty_write_bytes:       C.double(req.PenaltyWriteBytes),
		priority:                  C.int32_t(req.Priority),
		request_origin:            C.int32_t(req.RequestOrigin),
		sync_log:                  boolToU8(req.SyncLog),
	}
	return nil
}

// CallPrewriteDirectSync executes an optimistic 1PC Prewrite over the
// zero-protobuf C ABI directly from flat stack structs, submitting
// synchronously without blocking the Go OS thread on Raft commit/apply.
func (s *Store) CallPrewriteDirectSync(ctx context.Context, req *tikv.LocalDirectPrewriteReq, resp *tikv.LocalDirectPrewriteResp) (bool, error) {
	return s.callPrewriteDirectSync(ctx, req, req, resp)
}

func (s *Store) callPrewriteDirectSync(ctx context.Context, hookTarget any, req *tikv.LocalDirectPrewriteReq, resp *tikv.LocalDirectPrewriteResp) (bool, error) {
	s.logicalInFlight.Add(1)
	defer s.logicalInFlight.Add(-1)
	if !s.hasCap(CapDirect1PCPrewrite|CapPrewritePhaseCodes) || req == nil || resp == nil || req.MutationsLen <= 0 || req.MutationsLen > len(req.Mutations) || topsqlstate.TopSQLEnabled() {
		return false, nil
	}
	if req.ExpectedPrevCommitTS != 0 && req.MutationsLen != 1 {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return true, tikv.WrapLocalPreSubmitError(errors.WithStack(err))
	}
	if s.stopped.Load() {
		return true, tikv.ErrLocalStoreUnavailable
	}
	if maxCalls := s.maxCalls.Load(); maxCalls > 0 && s.InFlight() >= maxCalls {
		return false, nil
	}
	if !s.tryEnterSync() {
		return false, nil
	}
	sc := syncBufPool.Get().(*syncCallScratch)
	packedMuts, ok := packDirectPrewriteMutations(req.Mutations[:req.MutationsLen], sc.keysBuf[:])
	if !ok {
		syncBufPool.Put(sc)
		s.leaveSync()
		return false, nil
	}
	// Reserve the pending callback slot BEFORE running BeforeSubmit so Go-side
	// concurrency limits can never decline after RC precharge has already run.
	token, ch, ok := s.calls.AddIfBelow(s.maxCalls.Load())
	if !ok {
		syncBufPool.Put(sc)
		s.leaveSync()
		return false, nil
	}
	s.submittingAsync.Add(1)
	if preSubmitErr := prepareDirectPrewriteSubmit(ctx, hookTarget, req, sc); preSubmitErr != nil {
		s.submittingAsync.Add(-1)
		s.calls.NoCallback(token)
		syncBufPool.Put(sc)
		s.leaveSync()
		return true, preSubmitErr
	}
	if s.stopped.Load() {
		s.submittingAsync.Add(-1)
		s.calls.NoCallback(token)
		syncBufPool.Put(sc)
		s.leaveSync()
		return true, tikv.ErrLocalStoreUnavailable
	}
	c := &sc.cCtx
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_prewrite_submit(
		C.uint64_t(token),
		c,
		stringDataPtr(req.RequestSource), C.size_t(len(req.RequestSource)),
		stringDataPtr(req.ResourceGroupName), C.size_t(len(req.ResourceGroupName)),
		bytesDataPtr(packedMuts), C.size_t(len(packedMuts)), C.size_t(req.MutationsLen),
		bytesDataPtr(req.PrimaryLock), C.size_t(len(req.PrimaryLock)),
		C.uint64_t(req.StartVersion),
		C.uint64_t(req.LockTTL),
		C.uint64_t(req.TxnSize),
		C.uint64_t(req.MinCommitTS),
		C.uint64_t(req.MaxCommitTS),
		C.uint64_t(req.ExpectedPrevCommitTS),
		C.int32_t(req.AssertionLevel),
		boolToU8(req.SkipConstraintCheck),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])), C.size_t(syncScratchBufSize),
		&outLen, &heapOut, &sc.meta,
	)
	s.submittingAsync.Add(-1)
	s.leaveSync()

	meta := sc.meta
	switch int(rc) {
	case codePending, codeWouldBlock, codeUnavailable:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		handled, waitPending, err := classifyPrewriteSubmitRC(s.calls, token, int32(rc), 0, "", nil, nil)
		if waitPending {
			return s.waitPendingPrewrite(ctx, token, ch, tikv.ReadTimeoutShort, resp)
		}
		return handled, err
	case codeOK:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		handled, _, err := classifyPrewriteSubmitRC(s.calls, token, int32(rc), uint64(meta.commit_ts), "", nil, func() {
			*resp = tikv.LocalDirectPrewriteResp{
				OnePcCommitTS:         uint64(meta.commit_ts),
				TotalRPCWallTimeNs:    uint64(meta.total_rpc_wall_time_ns),
				ProcessWallTimeNs:     uint64(meta.process_wall_time_ns),
				WaitWallTimeNs:        uint64(meta.wait_wall_time_ns),
				GetSnapshotNanos:      uint64(meta.get_snapshot_nanos),
				TotalVersions:         uint64(meta.total_versions),
				ProcessedVersions:     uint64(meta.processed_versions),
				ProcessedVersionsSize: uint64(meta.processed_versions_size),
			}
		})
		return handled, err
	case codeWriteConflict:
		var (
			raw      []byte
			rawErr   error
			putInDec bool
		)
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			raw, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				rawErr = errors.Errorf("out-of-bounds heap prewrite conflict length %d", uint64(outLen))
			}
		} else {
			putInDec = true
			src, ok := scratchSlice(sc, outLen)
			if !ok {
				rawErr = errors.Errorf("out-of-bounds prewrite conflict length %d", uint64(outLen))
			} else {
				raw = src
			}
		}
		handled, _, err := classifyPrewriteSubmitRC(s.calls, token, int32(rc), 0, "", func() error {
			if rawErr != nil {
				return rawErr
			}
			*resp = tikv.LocalDirectPrewriteResp{
				TotalRPCWallTimeNs:    uint64(meta.total_rpc_wall_time_ns),
				ProcessWallTimeNs:     uint64(meta.process_wall_time_ns),
				WaitWallTimeNs:        uint64(meta.wait_wall_time_ns),
				GetSnapshotNanos:      uint64(meta.get_snapshot_nanos),
				TotalVersions:         uint64(meta.total_versions),
				ProcessedVersions:     uint64(meta.processed_versions),
				ProcessedVersionsSize: uint64(meta.processed_versions_size),
			}
			return decodePrewriteWriteConflictDirect(raw, resp)
		}, nil)
		if putInDec {
			syncBufPool.Put(sc)
		}
		return handled, err
	default:
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		handled, _, err := classifyPrewriteSubmitRC(s.calls, token, int32(rc), 0, msg, nil, nil)
		return handled, err
	}
}

// Call implements tikv.LocalStore. It submits req asynchronously to TiKV and
// waits for the completion callback, ctx cancellation, or timeout (0: no
// timeout), whichever comes first. A call given up on keeps running in TiKV
// until it finishes, as a gRPC request does; its response is dropped.
func (s *Store) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	s.logicalInFlight.Add(1)
	defer s.logicalInFlight.Add(-1)
	if s.stopped.Load() {
		return tikv.ErrLocalStoreUnavailable
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	deadline, hasDeadline, expired := effectiveCallDeadline(ctx, timeout, time.Now())
	if expired {
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	}
	maxCalls := s.maxCalls.Load()
	if maxCalls > 0 && s.InFlight() >= maxCalls {
		return tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterCallCGO() {
		return tikv.ErrLocalStoreUnavailable
	}
	token, ch, ok := s.calls.AddIfBelow(maxCalls)
	if !ok {
		s.leaveSync()
		return tikv.ErrLocalStoreUnavailable
	}
	s.submittingAsync.Add(1)
	if maxCalls > 0 && s.InFlight() > maxCalls {
		s.submittingAsync.Add(-1)
		s.calls.NoCallback(token)
		s.leaveSync()
		return tikv.ErrLocalStoreUnavailable
	}
	if s.stopped.Load() {
		s.submittingAsync.Add(-1)
		s.calls.NoCallback(token)
		s.leaveSync()
		return tikv.ErrLocalStoreUnavailable
	}
	var reqPtr *C.uint8_t
	if len(req) > 0 {
		reqPtr = (*C.uint8_t)(unsafe.Pointer(&req[0]))
	}
	rc := C.tikv_embed_submit(reqPtr, C.size_t(len(req)), C.uint64_t(token))
	s.submittingAsync.Add(-1)
	s.leaveSync()
	switch rc {
	case codePending:
	case codeUnavailable:
		s.calls.NoCallback(token)
		return tikv.ErrLocalStoreUnavailable
	default:
		s.calls.NoCallback(token)
		return errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
	return s.waitPendingCall(ctx, token, ch, deadline, hasDeadline, resp)
}

func (s *Store) waitPendingCall(
	ctx context.Context,
	token uint64,
	ch chan calls.Result,
	deadline time.Time,
	hasDeadline bool,
	resp *tikvpb.BatchCommandsResponse_Response,
) error {
	// Fast path: tikv_embed_submit polls the future once synchronously on the
	// submitting thread, so completions that resolve on first poll are already
	// buffered in ch before tikv_embed_submit returns codePending. Drain ch
	// before timer setup or post-submit deadline check so we skip allocating a
	// time.Timer and never discard an already-completed write response.
	select {
	case r := <-ch:
		calls.Release(ch)
		return unwrapCallResult(r, resp)
	default:
	}
	var timer <-chan time.Time
	if hasDeadline {
		rem := time.Until(deadline)
		if rem <= 0 {
			if !s.calls.Abandon(token) {
				r := <-ch
				calls.Release(ch)
				return unwrapCallResult(r, resp)
			}
			return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
		}
		t := time.NewTimer(rem)
		defer t.Stop()
		timer = t.C
	}
	select {
	case r := <-ch:
		calls.Release(ch)
		return unwrapCallResult(r, resp)
	case <-ctx.Done():
		if !s.calls.Abandon(token) {
			r := <-ch
			calls.Release(ch)
			return unwrapCallResult(r, resp)
		}
		return errors.WithStack(ctx.Err())
	case <-timer:
		if !s.calls.Abandon(token) {
			r := <-ch
			calls.Release(ch)
			return unwrapCallResult(r, resp)
		}
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	case <-s.stopCh:
		if !s.calls.Abandon(token) {
			r := <-ch
			calls.Release(ch)
			return unwrapCallResult(r, resp)
		}
		// The request was already dispatched (`codePending`); do not return
		// ErrLocalStoreUnavailable because a write may already be in Raft.
		return errors.New("embedded TiKV stopped while request in flight")
	}
}

func unwrapCallResult(r calls.Result, resp *tikvpb.BatchCommandsResponse_Response) error {
	if r.Code != codeOK {
		return errors.Errorf("embedded TiKV call failed (code %d): %s", int(r.Code), r.Data)
	}
	// r.Data is Go memory: kvproto decodes some byte fields
	// (sharedbytes.SharedBytes, e.g. coprocessor data) without copying.
	return resp.Unmarshal(r.Data)
}

func (s *Store) waitPendingPrewrite(
	ctx context.Context,
	token uint64,
	ch chan calls.Result,
	waitTimeout time.Duration,
	resp *tikv.LocalDirectPrewriteResp,
) (bool, error) {
	select {
	case r := <-ch:
		calls.Release(ch)
		return unwrapPrewriteResult(r, resp)
	default:
	}
	var timer <-chan time.Time
	if waitTimeout > 0 {
		t := time.NewTimer(waitTimeout)
		defer t.Stop()
		timer = t.C
	}
	select {
	case r := <-ch:
		calls.Release(ch)
		return unwrapPrewriteResult(r, resp)
	case <-timer:
		if !s.calls.Abandon(token) {
			r := <-ch
			calls.Release(ch)
			return unwrapPrewriteResult(r, resp)
		}
		return true, fmt.Errorf("wait embedded TiKV prewrite: %w: %w", context.DeadlineExceeded, tikverr.ErrResultUndetermined)
	case <-ctx.Done():
		if !s.calls.Abandon(token) {
			r := <-ch
			calls.Release(ch)
			return unwrapPrewriteResult(r, resp)
		}
		return true, fmt.Errorf("wait embedded TiKV prewrite canceled: %w: %w", ctx.Err(), tikverr.ErrResultUndetermined)
	case <-s.stopCh:
		if !s.calls.Abandon(token) {
			r := <-ch
			calls.Release(ch)
			return unwrapPrewriteResult(r, resp)
		}
		return true, fmt.Errorf("embedded TiKV stopped while 1PC prewrite in flight: %w", tikverr.ErrResultUndetermined)
	}
}

// HealthFeedback returns the local store's health feedback and how long to
// wait before asking again. It implements tikv.LocalHealthReporter.
func (s *Store) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
	if !s.hasCap(CapHealthFeedback) {
		return nil, 0, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return nil, 0, tikv.ErrLocalStoreUnavailable
	}
	defer s.leaveSync()
	var (
		out      *C.uint8_t
		outLen   C.size_t
		interval C.uint64_t
	)
	rc := C.tikv_embed_health_feedback(&out, &outLen, &interval)
	if out != nil {
		defer C.tikv_embed_free(out, outLen)
	}
	if rc != codeOK {
		return nil, 0, tikv.ErrLocalStoreUnavailable
	}
	fb := &kvrpcpb.HealthFeedback{}
	if out != nil && outLen > 0 {
		data, ok := copyCBytes(out, outLen)
		if !ok {
			return nil, 0, errors.New("embedded TiKV health feedback exceeds maximum slice length")
		}
		if err := fb.Unmarshal(data); err != nil {
			return nil, 0, err
		}
	}
	const maxHealthIntervalMs = uint64(math.MaxInt64 / int64(time.Millisecond))
	if uint64(interval) > maxHealthIntervalMs {
		interval = C.uint64_t(maxHealthIntervalMs)
	}
	return fb, time.Duration(interval) * time.Millisecond, nil
}

// Stop shuts TiKV down. Requests sent afterwards fall back to gRPC.
func (s *Store) Stop(graceful bool, timeout time.Duration) error {
	s.stopped.Store(true)
	if s.stopCh != nil {
		s.stopOnce.Do(func() { close(s.stopCh) })
	}
	var deadline time.Time
	hasDeadline := timeout > 0
	if hasDeadline {
		deadline = time.Now().Add(timeout)
	}
	for s.syncInFlight.Load() > 0 {
		if hasDeadline && !time.Now().Before(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	rem := timeout
	if hasDeadline {
		rem = time.Until(deadline)
		if rem < 0 {
			rem = 0
		}
	}
	rc := C.tikv_embed_stop(C.bool(graceful), C.uint64_t(durationMillis(rem)))
	if rc != codeOK {
		uncleanStop.Store(true)
		return errors.Errorf("stop embedded TiKV: code %d (syncInFlight=%d)", int(rc), s.syncInFlight.Load())
	}
	if inflight := s.syncInFlight.Load(); inflight > 0 {
		uncleanStop.Store(true)
		return errors.Errorf("stop embedded TiKV: %d sync calls still in flight after %s", inflight, timeout)
	}
	// C.tikv_embed_stop returned codeOK, guaranteeing Rust's CALLBACKS_DISABLED
	// fence, active callback drain, and IN_FLIGHT_ASYNC == 0 all completed.
	// Safely reclaim any lost/abandoned callback tokens now.
	if s.calls != nil {
		s.calls.DrainAfterFence()
		activePending.CompareAndSwap(s.calls, nil)
	}
	return nil
}
