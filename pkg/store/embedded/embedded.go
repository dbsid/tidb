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

// Package embedded runs CSE TiKV inside the TiDB process.
//
// CSE TiKV is linked as a static library (cse/cmd/tikv-embed) through cgo.
// After Start, requests whose target is the local store are handed to CSE TiKV
// in process:
//   - Fast point reads, single/multi-key pessimistic locks, and single-region
//     non-paged unary DAG coprocessor requests run synchronously on the calling
//     thread via zero-outer-protobuf C ABI calls (CallGetSync, CallBatchGetSync,
//     CallPessimisticLockSync, CallCopSync) or CallWithCmd (tikv_embed_call_sync),
//     subject to a bounded synchronous concurrency cap so OS threads cannot be
//     exhausted.
//   - Write commands (Prewrite, Commit, etc.) and any request that would block
//     on lock waits, lease misses, admission control, or heavy scans fall back
//     to Call (tikv_embed_submit with DefaultSyncWait = 0), which completes via
//     the v2 borrowed-buffer completion callback while the caller waits on a
//     channel. Cancellation (KILL), request timeouts, and context deadlines end
//     the wait as they do for gRPC.
//
// Total in-flight local calls (synchronous + asynchronous) are bounded by
// SetMaxInFlight; requests above the cap fall back to gRPC. Requests for other
// stores keep using gRPC.
package embedded

/*
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

uint32_t tikv_embed_abi_version(void);
int32_t tikv_embed_start(const char *const *argv, int32_t argc);
int32_t tikv_embed_wait_ready(uint64_t timeout_ms);
uint64_t tikv_embed_store_id(void);
typedef void (*tikv_embed_done_fn)(uint64_t token, int32_t code, const uint8_t *resp, size_t resp_len);
void tikv_embed_set_done_v2(tikv_embed_done_fn done);
extern void tidbOneEmbedDone(uint64_t token, int32_t code, uint8_t *resp, size_t resp_len);
static void tidbOneEmbedDoneBridge(uint64_t token, int32_t code, const uint8_t *resp, size_t resp_len) {
	tidbOneEmbedDone(token, code, (uint8_t *)resp, resp_len);
}
static inline void tidbOneEmbedRegisterDone(void) {
	tikv_embed_set_done_v2(tidbOneEmbedDoneBridge);
}
int32_t tikv_embed_submit(const uint8_t *req, size_t req_len, uint64_t token, uint64_t wait_us, uint8_t **resp, size_t *resp_len);
int32_t tikv_embed_call_sync(const uint8_t *req, size_t req_len, uint8_t *out_buf, size_t out_cap, size_t *out_len, uint8_t **heap_out);

typedef struct {
	uint64_t region_id;
	uint64_t epoch_conf_ver;
	uint64_t epoch_version;
	uint64_t peer_id;
	uint64_t peer_store_id;
	int32_t peer_role;
	uint64_t term;
	uint64_t cluster_id;
	uint64_t max_execution_duration_ms;
	uint64_t override_priority;
	uint64_t buckets_version;
	uint64_t task_id;
	uint64_t resolved_locks[4];
	double penalty_total_cpu_time_ms;
	double penalty_write_bytes;
	int32_t priority;
	int32_t isolation_level;
	int32_t api_version;
	int32_t request_origin;
	uint32_t busy_threshold_ms;
	uint8_t not_fill_cache;
	uint8_t sync_log;
	uint8_t record_time_stat;
	uint8_t record_scan_stat;
	uint8_t resolved_locks_len;
} tikv_embed_ctx_t;

typedef struct {
	uint64_t total_rpc_wall_time_ns;
	uint64_t process_wall_time_ns;
	uint64_t wait_wall_time_ns;
	uint64_t kv_read_wall_time_ns;
	uint64_t get_snapshot_nanos;
	uint64_t total_versions;
	uint64_t processed_versions;
	uint64_t processed_versions_size;
	uint64_t commit_ts;
	uint64_t locked_with_conflict_ts;
	uint64_t cache_last_version;
	uint64_t latest_buckets_version;
	uint8_t not_found;
	uint8_t key_result_type;
	uint8_t key_existence;
	uint8_t is_cache_hit;
	uint8_t can_be_cached;
} tikv_embed_sync_meta_t;

int32_t tikv_embed_get_sync(const tikv_embed_ctx_t *ctx,
	const uint8_t *request_source, size_t request_source_len,
	const uint8_t *resource_group_name, size_t resource_group_name_len,
	const uint8_t *key, size_t key_len,
	uint64_t version, uint8_t need_commit_ts,
	uint8_t *out_buf, size_t out_cap, size_t *out_len,
	uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

int32_t tikv_embed_batch_get_sync(const tikv_embed_ctx_t *ctx,
	const uint8_t *request_source, size_t request_source_len,
	const uint8_t *resource_group_name, size_t resource_group_name_len,
	const uint8_t *keys_buf, size_t keys_len, size_t key_count,
	uint64_t version, uint8_t need_commit_ts,
	uint8_t *out_buf, size_t out_cap, size_t *out_len,
	uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

int32_t tikv_embed_pessimistic_lock_sync(const tikv_embed_ctx_t *ctx,
	const uint8_t *request_source, size_t request_source_len,
	const uint8_t *resource_group_name, size_t resource_group_name_len,
	const uint8_t *key, size_t key_len, uint8_t should_not_exist,
	const uint8_t *primary, size_t primary_len,
	uint64_t start_version, uint64_t lock_ttl, uint64_t for_update_ts,
	int64_t wait_timeout, uint64_t min_commit_ts, int32_t wake_up_mode,
	uint8_t is_first_lock, uint8_t return_values, uint8_t check_existence,
	uint8_t lock_only_if_exists,
	uint8_t *out_buf, size_t out_cap, size_t *out_len,
	uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

int32_t tikv_embed_pessimistic_lock_batch_sync(const tikv_embed_ctx_t *ctx,
	const uint8_t *request_source, size_t request_source_len,
	const uint8_t *resource_group_name, size_t resource_group_name_len,
	const uint8_t *keys_buf, size_t keys_len, size_t key_count,
	const uint8_t *primary, size_t primary_len,
	uint64_t start_version, uint64_t lock_ttl, uint64_t for_update_ts,
	int64_t wait_timeout, uint64_t min_commit_ts, int32_t wake_up_mode,
	uint8_t is_first_lock, uint8_t return_values, uint8_t check_existence,
	uint8_t lock_only_if_exists,
	uint8_t *out_buf, size_t out_cap, size_t *out_len,
	uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

int32_t tikv_embed_cop_sync(const tikv_embed_ctx_t *ctx,
	const uint8_t *request_source, size_t request_source_len,
	const uint8_t *resource_group_name, size_t resource_group_name_len,
	int64_t tp, const uint8_t *data, size_t data_len,
	const uint8_t *ranges_buf, size_t ranges_len, size_t range_count,
	uint64_t start_ts, uint8_t is_cache_enabled, uint64_t cache_if_match_version,
	uint64_t paging_size, uint64_t max_keys_read, uint64_t paging_size_bytes,
	uint8_t *out_buf, size_t out_cap, size_t *out_len,
	uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

int32_t tikv_embed_prewrite_submit(uint64_t token, uint64_t wait_us, const tikv_embed_ctx_t *ctx,
	const uint8_t *request_source, size_t request_source_len,
	const uint8_t *resource_group_name, size_t resource_group_name_len,
	const uint8_t *mutations_buf, size_t mutations_len, size_t mutation_count,
	const uint8_t *primary, size_t primary_len,
	uint64_t start_version, uint64_t lock_ttl, uint64_t txn_size,
	uint64_t min_commit_ts, uint64_t max_commit_ts,
	uint64_t expected_prev_commit_ts, int32_t assertion_level,
	uint8_t skip_constraint_check,
	uint8_t *out_buf, size_t out_cap, size_t *out_len,
	uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

int32_t tikv_embed_health_feedback(uint8_t **out, size_t *out_len, uint64_t *interval_ms);
void tikv_embed_free(uint8_t *ptr, size_t len);
int32_t tikv_embed_stop(bool graceful, uint64_t timeout_ms);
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
	"github.com/pingcap/tidb/pkg/store/embedded/calls"
	topsqlstate "github.com/pingcap/tidb/pkg/util/topsql/state"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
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

// Config describes the embedded CSE TiKV. Fields map to tikv-server flags.
type Config struct {
	ConfigFile          string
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

// DefaultMaxInFlight is the default cap on in-flight local calls. Each call
// can hold an OS thread for up to the synchronous wait, so the cap also keeps
// the thread count below Go's limit of 10,000.
const DefaultMaxInFlight = 8192

// DefaultSyncWait is how long an asynchronous local call waits synchronously
// before it continues through the completion callback. Fast point/in-memory
// commands (Get, BatchGet, PessimisticLock) run directly on the calling thread
// via CallWithCmd, so asynchronous calls default to 0 (no Rendezvous/Condvar
// wait or Go OS thread pinning).
const DefaultSyncWait = time.Duration(0)

// defaultPrewriteSyncWaitUs bounds how long tikv_embed_prewrite_submit waits
// synchronously on a Condvar for 1PC Raft commit before detaching to the async
// callback. Default to 0 (non-blocking submit + direct completion callback) so
// Go OS threads/Ps are never pinned in _Psyscall during Raft replication waits,
// avoiding Go scheduler starvation on TSO dispatch and concurrent reads.
const defaultPrewriteSyncWaitUs = 0

func prewriteSyncWaitUs(ctx context.Context) uint64 {
	waitUs := uint64(defaultPrewriteSyncWaitUs)
	if waitUs == 0 {
		return 0
	}
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 0 {
			return 0
		}
		if us := uint64(rem.Microseconds()); us < waitUs {
			waitUs = us
		}
	}
	return waitUs
}

func compiledABIVersion() uint32 { return uint32(C.tikv_embed_abi_version()) }

// durationMillis converts d to milliseconds, clamping negatives to 0 and
// rounding positive sub-millisecond durations up to 1ms so callers do not
// observe an accidental 0ms immediate timeout.
func durationMillis(d time.Duration) uint64 {
	d = clampNonNegativeDuration(d)
	if d == 0 {
		return 0
	}
	ms := d.Milliseconds()
	if ms == 0 {
		return 1
	}
	return uint64(ms)
}

// effectiveSyncWaitUS bounds the synchronous wait by ctx deadline and timeout.
func effectiveSyncWaitUS(ctx context.Context, syncWaitUS int64, timeout time.Duration, now time.Time) (waitUS uint64, deadline time.Time, hasDeadline bool, expired bool) {
	if timeout > 0 {
		deadline = now.Add(timeout)
		hasDeadline = true
	}
	if ctxDeadline, ok := ctx.Deadline(); ok {
		if !hasDeadline || ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
			hasDeadline = true
		}
	}
	if syncWaitUS <= 0 {
		syncWaitUS = 0
	}
	if hasDeadline {
		rem := deadline.Sub(now)
		if rem <= 0 {
			return 0, deadline, true, true
		}
		remUS := rem.Microseconds()
		if remUS < syncWaitUS {
			syncWaitUS = remUS
		}
	}
	return uint64(syncWaitUS), deadline, hasDeadline, false
}

// Store is a handle to the in-process CSE TiKV. It implements tikv.LocalStore
// and tikv.LocalHealthReporter.
type Store struct {
	addr         string
	storeID      uint64
	stopped      atomic.Bool
	stopOnce     sync.Once
	stopCh       chan struct{}
	calls        *calls.Pending
	syncInFlight atomic.Int64
	maxCalls     atomic.Int64
	syncWait     atomic.Int64 // microseconds
}

var _ tikv.LocalStore = (*Store)(nil)
var _ tikv.LocalDirectGetStore = (*Store)(nil)
var _ tikv.LocalDirectPrewriteStore = (*Store)(nil)

// Start launches CSE TiKV and blocks until it serves requests or readyTimeout
// passes. Only one Store can run in a process.
func Start(cfg *Config, readyTimeout time.Duration) (*Store, error) {
	if got := uint32(C.tikv_embed_abi_version()); got != expectedABIVersion {
		return nil, errors.Errorf("embedded TiKV ABI version mismatch: got %d, want %d", got, expectedABIVersion)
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
	C.tidbOneEmbedRegisterDone()
	s := &Store{addr: addr, storeID: uint64(C.tikv_embed_store_id()), calls: pending, stopCh: make(chan struct{})}
	s.maxCalls.Store(DefaultMaxInFlight)
	s.SetSyncWait(DefaultSyncWait)
	return s, nil
}

// SetSyncWait sets how long a local call holds its thread waiting for CSE TiKV
// before it continues through the completion callback.
func (s *Store) SetSyncWait(d time.Duration) {
	s.syncWait.Store(clampNonNegativeDuration(d).Microseconds())
}

// SetMaxInFlight caps in-flight local calls; requests above the cap use
// gRPC. n <= 0 removes the cap.
func (s *Store) SetMaxInFlight(n int64) { s.maxCalls.Store(n) }

// InFlight returns the number of local calls CSE TiKV has not answered yet,
// including active synchronous cgo calls and async calls whose caller stopped
// waiting.
func (s *Store) InFlight() int64 { return s.calls.InFlight() + s.syncInFlight.Load() }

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
		if maxCalls := s.maxCalls.Load(); maxCalls > 0 && s.calls.InFlight()+cur >= maxCalls {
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
		penaltyTotalCpuTimeMs float64
		penaltyWriteBytes     float64
	)
	if rc := c.ResourceControlContext; rc != nil {
		rgName = rc.ResourceGroupName
		overridePriority = rc.OverridePriority
		if p := rc.Penalty; p != nil {
			penaltyTotalCpuTimeMs = p.TotalCpuTimeMs
			penaltyWriteBytes = p.WriteBytes
		}
	}
	var resolvedLocks [4]C.uint64_t
	for i, ts := range c.ResolvedLocks {
		resolvedLocks[i] = C.uint64_t(ts)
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
		penalty_total_cpu_time_ms: C.double(penaltyTotalCpuTimeMs),
		penalty_write_bytes:       C.double(penaltyWriteBytes),
		priority:                  C.int32_t(c.Priority),
		isolation_level:           C.int32_t(c.IsolationLevel),
		api_version:               C.int32_t(c.ApiVersion),
		request_origin:            C.int32_t(c.RequestOrigin),
		busy_threshold_ms:         C.uint32_t(c.BusyThresholdMs),
		not_fill_cache:            boolToU8(c.NotFillCache),
		sync_log:                  boolToU8(c.SyncLog),
		record_time_stat:          boolToU8(c.RecordTimeStat),
		record_scan_stat:          boolToU8(c.RecordScanStat),
		resolved_locks_len:        C.uint8_t(len(c.ResolvedLocks)),
	}
	return c.RequestSource, rgName, true
}

// CallGetSync executes a point Get synchronously over the zero-protobuf C ABI
// directly on the calling OS thread (zero thread hops, single RocksDB lookup).
// When handled is false, the caller falls back to the protobuf local path.
func (s *Store) CallGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	if req == nil || !canUseFastContext(reqCtx) {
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
	if req == nil || resp == nil || topsqlstate.TopSQLEnabled() {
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
	if req == nil || !canUseFastContext(reqCtx) {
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
	if req == nil || len(req.Mutations) == 0 || req.Force || !canUseFastContext(reqCtx) {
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

// CallCopSync executes a single-region non-paged unary DAG Coprocessor request
// synchronously over the zero-outer-protobuf C ABI. When handled is false, the
// caller falls back to the protobuf local path.
func (s *Store) CallCopSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *coprocessor.Request) (*coprocessor.Response, bool, error) {
	if !canUseFastCopRequest(reqCtx, req) {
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
		b.resp.Data = data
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
		b.ruv2.CoprocessorResponseBytes = uint64(len(data))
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

// CallPrewriteDirectSync executes an optimistic 1PC Prewrite over the
// zero-protobuf C ABI directly from flat stack structs, submitting
// synchronously without blocking the Go OS thread on Raft commit/apply.
func (s *Store) CallPrewriteDirectSync(ctx context.Context, req *tikv.LocalDirectPrewriteReq, resp *tikv.LocalDirectPrewriteResp) (bool, error) {
	if req == nil || resp == nil || req.MutationsLen <= 0 || req.MutationsLen > len(req.Mutations) || topsqlstate.TopSQLEnabled() {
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
	maxExecMs, ok := effectiveMaxExecutionDurationMs(ctx, req.MaxExecutionDurationMs)
	if !ok {
		syncBufPool.Put(sc)
		s.leaveSync()
		return true, tikv.WrapLocalPreSubmitError(errors.WithStack(context.DeadlineExceeded))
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
		penalty_total_cpu_time_ms: C.double(req.PenaltyTotalCpuTimeMs),
		penalty_write_bytes:       C.double(req.PenaltyWriteBytes),
		priority:                  C.int32_t(req.Priority),
		request_origin:            C.int32_t(req.RequestOrigin),
		sync_log:                  boolToU8(req.SyncLog),
	}
	token, ch, ok := s.calls.AddIfBelow(s.maxCalls.Load())
	if !ok {
		syncBufPool.Put(sc)
		s.leaveSync()
		return false, nil
	}
	waitUs := prewriteSyncWaitUs(ctx)
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_prewrite_submit(
		C.uint64_t(token),
		C.uint64_t(waitUs),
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
	s.leaveSync()
	switch rc {
	case codePending:
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		// Bound pending wait by ReadTimeoutShort (matching client-go prewrite.go)
		// while `ctx.Done()` enforces any shorter caller deadline. This preserves
		// the 10s post-proposal grace window beyond MaxWriteExecutionTime (20s)
		// and avoids int64 overflow or unbounded waits on large maxExecMs.
		return s.waitPendingPrewrite(ctx, token, ch, tikv.ReadTimeoutShort, resp)
	case codeOK:
		s.calls.NoCallback(token)
		meta := sc.meta
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		if meta.commit_ts == 0 {
			return true, errors.Errorf("embedded TiKV sync prewrite returned zero commit_ts")
		}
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
		return true, nil
	case codeWriteConflict:
		s.calls.NoCallback(token)
		meta := sc.meta
		var raw []byte
		if heapOut != nil {
			syncBufPool.Put(sc)
			var ok bool
			raw, ok = copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return true, errors.Errorf("embedded TiKV returned out-of-bounds heap prewrite conflict length %d", uint64(outLen))
			}
		} else {
			src, ok := scratchSlice(sc, outLen)
			if !ok {
				syncBufPool.Put(sc)
				return true, errors.Errorf("embedded TiKV returned out-of-bounds prewrite conflict length %d", uint64(outLen))
			}
			raw = src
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
		decErr := decodePrewriteWriteConflictDirect(raw, resp)
		if heapOut == nil {
			syncBufPool.Put(sc)
		}
		if decErr != nil {
			return true, decErr
		}
		return true, nil
	case codeWouldBlock:
		s.calls.NoCallback(token)
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return false, nil
	case codeUnavailable:
		s.calls.NoCallback(token)
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return true, tikv.ErrLocalStoreUnavailable
	case codeError:
		s.calls.NoCallback(token)
		msg := syncErrMessage(sc, heapOut, outLen)
		syncBufPool.Put(sc)
		err := errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), msg)
		if waitUs == 0 {
			// With waitUs == 0, synchronous codeError is only returned before
			// any Raft proposal is submitted (e.g., ClusterIDMisMatch).
			return true, tikv.WrapLocalPreSubmitError(err)
		}
		return true, err
	default:
		s.calls.NoCallback(token)
		if heapOut != nil {
			C.tikv_embed_free(heapOut, outLen)
		}
		syncBufPool.Put(sc)
		return true, tikv.WrapLocalPreSubmitError(errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc)))
	}
}

// CallWithCmd executes fast point/in-memory and single-region DAG commands
// (Get, BatchGet, PessimisticLock, Coprocessor) synchronously on the calling OS
// thread without handing off to TiKV's yatp pools or parking the goroutine,
// falling back to Call on contention, lease miss, lock wait, or heavy scans.
// Slower write commands (Prewrite, Commit, etc.) go straight to Call.
func (s *Store) CallWithCmd(ctx context.Context, req []byte, cmdType tikvrpc.CmdType, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	switch cmdType {
	case tikvrpc.CmdGet, tikvrpc.CmdBatchGet, tikvrpc.CmdPessimisticLock, tikvrpc.CmdCop:
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if handled, err := s.callSync(req, resp, cmdType == tikvrpc.CmdCop); handled {
			return err
		}
	}
	return s.Call(ctx, req, resp, timeout)
}

func (s *Store) callSync(req []byte, resp *tikvpb.BatchCommandsResponse_Response, copyOwned bool) (bool, error) {
	if s.stopped.Load() {
		return true, tikv.ErrLocalStoreUnavailable
	}
	if !s.tryEnterSync() {
		return false, nil
	}
	defer s.leaveSync()
	var reqPtr *C.uint8_t
	if len(req) > 0 {
		reqPtr = (*C.uint8_t)(unsafe.Pointer(&req[0]))
	}
	sc := syncBufPool.Get().(*syncCallScratch)
	var (
		outLen  C.size_t
		heapOut *C.uint8_t
	)
	rc := C.tikv_embed_call_sync(
		reqPtr,
		C.size_t(len(req)),
		(*C.uint8_t)(unsafe.Pointer(&sc.buf[0])),
		C.size_t(syncScratchBufSize),
		&outLen,
		&heapOut,
	)
	switch rc {
	case codeOK:
		if heapOut != nil {
			syncBufPool.Put(sc)
			data, ok := copyAndFreeHeapOut(heapOut, outLen)
			if !ok {
				return true, errors.Errorf("embedded TiKV returned out-of-bounds heap response length %d", uint64(outLen))
			}
			return true, resp.Unmarshal(data)
		}
		src, ok := scratchSlice(sc, outLen)
		if !ok {
			syncBufPool.Put(sc)
			return true, errors.Errorf("embedded TiKV returned out-of-bounds response length %d", uint64(outLen))
		}
		if copyOwned {
			// Coprocessor responses decode Data into sharedbytes.SharedBytes
			// without copying, so give Unmarshal an owned slice before returning
			// sc to the pool.
			data := make([]byte, len(src))
			copy(data, src)
			syncBufPool.Put(sc)
			return true, resp.Unmarshal(data)
		}
		// GetResponse, BatchGetResponse, and PessimisticLockResponse do not use
		// sharedbytes.SharedBytes; Unmarshal copies all byte fields out of sc.buf.
		err := resp.Unmarshal(src)
		syncBufPool.Put(sc)
		return true, err
	case codeWouldBlock:
		syncBufPool.Put(sc)
		return false, nil
	case codeUnavailable:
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

// Call implements tikv.LocalStore. It submits req to CSE TiKV and waits for the
// response, ctx or timeout (0: no timeout), whichever comes first; the first
// SetSyncWait of the wait is synchronous. A call given up on keeps running in
// CSE TiKV until it finishes, as a gRPC request does; its response is dropped.
func (s *Store) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	if s.stopped.Load() {
		return tikv.ErrLocalStoreUnavailable
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if timeout < 0 {
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	}
	waitUS, deadline, hasDeadline, expired := effectiveSyncWaitUS(ctx, s.syncWait.Load(), timeout, time.Now())
	if expired {
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	}
	if waitUS > 0 {
		if !s.tryEnterSync() {
			if s.stopped.Load() {
				return tikv.ErrLocalStoreUnavailable
			}
			// Cap synchronous wait to avoid exceeding syncLimit OS threads while
			// still allowing non-blocking async submission.
			waitUS = 0
			if !s.tryEnterCallCGO() {
				return tikv.ErrLocalStoreUnavailable
			}
		}
	} else if !s.tryEnterCallCGO() {
		return tikv.ErrLocalStoreUnavailable
	}
	maxCalls := s.maxCalls.Load()
	if maxCalls > 0 && s.InFlight() >= maxCalls {
		s.leaveSync()
		return tikv.ErrLocalStoreUnavailable
	}
	token, ch, ok := s.calls.AddIfBelow(maxCalls)
	if !ok {
		s.leaveSync()
		return tikv.ErrLocalStoreUnavailable
	}
	if s.stopped.Load() {
		s.calls.NoCallback(token)
		s.leaveSync()
		return tikv.ErrLocalStoreUnavailable
	}
	var reqPtr *C.uint8_t
	if len(req) > 0 {
		reqPtr = (*C.uint8_t)(unsafe.Pointer(&req[0]))
	}
	var (
		out    *C.uint8_t
		outLen C.size_t
	)
	rc := C.tikv_embed_submit(reqPtr, C.size_t(len(req)), C.uint64_t(token), C.uint64_t(waitUS), &out, &outLen)
	s.leaveSync()
	if out != nil {
		defer C.tikv_embed_free(out, outLen)
	}
	switch rc {
	case codePending:
	case codeOK, codeError:
		// Answered within the synchronous wait; no callback follows.
		s.calls.NoCallback(token)
		// Copy into Go memory: kvproto decodes some byte fields
		// (sharedbytes.SharedBytes) without copying.
		data, copyOK := copyCBytes(out, outLen)
		if !copyOK {
			return errors.New("embedded TiKV response exceeds maximum slice length")
		}
		if rc != codeOK {
			return errors.Errorf("embedded TiKV call failed (code %d): %s", int(rc), data)
		}
		return resp.Unmarshal(data)
	case codeUnavailable:
		s.calls.NoCallback(token)
		return tikv.ErrLocalStoreUnavailable
	default:
		s.calls.NoCallback(token)
		return errors.Errorf("embedded TiKV rejected the request (code %d)", int(rc))
	}
	var timer <-chan time.Time
	if hasDeadline {
		rem := time.Until(deadline)
		if rem <= 0 {
			s.calls.Abandon(token)
			return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
		}
		t := time.NewTimer(rem)
		defer t.Stop()
		timer = t.C
	}
	select {
	case r := <-ch:
		calls.Release(ch)
		if r.Code != codeOK {
			return errors.Errorf("embedded TiKV call failed (code %d): %s", int(r.Code), r.Data)
		}
		// r.Data is Go memory: kvproto decodes some byte fields
		// (sharedbytes.SharedBytes, e.g. coprocessor data) without copying.
		return resp.Unmarshal(r.Data)
	case <-ctx.Done():
		s.calls.Abandon(token)
		return errors.WithStack(ctx.Err())
	case <-timer:
		s.calls.Abandon(token)
		return errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV")
	case <-s.stopCh:
		s.calls.Abandon(token)
		// The request was already dispatched (`codePending`); do not return
		// ErrLocalStoreUnavailable because a write may already be in Raft.
		return errors.New("embedded TiKV stopped while request in flight")
	}
}

func (s *Store) waitPendingPrewrite(
	ctx context.Context,
	token uint64,
	ch chan calls.Result,
	waitTimeout time.Duration,
	resp *tikv.LocalDirectPrewriteResp,
) (bool, error) {
	var timer <-chan time.Time
	if waitTimeout > 0 {
		t := time.NewTimer(waitTimeout)
		defer t.Stop()
		timer = t.C
	}
	select {
	case r := <-ch:
		calls.Release(ch)
		switch r.Code {
		case codePrewriteOK:
			if r.Meta[0] == 0 {
				return true, errors.Errorf("embedded TiKV async prewrite returned zero commit_ts")
			}
			*resp = tikv.LocalDirectPrewriteResp{
				OnePcCommitTS:         r.Meta[0],
				TotalRPCWallTimeNs:    r.Meta[1],
				ProcessWallTimeNs:     r.Meta[2],
				WaitWallTimeNs:        r.Meta[3],
				GetSnapshotNanos:      r.Meta[4],
				TotalVersions:         r.Meta[5],
				ProcessedVersions:     r.Meta[6],
				ProcessedVersionsSize: r.Meta[7],
			}
			return true, nil
		case codeWouldBlock:
			// Guaranteed-uncommitted pre-apply Raft/region rejection
			// (`EpochNotMatch`, `NotLeader`, `ServerIsBusy`, etc.): zero MVCC
			// writes can commit on any replica, so safely fall back (`handled = false`)
			// to standard `client-go` retry/backoff without marking
			// `ErrResultUndetermined` (`C-01`).
			return false, nil
		default:
			// Potentially committed post-submission failures (`codeError`,
			// `codeUnavailable`, etc.) MUST NOT fall back or return
			// ErrLocalStoreUnavailable so 2PC marks ErrResultUndetermined (`F-01`).
			return true, errors.Errorf("embedded TiKV async prewrite failed after proposal (code %d): %s", int(r.Code), r.Data)
		}
	case <-timer:
		s.calls.Abandon(token)
		return true, errors.WithMessage(context.DeadlineExceeded, "wait embedded TiKV prewrite")
	case <-ctx.Done():
		s.calls.Abandon(token)
		return true, errors.WithStack(ctx.Err())
	case <-s.stopCh:
		s.calls.Abandon(token)
		return true, errors.New("embedded TiKV stopped while 1PC prewrite in flight")
	}
}

// HealthFeedback returns the local store's health feedback and how long to
// wait before asking again. It implements tikv.LocalHealthReporter.
func (s *Store) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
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

// Stop shuts CSE TiKV down. Requests sent afterwards fall back to gRPC.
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
		return errors.Errorf("stop embedded TiKV: code %d (syncInFlight=%d)", int(rc), s.syncInFlight.Load())
	}
	if inflight := s.syncInFlight.Load(); inflight > 0 {
		return errors.Errorf("stop embedded TiKV: %d sync calls still in flight after %s", inflight, timeout)
	}
	return nil
}
