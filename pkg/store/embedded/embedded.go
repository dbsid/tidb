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
// process: client-go encodes the request once as a protobuf
// BatchCommandsRequest.Request, TiKV executes it on its own thread pools and
// passes the protobuf response to a completion callback. gRPC, HTTP/2
// framing, the batch-commands stream envelope and the loopback socket are not
// involved. Requests for other stores keep using gRPC.
//
// A local call holds its OS thread for at most a short synchronous wait
// (SetSyncWait): most requests finish within it and cost one thread wake-up.
// A longer request (lock wait, large scan) is answered through a completion
// callback while the caller waits on a channel, so cancellation (KILL), the
// request timeout and the context deadline end the wait as they do for gRPC,
// and long requests do not pin threads. In-flight local calls are capped
// (SetMaxInFlight); above the cap requests use gRPC.
package embedded

/*
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

int32_t tikv_embed_start(const char *const *argv, int32_t argc);
int32_t tikv_embed_wait_ready(uint64_t timeout_ms);
uint64_t tikv_embed_store_id(void);
typedef void (*tikv_embed_done_fn)(uint64_t token, int32_t code, uint8_t *resp, size_t resp_len);
void tikv_embed_set_done(tikv_embed_done_fn done);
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
	int32_t priority;
	int32_t isolation_level;
	int32_t api_version;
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

int32_t tikv_embed_health_feedback(uint8_t **out, size_t *out_len, uint64_t *interval_ms);
void tikv_embed_free(uint8_t *ptr, size_t len);
int32_t tikv_embed_stop(bool graceful, uint64_t timeout_ms);

// Implemented in Go (callback.go).
void tidbOneEmbedDone(uint64_t token, int32_t code, uint8_t *resp, size_t resp_len);
*/
import "C"

import (
	"context"
	"encoding/binary"
	"fmt"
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
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

// Result codes of the C ABI, see tikv/cmd/tikv-embed/include/tikv_embed.h.
const (
	codeOK             = 0
	codeUnavailable    = 1
	codeBadRequest     = 2
	codeError          = 3
	codeTimeout        = 4
	codeExited         = 5
	codeAlreadyStarted = 6
	codePending        = 7
	codeWouldBlock     = 8

	pessResEmpty              = 0
	pessResValue              = 1
	pessResExistence          = 2
	pessResLockedWithConflict = 3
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
}

var syncBufPool = sync.Pool{
	New: func() any {
		return new(syncCallScratch)
	},
}

// Config describes the embedded TiKV. Fields map to tikv-server flags.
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

// Store is the in-process TiKV. It implements tikv.LocalStore.
type Store struct {
	addr     string
	storeID  uint64
	stopped  atomic.Bool
	calls    *calls.Pending
	maxCalls atomic.Int64
	syncWait atomic.Int64 // microseconds
}

var _ tikv.LocalStore = (*Store)(nil)

// Start launches TiKV and blocks until it serves requests or readyTimeout
// passes.
func Start(cfg *Config, readyTimeout time.Duration) (*Store, error) {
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
		defer C.free(unsafe.Pointer(argv))
		copy(unsafe.Slice(argv, len(cArgs)), cArgs)
	}
	if rc := C.tikv_embed_start(argv, C.int32_t(len(cArgs))); rc != codeOK {
		return nil, errors.Errorf("start embedded TiKV: code %d", int(rc))
	}
	switch rc := C.tikv_embed_wait_ready(C.uint64_t(readyTimeout.Milliseconds())); rc {
	case codeOK:
	case codeTimeout:
		return nil, errors.Errorf("embedded TiKV is not ready after %s", readyTimeout)
	default:
		return nil, errors.Errorf("embedded TiKV exited during startup: code %d", int(rc))
	}
	addr := cfg.AdvertiseAddr
	if addr == "" {
		addr = cfg.Addr
	}
	C.tikv_embed_set_done(C.tikv_embed_done_fn(C.tidbOneEmbedDone))
	s := &Store{addr: addr, storeID: uint64(C.tikv_embed_store_id()), calls: pending}
	s.maxCalls.Store(DefaultMaxInFlight)
	s.SetSyncWait(DefaultSyncWait)
	return s, nil
}

// SetSyncWait sets how long a local call holds its thread waiting for TiKV
// before it continues through the completion callback.
func (s *Store) SetSyncWait(d time.Duration) { s.syncWait.Store(d.Microseconds()) }

// SetMaxInFlight caps in-flight local calls; requests above the cap use
// gRPC. n <= 0 removes the cap.
func (s *Store) SetMaxInFlight(n int64) { s.maxCalls.Store(n) }

// InFlight returns the number of local calls TiKV has not answered yet,
// including calls whose caller stopped waiting.
func (s *Store) InFlight() int64 { return s.calls.InFlight() }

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

type fastGetRespBundle struct {
	resp kvrpcpb.GetResponse
	det  kvrpcpb.ExecDetailsV2
	td   kvrpcpb.TimeDetail
	tdv2 kvrpcpb.TimeDetailV2
	sd   kvrpcpb.ScanDetailV2
	ruv2 kvrpcpb.RUV2
}

type fastBatchGetRespBundle struct {
	resp  kvrpcpb.BatchGetResponse
	det   kvrpcpb.ExecDetailsV2
	td    kvrpcpb.TimeDetail
	tdv2  kvrpcpb.TimeDetailV2
	sd    kvrpcpb.ScanDetailV2
	ruv2  kvrpcpb.RUV2
	pairs [16]kvrpcpb.KvPair
	ptrs  [16]*kvrpcpb.KvPair
}

type fastPessLockRespBundle struct {
	resp        kvrpcpb.PessimisticLockResponse
	det         kvrpcpb.ExecDetailsV2
	td          kvrpcpb.TimeDetail
	tdv2        kvrpcpb.TimeDetailV2
	sd          kvrpcpb.ScanDetailV2
	wd          kvrpcpb.WriteDetail
	keyRes      kvrpcpb.PessimisticLockKeyResult
	keyResSlice [1]*kvrpcpb.PessimisticLockKeyResult
	vals        [1][]byte
	notFounds   [1]bool
}

type fastPessLockBatchRespBundle struct {
	resp        kvrpcpb.PessimisticLockResponse
	det         kvrpcpb.ExecDetailsV2
	td          kvrpcpb.TimeDetail
	tdv2        kvrpcpb.TimeDetailV2
	sd          kvrpcpb.ScanDetailV2
	wd          kvrpcpb.WriteDetail
	keyRes      [16]kvrpcpb.PessimisticLockKeyResult
	keyResSlice [16]*kvrpcpb.PessimisticLockKeyResult
	vals        [16][]byte
	notFounds   [16]bool
}

type fastCopRespBundle struct {
	resp coprocessor.Response
	det  kvrpcpb.ExecDetailsV2
	td   kvrpcpb.TimeDetail
	tdv2 kvrpcpb.TimeDetailV2
	sd   kvrpcpb.ScanDetailV2
	ruv2 kvrpcpb.RUV2
}

func copyAndFreeHeapOut(heapOut *C.uint8_t, outLen C.size_t) []byte {
	defer C.tikv_embed_free(heapOut, outLen)
	if outLen == 0 {
		return nil
	}
	src := unsafe.Slice((*byte)(unsafe.Pointer(heapOut)), int(outLen))
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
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

func canUseFastContext(c *kvrpcpb.Context) bool {
	if c == nil || c.Peer == nil || c.RegionEpoch == nil {
		return false
	}
	if c.ApiVersion != kvrpcpb.APIVersion_V1 {
		return false
	}
	if c.Keyspace != nil && c.GetKeyspaceId() != ^uint32(0) {
		return false
	}
	if c.ReplicaRead || c.StaleRead || c.IsRetryRequest ||
		c.DiskFullOpt != 0 || c.KeyspaceName != "" ||
		c.TraceContext != nil ||
		len(c.ResourceGroupTag) != 0 ||
		len(c.TraceId) != 0 || c.TraceControlFlags != 0 ||
		c.SourceStmt != nil || c.TxnProtocolVersion != 0 ||
		(c.ResourceControlContext != nil && c.ResourceControlContext.Penalty != nil) ||
		len(c.ResolvedLocks) > 4 || len(c.CommittedLocks) != 0 ||
		c.AppliedIndex != 0 ||
		c.TxnSource != 0 {
		return false
	}
	return true
}

func fillFastContext(c *kvrpcpb.Context, out *C.tikv_embed_ctx_t) (reqSrc, rgName string) {
	var overridePriority uint64
	if rc := c.ResourceControlContext; rc != nil {
		rgName = rc.ResourceGroupName
		overridePriority = rc.OverridePriority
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
		max_execution_duration_ms: C.uint64_t(c.MaxExecutionDurationMs),
		override_priority:         C.uint64_t(overridePriority),
		buckets_version:           C.uint64_t(c.BucketsVersion),
		task_id:                   C.uint64_t(c.TaskId),
		resolved_locks:            resolvedLocks,
		priority:                  C.int32_t(c.Priority),
		isolation_level:           C.int32_t(c.IsolationLevel),
		api_version:               C.int32_t(c.ApiVersion),
		busy_threshold_ms:         C.uint32_t(c.BusyThresholdMs),
		not_fill_cache:            boolToU8(c.NotFillCache),
		sync_log:                  boolToU8(c.SyncLog),
		record_time_stat:          boolToU8(c.RecordTimeStat),
		record_scan_stat:          boolToU8(c.RecordScanStat),
		resolved_locks_len:        C.uint8_t(len(c.ResolvedLocks)),
	}
	return c.RequestSource, rgName
}

// CallGetSync executes a point Get synchronously over the zero-protobuf C ABI.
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
	sc := syncBufPool.Get().(*syncCallScratch)
	reqSrc, rgName := fillFastContext(reqCtx, &sc.cCtx)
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
			val = copyAndFreeHeapOut(heapOut, outLen)
			if val == nil && meta.not_found == 0 {
				val = []byte{}
			}
		} else if meta.not_found == 0 {
			if outLen > 0 {
				val = make([]byte, outLen)
				copy(val, sc.buf[:outLen])
			} else {
				val = []byte{}
			}
			syncBufPool.Put(sc)
		} else {
			syncBufPool.Put(sc)
		}
		b := &fastGetRespBundle{}
		b.resp.Value = val
		b.resp.NotFound = meta.not_found != 0
		b.resp.CommitTs = uint64(meta.commit_ts)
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
		b.ruv2.StorageProcessedKeysGet = 1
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
		var msg string
		if heapOut != nil {
			msg = string(copyAndFreeHeapOut(heapOut, outLen))
		} else {
			msg = string(sc.buf[:outLen])
		}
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
	totalKeyBytes := 0
	for _, k := range req.Keys {
		totalKeyBytes += 4 + len(k)
	}
	sc := syncBufPool.Get().(*syncCallScratch)
	reqSrc, rgName := fillFastContext(reqCtx, &sc.cCtx)
	var packedKeys []byte
	if totalKeyBytes <= len(sc.keysBuf) {
		packedKeys = sc.keysBuf[:totalKeyBytes]
	} else {
		packedKeys = make([]byte, totalKeyBytes)
	}
	off := 0
	for _, k := range req.Keys {
		binary.LittleEndian.PutUint32(packedKeys[off:off+4], uint32(len(k)))
		off += 4
		copy(packedKeys[off:off+len(k)], k)
		off += len(k)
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
		var (
			raw     []byte
			pairCnt int
		)
		if heapOut != nil {
			syncBufPool.Put(sc)
			raw = copyAndFreeHeapOut(heapOut, outLen)
			if len(raw) < 4 {
				return nil, false, nil
			}
			pairCnt = int(binary.LittleEndian.Uint32(raw[:4]))
		} else {
			if outLen < 4 {
				syncBufPool.Put(sc)
				return nil, false, nil
			}
			pairCnt = int(binary.LittleEndian.Uint32(sc.buf[:4]))
			if pairCnt > 0 {
				raw = make([]byte, outLen)
				copy(raw, sc.buf[:outLen])
			}
			syncBufPool.Put(sc)
		}
		b := &fastBatchGetRespBundle{}
		if pairCnt > 0 {
			var (
				pairs []kvrpcpb.KvPair
				ptrs  []*kvrpcpb.KvPair
			)
			if pairCnt <= len(b.pairs) {
				pairs = b.pairs[:pairCnt]
				ptrs = b.ptrs[:pairCnt]
			} else {
				pairs = make([]kvrpcpb.KvPair, pairCnt)
				ptrs = make([]*kvrpcpb.KvPair, pairCnt)
			}
			pos := 4
			for i := 0; i < pairCnt; i++ {
				if pos+16 > len(raw) {
					return nil, false, nil
				}
				kLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
				vLen := int(binary.LittleEndian.Uint32(raw[pos+4 : pos+8]))
				commitTs := binary.LittleEndian.Uint64(raw[pos+8 : pos+16])
				pos += 16
				if pos+kLen+vLen > len(raw) {
					return nil, false, nil
				}
				pairs[i].Key = raw[pos : pos+kLen : pos+kLen]
				pos += kLen
				pairs[i].Value = raw[pos : pos+vLen : pos+vLen]
				pos += vLen
				pairs[i].CommitTs = commitTs
				ptrs[i] = &pairs[i]
			}
			b.resp.Pairs = ptrs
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
		var msg string
		if heapOut != nil {
			msg = string(copyAndFreeHeapOut(heapOut, outLen))
		} else {
			msg = string(sc.buf[:outLen])
		}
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
	if req == nil || len(req.Mutations) == 0 || !canUseFastContext(reqCtx) {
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
	sc := syncBufPool.Get().(*syncCallScratch)
	reqSrc, rgName := fillFastContext(reqCtx, &sc.cCtx)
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
			val = copyAndFreeHeapOut(heapOut, outLen)
			if val == nil && (meta.key_result_type == pessResValue || meta.key_result_type == pessResLockedWithConflict) && meta.not_found == 0 {
				val = []byte{}
			}
		} else {
			if outLen > 0 {
				val = make([]byte, outLen)
				copy(val, sc.buf[:outLen])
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
			}
			b.keyResSlice[0] = &b.keyRes
			b.resp.Results = b.keyResSlice[:]
		} else {
			switch meta.key_result_type {
			case pessResExistence:
				b.notFounds[0] = meta.key_existence == 0
				b.resp.NotFounds = b.notFounds[:]
			case pessResValue:
				b.vals[0] = val
				b.notFounds[0] = meta.not_found != 0
				b.resp.Values = b.vals[:]
				b.resp.NotFounds = b.notFounds[:]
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
		var msg string
		if heapOut != nil {
			msg = string(copyAndFreeHeapOut(heapOut, outLen))
		} else {
			msg = string(sc.buf[:outLen])
		}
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
	totalKeyBytes := 0
	for _, m := range req.Mutations {
		if m == nil || m.Op != kvrpcpb.Op_PessimisticLock {
			return nil, false, nil
		}
		totalKeyBytes += 5 + len(m.Key)
	}
	if err := ctx.Err(); err != nil {
		return nil, true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return nil, true, tikv.ErrLocalStoreUnavailable
	}
	sc := syncBufPool.Get().(*syncCallScratch)
	reqSrc, rgName := fillFastContext(reqCtx, &sc.cCtx)
	var packedKeys []byte
	if totalKeyBytes <= len(sc.keysBuf) {
		packedKeys = sc.keysBuf[:totalKeyBytes]
	} else {
		packedKeys = make([]byte, totalKeyBytes)
	}
	off := 0
	for _, m := range req.Mutations {
		binary.LittleEndian.PutUint32(packedKeys[off:off+4], uint32(len(m.Key)))
		if m.Assertion == kvrpcpb.Assertion_NotExist {
			packedKeys[off+4] = 1
		} else {
			packedKeys[off+4] = 0
		}
		off += 5
		copy(packedKeys[off:off+len(m.Key)], m.Key)
		off += len(m.Key)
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
			raw = copyAndFreeHeapOut(heapOut, outLen)
		} else {
			if outLen < 4 {
				syncBufPool.Put(sc)
				return nil, true, errors.Errorf("malformed embedded pessimistic lock batch response (len=%d)", int(outLen))
			}
			raw = make([]byte, outLen)
			copy(raw, sc.buf[:outLen])
			syncBufPool.Put(sc)
		}
		if len(raw) < 4 {
			return nil, true, errors.Errorf("malformed embedded pessimistic lock batch response (len=%d)", len(raw))
		}
		resCnt := int(binary.LittleEndian.Uint32(raw[:4]))
		b := &fastPessLockBatchRespBundle{}
		if resCnt > 0 {
			if req.WakeUpMode == kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock {
				var (
					items []kvrpcpb.PessimisticLockKeyResult
					ptrs  []*kvrpcpb.PessimisticLockKeyResult
				)
				if resCnt <= len(b.keyRes) {
					items = b.keyRes[:resCnt]
					ptrs = b.keyResSlice[:resCnt]
				} else {
					items = make([]kvrpcpb.PessimisticLockKeyResult, resCnt)
					ptrs = make([]*kvrpcpb.PessimisticLockKeyResult, resCnt)
				}
				pos := 4
				for i := 0; i < resCnt; i++ {
					if pos+14 > len(raw) {
						return nil, true, errors.Errorf("malformed embedded pessimistic lock batch response at item %d", i)
					}
					rtype := raw[pos]
					flags := raw[pos+1]
					vLen := int(binary.LittleEndian.Uint32(raw[pos+2 : pos+6]))
					conflictTs := binary.LittleEndian.Uint64(raw[pos+6 : pos+14])
					pos += 14
					if pos+vLen > len(raw) {
						return nil, true, errors.Errorf("malformed embedded pessimistic lock batch response value at item %d", i)
					}
					var val []byte
					if vLen > 0 {
						val = raw[pos : pos+vLen : pos+vLen]
					} else if (rtype == pessResValue || rtype == pessResLockedWithConflict) && (flags&2) == 0 {
						val = []byte{}
					}
					pos += vLen
					switch rtype {
					case pessResEmpty:
						items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
					case pessResValue:
						items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
						items[i].Existence = (flags & 1) != 0
						items[i].Value = val
					case pessResExistence:
						items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultNormal
						items[i].Existence = (flags & 1) != 0
					case pessResLockedWithConflict:
						items[i].Type = kvrpcpb.PessimisticLockKeyResultType_LockResultLockedWithConflict
						items[i].Existence = (flags & 1) != 0
						items[i].Value = val
						items[i].LockedWithConflictTs = conflictTs
					}
					ptrs[i] = &items[i]
				}
				b.resp.Results = ptrs
			} else {
				var (
					vals      [][]byte
					notFounds []bool
					hasValues bool
					hasNF     bool
				)
				if resCnt <= len(b.vals) {
					vals = b.vals[:resCnt]
					notFounds = b.notFounds[:resCnt]
				} else {
					vals = make([][]byte, resCnt)
					notFounds = make([]bool, resCnt)
				}
				pos := 4
				for i := 0; i < resCnt; i++ {
					if pos+14 > len(raw) {
						return nil, true, errors.Errorf("malformed embedded pessimistic lock batch response at item %d", i)
					}
					rtype := raw[pos]
					flags := raw[pos+1]
					vLen := int(binary.LittleEndian.Uint32(raw[pos+2 : pos+6]))
					pos += 14
					if pos+vLen > len(raw) {
						return nil, true, errors.Errorf("malformed embedded pessimistic lock batch response value at item %d", i)
					}
					var val []byte
					if vLen > 0 {
						val = raw[pos : pos+vLen : pos+vLen]
					} else if rtype == pessResValue && (flags&2) == 0 {
						val = []byte{}
					}
					pos += vLen
					switch rtype {
					case pessResExistence:
						hasNF = true
						notFounds[i] = (flags & 1) == 0
					case pessResValue:
						hasValues = true
						hasNF = true
						vals[i] = val
						notFounds[i] = (flags & 2) != 0
					}
				}
				if hasValues {
					b.resp.Values = vals
				}
				if hasNF {
					b.resp.NotFounds = notFounds
				}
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
		var msg string
		if heapOut != nil {
			msg = string(copyAndFreeHeapOut(heapOut, outLen))
		} else {
			msg = string(sc.buf[:outLen])
		}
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

// CallCopSync executes a single-region unary DAG Coprocessor request
// synchronously over the zero-outer-protobuf C ABI. When handled is false, the
// caller falls back to the protobuf local path.
func (s *Store) CallCopSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *coprocessor.Request) (*coprocessor.Response, bool, error) {
	if req == nil || req.Tp != 103 || len(req.Tasks) != 0 || len(req.VersionedRanges) != 0 || len(req.TableShardInfos) != 0 || req.SchemaVer != 0 || req.IsTraceEnabled || len(req.Ranges) > 512 || !canUseFastContext(reqCtx) {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, errors.WithStack(err)
	}
	if s.stopped.Load() {
		return nil, true, tikv.ErrLocalStoreUnavailable
	}
	totalRangeBytes := 0
	for _, r := range req.Ranges {
		if r == nil {
			return nil, false, nil
		}
		totalRangeBytes += 8 + len(r.Start) + len(r.End)
	}
	sc := syncBufPool.Get().(*syncCallScratch)
	reqSrc, rgName := fillFastContext(reqCtx, &sc.cCtx)
	var packedRanges []byte
	if totalRangeBytes <= len(sc.keysBuf) {
		packedRanges = sc.keysBuf[:totalRangeBytes]
	} else {
		packedRanges = make([]byte, totalRangeBytes)
	}
	off := 0
	for _, r := range req.Ranges {
		binary.LittleEndian.PutUint32(packedRanges[off:off+4], uint32(len(r.Start)))
		binary.LittleEndian.PutUint32(packedRanges[off+4:off+8], uint32(len(r.End)))
		off += 8
		copy(packedRanges[off:off+len(r.Start)], r.Start)
		off += len(r.Start)
		copy(packedRanges[off:off+len(r.End)], r.End)
		off += len(r.End)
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
			data = copyAndFreeHeapOut(heapOut, outLen)
		} else {
			if outLen > 0 {
				data = make([]byte, outLen)
				copy(data, sc.buf[:outLen])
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
		var msg string
		if heapOut != nil {
			msg = string(copyAndFreeHeapOut(heapOut, outLen))
		} else {
			msg = string(sc.buf[:outLen])
		}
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
			data := copyAndFreeHeapOut(heapOut, outLen)
			return true, resp.Unmarshal(data)
		}
		if copyOwned {
			// Coprocessor responses decode Data into sharedbytes.SharedBytes
			// without copying, so give Unmarshal an owned slice before returning
			// sc to the pool.
			data := make([]byte, outLen)
			copy(data, sc.buf[:outLen])
			syncBufPool.Put(sc)
			return true, resp.Unmarshal(data)
		}
		// GetResponse, BatchGetResponse, and PessimisticLockResponse do not use
		// sharedbytes.SharedBytes; Unmarshal copies all byte fields out of sc.buf.
		err := resp.Unmarshal(sc.buf[:outLen])
		syncBufPool.Put(sc)
		return true, err
	case codeWouldBlock:
		syncBufPool.Put(sc)
		return false, nil
	case codeUnavailable:
		syncBufPool.Put(sc)
		return true, tikv.ErrLocalStoreUnavailable
	case codeError:
		var msg string
		if heapOut != nil {
			msg = string(copyAndFreeHeapOut(heapOut, outLen))
		} else {
			msg = string(sc.buf[:outLen])
		}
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

// Call implements tikv.LocalStore. It submits req to TiKV and waits for the
// response, ctx or timeout (0: no timeout), whichever comes first; the first
// SetSyncWait of the wait is synchronous. A call given up on keeps running in
// TiKV until it finishes, as a gRPC request does; its response is dropped.
func (s *Store) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	if s.stopped.Load() {
		return tikv.ErrLocalStoreUnavailable
	}
	if max := s.maxCalls.Load(); max > 0 && s.calls.InFlight() >= max {
		return tikv.ErrLocalStoreUnavailable
	}
	token, ch := s.calls.Add()
	var reqPtr *C.uint8_t
	if len(req) > 0 {
		reqPtr = (*C.uint8_t)(unsafe.Pointer(&req[0]))
	}
	var (
		out    *C.uint8_t
		outLen C.size_t
	)
	rc := C.tikv_embed_submit(reqPtr, C.size_t(len(req)), C.uint64_t(token), C.uint64_t(s.syncWait.Load()), &out, &outLen)
	switch rc {
	case codePending:
	case codeOK, codeError:
		// Answered within the synchronous wait; no callback follows.
		s.calls.NoCallback(token)
		var data []byte
		if out != nil {
			// Copy into Go memory: kvproto decodes some byte fields
			// (sharedbytes.SharedBytes) without copying.
			data = C.GoBytes(unsafe.Pointer(out), C.int(outLen))
			C.tikv_embed_free(out, outLen)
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
	if timeout > 0 {
		t := time.NewTimer(timeout)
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
	}
}

// HealthFeedback returns the local store's health feedback and how long to
// wait before asking again. It implements the optional health feedback
// interface of tikv.LocalStore; the gRPC batch-commands stream delivers the
// same feedback for remote stores.
func (s *Store) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
	if s.stopped.Load() {
		return nil, 0, tikv.ErrLocalStoreUnavailable
	}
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
		if err := fb.Unmarshal(C.GoBytes(unsafe.Pointer(out), C.int(outLen))); err != nil {
			return nil, 0, err
		}
	}
	return fb, time.Duration(interval) * time.Millisecond, nil
}

// Stop shuts TiKV down. Requests sent afterwards fall back to gRPC.
func (s *Store) Stop(graceful bool, timeout time.Duration) error {
	s.stopped.Store(true)
	if rc := C.tikv_embed_stop(C.bool(graceful), C.uint64_t(timeout.Milliseconds())); rc != codeOK {
		return errors.Errorf("stop embedded TiKV: code %d", int(rc))
	}
	return nil
}
