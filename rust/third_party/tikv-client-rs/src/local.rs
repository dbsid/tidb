// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! In-process local TiKV store hooks for embedded deployments (`tidb-one`).
//!
//! When TiKV or CSE runs in the same process as TiDB, `tidb-one-server`
//! registers a [`LocalBackend`] via [`register_local_backend`]. Eligible
//! requests targeting the local store then bypass gRPC / HTTP/2 / loopback
//! completely:
//!
//! - Hot-path point `Get`, `BatchGet`, unary DAG `Coprocessor`, uncontended
//!   `PessimisticLock`, and optimistic 1PC `Prewrite` execute through
//!   zero-protobuf fast paths (`try_direct_get_fast`, `try_get_fast`,
//!   `try_batch_get_fast`, `try_cop_fast`, `try_pessimistic_lock_fast`,
//!   `try_direct_prewrite_one_pc`).
//! - Block-cache misses (`kBlockCacheTier`), lock waits, and all other
//!   batchable commands execute asynchronously via [`LocalBackend::call_batch_cmd_bytes`]
//!   so caller Tokio worker threads are never blocked on disk/DFS I/O or lock
//!   waits, and dropping the future cancels cleanly on `KILL QUERY`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;

use crate::proto::{coprocessor, kvrpcpb};
use crate::Result;

/// Result of attempting a synchronous zero-protobuf local fast path.
#[derive(Debug)]
pub enum LocalCallOutcome<T> {
    /// Request was handled completely by the local fast path.
    Handled(T),
    /// Request was not eligible or would block (e.g. cache miss, lock wait,
    /// region/key error); caller must fall back to the async path.
    Fallback,
}

/// Cached local-leader region metadata extracted lock-free from `RegionCache`.
#[derive(Clone, Debug)]
pub struct LocalRegionMeta {
    pub region_id: u64,
    pub epoch_conf_ver: u64,
    pub epoch_version: u64,
    pub peer_id: u64,
    pub peer_store_id: u64,
    pub peer_role: i32,
}

/// Flat zero-protobuf request for direct local point `Get` bypassing
/// `RegionRequestSender` and `kvrpcpb::GetRequest`.
#[derive(Clone, Copy, Debug)]
pub struct LocalDirectGetReq<'a> {
    pub region: &'a LocalRegionMeta,
    pub cluster_id: u64,
    pub key: &'a [u8],
    pub version: u64,
    pub need_commit_ts: bool,
    pub priority: i32,
    pub isolation_level: i32,
    pub api_version: i32,
    pub keyspace_id: u32,
    pub has_keyspace_id: bool,
    pub not_fill_cache: bool,
    pub task_id: u64,
    pub max_execution_duration_ms: u64,
    pub resolved_locks: &'a [u64],
    pub request_source: &'a str,
    pub resource_group_name: &'a str,
}

/// Flat zero-protobuf response from direct local point `Get`.
#[derive(Debug)]
pub struct LocalDirectGetResp {
    pub value: Option<Vec<u8>>,
    pub commit_ts: u64,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// Outcome of [`crate::Tikv::try_direct_local_point_get`], returning both the
/// row bytes and settled RU / storage execution details for SQL observability.
#[derive(Debug, Default)]
pub struct LocalDirectPointGetResult {
    /// Row payload if the key exists (`None` if absent).
    pub value: Option<Vec<u8>>,
    /// Settled resource-control RU for this direct point get.
    pub ru_details: crate::RuDetails,
    /// Wall-clock duration of the direct local KV call.
    pub kv_duration: std::time::Duration,
    /// Storage-reported KV processing time in nanoseconds.
    pub process_wall_time_ns: u64,
    /// Storage-reported KV wait time in nanoseconds.
    pub wait_wall_time_ns: u64,
    /// Storage-reported total MVCC versions inspected.
    pub total_versions: u64,
    /// Storage-reported visible versions processed.
    pub processed_versions: u64,
    /// Storage-reported processed bytes.
    pub processed_versions_size: u64,
}

impl LocalDirectGetResp {
    /// The execution details a `kvrpcpb::GetResponse` would carry.
    pub(crate) fn exec_details(&self) -> kvrpcpb::ExecDetailsV2 {
        kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                total_rpc_wall_time_ns: self.total_rpc_wall_time_ns,
                process_wall_time_ns: self.process_wall_time_ns,
                wait_wall_time_ns: self.wait_wall_time_ns,
                ..Default::default()
            }),
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                get_snapshot_nanos: self.get_snapshot_nanos,
                total_versions: self.total_versions,
                processed_versions: self.processed_versions,
                processed_versions_size: self.processed_versions_size,
                ..Default::default()
            }),
            ..Default::default()
        }
    }
}

/// Flat zero-protobuf request for direct local optimistic 1PC `Prewrite`.
#[derive(Clone, Copy, Debug)]
pub struct LocalDirectPrewriteReq<'a> {
    pub region: &'a LocalRegionMeta,
    pub cluster_id: u64,
    pub mutations: &'a [kvrpcpb::Mutation],
    pub primary_lock: &'a [u8],
    pub start_version: u64,
    pub lock_ttl: u64,
    pub txn_size: u64,
    pub min_commit_ts: u64,
    pub max_commit_ts: u64,
    pub expected_prev_commit_ts: u64,
    pub assertion_level: i32,
    pub skip_constraint_check: bool,
    pub priority: i32,
    pub api_version: i32,
    pub keyspace_id: u32,
    pub has_keyspace_id: bool,
    pub sync_log: bool,
    pub max_execution_duration_ms: u64,
    pub request_source: &'a str,
    pub resource_group_name: &'a str,
}

/// Outcome of a direct local optimistic 1PC `Prewrite`.
#[derive(Debug)]
pub enum LocalDirectPrewriteOutcome {
    Committed {
        one_pc_commit_ts: u64,
    },
    WriteConflict {
        start_ts: u64,
        conflict_ts: u64,
        conflict_commit_ts: u64,
        reason: i32,
        key: Vec<u8>,
        primary: Vec<u8>,
    },
    /// Post-proposal Raft/engine failure. Must be surfaced as an undetermined
    /// error rather than falling back to retry.
    WriteError(String),
    /// Guaranteed-uncommitted pre-proposal rejection (e.g. `NotLeader`,
    /// `EpochNotMatch`, `ServerIsBusy`, lock encountered). Safe to fall back
    /// to standard `TwoPhaseCommitter` prewrite.
    Fallback,
}

pub type LocalBoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// Mode for zero-protobuf direct synchronous multi-range MVCC scan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalScanMode {
    CountOnly,
    KeysOnly,
    KeysAndValues,
    ValuesOnly,
}

/// Zero-protobuf direct synchronous multi-range MVCC scan request.
#[derive(Clone, Copy, Debug)]
pub struct LocalDirectScanReq<'a> {
    pub region: &'a LocalRegionMeta,
    pub cluster_id: u64,
    pub ranges: &'a [(&'a [u8], &'a [u8])],
    pub start_ts: u64,
    pub desc: bool,
    pub mode: LocalScanMode,
    pub max_rows: usize,
    pub priority: i32,
    pub isolation_level: i32,
    pub api_version: i32,
    pub keyspace_id: u32,
    pub has_keyspace_id: bool,
    pub not_fill_cache: bool,
    pub task_id: u64,
    pub max_execution_duration_ms: u64,
    pub request_source: &'a str,
    pub resource_group_name: &'a str,
}

/// Zero-protobuf direct synchronous multi-range MVCC scan response.
#[derive(Debug)]
pub struct LocalDirectScanResp {
    pub count: u64,
    pub keys: Vec<Vec<u8>>,
    pub pairs: Vec<(Vec<u8>, Vec<u8>)>,
    pub flat_buf: Vec<u8>,
    pub flat_spans: Vec<(u32, u32, u32)>,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// Zero-protobuf direct synchronous schema-agnostic single-region secondary-scan + primary-get request.
#[derive(Clone, Copy, Debug)]
pub struct LocalDirectScanAndGetReq<'a> {
    pub region: &'a LocalRegionMeta,
    pub cluster_id: u64,
    pub scan_ranges: &'a [(&'a [u8], &'a [u8])],
    pub scan_mode: LocalScanMode,
    pub lock_check_start: &'a [u8],
    pub lock_check_end: &'a [u8],
    pub region_start: &'a [u8],
    pub region_end: &'a [u8],
    pub start_ts: u64,
    pub desc: bool,
    pub keep_order: bool,
    pub max_rows: usize,
    pub priority: i32,
    pub isolation_level: i32,
    pub api_version: i32,
    pub keyspace_id: u32,
    pub has_keyspace_id: bool,
    pub not_fill_cache: bool,
    pub task_id: u64,
    pub max_execution_duration_ms: u64,
    pub request_source: &'a str,
    pub resource_group_name: &'a str,
}

/// Zero-protobuf direct synchronous schema-agnostic single-region secondary-scan + primary-get response.
#[derive(Debug)]
pub struct LocalDirectScanAndGetResp {
    pub flat_buf: Vec<u8>,
    pub flat_spans: Vec<(u32, u32, u32)>,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// Zero-protobuf direct synchronous `BatchGet` request.
#[derive(Clone, Copy, Debug)]
pub struct LocalDirectBatchGetReq<'a> {
    pub region: &'a LocalRegionMeta,
    pub cluster_id: u64,
    pub keys: &'a [&'a [u8]],
    pub version: u64,
    pub need_commit_ts: bool,
    pub priority: i32,
    pub isolation_level: i32,
    pub api_version: i32,
    pub keyspace_id: u32,
    pub has_keyspace_id: bool,
    pub not_fill_cache: bool,
    pub task_id: u64,
    pub max_execution_duration_ms: u64,
    pub request_source: &'a str,
    pub resource_group_name: &'a str,
}

/// Zero-protobuf direct synchronous `BatchGet` response.
#[derive(Debug)]
pub struct LocalDirectBatchGetResp {
    pub pairs: Vec<(Vec<u8>, Vec<u8>)>,
    pub missed_keys: Vec<Vec<u8>>,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// In-process local KV store backend implemented by `tidb-one-localkv`.
pub trait LocalBackend: Send + Sync + 'static {
    /// Local store ID, or `0` if not ready.
    fn store_id(&self) -> u64;

    /// Local store address (e.g. `"127.0.0.1:24160"`).
    fn store_addr(&self) -> &str;

    /// Whether this embedded local store currently serves requests.
    fn is_ready(&self) -> bool {
        self.store_id() != 0
    }

    /// Only opt in if the backend can determine that attribution is
    /// disabled and independently checks storage metering on dispatch.
    fn may_omit_dynamic_resource_tag(&self) -> bool {
        false
    }

    /// Whether `addr` / `store_id` targets this embedded local store.
    fn is_local(&self, addr: &str, store_id: u64) -> bool {
        let local_id = self.store_id();
        if local_id == 0 || !self.is_ready() {
            return false;
        }
        if store_id != 0 {
            return store_id == local_id;
        }
        !addr.is_empty() && addr == self.store_addr()
    }

    /// Zero-protobuf direct synchronous point `Get` (non-blocking block-cache probe).
    fn try_direct_get_fast(
        &self,
        _req: LocalDirectGetReq<'_>,
    ) -> LocalCallOutcome<Result<LocalDirectGetResp>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf direct synchronous multi-range MVCC scan.
    fn try_direct_scan_fast(
        &self,
        _req: LocalDirectScanReq<'_>,
    ) -> LocalCallOutcome<Result<LocalDirectScanResp>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf direct synchronous schema-agnostic single-region secondary-scan + primary-get.
    fn try_direct_scan_and_get_fast(
        &self,
        _req: LocalDirectScanAndGetReq<'_>,
        _map_entry: &mut dyn FnMut(&[u8], &[u8], &mut Vec<u8>) -> bool,
    ) -> LocalCallOutcome<Result<LocalDirectScanAndGetResp>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf direct synchronous `BatchGet` without protobuf request/response.
    fn try_direct_batch_get_fast(
        &self,
        _req: LocalDirectBatchGetReq<'_>,
    ) -> LocalCallOutcome<Result<LocalDirectBatchGetResp>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf synchronous `Get` from a `kvrpcpb::GetRequest`.
    fn try_get_fast(
        &self,
        _req: &kvrpcpb::GetRequest,
    ) -> LocalCallOutcome<Result<kvrpcpb::GetResponse>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf synchronous `BatchGet` from a `kvrpcpb::BatchGetRequest`.
    fn try_batch_get_fast(
        &self,
        _req: &kvrpcpb::BatchGetRequest,
    ) -> LocalCallOutcome<Result<kvrpcpb::BatchGetResponse>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf synchronous unary DAG `Coprocessor` request.
    fn try_cop_fast(
        &self,
        _req: &coprocessor::Request,
    ) -> LocalCallOutcome<Result<coprocessor::Response>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf synchronous uncontended `PessimisticLock`.
    fn try_pessimistic_lock_fast(
        &self,
        _req: &kvrpcpb::PessimisticLockRequest,
    ) -> LocalCallOutcome<Result<kvrpcpb::PessimisticLockResponse>> {
        LocalCallOutcome::Fallback
    }

    /// Zero-protobuf async optimistic 1PC `Prewrite` (with `expected_prev_commit_ts`).
    fn try_direct_prewrite_one_pc(
        &self,
        _req: LocalDirectPrewriteReq<'_>,
    ) -> LocalBoxFuture<Result<LocalDirectPrewriteOutcome>> {
        Box::pin(async { Ok(LocalDirectPrewriteOutcome::Fallback) })
    }

    /// Generic async local dispatch for an encoded `tikvpb::batch_commands_request::Request`.
    /// Returns `None` if the embedded store is unavailable (caller falls back to gRPC).
    fn call_batch_cmd_bytes(
        &self,
        req_bytes: Vec<u8>,
    ) -> Option<LocalBoxFuture<Result<Vec<u8>>>>;

    /// Returns the store's current health feedback and recommended polling interval.
    fn health_feedback(&self) -> Option<(kvrpcpb::HealthFeedback, Duration)> {
        None
    }
}

/// Retry interval when health feedback is temporarily unavailable or disabled.
const LOCAL_FEEDBACK_RETRY_MS: u64 = 10_000;

fn monotonic_ms() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    let start = START.get_or_init(Instant::now);
    start.elapsed().as_millis().min(u64::MAX as u128) as u64
}

/// Process-wide registered local backend with lock-free health-feedback throttling.
pub struct RegisteredLocalBackend {
    backend: Arc<dyn LocalBackend>,
    next_feedback_at_ms: AtomicU64,
    feedback_inflight: AtomicBool,
}

impl RegisteredLocalBackend {
    fn new(backend: Arc<dyn LocalBackend>) -> Self {
        Self {
            backend,
            next_feedback_at_ms: AtomicU64::new(0),
            feedback_inflight: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn backend(&self) -> &dyn LocalBackend {
        self.backend.as_ref()
    }

    #[inline]
    pub fn store_id(&self) -> u64 {
        self.backend.store_id()
    }

    #[inline]
    pub fn is_local(&self, addr: &str, store_id: u64) -> bool {
        self.backend.is_local(addr, store_id)
    }

    /// Polls `LocalBackend::health_feedback` at most once per returned interval
    /// (or immediately when `force == true`, e.g. on `GetHealthFeedback`) and
    /// passes any fresh feedback to `deliver`.
    pub fn maybe_poll_health_feedback(
        &self,
        force: bool,
        deliver: impl FnOnce(&kvrpcpb::HealthFeedback),
    ) {
        let now_ms = monotonic_ms();
        if !force {
            let next_ms = self.next_feedback_at_ms.load(Ordering::Relaxed);
            if now_ms < next_ms {
                return;
            }
        }
        if self
            .feedback_inflight
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        struct Reset<'a>(&'a AtomicBool);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = Reset(&self.feedback_inflight);
        // A previous poll may have published a fresh deadline between the
        // optimistic check and this successful acquire.
        let now_ms = monotonic_ms();
        if !force && now_ms < self.next_feedback_at_ms.load(Ordering::Relaxed) {
            return;
        }
        match self.backend.health_feedback() {
            Some((fb, interval)) => {
                let step_ms = (interval.as_millis() as u64).clamp(50, 60_000);
                self.next_feedback_at_ms
                    .store(now_ms.saturating_add(step_ms), Ordering::Release);
                deliver(&fb);
            }
            None => {
                self.next_feedback_at_ms
                    .store(now_ms.saturating_add(LOCAL_FEEDBACK_RETRY_MS), Ordering::Release);
            }
        }
    }
}

static ACTIVE_LOCAL_BACKEND: OnceLock<ArcSwapOption<RegisteredLocalBackend>> = OnceLock::new();

fn slot() -> &'static ArcSwapOption<RegisteredLocalBackend> {
    ACTIVE_LOCAL_BACKEND.get_or_init(ArcSwapOption::empty)
}

/// Registers the process-wide embedded local KV backend.
pub fn register_local_backend(backend: Arc<dyn LocalBackend>) {
    slot().store(Some(Arc::new(RegisteredLocalBackend::new(backend))));
}

/// Unregisters the embedded local KV backend (called before embedded store shutdown).
pub fn unregister_local_backend() {
    slot().store(None);
}

/// Clear only this backend. Dropping an older registration must not
/// unregister a replacement installed concurrently.
pub fn unregister_local_backend_if(backend: &Arc<dyn LocalBackend>) {
    slot().rcu(|current| {
        current.as_ref().filter(|r| !Arc::ptr_eq(&r.backend, backend)).cloned()
    });
}

/// Fast lock-free lookup of the active embedded local KV backend.
#[inline]
pub fn active_local_backend() -> Option<Arc<RegisteredLocalBackend>> {
    slot().load_full()
}

/// Fast check whether an embedded local backend is registered and ready.
#[inline]
pub fn has_local_backend() -> bool {
    slot()
        .load()
        .as_deref()
        .is_some_and(|reg| reg.backend().is_ready())
}

/// Execution stats accumulated across direct local read calls (`Scan`,
/// `IndexLookUp`, `BatchGet`) for `ExecDetails` / slow-log / RU reporting.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LocalDirectExecStats {
    pub total_keys: u64,
    pub processed_keys: u64,
    pub processed_keys_size: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_rpc_wall_time_ns: u64,
}

impl LocalDirectExecStats {
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn add(
        &mut self,
        total_rpc_wall_time_ns: u64,
        process_wall_time_ns: u64,
        wait_wall_time_ns: u64,
        get_snapshot_nanos: u64,
        total_versions: u64,
        processed_versions: u64,
        processed_versions_size: u64,
    ) {
        self.total_rpc_wall_time_ns = self
            .total_rpc_wall_time_ns
            .saturating_add(total_rpc_wall_time_ns);
        self.process_wall_time_ns = self
            .process_wall_time_ns
            .saturating_add(process_wall_time_ns);
        self.wait_wall_time_ns = self.wait_wall_time_ns.saturating_add(wait_wall_time_ns);
        self.get_snapshot_nanos = self.get_snapshot_nanos.saturating_add(get_snapshot_nanos);
        self.total_keys = self.total_keys.saturating_add(total_versions);
        self.processed_keys = self.processed_keys.saturating_add(processed_versions);
        self.processed_keys_size = self
            .processed_keys_size
            .saturating_add(processed_versions_size);
    }

    #[inline]
    pub fn add_from_pb(
        &mut self,
        details: Option<&kvrpcpb::ExecDetailsV2>,
        fallback_rpc_wall_time_ns: u64,
    ) {
        let (rpc_ns, proc_ns, wait_ns) = match details.and_then(|d| d.time_detail_v2.as_ref()) {
            Some(t) => (
                if t.total_rpc_wall_time_ns > 0 {
                    t.total_rpc_wall_time_ns
                } else {
                    fallback_rpc_wall_time_ns
                },
                t.process_wall_time_ns,
                t.wait_wall_time_ns,
            ),
            None => (fallback_rpc_wall_time_ns, 0, 0),
        };
        let (snap_ns, total_ver, proc_ver, proc_size) =
            match details.and_then(|d| d.scan_detail_v2.as_ref()) {
                Some(s) => (
                    s.get_snapshot_nanos,
                    s.total_versions,
                    s.processed_versions,
                    s.processed_versions_size,
                ),
                None => (0, 0, 0, 0),
            };
        self.add(
            rpc_ns, proc_ns, wait_ns, snap_ns, total_ver, proc_ver, proc_size,
        );
    }
}
