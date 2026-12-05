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

//! Go `pkg/store/driver/txn/snapshot.go`: `tikvSnapshot`, the reads of a
//! transaction at one timestamp, which every reader at that timestamp
//! shares. A reader at another timestamp reads its own snapshot (Go
//! `getSnapshotByTS` -> `GetSnapshotWithTS`), never moves a shared one.

use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use tikv_client::{PdClient, TimestampExt};

use super::call_interceptor::CallSlot;
use super::client::TikvTxn;
use super::SnapshotGetResult;

/// The settings a statement installs on the snapshot (Go `SetOption` on
/// the `KVSnapshot`, which holds them under its `mu`).
#[derive(Default)]
pub(crate) struct SnapshotState {
    /// Go's statement ctx on the reads: the session's current statement
    /// `RUDetails`, taggers and caller ctx, read when a read is made.
    pub(crate) kv_context: Option<tidb_kv::StatementKvContextCell>,
    /// The statement's RPC interceptor (Go `kv.RPCInterceptor`).
    pub(crate) rpc_interceptor: Option<tidb_kv::RpcInterceptorOption>,
    /// Go `kv.CollectRuntimeStats`: a point reader's own stats, collecting
    /// the snapshot's RPCs instead of the transaction's while set.
    pub(crate) reader_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
}

/// Go `tikvSnapshot` over the transaction's union store: the reads of one
/// transaction, cloned by each reader and read through `&self`. A read takes
/// the settings lock only to copy what it needs, as Go's reads take
/// `KVSnapshot.mu`.
pub struct TikvSnapshot<S: PdClient> {
    union: tikv_client::SyncUnionStore<S>,
    /// Go's `ctx` for the transaction's RPCs.
    calls: CallSlot,
    /// The timestamp the snapshot reads at (Go `KVSnapshot.version`).
    read_ts: u64,
    start_ts: u64,
    stats: Arc<tikv_client::SnapshotRuntimeStats>,
    state: Arc<RwLock<SnapshotState>>,
}

impl<S: PdClient> Clone for TikvSnapshot<S> {
    fn clone(&self) -> Self {
        Self {
            union: self.union.clone(),
            calls: self.calls.clone(),
            read_ts: self.read_ts,
            start_ts: self.start_ts,
            stats: Arc::clone(&self.stats),
            state: Arc::clone(&self.state),
        }
    }
}

impl<S: PdClient> TikvSnapshot<S> {
    pub(crate) fn new(
        union: tikv_client::SyncUnionStore<S>,
        calls: CallSlot,
        start_ts: u64,
        stats: Arc<tikv_client::SnapshotRuntimeStats>,
    ) -> Self {
        Self {
            union,
            calls,
            read_ts: start_ts,
            start_ts,
            stats,
            state: Arc::default(),
        }
    }

    /// This transaction's reads at `read_ts` through `snapshot`, a snapshot
    /// at that version under the same MemDB, with the statement settings,
    /// calls and statistics of this one (Go `getSnapshotByTS`'s snapshot,
    /// which the statement's readers at that timestamp share).
    pub(crate) fn at(&self, snapshot: Arc<tikv_client::transaction::KvSnapshot<S>>, read_ts: u64) -> Self {
        Self {
            union: self.union.with_snapshot(snapshot),
            calls: self.calls.clone(),
            read_ts,
            start_ts: self.start_ts,
            stats: Arc::clone(&self.stats),
            state: Arc::clone(&self.state),
        }
    }

    /// The timestamp this snapshot reads at.
    #[must_use]
    pub const fn read_ts(&self) -> u64 {
        self.read_ts
    }

    pub(crate) fn state(&self) -> RwLockWriteGuard<'_, SnapshotState> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn read_state(&self) -> RwLockReadGuard<'_, SnapshotState> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// The start timestamp of the transaction the snapshot belongs to.
    #[must_use]
    pub const fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// Installs a point reader's statistics (`None` returns collection to the
    /// transaction's own) and answers the statistics now active, or `None`
    /// when nothing changed.
    pub(crate) fn set_reader_stats(
        &self,
        stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
    ) -> Option<Arc<tikv_client::SnapshotRuntimeStats>> {
        let mut state = self.state();
        let unchanged = match (&state.reader_stats, &stats) {
            (Some(installed), Some(stats)) => Arc::ptr_eq(installed, stats),
            (None, None) => true,
            _ => false,
        };
        if unchanged {
            return None;
        }
        state.reader_stats = stats;
        Some(state.reader_stats.clone().unwrap_or_else(|| Arc::clone(&self.stats)))
    }

    /// The statistics the native snapshot collects into now.
    fn active_stats(&self) -> Arc<tikv_client::SnapshotRuntimeStats> {
        self.read_state()
            .reader_stats
            .clone()
            .unwrap_or_else(|| Arc::clone(&self.stats))
    }

    /// Physical Get and BatchGet counts reported by the native snapshot.
    pub fn snapshot_point_rpc_counts(&self) -> (u64, u64) {
        let stats = self.active_stats();
        (
            stats.rpc_count(tikv_client::SnapshotRpcCommand::Get),
            stats.rpc_count(tikv_client::SnapshotRpcCommand::BatchGet),
        )
    }

    /// Point-read response details when a point reader collects them.
    pub fn snapshot_point_response_stats(&self) -> tikv_client::PointResponseStats {
        let collecting = self.read_state().reader_stats.is_some();
        let mut stats = self.active_stats().point_response_stats();
        if !collecting {
            stats.invalidate();
        }
        stats
    }

    /// Runs one read of the union store with Go's `ctx`: the calling
    /// thread's span, under which a traced statement's client spans
    /// (`tikvSnapshot.get`, `regionRequest.SendReqCtx`) report.
    fn read<'a, F, T>(
        &'a self,
        operation: impl FnOnce(&'a tikv_client::UnionStore<S>) -> F,
    ) -> tikv_client::Result<T>
    where
        F: std::future::Future<Output = tikv_client::Result<T>> + 'a,
    {
        let span = tidb_tracing::current_span();
        self.union
            .block_on(move |store| tidb_kv::rpc::trace::with_span_ctx(span, operation(store)))
    }

    fn read_point_get<'a, F, T>(
        &'a self,
        operation: impl FnOnce(&'a tikv_client::UnionStore<S>) -> F,
    ) -> tikv_client::Result<T>
    where
        F: std::future::Future<Output = tikv_client::Result<T>> + 'a,
    {
        let span = tidb_tracing::current_span();
        self.union
            .block_on_point_get(move |store| tidb_kv::rpc::trace::with_span_ctx(span, operation(store)))
    }

    /// Prepares one read: Go passes the read the statement ctx (its deadline
    /// and interceptor, its `RUDetails`, `ExecDetails` and tagger, which
    /// `SetOption` installs on the `KVSnapshot`).
    fn prepare_read(&self, call: &tidb_gocontext::Context) {
        let (interceptor, context) = {
            let state = self.read_state();
            (
                state.rpc_interceptor.clone().unwrap_or_default(),
                state.kv_context.as_ref().map(|cell| cell.get()),
            )
        };
        self.calls.set(&tidb_kv::rpc::with_rpc_interceptor(call, interceptor));
        let snapshot = self.union.inner().get_snapshot();
        if let Some(context) = context {
            if let Some(caller) = &context.caller_context {
                snapshot.set_caller_context(caller.clone());
            }
            if let Some(ru_details) = &context.ru_details {
                snapshot.set_ru_details(Arc::clone(ru_details));
            }
            if let Some(exec_details) = &context.exec_details {
                snapshot.set_exec_details(Arc::clone(exec_details));
            }
            if let Some(tagger) = context.resolved_tikv_resource_group_tagger() {
                snapshot.set_resource_group_tagger(Some(tagger));
            }
            if let Some(source_type) = &context.request_source_type {
                snapshot.set_request_source_type(source_type.clone());
            }
            if let Some(name) = &context.resource_group_name {
                snapshot.set_resource_group_name(name.clone());
            }
        }
        snapshot.set_enable_async_batch_get(
            tidb_config::tikvcfg::async_batch_get_enabled(),
        );
    }

    /// Go `tikvSnapshot.Get`: one key at this snapshot's timestamp.
    pub fn get(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        self.prepare_read(call);
        let before = self.snapshot_point_rpc_counts().0;
        let value = self
            .read_point_get(|store| store.get(key.to_vec()))
            .map_err(TikvTxn::<S>::client_read_error)?;
        // The store checks the read against its txn safe point after it
        // returns (client-go `KVSnapshot.Get`'s `CheckVisibility`).
        Ok(SnapshotGetResult {
            start_ts: self.start_ts,
            value,
            rpc_count: self.snapshot_point_rpc_counts().0.saturating_sub(before),
        })
    }

    /// Go `tikvSnapshot.BatchGet` at this snapshot's timestamp.
    pub fn batch_get(
        &self,
        keys: &[Vec<u8>],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        self.prepare_read(call);
        Ok(self
            .read(|store| store.batch_get(keys.iter().cloned()))
            .map_err(TikvTxn::<S>::client_read_error)?
            .into_iter()
            .map(|pair| (Vec::from(pair.0), pair.1))
            .collect())
    }

    /// Go `tikvSnapshot.Iter` drained to `limit`, with cancellation shared
    /// across pages.
    pub fn scan(
        &self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        // Go Scanner bounds each page RPC independently while retaining the
        // caller's cancellation across the scan.
        let scan_call = call.without_deadline();
        self.prepare_read(&scan_call);
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let range = (
            Included(start.to_vec()),
            if end.is_empty() {
                Unbounded
            } else {
                Excluded(end.to_vec())
            },
        );
        let limit = limit.unwrap_or(u32::MAX as usize).min(u32::MAX as usize) as u32;
        Ok(self
            .read(|store| store.scan(range, limit, false))
            .map_err(TikvTxn::<S>::client_read_error)?
            .into_iter()
            .map(|pair| (Vec::from(pair.0), pair.1))
            .collect())
    }
}


/// Go `tikvStore.GetSnapshot(ts)` -> `txn_driver.tikvSnapshot` over client-go's
/// `KVSnapshot`, used for direct MaxTS point reads without opening or rolling
/// back a transaction.
pub struct DirectTikvSnapshot<'a, S: PdClient> {
    store: &'a tidb_kv::driver::tikv_store::TikvStore<S>,
    snapshot: tikv_client::transaction::KvSnapshot<S>,
    start_ts: u64,
    read_timeout_ms: u64,
    stats: Arc<tikv_client::SnapshotRuntimeStats>,
    rpc_interceptor: tidb_kv::RpcInterceptorOption,
    kv_context: Option<tidb_kv::StatementKvContextCell>,
}

impl<'a, S: PdClient> DirectTikvSnapshot<'a, S> {
    /// Opens a store snapshot at `start_ts` carrying the statement's read
    /// options and session resource group.
    pub fn open(
        store: &'a tidb_kv::driver::tikv_store::TikvStore<S>,
        start_ts: u64,
        options: &tidb_kv::SnapshotReadOptions,
        session_resource_group: Option<&str>,
    ) -> Self {
        use std::time::Duration;
        use tikv_client::{ReplicaReadAdjustment, ReplicaReadSelectorOption, ReplicaReadType};
        let snapshot = store
            .store()
            .kv_snapshot(tikv_client::Timestamp::from_version(start_ts));
        let mode = match options.replica_read.raw() {
            1 => ReplicaReadType::Follower,
            2..=4 => ReplicaReadType::Mixed,
            5 => ReplicaReadType::Learner,
            6 => ReplicaReadType::PreferLeader,
            _ => ReplicaReadType::Leader,
        };
        let isolation_level = if options.rc_check_ts {
            tikv_client::proto::kvrpcpb::IsolationLevel::RcCheckTs
        } else if options.weak_consistency {
            tikv_client::proto::kvrpcpb::IsolationLevel::Rc
        } else {
            tikv_client::proto::kvrpcpb::IsolationLevel::Si
        };
        let scope = if options.read_replica_scope.is_empty() {
            "global"
        } else {
            options.read_replica_scope.as_str()
        };
        let match_store_labels = if options.replica_read.is_closest_read() && scope != "global" {
            Some(vec![tikv_client::proto::metapb::StoreLabel {
                key: "zone".into(),
                value: scope.into(),
            }])
        } else {
            None
        };
        let adjuster = if options.adaptive.is_some() || mode != ReplicaReadType::Leader {
            let adaptive = options.adaptive.clone();
            Some(Arc::new(move |count: usize| {
                let Some((avg, threshold, zone)) = &adaptive else {
                    return ReplicaReadAdjustment::new(None, mode);
                };
                let bytes = avg * count as f64;
                let estimate = if !bytes.is_finite() || bytes >= 9_223_372_036_854_775_808.0 {
                    i64::MIN
                } else {
                    bytes as i64
                };
                if estimate >= *threshold {
                    ReplicaReadAdjustment::new(
                        Some(ReplicaReadSelectorOption::MatchLabels(vec![
                            tikv_client::proto::metapb::StoreLabel {
                                key: "zone".into(),
                                value: zone.clone(),
                            },
                        ])),
                        ReplicaReadType::Mixed,
                    )
                } else {
                    ReplicaReadAdjustment::new(None, ReplicaReadType::Leader)
                }
            }) as tikv_client::ReplicaReadAdjuster)
        } else {
            None
        };
        let stats = options
            .runtime_stats
            .as_ref()
            .map(|stats| Arc::clone(&stats.0))
            .unwrap_or_else(|| Arc::new(tikv_client::SnapshotRuntimeStats::new()));
        snapshot.configure_direct_read(
            mode,
            options.is_staleness,
            isolation_level,
            (scope != "global").then_some(scope),
            match_store_labels,
            (options.read_timeout_ms > 0).then(|| Duration::from_millis(options.read_timeout_ms)),
            session_resource_group,
            options.resource_group_name.as_deref().filter(|s| !s.is_empty()),
            Duration::from_nanos(options.busy_threshold_ns.max(0) as u64),
            adjuster,
            Some(Arc::clone(&stats)),
        );
        Self {
            store,
            snapshot,
            start_ts,
            read_timeout_ms: options.read_timeout_ms,
            stats,
            rpc_interceptor: options.rpc_interceptor.clone(),
            kv_context: options.kv_context.clone(),
        }
    }

    /// Reads one key at `start_ts` on the SQL connection thread when available.
    pub fn get(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        use std::time::Duration;
        if call.err().is_some() {
            return Err(TikvTxn::<S>::client_read_error(
                tikv_client::Error::ContextCanceled,
            ));
        }
        let remaining = tidb_kv::rpc::time_until_deadline(call);
        if remaining.is_zero() {
            return Err(TikvTxn::<S>::client_read_error(
                tikv_client::Error::StringError("context deadline exceeded".to_owned()),
            ));
        }
        let read_timeout_override = if remaining != Duration::MAX {
            let base = if self.read_timeout_ms > 0 {
                Duration::from_millis(self.read_timeout_ms)
            } else {
                Duration::from_secs(30)
            };
            Some(base.min(remaining))
        } else {
            None
        };
        let call_interceptor = tidb_kv::rpc::get_rpc_interceptor_from_ctx(call);
        let effective_interceptor = if self.rpc_interceptor.handle().is_some() || call_interceptor.is_some()
        {
            let ctx_with_opt =
                tidb_kv::rpc::with_rpc_interceptor(call, self.rpc_interceptor.clone());
            tidb_kv::rpc::get_rpc_interceptor_from_ctx(&ctx_with_opt)
        } else {
            None
        };
        let kv_ctx = self.kv_context.as_ref().map(|cell| cell.get());
        if kv_ctx.is_some() || read_timeout_override.is_some() || effective_interceptor.is_some() {
            let (caller, ru, exec, tagger, source_type, rg_name) = match kv_ctx {
                Some(context) => (
                    context.caller_context.clone(),
                    context.ru_details.as_ref().map(Arc::clone),
                    context.exec_details.as_ref().map(Arc::clone),
                    context.resolved_tikv_resource_group_tagger(),
                    context.request_source_type.clone(),
                    context.resource_group_name.clone(),
                ),
                None => (None, None, None, None, None, None),
            };
            self.snapshot.apply_direct_kv_context(
                caller,
                ru,
                exec,
                tagger,
                source_type,
                rg_name,
                read_timeout_override,
                effective_interceptor,
            );
        }
        let before = self.stats.rpc_count(tikv_client::SnapshotRpcCommand::Get);
        let fut = self.snapshot.get(key.to_vec());
        let value = if remaining != Duration::MAX {
            self.store
                .block_on_connection_read(async move {
                    tokio::time::timeout(remaining, fut)
                        .await
                        .unwrap_or_else(|_| {
                            Err(tikv_client::Error::StringError(
                                "context deadline exceeded".to_owned(),
                            ))
                        })
                })
                .map_err(TikvTxn::<S>::client_read_error)?
        } else {
            self.store
                .block_on_connection_read(fut)
                .map_err(TikvTxn::<S>::client_read_error)?
        };
        Ok(SnapshotGetResult {
            start_ts: self.start_ts,
            value,
            rpc_count: self
                .stats
                .rpc_count(tikv_client::SnapshotRpcCommand::Get)
                .saturating_sub(before),
        })
    }
}

fn apply_snapshot_read_options_to_kv_snapshot<S: PdClient>(
    snapshot: &tikv_client::transaction::KvSnapshot<S>,
    options: &tidb_kv::SnapshotReadOptions,
) {
    use std::time::Duration;
    use tikv_client::{ReplicaReadAdjustment, ReplicaReadSelectorOption, ReplicaReadType};
    let mode = match options.replica_read.raw() {
        1 => ReplicaReadType::Follower,
        2..=4 => ReplicaReadType::Mixed,
        5 => ReplicaReadType::Learner,
        6 => ReplicaReadType::PreferLeader,
        _ => ReplicaReadType::Leader,
    };
    snapshot.set_replica_read(mode);
    snapshot.set_stale_read(options.is_staleness);
    snapshot.set_isolation_level(if options.rc_check_ts {
        tikv_client::proto::kvrpcpb::IsolationLevel::RcCheckTs
    } else if options.weak_consistency {
        tikv_client::proto::kvrpcpb::IsolationLevel::Rc
    } else {
        tikv_client::proto::kvrpcpb::IsolationLevel::Si
    });
    let scope = if options.read_replica_scope.is_empty() {
        "global"
    } else {
        &options.read_replica_scope
    };
    snapshot.set_read_replica_scope(scope);
    if options.replica_read.is_closest_read() && scope != "global" {
        snapshot.set_match_store_labels(vec![tikv_client::proto::metapb::StoreLabel {
            key: "zone".into(),
            value: scope.into(),
        }]);
    }
    snapshot.set_snapshot_read_timeout(Duration::from_millis(options.read_timeout_ms));
    snapshot.set_snapshot_resource_group_name(options.resource_group_name.clone());
    snapshot.set_load_based_replica_read_threshold(Duration::from_nanos(
        options.busy_threshold_ns.max(0) as u64,
    ));
    let adaptive = options.adaptive.clone();
    snapshot.set_replica_read_adjuster(Arc::new(move |count| {
        let Some((avg, threshold, zone)) = &adaptive else {
            return ReplicaReadAdjustment::new(None, mode);
        };
        let bytes = avg * count as f64;
        let estimate = if !bytes.is_finite() || bytes >= 9_223_372_036_854_775_808.0 {
            i64::MIN
        } else {
            bytes as i64
        };
        if estimate >= *threshold {
            ReplicaReadAdjustment::new(
                Some(ReplicaReadSelectorOption::MatchLabels(vec![
                    tikv_client::proto::metapb::StoreLabel {
                        key: "zone".into(),
                        value: zone.clone(),
                    },
                ])),
                ReplicaReadType::Mixed,
            )
        } else {
            ReplicaReadAdjustment::new(None, ReplicaReadType::Leader)
        }
    }));
}
