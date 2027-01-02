// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `copr.CopClient` (`pkg/store/copr/coprocessor.go`): the node's
//! `kv.Client`, which `kv.Storage.GetClient()` hands every reader. Each send
//! opens a worker-local transport over the node's process authority and
//! sends the already-built request through it.

use std::fmt;
use std::sync::Arc;

use crate::query_transport::{send_request, QueryOperation, QueryTransport};
use tidb_kv::TransportRequest;
use tidb_kv::RequestTypeSupportedChecker;

/// Go `CopNextMaxBackoff`, in milliseconds: a task's backoff budget, shared
/// by its sends, its region-miss rebuilds and its lock resolution.
pub const COP_NEXT_MAX_BACKOFF: u64 = 20_000;

/// Go `backoff.NewBackofferWithVars(ctx, maxSleep, vars)`: nil vars are
/// client-go's `kv.DefaultVars`.
pub fn new_backoffer_with_vars(
    max_sleep: u64,
    vars: Option<Arc<tikv_client::Variables>>,
) -> tikv_client::tikv::Backoffer {
    match vars {
        Some(vars) => tikv_client::tikv::Backoffer::with_variables(Default::default(), max_sleep, vars),
        None => tikv_client::tikv::Backoffer::new(Default::default(), max_sleep),
    }
}

/// Builds one worker-local query transport from process-owned shared handles.
///
/// An implementation may retain the unique process lifecycle owners together
/// with their cloneable request/cache handles, but it must give a session only
/// the handles. In particular, opening a session must not connect another PD
/// client, create a region cache, start a maintenance worker, or start a tonic
/// runtime. The returned transport deliberately has no `Send` bound because
/// the fixed server worker creates and consumes it on one thread.
///
/// The production implementation reads through the node's client-rust store
/// (`NativeCopTransport` over `TikvStore`).
pub trait RealTiKvSessionTransportFactory: Send + Sync {
    /// Worker-local transport type created for one admitted connection.
    type Transport: QueryTransport;

    /// Creates query-local state over the already-running process authority.
    fn open_session_transport(&self) -> Result<Self::Transport, String>;

    /// Go `CopClient.sendBatch` over the factory's store.
    ///
    /// # Errors
    /// Go's `copErrorResponse`; a factory without a TiFlash-capable store
    /// refuses.
    fn send_batch(
        &self,
        _request: &TransportRequest,
    ) -> Result<Box<dyn tidb_kv::Response + Send>, String> {
        Err("batch coprocessor is not supported by this store".to_owned())
    }

    /// Optional zero-protobuf synchronous multi-range local MVCC scan.
    #[allow(clippy::too_many_arguments)]
    fn try_scan_local_fast(
        &self,
        _ranges: &[(&[u8], &[u8])],
        _start_ts: u64,
        _desc: bool,
        _mode: tidb_kv::LocalFastScanMode,
        _max_rows: usize,
        _max_execution_duration_ms: u64,
        _resource_group_name: &str,
        _request_source: &str,
    ) -> Option<tidb_kv::LocalFastScanResult> {
        None
    }

    /// Optional zero-protobuf synchronous local `BatchGet`.
    fn try_batch_get_local_fast(
        &self,
        _keys: &[Vec<u8>],
        _start_ts: u64,
        _max_execution_duration_ms: u64,
        _resource_group_name: &str,
        _request_source: &str,
        _cancel_signal: Option<&std::sync::atomic::AtomicU32>,
    ) -> Option<tidb_kv::LocalFastBatchGetResult> {
        None
    }

    /// Optional zero-protobuf synchronous schema-agnostic single-region secondary-scan + primary-get.
    #[allow(clippy::too_many_arguments)]
    fn try_scan_and_get_local_fast(
        &self,
        _scan_ranges: &[(&[u8], &[u8])],
        _scan_mode: tidb_kv::LocalFastScanMode,
        _lock_check_start: &[u8],
        _lock_check_end: &[u8],
        _start_ts: u64,
        _desc: bool,
        _keep_order: bool,
        _max_rows: usize,
        _max_execution_duration_ms: u64,
        _resource_group_name: &str,
        _request_source: &str,
        _map_entry: &mut dyn FnMut(&[u8], &[u8], &mut Vec<u8>) -> bool,
    ) -> Option<tidb_kv::LocalFastLookupResult> {
        None
    }
}

/// Go `copr.CopClient` over the node's transport factory.
pub struct CopClient<F> {
    factory: Arc<F>,
}

impl<F> CopClient<F> {
    /// The client over an already-running transport factory.
    #[must_use]
    pub fn new(factory: Arc<F>) -> Self {
        Self { factory }
    }
}

impl<F> fmt::Debug for CopClient<F> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("CopClient").finish_non_exhaustive()
    }
}

impl<F> tidb_kv::Client for CopClient<F>
where
    F: RealTiKvSessionTransportFactory + 'static,
    <F::Transport as QueryTransport>::Response: Send + 'static,
{
    fn send(&self, request: &tidb_kv::TransportRequest) -> Box<dyn tidb_kv::Response + Send> {
        // Go `Send` answers every failure as a response (`copErrorResponse`).
        (|| -> Result<Box<dyn tidb_kv::Response + Send>, String> {
        let operation = QueryOperation::for_request_type(request.metadata().request_type).ok_or_else(|| {
            format!(
                "unsupported coprocessor request type {:?}",
                request.metadata().request_type
            )
        })?;
        // Go `CopClient.Send`: `if req.StoreType == kv.TiFlash && req.BatchCop {
        // return c.sendBatch(ctx, req, vars, option) }`.
        if request.metadata().store_type == tidb_kv::StoreType::TiFlash
            && request.metadata().batch_cop
        {
            let bound = request
                .bind(tidb_kv::TransportBinding::new())
                .map_err(|error| format!("{error:?}"))?;
            return self.factory.send_batch(&bound);
        }
        let mut transport = self.factory.open_session_transport()?;
        let response = send_request(&mut transport, request, operation, None, None)
            .map_err(|error| error.to_string())?;
        Ok(Box::new(response))
    })()
        .unwrap_or_else(|error| tidb_kv::CopErrorResponse::boxed(tidb_kv::QueryResponseError::Source(error)))
    }

    fn is_request_type_supported(&self, request_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(request_type, sub_type)
    }

    fn try_scan_local_fast(
        &self,
        ranges: &[(&[u8], &[u8])],
        start_ts: u64,
        desc: bool,
        mode: tidb_kv::LocalFastScanMode,
        max_rows: usize,
        max_execution_duration_ms: u64,
        resource_group_name: &str,
        request_source: &str,
    ) -> Option<tidb_kv::LocalFastScanResult> {
        self.factory.try_scan_local_fast(
            ranges,
            start_ts,
            desc,
            mode,
            max_rows,
            max_execution_duration_ms,
            resource_group_name,
            request_source,
        )
    }

    fn try_batch_get_local_fast(
        &self,
        keys: &[Vec<u8>],
        start_ts: u64,
        max_execution_duration_ms: u64,
        resource_group_name: &str,
        request_source: &str,
        cancel_signal: Option<&std::sync::atomic::AtomicU32>,
    ) -> Option<tidb_kv::LocalFastBatchGetResult> {
        self.factory.try_batch_get_local_fast(
            keys,
            start_ts,
            max_execution_duration_ms,
            resource_group_name,
            request_source,
            cancel_signal,
        )
    }

    fn try_scan_and_get_local_fast(
        &self,
        scan_ranges: &[(&[u8], &[u8])],
        scan_mode: tidb_kv::LocalFastScanMode,
        lock_check_start: &[u8],
        lock_check_end: &[u8],
        start_ts: u64,
        desc: bool,
        keep_order: bool,
        max_rows: usize,
        max_execution_duration_ms: u64,
        resource_group_name: &str,
        request_source: &str,
        map_entry: &mut dyn FnMut(&[u8], &[u8], &mut Vec<u8>) -> bool,
    ) -> Option<tidb_kv::LocalFastLookupResult> {
        self.factory.try_scan_and_get_local_fast(
            scan_ranges,
            scan_mode,
            lock_check_start,
            lock_check_end,
            start_ts,
            desc,
            keep_order,
            max_rows,
            max_execution_duration_ms,
            resource_group_name,
            request_source,
            map_entry,
        )
    }
}

#[cfg(test)]
mod backoffer_tests {
    /// Go `NewBackofferWithVars(ctx, copBuildTaskMaxBackoff, nil)`: nil vars
    /// are `kv.DefaultVars`, whose `BackOffWeight` (2) scales the budget;
    /// a request's vars scale it by their own weight.
    #[test]
    fn nil_vars_are_client_go_default_vars() {
        let bo = super::new_backoffer_with_vars(crate::batch_cop_tasks::COP_BUILD_TASK_MAX_BACKOFF, None);
        assert_eq!(bo.max_sleep_ms(), 10_000);
        let vars = tikv_client::Variables {
            backoff_weight: 3,
            ..Default::default()
        };
        let bo = super::new_backoffer_with_vars(super::COP_NEXT_MAX_BACKOFF, Some(std::sync::Arc::new(vars)));
        assert_eq!(bo.max_sleep_ms(), 60_000);
    }
}
