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

//! The statement's DistSQL context, built from the executor's statement
//! context (Go `session.GetDistSQLCtx`).

use tidb_distsql::remote_scan::PushdownStatementContext;
use tidb_distsql::{DistSQLContext, PagingConfig, SessionContext};

/// Go `DistSQLContext.EnablePaging`: the session's `tidb_enable_paging`.
pub(crate) fn statement_paging(ctx: &crate::StmtContext) -> bool {
    tidb_planner::stmt_ctx::PlannerStmtCtx::optimizer_cost_env(ctx).session.enable_paging
}

/// Go `SessionVars.GetDistSQLCtx()`: what `RequestBuilder.SetFromSessionVars`
/// reads.
pub(crate) fn dist_sql_context(ctx: &crate::StmtContext) -> DistSQLContext {
    let source = ctx.request_source();
    let policy = ctx.coprocessor_read_policy();
    DistSQLContext {
        warning_handler: ctx.cop_warning_sink(),
        in_restricted_sql: source.internal,
        request_source_type: source.source_type.clone(),
        explicit_request_source_type: source.explicit_source_type.clone(),
        session: SessionContext {
            connection_id: tidb_exprctx::Columns::connection_id(ctx).unwrap_or_default(),
            alias: ctx.ddl_session_alias().to_owned(),
        },
        replica_read: ctx.replica_read(),
        tiflash_replica_read: ctx.tiflash_replica_read(),
        weak_consistency: ctx.weak_consistency(),
        rc_check_ts: ctx.rc_check_ts(),
        not_fill_cache: ctx.not_fill_cache(),
        dist_sql_concurrency: ctx.dist_sql_scan_concurrency(),
        priority: get_kv_priority(ctx.statement_priority()),
        paging: PagingConfig {
            enabled: statement_paging(ctx),
            size_bytes: crate::table_reader::paging_size_bytes(ctx),
            ..PagingConfig::source_defaults()
        },
        store_batch_size: ctx.store_batch_size(),
        resource_group_name: ctx.resource_group_name().to_owned(),
        load_based_replica_read_threshold_ns: policy.busy_threshold_ns,
        tikv_client_read_timeout_ms: policy.read_timeout_ms,
        max_execution_time_ms: ctx.max_execution_time_ms(),
        max_keys_read: ctx.keys_read().max(),
        query_cop_store_limiter: ctx.query_cop_store_limiter(),
        runaway_checker: ctx.runaway_checker(),
        original_sql: String::new(),
        enable_chunk_rpc: false,
        task_id: 0,
        allow_batch_task_data_merge: false,
        execute_batch_tasks_serially: false,
    }
}

/// The coprocessor seam of one statement, taken from its context.
#[must_use]
pub fn pushdown_statement_context(ctx: &crate::StmtContext) -> PushdownStatementContext {
    PushdownStatementContext {
        request: dist_sql_context(ctx),
        rpc_interceptor: ctx.rpc_interceptor(),
        kv_context: ctx.statement_kv_context(),
        memory: ctx.statement_memory(),
        cop_lite_worker: ctx.cop_lite_worker(),
        enabled_rate_limit_action: ctx.enabled_rate_limit_action(),
        time_zone: ctx.session_zone(),
        push_down_flags: ctx.push_down_flags(),
        div_precision_increment: ctx.div_precision_increment(),
        keys_read: ctx.keys_read().clone(),
        cop_response_sink: ctx.cop_response_sink(),
        read_replica_scope: ctx.read_replica_scope(),
        is_staleness: ctx.is_staleness(),
        closest_read_threshold: ctx.coprocessor_read_policy().closest_read_threshold,
        mpp_query_info: ctx.mpp_query_info(),
        mpp_server_id: ctx.mpp_server_id(),
        tiflash_compute_dispatch_policy: ctx.tiflash_compute_dispatch_policy().into(),
        allow_tiflash_fallback: ctx.allow_tiflash_fallback(),
        tiflash_fine_grained_shuffle_batch_size: tiflash_fine_grained_shuffle_batch_size(ctx),
    }
}

/// Go `SessionVars.TiFlashFineGrainedShuffleBatchSize`.
pub(crate) fn tiflash_fine_grained_shuffle_batch_size(ctx: &crate::StmtContext) -> u64 {
    match tidb_exprctx::Columns::sysvar(ctx, None, tidb_vardef::tidb_vars::TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE) {
        Some(tidb_datatype::Datum::UInt(size)) => size,
        Some(tidb_datatype::Datum::Int(size)) => u64::try_from(size).unwrap_or_default(),
        _ => tidb_vardef::defaults::DEF_TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE as u64,
    }
}

/// Go `RequestBuilder.getKVPriority`: the AST priority enum projected onto
/// the `mysql.PriorityEnum` the DistSQL context carries. `Delayed` maps to
/// `NoPriority` only later, at the KV boundary, so the DistSQL context keeps
/// the spelling the statement used.
pub const fn get_kv_priority(priority: tidb_ast::StatementPriority) -> tidb_mysql::Priority {
    match priority {
        tidb_ast::StatementPriority::None => tidb_mysql::Priority::None,
        tidb_ast::StatementPriority::Low => tidb_mysql::Priority::Low,
        tidb_ast::StatementPriority::High => tidb_mysql::Priority::High,
        tidb_ast::StatementPriority::Delayed => tidb_mysql::Priority::Delayed,
    }
}


static LOCAL_DIRECT_READ_OVERRIDE: std::sync::atomic::AtomicU8 =
    std::sync::atomic::AtomicU8::new(0);

/// Runtime override for zero-protobuf local direct reads (`None` restores
/// the `TIDB_ONE_LOCAL_DIRECT_READ` environment variable default).
pub fn set_local_direct_read_enabled(enabled: Option<bool>) {
    let flag = match enabled {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    };
    LOCAL_DIRECT_READ_OVERRIDE.store(flag, std::sync::atomic::Ordering::Release);
}

/// Returns whether zero-protobuf local direct reads are enabled.
/// Controlled by `TIDB_ONE_LOCAL_DIRECT_READ` (`1`/`true` by default).
#[inline]
pub fn is_local_direct_read_enabled() -> bool {
    static ENV_ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    match LOCAL_DIRECT_READ_OVERRIDE.load(std::sync::atomic::Ordering::Acquire) {
        1 => false,
        2 => true,
        _ => *ENV_ENABLED.get_or_init(|| {
            std::env::var("TIDB_ONE_LOCAL_DIRECT_READ")
                .map(|v| !matches!(v.trim(), "0" | "false" | "FALSE" | "off" | "OFF"))
                .unwrap_or(true)
        }),
    }
}

/// A pending local result owns its charge until the parent drains the rows
/// or the executor closes. Keep the original size across column swaps.
pub(crate) struct DirectChunk {
    chunk: tidb_chunk::chunk::Chunk,
    cursor: usize,
    tracker: std::sync::Arc<tidb_memory::Tracker>,
    bytes: i64,
}

impl DirectChunk {
    pub(crate) fn new(
        chunk: tidb_chunk::chunk::Chunk,
        tracker: &std::sync::Arc<tidb_memory::Tracker>,
    ) -> Result<Self, tidb_memory::KillStop> {
        let pending = Self {
            bytes: chunk.memory_usage(),
            chunk,
            cursor: 0,
            tracker: tracker.clone(),
        };
        // consume accounts the bytes before delivering a kill signal.
        pending.tracker.consume(pending.bytes)?;
        Ok(pending)
    }

    /// Delivers up to `req.required_rows()` rows into `req` (assumed reset).
    /// Returns `true` once all rows have been drained so the caller can drop `Self`.
    pub(crate) fn deliver_next(&mut self, req: &mut tidb_chunk::chunk::Chunk) -> bool {
        let total = self.chunk.num_rows();
        if self.cursor >= total {
            return true;
        }
        let req_limit = req.required_rows();
        let limit = if req_limit == 0 { total } else { req_limit };
        if self.cursor == 0 && total <= limit {
            self.cursor = total;
            req.swap_columns(&mut self.chunk);
            tidb_kv::storage::note_storage_op(|ops| ops.cop_rows += total as u64);
            return true;
        }
        let end = (self.cursor + limit).min(total);
        let take = end - self.cursor;
        if self.chunk.num_cols() == 0 {
            req.set_num_virtual_rows(take);
        } else if self.chunk.sel().is_none() {
            req.append_range_from(&self.chunk, self.cursor, end);
        } else {
            for row_idx in self.cursor..end {
                req.append_row(self.chunk.get_row(row_idx));
            }
        }
        self.cursor = end;
        tidb_kv::storage::note_storage_op(|ops| ops.cop_rows += take as u64);
        self.cursor >= total
    }

    #[cfg(test)]
    pub(crate) fn deliver(mut self, req: &mut tidb_chunk::chunk::Chunk) {
        let _ = self.deliver_next(req);
    }
}

impl Drop for DirectChunk {
    fn drop(&mut self) {
        self.tracker.release(self.bytes);
    }
}

/// Whether the statement context permits zero-protobuf synchronous local scan/batch-get.
pub(crate) fn direct_local_read_eligible(ctx: &crate::StmtContext) -> bool {
    is_local_direct_read_enabled()
        && !ctx.in_explain_analyze_stmt()
        && !ctx.session_sql_mode().has_pad_char_to_full_length_mode()
        && !ctx.is_staleness()
        && ctx.replica_read() == crate::ReplicaReadType::Leader
        && !ctx.weak_consistency()
        && !ctx.rc_check_ts()
        && !ctx.not_fill_cache()
        && ctx.rpc_interceptor().handle().is_none_or(|i| i.is_passthrough())
        && ctx.keys_read().max() == 0
        && ctx.runaway_checker().is_none()
        && ctx
            .statement_memory()
            .sql_killer()
            .signal
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
}

/// Forwards execution/scan stats from a direct local read into the statement's
/// `CopResponseSink` so slow logs, `StmtCtx.ExecDetails`, and RU accounting
/// reflect the scanned keys and processing time.
pub(crate) fn record_direct_local_cop_stats(
    ctx: &crate::StmtContext,
    cop_plan_ids: std::sync::Arc<[isize]>,
    root_plan_id: isize,
    row_len: usize,
    stats: &tidb_kv::LocalFastExecStats,
) {
    let Some(sink) = ctx.cop_response_sink() else {
        return;
    };
    let fetch_duration = std::time::Duration::from_nanos(stats.total_rpc_wall_time_ns);
    let metadata = tidb_distsql::SelectResultMetadata {
        label: "dag",
        sql_type: None,
        store_type: tidb_kv::StoreType::TiKv,
        row_len,
        mem_tracker_bound: true,
        paging: false,
        dist_sql_concurrency: 1,
        cop_plan_ids,
        root_plan_id: Some(root_plan_id),
    };
    let sample = tidb_kv::ResponseRuntimeStats {
        callee_address: "local".to_owned(),
        scan_detail: Some(tikv_client::util::ScanDetail {
            total_keys: stats.total_versions.min(i64::MAX as u64) as i64,
            processed_keys: stats.processed_versions.min(i64::MAX as u64) as i64,
            processed_keys_size: stats.processed_versions_size.min(i64::MAX as u64) as i64,
            ..tikv_client::util::ScanDetail::default()
        }),
        time_detail: tikv_client::util::TimeDetail {
            process_time: std::time::Duration::from_nanos(stats.process_wall_time_ns),
            wait_time: std::time::Duration::from_nanos(stats.wait_wall_time_ns),
            total_rpc_wall_time: fetch_duration,
            ..tikv_client::util::TimeDetail::default()
        },
        resp_time: fetch_duration,
        ..tidb_kv::ResponseRuntimeStats::default()
    };
    sink.record_cop_response(0, &metadata, &sample, fetch_duration, &[]);
}

pub(crate) fn is_direct_chunk_field_type_supported(ft: &tidb_datatype::FieldType) -> bool {
    use tidb_datatype::FieldTypeCode;
    match ft.code() {
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong
        | FieldTypeCode::Int24
        | FieldTypeCode::Year
        | FieldTypeCode::Float
        | FieldTypeCode::Double
        | FieldTypeCode::VarString
        | FieldTypeCode::Varchar
        | FieldTypeCode::String
        | FieldTypeCode::Blob
        | FieldTypeCode::TinyBlob
        | FieldTypeCode::MediumBlob
        | FieldTypeCode::LongBlob
        | FieldTypeCode::NewDecimal
        | FieldTypeCode::Date
        | FieldTypeCode::Datetime
        | FieldTypeCode::Timestamp
        | FieldTypeCode::Duration
        | FieldTypeCode::Enum
        | FieldTypeCode::Set
        | FieldTypeCode::VectorFloat32 => true,
        FieldTypeCode::Bit => {
            let flen = ft.flen();
            (1..=64).contains(&flen)
        }
        _ => false,
    }
}

/// Builds a [`crate::point_get::PointOutput`] mapping each output schema column of a
/// plain non-virtual IntHandle table scan directly to stored table offsets.
pub(crate) fn direct_table_output(
    table: &tidb_table::tables::TableCommon,
    schema_cols: &[tidb_expr::expression::Column],
) -> Option<crate::point_get::PointOutput> {
    if schema_cols.is_empty() {
        return None;
    }
    let stored_cols = table.columns();
    let mut output_cols = Vec::with_capacity(schema_cols.len());
    for col in schema_cols {
        if col.id == tidb_model::column::EXTRA_HANDLE_ID {
            let col_ft = col.ret_type.as_deref()?;
            if col_ft.code() != tidb_datatype::FieldTypeCode::LongLong {
                return None;
            }
            output_cols.push(crate::access_path::HandleOutputColumn::ExtraHandle);
            continue;
        }
        let col_ft = col.ret_type.as_deref()?;
        if !is_direct_chunk_field_type_supported(col_ft) {
            return None;
        }
        let pos = stored_cols
            .iter()
            .position(|c| {
                let c = c.read();
                c.id == col.id
                    && c.state == tidb_model::SchemaState::PUBLIC
                    && !c.is_generated()
                    && is_direct_chunk_field_type_supported(&c.field_type)
                    && c.field_type.code() == col_ft.code()
                    && c.field_type.is_unsigned() == col_ft.is_unsigned()
            })?;
        output_cols.push(crate::access_path::HandleOutputColumn::Stored(pos));
    }
    Some(crate::point_get::PointOutput::new(table, output_cols))
}

/// Decodes a table record key's handle (`IntHandle` or `CommonHandle`) and
/// verifies that its kind matches `is_common_handle`.
#[inline]
pub(crate) fn decode_table_handle(
    raw_key: &[u8],
    is_common_handle: bool,
) -> Option<tidb_table::tables::TableHandle> {
    match tidb_tablecodec::table_key::decode_row_key(raw_key).ok()? {
        tidb_tablecodec::table_key::RecordHandle::Int(h) if !is_common_handle => {
            Some(tidb_table::tables::TableHandle::Int(h))
        }
        tidb_tablecodec::table_key::RecordHandle::Common(bytes) if is_common_handle => {
            Some(tidb_table::tables::TableHandle::Common(bytes))
        }
        _ => None,
    }
}

#[cfg(test)]
mod direct_field_type_tests {
    use super::is_direct_chunk_field_type_supported;
    use tidb_datatype::{FieldType, FieldTypeCode};

    #[test]
    fn direct_field_type_filter_rejects_unimplemented_chunk_types() {
        for ok in [
            FieldTypeCode::Long,
            FieldTypeCode::LongLong,
            FieldTypeCode::Varchar,
            FieldTypeCode::NewDecimal,
            FieldTypeCode::Datetime,
            FieldTypeCode::Timestamp,
            FieldTypeCode::VectorFloat32,
        ] {
            assert!(is_direct_chunk_field_type_supported(&FieldType::new(ok)));
        }
        for bad in [
            FieldTypeCode::Geometry,
            FieldTypeCode::NewDate,
            FieldTypeCode::Unspecified,
            FieldTypeCode::Null,
            FieldTypeCode::Json,
        ] {
            assert!(!is_direct_chunk_field_type_supported(&FieldType::new(bad)));
        }
        let mut bit = FieldType::new(FieldTypeCode::Bit);
        bit.set_flen(0);
        assert!(!is_direct_chunk_field_type_supported(&bit));
        bit.set_flen(65);
        assert!(!is_direct_chunk_field_type_supported(&bit));
        bit.set_flen(8);
        assert!(is_direct_chunk_field_type_supported(&bit));
    }
}
