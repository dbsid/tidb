// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Plan-Cache-derived, Epoch-guarded direct local KV fast path for autocommit
//! prepared primary-key `PointGet` queries.
//!
//! Instead of maintaining a parallel AST pattern-matcher, this module compiles
//! [`CachedFastPointGet`] directly from an authoritative Prepared Plan Cache
//! [`tidb_planner_core_operator_physicalop::PointGetPlan`] after Execution #1
//! succeeds through `execute_general`, stamping it with the verified catalog
//! and session environment epochs (`schema_version`, `vars_generation`,
//! `blacklist_generation`, `plan_digest`). Any environment mutation (`SET`,
//! `USE`, `BEGIN`, DDL, privilege change, binding, masking policy, etc.)
//! invalidates the epoch in O(1) and fails closed back to `execute_general`.

use std::sync::{Arc, Weak};

use tidb_charset::Charset;
use tidb_datatype::{FieldTypeCode, FieldTypeFlags};
use tidb_executor::adapter::ResultFieldMetadata;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt as _;
use tidb_expr::expression::Expression;
use tidb_model::{SchemaState, TableMode};
use tidb_planner_core_operator_physicalop::{
    PhysicalPlan, PointGetPlan, range_rebuild::PointRangeRebuild,
};
use tidb_sessionctx::StatementSource;

use crate::domain::session_api::PreparedGeneral;

const MAX_FAST_PG_COLS: usize = 16;
const _: () = assert!(MAX_FAST_PG_COLS < 251);
const MAX_CACHED_STMTS: usize = 64;

static FAST_POINT_GET_OVERRIDE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Runtime override for the Plan-Cache-derived direct `PointGet` fast path
/// (`None` restores the `TIDB_ONE_FAST_POINT_GET` environment variable default).
pub fn set_fast_point_get_enabled(enabled: Option<bool>) {
    let flag = match enabled {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    };
    FAST_POINT_GET_OVERRIDE.store(flag, std::sync::atomic::Ordering::Release);
}

/// Returns whether the Plan-Cache-derived direct `PointGet` fast path is enabled.
/// Controlled by `TIDB_ONE_FAST_POINT_GET` (`1`/`true` by default).
#[inline]
pub fn is_fast_point_get_enabled() -> bool {
    static ENV_ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    match FAST_POINT_GET_OVERRIDE.load(std::sync::atomic::Ordering::Acquire) {
        1 => false,
        2 => true,
        _ => *ENV_ENABLED.get_or_init(|| {
            std::env::var("TIDB_ONE_FAST_POINT_GET")
                .map(|v| !matches!(v.trim(), "0" | "false" | "FALSE" | "off" | "OFF"))
                .unwrap_or(true)
        }),
    }
}

/// Outcome returned to `tidb-server` when the direct prepared `PointGet` fast path handled the query.
#[derive(Clone, Copy, Debug)]
pub struct FastPointGetOutcome {
    /// Live catalog schema version validated when executing the fast point get.
    pub schema_version: i64,
    /// Physical table ID resolved for the fast point get (guards cross-DB/recreate changes).
    pub table_id: i64,
    /// Whether the target row existed in storage.
    pub found: bool,
}

/// Verified catalog + session environment epoch tuple required for a cached
/// `PointGet` kernel to remain valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FastPointGetEpoch {
    pub(crate) schema_meta_version: i64,
    pub(crate) metadata_version: u64,
    pub(crate) vars_generation: u64,
    pub(crate) blacklist_generation: u64,
    pub(crate) plan_cache_epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FastProjKind {
    TinyInt,
    ShortInt,
    LongInt,
    LongLongInt,
    UnsignedTinyInt,
    UnsignedShortInt,
    UnsignedLongInt,
    UnsignedLongLongInt,
    Bytes,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct FastProjCol {
    pub(crate) col_id: i64,
    pub(crate) is_pk: bool,
    pub(crate) missing_is_null: bool,
    pub(crate) kind: FastProjKind,
}

#[derive(Clone, Debug)]
pub(crate) struct CachedFastPointGet {
    pub(crate) db_name: Arc<str>,
    pub(crate) current_db_lower: Arc<str>,
    pub(crate) table_name: Arc<str>,
    pub(crate) plan_digest: Arc<str>,
    pub(crate) table_id: i64,
    pub(crate) pk_min: i64,
    pub(crate) pk_max: i64,
    pub(crate) proj_cols: [FastProjCol; MAX_FAST_PG_COLS],
    pub(crate) proj_len: usize,
}

struct FastPointGetEntry {
    epoch: FastPointGetEpoch,
    source_ptr: usize,
    source_weak: Weak<StatementSource>,
    /// `None` caches negative eligibility for this `(source, epoch)` so non-PointGet
    /// prepared statements reject in O(1) integer comparisons.
    plan: Option<CachedFastPointGet>,
}

#[derive(Default)]
pub(crate) struct FastPointGetCache {
    entries: Vec<FastPointGetEntry>,
}

fn is_supported_utf8_or_binary_charset(charset: Charset) -> bool {
    matches!(charset, Charset::Utf8Mb4 | Charset::Utf8 | Charset::Binary)
}

/// Verifies that the PREPARE-time wire column metadata still matches the live
/// catalog column byte-for-byte. Any DDL drift (column resize, rename, type,
/// flag, or collation change, or DB switch) forces fallback to `execute_general`
/// so fresh wire headers are emitted.
fn result_field_matches_live_column(
    rf: &ResultFieldMetadata,
    target_db: &str,
    live_table_name: &str,
    live_col_name: &str,
    ft: &tidb_datatype::FieldType,
) -> bool {
    if !rf.schema.is_empty() && !rf.schema.eq_ignore_ascii_case(target_db) {
        return false;
    }
    if rf.org_table.as_str() != live_table_name || rf.org_name.as_str() != live_col_name {
        return false;
    }
    let expected_flags = (ft.flags() & u32::from(u16::MAX)) as u16;
    let expected_flen = (ft.flen() >= 0).then_some(ft.flen() as u32);
    let expected_decimal = (ft.decimal() >= 0).then_some(ft.decimal() as u8);
    let without_charset = ft.code().is_string() && ft.charset_name().is_empty();
    let expected_collation = if without_charset {
        tidb_charset::Collation::Utf8Mb4Bin
    } else {
        ft.collation()
    };
    rf.field_type.code == ft.code()
        && rf.field_type.flags == expected_flags
        && rf.field_type.flen == expected_flen
        && rf.field_type.decimal == expected_decimal
        && rf.field_type.collation == expected_collation
}

fn is_single_param0_pk_access(conditions: &[Expression], pk_col_id: i64) -> bool {
    let [Expression::ScalarFunction(sf)] = conditions else {
        return false;
    };
    if sf.func_name.lowercase() != "eq" || sf.args.len() != 2 {
        return false;
    }
    let is_pk_col = |e: &Expression| matches!(e, Expression::Column(c) if c.id == pk_col_id);
    let is_param0 = |e: &Expression| {
        matches!(
            e,
            Expression::Constant(c)
                if c.deferred_expr.is_none()
                    && c.param_marker == Some(tidb_expr::constant::ParamMarker { order: 0 })
        )
    };
    (is_pk_col(&sf.args[0]) && is_param0(&sf.args[1]))
        || (is_param0(&sf.args[0]) && is_pk_col(&sf.args[1]))
}

fn point_plan_binds_single_pk_param0(point: &PointGetPlan, pk_col_id: i64) -> bool {
    match point.range_rebuild.as_ref() {
        Some(PointRangeRebuild::Constants(c)) => {
            !c.handle_batch
                && c.rows.len() == 1
                && c.rows[0].len() == 1
                && c.rows[0][0].marker == Some(0)
        }
        Some(PointRangeRebuild::Table(t)) => {
            !t.unsigned_int_handle
                && t.handle_type.is_some()
                && is_single_param0_pk_access(&t.access_conditions, pk_col_id)
        }
        _ => false,
    }
}

/// Compiles [`CachedFastPointGet`] directly from an authoritative Prepared Plan Cache
/// [`PhysicalPlan`]. Returns `None` if the plan is not an eligible root primary-key
/// `PointGetPlan`.
pub(crate) fn compile_from_cached_physical_plan(
    physical: &PhysicalPlan,
    plan_digest: &Arc<str>,
    reads_masked_column: bool,
    result_fields: &[ResultFieldMetadata],
    current_db: &str,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Option<CachedFastPointGet> {
    if !catalog.masking_policies_loaded_without_policies() || reads_masked_column {
        return None;
    }
    let PhysicalPlan::PointGet(point) = physical else {
        return None;
    };
    if point.lock
        || point.select_lock.is_some()
        || point.index_id.is_some()
        || point.partition.is_some()
        || point.masking_exprs.is_some()
    {
        return None;
    }
    let schema = point.base.base.schema()?;
    if schema.columns.is_empty()
        || schema.columns.len() > MAX_FAST_PG_COLS
        || result_fields.len() != schema.columns.len()
    {
        return None;
    }

    let table = catalog.physical_kv_table_by_id(point.table_id)?;
    let target_db = catalog.physical_kv_table_database_by_id(point.table_id)?;
    if target_db.is_empty() {
        return None;
    }
    let meta = table.read_meta();
    if meta.id != point.table_id
        || meta.state != SchemaState::PUBLIC
        || !meta.pk_is_handle
        || meta.is_common_handle
        || meta.partition.is_some()
        || meta.view.is_some()
        || meta.materialized_view_shadow.is_some()
        || meta.materialized_view_log.is_some()
        || meta
            .materialized_view
            .as_ref()
            .is_some_and(|mv| !mv.read().init_build_state.is_ready())
        || table.is_temporary()
        || meta.mode != TableMode::NORMAL
        || meta.sequence.is_some()
        || meta.lock.is_some()
        || meta.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
    {
        return None;
    }

    // Locate signed-integer PK handle column.
    let mut pk_info: Option<(i64, i64, i64)> = None;
    for col in meta.columns.iter_deref() {
        let col_r = col.read();
        let flags = col_r.field_type.flags() as usize;
        if tidb_mysql::types::has_pri_key_flag(flags) {
            if col_r.state != SchemaState::PUBLIC
                || col_r.hidden
                || col_r.is_generated()
                || col_r.changing_field_type.is_some()
                || tidb_mysql::types::has_unsigned_flag(flags)
            {
                return None;
            }
            let (min, max) = match col_r.field_type.code() {
                FieldTypeCode::Tiny => (i64::from(i8::MIN), i64::from(i8::MAX)),
                FieldTypeCode::Short => (i64::from(i16::MIN), i64::from(i16::MAX)),
                FieldTypeCode::Int24 => (-8_388_608, 8_388_607),
                FieldTypeCode::Long => (i64::from(i32::MIN), i64::from(i32::MAX)),
                FieldTypeCode::LongLong => (i64::MIN, i64::MAX),
                _ => return None,
            };
            pk_info = Some((col_r.id, min, max));
            break;
        }
    }
    let (pk_col_id, pk_min, pk_max) = pk_info?;

    if !point_plan_binds_single_pk_param0(point, pk_col_id) {
        return None;
    }

    // Resolve each projected schema column directly by physical `ColumnInfo.id`.
    let mut proj_cols = Vec::with_capacity(schema.columns.len());
    for (idx, out_col) in schema.columns.iter().enumerate() {
        if out_col.id <= 0 {
            return None;
        }
        let mut found = None;
        for col in meta.columns.iter_deref() {
            let col_r = col.read();
            if col_r.id == out_col.id {
                if col_r.state != SchemaState::PUBLIC
                    || col_r.hidden
                    || col_r.is_generated()
                    || col_r.changing_field_type.is_some()
                {
                    return None;
                }
                let ft = &col_r.field_type;
                let out_ft = out_col.ret_type.as_deref()?;
                if ft.code() != out_ft.code() || ft.is_unsigned() != out_ft.is_unsigned() {
                    return None;
                }
                let is_unsigned = ft.is_unsigned();
                let is_pk = col_r.id == pk_col_id;
                let kind = match ft.code() {
                    FieldTypeCode::Tiny => {
                        if is_unsigned {
                            if is_pk {
                                return None;
                            }
                            FastProjKind::UnsignedTinyInt
                        } else {
                            FastProjKind::TinyInt
                        }
                    }
                    FieldTypeCode::Short => {
                        if is_unsigned {
                            if is_pk {
                                return None;
                            }
                            FastProjKind::UnsignedShortInt
                        } else {
                            FastProjKind::ShortInt
                        }
                    }
                    FieldTypeCode::Int24 | FieldTypeCode::Long => {
                        if is_unsigned {
                            if is_pk {
                                return None;
                            }
                            FastProjKind::UnsignedLongInt
                        } else {
                            FastProjKind::LongInt
                        }
                    }
                    FieldTypeCode::LongLong => {
                        if is_unsigned {
                            if is_pk {
                                return None;
                            }
                            FastProjKind::UnsignedLongLongInt
                        } else {
                            FastProjKind::LongLongInt
                        }
                    }
                    FieldTypeCode::String | FieldTypeCode::VarString | FieldTypeCode::Varchar => {
                        if !is_supported_utf8_or_binary_charset(ft.charset()) {
                            return None;
                        }
                        FastProjKind::Bytes
                    }
                    _ => return None,
                };
                if !result_field_matches_live_column(
                    &result_fields[idx],
                    &target_db,
                    meta.name.original(),
                    col_r.name.original(),
                    ft,
                ) {
                    return None;
                }
                let missing_is_null = !ft.has_flag(FieldTypeFlags::NOT_NULL)
                    && col_r.get_default_value().is_nil()
                    && col_r.get_origin_default_value().is_nil();
                found = Some(FastProjCol {
                    col_id: col_r.id,
                    is_pk,
                    missing_is_null,
                    kind,
                });
                break;
            }
        }
        proj_cols.push(found?);
    }

    let proj_len = proj_cols.len();
    let mut proj_arr = [FastProjCol {
        col_id: 0,
        is_pk: false,
        missing_is_null: false,
        kind: FastProjKind::LongLongInt,
    }; MAX_FAST_PG_COLS];
    proj_arr[..proj_len].copy_from_slice(&proj_cols);

    Some(CachedFastPointGet {
        db_name: Arc::from(target_db),
        current_db_lower: Arc::from(tidb_hack::go_to_lower(current_db)),
        table_name: Arc::from(meta.name.original()),
        plan_digest: Arc::clone(plan_digest),
        table_id: meta.id,
        pk_min,
        pk_max,
        proj_cols: proj_arr,
        proj_len,
    })
}

impl FastPointGetCache {
    /// O(1) fail-closed lookup verifying that `statement` was previously compiled
    /// from an authoritative Plan Cache `PointGetPlan` at this exact `epoch`.
    #[inline]
    pub(crate) fn lookup_verified(
        &self,
        epoch: FastPointGetEpoch,
        statement: &PreparedGeneral,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ) -> Option<&CachedFastPointGet> {
        if !catalog.masking_policies_loaded_without_policies() {
            return None;
        }
        let source = statement.source();
        let source_ptr = Arc::as_ptr(source) as usize;
        let entry = self.entries.iter().find(|e| {
            e.source_ptr == source_ptr
                && e.epoch == epoch
                && e.source_weak
                    .upgrade()
                    .is_some_and(|s| Arc::ptr_eq(&s, source))
        })?;
        entry.plan.as_ref()
    }

    /// Clears all cached entries (called on `ADMIN FLUSH SESSION PLAN_CACHE`).
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
    }

    /// Removes any cached entry for `source` so the next execution re-validates
    /// through `execute_general`.
    pub(crate) fn invalidate_source(&mut self, source: &Arc<StatementSource>) {
        let source_ptr = Arc::as_ptr(source) as usize;
        self.entries.retain(|e| {
            e.source_ptr != source_ptr && e.source_weak.strong_count() > 0
        });
    }

    /// Records the compiled kernel (or negative eligibility `None`) derived from
    /// a Prepared Plan Cache hit/insertion at `epoch`.
    pub(crate) fn record_compiled(
        &mut self,
        epoch: FastPointGetEpoch,
        source: &Arc<StatementSource>,
        plan: Option<CachedFastPointGet>,
    ) {
        let source_ptr = Arc::as_ptr(source) as usize;
        self.entries.retain(|e| {
            e.epoch.schema_meta_version == epoch.schema_meta_version
                && e.epoch.metadata_version == epoch.metadata_version
                && e.source_ptr != source_ptr
                && e.source_weak.strong_count() > 0
        });
        if self.entries.len() >= MAX_CACHED_STMTS {
            self.entries.remove(0);
        }
        self.entries.push(FastPointGetEntry {
            epoch,
            source_ptr,
            source_weak: Arc::downgrade(source),
            plan,
        });
    }
}

impl crate::Session {
    pub(crate) fn stamp_fast_point_get_from_plan_cache(
        &mut self,
        statement: &PreparedGeneral,
        execution: &tidb_executor::PlanCacheExecution,
        has_binding: bool,
        has_snapshot_ts_evaluator: bool,
    ) {
        // P1-7 / P1-8 / P1-9: Reject statements whose AST carries any locking
        // clause (`FOR UPDATE` / `FOR SHARE`), optimizer/execution hints
        // (`/*+ MAX_EXECUTION_TIME(...) */`, `READ_CONSISTENT_REPLICA`, etc.),
        // `SQL_CALC_FOUND_ROWS`, or `INTO OUTFILE`, or whose PREPARE privilege
        // requests require anything beyond `SELECT` (e.g. `UPDATE` on `FOR UPDATE`).
        let ast_eligible = statement
            .prepared_ast()
            .map(crate::PreparedAst::statement)
            .or_else(|| statement.template())
            .is_some_and(|stmt| match stmt {
                tidb_ast::Stmt::Query(q) => match q.as_ref() {
                    tidb_ast::QueryStmt::Select(sel) => {
                        sel.lock.is_none()
                            && sel.hints.is_empty()
                            && !sel.calc_found_rows
                            && sel.into_outfile.is_none()
                    }
                    _ => false,
                },
                _ => false,
            });
        let privs_select_only = statement.prepared_ast().is_some_and(|prepared| {
            prepared
                .privilege_requests()
                .iter()
                .all(|req| req.privilege == tidb_mysql::privilege::SelectPriv)
        });
        if has_binding
            || has_snapshot_ts_evaluator
            || !execution.admitted()
            || !tidb_stmtsummary::v2::stmtsummary::supports_fast_update()
            || !ast_eligible
            || !privs_select_only
            || statement.parameter_count() != 1
            || self.in_transaction()
            || !self.is_autocommit()
            || !self.set_var_hint_restore.is_empty()
            || self.active_resource_group != self.vars.resource_group
            || !self.local_temporary_tables.is_empty()
            || self.has_locked_tables()
            || self.vars().replica_read() != tidb_kv::ReplicaReadType::Leader
            || self.vars().sql_mode().has_pad_char_to_full_length_mode()
            || self.vars().select_limit() != u64::MAX
            || self.vars().snapshot_ts() != 0
            || self.vars().txn_read_ts() != 0
            || self.vars().read_staleness() != 0
            || self.vars().enable_external_ts_read()
            || !self.vars().explicit_request_source_type().is_empty()
        {
            self.fast_point_get_cache
                .invalidate_source(statement.source());
            return;
        }
        let read_engines = self.vars().isolation_read_engines();
        if !read_engines.is_empty()
            && !read_engines
                .split(',')
                .any(|e| e.trim().eq_ignore_ascii_case("tikv"))
        {
            self.fast_point_get_cache
                .invalidate_source(statement.source());
            return;
        }
        let Ok(catalog) = self.lock_catalog() else {
            self.fast_point_get_cache
                .invalidate_source(statement.source());
            return;
        };
        let metadata_version = catalog.schema_version();
        let schema_meta_version = catalog.schema_meta_version();
        if metadata_version != execution.schema_version() {
            drop(catalog);
            self.fast_point_get_cache
                .invalidate_source(statement.source());
            return;
        }
        let reads_masked_column = execution.reads_masked_column();
        let current_db = self.vars.current_db.clone();
        let result_fields = statement.result_fields();
        let compiled = execution
            .with_plan(|parts| {
                let plan_digest = match parts.digest.get() {
                    Some(facts) => Arc::clone(&facts.plan_digest),
                    None => {
                        let stmt_ctx = self.statement_context(false);
                        Arc::clone(
                            &tidb_executor::explain::process_plan_info_with_brief(
                                &stmt_ctx,
                                parts.physical.as_ref(),
                                &catalog,
                                false,
                            )
                            .facts()
                            .plan_digest,
                        )
                    }
                };
                compile_from_cached_physical_plan(
                    parts.physical.as_ref(),
                    &plan_digest,
                    reads_masked_column,
                    result_fields,
                    &current_db,
                    &catalog,
                )
            })
            .flatten();
        drop(catalog);
        let epoch = FastPointGetEpoch {
            schema_meta_version,
            metadata_version,
            vars_generation: self.vars.generation(),
            blacklist_generation:
                tidb_executor::stmt_ctx_build::StmtCtxSession::pushdown_blacklists(self)
                    .generation(),
            plan_cache_epoch: self.plan_cache_invalidation.epoch(),
        };
        self.fast_point_get_cache
            .record_compiled(epoch, statement.source(), compiled);
    }
}

enum V2ColLookup<'a> {
    NotNull(&'a [u8]),
    Null,
    Missing,
}

#[inline]
fn decode_v2_int(input: &[u8]) -> Option<i64> {
    match input.len() {
        1 => Some(i64::from(i8::from_le_bytes([input[0]]))),
        2 => Some(i64::from(i16::from_le_bytes([input[0], input[1]]))),
        4 => Some(i64::from(i32::from_le_bytes([
            input[0], input[1], input[2], input[3],
        ]))),
        8 => Some(i64::from_le_bytes([
            input[0], input[1], input[2], input[3], input[4], input[5], input[6], input[7],
        ])),
        _ => None,
    }
}

#[inline]
fn decode_v2_uint(input: &[u8]) -> Option<u64> {
    match input.len() {
        1 => Some(u64::from(input[0])),
        2 => Some(u64::from(u16::from_le_bytes([input[0], input[1]]))),
        4 => Some(u64::from(u32::from_le_bytes([
            input[0], input[1], input[2], input[3],
        ]))),
        8 => Some(u64::from_le_bytes([
            input[0], input[1], input[2], input[3], input[4], input[5], input[6], input[7],
        ])),
        _ => None,
    }
}

#[inline]
fn lookup_v2_col<'a>(raw: &'a [u8], col_id: i64) -> Option<V2ColLookup<'a>> {
    if raw.len() < 6 || raw[0] != 0x80 || col_id < 0 {
        return None;
    }
    let flags = raw[1];
    // Reject checksummed rows or unknown flags so full rowcodec verifies them.
    if (flags & !0x01) != 0 {
        return None;
    }
    let large = (flags & 0x01) != 0;
    let num_not_null = u16::from_le_bytes([raw[2], raw[3]]) as usize;
    let num_null = u16::from_le_bytes([raw[4], raw[5]]) as usize;

    if !large {
        let ids_start = 6;
        let null_ids_start = ids_start + num_not_null;
        let offsets_start = null_ids_start + num_null;
        let data_start = offsets_start + num_not_null * 2;
        if raw.len() < data_start {
            return None;
        }
        let Ok(target_id) = u8::try_from(col_id) else {
            return Some(V2ColLookup::Missing);
        };
        let not_null_ids = &raw[ids_start..null_ids_start];
        if let Ok(idx) = not_null_ids.binary_search(&target_id) {
            let start_off = if idx == 0 {
                0usize
            } else {
                let p = offsets_start + (idx - 1) * 2;
                u16::from_le_bytes([raw[p], raw[p + 1]]) as usize
            };
            let p_end = offsets_start + idx * 2;
            let end_off = u16::from_le_bytes([raw[p_end], raw[p_end + 1]]) as usize;
            let data = &raw[data_start..];
            if start_off > end_off || end_off > data.len() {
                return None;
            }
            return Some(V2ColLookup::NotNull(&data[start_off..end_off]));
        }
        let null_ids = &raw[null_ids_start..offsets_start];
        if null_ids.binary_search(&target_id).is_ok() {
            return Some(V2ColLookup::Null);
        }
        Some(V2ColLookup::Missing)
    } else {
        let ids_start = 6;
        let null_ids_start = ids_start + num_not_null * 4;
        let offsets_start = null_ids_start + num_null * 4;
        let data_start = offsets_start + num_not_null * 4;
        if raw.len() < data_start {
            return None;
        }
        let Ok(target_id) = u32::try_from(col_id) else {
            return Some(V2ColLookup::Missing);
        };
        // Binary search 4-byte LE IDs.
        let mut lo = 0usize;
        let mut hi = num_not_null;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let p = ids_start + mid * 4;
            let id = u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]]);
            if id < target_id {
                lo = mid + 1;
            } else if id > target_id {
                hi = mid;
            } else {
                let start_off = if mid == 0 {
                    0usize
                } else {
                    let op = offsets_start + (mid - 1) * 4;
                    u32::from_le_bytes([raw[op], raw[op + 1], raw[op + 2], raw[op + 3]]) as usize
                };
                let op_end = offsets_start + mid * 4;
                let end_off = u32::from_le_bytes([
                    raw[op_end],
                    raw[op_end + 1],
                    raw[op_end + 2],
                    raw[op_end + 3],
                ]) as usize;
                let data = &raw[data_start..];
                if start_off > end_off || end_off > data.len() {
                    return None;
                }
                return Some(V2ColLookup::NotNull(&data[start_off..end_off]));
            }
        }
        let mut lo = 0usize;
        let mut hi = num_null;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let p = null_ids_start + mid * 4;
            let id = u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]]);
            if id < target_id {
                lo = mid + 1;
            } else if id > target_id {
                hi = mid;
            } else {
                return Some(V2ColLookup::Null);
            }
        }
        Some(V2ColLookup::Missing)
    }
}

#[inline]
fn append_lenenc_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let n = bytes.len() as u64;
    if n < 251 {
        out.push(n as u8);
    } else if n < 65_536 {
        out.push(0xfc);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n < 16_777_216 {
        out.push(0xfd);
        let b = (n as u32).to_le_bytes();
        out.extend_from_slice(&b[..3]);
    } else {
        out.push(0xfe);
        out.extend_from_slice(&n.to_le_bytes());
    }
    out.extend_from_slice(bytes);
}

/// Decodes a v2 TiDB row directly into a MySQL binary protocol row packet.
/// Returns `false` on non-v2 format, checksummed row, missing non-null-default
/// column, or decode error.
pub(crate) fn decode_row_to_mysql_binary_packet(
    raw_row: &[u8],
    handle: i64,
    proj_cols: &[FastProjCol],
    out: &mut Vec<u8>,
) -> bool {
    if raw_row.len() < 6 || raw_row[0] != 0x80 || (raw_row[1] & !0x01) != 0 {
        return false;
    }
    let large = (raw_row[1] & 0x01) != 0;
    let num_not_null = u16::from_le_bytes([raw_row[2], raw_row[3]]) as usize;
    let num_null = u16::from_le_bytes([raw_row[4], raw_row[5]]) as usize;
    if !large {
        let offsets_start = 6 + num_not_null + num_null;
        let data_start = offsets_start + num_not_null * 2;
        if raw_row.len() < data_start {
            return false;
        }
        let expected_data_len = if num_not_null == 0 {
            0
        } else {
            let p = data_start - 2;
            u16::from_le_bytes([raw_row[p], raw_row[p + 1]]) as usize
        };
        if raw_row.len() - data_start != expected_data_len {
            return false;
        }
    } else {
        let offsets_start = 6 + (num_not_null + num_null) * 4;
        let data_start = offsets_start + num_not_null * 4;
        if raw_row.len() < data_start {
            return false;
        }
        let expected_data_len = if num_not_null == 0 {
            0
        } else {
            let p = data_start - 4;
            u32::from_le_bytes([raw_row[p], raw_row[p + 1], raw_row[p + 2], raw_row[p + 3]])
                as usize
        };
        if raw_row.len() - data_start != expected_data_len {
            return false;
        }
    }
    out.clear();
    let header_len = 1 + (proj_cols.len() + 7 + 2) / 8;
    out.resize(header_len, 0);
    for (idx, col) in proj_cols.iter().enumerate() {
        if col.is_pk {
            match col.kind {
                FastProjKind::TinyInt => out.push(handle as u8),
                FastProjKind::ShortInt => out.extend_from_slice(&(handle as i16).to_le_bytes()),
                FastProjKind::LongInt => out.extend_from_slice(&(handle as i32).to_le_bytes()),
                FastProjKind::LongLongInt => out.extend_from_slice(&handle.to_le_bytes()),
                _ => return false,
            }
            continue;
        }
        match lookup_v2_col(raw_row, col.col_id) {
            Some(V2ColLookup::Null) => {
                let bit = idx + 2;
                out[1 + bit / 8] |= 1 << (bit % 8);
            }
            Some(V2ColLookup::Missing) if col.missing_is_null => {
                let bit = idx + 2;
                out[1 + bit / 8] |= 1 << (bit % 8);
            }
            Some(V2ColLookup::NotNull(bytes)) => match col.kind {
                FastProjKind::TinyInt => {
                    let Some(v) = decode_v2_int(bytes) else {
                        return false;
                    };
                    out.push(v as u8);
                }
                FastProjKind::ShortInt => {
                    let Some(v) = decode_v2_int(bytes) else {
                        return false;
                    };
                    out.extend_from_slice(&(v as i16).to_le_bytes());
                }
                FastProjKind::LongInt => {
                    let Some(v) = decode_v2_int(bytes) else {
                        return false;
                    };
                    out.extend_from_slice(&(v as i32).to_le_bytes());
                }
                FastProjKind::LongLongInt => {
                    let Some(v) = decode_v2_int(bytes) else {
                        return false;
                    };
                    out.extend_from_slice(&v.to_le_bytes());
                }
                FastProjKind::UnsignedTinyInt => {
                    let Some(v) = decode_v2_uint(bytes) else {
                        return false;
                    };
                    out.push(v as u8);
                }
                FastProjKind::UnsignedShortInt => {
                    let Some(v) = decode_v2_uint(bytes) else {
                        return false;
                    };
                    out.extend_from_slice(&(v as u16).to_le_bytes());
                }
                FastProjKind::UnsignedLongInt => {
                    let Some(v) = decode_v2_uint(bytes) else {
                        return false;
                    };
                    out.extend_from_slice(&(v as u32).to_le_bytes());
                }
                FastProjKind::UnsignedLongLongInt => {
                    let Some(v) = decode_v2_uint(bytes) else {
                        return false;
                    };
                    out.extend_from_slice(&v.to_le_bytes());
                }
                FastProjKind::Bytes => {
                    append_lenenc_bytes(out, bytes);
                }
            },
            Some(V2ColLookup::Missing) | None => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::FieldType;
    use tidb_executor::adapter::ResultFieldTypeMetadata;

    fn make_rf(
        schema: &str,
        org_table: &str,
        org_name: &str,
        ft: &FieldType,
    ) -> ResultFieldMetadata {
        ResultFieldMetadata {
            schema: tidb_ast::Name::from(schema),
            table: tidb_ast::Name::from(org_table),
            org_table: tidb_ast::Name::from(org_table),
            name: tidb_ast::Name::from(org_name),
            org_name: tidb_ast::Name::from(org_name),
            empty_org_name: false,
            field_type: ResultFieldTypeMetadata {
                code: ft.code(),
                flags: (ft.flags() & u32::from(u16::MAX)) as u16,
                flen: (ft.flen() >= 0).then_some(ft.flen() as u32),
                decimal: (ft.decimal() >= 0).then_some(ft.decimal() as u8),
                collation: ft.collation(),
            },
        }
    }

    #[test]
    fn result_field_guard_detects_ddl_drift() {
        let mut ft = FieldType::new(FieldTypeCode::Varchar);
        ft.set_flen(32);
        ft.set_charset_name("utf8mb4");
        ft.set_collation_name("utf8mb4_bin");
        let rf = make_rf("test", "sbtest1", "c", &ft);
        assert!(result_field_matches_live_column(&rf, "test", "sbtest1", "c", &ft));

        let mut resized = ft.clone();
        resized.set_flen(64);
        assert!(!result_field_matches_live_column(
            &rf, "test", "sbtest1", "c", &resized
        ));
        assert!(!result_field_matches_live_column(
            &rf, "other_db", "sbtest1", "c", &ft
        ));
    }

    #[test]
    fn epoch_guarded_cache_invalidates_on_any_epoch_component_or_masking_policy() {
        let stmt = PreparedGeneral::new("select id from t where id=?".to_owned(), 1, vec![]);
        let mut cache = FastPointGetCache::default();
        let col = FastProjCol {
            col_id: 1,
            is_pk: true,
            missing_is_null: false,
            kind: FastProjKind::LongLongInt,
        };
        let epoch = FastPointGetEpoch {
            schema_meta_version: 5,
            metadata_version: 7,
            vars_generation: 10,
            blacklist_generation: 2,
            plan_cache_epoch: 1,
        };
        cache.record_compiled(
            epoch,
            stmt.source(),
            Some(CachedFastPointGet {
                db_name: "test".into(),
                current_db_lower: "test".into(),
                table_name: "t".into(),
                plan_digest: "pdigest123".into(),
                table_id: 42,
                pk_min: i64::MIN,
                pk_max: i64::MAX,
                proj_cols: [col; MAX_FAST_PG_COLS],
                proj_len: 1,
            }),
        );
        let mut catalog = tidb_infoschema::SessionExtendedInfoSchema::new();
        assert!(cache.lookup_verified(epoch, &stmt, &catalog).is_some());

        // Any schema_meta_version, metadata_version, vars_generation, or blacklist_generation bump fails closed immediately.
        assert!(
            cache
                .lookup_verified(
                    FastPointGetEpoch {
                        schema_meta_version: 6,
                        ..epoch
                    },
                    &stmt,
                    &catalog
                )
                .is_none()
        );
        assert!(
            cache
                .lookup_verified(
                    FastPointGetEpoch {
                        metadata_version: 8,
                        ..epoch
                    },
                    &stmt,
                    &catalog
                )
                .is_none()
        );
        assert!(
            cache
                .lookup_verified(
                    FastPointGetEpoch {
                        vars_generation: 11,
                        ..epoch
                    },
                    &stmt,
                    &catalog
                )
                .is_none()
        );
        assert!(
            cache
                .lookup_verified(
                    FastPointGetEpoch {
                        blacklist_generation: 3,
                        ..epoch
                    },
                    &stmt,
                    &catalog
                )
                .is_none()
        );
        assert!(
            cache
                .lookup_verified(
                    FastPointGetEpoch {
                        plan_cache_epoch: 2,
                        ..epoch
                    },
                    &stmt,
                    &catalog
                )
                .is_none()
        );

        // Unloaded masking policies also fail closed without invoking policy loader.
        catalog
            .set_masking_policy_factory(Arc::new(|| panic!("direct reads must not load policies")));
        catalog.reset_masking_policy_cache();
        assert!(!catalog.masking_policies_loaded());
        assert!(cache.lookup_verified(epoch, &stmt, &catalog).is_none());
    }

    #[test]
    fn decode_v2_row_handles_missing_nullable_vs_non_null_default_and_checksum() {
        let mut raw = vec![0x80u8, 0x00, 2, 0, 0, 0];
        raw.extend_from_slice(&[2u8, 3u8]);
        raw.extend_from_slice(&4u16.to_le_bytes());
        raw.extend_from_slice(&7u16.to_le_bytes());
        raw.extend_from_slice(&42i32.to_le_bytes());
        raw.extend_from_slice(b"abc");

        let proj = [
            FastProjCol {
                col_id: 1,
                is_pk: true,
                missing_is_null: false,
                kind: FastProjKind::LongInt,
            },
            FastProjCol {
                col_id: 2,
                is_pk: false,
                missing_is_null: false,
                kind: FastProjKind::LongInt,
            },
            FastProjCol {
                col_id: 3,
                is_pk: false,
                missing_is_null: true,
                kind: FastProjKind::Bytes,
            },
            // Omitted nullable column without default (`missing_is_null = true`) -> NULL bit set!
            FastProjCol {
                col_id: 9,
                is_pk: false,
                missing_is_null: true,
                kind: FastProjKind::Bytes,
            },
        ];
        let mut out = Vec::new();
        assert!(decode_row_to_mysql_binary_packet(&raw, 99, &proj, &mut out));
        // idx=3 -> bit = 5 -> byte 1 bit 5 (`0x20`).
        assert_eq!(&out[0..2], &[0x00, 0x20]);
        assert_eq!(&out[2..6], &99i32.to_le_bytes());
        assert_eq!(&out[6..10], &42i32.to_le_bytes());
        assert_eq!(&out[10..14], &[3u8, b'a', b'b', b'c']);

        // Missing column with a non-null origin default (`missing_is_null = false`) must fall back!
        let proj_missing_default = [FastProjCol {
            col_id: 9,
            is_pk: false,
            missing_is_null: false,
            kind: FastProjKind::LongInt,
        }];
        assert!(!decode_row_to_mysql_binary_packet(
            &raw,
            99,
            &proj_missing_default,
            &mut out
        ));

        // Checksummed row flag (bit 1) must fall back to full rowcodec.
        raw[1] = 0x02;
        assert!(!decode_row_to_mysql_binary_packet(&raw, 99, &proj, &mut out));
    }

    #[test]
    fn fast_point_get_large_row_repeated_columns_and_bitmap() {
        let mut raw = vec![0x80u8, 1, 2, 0, 1, 0];
        for field in [300u32, 1024, 8192, 1, 5] {
            raw.extend_from_slice(&field.to_le_bytes());
        }
        raw.extend_from_slice(&[0x80, b'a', 0, 0, 0]);
        let int = FastProjCol {
            col_id: 300,
            is_pk: false,
            missing_is_null: false,
            kind: FastProjKind::LongInt,
        };
        let bytes = FastProjCol {
            col_id: 1024,
            is_pk: false,
            missing_is_null: false,
            kind: FastProjKind::Bytes,
        };
        let null = FastProjCol {
            col_id: 8192,
            ..bytes
        };
        let mut out = Vec::new();
        let cols = [int, bytes, int, bytes, int, null, null, null];
        assert!(decode_row_to_mysql_binary_packet(&raw, 1, &cols, &mut out));
        assert_eq!(&out[..3], &[0, 0x80, 3]);
        assert_eq!(&out[3..7], &(-128i32).to_le_bytes());
        assert_eq!(&out[7..12], &[4, b'a', 0, 0, 0]);
        assert_eq!(&out[3..12], &out[12..21]);
        assert_eq!(out.len(), 25);
        raw.pop();
        assert!(!decode_row_to_mysql_binary_packet(&raw, 1, &cols, &mut out));
    }

    #[test]
    fn decode_v2_row_rejects_trailing_or_truncated_unprojected_column_data() {
        let mut raw = vec![0x80u8, 0x00, 2, 0, 0, 0];
        raw.extend_from_slice(&[2u8, 3u8]);
        raw.extend_from_slice(&4u16.to_le_bytes());
        raw.extend_from_slice(&7u16.to_le_bytes());
        raw.extend_from_slice(&42i32.to_le_bytes());
        raw.extend_from_slice(b"abc");

        let proj_partial = [
            FastProjCol {
                col_id: 1,
                is_pk: true,
                missing_is_null: false,
                kind: FastProjKind::LongInt,
            },
            FastProjCol {
                col_id: 2,
                is_pk: false,
                missing_is_null: false,
                kind: FastProjKind::LongInt,
            },
        ];
        let mut out = Vec::new();
        assert!(decode_row_to_mysql_binary_packet(
            &raw,
            7,
            &proj_partial,
            &mut out
        ));

        let mut trailing = raw.clone();
        trailing.push(0x99);
        assert!(!decode_row_to_mysql_binary_packet(
            &trailing,
            7,
            &proj_partial,
            &mut out
        ));

        let mut truncated = raw;
        truncated.pop();
        assert!(!decode_row_to_mysql_binary_packet(
            &truncated,
            7,
            &proj_partial,
            &mut out
        ));
    }
}
