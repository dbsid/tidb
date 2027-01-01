// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Session-cached direct local 1PC fast path for prepared single-row autocommit
//! non-index `UPDATE <table> SET <str_col> = ? WHERE <pk_col> = ?`.
//!
//! Strict MVCC Snapshot Isolation + Linearizability proof:
//! 1. Dispatches a real PD TSO (`start_ts`) asynchronously.
//! 2. Overlaps `Get(u64::MAX, need_commit_ts = true)` behind the PD TSO RTT to
//!    fetch `(old_row, prev_commit_ts)`.
//! 3. Verifies `prev_commit_ts < start_ts` (otherwise falls back).
//! 4. Submits optimistic 1PC `Prewrite` with `expected_prev_commit_ts = prev_commit_ts`
//!    and `Assertion::Exist`: CSE atomically checks under key latches that NO lock
//!    exists and the latest committed version is STILL `prev_commit_ts`. Any
//!    concurrent write causes `WriteConflict`/`Fallback` and transparent retry
//!    through the standard executor without mutating session state.

use std::sync::{Arc, Weak};

use tidb_ast::{BinaryOp, DmlStmt, Expr, Name, Stmt, UpdateKind};
use tidb_charset::Charset;
use tidb_datatype::FieldTypeCode;
use tidb_infoschema::TableEntry;
use tidb_model::{SchemaState, TableMode};
use tidb_sessionctx::StatementSource;

use crate::domain::session_api::PreparedGeneral;

const MAX_CACHED_UPDATES: usize = 64;

#[derive(Clone, Debug)]
pub(crate) struct CachedFastUpdate {
    pub(crate) db_name: Arc<str>,
    pub(crate) table_name: Arc<str>,
    pub(crate) table_id: i64,
    pub(crate) pk_min: i64,
    pub(crate) pk_max: i64,
    pub(crate) target_col_id: i64,
    pub(crate) max_chars: usize,
    pub(crate) is_char: bool,
    pub(crate) val_param_idx: usize,
    pub(crate) pk_param_idx: usize,
}

struct FastUpdateEntry {
    schema_version: i64,
    current_db_lower: String,
    source_ptr: usize,
    source_weak: Weak<StatementSource>,
    plan: Option<CachedFastUpdate>,
}

#[derive(Default)]
pub(crate) struct FastUpdateCache {
    entries: Vec<FastUpdateEntry>,
}

fn unwrap_paren(mut expr: &Expr) -> &Expr {
    while let Expr::Paren(inner) = expr {
        expr = inner;
    }
    expr
}

fn extract_column_name<'a>(
    path: &'a [Name],
    target_db: &str,
    table_name: &str,
    alias: Option<&str>,
) -> Option<&'a str> {
    match path.len() {
        1 => Some(&*path[0]),
        2 => {
            let tbl: &str = &path[0];
            let matches_tbl = match alias {
                Some(a) => tbl.eq_ignore_ascii_case(a),
                None => tbl.eq_ignore_ascii_case(table_name),
            };
            matches_tbl.then_some(&*path[1])
        }
        3 => {
            if alias.is_some() {
                return None;
            }
            if path[0].eq_ignore_ascii_case(target_db)
                && path[1].eq_ignore_ascii_case(table_name)
            {
                Some(&*path[2])
            } else {
                None
            }
        }
        _ => None,
    }
}

fn build_fast_update(
    stmt: &Stmt,
    current_db: &str,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Option<CachedFastUpdate> {
    let Stmt::Dml(dml) = stmt else {
        return None;
    };
    let DmlStmt::Update(upd) = dml.as_ref() else {
        return None;
    };
    if upd.with.is_some()
        || !upd.hints.is_empty()
        || upd.ignore
        || !upd.order_by.is_empty()
        || upd.limit.is_some()
        || !upd.returning.is_empty()
        || upd.assignments.len() != 1
    {
        return None;
    }
    let UpdateKind::Single(table_ref) = &upd.kind else {
        return None;
    };
    if !table_ref.partitions.is_empty()
        || table_ref.as_of.is_some()
        || !table_ref.hints.is_empty()
        || table_ref.sample.is_some()
    {
        return None;
    }
    let (target_db, table_name): (&str, &str) = match table_ref.name.len() {
        1 => {
            if current_db.is_empty() {
                return None;
            }
            (current_db, &*table_ref.name[0])
        }
        2 => (&*table_ref.name[0], &*table_ref.name[1]),
        _ => return None,
    };
    let alias = table_ref.alias.as_deref();

    // SET <col> = ?
    let assign = &upd.assignments[0];
    let set_col_name = extract_column_name(assign.col.as_ref(), target_db, table_name, alias)?;
    let &Expr::ParamMarker {
        order: val_param_idx,
        ..
    } = unwrap_paren(&assign.value)
    else {
        return None;
    };

    // WHERE <pk_col> = ?
    let where_expr = unwrap_paren(upd.where_clause.as_ref()?);
    let Expr::Binary(BinaryOp::Eq, lhs, rhs) = where_expr else {
        return None;
    };
    let (lhs, rhs) = (unwrap_paren(lhs), unwrap_paren(rhs));
    let (where_col_name, pk_param_idx) = match (lhs, rhs) {
        (Expr::Column(path), Expr::ParamMarker { order, .. })
        | (Expr::ParamMarker { order, .. }, Expr::Column(path)) => (
            extract_column_name(path.as_ref(), target_db, table_name, alias)?,
            *order,
        ),
        _ => return None,
    };
    if !((val_param_idx == 0 && pk_param_idx == 1) || (val_param_idx == 1 && pk_param_idx == 0)) {
        return None;
    }

    // Validate live table metadata.
    let TableEntry::Kv(table) = catalog.get_in(target_db, table_name)? else {
        return None;
    };
    let meta = table.read_meta();
    if meta.state != SchemaState::PUBLIC
        || !meta.pk_is_handle
        || meta.is_common_handle
        || meta.partition.is_some()
        || meta.view.is_some()
        || !meta.constraints.is_empty()
        || !meta.foreign_keys.is_empty()
        || table.is_temporary()
        || meta.mode != TableMode::NORMAL
        || meta.ttl_info.is_some()
        || meta.sequence.is_some()
        || meta.lock.is_some()
        || meta.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
    {
        return None;
    }

    // Reject if ANY column is generated (could depend on updated column),
    // changing type, or carries ON UPDATE CURRENT_TIMESTAMP.
    for col in meta.columns.iter_deref() {
        let col_r = col.read();
        if col_r.is_generated()
            || col_r.changing_field_type.is_some()
            || tidb_mysql::types::has_on_update_now_flag(col_r.field_type.flags() as usize)
        {
            return None;
        }
    }

    // Locate PK handle column and target non-PK column.
    let mut pk_info: Option<(i64, i64, i64)> = None;
    let mut target_info: Option<(i64, usize, bool)> = None;
    for col in meta.columns.iter_deref() {
        let col_r = col.read();
        let flags = col_r.field_type.flags() as usize;
        if tidb_mysql::types::has_pri_key_flag(flags) {
            if col_r.state != SchemaState::PUBLIC
                || col_r.hidden
                || tidb_mysql::types::has_unsigned_flag(flags)
                || !col_r.name.original().eq_ignore_ascii_case(where_col_name)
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
        }
        if col_r.name.original().eq_ignore_ascii_case(set_col_name) {
            if col_r.state != SchemaState::PUBLIC
                || col_r.hidden
                || tidb_mysql::types::has_pri_key_flag(flags)
            {
                return None;
            }
            let ft = &col_r.field_type;
            if !matches!(
                ft.code(),
                FieldTypeCode::String | FieldTypeCode::VarString | FieldTypeCode::Varchar
            ) || !matches!(
                ft.charset(),
                Charset::Utf8Mb4 | Charset::Utf8 | Charset::Ascii | Charset::Binary
            ) {
                return None;
            }
            let flen = ft.flen();
            if flen <= 0 {
                return None;
            }
            target_info = Some((col_r.id, flen as usize, ft.code() == FieldTypeCode::String));
        }
    }
    let (_, pk_min, pk_max) = pk_info?;
    let (target_col_id, max_chars, is_char) = target_info?;

    // Verify target column is NOT referenced by ANY index (including non-public/reorg indexes!).
    for idx in meta.indices.iter_deref() {
        let idx = idx.read();
        if idx.mv_index
            || idx.vector_info.is_some()
            || idx.inverted_info.is_some()
            || idx.full_text_info.is_some()
        {
            return None;
        }
        for icol in idx.columns.iter_deref() {
            if icol.read().name.original().eq_ignore_ascii_case(set_col_name) {
                return None;
            }
        }
    }

    Some(CachedFastUpdate {
        db_name: Arc::from(target_db),
        table_name: Arc::from(meta.name.original()),
        table_id: meta.id,
        pk_min,
        pk_max,
        target_col_id,
        max_chars,
        is_char,
        val_param_idx,
        pk_param_idx,
    })
}

impl FastUpdateCache {
    pub(crate) fn lookup_or_build<F>(
        &mut self,
        schema_version: i64,
        current_db: &str,
        statement: &PreparedGeneral,
        get_catalog: F,
    ) -> Option<&CachedFastUpdate>
    where
        F: FnOnce() -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>,
    {
        let source = statement.source();
        let source_ptr = Arc::as_ptr(source) as usize;

        if let Some(pos) = self.entries.iter().position(|e| {
            e.source_ptr == source_ptr
                && e.schema_version == schema_version
                && e.current_db_lower.eq_ignore_ascii_case(current_db)
                && e.source_weak
                    .upgrade()
                    .is_some_and(|s| Arc::ptr_eq(&s, source))
        }) {
            return self.entries[pos].plan.as_ref();
        }

        self.entries.retain(|e| {
            e.schema_version == schema_version && e.source_weak.strong_count() > 0
        });

        let catalog = get_catalog();
        let plan = statement
            .prepared_ast()
            .and_then(|prepared| build_fast_update(prepared.statement(), current_db, catalog.as_ref()));

        if self.entries.len() >= MAX_CACHED_UPDATES {
            self.entries.remove(0);
        }
        self.entries.push(FastUpdateEntry {
            schema_version,
            current_db_lower: current_db.to_ascii_lowercase(),
            source_ptr,
            source_weak: Arc::downgrade(source),
            plan,
        });
        self.entries.last().and_then(|e| e.plan.as_ref())
    }
}

pub(crate) enum PatchV2RowResult {
    /// Column changed; returns updated v2 row bytes.
    Updated(Vec<u8>),
    /// Column value was byte-identical (no-op); fallback so exact matched/changed counts apply.
    Unchanged,
    /// Unsupported layout (v1, checksummed, large, missing, NULL->NonNull, overflow); fallback.
    Fallback,
}

/// Patches a single existing non-null column in a small v2 TiDB row (`flags == 0x00`).
/// Fast path when `new_val.len() == old_len` mutates `old_row` in place with ZERO allocation!
pub(crate) fn patch_v2_small_row_col(
    mut old_row: Vec<u8>,
    target_col_id: i64,
    new_val: &[u8],
) -> PatchV2RowResult {
    if old_row.len() < 6 || old_row[0] != 0x80 || old_row[1] != 0x00 || target_col_id < 0 {
        return PatchV2RowResult::Fallback;
    }
    let Ok(target_u8) = u8::try_from(target_col_id) else {
        return PatchV2RowResult::Fallback;
    };
    let num_not_null = u16::from_le_bytes([old_row[2], old_row[3]]) as usize;
    let num_null = u16::from_le_bytes([old_row[4], old_row[5]]) as usize;
    let ids_start = 6;
    let null_ids_start = ids_start + num_not_null;
    let offsets_start = null_ids_start + num_null;
    let data_start = offsets_start + num_not_null * 2;
    if old_row.len() < data_start {
        return PatchV2RowResult::Fallback;
    }
    let Ok(idx) = old_row[ids_start..null_ids_start].binary_search(&target_u8) else {
        // Missing or currently NULL -> let full executor handle NULL->NonNull layout rebuild.
        return PatchV2RowResult::Fallback;
    };
    let old_start = if idx == 0 {
        0usize
    } else {
        let p = offsets_start + (idx - 1) * 2;
        u16::from_le_bytes([old_row[p], old_row[p + 1]]) as usize
    };
    let p_end = offsets_start + idx * 2;
    let old_end = u16::from_le_bytes([old_row[p_end], old_row[p_end + 1]]) as usize;
    let data_len = old_row.len() - data_start;
    if old_start > old_end || old_end > data_len {
        return PatchV2RowResult::Fallback;
    }
    let old_slice = &old_row[data_start + old_start..data_start + old_end];
    if old_slice == new_val {
        return PatchV2RowResult::Unchanged;
    }
    let old_len = old_end - old_start;
    if new_val.len() == old_len {
        // Zero-allocation in-place overwrite!
        old_row[data_start + old_start..data_start + old_end].copy_from_slice(new_val);
        return PatchV2RowResult::Updated(old_row);
    }
    let new_data_len = data_len - old_len + new_val.len();
    if new_data_len > usize::from(u16::MAX) {
        return PatchV2RowResult::Fallback;
    }
    let delta = new_val.len() as isize - old_len as isize;
    let mut out = Vec::with_capacity(data_start + new_data_len);
    out.extend_from_slice(&old_row[..offsets_start]);
    for i in 0..num_not_null {
        let op = offsets_start + i * 2;
        let off = u16::from_le_bytes([old_row[op], old_row[op + 1]]) as isize;
        let adj = if i >= idx { off + delta } else { off } as u16;
        out.extend_from_slice(&adj.to_le_bytes());
    }
    out.extend_from_slice(&old_row[data_start..data_start + old_start]);
    out.extend_from_slice(new_val);
    out.extend_from_slice(&old_row[data_start + old_end..]);
    PatchV2RowResult::Updated(out)
}
