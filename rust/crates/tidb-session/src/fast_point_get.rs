// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Session-cached direct local KV fast path for prepared primary-key `PointGet`
//! queries (`SELECT <cols> FROM <table> WHERE <pk_col> = ?`).

use std::sync::{Arc, Weak};

use tidb_ast::{BinaryOp, Expr, JoinNode, Name, QueryStmt, SelectField, SelectStatementKind, Stmt};
use tidb_charset::Charset;
use tidb_datatype::FieldTypeCode;
use tidb_infoschema::TableEntry;
use tidb_model::{SchemaState, TableMode};
use tidb_sessionctx::StatementSource;

use crate::domain::session_api::PreparedGeneral;
use tidb_executor::adapter::ResultFieldMetadata;

const MAX_FAST_PG_COLS: usize = 16;
const _: () = assert!(MAX_FAST_PG_COLS < 251);
const MAX_CACHED_STMTS: usize = 64;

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

#[derive(Clone, Copy, Debug)]
pub(crate) enum FastProjKind {
    TinyInt,
    ShortInt,
    LongInt,
    LongLongInt,
    Bytes,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct FastProjCol {
    pub(crate) col_id: i64,
    pub(crate) is_pk: bool,
    pub(crate) kind: FastProjKind,
}

#[derive(Clone, Debug)]
pub(crate) struct CachedFastPointGet {
    pub(crate) db_name: Arc<str>,
    pub(crate) table_name: Arc<str>,
    pub(crate) table_id: i64,
    pub(crate) pk_min: i64,
    pub(crate) pk_max: i64,
    pub(crate) proj_cols: [FastProjCol; MAX_FAST_PG_COLS],
    pub(crate) proj_len: usize,
}

struct FastPointGetEntry {
    schema_version: i64,
    current_db_lower: String,
    source_ptr: usize,
    source_weak: Weak<StatementSource>,
    /// `None` caches negative eligibility so non-PointGet prepared statements skip AST inspection.
    plan: Option<CachedFastPointGet>,
}

#[derive(Default)]
pub(crate) struct FastPointGetCache {
    entries: Vec<FastPointGetEntry>,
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

fn is_supported_utf8_or_binary_charset(charset: Charset) -> bool {
    matches!(
        charset,
        Charset::Utf8Mb4 | Charset::Utf8 | Charset::Ascii | Charset::Binary
    )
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
    if !rf.org_table.eq_ignore_ascii_case(live_table_name)
        || !rf.org_name.eq_ignore_ascii_case(live_col_name)
    {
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

fn build_fast_point_get(
    stmt: &Stmt,
    result_fields: &[ResultFieldMetadata],
    current_db: &str,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Option<CachedFastPointGet> {
    let Stmt::Query(query) = stmt else {
        return None;
    };
    let QueryStmt::Select(select) = query.as_ref() else {
        return None;
    };
    if select.kind != SelectStatementKind::Select
        || select.is_in_braces
        || select.with.is_some()
        || !select.hints.is_empty()
        || select.sql_no_cache
        || select.priority != tidb_ast::StatementPriority::None
        || select.calc_found_rows
        || select.distinct
        || !select.values.is_empty()
        || !select.group_by.is_empty()
        || select.rollup
        || select.having.is_some()
        || !select.windows.is_empty()
        || !select.order_by.is_empty()
        || select.limit.is_some()
        || select.lock.is_some()
        || select.into_outfile.is_some()
    {
        return None;
    }

    let from = select.from.as_ref()?;
    if from.right.is_some() || from.on.is_some() || !from.using.is_empty() || from.natural {
        return None;
    }
    let JoinNode::Table(table_ref) = &from.left else {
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

    // Parse WHERE <pk_col> = ? (or ? = <pk_col>) with parameter order 0.
    let where_expr = unwrap_paren(select.where_clause.as_ref()?);
    let Expr::Binary(BinaryOp::Eq, lhs, rhs) = where_expr else {
        return None;
    };
    let (lhs, rhs) = (unwrap_paren(lhs), unwrap_paren(rhs));
    let where_col_name = match (lhs, rhs) {
        (Expr::Column(path), Expr::ParamMarker { order: 0, .. })
        | (Expr::ParamMarker { order: 0, .. }, Expr::Column(path)) => {
            extract_column_name(path.as_ref(), target_db, table_name, alias)?
        }
        _ => return None,
    };

    // Parse simple SELECT column projection list.
    let fields: &[SelectField] = &select.fields;
    if fields.is_empty() || fields.len() > MAX_FAST_PG_COLS || result_fields.len() != fields.len() {
        return None;
    }
    let mut proj_col_names = Vec::with_capacity(fields.len());
    for field in fields {
        let SelectField::Expr { expr, .. } = field else {
            return None;
        };
        let Expr::Column(path) = unwrap_paren(expr) else {
            return None;
        };
        let col_name = extract_column_name(path.as_ref(), target_db, table_name, alias)?;
        proj_col_names.push(col_name);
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

    // Locate signed-integer PK handle column and verify WHERE predicate targets it.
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
            break;
        }
    }
    let (pk_col_id, pk_min, pk_max) = pk_info?;

    // Resolve each projected column.
    let mut proj_cols = Vec::with_capacity(proj_col_names.len());
    for (idx, col_name) in proj_col_names.iter().enumerate() {
        let mut found = None;
        for col in meta.columns.iter_deref() {
            let col_r = col.read();
            if col_r.name.original().eq_ignore_ascii_case(col_name) {
                if col_r.state != SchemaState::PUBLIC
                    || col_r.hidden
                    || col_r.is_generated()
                    || col_r.changing_field_type.is_some()
                {
                    return None;
                }
                let ft = &col_r.field_type;
                let flags = ft.flags() as usize;
                let is_unsigned = tidb_mysql::types::has_unsigned_flag(flags);
                let kind = match ft.code() {
                    FieldTypeCode::Tiny if !is_unsigned => FastProjKind::TinyInt,
                    FieldTypeCode::Short if !is_unsigned => FastProjKind::ShortInt,
                    FieldTypeCode::Int24 | FieldTypeCode::Long if !is_unsigned => {
                        FastProjKind::LongInt
                    }
                    FieldTypeCode::LongLong if !is_unsigned => FastProjKind::LongLongInt,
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
                    target_db,
                    meta.name.original(),
                    col_r.name.original(),
                    ft,
                ) {
                    return None;
                }
                found = Some(FastProjCol {
                    col_id: col_r.id,
                    is_pk: col_r.id == pk_col_id,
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
        kind: FastProjKind::LongLongInt,
    }; MAX_FAST_PG_COLS];
    proj_arr[..proj_len].copy_from_slice(&proj_cols);

    Some(CachedFastPointGet {
        db_name: Arc::from(target_db),
        table_name: Arc::from(meta.name.original()),
        table_id: meta.id,
        pk_min,
        pk_max,
        proj_cols: proj_arr,
        proj_len,
    })
}

impl FastPointGetCache {
    pub(crate) fn lookup_or_build(
        &mut self,
        schema_version: i64,
        current_db: &str,
        statement: &PreparedGeneral,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ) -> Option<&CachedFastPointGet> {
        // A policy refresh can happen independently of the prepared plan.
        // Only the regular executor knows how to evaluate masking expressions.
        if !catalog.masking_policies_loaded_without_policies() {
            return None;
        }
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

        // Purge stale schema versions or dropped prepared statements.
        self.entries.retain(|e| {
            e.schema_version == schema_version && e.source_weak.strong_count() > 0
        });

        let plan = statement
            .prepared_ast()
            .filter(|prepared| prepared.snapshot_ts_evaluator().is_none())
            .and_then(|prepared| {
                build_fast_point_get(
                    prepared.statement(),
                    statement.result_fields(),
                    current_db,
                    catalog,
                )
            });

        if self.entries.len() >= MAX_CACHED_STMTS {
            self.entries.remove(0);
        }
        self.entries.push(FastPointGetEntry {
            schema_version,
            current_db_lower: current_db.to_ascii_lowercase(),
            source_ptr,
            source_weak: Arc::downgrade(source),
            plan,
        });
        self.entries.last().and_then(|e| e.plan.as_ref())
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
/// Returns `false` on non-v2 format, checksummed row, missing column, or decode error.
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
                FastProjKind::Bytes => return false,
            }
            continue;
        }
        match lookup_v2_col(raw_row, col.col_id) {
            Some(V2ColLookup::Null) => {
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
    use tidb_charset::Collation;
    use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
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
    fn result_field_guard_rejects_ddl_and_db_drift() {
        let mut live_ft = FieldType::new(FieldTypeCode::VarString);
        live_ft.set_flen(120);
        live_ft.set_decimal(0);
        live_ft.set_collation(Collation::Utf8Mb4Bin);
        live_ft.add_flags(FieldTypeFlags::NOT_NULL);

        let rf = make_rf("sbtest", "sbtest1", "c", &live_ft);
        assert!(result_field_matches_live_column(&rf, "sbtest", "sbtest1", "c", &live_ft));

        // DB switch (USE sbtest2) rejected.
        assert!(!result_field_matches_live_column(&rf, "sbtest2", "sbtest1", "c", &live_ft));
        // Table rename rejected.
        assert!(!result_field_matches_live_column(&rf, "sbtest", "sbtest2", "c", &live_ft));
        // Column rename rejected.
        assert!(!result_field_matches_live_column(&rf, "sbtest", "sbtest1", "c2", &live_ft));

        // ALTER TABLE MODIFY COLUMN c VARCHAR(255) rejected.
        let mut resized = live_ft.clone();
        resized.set_flen(255);
        assert!(!result_field_matches_live_column(&rf, "sbtest", "sbtest1", "c", &resized));

        // ALTER TABLE changing collation rejected.
        let mut recollated = live_ft.clone();
        recollated.set_collation(Collation::Utf8Mb4GeneralCi);
        assert!(!result_field_matches_live_column(&rf, "sbtest", "sbtest1", "c", &recollated));

        // ALTER TABLE dropping NOT NULL flag rejected.
        let mut nullable = FieldType::new(FieldTypeCode::VarString);
        nullable.set_flen(120);
        nullable.set_decimal(0);
        nullable.set_collation(Collation::Utf8Mb4Bin);
        assert!(!result_field_matches_live_column(&rf, "sbtest", "sbtest1", "c", &nullable));
    }

    #[test]
    fn decode_v2_row_encodes_pk_int_bytes_null_and_rejects_checksum() {
        // Small v2 row: 2 non-null cols (id=2 -> i32(42), id=3 -> b"abc"), 1 null col (id=4).
        let mut raw = vec![0x80u8, 0x00, 2, 0, 1, 0];
        raw.extend_from_slice(&[2u8, 3u8]); // not-null col IDs
        raw.extend_from_slice(&[4u8]); // null col IDs
        raw.extend_from_slice(&4u16.to_le_bytes()); // end offset of col 2
        raw.extend_from_slice(&7u16.to_le_bytes()); // end offset of col 3
        raw.extend_from_slice(&42i32.to_le_bytes());
        raw.extend_from_slice(b"abc");

        let proj = [
            FastProjCol { col_id: 1, is_pk: true, kind: FastProjKind::LongInt },
            FastProjCol { col_id: 2, is_pk: false, kind: FastProjKind::LongInt },
            FastProjCol { col_id: 3, is_pk: false, kind: FastProjKind::Bytes },
            FastProjCol { col_id: 4, is_pk: false, kind: FastProjKind::Bytes },
        ];
        let mut out = Vec::new();
        assert!(decode_row_to_mysql_binary_packet(&raw, 99, &proj, &mut out));
        // Header: 0x00 + 1-byte NULL bitmap (col idx 3 -> bit 5 = 0x20).
        assert_eq!(out[0], 0x00);
        assert_eq!(out[1], 1 << 5);
        assert_eq!(&out[2..6], &99i32.to_le_bytes());
        assert_eq!(&out[6..10], &42i32.to_le_bytes());
        assert_eq!(&out[10..14], &[3u8, b'a', b'b', b'c']);
        assert_eq!(out.len(), 14);

        // Missing column (e.g., added via ALTER TABLE ADD COLUMN) must fall back.
        let proj_missing = [FastProjCol { col_id: 9, is_pk: false, kind: FastProjKind::LongInt }];
        assert!(!decode_row_to_mysql_binary_packet(&raw, 99, &proj_missing, &mut out));

        // Checksummed row flag (bit 1) must fall back to full rowcodec.
        raw[1] = 0x02;
        assert!(!decode_row_to_mysql_binary_packet(&raw, 99, &proj, &mut out));
    }

    #[test]
    fn fast_point_get_rechecks_policy_state_even_on_a_cache_hit() {
        let stmt = PreparedGeneral::new("select id from t where id=?".to_owned(), 1, vec![]);
        let mut cache = FastPointGetCache::default();
        let col = FastProjCol {
            col_id: 1,
            is_pk: true,
            kind: FastProjKind::LongLongInt,
        };
        cache.entries.push(FastPointGetEntry {
            schema_version: 1,
            current_db_lower: "test".into(),
            source_ptr: Arc::as_ptr(stmt.source()) as usize,
            source_weak: Arc::downgrade(stmt.source()),
            plan: Some(CachedFastPointGet {
                db_name: "test".into(),
                table_name: "t".into(),
                table_id: 42,
                pk_min: i64::MIN,
                pk_max: i64::MAX,
                proj_cols: [col; MAX_FAST_PG_COLS],
                proj_len: 1,
            }),
        });
        let mut catalog = tidb_infoschema::SessionExtendedInfoSchema::new();
        assert!(cache.lookup_or_build(1, "test", &stmt, &catalog).is_some());
        catalog
            .set_masking_policy_factory(Arc::new(|| panic!("direct reads must not load policies")));
        catalog.reset_masking_policy_cache();
        assert!(!catalog.masking_policies_loaded());
        assert!(cache.lookup_or_build(1, "test", &stmt, &catalog).is_none());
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
            kind: FastProjKind::LongInt,
        };
        let bytes = FastProjCol {
            col_id: 1024,
            is_pk: false,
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
        // 2 non-null cols (id=2 -> i32(42), id=3 -> b"abc"), but query only projects PK + col 2.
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
                kind: FastProjKind::LongInt,
            },
            FastProjCol {
                col_id: 2,
                is_pk: false,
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

        // Trailing garbage byte must be rejected even though col 3 isn't projected.
        let mut trailing = raw.clone();
        trailing.push(0x99);
        assert!(!decode_row_to_mysql_binary_packet(
            &trailing,
            7,
            &proj_partial,
            &mut out
        ));

        // Truncated byte inside unprojected col 3 must also be rejected.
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
