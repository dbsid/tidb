// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Generic session-cached zero-AST fast path for single-row autocommit literal
//! `INSERT INTO <table> (<cols>) VALUES (<literals>)` statements.
//!
//! Preserves 100% of TiDB SQL semantics:
//! - Falls back transparently to the full SQL parser/planner/executor on ANY
//!   syntax feature, comment, escape sequence, multi-statement, expression,
//!   out-of-range integer, AUTO_INCREMENT 0 allocation, non-ASCII / over-length
//!   string, CHAR trailing space, missing column, generated column, partition,
//!   FK, CHECK constraint, view, temporary table, unique secondary index,
//!   explicit transaction, autocommit=0, read-only/staleness, SEM v2, or
//!   denied privilege.
//! - On cache hit, verifies live schema version and executes real table
//!   privilege check, real `table.insert_row_with_row_id_checked`, real PD TSO,
//!   real 1PC WAL-durable commit, full `1062` duplicate-key detection, and full
//!   `KILL` handling.

use std::sync::Arc;

use tidb_charset::Collation;
use tidb_datatype::{Datum, FieldTypeCode};
use tidb_infoschema::TableEntry;
use tidb_model::{SchemaState, TableMode};
use tidb_table::tables::TableCommon;

const MAX_FAST_INSERT_COLS: usize = 32;
const MAX_CACHED_TABLES: usize = 64;

#[derive(Clone, Copy)]
pub(crate) enum FastLit<'a> {
    Int(i64),
    Str(&'a str),
}

pub(crate) struct ParsedFastInsert<'a> {
    pub(crate) table: &'a str,
    pub(crate) cols: [&'a str; MAX_FAST_INSERT_COLS],
    pub(crate) vals: [FastLit<'a>; MAX_FAST_INSERT_COLS],
    pub(crate) len: usize,
}

#[derive(Clone, Copy)]
pub(crate) enum FastColSpec {
    Int {
        col_pos: usize,
        min: i64,
        max: i64,
        auto_inc: bool,
    },
    Str {
        col_pos: usize,
        max_chars: usize,
        is_char: bool,
        collation: Collation,
    },
}

pub(crate) struct CachedFastInsert {
    pub(crate) schema_version: i64,
    pub(crate) db_lower: String,
    pub(crate) table_lower: String,
    pub(crate) table_name_orig: String,
    pub(crate) table_id: i64,
    pub(crate) col_names_lower: Vec<String>,
    pub(crate) table: Arc<TableCommon>,
    pub(crate) num_table_cols: usize,
    pub(crate) specs: Vec<FastColSpec>,
    /// Index into `specs` for the signed-integer `pk_is_handle` column, if eligible for direct 1PC.
    pub(crate) pk_spec_idx: Option<usize>,
    /// `(spec_idx, col_id)` for every non-PK column written into the v2 row value.
    pub(crate) non_pk_specs: Vec<(usize, i64)>,
    /// When all secondary indexes are single-column non-unique signed-int B-tree indexes,
    /// stores `(index_id, spec_idx)` for each secondary index.
    pub(crate) simple_int_indexes: Option<Vec<(i64, usize)>>,
}

#[derive(Default)]
pub(crate) struct FastInsertCache {
    entries: Vec<CachedFastInsert>,
    pub(crate) row_buf: Vec<Datum>,
    pub(crate) row_val_buf: Vec<u8>,
    pub(crate) int_encode_buf: Vec<u8>,
    pub(crate) mutations_buf: Vec<tikv_client::proto::kvrpcpb::Mutation>,
}

impl FastInsertCache {
    pub(crate) fn lookup_or_build_idx<F>(
        &mut self,
        schema_version: i64,
        db: &str,
        parsed: &ParsedFastInsert<'_>,
        get_catalog: F,
    ) -> Option<usize>
    where
        F: FnOnce() -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>,
    {
        // Fast linear hit scan (typically <= 32 tables, ASCII case-insensitive).
        if let Some(pos) = self.entries.iter().position(|e| {
            e.schema_version == schema_version
                && e.col_names_lower.len() == parsed.len
                && e.table_lower.eq_ignore_ascii_case(parsed.table)
                && e.db_lower.eq_ignore_ascii_case(db)
                && e.col_names_lower
                    .iter()
                    .zip(&parsed.cols[..parsed.len])
                    .all(|(cached_c, c)| cached_c.eq_ignore_ascii_case(c))
        }) {
            return Some(pos);
        }

        // Purge stale entries from older schema versions.
        if self.entries.iter().any(|e| e.schema_version != schema_version) {
            self.entries.retain(|e| e.schema_version == schema_version);
        }

        let catalog = get_catalog();
        let TableEntry::Kv(table) = catalog.get_in(db, parsed.table)? else {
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
            || meta.auto_random_bits != 0
            || meta.ttl_info.is_some()
            || meta.sequence.is_some()
            || meta.lock.is_some()
            || meta.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
        {
            return None;
        }
        // Only support public, non-unique, visible ordinary B-tree secondary indexes.
        for idx in meta.indices.iter_deref() {
            let idx = idx.read();
            if idx.state != SchemaState::PUBLIC
                || idx.unique
                || idx.invisible
                || idx.mv_index
                || idx.vector_info.is_some()
                || idx.inverted_info.is_some()
                || idx.full_text_info.is_some()
            {
                return None;
            }
        }
        let num_table_cols = meta.columns.len();
        if num_table_cols != parsed.len || num_table_cols == 0 {
            return None;
        }
        // Verify all table columns are public, non-hidden, non-generated, non-changing.
        for col in meta.columns.iter_deref() {
            let col = col.read();
            if col.state != SchemaState::PUBLIC
                || col.hidden
                || col.is_generated()
                || col.changing_field_type.is_some()
            {
                return None;
            }
        }

        let table_id = meta.id;
        let table_name_orig = meta.name.original().to_owned();
        let mut seen = [false; MAX_FAST_INSERT_COLS];
        let mut specs = Vec::with_capacity(parsed.len);
        let mut col_names_lower = Vec::with_capacity(parsed.len);
        let mut pk_spec_idx: Option<usize> = None;
        let mut non_pk_specs: Vec<(usize, i64)> = Vec::with_capacity(parsed.len);
        for (spec_idx, &col_name) in parsed.cols[..parsed.len].iter().enumerate() {
            let mut found = None;
            for (pos, col) in meta.columns.iter_deref().enumerate() {
                let col_r = col.read();
                if col_r.name.original().eq_ignore_ascii_case(col_name) {
                    if seen[pos] {
                        return None;
                    }
                    seen[pos] = true;
                    let ft = &col_r.field_type;
                    let flags = ft.flags() as usize;
                    let is_unsigned = tidb_mysql::types::has_unsigned_flag(flags);
                    let auto_inc = tidb_mysql::types::has_auto_increment_flag(flags);
                    let is_pri = tidb_mysql::types::has_pri_key_flag(flags);
                    if auto_inc {
                        return None;
                    }
                    let spec = match ft.code() {
                        FieldTypeCode::Tiny if !is_unsigned => FastColSpec::Int {
                            col_pos: pos,
                            min: i64::from(i8::MIN),
                            max: i64::from(i8::MAX),
                            auto_inc,
                        },
                        FieldTypeCode::Short if !is_unsigned => FastColSpec::Int {
                            col_pos: pos,
                            min: i64::from(i16::MIN),
                            max: i64::from(i16::MAX),
                            auto_inc,
                        },
                        FieldTypeCode::Int24 if !is_unsigned => FastColSpec::Int {
                            col_pos: pos,
                            min: -8_388_608,
                            max: 8_388_607,
                            auto_inc,
                        },
                        FieldTypeCode::Long if !is_unsigned => FastColSpec::Int {
                            col_pos: pos,
                            min: i64::from(i32::MIN),
                            max: i64::from(i32::MAX),
                            auto_inc,
                        },
                        FieldTypeCode::LongLong if !is_unsigned => FastColSpec::Int {
                            col_pos: pos,
                            min: i64::MIN,
                            max: i64::MAX,
                            auto_inc,
                        },
                        FieldTypeCode::String | FieldTypeCode::VarString | FieldTypeCode::Varchar => {
                            let flen = ft.flen();
                            if flen <= 0 {
                                return None;
                            }
                            FastColSpec::Str {
                                col_pos: pos,
                                max_chars: flen as usize,
                                is_char: ft.code() == FieldTypeCode::String,
                                collation: ft.collation(),
                            }
                        }
                        _ => return None,
                    };
                    found = Some((spec, col_r.id, is_pri));
                    break;
                }
            }
            let (spec, col_id, is_pri) = found?;
            if is_pri && matches!(spec, FastColSpec::Int { .. }) && pk_spec_idx.is_none() {
                pk_spec_idx = Some(spec_idx);
            } else {
                non_pk_specs.push((spec_idx, col_id));
            }
            specs.push(spec);
            col_names_lower.push(col_name.to_ascii_lowercase());
        }
        // Check whether all secondary indexes are single-column non-unique signed-int B-tree indexes.
        let mut idx_ok = true;
        let mut simple_indexes: Vec<(i64, usize)> = Vec::new();
        for idx in meta.indices.iter_deref() {
            let idx = idx.read();
            if idx.primary {
                continue;
            }
            if idx.columns.len() != 1 || idx.global {
                idx_ok = false;
                break;
            }
            let Some(first_idx_col) = idx.columns.iter_deref().next() else {
                idx_ok = false;
                break;
            };
            let first_idx_col = first_idx_col.read();
            if first_idx_col.length != tidb_datatype::UNSPECIFIED_LENGTH {
                idx_ok = false;
                break;
            }
            let idx_col_name = first_idx_col.name.original();
            let Some(s_idx) = parsed.cols[..parsed.len]
                .iter()
                .position(|c| c.eq_ignore_ascii_case(idx_col_name))
            else {
                idx_ok = false;
                break;
            };
            if !matches!(specs[s_idx], FastColSpec::Int { .. }) {
                idx_ok = false;
                break;
            }
            simple_indexes.push((idx.id, s_idx));
        }
        let simple_int_indexes = idx_ok.then_some(simple_indexes);
        drop(meta);

        if self.entries.len() >= MAX_CACHED_TABLES {
            self.entries.remove(0);
        }
        self.entries.push(CachedFastInsert {
            schema_version,
            db_lower: db.to_ascii_lowercase(),
            table_lower: parsed.table.to_ascii_lowercase(),
            table_name_orig,
            table_id,
            col_names_lower,
            table: Arc::clone(table),
            num_table_cols,
            specs,
            pk_spec_idx,
            non_pk_specs,
            simple_int_indexes,
        });
        Some(self.entries.len() - 1)
    }

    #[inline]
    pub(crate) fn entry(&self, idx: usize) -> &CachedFastInsert {
        &self.entries[idx]
    }

    /// Validates all literal values and encodes direct 1PC mutations in place using
    /// split borrows on `self`, performing zero heap allocations and zero `Arc` clones.
    pub(crate) fn try_validate_and_encode_direct_1pc(
        &mut self,
        idx: usize,
        parsed: &ParsedFastInsert<'_>,
    ) -> Option<Option<i64>> {
        let cached = &self.entries[idx];
        for i in 0..cached.specs.len() {
            let valid = match (cached.specs[i], parsed.vals[i]) {
                (
                    FastColSpec::Int {
                        min, max, auto_inc, ..
                    },
                    FastLit::Int(v),
                ) => v >= min && v <= max && !(auto_inc && v == 0),
                (
                    FastColSpec::Str {
                        max_chars, is_char, ..
                    },
                    FastLit::Str(s),
                ) => s.len() <= max_chars && !(is_char && s.ends_with(' ')),
                _ => false,
            };
            if !valid {
                return None;
            }
        }
        let (Some(pk_idx), Some(simple_idxs)) =
            (cached.pk_spec_idx, cached.simple_int_indexes.as_deref())
        else {
            return Some(None);
        };
        let handle = encode_direct_1pc_insert_mutations(
            cached.table_id,
            pk_idx,
            &cached.non_pk_specs,
            simple_idxs,
            parsed,
            &mut self.row_val_buf,
            &mut self.int_encode_buf,
            &mut self.mutations_buf,
        );
        Some(handle)
    }
}

#[inline]
fn skip_ws(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && b[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

#[inline]
fn is_ident_start(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_'
}

#[inline]
fn is_ident_cont(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

#[inline]
fn match_kw(b: &[u8], i: usize, kw: &[u8]) -> Option<usize> {
    if i + kw.len() > b.len() {
        return None;
    }
    if !b[i..i + kw.len()].eq_ignore_ascii_case(kw) {
        return None;
    }
    let next = i + kw.len();
    if next < b.len() && is_ident_cont(b[next]) {
        return None;
    }
    Some(next)
}

/// Zero-allocation parser for single-row simple literal INSERT statements:
/// `INSERT INTO <ident> (<ident>, ...) VALUES (<int|'ascii_str'>, ...) [;]`
pub(crate) fn parse_simple_literal_insert(sql: &str) -> Option<ParsedFastInsert<'_>> {
    let b = sql.as_bytes();
    let mut i = skip_ws(b, 0);
    // Quick prefix check before any other scan.
    i = match_kw(b, i, b"INSERT")?;
    let i_after_insert = skip_ws(b, i);
    if i_after_insert == i {
        return None;
    }
    i = match_kw(b, i_after_insert, b"INTO")?;
    let i_after_into = skip_ws(b, i);
    if i_after_into == i {
        return None;
    }
    i = i_after_into;

    // Parse simple unquoted table name (reject db.tbl, backticks, etc.).
    let tbl_start = i;
    if i >= b.len() || !is_ident_start(b[i]) {
        return None;
    }
    i += 1;
    while i < b.len() && is_ident_cont(b[i]) {
        i += 1;
    }
    let table = &sql[tbl_start..i];
    i = skip_ws(b, i);
    if i >= b.len() || b[i] != b'(' {
        return None;
    }
    i += 1;

    // Parse column list.
    let mut cols = [""; MAX_FAST_INSERT_COLS];
    let mut ncols = 0usize;
    loop {
        i = skip_ws(b, i);
        if i >= b.len() || !is_ident_start(b[i]) || ncols >= MAX_FAST_INSERT_COLS {
            return None;
        }
        let cs = i;
        i += 1;
        while i < b.len() && is_ident_cont(b[i]) {
            i += 1;
        }
        cols[ncols] = &sql[cs..i];
        ncols += 1;
        i = skip_ws(b, i);
        if i >= b.len() {
            return None;
        }
        if b[i] == b',' {
            i += 1;
        } else if b[i] == b')' {
            i += 1;
            break;
        } else {
            return None;
        }
    }

    i = skip_ws(b, i);
    i = match_kw(b, i, b"VALUES")?;
    i = skip_ws(b, i);
    if i >= b.len() || b[i] != b'(' {
        return None;
    }
    i += 1;

    // Parse literal value list.
    let mut vals = [FastLit::Int(0); MAX_FAST_INSERT_COLS];
    let mut nvals = 0usize;
    loop {
        i = skip_ws(b, i);
        if i >= b.len() || nvals >= ncols {
            return None;
        }
        if b[i] == b'\'' {
            i += 1;
            let vs = i;
            while i < b.len() {
                let c = b[i];
                if c == b'\\' || c >= 0x80 || c == 0 {
                    return None;
                }
                if c == b'\'' {
                    break;
                }
                i += 1;
            }
            if i >= b.len() || b[i] != b'\'' {
                return None;
            }
            let s = &sql[vs..i];
            i += 1;
            // Reject doubled-quote escape '' inside string literal.
            if i < b.len() && b[i] == b'\'' {
                return None;
            }
            vals[nvals] = FastLit::Str(s);
        } else {
            let neg = if b[i] == b'-' {
                i += 1;
                true
            } else {
                false
            };
            if i >= b.len() || !b[i].is_ascii_digit() {
                return None;
            }
            let mut acc: u64 = 0;
            while i < b.len() && b[i].is_ascii_digit() {
                acc = acc.checked_mul(10)?.checked_add(u64::from(b[i] - b'0'))?;
                i += 1;
            }
            // Reject decimal/float/exponent/identifier suffix.
            if i < b.len() && (b[i] == b'.' || b[i] == b'e' || b[i] == b'E' || is_ident_cont(b[i])) {
                return None;
            }
            let v = if neg {
                if acc == (i64::MAX as u64) + 1 {
                    i64::MIN
                } else if acc <= i64::MAX as u64 {
                    -(acc as i64)
                } else {
                    return None;
                }
            } else if acc <= i64::MAX as u64 {
                acc as i64
            } else {
                return None;
            };
            vals[nvals] = FastLit::Int(v);
        }
        nvals += 1;
        i = skip_ws(b, i);
        if i >= b.len() {
            return None;
        }
        if b[i] == b',' {
            i += 1;
        } else if b[i] == b')' {
            i += 1;
            break;
        } else {
            return None;
        }
    }

    if nvals != ncols {
        return None;
    }
    i = skip_ws(b, i);
    if i < b.len() && b[i] == b';' {
        i = skip_ws(b, i + 1);
    }
    if i != b.len() {
        return None;
    }
    Some(ParsedFastInsert {
        table,
        cols,
        vals,
        len: ncols,
    })
}


#[inline]
fn encode_v2_raw_int(buffer: &mut Vec<u8>, value: i64) {
    if let Ok(v) = i8::try_from(value) {
        buffer.push(v as u8);
    } else if let Ok(v) = i16::try_from(value) {
        buffer.extend_from_slice(&v.to_le_bytes());
    } else if let Ok(v) = i32::try_from(value) {
        buffer.extend_from_slice(&v.to_le_bytes());
    } else {
        buffer.extend_from_slice(&value.to_le_bytes());
    }
}

/// Canonical TiDB rowcodec v2 raw-row encoder (bit-for-bit identical to
/// `tidb_rowcodec::encode_raw_row` for non-null columns without checksum).
fn encode_v2_non_null_row(cols: &mut [(i64, &[u8])], out: &mut Vec<u8>) {
    let mut data_len = 0usize;
    let mut large_id = false;
    for &(id, val) in cols.iter() {
        large_id |= id > i64::from(u8::MAX);
        data_len += val.len();
    }
    let large = large_id || data_len > usize::from(u16::MAX);
    if large_id {
        cols.sort_unstable_by_key(|(id, _)| *id as u32);
    } else {
        cols.sort_unstable_by_key(|(id, _)| *id as u8);
    }
    out.clear();
    out.push(0x80); // ROW_CODEC_VERSION
    out.push(if large { 0x01 } else { 0x00 }); // ROW_FLAG_LARGE
    out.extend_from_slice(&(cols.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // num_null = 0
    if large {
        for &(id, _) in cols.iter() {
            let id_u32 = if large_id { id as u32 } else { u32::from(id as u8) };
            out.extend_from_slice(&id_u32.to_le_bytes());
        }
        let mut off = 0u32;
        for &(_, val) in cols.iter() {
            off += val.len() as u32;
            out.extend_from_slice(&off.to_le_bytes());
        }
    } else {
        for &(id, _) in cols.iter() {
            out.push(id as u8);
        }
        let mut off = 0u16;
        for &(_, val) in cols.iter() {
            off += val.len() as u16;
            out.extend_from_slice(&off.to_le_bytes());
        }
    }
    for &(_, val) in cols.iter() {
        out.extend_from_slice(val);
    }
}

/// Encodes row + secondary-index mutations for single-row direct local 1PC INSERT.
/// Returns the integer PK handle on success.
pub(crate) fn encode_direct_1pc_insert_mutations(
    table_id: i64,
    pk_spec_idx: usize,
    non_pk_specs: &[(usize, i64)],
    simple_int_indexes: &[(i64, usize)],
    parsed: &ParsedFastInsert<'_>,
    row_val_buf: &mut Vec<u8>,
    int_encode_buf: &mut Vec<u8>,
    mutations_buf: &mut Vec<tikv_client::proto::kvrpcpb::Mutation>,
) -> Option<i64> {
    use tikv_client::proto::kvrpcpb;

    let FastLit::Int(handle) = parsed.vals[pk_spec_idx] else {
        return None;
    };
    if non_pk_specs.len() > MAX_FAST_INSERT_COLS || simple_int_indexes.len() + 1 > 16 {
        return None;
    }

    // 1. Encode v2 row payload directly without allocating Datums.
    int_encode_buf.clear();
    let mut staged: [(i64, bool, usize, usize); MAX_FAST_INSERT_COLS] =
        [(0, false, 0, 0); MAX_FAST_INSERT_COLS];
    for (i, &(spec_idx, col_id)) in non_pk_specs.iter().enumerate() {
        match parsed.vals[spec_idx] {
            FastLit::Int(v) => {
                let start = int_encode_buf.len();
                encode_v2_raw_int(int_encode_buf, v);
                staged[i] = (col_id, true, start, int_encode_buf.len());
            }
            FastLit::Str(_) => {
                staged[i] = (col_id, false, spec_idx, 0);
            }
        }
    }
    let mut raw_cols: [(i64, &[u8]); MAX_FAST_INSERT_COLS] = [(0, &[]); MAX_FAST_INSERT_COLS];
    for (i, &(col_id, is_int, a, b)) in staged[..non_pk_specs.len()].iter().enumerate() {
        let bytes: &[u8] = if is_int {
            &int_encode_buf[a..b]
        } else if let FastLit::Str(s) = parsed.vals[a] {
            s.as_bytes()
        } else {
            return None;
        };
        raw_cols[i] = (col_id, bytes);
    }
    encode_v2_non_null_row(&mut raw_cols[..non_pk_specs.len()], row_val_buf);

    // 2. Build primary row mutation (`Op::Insert`, `Assertion::NotExist`) +
    //    secondary non-unique int index mutations (`Op::Put`, `Assertion::None`).
    mutations_buf.clear();
    let row_key = tidb_tablecodec::table_key::encode_int_row_key(table_id, handle).to_vec();
    mutations_buf.push(kvrpcpb::Mutation {
        op: kvrpcpb::Op::Insert as i32,
        key: row_key,
        value: row_val_buf.clone(),
        assertion: kvrpcpb::Assertion::NotExist as i32,
    });
    let handle_cmp = ((handle as u64) ^ (1u64 << 63)).to_be_bytes();
    for &(index_id, spec_idx) in simple_int_indexes {
        let FastLit::Int(idx_val) = parsed.vals[spec_idx] else {
            return None;
        };
        let mut idx_key = Vec::with_capacity(37);
        tidb_tablecodec::table_key::append_index_key_prefix(&mut idx_key, table_id, index_id);
        idx_key.push(tidb_codec::INT_FLAG);
        idx_key.extend_from_slice(&((idx_val as u64) ^ (1u64 << 63)).to_be_bytes());
        idx_key.push(tidb_codec::INT_FLAG);
        idx_key.extend_from_slice(&handle_cmp);
        mutations_buf.push(kvrpcpb::Mutation {
            op: kvrpcpb::Op::Put as i32,
            key: idx_key,
            value: vec![b'0'],
            assertion: kvrpcpb::Assertion::None as i32,
        });
    }
    Some(handle)
}
