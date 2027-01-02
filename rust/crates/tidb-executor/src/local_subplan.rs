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

//! General in-process vectorized local subplan engine for `TableReaderExecutor`,
//! `IndexReaderExecutor`, and `IndexLookUpExecutor`.
//!
//! Instead of shape-specific mini-aggregators, this module selectively decodes
//! resident KV slices from CSE's `flat_buf` into a `Chunk` and drives
//! `tidb-executor`'s own vectorized operators (`SelectionExec`, `ProjectionExec`,
//! `StreamAggExec`, unparallel `HashAggExec`, `LimitExec`, `TopNExec`)
//! synchronously on the calling SQL thread with Probe-before-Emit fallback.

use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expression_aggregation::AggFunctionMode;
use tidb_planner_core_operator_physicalop::PhysicalPlan;

/// Maximum input KV entries processed by an in-process synchronous local subplan
/// before falling back to the multi-threaded DistSQL Coprocessor pipeline.
pub const MAX_LOCAL_SUBPLAN_ROWS: usize = 4096;

#[derive(Clone, Copy)]
pub(crate) enum FastSingleColKind {
    RawBytes,
    SignedInt,
    UnsignedInt,
}

#[inline]
pub(crate) fn fast_non_handle_col_spec(
    table: &tidb_table::tables::TableCommon,
    col: &Column,
) -> Option<(i64, bool)> {
    if col.id <= 0 || col.id == tidb_model::column::EXTRA_HANDLE_ID {
        return None;
    }
    let meta = table.read_meta();
    if meta.is_common_handle {
        return None;
    }
    if meta.pk_is_handle
        && meta
            .get_pk_col_info()
            .is_some_and(|pk| pk.read().id == col.id)
    {
        return None;
    }
    let stored = table.columns().iter().find(|c| c.read().id == col.id)?;
    let info = stored.read();
    let missing_is_null = !info.field_type.has_flag(FieldTypeFlags::NOT_NULL)
        && info.get_default_value().is_nil()
        && info.get_origin_default_value().is_nil();
    Some((col.id, missing_is_null))
}

#[inline]
pub(crate) fn fast_single_col_spec(
    table: &tidb_table::tables::TableCommon,
    cols: &[Column],
    ret_types: &[FieldType],
) -> Option<(i64, FastSingleColKind, bool)> {
    if cols.len() != 1 || ret_types.len() != 1 {
        return None;
    }
    let (col_id, missing_is_null) = fast_non_handle_col_spec(table, &cols[0])?;
    let col_ft = cols[0].ret_type.as_deref()?;
    let ret_ft = &ret_types[0];
    if col_ft.code() != ret_ft.code() || col_ft.is_unsigned() != ret_ft.is_unsigned() {
        return None;
    }
    let kind = match col_ft.code() {
        FieldTypeCode::String
        | FieldTypeCode::VarString
        | FieldTypeCode::Varchar
        | FieldTypeCode::Blob
        | FieldTypeCode::TinyBlob
        | FieldTypeCode::MediumBlob
        | FieldTypeCode::LongBlob => FastSingleColKind::RawBytes,
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong => {
            if col_ft.is_unsigned() {
                FastSingleColKind::UnsignedInt
            } else {
                FastSingleColKind::SignedInt
            }
        }
        _ => return None,
    };
    Some((col_id, kind, missing_is_null))
}

/// `RowLayout` assumes well-formed frames. Check lengths before parsing a
/// direct single-column projection, and leave checksummed rows to the full decoder.
#[cfg(test)]
pub(crate) fn direct_column(
    input: &[u8],
    col_id: i64,
    integer: bool,
) -> Option<tidb_rowcodec::RawRowValue<'_>> {
    direct_column_with_default(input, col_id, integer, false)
}

pub(crate) fn direct_column_with_default(
    input: &[u8],
    col_id: i64,
    integer: bool,
    missing_is_null: bool,
) -> Option<tidb_rowcodec::RawRowValue<'_>> {
    use tidb_rowcodec::{
        ColumnLookup, RawRowValue, RowHeader, RowLayout, ROW_FLAG_LARGE, ROW_HEADER_LEN,
    };

    input.get(..ROW_HEADER_LEN)?;
    let (header, body) = RowHeader::parse(input).ok()?;
    if header.flags() & !ROW_FLAG_LARGE != 0 {
        return None;
    }
    let body = body.get(header.column_count() * header.column_id_width()..)?;
    let width = header.offset_width();
    let (offsets, data) = body.split_at_checked(usize::from(header.not_null_count()) * width)?;
    let end = match offsets.last_chunk::<2>() {
        None => 0,
        Some(last) if !header.is_large() => usize::from(u16::from_le_bytes(*last)),
        _ => u32::from_le_bytes(*offsets.last_chunk::<4>()?) as usize,
    };
    if end != data.len() {
        return None;
    }
    let (row, _) = RowLayout::parse(input).ok()?;
    match row.find_column(col_id) {
        ColumnLookup::Null => Some(RawRowValue::Null),
        ColumnLookup::Missing if missing_is_null => Some(RawRowValue::Null),
        ColumnLookup::Missing => None,
        ColumnLookup::NotNull(index) => {
            let bytes = row.data().get(row.value_range(index).ok()?)?;
            if integer && !matches!(bytes.len(), 1 | 2 | 4 | 8) {
                return None;
            }
            Some(RawRowValue::NotNull { index, bytes })
        }
    }
}

/// In-memory `Executor` yielding rows from an already-decoded leaf `Chunk`.
pub(crate) struct LocalChunkSourceExec {
    meta: ExecutorMeta,
    chunk: Chunk,
    cursor: usize,
}

impl LocalChunkSourceExec {
    pub(crate) fn new(meta: ExecutorMeta, chunk: Chunk) -> Self {
        Self {
            meta,
            chunk,
            cursor: 0,
        }
    }
}

impl Executor for LocalChunkSourceExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.cursor = 0;
        Ok(())
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        let total = self.chunk.num_rows();
        if self.cursor >= total {
            return Ok(());
        }
        let req_limit = req.required_rows();
        let limit = if req_limit == 0 { total } else { req_limit };
        if self.cursor == 0 && total <= limit {
            self.cursor = total;
            req.swap_columns(&mut self.chunk);
            return Ok(());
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
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.chunk.reset();
        self.cursor = 0;
        Ok(())
    }

    fn schema(&self) -> &Schema {
        self.meta.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

fn is_pure_not_null_count_subplan(plans: &[&PhysicalPlan]) -> bool {
    if plans.len() != 2 {
        return false;
    }
    let (agg_funcs, group_by_items) = match plans[1] {
        PhysicalPlan::StreamAgg(agg) => (&agg.agg_funcs, &agg.group_by_items),
        PhysicalPlan::HashAgg(agg) => (&agg.agg_funcs, &agg.group_by_items),
        _ => return false,
    };
    if !group_by_items.is_empty() || agg_funcs.is_empty() {
        return false;
    }
    agg_funcs.iter().all(|func| {
        func.base.name.eq_ignore_ascii_case("count")
            && func.mode == AggFunctionMode::Partial1
            && !func.has_distinct
            && func.order_by_items.is_empty()
            && match func.base.args.as_slice() {
                [] => true,
                [Expression::Constant(c)] => {
                    c.deferred_expr.is_none() && c.param_marker.is_none() && !c.value.is_null()
                }
                [Expression::Column(col)] => {
                    (col.id == 0 && col.orig_name.is_empty())
                        || col
                            .ret_type
                            .as_deref()
                            .is_some_and(|ft| ft.has_flag(FieldTypeFlags::NOT_NULL))
                }
                _ => false,
            }
    })
}

fn run_subplan_to_chunk(
    plans: &[&PhysicalPlan],
    leaf: LocalChunkSourceExec,
    ctx: &crate::StmtContext,
) -> Result<Option<Chunk>, ExecError> {
    let Ok(Some(mut exec)) =
        crate::driver::physical_builder::build_local_pushed_subplan(plans, Box::new(leaf), ctx)
    else {
        return Ok(None);
    };
    if let Err(err) = exec.open() {
        let _ = exec.close();
        return Err(err);
    }
    let out_types = exec.ret_field_types().to_vec();
    let mut step = exec.new_chunk();
    let mut total: Option<Chunk> = None;
    loop {
        if let Err(err) = exec.next(&mut step) {
            let _ = exec.close();
            return Err(err);
        }
        let n = step.num_rows();
        if n == 0 {
            break;
        }
        match &mut total {
            None => {
                let mut first = Chunk::new_chunk_with_capacity(&out_types, n);
                first.swap_columns(&mut step);
                total = Some(first);
            }
            Some(acc) => {
                if out_types.is_empty() {
                    let prev = acc.num_rows();
                    acc.set_num_virtual_rows(prev + n);
                } else if acc.sel().is_none() && step.sel().is_none() {
                    acc.append_range_from(&step, 0, n);
                } else {
                    for row_idx in 0..n {
                        acc.append_row(step.get_row(row_idx));
                    }
                }
            }
        }
    }
    exec.close()?;
    Ok(Some(
        total.unwrap_or_else(|| Chunk::new_chunk_with_capacity(&out_types, 0)),
    ))
}

fn schema_field_types(schema: &Schema) -> Option<Vec<FieldType>> {
    schema
        .columns
        .iter()
        .map(|c| c.ret_type.as_deref().cloned())
        .collect()
}

struct TableLeafDecodeSpec {
    table: Arc<tidb_table::tables::TableCommon>,
    is_common_handle: bool,
    leaf_schema: Arc<Schema>,
    leaf_types: Vec<FieldType>,
    output: Option<crate::point_get::PointOutput>,
    fast_single_col: Option<(i64, FastSingleColKind, bool)>,
}

impl TableLeafDecodeSpec {
    fn build(
        table: Arc<tidb_table::tables::TableCommon>,
        is_common_handle: bool,
        leaf_schema: Arc<Schema>,
        leaf_types: Vec<FieldType>,
    ) -> Option<Self> {
        if leaf_schema.columns.len() != leaf_types.len() {
            return None;
        }
        if leaf_schema.is_empty() {
            return Some(Self {
                table,
                is_common_handle,
                leaf_schema,
                leaf_types,
                output: None,
                fast_single_col: None,
            });
        }
        let output = crate::remote_scan::direct_table_output(&table, &leaf_schema.columns)?;
        let fast_single_col = if is_common_handle {
            None
        } else {
            fast_single_col_spec(&table, &leaf_schema.columns, &leaf_types)
        };
        Some(Self {
            table,
            is_common_handle,
            leaf_schema,
            leaf_types,
            output: Some(output),
            fast_single_col,
        })
    }

    fn preferred_scan_mode(&self) -> tidb_kv::LocalFastScanMode {
        if self.leaf_schema.is_empty() {
            tidb_kv::LocalFastScanMode::CountOnly
        } else if self.fast_single_col.is_some() {
            tidb_kv::LocalFastScanMode::ValuesOnly
        } else {
            tidb_kv::LocalFastScanMode::KeysAndValues
        }
    }

    fn decode(
        &self,
        ctx: &crate::StmtContext,
        count: u64,
        flat_buf: &[u8],
        flat_spans: &[(u32, u32, u32)],
    ) -> Option<Chunk> {
        if self.leaf_schema.is_empty() {
            let rows = if flat_spans.is_empty() {
                usize::try_from(count).ok()?
            } else {
                flat_spans.len()
            };
            let mut chunk = Chunk::new_chunk_with_capacity(&[], 0);
            chunk.set_num_virtual_rows(rows);
            return Some(chunk);
        }
        let n_rows = flat_spans.len();
        let mut chunk = Chunk::new_chunk_with_capacity(&self.leaf_types, n_rows);
        if n_rows == 0 {
            return Some(chunk);
        }
        if let Some((col_id, kind, missing_is_null)) = self.fast_single_col {
            for &(_, v_off, v_end) in flat_spans {
                let val = &flat_buf[v_off as usize..v_end as usize];
                match direct_column_with_default(
                    val,
                    col_id,
                    !matches!(kind, FastSingleColKind::RawBytes),
                    missing_is_null,
                ) {
                    Some(tidb_rowcodec::RawRowValue::NotNull { bytes, .. }) => match kind {
                        FastSingleColKind::RawBytes => chunk.append_bytes(0, bytes),
                        FastSingleColKind::SignedInt => {
                            let v = tidb_rowcodec::decode_raw_int(bytes).ok()?;
                            chunk.append_int64(0, v);
                        }
                        FastSingleColKind::UnsignedInt => {
                            let v = tidb_rowcodec::decode_raw_uint(bytes).ok()?;
                            chunk.append_uint64(0, v);
                        }
                    },
                    Some(tidb_rowcodec::RawRowValue::Null) => chunk.append_null(0),
                    _ => return None,
                }
            }
            return Some(chunk);
        }
        let output = self.output.as_ref()?;
        let decode_ctx = crate::RowDecodeContext::for_query(ctx);
        let mut datums = None;
        for &(k_off, v_off, v_end) in flat_spans {
            let raw_key = &flat_buf[k_off as usize..v_off as usize];
            let val = &flat_buf[v_off as usize..v_end as usize];
            let handle = crate::remote_scan::decode_table_handle(raw_key, self.is_common_handle)?;
            output
                .append_row(
                    &mut datums,
                    &self.table,
                    None,
                    &decode_ctx,
                    &mut chunk,
                    &handle,
                    val,
                )
                .ok()?;
        }
        Some(chunk)
    }
}

enum TableSubplanKind {
    /// Zero-operator direct projection (`[TableScan]` or `[TableScan, ColumnProjection]`).
    DirectLeaf(TableLeafDecodeSpec),
    /// `COUNT(*)` / `COUNT(1)` / `COUNT(not_null_col)` over 0-byte `CountOnly` scan.
    CountOnlySubplan,
    /// General pushed-down `TableScan -> (Selection | Projection | Agg | Limit | TopN)+`.
    GeneralSubplan(TableLeafDecodeSpec),
}

/// Pre-validated zero-protobuf local table subplan executor specification.
pub(crate) struct LocalTableSubplan {
    kind: TableSubplanKind,
}

impl LocalTableSubplan {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build(
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        table_plan: &PhysicalPlan,
        physical_table_id: i64,
        is_common_handle: bool,
        temporary: bool,
        store_type: tidb_kv::store_type::StoreType,
        batch_cop: bool,
        virtual_column_index: &[usize],
        meta: &ExecutorMeta,
    ) -> Option<Self> {
        if temporary
            || store_type != tidb_kv::store_type::StoreType::TiKv
            || batch_cop
            || !virtual_column_index.is_empty()
        {
            return None;
        }
        let table = is.physical_kv_table_by_id(physical_table_id)?;
        {
            let m = table.read_meta();
            if m.temp_table_type != tidb_model::TempTableType::NONE
                || m.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
                || m.partition.is_some()
            {
                return None;
            }
        }
        let plans = tidb_planner_core_operator_physicalop::flatten_list_push_down_plan(table_plan);
        Self::build_from_plans(table, is_common_handle, &plans, meta)
    }

    pub(crate) fn build_from_plans(
        table: Arc<tidb_table::tables::TableCommon>,
        is_common_handle: bool,
        plans: &[&PhysicalPlan],
        meta: &ExecutorMeta,
    ) -> Option<Self> {
        if !matches!(plans.first().copied(), Some(PhysicalPlan::TableScan(_))) {
            return None;
        }
        if !crate::driver::physical_builder::can_build_local_pushed_subplan(plans) {
            return None;
        }
        if plans.len() > 1 && plans.last()?.schema()?.len() != meta.ret_field_types().len() {
            return None;
        }
        if plans.len() == 1 {
            let leaf = TableLeafDecodeSpec::build(
                table,
                is_common_handle,
                Arc::new(meta.schema().clone()),
                meta.ret_field_types().to_vec(),
            )?;
            return Some(Self {
                kind: TableSubplanKind::DirectLeaf(leaf),
            });
        }
        if let [PhysicalPlan::TableScan(_), PhysicalPlan::Projection(proj)] = plans {
            if proj.exprs.len() == meta.ret_field_types().len() {
                let mut cols = Vec::with_capacity(proj.exprs.len());
                let mut all_cols = true;
                for expr in &proj.exprs {
                    if let Expression::Column(col) = expr {
                        cols.push(col.clone());
                    } else {
                        all_cols = false;
                        break;
                    }
                }
                if all_cols {
                    let schema = Arc::new(Schema {
                        columns: cols.into(),
                        ..Schema::default()
                    });
                    if let Some(leaf) = TableLeafDecodeSpec::build(
                        Arc::clone(&table),
                        is_common_handle,
                        schema,
                        meta.ret_field_types().to_vec(),
                    ) {
                        return Some(Self {
                            kind: TableSubplanKind::DirectLeaf(leaf),
                        });
                    }
                }
            }
        }
        if is_pure_not_null_count_subplan(plans) {
            return Some(Self {
                kind: TableSubplanKind::CountOnlySubplan,
            });
        }
        let scan_schema = plans[0].schema_shared()?.clone();
        let scan_types = schema_field_types(&scan_schema)?;
        let leaf = TableLeafDecodeSpec::build(table, is_common_handle, scan_schema, scan_types)?;
        Some(Self {
            kind: TableSubplanKind::GeneralSubplan(leaf),
        })
    }

    pub(crate) fn preferred_scan_mode(&self) -> tidb_kv::LocalFastScanMode {
        match &self.kind {
            TableSubplanKind::DirectLeaf(leaf) | TableSubplanKind::GeneralSubplan(leaf) => {
                leaf.preferred_scan_mode()
            }
            TableSubplanKind::CountOnlySubplan => tidb_kv::LocalFastScanMode::CountOnly,
        }
    }

    pub(crate) fn execute_from_scan(
        &self,
        ctx: &crate::StmtContext,
        plans: &[&PhysicalPlan],
        out_types: &[FieldType],
        count: u64,
        flat_buf: &[u8],
        flat_spans: &[(u32, u32, u32)],
    ) -> Result<Option<Chunk>, ExecError> {
        let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
        match &self.kind {
            TableSubplanKind::DirectLeaf(leaf) => Ok(leaf.decode(ctx, count, flat_buf, flat_spans)),
            TableSubplanKind::CountOnlySubplan => {
                let rows = if flat_spans.is_empty() {
                    let Ok(r) = usize::try_from(count) else {
                        return Ok(None);
                    };
                    r
                } else {
                    flat_spans.len()
                };
                let mut empty_chunk = Chunk::new_chunk_with_capacity(&[], 0);
                empty_chunk.set_num_virtual_rows(rows);
                let leaf_meta = ExecutorMeta::new(
                    Schema::default(),
                    i64::from(plans[0].id()),
                    init_cap,
                    max_chunk_size,
                );
                let leaf_exec = LocalChunkSourceExec::new(leaf_meta, empty_chunk);
                let Some(out) = run_subplan_to_chunk(plans, leaf_exec, ctx)? else {
                    return Ok(None);
                };
                if out.num_cols() != out_types.len() {
                    return Ok(None);
                }
                Ok(Some(out))
            }
            TableSubplanKind::GeneralSubplan(leaf) => {
                let Some(leaf_chunk) = leaf.decode(ctx, count, flat_buf, flat_spans) else {
                    return Ok(None);
                };
                let leaf_meta = ExecutorMeta::new_with_types(
                    Arc::clone(&leaf.leaf_schema),
                    Arc::from(leaf.leaf_types.as_slice()),
                    i64::from(plans[0].id()),
                    init_cap,
                    max_chunk_size,
                );
                let leaf_exec = LocalChunkSourceExec::new(leaf_meta, leaf_chunk);
                let Some(out) = run_subplan_to_chunk(plans, leaf_exec, ctx)? else {
                    return Ok(None);
                };
                if out.num_cols() != out_types.len() {
                    return Ok(None);
                }
                Ok(Some(out))
            }
        }
    }
}

struct IndexLeafDecodeSpec {
    decode_meta: crate::mem_reader::IndexDecodeMeta,
    entry_offsets: Vec<usize>,
    leaf_schema: Arc<Schema>,
    leaf_types: Vec<FieldType>,
}

impl IndexLeafDecodeSpec {
    fn build(
        table_info: &tidb_model::TableInfo,
        index_info: &tidb_model::IndexInfo,
        use_new_collation: bool,
        leaf_schema: Arc<Schema>,
        leaf_types: Vec<FieldType>,
    ) -> Option<Self> {
        if leaf_schema.columns.len() != leaf_types.len() {
            return None;
        }
        let decode_meta =
            crate::mem_reader::IndexDecodeMeta::new(table_info, index_info, use_new_collation);
        let tbl_cols: Vec<tidb_model::GoShared<tidb_model::ColumnInfo>> =
            table_info.columns.iter_deref().collect();
        let idx_cols: Vec<tidb_model::GoShared<tidb_model::IndexColumn>> =
            index_info.columns.iter_deref().collect();
        let mut entry_col_ids: Vec<i64> = idx_cols
            .iter()
            .map(|ic| tbl_cols[ic.read().offset as usize].read().id)
            .collect();
        let primary = tidb_table::tables::scan_from_infos::find_primary_index(table_info);
        let mut pk_cols: Vec<tidb_model::GoShared<tidb_model::IndexColumn>> = Vec::new();
        if table_info.pk_is_handle {
            if let Some(pk) = tbl_cols
                .iter()
                .find(|col| col.read().field_type.has_flag(FieldTypeFlags::PRI_KEY))
            {
                entry_col_ids.push(pk.read().id);
            }
        } else if table_info.is_common_handle {
            if let Some(pk) = &primary {
                for ic in pk.read().columns.iter_deref() {
                    entry_col_ids.push(tbl_cols[ic.read().offset as usize].read().id);
                    pk_cols.push(ic);
                }
            }
        } else {
            entry_col_ids.push(tidb_model::column::EXTRA_HANDLE_ID);
        }
        if entry_col_ids.len() != decode_meta.types.len() {
            return None;
        }

        let mut entry_offsets = Vec::with_capacity(leaf_schema.len());
        for (i, col) in leaf_schema.columns.iter().enumerate() {
            let col_ft = &leaf_types[i];
            if !crate::remote_scan::is_direct_chunk_field_type_supported(col_ft) {
                return None;
            }
            // Prefer a non-prefix entry position matching `col.id` (e.g. if a prefix-indexed
            // column is also part of a full-length handle, while rejecting prefix-indexed
            // clustered CommonHandle PK columns as well).
            let pos = entry_col_ids.iter().enumerate().find_map(|(pos, &id)| {
                if id != col.id {
                    return None;
                }
                if pos < idx_cols.len() {
                    if idx_cols[pos].read().length != tidb_datatype::UNSPECIFIED_LENGTH {
                        return None;
                    }
                } else if pk_cols
                    .get(pos - idx_cols.len())
                    .is_some_and(|ic| ic.read().length != tidb_datatype::UNSPECIFIED_LENGTH)
                {
                    return None;
                }
                let entry_ft = &decode_meta.types[pos];
                if entry_ft.code() != col_ft.code()
                    || entry_ft.is_unsigned() != col_ft.is_unsigned()
                {
                    return None;
                }
                Some(pos)
            })?;
            entry_offsets.push(pos);
        }

        Some(Self {
            decode_meta,
            entry_offsets,
            leaf_schema,
            leaf_types,
        })
    }

    fn decode(
        &self,
        ctx: &crate::StmtContext,
        flat_buf: &[u8],
        flat_spans: &[(u32, u32, u32)],
    ) -> Option<Chunk> {
        let n_rows = flat_spans.len();
        let mut chunk = Chunk::new_chunk_with_capacity(&self.leaf_types, n_rows);
        if n_rows == 0 {
            return Some(chunk);
        }
        if self.leaf_types.is_empty() {
            chunk.set_num_virtual_rows(n_rows);
            return Some(chunk);
        }
        let handle_status = if !self.decode_meta.common_handle
            && self
                .decode_meta
                .types
                .get(self.decode_meta.index_columns)
                .is_some_and(FieldType::is_unsigned)
        {
            tidb_tablecodec::HandleStatus::Unsigned
        } else {
            tidb_tablecodec::HandleStatus::Default
        };
        let zone = ctx.session_zone();
        for &(k_off, v_off, v_end) in flat_spans {
            let raw_key = &flat_buf[k_off as usize..v_off as usize];
            let raw_val = &flat_buf[v_off as usize..v_end as usize];
            let values = tidb_tablecodec::decode_index_kv_refs(
                self.decode_meta.use_new_collation,
                raw_key,
                raw_val,
                self.decode_meta.index_columns,
                handle_status,
                &self.decode_meta.column_infos,
            )
            .ok()?;
            for (dst_col, &entry_off) in self.entry_offsets.iter().enumerate() {
                let encoded = values.get(entry_off)?;
                let datum = tidb_tablecodec::decode_column_value(
                    encoded,
                    &self.decode_meta.types[entry_off],
                    Some(&zone),
                )
                .ok()?;
                chunk.append_datum(dst_col, &datum);
            }
        }
        Some(chunk)
    }
}

enum IndexSubplanKind {
    /// 0-byte `CountOnly` scan (`COUNT(*)` / `COUNT(1)` / `COUNT(not_null_col)` or 0-col scan).
    CountOnlySubplan,
    /// Covering `[IndexScan]` decoding only `output_offsets` directly into `Chunk`.
    DirectIndexLeaf(IndexLeafDecodeSpec),
    /// Covering `IndexScan -> (Selection | Projection | Agg | Limit | TopN)+`.
    GeneralIndexSubplan(IndexLeafDecodeSpec),
}

/// Pre-validated zero-protobuf local covering-index subplan specification.
pub(crate) struct LocalIndexSubplan {
    kind: IndexSubplanKind,
}

impl LocalIndexSubplan {
    pub(crate) fn build(
        table_info: &tidb_model::TableInfo,
        index_info: &tidb_model::IndexInfo,
        use_new_collation: bool,
        index_plan: &PhysicalPlan,
        output_offsets: &[u32],
        meta: &ExecutorMeta,
    ) -> Option<Self> {
        if index_info.global
            || index_info.mv_index
            || !index_info.condition_expr_string.is_empty()
            || table_info.temp_table_type != tidb_model::TempTableType::NONE
            || table_info.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
            || table_info.partition.is_some()
        {
            return None;
        }
        let plans = tidb_planner_core_operator_physicalop::flatten_list_push_down_plan(index_plan);
        if !matches!(plans.first().copied(), Some(PhysicalPlan::IndexScan(_))) {
            return None;
        }
        if !crate::driver::physical_builder::can_build_local_pushed_subplan(&plans) {
            return None;
        }
        let root_schema = plans.last()?.schema()?;
        if output_offsets.len() != meta.ret_field_types().len()
            || output_offsets
                .iter()
                .any(|&off| (off as usize) >= root_schema.len())
        {
            return None;
        }
        let scan_schema = plans[0].schema_shared()?.clone();
        if scan_schema.is_empty()
            || (plans.len() == 1 && output_offsets.is_empty())
            || is_pure_not_null_count_subplan(&plans)
        {
            return Some(Self {
                kind: IndexSubplanKind::CountOnlySubplan,
            });
        }
        if plans.len() == 1 {
            let projected_cols: Vec<Column> = output_offsets
                .iter()
                .map(|&off| scan_schema.columns[off as usize].clone())
                .collect();
            let projected_schema = Arc::new(Schema {
                columns: projected_cols.into(),
                ..Schema::default()
            });
            let leaf = IndexLeafDecodeSpec::build(
                table_info,
                index_info,
                use_new_collation,
                projected_schema,
                meta.ret_field_types().to_vec(),
            )?;
            return Some(Self {
                kind: IndexSubplanKind::DirectIndexLeaf(leaf),
            });
        }
        let scan_types = schema_field_types(&scan_schema)?;
        let leaf = IndexLeafDecodeSpec::build(
            table_info,
            index_info,
            use_new_collation,
            scan_schema,
            scan_types,
        )?;
        Some(Self {
            kind: IndexSubplanKind::GeneralIndexSubplan(leaf),
        })
    }

    pub(crate) fn preferred_scan_mode(&self) -> tidb_kv::LocalFastScanMode {
        match &self.kind {
            IndexSubplanKind::CountOnlySubplan => tidb_kv::LocalFastScanMode::CountOnly,
            IndexSubplanKind::DirectIndexLeaf(_) | IndexSubplanKind::GeneralIndexSubplan(_) => {
                tidb_kv::LocalFastScanMode::KeysAndValues
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_from_scan(
        &self,
        ctx: &crate::StmtContext,
        plans: &[&PhysicalPlan],
        output_offsets: &[u32],
        out_types: &[FieldType],
        count: u64,
        flat_buf: &[u8],
        flat_spans: &[(u32, u32, u32)],
    ) -> Result<Option<Chunk>, ExecError> {
        let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
        let mut out = match &self.kind {
            IndexSubplanKind::DirectIndexLeaf(leaf) => {
                return Ok(leaf.decode(ctx, flat_buf, flat_spans));
            }
            IndexSubplanKind::CountOnlySubplan => {
                let Ok(rows) = usize::try_from(count) else {
                    return Ok(None);
                };
                if plans.len() == 1 {
                    let mut c = Chunk::new_chunk_with_capacity(&[], 0);
                    c.set_num_virtual_rows(rows);
                    return Ok(Some(c));
                }
                let mut empty_chunk = Chunk::new_chunk_with_capacity(&[], 0);
                empty_chunk.set_num_virtual_rows(rows);
                let leaf_meta = ExecutorMeta::new(
                    Schema::default(),
                    i64::from(plans[0].id()),
                    init_cap,
                    max_chunk_size,
                );
                let leaf_exec = LocalChunkSourceExec::new(leaf_meta, empty_chunk);
                let Some(c) = run_subplan_to_chunk(plans, leaf_exec, ctx)? else {
                    return Ok(None);
                };
                c
            }
            IndexSubplanKind::GeneralIndexSubplan(leaf) => {
                let Some(leaf_chunk) = leaf.decode(ctx, flat_buf, flat_spans) else {
                    return Ok(None);
                };
                let leaf_meta = ExecutorMeta::new_with_types(
                    Arc::clone(&leaf.leaf_schema),
                    Arc::from(leaf.leaf_types.as_slice()),
                    i64::from(plans[0].id()),
                    init_cap,
                    max_chunk_size,
                );
                let leaf_exec = LocalChunkSourceExec::new(leaf_meta, leaf_chunk);
                let Some(c) = run_subplan_to_chunk(plans, leaf_exec, ctx)? else {
                    return Ok(None);
                };
                c
            }
        };
        let is_identity = out.num_cols() == output_offsets.len()
            && output_offsets
                .iter()
                .copied()
                .enumerate()
                .all(|(i, off)| off as usize == i);
        if !is_identity {
            if output_offsets
                .iter()
                .any(|&off| (off as usize) >= out.num_cols())
            {
                return Ok(None);
            }
            if output_offsets.is_empty() {
                let rows = out.num_rows();
                out = Chunk::new_chunk_with_capacity(&[], 0);
                out.set_num_virtual_rows(rows);
            } else {
                let idxs: Vec<usize> = output_offsets.iter().map(|&o| o as usize).collect();
                out = out.prune(&idxs);
            }
        }
        if out.num_cols() != out_types.len() {
            return Ok(None);
        }
        Ok(Some(out))
    }
}

#[cfg(test)]
mod sql_subplan_tests {
    use std::collections::BTreeMap;
    use std::ops::Bound;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use tidb_datatype::Datum;
    use tidb_infoschema::{SessionExtendedInfoSchema, TableEntry};
    use tidb_kv::cluster_storage::{ClusterSnapshot, SnapshotPairs};
    use tidb_kv::storage::StorageError;
    use tidb_kv::{
        Key, LocalFastBatchGetResult, LocalFastExecStats, LocalFastLookupResult, LocalFastScanMode,
        LocalFastScanResult,
    };
    use tidb_store_driver_txn::cluster_storage::{ClusterTableStorage, MutationBuffer};
    use tidb_store_driver_txn::cluster_storage_test_util::UnistoreCoprocessor;

    #[derive(Debug)]
    struct FixedTsSnapshot {
        ts: u64,
        data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    }

    impl ClusterSnapshot for FixedTsSnapshot {
        fn start_ts(&self) -> u64 {
            self.ts
        }

        fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(self.data.get(key.as_bytes()).cloned())
        }

        fn scan(
            &self,
            start: &Key,
            end: &Key,
            limit: Option<usize>,
        ) -> Result<SnapshotPairs, StorageError> {
            let iter = self.data.range::<[u8], _>((
                Bound::Included(start.as_bytes()),
                if end.as_bytes().is_empty() {
                    Bound::Unbounded
                } else {
                    Bound::Excluded(end.as_bytes())
                },
            ));
            let pairs: Vec<_> = match limit {
                Some(n) => iter
                    .take(n)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                None => iter
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            };
            Ok(pairs)
        }
    }

    /// Differential spy `Client`: answers `try_scan_local_fast` and
    /// `try_scan_and_get_local_fast` directly from an in-memory KV BTreeMap
    /// (mimicking CSE's `try_scan_sync` and schema-agnostic `try_scan_and_get_sync`),
    /// and delegates `send()` to `UnistoreCoprocessor` when local direct read is
    /// disabled or forced to miss.
    struct SpyLocalFastClient {
        data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
        cop: UnistoreCoprocessor,
        force_miss: AtomicBool,
        fast_scans: AtomicUsize,
        fast_lookups: AtomicUsize,
        cop_sends: AtomicUsize,
    }

    impl std::fmt::Debug for SpyLocalFastClient {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("SpyLocalFastClient")
        }
    }

    impl SpyLocalFastClient {
        fn new(data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>) -> Self {
            let rows_data = Arc::clone(&data);
            let cop = UnistoreCoprocessor::new(move |_| {
                rows_data
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            });
            Self {
                data,
                cop,
                force_miss: AtomicBool::new(false),
                fast_scans: AtomicUsize::new(0),
                fast_lookups: AtomicUsize::new(0),
                cop_sends: AtomicUsize::new(0),
            }
        }

        fn reset_counts(&self) {
            self.fast_scans.store(0, Ordering::Relaxed);
            self.fast_lookups.store(0, Ordering::Relaxed);
            self.cop_sends.store(0, Ordering::Relaxed);
        }
    }

    impl tidb_kv::Client for SpyLocalFastClient {
        fn send(&self, request: &tidb_kv::TransportRequest) -> Box<dyn tidb_kv::Response + Send> {
            self.cop_sends.fetch_add(1, Ordering::Relaxed);
            self.cop.send(request)
        }

        fn is_request_type_supported(&self, request_type: i64, sub_type: i64) -> bool {
            self.cop.is_request_type_supported(request_type, sub_type)
        }

        fn try_scan_local_fast(
            &self,
            ranges: &[(&[u8], &[u8])],
            start_ts: u64,
            desc: bool,
            mode: LocalFastScanMode,
            max_rows: usize,
            _max_execution_duration_ms: u64,
            _resource_group_name: &str,
            _request_source: &str,
        ) -> Option<LocalFastScanResult> {
            if self.force_miss.load(Ordering::Relaxed) || matches!(start_ts, 0 | u64::MAX) {
                return None;
            }
            let ordered_ranges: Vec<(&[u8], &[u8])> = if desc {
                ranges.iter().rev().copied().collect()
            } else {
                ranges.to_vec()
            };
            let mut entries: Vec<(&[u8], &[u8])> = Vec::new();
            for (s, e) in ordered_ranges {
                let iter = self.data.range::<[u8], _>((
                    Bound::Included(s),
                    if e.is_empty() {
                        Bound::Unbounded
                    } else {
                        Bound::Excluded(e)
                    },
                ));
                if desc {
                    for (k, v) in iter.rev() {
                        entries.push((k.as_slice(), v.as_slice()));
                    }
                } else {
                    for (k, v) in iter {
                        entries.push((k.as_slice(), v.as_slice()));
                    }
                }
            }
            if max_rows > 0 && entries.len() > max_rows {
                return None;
            }
            self.fast_scans.fetch_add(1, Ordering::Relaxed);
            let mut res = LocalFastScanResult {
                count: 0,
                keys: Vec::new(),
                pairs: Vec::new(),
                flat_buf: Vec::new(),
                flat_spans: Vec::new(),
                exec_stats: LocalFastExecStats {
                    total_versions: entries.len() as u64,
                    processed_versions: entries.len() as u64,
                    ..Default::default()
                },
            };
            match mode {
                LocalFastScanMode::CountOnly => {
                    res.count = entries.len() as u64;
                }
                LocalFastScanMode::KeysOnly => {
                    res.keys = entries.into_iter().map(|(k, _)| k.to_vec()).collect();
                }
                LocalFastScanMode::ValuesOnly => {
                    for (_, v) in entries {
                        let off = res.flat_buf.len() as u32;
                        res.flat_buf.extend_from_slice(v);
                        let end = res.flat_buf.len() as u32;
                        res.flat_spans.push((off, off, end));
                    }
                }
                LocalFastScanMode::KeysAndValues => {
                    for (k, v) in entries {
                        let k_off = res.flat_buf.len() as u32;
                        res.flat_buf.extend_from_slice(k);
                        let v_off = res.flat_buf.len() as u32;
                        res.flat_buf.extend_from_slice(v);
                        let v_end = res.flat_buf.len() as u32;
                        res.flat_spans.push((k_off, v_off, v_end));
                    }
                }
            }
            Some(res)
        }

        fn try_scan_and_get_local_fast(
            &self,
            scan_ranges: &[(&[u8], &[u8])],
            scan_mode: LocalFastScanMode,
            lock_check_start: &[u8],
            lock_check_end: &[u8],
            start_ts: u64,
            desc: bool,
            keep_order: bool,
            max_rows: usize,
            _max_execution_duration_ms: u64,
            _resource_group_name: &str,
            _request_source: &str,
            map_entry: &mut dyn FnMut(&[u8], &[u8], &mut Vec<u8>) -> bool,
        ) -> Option<LocalFastLookupResult> {
            if self.force_miss.load(Ordering::Relaxed) || matches!(start_ts, 0 | u64::MAX) {
                return None;
            }
            let ordered_ranges: Vec<(&[u8], &[u8])> = if desc {
                scan_ranges.iter().rev().copied().collect()
            } else {
                scan_ranges.to_vec()
            };
            let mut target_entries: Vec<(Vec<u8>, u32)> = Vec::new();
            for (s, e) in ordered_ranges {
                if s < lock_check_start || (!lock_check_end.is_empty() && e > lock_check_end) {
                    return None;
                }
                let iter = self.data.range::<[u8], _>((
                    Bound::Included(s),
                    if e.is_empty() {
                        Bound::Unbounded
                    } else {
                        Bound::Excluded(e)
                    },
                ));
                let collected: Vec<(&[u8], &[u8])> = if desc {
                    iter.rev().map(|(k, v)| (k.as_slice(), v.as_slice())).collect()
                } else {
                    iter.map(|(k, v)| (k.as_slice(), v.as_slice())).collect()
                };
                for (raw_k, raw_v) in collected {
                    let scan_val = if scan_mode == LocalFastScanMode::KeysOnly {
                        &[][..]
                    } else {
                        raw_v
                    };
                    let mut target = Vec::new();
                    if !map_entry(raw_k, scan_val, &mut target) {
                        return None;
                    }
                    if target.as_slice() < lock_check_start
                        || (!lock_check_end.is_empty() && target.as_slice() >= lock_check_end)
                    {
                        return None;
                    }
                    let ord = target_entries.len() as u32;
                    target_entries.push((target, ord));
                }
            }
            if max_rows > 0 && target_entries.len() > max_rows {
                return None;
            }
            target_entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            if target_entries.windows(2).any(|w| w[0].0 == w[1].0) {
                return None;
            }
            let mut flat_buf = Vec::new();
            let mut spans = vec![(0u32, 0u32, 0u32); target_entries.len()];
            for (i, (rk, orig_idx)) in target_entries.iter().enumerate() {
                let rv = self.data.get(rk)?;
                let k_off = flat_buf.len() as u32;
                flat_buf.extend_from_slice(rk);
                let v_off = flat_buf.len() as u32;
                flat_buf.extend_from_slice(rv);
                let v_end = flat_buf.len() as u32;
                let dst = if keep_order { *orig_idx as usize } else { i };
                spans[dst] = (k_off, v_off, v_end);
            }
            self.fast_lookups.fetch_add(1, Ordering::Relaxed);
            Some(LocalFastLookupResult {
                flat_buf,
                flat_spans: spans,
                exec_stats: LocalFastExecStats {
                    total_versions: target_entries.len() as u64 * 2,
                    processed_versions: target_entries.len() as u64 * 2,
                    ..Default::default()
                },
            })
        }

        fn try_batch_get_local_fast(
            &self,
            keys: &[Vec<u8>],
            start_ts: u64,
            _max_execution_duration_ms: u64,
            _resource_group_name: &str,
            _request_source: &str,
            _cancel_signal: Option<&std::sync::atomic::AtomicU32>,
        ) -> Option<LocalFastBatchGetResult> {
            if self.force_miss.load(Ordering::Relaxed) || matches!(start_ts, 0 | u64::MAX) {
                return None;
            }
            let mut pairs = Vec::new();
            for k in keys {
                if let Some(v) = self.data.get(k) {
                    pairs.push((k.clone(), v.clone()));
                }
            }
            Some(LocalFastBatchGetResult {
                pairs,
                exec_stats: LocalFastExecStats::default(),
            })
        }
    }

    fn seed_fixture() -> (
        SessionExtendedInfoSchema,
        ClusterTableStorage,
        Arc<SpyLocalFastClient>,
    ) {
        let mut catalog = tidb_infoschema_perfschema::mock_catalog();
        crate::run_create_table_on(
            "CREATE TABLE t (
                id BIGINT PRIMARY KEY,
                k INT NOT NULL,
                g INT,
                c_bin VARCHAR(32) COLLATE utf8mb4_bin,
                c_nopad VARCHAR(32) COLLATE utf8mb4_0900_bin,
                c_ci VARCHAR(32) COLLATE utf8mb4_general_ci,
                u VARCHAR(16),
                KEY idx_k (k),
                UNIQUE KEY uk_u (u)
            )",
            &mut catalog,
        )
        .expect("create table t");
        crate::run_create_table_on(
            "CREATE TABLE tc (
                p1 VARCHAR(16) NOT NULL,
                p2 INT NOT NULL,
                k INT NOT NULL,
                v INT NOT NULL,
                PRIMARY KEY (p1, p2) CLUSTERED,
                KEY idx_ck (k)
            )",
            &mut catalog,
        )
        .expect("create clustered table tc");

        crate::run_create_table_on(
            "CREATE TABLE tw (p INT, o INT, v INT, PRIMARY KEY (p, o) CLUSTERED)",
            &mut catalog,
        )
        .expect("create tw");
        crate::run_create_table_on(
            "CREATE TABLE tp (id INT PRIMARY KEY, a VARCHAR(20), KEY idx_a (a(3)))",
            &mut catalog,
        )
        .expect("create tp");
        crate::run_create_table_on(
            "CREATE TABLE ty (y YEAR PRIMARY KEY CLUSTERED, k INT, v INT, KEY idx_k (k))",
            &mut catalog,
        )
        .expect("create ty");
        crate::run_create_table_on(
            "CREATE TABLE tpk_prefix (p VARCHAR(32) NOT NULL, k INT NOT NULL, PRIMARY KEY (p(5)) CLUSTERED, KEY idx_kp (k, p(3)))",
            &mut catalog,
        )
        .expect("create tpk_prefix");

        let mut kv_map: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        {
            let (mut stage_store, _, stage_buf) =
                tidb_store_driver_txn::cluster_storage_test_util::storage(&[]);
            let dml_ctx =
                crate::StmtContext::for_dml(false, true, false).with_txn_store(Box::new(stage_store.clone()));
            let TableEntry::Kv(tbl_t) = catalog.get_in("test", "t").unwrap() else {
                panic!("expected kv table t");
            };
            let s_bin = |v: &str| {
                Datum::String(tidb_datatype::StringDatum::new(
                    v,
                    tidb_charset::Collation::Utf8Mb4Bin,
                ))
            };
            let s_nopad = |v: &str| {
                Datum::String(tidb_datatype::StringDatum::new(
                    v,
                    tidb_charset::Collation::Utf8Mb40900Bin,
                ))
            };
            let s_ci = |v: &str| {
                Datum::String(tidb_datatype::StringDatum::new(
                    v,
                    tidb_charset::Collation::Utf8Mb4GeneralCi,
                ))
            };
            let rows_t = [
                [
                    Datum::Int(1),
                    Datum::Int(10),
                    Datum::Int(1),
                    s_bin("a"),
                    s_nopad("a"),
                    s_ci("Abc"),
                    s_bin("u1"),
                ],
                [
                    Datum::Int(2),
                    Datum::Int(20),
                    Datum::Int(1),
                    s_bin("a   "),
                    s_nopad("a   "),
                    s_ci("abc "),
                    s_bin("u2"),
                ],
                [
                    Datum::Int(3),
                    Datum::Int(20),
                    Datum::Int(2),
                    s_bin("b"),
                    s_nopad("b"),
                    s_ci("XYZ"),
                    s_bin("u3"),
                ],
                [
                    Datum::Int(4),
                    Datum::Int(35),
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                    s_bin("u4"),
                ],
            ];
            for row in &rows_t {
                tbl_t
                    .insert_row_with_row_id_checked(&mut stage_store, row, None, 0, &dml_ctx, false)
                    .expect("insert into t");
            }

            let TableEntry::Kv(tbl_tc) = catalog.get_in("test", "tc").unwrap() else {
                panic!("expected kv table tc");
            };
            let rows_tc = [
                [
                    s_bin("alpha"),
                    Datum::Int(1),
                    Datum::Int(100),
                    Datum::Int(7),
                ],
                [
                    s_bin("alpha"),
                    Datum::Int(2),
                    Datum::Int(200),
                    Datum::Int(8),
                ],
                [
                    s_bin("beta"),
                    Datum::Int(1),
                    Datum::Int(150),
                    Datum::Int(9),
                ],
            ];
            for row in &rows_tc {
                tbl_tc
                    .insert_row_with_row_id_checked(&mut stage_store, row, None, 0, &dml_ctx, false)
                    .expect("insert into tc");
            }

            let TableEntry::Kv(tbl_tw) = catalog.get_in("test", "tw").unwrap() else {
                panic!("expected kv table tw");
            };
            for row in [
                [Datum::Int(1), Datum::Int(1), Datum::Int(10)],
                [Datum::Int(1), Datum::Int(2), Datum::Int(20)],
                [Datum::Int(2), Datum::Int(1), Datum::Int(30)],
                [Datum::Int(2), Datum::Int(2), Datum::Int(40)],
            ] {
                tbl_tw
                    .insert_row_with_row_id_checked(&mut stage_store, &row, None, 0, &dml_ctx, false)
                    .expect("insert into tw");
            }

            let TableEntry::Kv(tbl_tp) = catalog.get_in("test", "tp").unwrap() else {
                panic!("expected kv table tp");
            };
            for row in [
                [Datum::Int(1), s_bin("aaaz")],
                [Datum::Int(2), s_bin("aaay")],
                [Datum::Int(3), s_bin("aaaa")],
            ] {
                tbl_tp
                    .insert_row_with_row_id_checked(&mut stage_store, &row, None, 0, &dml_ctx, false)
                    .expect("insert into tp");
            }

            let TableEntry::Kv(tbl_ty) = catalog.get_in("test", "ty").unwrap() else {
                panic!("expected kv table ty");
            };
            for row in [
                [Datum::Int(2026), Datum::Int(10), Datum::Int(99)],
                [Datum::Int(2027), Datum::Int(20), Datum::Int(88)],
            ] {
                tbl_ty
                    .insert_row_with_row_id_checked(&mut stage_store, &row, None, 0, &dml_ctx, false)
                    .expect("insert into ty");
            }

            let TableEntry::Kv(tbl_tpk_prefix) = catalog.get_in("test", "tpk_prefix").unwrap()
            else {
                panic!("expected kv table tpk_prefix");
            };
            for row in [[s_bin("abcdef"), Datum::Int(1)], [s_bin("abcxyz"), Datum::Int(1)]] {
                tbl_tpk_prefix
                    .insert_row_with_row_id_checked(&mut stage_store, &row, None, 0, &dml_ctx, false)
                    .expect("insert into tpk_prefix");
            }

            for (key, maybe_val) in stage_buf.snapshot() {
                if let Some(val) = maybe_val {
                    kv_map.insert(key.as_bytes().to_vec(), val);
                }
            }
        }

        let shared_kv = Arc::new(kv_map);
        let spy = Arc::new(SpyLocalFastClient::new(Arc::clone(&shared_kv)));
        let snap: Arc<dyn ClusterSnapshot> = Arc::new(FixedTsSnapshot {
            ts: 42,
            data: shared_kv,
        });
        let store =
            ClusterTableStorage::new(MutationBuffer::new(), snap).with_client(Arc::clone(&spy) as _);
        (catalog, store, spy)
    }

    #[test]
    fn stage1_and_stage2_local_subplan_matches_coprocessor_oracle_and_kill_switch() {
        static TEST_LOCK: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        struct ResetDirectRead;
        impl Drop for ResetDirectRead {
            fn drop(&mut self) {
                crate::remote_scan::set_local_direct_read_enabled(None);
            }
        }
        let _reset = ResetDirectRead;

        let (catalog, store, spy) = seed_fixture();
        let ctx = crate::StmtContext::for_query().with_txn_store(Box::new(store));

        let queries = [
            // 1. General arithmetic aggregates (SUM(k+1), AVG(k), COUNT(*), MIN, MAX)
            "SELECT COUNT(*), SUM(k + 1), AVG(k), MIN(k * 2), MAX(k + 10) FROM t WHERE id BETWEEN 1 AND 4",
            // 2. Empty range global aggregate
            "SELECT COUNT(*), SUM(k + 1) FROM t WHERE id BETWEEN 100 AND 200",
            // 3. PAD SPACE collation DISTINCT ('a' == 'a   ' -> 1 non-null group + NULL)
            "SELECT COUNT(DISTINCT c_bin) FROM t",
            // 4. NO PAD collation DISTINCT ('a' != 'a   ' -> 2 non-null groups + NULL)
            "SELECT COUNT(DISTINCT c_nopad) FROM t",
            // 5. Case-insensitive + PAD SPACE collation DISTINCT ('Abc' == 'abc ' -> 2 non-null groups)
            "SELECT COUNT(DISTINCT c_ci) FROM t",
            // 6. GROUP BY with trailing Coprocessor group-by columns + expressions
            "SELECT g, COUNT(*), SUM(k + 5) FROM t GROUP BY g ORDER BY g",
            // 7. Pushed Selection + TopN + arithmetic expression on TableReader
            "SELECT id, k + 100 FROM t WHERE k >= 20 ORDER BY k DESC, id ASC LIMIT 2",
            // 8. Covering IndexReader COUNT(*) (0-byte CountOnly scan)
            "SELECT COUNT(*) FROM t USE INDEX (idx_k) WHERE k >= 20",
            // 9. Covering IndexReader with GROUP BY + SUM over index & handle columns
            "SELECT k, COUNT(*), SUM(id) FROM t USE INDEX (idx_k) WHERE k >= 10 GROUP BY k ORDER BY k",
            // 10. Non-unique IndexLookUp with keep_order DESC + table-side Selection + root expr
            "SELECT id, c_nopad, k + 1 FROM t USE INDEX (idx_k) WHERE k BETWEEN 10 AND 35 AND c_nopad <> 'b' ORDER BY k DESC, id DESC",
            // 11. Unique secondary index IndexLookUp (range scan, keep_order ASC)
            "SELECT id, k FROM t USE INDEX (uk_u) WHERE u BETWEEN 'u1' AND 'u4' ORDER BY u ASC",
            // 12. Clustered CommonHandle PK TableReader (forward & reverse)
            "SELECT p1, p2, v + 10 FROM tc WHERE p1 = 'alpha' ORDER BY p2 DESC",
            // 13. Clustered CommonHandle PK IndexLookUp via schema-agnostic scan_and_get (DESC)
            "SELECT p1, p2, v FROM tc USE INDEX (idx_ck) WHERE k >= 100 ORDER BY k DESC",
            // 14. P0-2: Empty-input pushed Partial1 HashAgg must emit 0 rows, not fabricate a spurious row
            "SELECT /*+ HASH_AGG() */ COUNT(*) FROM t WHERE id > 1000",
            "SELECT /*+ HASH_AGG() */ ANY_VALUE(k) FROM t WHERE id > 1000",
            "SELECT /*+ HASH_AGG() */ DISTINCT 1 FROM t WHERE id > 1000",
            // 15. P0-4: 0-column covering index reads (`output_offsets = []`, `scan_schema` non-empty)
            "SELECT 1 FROM t USE INDEX (idx_k) WHERE k >= 10",
            "SELECT 1 FROM t USE INDEX (idx_k) WHERE k >= 10 LIMIT 2",
            "SELECT 1 FROM t USE INDEX (idx_k) GROUP BY k",
            // 16. P1-4: TiDB #41827 YEAR single-column clustered CommonHandle IndexLookUp
            "SELECT y, v FROM ty USE INDEX (idx_k) WHERE k = 10",
        ];

        for sql in queries {
            // Run 1: Local direct subplan / scan_and_get ON
            crate::remote_scan::set_local_direct_read_enabled(Some(true));
            spy.force_miss.store(false, Ordering::Relaxed);
            spy.reset_counts();
            let direct_rows =
                crate::driver::run_select_on(sql, &catalog, &ctx).unwrap_or_else(|e| {
                    panic!("direct execution failed for `{sql}`: {e:?}");
                });
            let fast_total =
                spy.fast_scans.load(Ordering::Relaxed) + spy.fast_lookups.load(Ordering::Relaxed);
            let cop_on_direct = spy.cop_sends.load(Ordering::Relaxed);
            assert!(
                fast_total > 0 && cop_on_direct == 0,
                "expected 100% local fast execution for `{sql}`, got fast={fast_total}, cop={cop_on_direct}"
            );

            // Run 2: Kill-switch OFF -> authoritative Unistore Coprocessor oracle
            crate::remote_scan::set_local_direct_read_enabled(Some(false));
            spy.reset_counts();
            let cop_rows =
                crate::driver::run_select_on(sql, &catalog, &ctx).unwrap_or_else(|e| {
                    panic!("coprocessor execution failed for `{sql}`: {e:?}");
                });
            assert_eq!(
                spy.fast_scans.load(Ordering::Relaxed) + spy.fast_lookups.load(Ordering::Relaxed),
                0,
                "kill-switch must disable local fast reads for `{sql}`"
            );
            assert!(
                spy.cop_sends.load(Ordering::Relaxed) > 0,
                "kill-switch must route `{sql}` to Coprocessor"
            );
            assert_eq!(
                direct_rows, cop_rows,
                "differential oracle mismatch between local subplan and Coprocessor for `{sql}`"
            );

            // Run 3: Probe-before-Emit cache miss fallback (`force_miss = true`)
            crate::remote_scan::set_local_direct_read_enabled(Some(true));
            spy.force_miss.store(true, Ordering::Relaxed);
            spy.reset_counts();
            let fallback_rows =
                crate::driver::run_select_on(sql, &catalog, &ctx).unwrap_or_else(|e| {
                    panic!("cache-miss fallback failed for `{sql}`: {e:?}");
                });
            assert!(
                spy.cop_sends.load(Ordering::Relaxed) > 0,
                "cache miss must fall back cleanly to Coprocessor for `{sql}`"
            );
            assert_eq!(
                fallback_rows, cop_rows,
                "cache-miss fallback mismatch for `{sql}`"
            );
        }

        // P0-3 & P1-5: Partitioned TopN, prefix-order Limit, and clustered prefix-PK index reads
        // must match the Coprocessor oracle identically (falling back safely when unsupported locally).
        let guarded_fallback_queries = [
            "SELECT p, o, v FROM (SELECT p, o, v, ROW_NUMBER() OVER (PARTITION BY p ORDER BY o DESC) AS rn FROM tw) s WHERE rn <= 1 ORDER BY p",
            "SELECT a FROM tp ORDER BY a LIMIT 2",
            "SELECT p, k FROM tpk_prefix USE INDEX (idx_kp) WHERE k = 1 ORDER BY p",
        ];
        for sql in guarded_fallback_queries {
            crate::remote_scan::set_local_direct_read_enabled(Some(true));
            spy.force_miss.store(false, Ordering::Relaxed);
            let direct_rows =
                crate::driver::run_select_on(sql, &catalog, &ctx).unwrap_or_else(|e| {
                    panic!("direct-enabled execution failed for `{sql}`: {e:?}");
                });
            crate::remote_scan::set_local_direct_read_enabled(Some(false));
            let cop_rows =
                crate::driver::run_select_on(sql, &catalog, &ctx).unwrap_or_else(|e| {
                    panic!("coprocessor oracle failed for `{sql}`: {e:?}");
                });
            assert_eq!(
                direct_rows, cop_rows,
                "guarded fallback oracle mismatch for `{sql}`"
            );
        }
    }

    #[test]
    fn param_marker_count_is_not_rewritten_to_count_star() {
        let mut param_const = tidb_expr::constant::Constant::new_one();
        param_const.param_marker = Some(tidb_expr::constant::ParamMarker { order: 0 });
        let mut func = tidb_expression_aggregation::AggFuncDesc::new(
            &crate::StmtContext::default(),
            "count",
            vec![tidb_expr::expression::Expression::Constant(param_const)],
            false,
        )
        .expect("count agg desc");
        func.mode = tidb_expression_aggregation::AggFunctionMode::Partial1;

        let ts = tidb_planner_core_operator_physicalop::PhysicalPlan::TableScan(Default::default());
        let mut agg = tidb_planner_core_operator_physicalop::PhysicalStreamAgg::default();
        agg.agg_funcs = vec![func].into();
        let agg_plan = tidb_planner_core_operator_physicalop::PhysicalPlan::StreamAgg(
            tidb_planner_core_operator_physicalop::PlanBox::new(agg),
        );
        assert!(
            !super::is_pure_not_null_count_subplan(&[&ts, &agg_plan]),
            "COUNT(?) with param_marker must never be treated as COUNT(*)"
        );
    }
}
