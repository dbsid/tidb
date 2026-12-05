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

//! Go `pkg/executor/point_get.go`: `PointGetExecutor`, one row read by its
//! handle, or by the handle a unique index entry names, with the lock a
//! locking read takes and the inconsistency a missing row reports; and the
//! row decoding `DecodeRowValToChunk` / `fillRowChecksum` share with
//! `BatchPointGetExec`.

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::schema::Schema;
use tidb_table::tables::{TableCommon, TableHandle};

use crate::access_path::{HandleOutputColumn, PointLock};

/// Go `isCommonHandleRead`: a clustered PRIMARY has metadata but no separate
/// index entries; its values encode the record handle itself.
pub(crate) fn is_common_handle_read(table: &TableCommon, index_id: i64) -> bool {
    !table.common_handle_offsets().is_empty()
        && table.plan_indexes().any(|index| index.read().id == index_id && index.clustered_primary)
}

/// Go `tblInfo.GetPartitionInfo().IDsInDDLToIgnore()`; empty for an
/// unpartitioned table.
pub(crate) fn ids_in_ddl_to_ignore(table: &TableCommon) -> Vec<i64> {
    match table.meta().read().get_partition_info() {
        Some(partition) => partition.read().ids_in_ddl_to_ignore().snapshot(),
        None => Vec::new(),
    }
}

/// Go `idxInfo.Global`.
pub(crate) fn index_is_global(table: &TableCommon, index_id: i64) -> bool {
    table.meta().read().find_index_by_id(index_id).is_some_and(|index| index.read().global)
}

/// Go `matchPartitionNames(pid, partitionNames, pi)` for a global index
/// entry; a local entry carries no partition and is already confined.
pub(crate) fn match_partition_names(allowed: Option<&[i64]>, partition: Option<i64>) -> bool {
    match (allowed, partition) {
        (Some(allowed), Some(id)) => allowed.contains(&id),
        _ => true,
    }
}

/// Go `DecodeRowValToChunk` + `fillRowChecksum` for one row: the physical
/// plan's output columns of `row`, the row `handle` names on `physical_id`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_point_row(
    table: &TableCommon,
    output_columns: &[HandleOutputColumn],
    physical_id: Option<i64>,
    decode_context: &tidb_table::tables::RowDecodeContext,
    req: &mut Chunk,
    handle: &TableHandle,
    row: &[Datum],
    stored_value: &[u8],
) -> Result<(), ExecError> {
    for (output, source) in output_columns.iter().copied().enumerate() {
        match source {
            HandleOutputColumn::Stored(source) => {
                // The physical schema may request a hidden generated column
                // for an UPDATE/index key. Stored offsets address the full
                // decoded row, not the wildcard's visible-column prefix.
                let value = row
                    .get(source)
                    .ok_or_else(|| ExecError::unsupported("point-get output column is outside the row"))?;
                req.append_datum(output, value);
            }
            HandleOutputColumn::ExtraHandle => match handle {
                TableHandle::Int(value) => req.append_datum(output, &Datum::Int(*value)),
                _ => return Err(ExecError::unsupported("an extra row handle is not an integer handle")),
            },
            HandleOutputColumn::PhysicalTableId => {
                let physical_id = physical_id
                    .or_else(|| match table.record_physical_ids().as_slice() {
                        [id] => Some(*id),
                        _ => None,
                    })
                    .ok_or_else(|| ExecError::internal("physical-table ID output lost its record partition"))?;
                req.append_int64(output, physical_id);
            }
            HandleOutputColumn::RowChecksum => {
                let checksum = tidb_table::tables::fill_row_checksum(table, handle, stored_value, decode_context)
                    .map_err(ExecError::from)?;
                req.append_datum(output, &checksum);
            }
        }
    }
    Ok(())
}

/// Go `PointGetExecutor`.
pub struct PointGetExecutor {
    meta: ExecutorMeta,
    /// Go `tblInfo` with its columns and indexes.
    table: TableCommon,
    /// The snapshot this reader reads (Go's `txn` / `snapshot`).
    store: Box<dyn tidb_kv::storage::TableStorage>,
    /// Go `handle`, set by a handle plan.
    handle: Option<TableHandle>,
    /// Go `idxInfo`'s id and `idxVals`, set by a unique-index plan.
    idx: Option<(i64, Vec<Datum>)>,
    /// Go `partitionNames` resolved to physical ids.
    partition_names: Option<Vec<i64>>,
    /// Go `lock` with its `lockWaitTime`.
    lock: Option<PointLock>,
    /// Go `!StmtCtx.WeakConsistency`: the reporter a missing row answers.
    consistency_report: Option<crate::admin_check::ReportContext>,
    /// The plan's output columns (Go `Schema()` / `columns`).
    output_columns: Vec<HandleOutputColumn>,
    /// The statement's row-decode flags and time zone (Go `rowDecoder`'s).
    decode_context: tidb_table::tables::RowDecodeContext,
    /// Compiled output slots for the direct Row V2 path.
    projection: Option<std::sync::Arc<tidb_table::tables::PreparedPointGetRowDecoder>>,
    /// Go `done`.
    done: bool,
    produced: tidb_executor_internal_exec::RowCount,
}

impl PointGetExecutor {
    /// Go `buildPointGet` over a handle plan.
    #[must_use]
    pub(crate) fn new_by_handle(
        meta: ExecutorMeta,
        table: TableCommon,
        store: Box<dyn tidb_kv::storage::TableStorage>,
        handle: TableHandle,
        output_columns: Vec<HandleOutputColumn>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self::new(meta, table, store, Some(handle), None, output_columns, decode_context)
    }

    /// Go `buildPointGet` over a unique-index plan.
    #[must_use]
    pub(crate) fn new_by_unique_index(
        meta: ExecutorMeta,
        table: TableCommon,
        store: Box<dyn tidb_kv::storage::TableStorage>,
        index_id: i64,
        index_values: Vec<Datum>,
        output_columns: Vec<HandleOutputColumn>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self::new(meta, table, store, None, Some((index_id, index_values)), output_columns, decode_context)
    }

    fn new(
        meta: ExecutorMeta,
        table: TableCommon,
        store: Box<dyn tidb_kv::storage::TableStorage>,
        handle: Option<TableHandle>,
        idx: Option<(i64, Vec<Datum>)>,
        output_columns: Vec<HandleOutputColumn>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        let projection = if output_columns.len() <= 16 {
            let mut buf = [0usize; 16];
            let mut all_stored = true;
            for (i, output) in output_columns.iter().enumerate() {
                match output {
                    HandleOutputColumn::Stored(offset) => buf[i] = *offset,
                    _ => {
                        all_stored = false;
                        break;
                    }
                }
            }
            all_stored
                .then(|| table.point_row_projection(&buf[..output_columns.len()]))
                .flatten()
        } else {
            output_columns
                .iter()
                .map(|output| match output {
                    HandleOutputColumn::Stored(offset) => Some(*offset),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
                .and_then(|offsets| table.point_row_projection(&offsets))
        };
        Self {
            meta,
            table,
            store,
            handle,
            idx,
            partition_names: None,
            lock: None,
            consistency_report: None,
            output_columns,
            decode_context,
            projection,
            done: false,
            produced: tidb_executor_internal_exec::RowCount::default(),
        }
    }

    /// Go `partitionNames`: a global index entry whose row lives elsewhere
    /// answers nothing.
    #[must_use]
    pub(crate) fn with_partition_names(mut self, ids: Option<Vec<i64>>) -> Self {
        self.partition_names = ids;
        self
    }

    /// Go `lock`: the index and record keys this read names are locked
    /// inside `Next`.
    #[must_use]
    pub(crate) fn with_lock(mut self, lock: Option<PointLock>) -> Self {
        self.lock = lock;
        self
    }

    /// Go `!StmtCtx.WeakConsistency`: the reporter a missing row answers.
    #[must_use]
    pub(crate) fn with_consistency_report(mut self, report: Option<crate::admin_check::ReportContext>) -> Self {
        self.consistency_report = report;
        self
    }

    /// The live count of rows this executor produced.
    #[must_use]
    pub fn produced_rows(&self) -> tidb_executor_internal_exec::RowCount {
        self.produced.clone()
    }

    /// Go `Next`'s unique-index half: the handle the entry names, with the
    /// index key it was read under (none for a clustered PRIMARY), or no row.
    fn handle_from_index(
        &mut self,
        index_id: i64,
        index_values: &[Datum],
    ) -> Result<Option<(TableHandle, Option<Vec<u8>>)>, ExecError> {
        let zone = self.decode_context.zone().clone();
        if is_common_handle_read(&self.table, index_id) {
            // Go `EncodeUniqueIndexValuesForKey`: a NULL value names no row.
            if index_values.iter().any(Datum::is_null) {
                return Ok(None);
            }
            let handle = self
                .table
                .common_handle_from_values(index_values, &zone)
                .map_err(|error| ExecError::unsupported(format!("common primary key encoding failed: {error:?}")))?;
            return Ok(Some((handle, None)));
        }
        // Go `EncodeUniqueIndexKey`.
        let idx_keys = match self.table.encode_unique_index_key(index_id, index_values, &zone) {
            Ok(keys) => Some(keys),
            Err(error) if self.lock.is_some() => {
                return Err(ExecError::unsupported(format!("unique index key encoding failed: {error:?}")));
            }
            Err(_) => None,
        };
        let ignored = if index_is_global(&self.table, index_id) {
            ids_in_ddl_to_ignore(&self.table)
        } else {
            Vec::new()
        };
        // Go: under repeatable read, a global-index key whose snapshot entry
        // already belongs to a partition the running DDL hides
        // (`IDsInDDLToIgnore`) is not locked; under read committed the
        // locking read always runs.
        if !ignored.is_empty() && self.lock.as_ref().is_some_and(|lock| !lock.read_committed) {
            let snapshot = self
                .table
                .lookup_unique_with_partition(&mut *self.store, index_id, index_values, &zone)
                .map_err(|error| ExecError::unsupported(format!("unique index lookup failed: {error:?}")))?;
            if snapshot.is_some_and(|(_, partition)| partition.is_some_and(|pid| ignored.contains(&pid))) {
                return Ok(None);
            }
        }
        // Go: repeatable read locks the index key whether or not it exists
        // (`lockKeyIfNeeded`) and reads it from the lock cache; read
        // committed locks it only if it exists (`lockKeyIfExists`).
        if let (Some(lock), Some(keys)) = (self.lock.clone(), idx_keys.as_ref()) {
            lock.lock(&mut *self.store, keys, lock.read_committed)?;
        }
        let idx_key = idx_keys.and_then(|keys| keys.into_iter().next()).map(|key| key.as_bytes().to_vec());
        let found = self
            .table
            .lookup_unique_with_partition(&mut *self.store, index_id, index_values, &zone)
            .map_err(|error| ExecError::unsupported(format!("unique index lookup failed: {error:?}")))?;
        if found.is_some() {
            // Go: "The injection is used to simulate following scenario: 1.
            // Session A create a point get query but pause before second time
            // `GET` kv from backend 2. Session B create an UPDATE query to
            // update the record that will be obtained in step 1 3. Then point
            // get retrieve data from backend after step 2 finished". Go closes
            // the channel the statement's ctx carries; here the test registers
            // that signal as step1's call.
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pointGetRepeatableReadTest-step1", |_| {
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/pointGetRepeatableReadTest-step1", &mut ());
                // Go: "Wait `UPDATE` finished".
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pointGetRepeatableReadTest-step2", |_| {});
            });
        }
        // Go `checkGlobalIndexPartition`: the entry's partition must be one
        // the statement names and one the running DDL does not hide.
        Ok(found
            .filter(|(_, partition)| {
                match_partition_names(self.partition_names.as_deref(), *partition)
                    && !partition.is_some_and(|pid| ignored.contains(&pid))
            })
            .map(|(handle, _)| (handle, idx_key)))
    }

    /// Go `ReportLookupInconsistent(ctx, 1, 0, []Handle{e.handle},
    /// []Handle{e.handle}, []RecordData{{}})`.
    fn report_missing_row(
        &self,
        report: &crate::admin_check::ReportContext,
        index_id: i64,
        handle: &TableHandle,
        record_key: Option<Vec<u8>>,
        idx_key: Option<Vec<u8>>,
    ) -> ExecError {
        let kv_handle = match crate::admin_check::kv_handle_of(handle) {
            Ok(handle) => handle,
            Err(error) => return ExecError::unsupported(format!("{error:?}")),
        };
        let Some(index) = self.table.plan_indexes().find(|index| index.read().id == index_id) else {
            return ExecError::internal("a unique-index point get lost its index");
        };
        let tbl = self.table.meta().read().clone();
        let idx = index.read().clone();
        let handle_encode = |_: &tidb_kv::Handle| record_key.clone();
        let index_encode = |_: &tidb_logutil_consistency::RecordData| idx_key.clone();
        let reporter = tidb_logutil_consistency::Reporter {
            handle_encode: &handle_encode,
            index_encode: Some(&index_encode),
            tbl: &tbl,
            idx: &idx,
            enable_redact_log: report.enable_redact_log.clone(),
            storage: report.storage.clone(),
        };
        let empty = tidb_logutil_consistency::RecordData { handle: kv_handle.clone(), values: Vec::new() };
        let handles = [kv_handle];
        ExecError::from(reporter.report_lookup_inconsistent(1, 0, &handles, &handles, &[empty]))
    }
}

impl PointGetExecutor {
    fn next_with_lock_keys(
        &mut self,
        req: &mut Chunk,
        build_lock_keys: impl FnOnce(&TableCommon, &TableHandle) -> Option<Vec<tidb_kv::Key>>,
    ) -> Result<(), ExecError> {
        req.reset();
        if std::mem::replace(&mut self.done, true) {
            return Ok(());
        }
        let mut idx_key = None;
        let handle = match self.idx.clone() {
            None => {
                // Go: a handle read of a partition the running DDL hides
                // (`IDsInDDLToIgnore`) finds no row.
                let ignored = ids_in_ddl_to_ignore(&self.table);
                if !ignored.is_empty() {
                    let kept: Vec<i64> =
                        self.table.record_physical_ids().into_iter().filter(|id| !ignored.contains(id)).collect();
                    if kept.is_empty() {
                        return Ok(());
                    }
                    self.table.restrict_read_to_partitions(&kept);
                }
                self.handle.clone().ok_or_else(|| ExecError::unsupported("a point get lost its retained handle"))?
            }
            Some((index_id, index_values)) => match self.handle_from_index(index_id, &index_values)? {
                Some((handle, key)) => {
                    idx_key = key;
                    handle
                }
                None => return Ok(()),
            },
        };
        // Go `getAndLock`: "Lock the key before get in RR isolation, then get
        // will get the value from the cache"; read committed locks the key
        // only if it exists (`lockKeyIfExists`). Unlocked reads skip building
        // `record_lock_keys` so `Table::stored_record` encodes the row key once.
        let record_keys = if let Some(lock) = self.lock.clone() {
            let record_keys = build_lock_keys(&self.table, &handle);
            if let Some(keys) = record_keys.as_ref() {
                lock.lock(&mut *self.store, keys, lock.read_committed)?;
            }
            record_keys
        } else {
            None
        };
        let value = self
            .table
            .stored_record(&mut *self.store, &handle)
            .map_err(ExecError::from)?
            .map(|(_, bytes)| bytes);
        let Some(value) = value else {
            // Go: a unique index entry that is not a clustered PRIMARY named
            // a row the table does not hold.
            if let (Some((index_id, _)), Some(report)) = (&self.idx, &self.consistency_report) {
                if !is_common_handle_read(&self.table, *index_id) {
                    let record_key = record_keys
                        .or_else(|| self.table.record_lock_keys(std::slice::from_ref(&handle), None))
                        .and_then(|keys| keys.into_iter().next())
                        .map(|key| key.as_bytes().to_vec());
                    return Err(self.report_missing_row(report, *index_id, &handle, record_key, idx_key));
                }
            }
            return Ok(());
        };
        self.table.note_keys_read(1).map_err(ExecError::from)?;
        if let Some(projection) = &self.projection {
            if projection.try_append_v2_row(&value, req).map_err(ExecError::from)? {
                self.produced.set(self.produced.get() + 1);
                return Ok(());
            }
        }
        let row = tidb_table::tables::PointRowDecoder::new(&self.table)
            .decode(&self.table, &handle, &value, &self.decode_context)
            .map_err(ExecError::from)?;
        append_point_row(&self.table, &self.output_columns, None, &self.decode_context, req, &handle, &row, &value)?;
        self.produced.set(self.produced.get() + 1);
        Ok(())
    }
}

impl Executor for PointGetExecutor {
    fn open(&mut self) -> Result<(), ExecError> {
        self.done = false;
        self.produced.set(0);
        Ok(())
    }

    /// Go `PointGetExecutor.Next`.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        self.next_with_lock_keys(req, |table, handle| {
            table.record_lock_keys(std::slice::from_ref(handle), None)
        })
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.done = true;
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

    fn table_access(&mut self) -> Option<&mut dyn tidb_executor_internal_exec::table_access::TableAccess> {
        Some(self)
    }
}

/// A point get refuses every offer by taking the fail-closed defaults: its
/// key is fixed by the statement text and nothing is scanned.
impl tidb_executor_internal_exec::table_access::TableAccess for PointGetExecutor {}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_executor_internal_exec::{Executor, ExecutorMeta};
    use tidb_expr::column::Column;
    use tidb_expr::schema::Schema;
    use tidb_kv::storage::{MemTableStorage, StorageError, StorageIterator, TableStorage};
    use tidb_kv::transaction::LockWaitTime;
    use tidb_kv::{Key, LockCtx};
    use tidb_table::tables::{RowDecodeContext, TableCommon, TableHandle};

    use super::{HandleOutputColumn, PointGetExecutor, PointLock};

    #[derive(Clone, Debug)]
    struct RecordingStorage {
        inner: MemTableStorage,
        events: Arc<Mutex<Vec<(&'static str, Vec<u8>, bool)>>>,
    }

    impl TableStorage for RecordingStorage {
        fn get(&mut self, key: &Key) -> Result<Vec<u8>, StorageError> {
            self.events
                .lock()
                .unwrap()
                .push(("get", key.as_bytes().to_vec(), false));
            self.inner.get(key)
        }

        fn set(&mut self, key: Key, value: Vec<u8>) -> Result<(), StorageError> {
            self.inner.set(key, value)
        }

        fn delete(&mut self, key: Key) -> Result<(), StorageError> {
            self.inner.delete(key)
        }

        fn iter(
            &mut self,
            start: Option<&Key>,
            upper_bound: Option<&Key>,
        ) -> Result<Box<dyn StorageIterator>, StorageError> {
            self.inner.iter(start, upper_bound)
        }

        fn key_count(&self) -> usize {
            self.inner.key_count()
        }

        fn clear(&mut self) {
            self.inner.clear();
        }

        fn clone_box(&self) -> Box<dyn TableStorage> {
            Box::new(self.clone())
        }

        fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
            Ok(100)
        }

        fn lock_keys(&mut self, lock_ctx: &mut LockCtx, keys: &[Key]) -> Result<(), StorageError> {
            let mut events = self.events.lock().unwrap();
            for key in keys {
                events.push((
                    "lock",
                    key.as_bytes().to_vec(),
                    lock_ctx.lock_only_if_exists,
                ));
            }
            Ok(())
        }
    }

    fn simple_pk_table_and_storage() -> (TableCommon, MemTableStorage, Schema, Vec<FieldType>) {
        let mut id_ft = FieldType::new(FieldTypeCode::LongLong);
        id_ft.set_flag(1 << 1); // PriKeyFlag
        let v_ft = FieldType::new(FieldTypeCode::LongLong);

        let mut table = TableCommon::new(
            42,
            vec![
                tidb_table::column::Column {
                    info: tidb_model::GoShared::new(tidb_model::ColumnInfo {
                        id: 1,
                        offset: 0,
                        name: tidb_ast::CiString::new("id"),
                        field_type: id_ft,
                        version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    }),
                    generated: None,
                    default_value: None,
                    origin_default: None,
                },
                tidb_table::column::Column {
                    info: tidb_model::GoShared::new(tidb_model::ColumnInfo {
                        id: 2,
                        offset: 1,
                        name: tidb_ast::CiString::new("v"),
                        field_type: v_ft.clone(),
                        version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    }),
                    generated: None,
                    default_value: None,
                    origin_default: None,
                },
            ],
        );
        table.meta().write().pk_is_handle = true;
        let mut storage = MemTableStorage::new();
        let insert_ctx = crate::StmtContext::for_dml(false, false, false);
        table
            .add_record_with_record_id(
                &mut storage,
                &[Datum::Int(1), Datum::Int(42)],
                Some(1),
                false,
                &insert_ctx,
            )
            .expect("insert key 1");
        let mut col = Column::default();
        col.unique_id = 2;
        col.ret_type = Some(v_ft.clone());
        let schema = Schema::new(vec![col]);
        (table, storage, schema, vec![v_ft])
    }

    #[test]
    fn unlocked_point_get_skips_record_lock_keys_and_locked_preserves_order() {
        let decode_ctx = RowDecodeContext::for_query(&crate::StmtContext::for_query());

        // 1. Unlocked present and absent PK reads must not construct record_lock_keys.
        for (handle_id, expected_rows, expected_val) in
            [(1_i64, 1_usize, Some(42_i64)), (99, 0, None)]
        {
            let (table, inner, schema, fts) = simple_pk_table_and_storage();
            let events = Arc::new(Mutex::new(Vec::new()));
            let store = Box::new(RecordingStorage {
                inner,
                events: Arc::clone(&events),
            });
            let meta = ExecutorMeta::new(schema, 0, 1, 1);
            let mut exec = PointGetExecutor::new_by_handle(
                meta,
                table,
                store,
                TableHandle::Int(handle_id),
                vec![HandleOutputColumn::Stored(1)],
                decode_ctx.clone(),
            );
            exec.open().unwrap();
            let mut req = Chunk::new(&fts, 1, 1);
            exec.next_with_lock_keys(&mut req, |_, _| {
                panic!("unlocked PointGetExecutor must not encode record_lock_keys")
            })
            .unwrap();
            assert_eq!(req.num_rows(), expected_rows);
            if let Some(val) = expected_val {
                assert_eq!(req.get_row(0).get_int64(0), val);
            }
            let log = events.lock().unwrap();
            assert_eq!(
                log.len(),
                1,
                "expected exactly one logical Get, got {log:?}"
            );
            assert_eq!(log[0].0, "get");
        }

        // 2. Locked FOR UPDATE (RR and RC) encodes lock keys once and locks BEFORE Get.
        for read_committed in [false, true] {
            let (table, inner, schema, fts) = simple_pk_table_and_storage();
            let events = Arc::new(Mutex::new(Vec::new()));
            let store = Box::new(RecordingStorage {
                inner,
                events: Arc::clone(&events),
            });
            let meta = ExecutorMeta::new(schema, 0, 1, 1);
            let lock = PointLock {
                wait: LockWaitTime::default(),
                read_committed,
                lock_state: None,
                temporary_tables: tidb_tblctx::temporary_table::TemporaryTables::default(),
                kv_context: None,
            };
            let mut exec = PointGetExecutor::new_by_handle(
                meta,
                table,
                store,
                TableHandle::Int(1),
                vec![HandleOutputColumn::Stored(1)],
                decode_ctx.clone(),
            )
            .with_lock(Some(lock));
            exec.open().unwrap();
            let mut req = Chunk::new(&fts, 1, 1);
            let mut lock_key_encodes = 0usize;
            exec.next_with_lock_keys(&mut req, |table, handle| {
                lock_key_encodes += 1;
                table.record_lock_keys(std::slice::from_ref(handle), None)
            })
            .unwrap();
            assert_eq!(lock_key_encodes, 1);
            assert_eq!(req.num_rows(), 1);
            assert_eq!(req.get_row(0).get_int64(0), 42);
            let log = events.lock().unwrap();
            assert_eq!(log.len(), 2, "expected lock then get, got {log:?}");
            assert_eq!(log[0].0, "lock");
            assert_eq!(log[0].2, read_committed);
            assert_eq!(log[1].0, "get");
            assert_eq!(log[0].1, log[1].1, "lock key must match record Get key");
        }
    }
}
