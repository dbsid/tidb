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

use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;

use super::{DriverError, SelectMeta};
use crate::{Executor, StatementMemory};

fn empty_output_names() -> std::sync::Arc<[tidb_datatype::FieldNameMetadata]> {
    static EMPTY: std::sync::OnceLock<std::sync::Arc<[tidb_datatype::FieldNameMetadata]>> =
        std::sync::OnceLock::new();
    std::sync::Arc::clone(EMPTY.get_or_init(|| std::sync::Arc::from([])))
}

/// Go `recordSet`: an opened query executor whose results remain in chunks.
/// The caller retains the statement and snapshot until `finish`.
pub struct RecordSet {
    executor: Option<Box<dyn Executor>>,
    columns: std::sync::Arc<[(String, FieldType)]>,
    field_types: std::sync::Arc<[FieldType]>,
    /// Go `ExecStmt.OutputNames`, one per column; empty when the plan has
    /// none.
    output_names: std::sync::Arc<[tidb_datatype::FieldNameMetadata]>,
    /// Go `SessionVars.CurrentDB` when the statement opened.
    current_db: String,
    memory: StatementMemory,
    init_cap: usize,
    max_chunk_size: usize,
    /// Go `e.FoundRows()` of the root executor, read at the successful EOF.
    found_rows: Option<u64>,
}

impl RecordSet {
    pub(super) fn open(
        executor: Box<dyn Executor>,
        columns: Vec<(String, FieldType)>,
        memory: StatementMemory,
    ) -> Result<Self, DriverError> {
        let field_types: std::sync::Arc<[FieldType]> =
            columns.iter().map(|(_, ft)| ft.clone()).collect();
        let columns: std::sync::Arc<[(String, FieldType)]> = std::sync::Arc::from(columns);
        Self::open_shared(executor, columns, field_types, empty_output_names(), "", memory)
    }

    pub(super) fn open_shared(
        mut executor: Box<dyn Executor>,
        columns: std::sync::Arc<[(String, FieldType)]>,
        field_types: std::sync::Arc<[FieldType]>,
        output_names: std::sync::Arc<[tidb_datatype::FieldNameMetadata]>,
        current_db: &str,
        memory: StatementMemory,
    ) -> Result<Self, DriverError> {
        if let Err(error) = executor.open() {
            // Go ExecStmt.Exec closes even a partially opened tree and
            // preserves the Open error if cleanup fails too.
            let _ = executor.close();
            return Err(error.into());
        }
        let (output_names, current_db) = if output_names.len() == columns.len() {
            (output_names, current_db.to_owned())
        } else {
            (empty_output_names(), String::new())
        };
        Ok(Self {
            init_cap: executor.init_cap(),
            max_chunk_size: executor.max_chunk_size(),
            executor: Some(executor),
            columns,
            field_types,
            output_names,
            current_db,
            memory,
            found_rows: None,
        })
    }

    /// Go `recordSet.TryDetach`: when `Detach(a.executor)` succeeds, the
    /// executor moves into a `staticrecordset.New(a.Fields(), e, ...)` and
    /// this record set keeps only its metadata. `None` leaves this record set
    /// as it was.
    pub fn try_detach(&mut self) -> Option<crate::staticrecordset::StaticRecordSet> {
        // Go `Detach(a.executor)`.
        if !self.executor.as_mut()?.detach() {
            return None;
        }
        let executor = self.executor.take()?;
        Some(crate::staticrecordset::StaticRecordSet::new(
            self.columns.to_vec(),
            self.output_names.to_vec(),
            self.current_db.clone(),
            executor,
            self.memory.clone(),
        ))
    }

    /// Attaches the plan's output names and the current database, from
    /// which `colNames2ResultFields` derives Go `recordSet.Fields()`.
    #[must_use]
    pub(super) fn with_output_names(
        mut self,
        output_names: Vec<tidb_datatype::FieldNameMetadata>,
        current_db: &str,
    ) -> Self {
        if output_names.len() == self.columns.len() {
            self.output_names = std::sync::Arc::from(output_names);
            current_db.clone_into(&mut self.current_db);
        }
        self
    }

    /// Result field names and types, including after `finish`.
    pub fn columns(&self) -> &[(String, FieldType)] {
        &self.columns
    }

    /// Shared result field types slice avoiding per-statement clones.
    pub fn field_types_arc(&self) -> std::sync::Arc<[FieldType]> {
        std::sync::Arc::clone(&self.field_types)
    }

    /// Go `ExecStmt.OutputNames`, one per column; empty when the plan has
    /// none.
    pub fn output_names(&self) -> &[tidb_datatype::FieldNameMetadata] {
        &self.output_names
    }

    /// Shared handle to `output_names`, avoiding cloning `FieldNameMetadata` on finish.
    pub fn output_names_arc(&self) -> std::sync::Arc<[tidb_datatype::FieldNameMetadata]> {
        std::sync::Arc::clone(&self.output_names)
    }

    /// Go `SessionVars.CurrentDB` as the statement saw it.
    pub fn current_db(&self) -> &str {
        &self.current_db
    }

    /// Go `recordSet.NewChunk(alloc)` with an allocator: `alloc.Alloc` over
    /// the root executor's field types, initial capacity and max chunk size;
    /// without one, [`Self::new_chunk`].
    pub fn new_chunk_with_alloc(
        &self,
        alloc: Option<&std::sync::Arc<dyn tidb_chunk::alloc::Allocator>>,
    ) -> Chunk {
        let Some(alloc) = alloc else {
            return self.new_chunk();
        };
        match &self.executor {
            Some(executor) => alloc
                .alloc(executor.ret_field_types(), executor.init_cap(), executor.max_chunk_size())
                .into_pooled_chunk(),
            None => {
                let types: Vec<_> = self.columns.iter().map(|(_, ty)| ty.clone()).collect();
                alloc.alloc(&types, self.init_cap, self.max_chunk_size).into_pooled_chunk()
            }
        }
    }

    /// Go `recordSet.NewChunk(nil)` (how a session drains its own result,
    /// `sqlexec.DrainRecordSet`): `exec.NewFirstChunk`, outside the session's
    /// allocator, retaining schema after the executor closes.
    pub fn new_chunk(&self) -> Chunk {
        if let Some(executor) = &self.executor {
            return tidb_executor_internal_exec::new_first_chunk(executor.as_ref());
        }
        let types: Vec<_> = self.columns.iter().map(|(_, ty)| ty.clone()).collect();
        Chunk::new(&types, self.init_cap, self.max_chunk_size)
    }

    /// Fills a caller-owned chunk; an empty chunk is EOF, not implicit close.
    pub fn next(&mut self, req: &mut Chunk) -> Result<(), DriverError> {
        self.memory.check()?;
        let executor = self.executor.as_mut().ok_or_else(|| {
            DriverError::Mysql(crate::MysqlError::from_terror(
                &tidb_exeerrors::ERR_QUERY_INTERRUPTED
                    .gen_with_stack_by_args(&[]),
            ))
        })?;
        executor.next(req)?;
        self.memory.check()?;
        if req.num_rows() == 0 {
            self.found_rows = executor.found_rows();
        }
        Ok(())
    }

    /// Go `recordSet.Next`'s `e.FoundRows()` after a successful EOF: the
    /// root executor's completed query total, or `None` to count the
    /// returned rows.
    #[must_use]
    pub const fn found_rows(&self) -> Option<u64> {
        self.found_rows
    }

    /// Releases the executor once, including when its Close reports an error.
    pub fn finish(&mut self) -> Result<(), DriverError> {
        if let Some(mut executor) = self.executor.take() {
            executor.close()?;
        }
        Ok(())
    }

    /// Materializes for consumers that explicitly require owned values,
    /// using the same chunk-producing execution as streaming consumers.
    pub fn collect(mut self) -> Result<SelectMeta, DriverError> {
        let types: Vec<_> = self.columns.iter().map(|(_, ty)| ty.clone()).collect();
        let mut req = self.new_chunk();
        let mut rows = Vec::new();
        loop {
            self.next(&mut req)?;
            if req.num_rows() == 0 {
                break;
            }
            for index in 0..req.num_rows() {
                rows.push(req.get_row(index).get_datum_row(&types));
            }
        }
        self.finish()?;
        Ok((self.columns.to_vec(), rows))
    }
}

impl Drop for RecordSet {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opened_record_set() -> RecordSet {
        let ctx = crate::StmtContext::for_query();
        let statement = ctx.parse("SELECT 1").unwrap();
        let tidb_ast::Stmt::Query(query) = &statement else {
            unreachable!()
        };
        super::super::open_query_meta_stmt_with_physical(
            query,
            None,
            &super::super::SessionExtendedInfoSchema::mock(),
            "test",
            &ctx,
        )
        .unwrap()
    }

    // Go pkg/executor/adapter_internal_test.go::TestRecordSetNewChunkAfterFinish.
    #[test]
    fn test_record_set_new_chunk_after_finish() {
        let mut rs = opened_record_set();
        rs.finish().unwrap();
        assert_eq!(rs.new_chunk().num_cols(), 1);
        assert_eq!(rs.columns().len(), 1);
    }

    // Go pkg/executor/adapter_internal_test.go::TestRecordSetNextAfterFinish.
    #[test]
    fn test_record_set_next_after_finish() {
        let mut rs = opened_record_set();
        rs.finish().unwrap();
        let mut req = rs.new_chunk();
        let error = rs.next(&mut req).unwrap_err().to_mysql_error();
        assert_eq!(error.code, tidb_mysql::errors::errcode::ErrQueryInterrupted);
    }
}
