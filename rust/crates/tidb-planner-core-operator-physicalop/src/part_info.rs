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

//! Go `physicalop.PhysPlanPartInfo` (`physical_plan_misc.go:79`).
//!
//! Go attaches one of these to a cop task, to the table scan under it and to
//! the reader above it, built from the DataSource (`buildPhysPlanPartInfo`,
//! `find_best_task.go:90`): `PruningConds` is `ds.AllConds` for EVERY table,
//! partitioned or not, and `Columns` / `ColumnNames` are the table's full
//! column list. Nothing in this port reads it for planning -- dynamic
//! partition access is retained separately -- but the plan cache charges a
//! plan for every copy it holds, so the same values are kept here and shared
//! behind an [`Arc`] the way Go shares the pointer.

use std::sync::Arc;

use tidb_datatype::{FieldName, FieldNameMetadata, IdentifierMetadata};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;

use tidb_planner_core_operator_logicalop::DataSource;

/// Go `unsafe.Sizeof(PhysPlanPartInfo{})`.
const GO_EMPTY_PARTITION_INFO_SIZE: i64 = 96;

#[inline]
fn ident_str_memory_usage(s: &str) -> i64 {
    const SIZE_OF_STRING: i64 = 16;
    if s.is_ascii() {
        SIZE_OF_STRING * 2 + (s.len() * 2) as i64
    } else {
        IdentifierMetadata::new(s).memory_usage()
    }
}

/// Go `PhysPlanPartInfo`.
#[derive(Clone, Debug, Default)]
pub struct PhysPlanPartInfo {
    /// Go `PruningConds`.
    pub pruning_conds: Vec<Expression>,
    /// Go `PartitionNames`.
    pub partition_names: Vec<IdentifierMetadata>,
    /// Go `Columns`.
    pub columns: Vec<Column>,
    /// Go `ColumnNames`.
    pub column_names: Vec<FieldName>,
    /// Exact Go `MemoryUsage()` precomputed without materializing cloned
    /// expressions/columns/strings for non-partitioned tables, where no
    /// executor ever reads the pruning vectors.
    precomputed_memory_usage: Option<i64>,
}

impl PhysPlanPartInfo {
    /// Go `buildPhysPlanPartInfo(ds)` (`find_best_task.go:90`) with
    /// `rule.ReconstructTableColNames` (`rule_partition_processor.go:460`):
    /// one name per table column, the extra handle, physical-table-id and
    /// commit-ts columns under their internal names.
    #[must_use]
    pub fn from_data_source(ds: &DataSource) -> Arc<Self> {
        let is_partitioned = ds
            .table_info
            .as_ref()
            .is_some_and(|t| t.read().partition.is_some());
        if !is_partitioned {
            const EMPTY_IDENT_MEM: i64 = 32;
            const FIELD_NAME_BOOLS_MEM: i64 = 3;
            let db_mem = ident_str_memory_usage(ds.db_name.as_str());
            let table_name = ds.table_name();
            let table_mem = ident_str_memory_usage(table_name.as_str());
            let mut total = GO_EMPTY_PARTITION_INFO_SIZE;
            for expr in &ds.all_conds {
                total += expr.memory_usage();
            }
            for name in &ds.partition_names {
                total += ident_str_memory_usage(name.as_str());
            }
            for (idx, column) in ds.table_columns.iter().enumerate() {
                total += column.memory_usage();
                let (col_mem, orig_table_mem) = match column.id {
                    tidb_model::column::EXTRA_HANDLE_ID => (
                        ident_str_memory_usage(tidb_model::column::EXTRA_HANDLE_NAME),
                        EMPTY_IDENT_MEM,
                    ),
                    tidb_model::column::EXTRA_PHYS_TBL_ID => (
                        ident_str_memory_usage(tidb_model::column::EXTRA_PHYS_TBL_ID_NAME),
                        EMPTY_IDENT_MEM,
                    ),
                    tidb_model::column::EXTRA_COMMIT_TS_ID => (
                        ident_str_memory_usage(tidb_model::column::EXTRA_COMMIT_TS_NAME),
                        EMPTY_IDENT_MEM,
                    ),
                    id => {
                        let resolved_mem = ds
                            .columns
                            .get(idx)
                            .and_then(|info| {
                                let guard = info.read();
                                (guard.id == id).then(|| ident_str_memory_usage(guard.name.original()))
                            })
                            .or_else(|| {
                                ds.columns.iter().find_map(|info| {
                                    let guard = info.read();
                                    (guard.id == id).then(|| ident_str_memory_usage(guard.name.original()))
                                })
                            })
                            .unwrap_or(EMPTY_IDENT_MEM);
                        (resolved_mem, table_mem)
                    }
                };
                total += orig_table_mem + col_mem + db_mem + table_mem + col_mem + FIELD_NAME_BOOLS_MEM;
            }
            return Arc::new(Self {
                pruning_conds: Vec::new(),
                partition_names: Vec::new(),
                columns: Vec::new(),
                column_names: Vec::new(),
                precomputed_memory_usage: Some(total),
            });
        }
        let db = IdentifierMetadata::new(ds.db_name.as_str());
        let table = IdentifierMetadata::new(ds.table_name().as_str());
        let column_names = ds
            .table_columns
            .iter()
            .enumerate()
            .map(|(idx, column)| {
                let (name, original_table) = match column.id {
                    tidb_model::column::EXTRA_HANDLE_ID => (
                        IdentifierMetadata::new(tidb_model::column::EXTRA_HANDLE_NAME),
                        None,
                    ),
                    tidb_model::column::EXTRA_PHYS_TBL_ID => (
                        IdentifierMetadata::new(tidb_model::column::EXTRA_PHYS_TBL_ID_NAME),
                        None,
                    ),
                    tidb_model::column::EXTRA_COMMIT_TS_ID => (
                        IdentifierMetadata::new(tidb_model::column::EXTRA_COMMIT_TS_NAME),
                        None,
                    ),
                    id => {
                        let resolved = ds
                            .columns
                            .get(idx)
                            .and_then(|info| {
                                let guard = info.read();
                                (guard.id == id).then(|| IdentifierMetadata::new(guard.name.original()))
                            })
                            .or_else(|| {
                                ds.columns.iter().find_map(|info| {
                                    let guard = info.read();
                                    (guard.id == id).then(|| IdentifierMetadata::new(guard.name.original()))
                                })
                            })
                            .unwrap_or_default();
                        (resolved, Some(&table))
                    }
                };
                FieldName::new(FieldNameMetadata {
                    original_table: original_table.cloned().unwrap_or_default(),
                    original_column: name.clone(),
                    database: db.clone(),
                    table: table.clone(),
                    column: name,
                })
            })
            .collect();
        Arc::new(Self {
            pruning_conds: ds.all_conds.clone(),
            partition_names: ds
                .partition_names
                .iter()
                .map(|name| IdentifierMetadata::new(name.as_str()))
                .collect(),
            columns: ds.table_columns.clone(),
            column_names,
            precomputed_memory_usage: None,
        })
    }

    /// Go `PhysPlanPartInfo.MemoryUsage` (`physical_plan_misc.go:136`).
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        if let Some(bytes) = self.precomputed_memory_usage {
            return bytes;
        }
        GO_EMPTY_PARTITION_INFO_SIZE
            + self
                .pruning_conds
                .iter()
                .map(Expression::memory_usage)
                .sum::<i64>()
            + self
                .partition_names
                .iter()
                .map(IdentifierMetadata::memory_usage)
                .sum::<i64>()
            + self.columns.iter().map(Column::memory_usage).sum::<i64>()
            + self
                .column_names
                .iter()
                .map(FieldName::memory_usage)
                .sum::<i64>()
    }
}

/// Go `(*PhysPlanPartInfo).MemoryUsage` on a possibly nil pointer.
#[must_use]
pub fn part_info_memory_usage(info: Option<&Arc<PhysPlanPartInfo>>) -> i64 {
    info.map_or(0, |info| info.memory_usage())
}
