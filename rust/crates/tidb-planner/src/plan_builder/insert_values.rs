// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `buildInsert`'s target and value lists (`planbuilder.go:4111-4405`):
//! the columns the statement names (`getAffectCols`), and each `VALUES` /
//! `SET` expression rewritten over `mockTablePlan` (`buildValuesListOfInsert`,
//! `getInsertColExpr`).

use std::collections::BTreeMap;

use tidb_ast::{Expr, InsertStmt};
use tidb_datatype::{FieldName, FieldNameMetadata, FieldType, FieldTypeCode, IdentifierMetadata};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_hack::go_to_lower;

use tidb_infoschema::table_source::TableSource;
use super::marker::MarkerKind;
use super::{ClauseCode, PlanBuilder};
use tidb_planner_core_operator_logicalop::{LogicalPlan, LogicalTableDual};
use tidb_planner_core_base::PlanError;

/// The columns of an INSERT's target the statement writes, resolved as Go's
/// `getAffectCols` does over the table's visible columns.
#[derive(Clone, Debug)]
pub struct InsertTarget {
    /// The target's schema.
    pub database: String,
    /// The target's stored name.
    pub table: String,
    /// The visible columns in table order, then `_tidb_rowid` when the
    /// statement names it (Go gives that slot a synthetic `TypeLonglong`
    /// column, `NewExtraHandleColInfo`).
    pub columns: Vec<(String, FieldType)>,
    /// Whether each of [`Self::columns`] is a generated column.
    pub generated: Vec<bool>,
    /// For each column the statement lists (all of them when it lists none),
    /// its position in [`Self::columns`].
    pub offsets: Vec<usize>,
    /// Where `_tidb_rowid` sits in [`Self::columns`], when the statement
    /// named it.
    pub extra_handle_offset: Option<usize>,
}

/// Go `Insert.Lists`: the expressions of each `VALUES` list, in the order of
/// [`InsertTarget::offsets`]; a generated column's own `DEFAULT` has none.
#[derive(Clone, Debug, Default)]
pub struct InsertValues {
    /// One entry per `VALUES` list.
    pub lists: Vec<Vec<Option<Expression>>>,
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `getAffectCols` over `buildInsert`'s target: the columns a
    /// statement writes, by the names it lists or all visible ones.
    ///
    /// `_tidb_rowid` among the named columns is the extra handle, which a
    /// heap table alone has: a table with a real handle has no such column,
    /// so the name falls through to the ordinary `ErrUnknownColumn`.
    pub fn resolve_insert_target(&self, insert: &InsertStmt) -> Result<InsertTarget, PlanError> {
        resolve_insert_target(self.source, self.ctx, insert)
    }

    /// Go `resolveGeneratedColumns`: each generated column's expression
    /// (`GeneratedExpr.Clone()`) rewritten over `mockTablePlan`, whose schema
    /// is the table's own, hidden and write-only columns included -- so a
    /// `Column` indexes the table's complete stored row. The answer has one
    /// entry per table column, `None` where the column is not generated.
    pub fn resolve_generated_columns(
        &mut self,
        target: &InsertTarget,
    ) -> Result<Vec<Option<Expression>>, PlanError> {
        let table = self
            .source
            .try_find_table(&target.database, &target.table)?
            .ok_or_else(|| {
                PlanError::from(
                    tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.fast_gen_by_args(&[
                        (&target.database).into(),
                        (&target.table).into(),
                    ]),
                )
            })?
            .clone();
        if !table.columns.iter().any(|column| column.read().is_generated()) {
            return Ok(Vec::new());
        }
        let mut schema = Schema::default();
        let mut names = Vec::with_capacity(table.columns.len());
        for column in table.columns.iter() {
            let mut built = Column::new(self.column_ids.alloc(), column.read().field_type.clone());
            built.orig_name = format!("{}.{}.{}", table.db_name, table.table_name(), column.read().name);
            schema.columns.push(built);
            names.push(FieldName::new(FieldNameMetadata {
                original_table: IdentifierMetadata::new(table.table_name().as_str()),
                original_column: IdentifierMetadata::new(column.read().name.original()),
                database: IdentifierMetadata::new(table.db_name.as_str()),
                table: IdentifierMetadata::new(table.table_name().as_str()),
                column: IdentifierMetadata::new(column.read().name.original()),
            }));
        }
        let saved_clause = self.cur_clause;
        let saved_array = self.allow_build_cast_array.replace(true);
        let mut resolved = Vec::with_capacity(table.columns.len());
        let mut failure = None;
        for column in table.columns.iter() {
            if !column.read().is_generated() {
                resolved.push(None);
                continue;
            }
            let Some(expr) = column.generated_expr() else {
                failure = Some(PlanError::internal(
                    "a generated column has no expression to build",
                ));
                break;
            };
            let mut markers = BTreeMap::new();
            markers.insert(MarkerKind::Column, schema.columns.clone());
            match self.rewrite_scalar(&Self::clause_scratch(expr), &schema, &names, &markers) {
                Ok(expression) => resolved.push(Some(expression)),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        self.allow_build_cast_array.set(saved_array);
        self.cur_clause = saved_clause;
        match failure {
            Some(error) => Err(error),
            None => Ok(resolved),
        }
    }

    /// Go `buildSelectPlanOfInsert`'s checks once the source is built: its
    /// width must equal the number of target columns, and only then is a
    /// generated target refused (`insert into t (b) select * from t` over a
    /// generated `b` is a count error, `insert into t select * from t` the
    /// generated-column one).
    pub fn check_insert_select(
        &self,
        target: &InsertTarget,
        select_width: usize,
    ) -> Result<(), PlanError> {
        if select_width != target.offsets.len() {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                    .gen_with_stack_by_args(&[1.into()]),
            ));
        }
        for &offset in &target.offsets {
            if target.generated[offset] {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_BAD_GENERATED_COLUMN
                        .gen_with_stack_by_args(&[
                            (target.columns[offset].0.clone()).into(),
                            (target.table.clone()).into(),
                        ]),
                ));
            }
        }
        Ok(())
    }

    /// Go `buildValuesListOfInsert`: the arity checks and every value
    /// rewritten as `getInsertColExpr` does. An uncorrelated scalar subquery
    /// is evaluated here, while the INSERT is planned.
    pub fn build_values_list_of_insert(
        &mut self,
        insert: &InsertStmt,
        target: &InsertTarget,
    ) -> Result<InsertValues, PlanError> {
        let names_a_column = insert.set_syntax || insert.columns_specified;
        if self
            .source
            .try_find_table(&target.database, &target.table)?
            .is_none()
        {
            return Err(PlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.fast_gen_by_args(&[
                    (&target.database).into(),
                    (&target.table).into(),
                ]),
            ));
        }
        let mut cached_table: Option<tidb_infoschema::table_source::SourceTable> = None;
        let mut cached_schema: Option<(Schema, Vec<FieldName>, BTreeMap<MarkerKind, Vec<Column>>)> =
            None;
        let empty_schema = Schema::default();
        let empty_markers = BTreeMap::new();
        let mut values = InsertValues {
            lists: Vec::with_capacity(insert.rows.len()),
        };
        let mut previous_width = target.offsets.len();
        for (index, row) in insert.rows.iter().enumerate() {
            // The first list answers to the column list, every later one to
            // the list before it; the first check is skipped when both the
            // column list and the first list are empty (`INSERT t VALUES ()`).
            let width = row.len();
            if (index > 0 || names_a_column || width > 0) && width != previous_width {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                        .gen_with_stack_by_args(&[(index + 1).into()]),
                ));
            }
            previous_width = width;
            let mut list = Vec::with_capacity(width);
            for (position, value) in row.iter().enumerate() {
                let offset = target.offsets[position];
                // Go's `getInsertColExpr` has a value receiver (`func (b
                // PlanBuilder)`): what rewriting the value appends to
                // `b.visitInfo` (a subquery's tables) stays on the copy, so
                // `CheckPrivilege` never sees it.
                let visits = self.visit_info.len();
                let expression = if is_simple_insert_literal(value) {
                    let saved_clause = self.cur_clause;
                    self.cur_clause = ClauseCode::FieldList;
                    let rewritten =
                        self.rewrite_scalar(value, &empty_schema, &[], &empty_markers);
                    self.cur_clause = saved_clause;
                    rewritten.and_then(|expr| {
                        if target.generated[offset] {
                            let (column_name, _) = &target.columns[offset];
                            Err(PlanError::from(
                                tidb_plannererrors::ERR_BAD_GENERATED_COLUMN
                                    .gen_with_stack_by_args(&[
                                        (column_name.clone()).into(),
                                        (target.table.clone()).into(),
                                    ]),
                            ))
                        } else {
                            Ok(Some(expr))
                        }
                    })
                } else {
                    if matches!(value, Expr::Default(Some(_))) && cached_table.is_none() {
                        cached_table = self
                            .source
                            .try_find_table(&target.database, &target.table)?
                            .cloned();
                    }
                    if !matches!(value, Expr::Default(_)) && cached_schema.is_none() {
                        let (schema, names) = self.table_info_2_schema_and_names(target);
                        let mut markers = BTreeMap::new();
                        markers.insert(MarkerKind::Column, schema.columns.clone());
                        cached_schema = Some((schema, names, markers));
                    }
                    match (cached_table.as_ref(), cached_schema.as_ref()) {
                        (table, Some((schema, names, markers)))
                            if !matches!(value, Expr::Default(_))
                                && !crate::dml_optimize::expr_has_subquery(value) =>
                        {
                            let _ = table;
                            let saved_clause = self.cur_clause;
                            self.cur_clause = ClauseCode::FieldList;
                            let rewritten = self
                                .rewrite_scalar(value, schema, names, markers)
                                .and_then(|expr| {
                                    super::check_not_multi_column_row(&expr)?;
                                    Ok(expr)
                                });
                            self.cur_clause = saved_clause;
                            rewritten.and_then(|expr| {
                                if target.generated[offset] {
                                    let (column_name, _) = &target.columns[offset];
                                    Err(PlanError::from(
                                        tidb_plannererrors::ERR_BAD_GENERATED_COLUMN
                                            .gen_with_stack_by_args(&[
                                                (column_name.clone()).into(),
                                                (target.table.clone()).into(),
                                            ]),
                                    ))
                                } else {
                                    Ok(Some(expr))
                                }
                            })
                        }
                        _ => {
                            let table = match cached_table.as_ref() {
                                Some(table) => table,
                                None => {
                                    let found = self
                                        .source
                                        .try_find_table(&target.database, &target.table)?
                                        .expect("table checked above")
                                        .clone();
                                    cached_table.insert(found)
                                }
                            };
                            let (schema, names, _) = cached_schema.get_or_insert_with(|| {
                                let (schema, names) = self.table_info_2_schema_and_names(target);
                                let mut markers = BTreeMap::new();
                                markers.insert(MarkerKind::Column, schema.columns.clone());
                                (schema, names, markers)
                            });
                            self.get_insert_col_expr(target, table, offset, value, schema, names)
                        }
                    }
                };
                self.visit_info.truncate(visits);
                list.push(expression?);
            }
            values.lists.push(list);
        }
        Ok(values)
    }

    /// Go `TableInfo2SchemaAndNames`, as `mockTablePlan` carries it: drawn
    /// once per INSERT, every later use sharing it.
    pub(super) fn table_info_2_schema_and_names(&self, target: &InsertTarget) -> (Schema, Vec<FieldName>) {
        self.insert_target_schema
            .get_or_init(|| self.new_insert_target_schema(target))
            .clone()
    }

    fn new_insert_target_schema(&self, target: &InsertTarget) -> (Schema, Vec<FieldName>) {
        let mut schema = Schema::default();
        let mut names = Vec::with_capacity(target.columns.len());
        for (name, field_type) in &target.columns {
            let id = self.column_ids.alloc();
            let mut column = Column::new(id, field_type.clone());
            column.orig_name = format!("{}.{}.{name}", target.database, target.table);
            schema.columns.push(column);
            names.push(FieldName::new(FieldNameMetadata {
                original_table: IdentifierMetadata::new(target.table.as_str()),
                original_column: IdentifierMetadata::new(name.as_str()),
                database: IdentifierMetadata::new(target.database.as_str()),
                table: IdentifierMetadata::new(target.table.as_str()),
                column: IdentifierMetadata::new(name.as_str()),
            }));
        }
        (schema, names)
    }

    /// Go `getInsertColExpr`.
    fn get_insert_col_expr(
        &mut self,
        target: &InsertTarget,
        table: &tidb_infoschema::table_source::SourceTable,
        offset: usize,
        value: &Expr,
        schema: &Schema,
        names: &[FieldName],
    ) -> Result<Option<Expression>, PlanError> {
        let (column_name, _) = &target.columns[offset];
        let generated = target.generated[offset];
        let expression = match value {
            Expr::Default(path) => {
                let mut reference = column_name.clone();
                if let Some(path) = path {
                    let written = path
                        .last()
                        .ok_or_else(|| PlanError::internal("DEFAULT() needs a column"))?;
                    let found = table
                        .columns
                        .iter()
                        .find(|column| go_to_lower(column.read().name.original()) == go_to_lower(written))
                        .ok_or_else(|| {
                            PlanError::from(
                                tidb_plannererrors::ERR_UNKNOWN_COLUMN
                                    .gen_with_stack_by_args(&[
                                        tidb_hack::go_to_lower(written.clone()).into(),
                                        "field list".into(),
                                    ]),
                            )
                        })?;
                    // `DEFAULT(generated column)` only for the same column.
                    let same = go_to_lower(found.read().name.original()) == go_to_lower(column_name);
                    if !same && (generated || found.read().is_generated()) {
                        return Err(PlanError::from(
                            tidb_plannererrors::ERR_BAD_GENERATED_COLUMN
                                .gen_with_stack_by_args(&[
                                    (column_name.clone()).into(),
                                    (target.table.clone()).into(),
                                ]),
                        ));
                    }
                    if same && generated {
                        return Ok(None);
                    }
                    reference = found.read().name.original().to_owned();
                } else if generated {
                    // Only DEFAULT for a generated column is accepted: its
                    // expression fills the value.
                    return Ok(None);
                }
                let evaluator = self.insert_default_evaluator.ok_or_else(|| {
                    PlanError::internal("an INSERT default needs the default evaluator")
                })?;
                evaluator(&target.database, &target.table, &reference).map_err(PlanError::eval)?
            }
            _ => {
                let saved_clause = self.cur_clause;
                self.cur_clause = ClauseCode::FieldList;
                let result = self.rewrite_insert_value(value, schema, names);
                self.cur_clause = saved_clause;
                result?
            }
        };
        // Go: a generated column written explicitly accepts only DEFAULT.
        if generated {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_BAD_GENERATED_COLUMN.gen_with_stack_by_args(&[
                    (column_name.clone()).into(),
                    (target.table.clone()).into(),
                ]),
            ));
        }
        Ok(Some(expression))
    }

    /// The default arm of `getInsertColExpr`: the value rewritten over
    /// `mockTablePlan` -- or over a fresh, column-less dual when the value IS
    /// a subquery ("subquery in insert values should not reference upper
    /// scope") -- and refused when the rewrite built anything but the dual.
    fn rewrite_insert_value(
        &mut self,
        value: &Expr,
        schema: &Schema,
        names: &[FieldName],
    ) -> Result<Expression, PlanError> {
        let mut dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 0);
        let (dual_schema, dual_names) = if matches!(value, Expr::Subquery(_)) {
            (Schema::default(), Vec::new())
        } else {
            (schema.clone(), names.to_vec())
        };
        dual.base.base.set_schema(Some(dual_schema));
        dual.base.base.set_output_names(dual_names);
        let mut scratch = Self::clause_scratch(value);
        let (plan, _) = self.lower_scalar_subqueries(LogicalPlan::TableDual(dual), &mut scratch)?;
        if !matches!(plan, LogicalPlan::TableDual(_)) {
            return Err(PlanError::internal(
                "Insert's SET operation or VALUES_LIST doesn't support complex subqueries now",
            ));
        }
        let (plan_schema, plan_names) = super::snapshot_schema_and_names(&plan);
        let mut markers = BTreeMap::new();
        markers.insert(MarkerKind::Column, plan_schema.columns.clone());
        let rewritten = self.rewrite_scalar(&scratch, &plan_schema, &plan_names, &markers)?;
        super::check_not_multi_column_row(&rewritten)?;
        Ok(rewritten)
    }
}

#[inline]
fn col_name_matches_lower(lower_candidate: &str, name: &str) -> bool {
    if lower_candidate.is_ascii() && name.is_ascii() {
        lower_candidate.eq_ignore_ascii_case(name)
    } else {
        lower_candidate == go_to_lower(name)
    }
}

/// Go `getAffectCols`: resolve the INSERT target layout directly from an
/// already-fetched [`tidb_model::TableInfo`] without constructing a planner
/// catalog bridge or allocating lowercased column names for ASCII identifiers.
pub fn resolve_insert_target_for_table_info(
    database: &str,
    info: &tidb_model::TableInfo,
    is_memory_table: bool,
    sv: &impl Columns,
    insert: &InsertStmt,
) -> Result<InsertTarget, PlanError> {
    let name = info.name.original();
    let op = if insert.replace { "REPLACE" } else { "INSERT" };
    crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(sv), info, name, op)?;
    let raw_cols = &info.columns;
    let mut columns: Vec<(String, FieldType)> = Vec::with_capacity(raw_cols.len());
    let mut lower_names: Vec<String> = Vec::with_capacity(raw_cols.len());
    let mut generated = Vec::with_capacity(raw_cols.len());
    for column in raw_cols.iter_deref() {
        let column = column.read();
        if !column.hidden && column.state == tidb_model::SchemaState::PUBLIC {
            columns.push((column.name.original().to_owned(), column.field_type.clone()));
            lower_names.push(column.name.lowercase().to_owned());
            generated.push(column.is_generated());
        }
    }
    let set_named: Vec<&str>;
    let named_strs: Vec<&str> = if insert.set_syntax {
        set_named = insert
            .set_columns
            .iter()
            .map(|path| path.last().map_or("", String::as_str))
            .collect();
        set_named
    } else {
        insert.columns.iter().map(String::as_str).collect()
    };
    let names_a_column = insert.set_syntax || insert.columns_specified;
    let heap = !info.pk_is_handle && !info.is_common_handle;
    let extra_handle_offset = (names_a_column
        && heap
        && !is_memory_table
        && named_strs
            .iter()
            .any(|name| col_name_matches_lower(tidb_model::column::EXTRA_HANDLE_NAME, name)))
    .then(|| {
        columns.push((
            tidb_model::column::EXTRA_HANDLE_NAME.to_owned(),
            FieldType::new(FieldTypeCode::LongLong),
        ));
        lower_names.push(tidb_model::column::EXTRA_HANDLE_NAME.to_owned());
        generated.push(false);
        columns.len() - 1
    });
    let offsets = if names_a_column {
        named_strs
            .iter()
            .map(|name| {
                lower_names
                    .iter()
                    .position(|candidate| col_name_matches_lower(candidate, name))
                    .ok_or_else(|| {
                        PlanError::from(
                            tidb_plannererrors::ERR_UNKNOWN_COLUMN
                                .gen_with_stack_by_args(&[
                                    tidb_hack::go_to_lower((*name).to_owned()).into(),
                                    "field list".into(),
                                ]),
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        (0..columns.len()).collect()
    };
    Ok(InsertTarget {
        database: database.to_owned(),
        table: info.name.original().to_owned(),
        columns,
        generated,
        offsets,
        extra_handle_offset,
    })
}

/// Go `getAffectCols`: resolve the INSERT target layout without building a plan.
pub fn resolve_insert_target(
    source: &impl TableSource,
    sv: &impl Columns,
    insert: &InsertStmt,
) -> Result<InsertTarget, PlanError> {
    let (database, name) = match insert.table.as_slice() {
        [_] if source.current_database().is_empty() => {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            ))
        }
        [name] => (source.current_database(), name.as_str()),
        [database, name] => (database.as_str(), name.as_str()),
        _ => return Err(PlanError::internal("an INSERT target has no name")),
    };
    let table = source.try_find_table(database, name)?.ok_or_else(|| {
        PlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .fast_gen_by_args(&[database.into(), name.into()]),
        )
    })?;
    if let Some(info) = &table.table_info {
        return resolve_insert_target_for_table_info(
            &table.db_name,
            &info.read(),
            table.is_memory_table,
            sv,
            insert,
        );
    }
    let mut columns: Vec<(String, FieldType)> = Vec::with_capacity(table.columns.len());
    let mut lower_names: Vec<String> = Vec::with_capacity(table.columns.len());
    let mut generated = Vec::with_capacity(table.columns.len());
    for column in table.columns.iter() {
        let column = column.read();
        if !column.hidden && column.state == tidb_model::SchemaState::PUBLIC {
            columns.push((column.name.original().to_owned(), column.field_type.clone()));
            lower_names.push(column.name.lowercase().to_owned());
            generated.push(column.is_generated());
        }
    }
    let named_strs: Vec<&str> = if insert.set_syntax {
        insert
            .set_columns
            .iter()
            .map(|path| path.last().map_or("", String::as_str))
            .collect()
    } else {
        insert.columns.iter().map(String::as_str).collect()
    };
    let names_a_column = insert.set_syntax || insert.columns_specified;
    let heap = !table.pk_is_handle() && !table.is_common_handle();
    let extra_handle_offset = (names_a_column
        && heap
        && !table.is_memory_table
        && named_strs
            .iter()
            .any(|name| col_name_matches_lower(tidb_model::column::EXTRA_HANDLE_NAME, name)))
    .then(|| {
        columns.push((
            tidb_model::column::EXTRA_HANDLE_NAME.to_owned(),
            FieldType::new(FieldTypeCode::LongLong),
        ));
        lower_names.push(tidb_model::column::EXTRA_HANDLE_NAME.to_owned());
        generated.push(false);
        columns.len() - 1
    });
    let offsets = if names_a_column {
        named_strs
            .iter()
            .map(|name| {
                lower_names
                    .iter()
                    .position(|candidate| col_name_matches_lower(candidate, name))
                    .ok_or_else(|| {
                        PlanError::from(
                            tidb_plannererrors::ERR_UNKNOWN_COLUMN
                                .gen_with_stack_by_args(&[
                                    tidb_hack::go_to_lower((*name).to_owned()).into(),
                                    "field list".into(),
                                ]),
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        (0..columns.len()).collect()
    };
    Ok(InsertTarget {
        database: table.db_name.clone(),
        table: table.table_name(),
        columns,
        generated,
        offsets,
        extra_handle_offset,
    })
}

/// Whether `expr` is a pure literal or parameter marker that never references
/// table columns, subqueries, or `DEFAULT(...)`, so `build_values_list_of_insert`
/// can lower it directly without constructing `mockTablePlan` schema/names.
#[inline]
fn is_simple_insert_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Int(_)
        | Expr::Decimal(_)
        | Expr::Float(_)
        | Expr::Hex(_)
        | Expr::Bit(_)
        | Expr::String(_)
        | Expr::RawString(_)
        | Expr::CharsetString { .. }
        | Expr::Null
        | Expr::Value(_)
        | Expr::Bool(_)
        | Expr::ParamMarker { .. } => true,
        Expr::Unary(op, inner)
            if matches!(op, tidb_ast::UnaryOp::Plus | tidb_ast::UnaryOp::Minus) =>
        {
            is_simple_insert_literal(inner)
        }
        _ => false,
    }
}
