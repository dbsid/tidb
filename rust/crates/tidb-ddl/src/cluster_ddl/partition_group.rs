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

//! Go `pkg/ddl/partition_group.go`: `CREATE/DROP PARTITION GROUP`, member table
//! validation, PD affinity group lifecycle, and helper queries.
//! Temporary `tidb-one` port; dropped once upstream `tidb-rs` implements it.

use std::collections::BTreeMap;

use tidb_ddl_label::LabelCodec;
use tidb_domain_affinity::AffinityGroupKeyRange;
use tidb_model::{
    ActionType, GoField, GoShared, InvolvingSchemaInfo, JobState,
    PartitionGroupArgs, PartitionGroupInfo, SchemaDiff, SchemaState, TableInfo,
    DEFAULT_PARTITION_GROUP_MAX_MEMBERS, MAX_PARTITION_GROUP_MAX_MEMBERS,
};

use super::add_index::action_step;
use super::*;

/// Maximum partition count (Go `mysql.PartitionCountLimit`).
const PARTITION_COUNT_LIMIT: u64 = 8192;

/// Keeps each PD create/delete request within one PD etcd transaction (120 ops / 2).
const PD_AFFINITY_GROUP_BATCH_SIZE: usize = 60;

/// Go `partitionGroupAffinityGroupID`.
#[must_use]
pub fn partition_group_affinity_group_id(codec: &dyn LabelCodec, group_id: i64, idx: u64) -> String {
    format!(
        "{}pg{group_id}_{idx}",
        crate::ddl_affinity::affinity_group_id_prefix(codec)
    )
}

/// Go `PartitionGroupAffinityKeyRange`.
#[must_use]
pub fn partition_group_key_range(
    codec: &dyn LabelCodec,
    g: &PartitionGroupInfo,
    idx: u64,
) -> AffinityGroupKeyRange {
    let (start_key, end_key) = codec.encode_region_range(
        &tidb_tablecodec::table_key::encode_table_prefix(g.range_start(idx)),
        &tidb_tablecodec::table_key::encode_table_prefix(g.range_end(idx)),
    );
    AffinityGroupKeyRange { start_key, end_key }
}

/// Reads all partition groups from a metadata snapshot.
pub fn list_partition_groups_from_snapshot<S: MetaSnapshot>(
    snapshot: &mut S,
) -> Result<Vec<PartitionGroupInfo>, DdlPlanError> {
    tidb_infoschema::cluster_catalog::with_meta_reader(snapshot, |meta| {
        meta.list_partition_groups()
    })
    .map_err(DdlPlanError::Meta)
}

/// Reads a single partition group by case-insensitive name.
pub fn get_partition_group_by_name<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &str,
) -> Result<Option<PartitionGroupInfo>, DdlPlanError> {
    let lower = name.to_ascii_lowercase();
    let groups = list_partition_groups_from_snapshot(snapshot)?;
    Ok(groups.into_iter().find(|g| g.name.lowercase() == lower))
}

fn check_partition_group_enabled() -> Result<(), DdlPlanError> {
    if !tidb_vardef::ENABLE_PARTITION_GROUP.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_PARTITION_GROUP.gen_with_stack_by_args(&[
                "partition group is disabled, set GLOBAL tidb_enable_partition_group = ON to use it"
                    .into(),
            ]),
        ));
    }
    Ok(())
}

/// Go `executor.CreatePartitionGroup` up to job construction.
/// Returns `Ok(None)` when `IF NOT EXISTS` suppresses an existing-group error.
pub fn create_partition_group_job<S: MetaSnapshot>(
    snapshot: &mut S,
    stmt: &tidb_ast::CreatePartitionGroupStmt,
    context: &dyn DdlSessionContext,
    warnings: &mut Vec<tidb_context::SqlWarn>,
) -> Result<Option<crate::JobWrapper>, DdlPlanError> {
    check_partition_group_enabled()?;
    if stmt.partitions == 0 || stmt.partitions > PARTITION_COUNT_LIMIT {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_PARTITION_GROUP.gen_with_stack_by_args(&[
                format!("PARTITIONS must be between 1 and {PARTITION_COUNT_LIMIT}").into(),
            ]),
        ));
    }
    let slot_size = if stmt.max_members == 0 {
        DEFAULT_PARTITION_GROUP_MAX_MEMBERS
    } else {
        stmt.max_members
    };
    if slot_size > MAX_PARTITION_GROUP_MAX_MEMBERS {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_PARTITION_GROUP.gen_with_stack_by_args(&[
                format!("MAX_MEMBERS must be between 1 and {MAX_PARTITION_GROUP_MAX_MEMBERS}").into(),
            ]),
        ));
    }
    if get_partition_group_by_name(snapshot, &stmt.name)?.is_some() {
        let err = tidb_dbterror::ERR_PARTITION_GROUP_EXISTS
            .gen_with_stack_by_args(&[stmt.name.as_str().into()]);
        if stmt.if_not_exists {
            let mysql_err = tidb_terror::MysqlError::from_terror(&err);
            warnings.push(tidb_context::SqlWarn::with_code(
                tidb_context::WarningLevel::Note,
                mysql_err.code,
                mysql_err.message,
            ));
            return Ok(None);
        }
        return Err(DdlPlanError::from(err));
    }
    let info = PartitionGroupInfo {
        name: tidb_ast::CiString::new(&stmt.name),
        partition_num: stmt.partitions,
        slot_size,
        ..PartitionGroupInfo::default()
    };
    Ok(Some(partition_group_job(
        ActionType::ACTION_CREATE_PARTITION_GROUP,
        info,
        0,
        false,
        context,
    )))
}

/// Go `executor.DropPartitionGroup` up to job construction.
/// Returns `Ok(None)` when `IF EXISTS` suppresses a not-found error.
pub fn drop_partition_group_job<S: MetaSnapshot>(
    snapshot: &mut S,
    stmt: &tidb_ast::DropPartitionGroupStmt,
    context: &dyn DdlSessionContext,
    warnings: &mut Vec<tidb_context::SqlWarn>,
) -> Result<Option<crate::JobWrapper>, DdlPlanError> {
    let Some(group) = get_partition_group_by_name(snapshot, &stmt.name)? else {
        let err = tidb_dbterror::ERR_PARTITION_GROUP_NOT_EXISTS
            .gen_with_stack_by_args(&[stmt.name.as_str().into()]);
        if stmt.if_exists {
            let mysql_err = tidb_terror::MysqlError::from_terror(&err);
            warnings.push(tidb_context::SqlWarn::with_code(
                tidb_context::WarningLevel::Note,
                mysql_err.code,
                mysql_err.message,
            ));
            return Ok(None);
        }
        return Err(DdlPlanError::from(err));
    };
    let group_id = group.id;
    Ok(Some(partition_group_job(
        ActionType::ACTION_DROP_PARTITION_GROUP,
        group,
        group_id,
        true,
        context,
    )))
}

fn partition_group_job(
    action: ActionType,
    group: PartitionGroupInfo,
    schema_id: i64,
    id_allocated: bool,
    job_context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    let mut job = session_job(job_context, action);
    job.schema_id = schema_id;
    job.schema_name = group.name.lowercase().to_owned().into();
    job.involving_schema_info = GoSharedSlice::from_vec(vec![InvolvingSchemaInfo {
        partition_group: group.name.lowercase().to_owned().into(),
        ..InvolvingSchemaInfo::default()
    }]);
    let args = PartitionGroupArgs {
        pg_info: GoField::new(Some(GoShared::new(group))),
    };
    crate::JobWrapper {
        job,
        args: JobArgsValue::PartitionGroup(Some(GoShared::new(args))),
        id_allocated,
    }
}

fn decode_pg_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PartitionGroupInfo, DdlPlanError> {
    let args = tidb_model::get_partition_group_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("partition group job has nil args".to_owned()),
            )
        })?;
    let info = args.read().pg_info.get();
    info.map(|info| info.read().clone()).ok_or_else(|| {
        cancel_ddl_job(
            active,
            DdlPlanError::Encode("partition group job has no pg_info".to_owned()),
        )
    })
}

fn is_affinity_group_not_found(err: &tidb_domain_affinity::PdHttpError) -> bool {
    let msg = err.to_string();
    msg.contains("ErrAffinityGroupNotFound")
        || msg.contains("status: '404")
        || matches!(
            err,
            tidb_domain_affinity::PdHttpError::GroupNotFound(_)
                | tidb_domain_affinity::PdHttpError::Status {
                    status_code: 404,
                    ..
                }
        )
}

pub(super) fn delete_affinity_groups_in_batches(ids: &[String]) -> Result<(), DdlPlanError> {
    for chunk in ids.chunks(PD_AFFINITY_GROUP_BATCH_SIZE) {
        if let Err(err) = tidb_domain_affinity::delete_groups(chunk) {
            if !is_affinity_group_not_found(&err) {
                return Err(DdlPlanError::Encode(format!(
                    "delete partition group affinity groups: {err}"
                )));
            }
        }
    }
    Ok(())
}

fn create_partition_group_affinity_groups(
    codec: &dyn LabelCodec,
    g: &PartitionGroupInfo,
) -> Result<(), DdlPlanError> {
    let total = g.partition_num as usize;
    let mut start = 0usize;
    while start < total {
        let end = (start + PD_AFFINITY_GROUP_BATCH_SIZE).min(total);
        let mut batch = BTreeMap::new();
        for i in start..end {
            batch.insert(
                g.affinity_group_ids[i].clone(),
                vec![partition_group_key_range(codec, g, i as u64)],
            );
        }
        tidb_domain_affinity::create_groups_if_not_exists(&batch).map_err(|err| {
            DdlPlanError::Encode(format!("create partition group affinity groups: {err}"))
        })?;
        start = end;
    }

    let stores = tidb_domain_affinity::list_up_store_ids()
        .map_err(|err| DdlPlanError::Encode(format!("list Up stores for partition group: {err}")))?;
    if stores.is_empty() {
        return Ok(());
    }
    for (i, id) in g.affinity_group_ids.iter().enumerate() {
        let leader = stores[i % stores.len()];
        tidb_domain_affinity::update_group_peers(id, leader, &stores).map_err(|err| {
            DdlPlanError::Encode(format!("set leader of affinity group {id}: {err}"))
        })?;
    }
    Ok(())
}

/// Go `onCreatePartitionGroup`.
pub(super) fn on_create_partition_group(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut g = decode_pg_args(active)?;
    g.affinity_group_ids = {
        let codec = txn.keyspace();
        (0..g.partition_num)
            .map(|i| partition_group_affinity_group_id(codec, g.id, i))
            .collect()
    };

    if active.job.state == JobState::ROLLINGBACK {
        delete_affinity_groups_in_batches(&g.affinity_group_ids)?;
        active
            .job
            .finish_db_job(JobState::ROLLBACK_DONE, SchemaState::NONE, 0, None);
        return Ok(action_step(job_only_write(active.job.id, Vec::new())));
    }

    {
        let meta = txn.meta();
        let existing = meta
            .list_partition_groups()
            .map_err(|error| job_meta_error(&meta, error))?;
        for other in existing {
            if other.name.lowercase() == g.name.lowercase() && other.id != g.id {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::from(
                        tidb_dbterror::ERR_PARTITION_GROUP_EXISTS
                            .gen_with_stack_by_args(&[g.name.original().into()]),
                    ),
                ));
            }
        }
    }

    create_partition_group_affinity_groups(txn.keyspace(), &g)?;
    let meta = txn.meta();

    g.state = SchemaState::PUBLIC;
    meta.create_partition_group(&g)
        .map_err(|error| job_meta_error(&meta, error))?;
    active.job.schema_id = g.id;
    let (schema_version, diff) = update_schema_version(
        &meta,
        active,
        SchemaDiff {
            action_type: active.job.type_,
            schema_id: g.id,
            ..SchemaDiff::default()
        },
    )?;
    active
        .job
        .finish_db_job(JobState::DONE, SchemaState::PUBLIC, schema_version, None);
    let mut write = job_only_write(active.job.id, Vec::new());
    write.schema_version = schema_version;
    write.diff = diff;
    Ok(action_step(write))
}

/// Go `onDropPartitionGroup`: PUBLIC -> DELETE_ONLY -> NONE.
pub(super) fn on_drop_partition_group(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args_info = decode_pg_args(active)?;
    let meta = txn.meta();
    let mut g = match meta.partition_group(args_info.id) {
        Ok(g) => g,
        Err(_) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_dbterror::ERR_PARTITION_GROUP_NOT_EXISTS
                        .gen_with_stack_by_args(&[args_info.name.original().into()]),
                ),
            ));
        }
    };

    match g.state {
        SchemaState::PUBLIC => {
            let mut refs = Vec::new();
            let dbs = meta
                .databases()
                .map_err(|error| job_meta_error(&meta, error))?;
            for db in dbs {
                let tables = meta
                    .list_tables(db.id, || false)
                    .map_err(|error| job_meta_error(&meta, error))?;
                for tbl in tables {
                    if tbl
                        .partition_group
                        .as_ref()
                        .is_some_and(|pg| pg.read().id == g.id)
                    {
                        refs.push(format!("{}.{}", db.name.original(), tbl.name.original()));
                    }
                }
            }
            if !refs.is_empty() {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::from(
                        tidb_dbterror::ERR_INVALID_PARTITION_GROUP.gen_with_stack_by_args(&[
                            format!(
                                "partition group {} is still referenced by {} (including dropped tables that can be recovered)",
                                g.name.original(),
                                refs.join(", ")
                            )
                            .into(),
                        ]),
                    ),
                ));
            }
            g.state = SchemaState::DELETE_ONLY;
            meta.update_partition_group(&g)
                .map_err(|error| job_meta_error(&meta, error))?;
            active.job.schema_state = SchemaState::DELETE_ONLY;
            Ok(action_step(job_only_write(active.job.id, Vec::new())))
        }
        SchemaState::DELETE_ONLY => {
            delete_affinity_groups_in_batches(&g.affinity_group_ids)?;
            meta.drop_partition_group(g.id)
                .map_err(|error| job_meta_error(&meta, error))?;
            let (schema_version, diff) = update_schema_version(
                &meta,
                active,
                SchemaDiff {
                    action_type: active.job.type_,
                    schema_id: g.id,
                    ..SchemaDiff::default()
                },
            )?;
            active
                .job
                .finish_db_job(JobState::DONE, SchemaState::NONE, schema_version, None);
            let mut write = job_only_write(active.job.id, Vec::new());
            write.schema_version = schema_version;
            write.diff = diff;
            Ok(action_step(write))
        }
        other => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("partition group"),
                FormatArg::new(other.to_string(), other.0.to_string(), "model.SchemaState"),
            ]),
        )),
    }
}

/// Go `checkPartitionGroupMember`: resolves `TableInfo.partition_group` and
/// enforces the member contract before submitting `CREATE TABLE`.
pub fn check_partition_group_member<S: MetaSnapshot>(
    snapshot: &mut S,
    info: &mut TableInfo,
) -> Result<(), DdlPlanError> {
    let Some(ref_shared) = info.partition_group.clone() else {
        return Ok(());
    };
    check_partition_group_enabled()?;
    let ref_name = ref_shared.read().name.original().to_owned();
    let Some(g) = get_partition_group_by_name(snapshot, &ref_name)? else {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_PARTITION_GROUP_NOT_EXISTS
                .gen_with_stack_by_args(&[ref_name.as_str().into()]),
        ));
    };
    if g.state != SchemaState::PUBLIC {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_PARTITION_GROUP_NOT_EXISTS
                .gen_with_stack_by_args(&[ref_name.as_str().into()]),
        ));
    }
    {
        let mut r = ref_shared.write();
        r.id = g.id;
        r.name = g.name.clone();
    }

    validate_member(info, &g)
}

fn validate_member(info: &TableInfo, g: &PartitionGroupInfo) -> Result<(), DdlPlanError> {
    let invalid = |reason: String| -> DdlPlanError {
        DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_PARTITION_GROUP.gen_with_stack_by_args(&[format!(
                "table {} cannot join partition group {}: {reason}",
                info.name.original(),
                g.name.original()
            )
            .into()]),
        )
    };
    let Some(pi) = info.get_partition_info() else {
        return Err(invalid("member tables must be partitioned by HASH".to_owned()));
    };
    let pi_guard = pi.read();
    if pi_guard.partition_type != tidb_ast::PartitionType::HASH {
        return Err(invalid("member tables must be partitioned by HASH".to_owned()));
    }
    if pi_guard.definitions.len() as u64 != g.partition_num {
        return Err(invalid(format!(
            "member tables must have {} partitions",
            g.partition_num
        )));
    }
    let expr_col = pi_guard.expr.trim().trim_matches('`').to_owned();
    let col_ok = info
        .columns
        .iter_deref()
        .find(|c| {
            let c = c.read();
            c.state == SchemaState::PUBLIC && c.name.lowercase() == expr_col.to_ascii_lowercase()
        })
        .is_some_and(|c| c.read().field_type.code().is_integer_type());
    if !col_ok {
        return Err(invalid(
            "the partition expression must be a single integer column".to_owned(),
        ));
    }
    if info.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(invalid("temporary tables are not supported".to_owned()));
    }
    if info.affinity.is_some() {
        return Err(invalid("the AFFINITY option is not supported".to_owned()));
    }
    if info.placement_policy_ref.is_some() {
        return Err(invalid("placement policies are not supported".to_owned()));
    }
    for def in pi_guard.definitions.snapshot() {
        if def.placement_policy_ref.is_some() {
            return Err(invalid("placement policies are not supported".to_owned()));
        }
    }
    for idx in info.indices.iter_deref() {
        if idx.read().global {
            return Err(invalid("global indexes are not supported".to_owned()));
        }
    }
    Ok(())
}

/// Go `checkPartitionGroupMemberOnOwner`: verifies the group is still PUBLIC
/// and all partition IDs lie in the reserved ranges.
pub(super) fn check_partition_group_member_on_owner(
    txn: &mut JobTxn<'_>,
    info: &TableInfo,
) -> Result<(), DdlPlanError> {
    let Some(ref_shared) = &info.partition_group else {
        return Ok(());
    };
    let pg_ref = ref_shared.read().clone();
    let meta = txn.meta();
    let g = match meta.partition_group(pg_ref.id) {
        Ok(g) if g.state == SchemaState::PUBLIC => g,
        _ => {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_PARTITION_GROUP_NOT_EXISTS
                    .gen_with_stack_by_args(&[pg_ref.name.original().into()]),
            ));
        }
    };
    validate_member(info, &g)?;
    if let Some(pi) = info.get_partition_info() {
        for (i, def) in pi.read().definitions.snapshot().iter().enumerate() {
            let idx = i as u64;
            if def.id < g.range_start(idx) || def.id >= g.range_end(idx) {
                return Err(DdlPlanError::Encode(format!(
                    "partition {} of table {} has ID {} outside of partition group {} range {i}",
                    def.name.original(),
                    info.name.original(),
                    def.id,
                    g.name.original()
                )));
            }
        }
    }
    Ok(())
}

/// Go `rejectPartitionGroupMember`.
pub fn reject_partition_group_member(info: &TableInfo, op: &str) -> Result<(), DdlPlanError> {
    if info.partition_group.is_some() {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&[format!("{op} of a partition group member table").into()]),
        ));
    }
    Ok(())
}

/// Go `deleteAffinityGroupsOfCancelledJob` helper for `ActionCreatePartitionGroup`.
pub(super) fn delete_cancelled_create_partition_group_affinity(
    txn: &mut JobTxn<'_>,
    job: &mut Job,
) -> Result<(), String> {
    let Some(args) = tidb_model::get_partition_group_args(job)
        .map_err(|e| e.to_string())?
    else {
        return Ok(());
    };
    let Some(pg_info) = args.read().pg_info.get() else {
        return Ok(());
    };
    let g = pg_info.read();
    let codec = txn.keyspace();
    let ids: Vec<String> = (0..g.partition_num)
        .map(|i| partition_group_affinity_group_id(codec, g.id, i))
        .collect();
    delete_affinity_groups_in_batches(&ids).map_err(|e| e.to_string())
}

/// Go `warnPartitionGroupLowSlots`: appends a warning if < 10% slots remain.
pub fn warn_partition_group_low_slots<S: MetaSnapshot>(
    snapshot: &mut S,
    info: &TableInfo,
    warnings: &mut Vec<tidb_context::SqlWarn>,
) {
    let Some(pg_ref) = &info.partition_group else {
        return;
    };
    let name = pg_ref.read().name.original().to_owned();
    let Ok(Some(g)) = get_partition_group_by_name(snapshot, &name) else {
        return;
    };
    let remaining = g.remaining_slots();
    if remaining * 10 < g.slot_size {
        let err = tidb_dbterror::ERR_INVALID_PARTITION_GROUP.gen_with_stack_by_args(&[format!(
            "partition group {} has {remaining} of {} member slots left; every member table, TRUNCATE TABLE and TRUNCATE PARTITION takes one",
            g.name.original(),
            g.slot_size
        )
        .into()]);
        let mysql_err = tidb_terror::MysqlError::from_terror(&err);
        warnings.push(tidb_context::SqlWarn::with_code(
            tidb_context::WarningLevel::Warning,
            mysql_err.code,
            mysql_err.message,
        ));
    }
}
