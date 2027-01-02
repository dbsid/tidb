// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! End-to-end verification for the Plan-Cache-derived, Epoch-guarded direct
//! prepared `PointGet` fast path (`Stage 1B`).

use super::node_fixture::*;
use super::point_get_max_ts::warm_masking_policy_cache;
use crate::tests_support::execute_binary;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tidb_datatype::Datum;
use tidb_param::PreparedValue;

struct ReadyLocalBackend;

impl tikv_client::local::LocalBackend for ReadyLocalBackend {
    fn store_id(&self) -> u64 {
        1
    }
    fn store_addr(&self) -> &str {
        "127.0.0.1:24160"
    }
    fn call_batch_cmd_bytes(
        &self,
        _req_bytes: Vec<u8>,
    ) -> Option<tikv_client::local::LocalBoxFuture<tikv_client::Result<Vec<u8>>>> {
        None
    }
}

struct KillSwitchResetGuard(Arc<dyn tikv_client::local::LocalBackend>);

impl Drop for KillSwitchResetGuard {
    fn drop(&mut self) {
        tikv_client::local::unregister_local_backend_if(&self.0);
        crate::set_fast_point_get_enabled(None);
    }
}

fn summary_counts(sql: &str) -> (i64, bool) {
    let (_, digest) = tidb_parser::normalize_digest(sql);
    let target = digest.to_string();
    tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP
        .summary_map_values()
        .iter()
        .fold((0, false), |(execs, cached), record| {
            let record = record.lock().unwrap();
            if record.digest == target {
                let cum = record.cumulative();
                (execs + cum.exec_count, cached || cum.plan_in_cache)
            } else {
                (execs, cached)
            }
        })
}

#[test]
fn plan_cache_derived_fast_point_get_end_to_end_observability_and_epoch_invalidation() {
    let backend: Arc<dyn tikv_client::local::LocalBackend> = Arc::new(ReadyLocalBackend);
    tikv_client::local::register_local_backend(Arc::clone(&backend));
    let _reset = KillSwitchResetGuard(backend);
    crate::set_fast_point_get_enabled(Some(true));

    let (mut session, node) = open_session_with_tables(&[
        "CREATE TABLE fp_cache_t (
            id BIGINT PRIMARY KEY,
            c VARCHAR(32),
            u INT UNSIGNED NOT NULL,
            opt VARCHAR(16),
            INDEX idx_u(u)
        )",
    ]);
    warm_masking_policy_cache(&mut session);
    session
        .node_conn()
        .execute_write(
            "INSERT INTO fp_cache_t (id, c, u, opt) VALUES
             (1, 'alpha', 4000000000, NULL),
             (2, 'beta', 7, 'ok')",
        )
        .expect("seed rows");

    node.cluster
        .direct_local_point_get_enabled
        .store(true, Ordering::Release);

    // 1. Prepare `SELECT *` and an aliased projection with UNSIGNED + omitted-NULL column.
    let sql_star = "SELECT * FROM fp_cache_t WHERE id = ?";
    let stmt_star = session
        .node_conn()
        .prepare_general(sql_star)
        .expect("prepare SELECT *");
    let mut row_buf = Vec::new();

    // Before Execution #1 populates the Prepared Plan Cache, fast path MUST bail out cleanly.
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("pre-cache probe")
            .is_none()
    );
    assert_eq!(
        node.cluster.direct_local_point_gets.load(Ordering::Acquire),
        0
    );

    let summary_before = summary_counts(sql_star);

    // Execution #1 runs through `execute_general`, compiling `PhysicalPlan::PointGet`,
    // registering the statement summary digest, and stamping `CachedFastPointGet`.
    let _ = execute_binary(&mut session, &stmt_star, &[1]);
    let after_exec1 = summary_counts(sql_star);
    assert_eq!(
        after_exec1.0,
        summary_before.0 + 1,
        "Execution #1 registers statement summary"
    );

    let opened_before = node.cluster.opened.load(Ordering::Acquire);
    let max_ts_before = node.cluster.opened_at_max_ts.load(Ordering::Acquire);

    // Execution #2 (`id = 1`, where `opt` is an omitted v2 NULL without default) hits the fast path!
    let out1 = session
        .node_conn()
        .try_execute_fast_prepared_point_get(
            &stmt_star,
            &[PreparedValue::SignedLongLong(1)],
            &mut row_buf,
        )
        .expect("fast point get id=1")
        .expect("must hit Plan-Cache-derived fast path");
    assert!(out1.found);
    assert_eq!(
        node.cluster.direct_local_point_gets.load(Ordering::Acquire),
        1
    );
    assert_eq!(node.cluster.opened.load(Ordering::Acquire), opened_before);
    assert_eq!(
        node.cluster.opened_at_max_ts.load(Ordering::Acquire),
        max_ts_before
    );
    // Verify MySQL binary row packet: 4 columns -> 2-byte header `[0x00, 0x20]` (`opt` at idx=3 -> bit 5),
    // followed by `1i64`, `\x05alpha`, `4000000000u32`.
    let mut expected_row1 = vec![0x00, 0x20];
    expected_row1.extend_from_slice(&1i64.to_le_bytes());
    expected_row1.push(5);
    expected_row1.extend_from_slice(b"alpha");
    expected_row1.extend_from_slice(&4_000_000_000u32.to_le_bytes());
    assert_eq!(row_buf, expected_row1);

    // Observability #1: `SELECT @@last_plan_from_cache` MUST report `1`!
    assert_eq!(
        rows(&mut session, "SELECT @@last_plan_from_cache"),
        vec![vec![Datum::Int(1)]]
    );

    // Execution #3 (`id = 2`, all non-null) and Execution #4 (`id = 999`, not found).
    let out2 = session
        .node_conn()
        .try_execute_fast_prepared_point_get(
            &stmt_star,
            &[PreparedValue::SignedLongLong(2)],
            &mut row_buf,
        )
        .expect("fast point get id=2")
        .expect("must hit fast path for id=2");
    assert!(out2.found);
    let mut expected_row2 = vec![0x00, 0x00];
    expected_row2.extend_from_slice(&2i64.to_le_bytes());
    expected_row2.push(4);
    expected_row2.extend_from_slice(b"beta");
    expected_row2.extend_from_slice(&7u32.to_le_bytes());
    expected_row2.push(2);
    expected_row2.extend_from_slice(b"ok");
    assert_eq!(row_buf, expected_row2);

    let out_miss = session
        .node_conn()
        .try_execute_fast_prepared_point_get(
            &stmt_star,
            &[PreparedValue::SignedLongLong(999)],
            &mut row_buf,
        )
        .expect("fast point get id=999")
        .expect("must hit fast path for missing key");
    assert!(!out_miss.found);
    assert!(row_buf.is_empty());
    assert_eq!(
        node.cluster.direct_local_point_gets.load(Ordering::Acquire),
        3
    );

    // Observability #2: `statements_summary` records all 3 fast-path executions and marks `plan_in_cache = true`!
    if tidb_stmtsummary::v2::stmtsummary::enabled() {
        let after_fast3 = summary_counts(sql_star);
        assert_eq!(after_fast3.0, after_exec1.0 + 3);
        assert!(after_fast3.1, "statements_summary must record plan_in_cache = true");
    }

    // 2. Aliased table & column projection (`SELECT a.c AS val, a.u FROM fp_cache_t a WHERE a.id = ?`).
    let stmt_alias = session
        .node_conn()
        .prepare_general("SELECT a.c AS val, a.u FROM fp_cache_t a WHERE a.id = ?")
        .expect("prepare aliased query");
    let _ = execute_binary(&mut session, &stmt_alias, &[1]);
    let alias_out = session
        .node_conn()
        .try_execute_fast_prepared_point_get(
            &stmt_alias,
            &[PreparedValue::SignedLongLong(1)],
            &mut row_buf,
        )
        .expect("aliased fast point get")
        .expect("aliased PointGet must hit Plan-Cache-derived fast path");
    assert!(alias_out.found);
    let mut expected_alias = vec![0x00, 0x00, 5];
    expected_alias.extend_from_slice(b"alpha");
    expected_alias.extend_from_slice(&4_000_000_000u32.to_le_bytes());
    assert_eq!(row_buf, expected_alias);

    // 3. Non-PointGet query (`WHERE u = ?` secondary index / range) stamps negative eligibility (`None`).
    let stmt_idx = session
        .node_conn()
        .prepare_general("SELECT c FROM fp_cache_t WHERE u = ?")
        .expect("prepare secondary index query");
    let _ = execute_binary(&mut session, &stmt_idx, &[7]);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_idx,
                &[PreparedValue::SignedLongLong(7)],
                &mut row_buf,
            )
            .expect("non-pk probe")
            .is_none()
    );

    // 4. O(1) Epoch invalidation on session variable mutation (`SET sql_select_limit = 1`).
    rows(&mut session, "SET sql_select_limit = 1");
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("select_limit=1 probe")
            .is_none(),
        "vars_generation bump + select_limit gate must fail closed"
    );
    rows(&mut session, "SET sql_select_limit = DEFAULT");
    let _ = execute_binary(&mut session, &stmt_star, &[1]);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("restored select_limit probe")
            .is_some()
    );

    // 5. Explicit transaction (`BEGIN`) fails closed without clearing autocommit epoch.
    rows(&mut session, "BEGIN");
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("explicit txn probe")
            .is_none()
    );
    rows(&mut session, "COMMIT");

    // 6. Runtime kill-switch (`TIDB_ONE_FAST_POINT_GET=0` / `set_fast_point_get_enabled(Some(false))`).
    crate::set_fast_point_get_enabled(Some(false));
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("kill-switch OFF probe")
            .is_none()
    );
    crate::set_fast_point_get_enabled(Some(true));
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("kill-switch ON probe")
            .is_some()
    );

    // 7a. Cross-connection peer DDL bumping `schema_meta_version` invalidates epoch immediately!
    let mut moved = (*node.catalog.get_latest()).clone();
    moved.set_schema_meta_version(moved.schema_meta_version() + 1);
    node.catalog.upsert(moved);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("post-peer-DDL immediate probe")
            .is_none(),
        "schema_meta_version bump must fail closed immediately"
    );
    // Re-validating through `execute_general` when `fp_cache_t` was untouched re-stamps the new epoch.
    let _ = execute_binary(&mut session, &stmt_star, &[1]);
    let after_peer_ddl = session
        .node_conn()
        .try_execute_fast_prepared_point_get(
            &stmt_star,
            &[PreparedValue::SignedLongLong(1)],
            &mut row_buf,
        )
        .expect("re-stamped post-peer-DDL probe")
        .expect("untouched table re-stamps cleanly");
    assert_eq!(after_peer_ddl.schema_version, 12);

    // 7b. Column-resize DDL (`c VARCHAR(32) -> VARCHAR(64)`) both invalidates epoch AND rejects
    // stale PREPARE-time `ResultFieldMetadata` until the client re-prepares!
    let mut resized_catalog = loaded_catalog_with(vec![created_table(
        "app",
        "CREATE TABLE fp_cache_t (
            id BIGINT PRIMARY KEY,
            c VARCHAR(64),
            u INT UNSIGNED NOT NULL,
            opt VARCHAR(16),
            INDEX idx_u(u)
        )",
        after_peer_ddl.table_id,
    )]);
    resized_catalog.set_schema_meta_version(13);
    node.catalog.upsert(resized_catalog);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("post-resize immediate probe")
            .is_none()
    );
    warm_masking_policy_cache(&mut session);
    // Even after running `execute_general` on the old prepared statement, `stmt_star`'s
    // PREPARE-time `ResultFieldMetadata` still says `VARCHAR(32)` != live `VARCHAR(64)`,
    // so `result_field_matches_live_column` refuses to stamp `stmt_star`, whereas a freshly
    // prepared statement succeeds!
    let _ = execute_binary(&mut session, &stmt_star, &[1]);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_star,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("stale PREPARE wire metadata probe")
            .is_none()
    );
    let stmt_reprepared = session
        .node_conn()
        .prepare_general(sql_star)
        .expect("re-prepare after DDL");
    let _ = execute_binary(&mut session, &stmt_reprepared, &[1]);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_reprepared,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("fresh PREPARE after DDL probe")
            .is_some()
    );

    // 8. P1-7: Autocommit `SELECT ... FOR UPDATE` must NEVER be stamped into fast_point_get_cache
    // (otherwise SELECT-only users would bypass UPDATE privilege checks on Execution #2+).
    let stmt_for_update = session
        .node_conn()
        .prepare_general("SELECT c FROM fp_cache_t WHERE id = ? FOR UPDATE")
        .expect("prepare FOR UPDATE");
    let _ = execute_binary(&mut session, &stmt_for_update, &[1]);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_for_update,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("FOR UPDATE probe")
            .is_none(),
        "FOR UPDATE must never be admitted to fast_point_get_cache"
    );

    // 9. P1-8: Non-SET_VAR optimizer/execution hints must NEVER be stamped (otherwise hints like
    // MAX_EXECUTION_TIME / READ_CONSISTENT_REPLICA are silently dropped on Execution #2+).
    for hinted_sql in [
        "SELECT /*+ MAX_EXECUTION_TIME(500) */ c FROM fp_cache_t WHERE id = ?",
        "SELECT /*+ READ_CONSISTENT_REPLICA() */ c FROM fp_cache_t WHERE id = ?",
    ] {
        let stmt_hinted = session
            .node_conn()
            .prepare_general(hinted_sql)
            .expect("prepare hinted query");
        let _ = execute_binary(&mut session, &stmt_hinted, &[1]);
        assert!(
            session
                .node_conn()
                .try_execute_fast_prepared_point_get(
                    &stmt_hinted,
                    &[PreparedValue::SignedLongLong(1)],
                    &mut row_buf,
                )
                .expect("hinted probe")
                .is_none(),
            "hinted query `{hinted_sql}` must never be admitted to fast_point_get_cache"
        );
    }

    // 10. P1-9: `SQL_CALC_FOUND_ROWS` must NEVER be stamped into fast_point_get_cache.
    let stmt_calc = session
        .node_conn()
        .prepare_general("SELECT SQL_CALC_FOUND_ROWS c FROM fp_cache_t WHERE id = ?")
        .expect("prepare SQL_CALC_FOUND_ROWS");
    let _ = execute_binary(&mut session, &stmt_calc, &[1]);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_calc,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("SQL_CALC_FOUND_ROWS probe")
            .is_none(),
        "SQL_CALC_FOUND_ROWS must never be admitted to fast_point_get_cache"
    );

    // 11. P1-10: `ADMIN FLUSH SESSION PLAN_CACHE` and `ADMIN FLUSH INSTANCE PLAN_CACHE`
    // must immediately invalidate fast_point_get_cache (same-session and epoch-wide).
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_reprepared,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("pre-flush probe")
            .is_some()
    );
    rows(&mut session, "ADMIN FLUSH SESSION PLAN_CACHE");
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_reprepared,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("post-session-flush probe")
            .is_none(),
        "ADMIN FLUSH SESSION PLAN_CACHE must clear fast_point_get_cache"
    );
    let _ = execute_binary(&mut session, &stmt_reprepared, &[1]);
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_reprepared,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("re-stamped before instance flush")
            .is_some()
    );
    rows(&mut session, "ADMIN FLUSH INSTANCE PLAN_CACHE");
    assert!(
        session
            .node_conn()
            .try_execute_fast_prepared_point_get(
                &stmt_reprepared,
                &[PreparedValue::SignedLongLong(1)],
                &mut row_buf,
            )
            .expect("post-instance-flush probe")
            .is_none(),
        "ADMIN FLUSH INSTANCE PLAN_CACHE must bump plan_cache_epoch and invalidate fast_point_get_cache"
    );

    // 12. P2-6: Verify last_query_info (for_update_ts, txn_scope), active_resource_group,
    // and Prometheus counters stay in sync on fast hit.
    let _ = execute_binary(&mut session, &stmt_reprepared, &[1]);
    let before_pc_hits = tidb_planner_core_metrics::get_plan_cache_hit_counter(false).get();
    let hit = session
        .node_conn()
        .try_execute_fast_prepared_point_get(
            &stmt_reprepared,
            &[PreparedValue::SignedLongLong(1)],
            &mut row_buf,
        )
        .expect("observability parity probe")
        .expect("fast point get hit");
    assert!(hit.found);
    assert_eq!(session.vars.last_query_info.start_ts, u64::MAX);
    assert_eq!(session.vars.last_query_info.for_update_ts, u64::MAX);
    assert_eq!(session.vars.last_query_info.txn_scope, "global");
    assert_eq!(session.active_resource_group(), session.vars.resource_group);
    assert!(
        tidb_planner_core_metrics::get_plan_cache_hit_counter(false).get() > before_pc_hits,
        "fast point get must increment prepared plan cache hit counter"
    );

    // 13. P1-11: When persistent statement summary is active (`supports_fast_update() == false`),
    // try_execute_fast_prepared_point_get must bail out BEFORE calling storage (zero wasted KV reads).
    let prev_persistent = tidb_config::config_tree::config::get_global_config()
        .instance
        .stmt_summary_enable_persistent;
    tidb_config::config_tree::config::update_global(|c| {
        c.instance.stmt_summary_enable_persistent = true;
    });
    let kv_before = node.cluster.direct_local_point_gets.load(Ordering::Acquire);
    let persistent_res = session
        .node_conn()
        .try_execute_fast_prepared_point_get(
            &stmt_reprepared,
            &[PreparedValue::SignedLongLong(1)],
            &mut row_buf,
        )
        .expect("persistent stmtsummary probe");
    let kv_after = node.cluster.direct_local_point_gets.load(Ordering::Acquire);
    tidb_config::config_tree::config::update_global(|c| {
        c.instance.stmt_summary_enable_persistent = prev_persistent;
    });
    assert!(
        persistent_res.is_none(),
        "persistent stmtsummary must bail out to execute_general"
    );
    assert_eq!(
        kv_before, kv_after,
        "persistent stmtsummary bailout must happen BEFORE calling try_direct_local_point_get"
    );
}
