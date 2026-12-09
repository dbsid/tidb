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

//! What a running statement publishes about its plan for the process list
//! and the statement summary (Go `StatementContext`'s plan fields and
//! `ProcessInfo.Plan`).

use std::collections::BTreeMap;
use std::sync::Arc;

/// The physical plan a connection last executed, shared with
/// `EXPLAIN FOR CONNECTION` (Go's `ProcessInfo.Plan`, an `any` there too):
/// the planner's plan, which the statement context does not need to know.
#[derive(Clone)]
pub struct StoredPlan(Arc<dyn std::any::Any + Send + Sync>);

impl StoredPlan {
    /// Stores `plan`.
    pub fn new<T: std::any::Any + Send + Sync>(plan: Arc<T>) -> Self {
        Self(plan)
    }

    /// The stored plan as `T`, when it is one.
    #[must_use]
    pub fn get<T: std::any::Any + Send + Sync>(&self) -> Option<Arc<T>> {
        Arc::clone(&self.0).downcast::<T>().ok()
    }

    /// Borrows the stored plan as `&T` without cloning the `Arc`.
    #[must_use]
    pub fn downcast_ref<T: std::any::Any + Send + Sync>(&self) -> Option<&T> {
        self.0.downcast_ref::<T>()
    }
}

impl std::fmt::Debug for StoredPlan {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StoredPlan")
    }
}

impl PartialEq for StoredPlan {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Plan-derived fields Go publishes on `sessmgr.ProcessInfo` when the
/// ordinary executor is built.
/// Go `ExecStmt`'s `LazyInfo.GetEncodedPlan` / `GetBinaryPlan` for a plan
/// published without its encodings: renders `(encoded, binary)` only when a
/// consumer (the statement summary's sample, the slow log) needs them.
#[derive(Clone)]
pub struct PlanSource(pub Arc<dyn Fn() -> Option<(String, String)> + Send + Sync>);

impl PlanSource {
    /// The `(encoded, binary)` plans, empty when the plan cannot be rendered.
    #[must_use]
    pub fn render(&self) -> (String, String) {
        (self.0)().unwrap_or_default()
    }
}

impl std::fmt::Debug for PlanSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("PlanSource")
    }
}

impl PartialEq for PlanSource {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Go `SetProcessInfo(..., mysql.ComSleep, ...)`'s `GetBriefBinaryPlan(p)`
/// once the statement ended: re-encodes the published plan's brief binary
/// plan with the runtime stats and memory its execution left.
#[derive(Clone)]
pub struct BriefPlanSource(pub Arc<dyn Fn() -> String + Send + Sync>);

impl std::fmt::Debug for BriefPlanSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("BriefPlanSource")
    }
}

impl PartialEq for BriefPlanSource {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Plan-derived process metadata invariant across hits of one cached physical
/// plan (Go `PlanCacheStmt.NormalizedPlan`/`PlanDigest` plus static process
/// metadata).
/// Lazy renderer for both reproducing optimizer hints (`GenHintsFromFlatPlan`)
/// and `(encoded_plan, binary_plan)` sharing a single catalog/context capture
/// without pinning `Arc<PhysicalPlan>` inside [`CachedPlanProcessMeta`].
pub trait CachedPlanMetaRenderer: Send + Sync {
    /// Produces reproducing optimizer hints for `stmt_plan`.
    fn plan_hints(&self, stmt_plan: &StoredPlan) -> Vec<tidb_ast::Hint>;
    /// Returns true if `zone_any` differs from the renderer's default timezone.
    fn zone_differs(&self, zone_any: &dyn std::any::Any) -> bool;
    /// Returns true if `redact_log` differs from the renderer's default `tidb_redact_log`.
    fn redact_log_differs(&self, redact_log: &str) -> bool;
    /// Encodes `(encoded_plan, binary_plan)` for a single execution using its live
    /// rebound `stmt_plan`, runtime statistics, memory trackers, timezone, SQL mode,
    /// redaction mode, and prepared parameters.
    #[allow(clippy::too_many_arguments)]
    fn plan_encodings(
        &self,
        stmt_plan: &StoredPlan,
        stmt_runtime_stats_coll: Option<&StoredPlan>,
        statement_memory: Option<&StoredPlan>,
        exec_zone: Option<&StoredPlan>,
        exec_sql_mode: Option<i64>,
        exec_redact_log: Option<&str>,
        exec_prepared_params: Option<&StoredPlan>,
    ) -> (String, String);
}

/// Shared handle to a [`CachedPlanMetaRenderer`].
#[derive(Clone)]
pub struct PlanMetaRenderer(pub Arc<dyn CachedPlanMetaRenderer>);

impl std::fmt::Debug for PlanMetaRenderer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PlanMetaRenderer(..)")
    }
}

impl PartialEq for PlanMetaRenderer {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CachedPlanProcessMeta {
    /// Normalized flat-plan text (Go `PlanCacheStmt.NormalizedPlan`).
    pub normalized_plan: String,
    /// Lowercase hex SHA-256 of `normalized_plan` (Go `PlanCacheStmt.PlanDigest`).
    pub plan_digest: String,
    /// Pre-decoded binary bytes of [`Self::plan_digest`] (empty when no digest).
    pub plan_digest_bytes: Arc<[u8]>,
    /// Reproducing optimizer hints (Go `GenHintsFromFlatPlan`), computed lazily
    /// on first read via `meta_renderer` when `plan_hints` is unset.
    pub plan_hints: std::sync::OnceLock<Vec<tidb_ast::Hint>>,
    /// Whether the plan is a fast plan (PointGet / TableDual).
    pub is_fast_plan: bool,
    /// Go `StmtCtx.TableIDs`.
    pub table_ids: Vec<i64>,
    /// Go `StmtCtx.IndexNames`.
    pub index_names: Vec<String>,
    /// Go `CollectPlanStatsVersion`.
    pub stats_info: std::collections::HashMap<String, u64>,
    /// Optional fallback plan snapshot retained ONLY for non-shared callers
    /// (e.g., cached DML where `publish_physical_process_info` receives `&PhysicalPlan`
    /// rather than `&Arc<PhysicalPlan>`). Shared SELECT entries leave this `None` so
    /// `CachedPlan.physical` returns to `Arc::strong_count == 1` after each execution.
    pub fallback_stored_plan: Option<StoredPlan>,
    /// Single shared lazy renderer for hints and per-execution encodings (captures no plan).
    pub meta_renderer: Option<PlanMetaRenderer>,
}

impl CachedPlanProcessMeta {
    /// Returns the cached reproducing optimizer hints, computing them lazily on
    /// first read using `stmt_plan` (or `fallback_stored_plan`) if needed.
    #[inline]
    #[must_use]
    pub fn plan_hints_slice(&self, stmt_plan: Option<&StoredPlan>) -> &[tidb_ast::Hint] {
        if let Some(hints) = self.plan_hints.get() {
            return hints;
        }
        if let (Some(renderer), Some(plan)) = (
            &self.meta_renderer,
            stmt_plan.or(self.fallback_stored_plan.as_ref()),
        ) {
            return self.plan_hints.get_or_init(|| renderer.0.plan_hints(plan));
        }
        &[]
    }

    /// Renders `(encoded_plan, binary_plan)` for the given execution without
    /// memoizing across executions/sessions so runtime stats, memory, ranges,
    /// and session timezone/sql_mode remain per-execution accurate.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn render_encodings(
        &self,
        stmt_plan: Option<&StoredPlan>,
        stmt_runtime_stats_coll: Option<&StoredPlan>,
        statement_memory: Option<&StoredPlan>,
        exec_zone: Option<&StoredPlan>,
        exec_sql_mode: Option<i64>,
        exec_redact_log: Option<&str>,
        exec_prepared_params: Option<&StoredPlan>,
    ) -> (String, String) {
        let Some(plan) = stmt_plan.or(self.fallback_stored_plan.as_ref()) else {
            return (String::new(), String::new());
        };
        self.meta_renderer.as_ref().map_or_else(Default::default, |renderer| {
            renderer.0.plan_encodings(
                plan,
                stmt_runtime_stats_coll,
                statement_memory,
                exec_zone,
                exec_sql_mode,
                exec_redact_log,
                exec_prepared_params,
            )
        })
    }

    /// Returns a [`PlanSource`] that renders `(encoded_plan, binary_plan)` lazily
    /// for a sampled execution using its per-execution runtime stats and memory.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn plan_source_for(
        self: &Arc<Self>,
        stmt_plan: Option<&StoredPlan>,
        stmt_runtime_stats_coll: Option<&StoredPlan>,
        statement_memory: Option<&StoredPlan>,
        exec_zone: Option<&StoredPlan>,
        exec_sql_mode: Option<i64>,
        exec_redact_log: Option<&str>,
        exec_prepared_params: Option<&StoredPlan>,
    ) -> Option<PlanSource> {
        let plan = stmt_plan.or(self.fallback_stored_plan.as_ref())?.clone();
        let stats = stmt_runtime_stats_coll.cloned();
        let mem = statement_memory.cloned();
        let zone = exec_zone.cloned();
        let redact_log = exec_redact_log.map(str::to_owned);
        let prepared_params = exec_prepared_params.cloned();
        let meta = Arc::clone(self);
        Some(PlanSource(Arc::new(move || {
            Some(meta.render_encodings(
                Some(&plan),
                stats.as_ref(),
                mem.as_ref(),
                zone.as_ref(),
                exec_sql_mode,
                redact_log.as_deref(),
                prepared_params.as_ref(),
            ))
        })))
    }
}

/// Shared cache cell for a `CachedPlan`'s normalized digest and static
/// process-info metadata.
#[derive(Default, Debug)]
pub struct CachedPlanDigestCell {
    /// Go `PlanCacheStmt.NormalizedPlan` / `PlanDigest`.
    pub digest: std::sync::OnceLock<(String, String)>,
    /// Static process-info metadata populated on the first execution of this
    /// cached plan entry.
    pub meta: std::sync::OnceLock<Arc<CachedPlanProcessMeta>>,
}

impl CachedPlanDigestCell {
    /// Returns the cached plan digest hex string, if already computed.
    #[must_use]
    pub fn plan_digest(&self) -> Option<&String> {
        self.digest.get().map(|(_, digest)| digest)
    }
}

/// The plan facts a statement publishes for its process-list row and its
/// statement-summary entry.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProcessPlanInfo {
    /// Go `ProcessInfo.BriefBinaryPlan`.
    pub brief_binary_plan: String,
    /// Re-encodes [`Self::brief_binary_plan`] when the statement ends.
    pub brief_plan_source: Option<BriefPlanSource>,
    /// [`Self::brief_binary_plan`] of the previous statement.
    pub previous_brief_binary_plan: String,
    /// Lazy [`Self::brief_plan_source`] retained with [`Self::previous_plan`].
    pub previous_brief_plan_source: Option<BriefPlanSource>,
    /// Go's `ProcessInfo.Plan` is an `Execute` plan: the statement is a text
    /// `EXECUTE`.
    pub in_execute: bool,
    /// [`Self::in_execute`] of the previous statement.
    pub previous_in_execute: bool,
    /// [`Self::plan`] is the last valid plan a statement without one kept
    /// (Go `SetProcessInfo` while `currentPlan` is nil).
    pub plan_retained: bool,

    /// Go `StatementContext.GetPlanDigest` normalized text: the select plan with
    /// constants and statistics removed (empty without a physical select plan).
    pub normalized_plan: String,
    /// Go `StatementContext.GetPlanDigest` digest: the sha256 of [`Self::normalized_plan`]
    /// in lowercase hex, empty when there is no normalized plan.
    pub plan_digest: String,
    /// Pre-decoded binary bytes of [`Self::plan_digest`] (empty when no digest).
    pub plan_digest_bytes: Arc<[u8]>,
    /// Go `GenHintsFromFlatPlan` over the retained plan: the hints that
    /// reproduce it, for the statement summary's `PLAN_HINT`.
    pub plan_hints: Vec<tidb_ast::Hint>,
    /// Go executor `IsFastPlan` (one optional projection over PointGet/TableDual).
    pub is_fast_plan: bool,
    /// Go `StmtCtx.TableIDs`.
    pub table_ids: Vec<i64>,
    /// Go `StmtCtx.IndexNames`.
    pub index_names: Vec<String>,
    /// Go `StmtCtx.IsDDLJobInQueue`: the statement's DDL job is queued and
    /// the session waits for it.
    pub is_ddl_job_in_queue: bool,
    /// Go `physicalop.GetStatsInfo(ProcessInfo.Plan)`.
    pub stats_info: std::collections::HashMap<String, u64>,
    /// Go `ProcessInfo.MaxExecutionTime` as `ExecStmt.Exec` publishes it:
    /// the statement's `max_execution_time` in milliseconds, zero outside a
    /// SELECT.
    pub max_execution_time: u64,
    /// Go `ProcessInfo.Time` as `ExecStmt.Exec` republishes it: when
    /// execution began, after planning, which `max_execution_time` counts
    /// from.
    pub execution_started: Option<(std::time::Instant, chrono::DateTime<chrono::Utc>)>,
    /// Go `ProcessInfo.Plan`: the plan, for `EXPLAIN FOR CONNECTION`.
    pub plan: Option<StoredPlan>,
    /// Go `StatementContext.GetPlan()` unwrapped to its physical plan
    /// (`getActualPhysicalPlan`): the plan this statement runs, whichever
    /// protocol it arrived by.
    pub stmt_plan: Option<StoredPlan>,
    /// The plan the connection's previous statement published; Go keeps it
    /// on the process info until the next statement replaces it.
    pub previous_plan: Option<StoredPlan>,
    /// Go `ProcessInfo.RuntimeStatsColl`: the statement's runtime stats
    /// collector, which `EXPLAIN FOR CONNECTION` renders [`Self::plan`] with.
    pub runtime_stats_coll: Option<StoredPlan>,
    /// [`Self::runtime_stats_coll`] of the previous statement, kept with
    /// [`Self::previous_plan`].
    pub previous_runtime_stats_coll: Option<StoredPlan>,
    /// Go `StmtCtx.RuntimeStatsColl` of the statement running
    /// [`Self::stmt_plan`], whichever protocol it arrived by: the evidence
    /// statement RU reads when the statement finishes.
    pub stmt_runtime_stats_coll: Option<StoredPlan>,
    /// The statement's memory, whose trackers Go's plan reads through its
    /// `SCtx()` (`getRuntimeInfo`'s `StmtCtx.MemTracker` / `DiskTracker`).
    pub statement_memory: Option<StoredPlan>,
    /// Go's process plan is one `EXPLAIN FOR CONNECTION` renders as no rows:
    /// an `Explain` plan, or the plan of a statement this port runs without a
    /// physical one (SET, USE, DDL, transaction control).
    pub explain_marker: bool,
    /// [`Self::explain_marker`] of the previous statement.
    pub previous_explain: bool,
    /// Go `StatementContext.GetUsedStatsInfo(false)`: the statistics planning used,
    /// keyed by physical table id, for the slow log's `Stats`.
    pub used_stats: BTreeMap<i64, crate::used_stats::UsedStatsInfoForTable>,
    /// Go `StmtCtx.IsSyncStatsFailed`.
    pub is_sync_stats_failed: bool,
    /// Go `StmtCtx.IsTiFlash` as the planner set it (`buildDataSource`);
    /// the executor builder's readers add theirs from the plan.
    pub is_tiflash: bool,
    /// Go `getEncodedPlan` and `getBinaryPlan`: the statement's encoded and
    /// binary plans, rendered when the slow log or the statement summary asks,
    /// after the statement ran, so they carry its runtime statistics.
    pub plan_source: Option<PlanSource>,
    /// Go `ProcessInfo.RunawayChecker`'s `CheckRuleKillAction`, set once the
    /// statement's checker is derived.
    pub runaway_rule_kill_action: Option<RunawayRuleKillAction>,
    /// Shared static metadata from a cached plan hit; when `Some`, the owned
    /// `normalized_plan` / `plan_digest` / `plan_hints` / `table_ids` /
    /// `index_names` / `stats_info` fields stay empty to avoid per-execution
    /// clones.
    pub cached_meta: Option<Arc<CachedPlanProcessMeta>>,
    /// Per-execution timezone override when differing from `cached_meta` renderer's zone.
    pub exec_zone: Option<StoredPlan>,
    /// Per-execution SQL mode for cached-plan encoding parity across sessions.
    pub exec_sql_mode: Option<i64>,
    /// Per-execution `tidb_redact_log` override when differing from `cached_meta` renderer.
    pub exec_redact_log: Option<String>,
    /// Per-execution prepared parameters for deferred cached-plan explain encoding.
    pub exec_prepared_params: Option<StoredPlan>,
}

/// Go `RunawayChecker.CheckRuleKillAction` as the process list calls it: the
/// exceed cause when the group settings kill the query.
#[derive(Clone)]
pub struct RunawayRuleKillAction(pub Arc<dyn Fn() -> Option<String> + Send + Sync>);

impl std::fmt::Debug for RunawayRuleKillAction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RunawayRuleKillAction")
    }
}

impl PartialEq for RunawayRuleKillAction {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl ProcessPlanInfo {
    /// Effective normalized flat-plan text (falling back to `cached_meta`).
    #[inline]
    #[must_use]
    pub fn normalized_plan_str(&self) -> &str {
        if !self.normalized_plan.is_empty() {
            &self.normalized_plan
        } else if let Some(meta) = &self.cached_meta {
            &meta.normalized_plan
        } else {
            ""
        }
    }

    /// Effective lowercase hex plan digest (falling back to `cached_meta`).
    #[inline]
    #[must_use]
    pub fn plan_digest_str(&self) -> &str {
        if !self.plan_digest.is_empty() {
            &self.plan_digest
        } else if let Some(meta) = &self.cached_meta {
            &meta.plan_digest
        } else {
            ""
        }
    }

    /// Effective reproducing optimizer hints (falling back to `cached_meta`).
    #[inline]
    #[must_use]
    pub fn plan_hints_slice(&self) -> &[tidb_ast::Hint] {
        if !self.plan_hints.is_empty() {
            &self.plan_hints
        } else if let Some(meta) = &self.cached_meta {
            meta.plan_hints_slice(self.stmt_plan.as_ref())
        } else {
            &[]
        }
    }

    /// Renders `(encoded_plan, binary_plan)`, using `plan_source` if set or
    /// delegating directly to `cached_meta` without allocating a closure.
    #[must_use]
    pub fn render_plan_encodings(&self) -> (String, String) {
        if let Some(source) = &self.plan_source {
            source.render()
        } else if let Some(meta) = &self.cached_meta {
            meta.render_encodings(
                self.stmt_plan.as_ref(),
                self.stmt_runtime_stats_coll.as_ref(),
                self.statement_memory.as_ref(),
                self.exec_zone.as_ref(),
                self.exec_sql_mode,
                self.exec_redact_log.as_deref(),
                self.exec_prepared_params.as_ref(),
            )
        } else {
            (String::new(), String::new())
        }
    }

    /// Returns an owned [`PlanSource`] for deferred summary/slow-log rendering,
    /// constructing it lazily from `cached_meta` only when needed.
    #[must_use]
    pub fn resolved_plan_source(&self) -> Option<PlanSource> {
        if let Some(source) = &self.plan_source {
            Some(source.clone())
        } else if let Some(meta) = &self.cached_meta {
            meta.plan_source_for(
                self.stmt_plan.as_ref(),
                self.stmt_runtime_stats_coll.as_ref(),
                self.statement_memory.as_ref(),
                self.exec_zone.as_ref(),
                self.exec_sql_mode,
                self.exec_redact_log.as_deref(),
                self.exec_prepared_params.as_ref(),
            )
        } else {
            None
        }
    }

    /// Effective table IDs (falling back to `cached_meta`).
    #[inline]
    #[must_use]
    pub fn table_ids_slice(&self) -> &[i64] {
        if !self.table_ids.is_empty() {
            &self.table_ids
        } else if let Some(meta) = &self.cached_meta {
            &meta.table_ids
        } else {
            &[]
        }
    }

    /// Effective index names (falling back to `cached_meta`).
    #[inline]
    #[must_use]
    pub fn index_names_slice(&self) -> &[String] {
        if !self.index_names.is_empty() {
            &self.index_names
        } else if let Some(meta) = &self.cached_meta {
            &meta.index_names
        } else {
            &[]
        }
    }

    /// Effective plan stats info map (falling back to `cached_meta`).
    #[inline]
    #[must_use]
    pub fn stats_info_ref(&self) -> &std::collections::HashMap<String, u64> {
        if !self.stats_info.is_empty() {
            &self.stats_info
        } else if let Some(meta) = &self.cached_meta {
            &meta.stats_info
        } else {
            &self.stats_info
        }
    }

    /// Materializes [`Self::brief_binary_plan`] lazily from
    /// [`Self::brief_plan_source`] when a process-list or explain-for-connection
    /// reader actually asks for it.
    pub fn resolve_brief_binary_plan(&mut self) -> &str {
        if let Some(source) = self.brief_plan_source.take() {
            self.brief_binary_plan = (source.0)();
        }
        &self.brief_binary_plan
    }

    /// Materializes [`Self::previous_brief_binary_plan`] lazily from
    /// [`Self::previous_brief_plan_source`].
    pub fn resolve_previous_brief_binary_plan(&mut self) -> &str {
        if let Some(source) = self.previous_brief_plan_source.take() {
            self.previous_brief_binary_plan = (source.0)();
        }
        &self.previous_brief_binary_plan
    }
}
