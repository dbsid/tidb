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

//! The instance's published `mysql.expr_pushdown_blacklist` and
//! `mysql.opt_rule_blacklist`, which every session of one server plans
//! against.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// Go `expression.DefaultExprPushDownBlacklist`'s map: a lowercased name to
/// its store-type mask (`tidb_expr::infer_pushdown::ExprPushDownBlacklist`).
type ExprPushDownBlacklist = HashMap<String, u32>;

/// Go's two process-wide atomics -- `expression.DefaultExprPushDownBlacklist`
/// and `plannercore.DefaultDisabledLogicalRulesList` -- held at this tier's
/// INSTANCE boundary instead.
///
/// Go's are package-level because its optimizer runs far from any session,
/// and the scope that gives them is one SERVER: `ADMIN RELOAD` on one
/// connection changes what every other connection plans. A per-session copy
/// would not, so this is a shared handle a front end installs on each session
/// it opens, the same way it installs `tidb_privilege::PrivilegeRegistry`.
///
/// A reload REPLACES the published map rather than mutating one, which is
/// what Go's atomic `Store` does: a statement that already snapshotted the
/// old map keeps planning against it, and no reader ever sees a half-built
/// one.
#[derive(Clone, Debug, Default)]
pub struct PushdownBlacklists {
    expressions: Arc<Mutex<Arc<ExprPushDownBlacklist>>>,
    rules: Arc<Mutex<Arc<HashSet<String>>>>,
    /// Go `ExprPushDownBlackListReloadTimeStamp`, as a counter rather than a
    /// wall clock: bumped by every expression publish, and mixed into the
    /// prepared plan cache's key (`plan_cache_utils.go:443`) so a reload
    /// invalidates every cached plan.
    generation: Arc<std::sync::atomic::AtomicU64>,
    /// Monotonic version bumped whenever either `expressions` or `rules` is
    /// published, so `snapshot()` can serve from a thread-local cache without
    /// acquiring the global mutexes on every statement.
    snapshot_version: Arc<std::sync::atomic::AtomicU64>,
}

impl PushdownBlacklists {
    /// The two published maps as they stand now, for one statement to plan
    /// against.
    pub fn snapshot(&self) -> (Arc<ExprPushDownBlacklist>, Arc<HashSet<String>>) {
        thread_local! {
            static LAST_SNAPSHOT: std::cell::RefCell<(
                usize,
                u64,
                Option<(Arc<ExprPushDownBlacklist>, Arc<HashSet<String>>)>,
            )> = const { std::cell::RefCell::new((0, u64::MAX, None)) };
        }
        let id = Arc::as_ptr(&self.snapshot_version) as usize;
        let version = self
            .snapshot_version
            .load(std::sync::atomic::Ordering::Acquire);
        LAST_SNAPSHOT.with(|cell| {
            if let Ok(borrow) = cell.try_borrow() {
                if borrow.0 == id && borrow.1 == version {
                    if let Some((exprs, rules)) = borrow.2.as_ref() {
                        return (Arc::clone(exprs), Arc::clone(rules));
                    }
                }
            }
            let exprs = Arc::clone(&self.expressions.lock().expect("blacklist mutex"));
            let rules = Arc::clone(&self.rules.lock().expect("blacklist mutex"));
            let fresh_version = self
                .snapshot_version
                .load(std::sync::atomic::Ordering::Acquire);
            if let Ok(mut borrow) = cell.try_borrow_mut() {
                *borrow = (
                    id,
                    fresh_version,
                    Some((Arc::clone(&exprs), Arc::clone(&rules))),
                );
            }
            (exprs, rules)
        })
    }

    pub fn publish_expressions(&self, loaded: ExprPushDownBlacklist) {
        *self.expressions.lock().expect("blacklist mutex") = Arc::new(loaded);
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        self.snapshot_version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// The reload counter the prepared plan cache mixes into its key.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Monotonic version covering both expression and rule blacklist publishes.
    pub fn snapshot_version(&self) -> u64 {
        self.snapshot_version
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn publish_rules(&self, loaded: HashSet<String>) {
        *self.rules.lock().expect("blacklist mutex") = Arc::new(loaded);
        self.snapshot_version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }
}

