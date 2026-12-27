//! Opt-in hooks for `tidb-one` session state tracking and session groups.
//!
//! Standalone `tidb-server` leaves the hook unregistered (zero overhead, no
//! coupling to `tidb-one` crates). Single-process `tidb-one` registers its
//! `SessionGroupRegistry` at startup.

use std::sync::{Arc, OnceLock};

/// Session variable enabling TiDB-One session-state status bits (`0x4000`/`0x8000`/`0x0004`).
pub const TIDB_ONE_SESSION_TRACK_VAR: &str = "tidb_one_session_track";
/// Session variable tying backend connections of one locality-router session together.
pub const TIDB_ONE_SESSION_GROUP_VAR: &str = "tidb_one_session_group";

/// Process-wide registry mapping backend connection IDs to session group IDs.
pub trait SessionGroupHook: Send + Sync {
    /// Records `conn_id` as belonging to `group` (`group == 0` removes it).
    fn set_conn_group(&self, conn_id: u64, group: u64);
    /// Removes a closed connection from its group.
    fn forget_conn(&self, conn_id: u64);
    /// Returns all connections on this server in `group`, excluding `group` itself.
    fn group_members(&self, group: u64) -> Vec<u64>;
}

static SESSION_GROUP_HOOK: OnceLock<Arc<dyn SessionGroupHook>> = OnceLock::new();

/// Registers the process-wide session group registry (called once by `tidb-one-server`).
pub fn register_session_group_hook(hook: Arc<dyn SessionGroupHook>) {
    let _ = SESSION_GROUP_HOOK.set(hook);
}

/// Reports whether `tidb-one` session groups are enabled in this binary.
#[must_use]
pub fn groups_enabled() -> bool {
    SESSION_GROUP_HOOK.get().is_some()
}

/// Records `conn_id`'s session group if session groups are enabled.
pub fn set_conn_group(conn_id: u64, group: u64) {
    if let Some(hook) = SESSION_GROUP_HOOK.get() {
        hook.set_conn_group(conn_id, group);
    }
}

/// Removes a closed connection from its session group if enabled.
pub fn forget_conn(conn_id: u64) {
    if let Some(hook) = SESSION_GROUP_HOOK.get() {
        hook.forget_conn(conn_id);
    }
}

/// Returns local connections belonging to `group` (excluding `group` itself).
#[must_use]
pub fn group_members(group: u64) -> Vec<u64> {
    SESSION_GROUP_HOOK
        .get()
        .map_or_else(Vec::new, |hook| hook.group_members(group))
}
