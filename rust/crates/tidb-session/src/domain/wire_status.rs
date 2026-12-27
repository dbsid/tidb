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

//! Go `Session.Status()`: the server status word of a session, from the
//! session's own autocommit, transaction, and `tidb-one` session-tracking facts.

use tidb_variable::wire_status::{
    WireStatus, TIDB_ONE_STATUS_LAST_INSERT_ID, TIDB_ONE_STATUS_MASK,
    TIDB_ONE_STATUS_STATE_CHANGED, TIDB_ONE_STATUS_UNMIGRATABLE,
};

use crate::Session;

/// Reads the live status off a session, the way `cc.ctx.Status()` does.
#[must_use]
pub fn session_status(session: &Session) -> WireStatus {
    let mut status = WireStatus::of_session_facts(
        session.is_autocommit(),
        session.server_status_in_trans(),
        session.vars().sql_mode().has_no_backslash_escapes_mode(),
    );
    if session.vars().tidb_one_session_track {
        if session.vars().tidb_one_state_changed {
            status = status.with(TIDB_ONE_STATUS_STATE_CHANGED);
        }
        if session.vars().tidb_one_begin_ts != 0 && session.server_status_in_trans() {
            status = status.with(tidb_variable::wire_status::TIDB_ONE_STATUS_TXN_START_TS);
        } else if session.statement_last_insert_id() > 0 || session.statement_insert_id() > 0 {
            status = status.with(TIDB_ONE_STATUS_LAST_INSERT_ID);
        }
        if session.tidb_one_migration_blocked() {
            status = status.with(TIDB_ONE_STATUS_UNMIGRATABLE);
        }
    } else {
        status = status.without(TIDB_ONE_STATUS_MASK);
    }
    status
}
