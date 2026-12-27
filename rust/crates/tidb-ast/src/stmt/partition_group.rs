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

//! AST nodes for `CREATE PARTITION GROUP` and `DROP PARTITION GROUP`
//! (temporary `tidb-one` port from Go `tidb-one`, dropped once upstream
//! `tidb-rs` implements partition groups).

use crate::util::push_back_quoted;

/// `CREATE PARTITION GROUP [IF NOT EXISTS] name PARTITIONS n [MAX_MEMBERS [=] m]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePartitionGroupStmt {
    /// Whether `IF NOT EXISTS` was written.
    pub if_not_exists: bool,
    /// Group name.
    pub name: String,
    /// Number of partitions reserved by this group.
    pub partitions: u64,
    /// Reserved member slots per partition index (`0` means default).
    pub max_members: u64,
}

impl CreatePartitionGroupStmt {
    pub(crate) fn restore_into(&self, out: &mut String) {
        out.push_str("CREATE PARTITION GROUP ");
        if self.if_not_exists {
            out.push_str("IF NOT EXISTS ");
        }
        push_back_quoted(out, &self.name);
        out.push_str(" PARTITIONS ");
        out.push_str(&self.partitions.to_string());
        if self.max_members > 0 {
            out.push_str(" MAX_MEMBERS = ");
            out.push_str(&self.max_members.to_string());
        }
    }
}

impl crate::Visitable for CreatePartitionGroupStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }
}

/// `DROP PARTITION GROUP [IF EXISTS] name`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropPartitionGroupStmt {
    /// Whether `IF EXISTS` was written.
    pub if_exists: bool,
    /// Group name.
    pub name: String,
}

impl DropPartitionGroupStmt {
    pub(crate) fn restore_into(&self, out: &mut String) {
        out.push_str("DROP PARTITION GROUP ");
        if self.if_exists {
            out.push_str("IF EXISTS ");
        }
        push_back_quoted(out, &self.name);
    }
}

impl crate::Visitable for DropPartitionGroupStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }
}
