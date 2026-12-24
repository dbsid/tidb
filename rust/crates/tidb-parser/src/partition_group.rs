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

//! Parser for `CREATE PARTITION GROUP` and `DROP PARTITION GROUP`.

use tidb_ast::{CreatePartitionGroupStmt, DdlStmt, DropPartitionGroupStmt};
use tidb_lexer::{kw, TokenKind};

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn is_partition_group_statement(&self) -> bool {
        (self.is_kw(kw::CREATE) || self.is_kw(kw::DROP))
            && self.is_kw_at(1, kw::PARTITION)
            && self.is_kw_at(2, kw::GROUP)
    }

    pub(crate) fn parse_partition_group_statement(&mut self) -> PResult<DdlStmt> {
        if self.is_kw(kw::CREATE) {
            Ok(DdlStmt::CreatePartitionGroup(Box::new(
                self.parse_create_partition_group()?,
            )))
        } else {
            Ok(DdlStmt::DropPartitionGroup(Box::new(
                self.parse_drop_partition_group()?,
            )))
        }
    }

    fn parse_create_partition_group(&mut self) -> PResult<CreatePartitionGroupStmt> {
        self.expect_kw(kw::CREATE)?;
        self.expect_kw(kw::PARTITION)?;
        self.expect_kw(kw::GROUP)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_ident_name()?.to_string();
        self.expect_kw(kw::PARTITIONS)?;
        let partitions = self.parse_partition_group_u64("PARTITIONS")?;
        let max_members = if self.keyword_or_ident_is_at(0, "MAX_MEMBERS") {
            self.advance();
            self.accept_optional_equals();
            self.parse_partition_group_u64("MAX_MEMBERS")?
        } else {
            0
        };
        Ok(CreatePartitionGroupStmt {
            if_not_exists,
            name,
            partitions,
            max_members,
        })
    }

    fn parse_drop_partition_group(&mut self) -> PResult<DropPartitionGroupStmt> {
        self.expect_kw(kw::DROP)?;
        self.expect_kw(kw::PARTITION)?;
        self.expect_kw(kw::GROUP)?;
        let if_exists = self.parse_if_exists()?;
        let name = self.parse_ident_name()?.to_string();
        Ok(DropPartitionGroupStmt { if_exists, name })
    }

    fn parse_partition_group_u64(&mut self, option: &str) -> PResult<u64> {
        let token = self.peek().clone();
        if token.kind != TokenKind::IntLit {
            return Err(self.err_here(&format!("expected an integer after {option}")));
        }
        self.advance();
        token
            .text
            .parse::<u64>()
            .map_err(|_| self.err_here(&format!("invalid integer after {option}")))
    }
}
