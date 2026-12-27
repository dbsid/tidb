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

//! Go `pkg/meta/model/partition_group.go`: metadata for `PARTITION GROUP`.
//! Temporary `tidb-one` port; dropped once upstream `tidb-rs` implements it.

use tidb_ast::CiString;
use crate::SchemaState;

/// Default member slot count when `CREATE PARTITION GROUP` omits `MAX_MEMBERS`.
pub const DEFAULT_PARTITION_GROUP_MAX_MEMBERS: u64 = 1024;

/// Upper bound on `MAX_MEMBERS`.
pub const MAX_PARTITION_GROUP_MAX_MEMBERS: u64 = 1 << 16;

/// Metadata of a partition group (1:1 Go JSON layout for `mPartitionGroups`).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct PartitionGroupInfo {
    /// Unique partition group ID.
    #[serde(rename = "id")]
    pub id: i64,
    /// Partition group name (`CiString`).
    #[serde(rename = "name")]
    pub name: CiString,
    /// DDL schema state (`StatePublic` / `StateDeleteOnly` / ...).
    #[serde(rename = "state")]
    pub state: SchemaState,
    /// Number of partitions in each member table.
    #[serde(rename = "partition_num")]
    pub partition_num: u64,
    /// Number of reserved member slots per partition index.
    #[serde(rename = "slot_size")]
    pub slot_size: u64,
    /// First reserved physical ID.
    #[serde(rename = "base_id")]
    pub base_id: i64,
    /// Next member slot to allocate (never reused).
    #[serde(rename = "next_slot")]
    pub next_slot: u64,
    /// PD affinity group IDs, one per partition index.
    #[serde(rename = "affinity_group_ids")]
    pub affinity_group_ids: Vec<String>,
}

impl PartitionGroupInfo {
    /// First physical ID reserved for partition index `idx`.
    #[must_use]
    pub fn range_start(&self, idx: u64) -> i64 {
        self.base_id + (idx * self.slot_size) as i64
    }

    /// Exclusive end physical ID reserved for partition index `idx`.
    #[must_use]
    pub fn range_end(&self, idx: u64) -> i64 {
        self.range_start(idx + 1)
    }

    /// Physical ID for partition index `idx` and member slot `slot`.
    #[must_use]
    pub fn physical_id(&self, idx: u64, slot: u64) -> i64 {
        self.range_start(idx) + slot as i64
    }

    /// Remaining allocatable member slots.
    #[must_use]
    pub fn remaining_slots(&self) -> u64 {
        self.slot_size.saturating_sub(self.next_slot)
    }
}

/// Reference stored in `TableInfo.partition_group`.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct PartitionGroupRefInfo {
    /// Partition group ID.
    #[serde(rename = "id", default)]
    pub id: i64,
    /// Partition group name (`CiString`).
    #[serde(rename = "name", default)]
    pub name: CiString,
}

use crate::serde_helpers::{
    FatalSeed, NullNoopSeed, ValueMergeSeed, go_json_field_matches, ignore_unknown,
    impl_go_json_deserialize, impl_go_json_merge_object,
};

impl_go_json_merge_object!(PartitionGroupRefInfo, destination, map, key, {
    if go_json_field_matches(&key, "id") {
        map.next_value_seed(NullNoopSeed(&mut destination.id))?;
    } else if go_json_field_matches(&key, "name") {
        map.next_value_seed(FatalSeed(ValueMergeSeed(&mut destination.name)))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(PartitionGroupRefInfo);
