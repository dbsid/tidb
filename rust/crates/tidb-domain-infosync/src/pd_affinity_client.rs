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

//! The PD HTTP calls behind [`tidb_domain_affinity::PdAffinityClient`]:
//! `CreateAffinityGroups`, `GetAffinityGroups`, `GetAffinityGroupsByPrefix`,
//! `UpdateAffinityGroupPolicies` and `BatchDeleteAffinityGroups` on the info syncer's derivation of the store's
//! PD HTTP client, which Go hands to `affinity.InitManager(is.pdHTTPCli)`.

use std::collections::HashMap;

use tidb_domain_affinity::{
    AffinityGroup, AffinityGroupState, AffinityGroupStates, AffinityGroups, AffinityRegionInfo,
    PdAffinityClient, PdHttpError,
};
use tikv_client::pd_http;

/// Go `pdhttp.Client` as the affinity manager calls it.
pub struct PdHttpAffinityClient {
    pd_http_client: pd_http::Client,
}

impl PdHttpAffinityClient {
    /// The client `affinity.InitManager(is.pdHTTPCli)` gets: the info
    /// syncer's derivation of the store's PD HTTP client.
    #[must_use]
    pub fn new(pd_http_client: &pd_http::Client) -> Self {
        Self {
            pd_http_client: crate::pd_http::info_syncer_pd_http_client(pd_http_client),
        }
    }

    // One request on the store runtime; the info syncer's `ErrHTTPServiceError`
    // stays a coded error, as Go's `*errors.Error` does, wrapped with the
    // answer's HTTP status (Go `pdHTTPStatusError`).
    fn request<T: Send>(
        request: impl std::future::Future<Output = tikv_client::Result<T>> + Send,
    ) -> Result<T, PdHttpError> {
        let coded = |message: String| {
            if crate::pd_http::is_http_service_error(&message) {
                PdHttpError::Coded {
                    code: tidb_errno::errcode::ErrHTTPServiceError,
                    message,
                }
            } else {
                PdHttpError::Message(message)
            }
        };
        match tidb_kv::driver::tikv_store::block_on_store_runtime(request).map_err(PdHttpError::Message)? {
            Ok(value) => Ok(value),
            Err(error) => Err(match crate::pd_http::pd_http_status_error(&error) {
                Some(status) => PdHttpError::Status {
                    status_code: status.status_code,
                    error: Box::new(coded(status.message.clone())),
                },
                None => coded(error.to_string()),
            }),
        }
    }
}

fn affinity_group_states(
    states: HashMap<String, pd_http::AffinityGroupState>,
) -> AffinityGroupStates {
    states
        .into_iter()
        .map(|(id, state)| {
            let group = state.affinity_group;
            let state = AffinityGroupState {
                group: AffinityGroup {
                    id: group.id,
                    create_timestamp: group.create_timestamp,
                    leader_store_id: group.leader_store_id,
                    voter_store_ids: group.voter_store_ids,
                    balance_policy: group.balance_policy,
                    leader_source: group.leader_source,
                },
                phase: state.phase,
                range_count: state.range_count,
                region_count: state.region_count,
                affinity_region_count: state.affinity_region_count,
            };
            (id, state)
        })
        .collect()
}

impl PdAffinityClient for PdHttpAffinityClient {
    fn create_affinity_groups(
        &self,
        groups: &AffinityGroups,
        skip_exist_check: bool,
        inherit_policy_from: &std::collections::BTreeMap<String, String>,
    ) -> Result<AffinityGroupStates, PdHttpError> {
        let affinity_groups = groups
            .iter()
            .map(|(id, ranges)| {
                let ranges = ranges
                    .iter()
                    .map(|range| pd_http::AffinityGroupKeyRange {
                        start_key: range.start_key.clone(),
                        end_key: range.end_key.clone(),
                    })
                    .collect();
                (id.clone(), ranges)
            })
            .collect::<HashMap<_, Vec<_>>>();
        let mut opts = Vec::new();
        if skip_exist_check {
            opts.push(pd_http::with_skip_exist_check());
        }
        if !inherit_policy_from.is_empty() {
            opts.push(pd_http::with_inherit_policy_from(
                inherit_policy_from.iter().map(|(id, source)| (id.clone(), source.clone())).collect(),
            ));
        }
        Self::request(
            self.pd_http_client
                .create_affinity_groups(&affinity_groups, &opts),
        )
        .map(affinity_group_states)
    }

    /// pd: with no ids this is `GetAllAffinityGroups`.
    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        Self::request(self.pd_http_client.get_affinity_groups(ids)).map(affinity_group_states)
    }

    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        Self::request(self.pd_http_client.get_affinity_groups_by_prefix(prefix)).map(affinity_group_states)
    }

    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<AffinityGroupStates, PdHttpError> {
        Self::request(self.pd_http_client.update_affinity_group_policies(ids, policy)).map(affinity_group_states)
    }

    fn batch_delete_affinity_groups(&self, ids: &[String], force: bool) -> Result<(), PdHttpError> {
        Self::request(self.pd_http_client.batch_delete_affinity_groups(ids, force))
    }

    fn update_affinity_group_peers(
        &self,
        id: &str,
        leader_store_id: u64,
        voter_store_ids: &[u64],
    ) -> Result<AffinityGroupState, PdHttpError> {
        let state = Self::request(self.pd_http_client.update_affinity_group_peers(
            id,
            leader_store_id,
            voter_store_ids,
        ))?;
        let group = state.affinity_group;
        Ok(AffinityGroupState {
            group: AffinityGroup {
                id: group.id,
                create_timestamp: group.create_timestamp,
                leader_store_id: group.leader_store_id,
                voter_store_ids: group.voter_store_ids,
                balance_policy: group.balance_policy,
                leader_source: group.leader_source,
            },
            phase: state.phase,
            range_count: state.range_count,
            region_count: state.region_count,
            affinity_region_count: state.affinity_region_count,
        })
    }

    fn list_up_store_ids(&self) -> Result<Vec<u64>, PdHttpError> {
        let stores = Self::request(self.pd_http_client.get_stores())?;
        let mut ids: Vec<u64> = stores
            .stores
            .into_iter()
            .filter(|s| {
                s.store.state_name == "Up"
                    && !s.store.labels.iter().any(|l| {
                        l.key == "engine"
                            && (l.value == "tiflash" || l.value == "tiflash_compute")
                    })
            })
            .map(|s| s.store.id as u64)
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }

    fn get_affinity_schedule_limit(&self) -> Option<u64> {
        let cfg = Self::request(self.pd_http_client.get_schedule_config()).ok()?;
        let val = cfg.get("affinity-schedule-limit")?;
        val.as_u64()
            .or_else(|| val.as_f64().map(|f| f as u64))
    }

    fn get_regions_in_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Result<Vec<AffinityRegionInfo>, PdHttpError> {
        let key_range = pd_http::KeyRange::new(start_key.to_vec(), end_key.to_vec());
        let regions = Self::request(
            self.pd_http_client
                .get_regions_by_key_range(&key_range, -1),
        )?;
        Ok(regions
            .regions
            .into_iter()
            .map(|r| AffinityRegionInfo {
                id: r.id,
                start_key: r.start_key,
                end_key: r.end_key,
                epoch_version: r.epoch.version,
                leader_store_id: r.leader.store_id as u64,
            })
            .collect())
    }
}
