//! System variables used by `tidb-one` locality-router session tracking and groups.

use super::super::{SysVarDef, TypeFlag};

/// Sorted by name (merged at const-eval time into `catalog::ALL`).
pub(super) const ENTRIES: &[SysVarDef] = &[
    SysVarDef {
        name: "tidb_enable_partition_group",
        global_config_name: "",
        scope: 1, // ScopeGlobal
        value: "OFF",
        var_type: TypeFlag::Bool,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 0,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: Some(super::super::process_hooks::set_tidb_enable_partition_group),
        get_session: None,
        get_global: Some(super::super::process_hooks::get_tidb_enable_partition_group),
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_one_session_group",
        global_config_name: "",
        scope: 2, // ScopeSession
        value: "0",
        var_type: TypeFlag::Unsigned,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: u64::MAX,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: Some(crate::vars::SessionVars::set_session_tidb_one_session_group),
        set_global: None,
        get_session: Some(crate::vars::SessionVars::get_session_tidb_one_session_group),
        get_global: None,
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_one_session_track",
        global_config_name: "",
        scope: 2, // ScopeSession
        value: "OFF",
        var_type: TypeFlag::Bool,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 0,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: Some(crate::vars::SessionVars::set_session_tidb_one_session_track),
        set_global: None,
        get_session: Some(crate::vars::SessionVars::get_session_tidb_one_session_track),
        get_global: None,
        get_state_value: None,
    },
];
