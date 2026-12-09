#![forbid(unsafe_code)]

//! Corin 一线 SDK 门面（DAG Tier 2，ADR 0015）。
//!
//! 聚合 [`corin_core`] 核心治理原语与 [`corin_macros`] 过程宏，提供强类型
//! `<Trait>Client`、统一 JSON 信封编解码（[`typed`]）以及插件能力声明入口。

pub use corin_core as core;
pub use corin_core::{
    lifecycle_policy_for, method_allow_list_for, set_lifecycle_policy_for,
    set_method_allow_list_for, CallContext, CallOptions, ErrorPayload, LifecyclePolicy,
    MethodAllowList,
};
#[cfg(feature = "macros")]
pub use corin_macros::{config, events, plugin, service, service_impl};
pub use serde;
pub use serde_json;

pub mod typed;
