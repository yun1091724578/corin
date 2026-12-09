#![forbid(unsafe_code)]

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
