#![forbid(unsafe_code)]

//! Corin 一线 SDK 门面（DAG Tier 2，ADR 0015）。
//!
//! 聚合 [`corin_core`] 核心治理原语与 [`corin_macros`] 过程宏，提供强类型
//! `<Trait>Client`、统一 JSON 信封编解码（[`typed`]）以及插件能力声明入口。
//!
//! # 最短路径示例
//!
//! ```rust
//! # #[cfg(feature = "macros")]
//! # {
//! use corin::core::App;
//! use corin::ErrorPayload;
//! use std::sync::Arc;
//!
//! #[corin::service(name = "greeter", version = 1, envelope = "object")]
//! pub trait Greeter {
//!     async fn greet(&self, who: String) -> Result<String, ErrorPayload>;
//! }
//!
//! struct GreeterImpl;
//!
//! #[corin::service_impl]
//! impl Greeter for GreeterImpl {
//!     async fn greet(&self, who: String) -> Result<String, ErrorPayload> {
//!         Ok(format!("hello, {who}"))
//!     }
//! }
//!
//! let rt = tokio::runtime::Runtime::new().unwrap();
//! rt.block_on(async {
//!     let app = App::new();
//!     GreeterService::provide(&app.root, Arc::new(GreeterImpl)).unwrap();
//!     let client = GreeterClient::new(&app.root);
//!     assert_eq!(client.greet("world".into()).await.unwrap(), "hello, world");
//!     app.close().await;
//! });
//! # }
//! ```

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

mod mounted;
pub use mounted::Mounted;
pub mod typed;
