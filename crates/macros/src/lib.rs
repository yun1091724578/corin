#![forbid(unsafe_code)]

//! Corin 过程宏层（DAG Tier 0，零运行时依赖）。
//!
//! 提供 `#[corin::service]`、`#[corin::service_impl]`、`#[corin::plugin]`、
//! `#[corin::config]` 与 `#[corin::events]` 编译期展开。

extern crate proc_macro;

use proc_macro::TokenStream;

mod attr;
mod config;
mod events;
mod plugin;
mod service;

fn finish(result: syn::Result<proc_macro2::TokenStream>) -> TokenStream {
    match result {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// 声明一个跨载体强类型服务契约（ADR 0015）。
///
/// 推荐新服务显式使用 `envelope = "object"` 按参数名编码：
///
/// ```text
/// #[corin::service(name = "greeter", version = 1, envelope = "object")]
/// pub trait Greeter {
///     async fn greet(&self, who: String) -> Result<String, corin::ErrorPayload>;
/// }
/// ```
///
/// 生成的公开入口：
/// - `<Trait>Client`：默认主路径（T1 / T3 统一经由鉴权、拦截、追踪与协作取消）；
/// - `<Trait>Service`：`NAME` / `MAJOR` / `KEY`（`"<name>@<major>"`）、`provide`、`adapter`
///   与显式同进程直调旁路 `local_direct`。
///
/// 编译期约束：方法必须为 `async fn` 且接收者为 `&self`，禁止泛型与 `impl Trait` 参数；
/// 支持按值声明 `CallContext`（或 `#[ctx]`）与 `#[stream]` + `StreamSink`（或 `#[sink]`）。
#[proc_macro_attribute]
pub fn service(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(service::service(args.into(), input.into()))
}

/// 配套 [`macro@service`] 的实现宏：将 `async fn` 脱糖为 object-safe 的 `ServiceFuture`。
#[proc_macro_attribute]
pub fn service_impl(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(service::service_impl(args.into(), input.into()))
}

/// 声明强类型事件名常量（逐字保留）及对应派发/监听辅助（高级 API，见 ADR 0015）。
#[proc_macro_attribute]
pub fn events(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(events::events(args.into(), input.into()))
}

/// 声明 Corin 插件元数据与 `Plugin` trait 实现（`name` / `inject` / `optional_inject` / `provision` / `volatile` / 配置校验）。
#[proc_macro_attribute]
pub fn plugin(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(plugin::plugin(args.into(), input.into()))
}

/// 声明插件配置结构体：派生 `serde` 编解码与 `parse` / `to_config` 校验入口。
#[proc_macro_attribute]
pub fn config(args: TokenStream, input: TokenStream) -> TokenStream {
    finish(config::config(args.into(), input.into()))
}
