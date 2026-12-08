//! cordis-sdk：插件作者用的**人体工学门面**（M6）。
//!
//! 三层在这里汇合，插件作者只需要**一条**依赖：
//!
//! | 路径 | 是什么 |
//! |---|---|
//! | `cordis::core` | 零 `unsafe` 内核（服务容器 / epoch 生命周期 / 统一治理控制面） |
//! | [`service`] / [`service_impl`] / [`events`] / [`plugin`] / [`config`] | 五个声明过程宏 |
//! | [`typed`] | 宏展开所依赖的**运行时胶水**（参数信封、载荷编解码、typed `next`） |
//!
//! # 五分钟速览
//!
//! 下面这段是**真编译**的 doctest（`cargo test -p rust-cordis-sdk --doc`）。
//! 跨服务调用默认走 `#[cordis::service(envelope = "object")]` 生成的 `<Trait>Client`：
//! 片段里的类型都是模块级 item（`#[cordis::plugin]` 会生成 `mod …{ use super::… }`），
//! 所以用 `# fn main() {}` 阻止 rustdoc 把整段塞进 `fn main` 里。
//!
//! ```rust
//! # fn main() {}
//! #[cordis::service(name = "greeter", version = 1, envelope = "object")]
//! pub trait Greeter {
//!     async fn greet(&self, who: String) -> Result<String, String>;
//! }
//!
//! #[derive(Clone)]
//! struct GreeterImpl;
//!
//! #[cordis::service_impl]
//! impl Greeter for GreeterImpl {
//!     async fn greet(&self, who: String) -> Result<String, String> {
//!         Ok(format!("hello, {who}"))
//!     }
//! }
//!
//! #[cordis::plugin(inject("greeter@1"))]
//! #[derive(Clone)]
//! struct Consumer;
//!
//! impl Consumer {
//!     async fn apply(&self, ctx: ::cordis::core::Ctx, _config: ::cordis::core::Config)
//!         -> ::cordis::core::Result<()>
//!     {
//!         // 默认唯一主路径：经过鉴权、拦截、追踪与取消，T1 / T3 语义一致
//!         let greeter = GreeterClient::new(&ctx);
//!         let _ = greeter.greet("world".to_string()).await?;
//!         Ok(())
//!     }
//! }
//! ```
//!
//! # 三条必须知道的规则（ADR 0015）
//!
//! 1. **键是 `<name>@<major>`**：typed 服务的注册键带 major 版本，
//!    `inject` / `optional_inject` 静态声明也要写这个键（`inject("greeter@1")`）。
//!    `inject` 与 `optional_inject` 是**静态依赖声明**，`Ctx::require` / `Ctx::get` 是**运行期解析**；
//!    **版本不匹配表现为"停在 Pending"**，不是"读到别的版本"。
//! 2. **默认走 `<Trait>Client`，直调必须显式旁路**：`<Trait>Client::new(&ctx)` 对 T1/T3 行为一致且默认带追踪与治理；
//!    仅当需要同进程高频零拷贝直调且明确接受跳过鉴权/拦截/追踪时，才显式调用 `GreeterService::local_direct(&ctx)`。
//! 3. **事件名逐字**：`#[event("tools/before-invoke")]` 产出的就是这一个字符串，
//!    宏绝不加前缀，避免跨模块订阅名称失配。
//!
//! 其余细节（`Clone` 契约、`ValidationError` 的形状、typed 事件的载荷形态）写在各个宏自己的文档里。
//!
//! # 编译期护栏
//!
//! `#[cordis::plugin]` 要求作者写固有 `async fn apply`。漏写时必须**编译失败**，
//! 不能回退到生成的 `Plugin::apply`（那会变成每次挂载递归一层，最终栈溢出）：
//!
//! ```compile_fail
//! #[cordis::plugin]
//! #[derive(Clone)]
//! struct MissingApply;
//! ```
//!
//! 非法 `envelope` 模式、多参数 `#[flatten]` 与未标注 `#[stream]` 的 `StreamSink` 同样在编译期拒绝：
//!
//! ```compile_fail
//! #[cordis::service(envelope = "yaml")]
//! pub trait BadEnvelope {
//!     async fn ping(&self) -> Result<(), String>;
//! }
//! ```
//!
//! ```compile_fail
//! #[cordis::service(envelope = "object")]
//! pub trait BadFlatten {
//!     async fn run(&self, #[flatten] a: u32, b: u32) -> Result<(), String>;
//! }
//! ```
//!
//! ```compile_fail
//! #[cordis::service(envelope = "object")]
//! pub trait BadStream {
//!     async fn events(&self, sink: ::cordis::core::StreamSink) -> Result<(), String>;
//! }
//! ```

pub use cordis_core as core;
pub use cordis_core::{
    lifecycle_policy_for, method_allow_list_for, set_lifecycle_policy_for,
    set_method_allow_list_for, CallContext, CallOptions, ErrorPayload, LifecyclePolicy,
    MethodAllowList,
};
#[cfg(feature = "macros")]
pub use cordis_macros::{config, events, plugin, service, service_impl};
pub use serde;
pub use serde_json;

pub mod typed;
