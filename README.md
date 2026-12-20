# corin

Rust 确定性插件运行时与跨载体服务框架：确定性生命周期监督树（Fiber）+ 强类型跨载体服务契约（T1 / T3）+ 统一治理控制面。

> 心智模型受 [Cordis](https://github.com/shigma/cordis) 与 Erlang/OTP 启发，现以独立品牌 **Corin `1.5.0`** 面向 Rust 双载体（T1 进程内 / T3 独立进程故障域）演进。

## 使用者只需记住的 5 条核心规则（[ADR 0015](docs/adr/0015-mental-model-and-contract-convergence.md)）

1. **插件由 Fiber 托管**：`apply` 建资源，`effect` 登记释放，卸载按 LIFO 逆序排空；`spawn_scoped` 不逃逸当前装载代次。正常关闭必须调用 `app.close().await`；意外 `drop(app)` 只承诺断环不泄漏、同步取消任务与非阻塞终止子进程，不执行任何 `effect` disposer（包括异步与 `Disposable::sync`）。
2. **跨服务调用默认走 Client**：同一个强类型 `<Trait>Client::new(&ctx)` 在 T1 与 T3 上语义一致，并默认经过鉴权（`CallAuthHook` / `MethodAllowList`）、拦截（`CallInterceptor`）、追踪（`TraceSink`）与协作取消（`CallOptions`）。纯同进程高频大载荷内部协作请保持普通 Rust Trait 或显式使用 `<Trait>Service::local_direct(&ctx)`。
3. **错误和取消都是契约**：失败携带结构化五元组 `ErrorPayload`；流的正常 `close`、消费端放弃与提供者失败是三个互斥终态；取消为协作式（`CancelToken` + Drop-to-Cancel），不强杀阻塞系统调用。
4. **T3 隔离故障域，不等于安全沙箱**：T1 属于同进程可信组件；T3（`corin-process` + `serve_service`）复用同一份 `#[corin::service]` 契约提供独立地址空间、环境变量过滤、OS 进程树回收与可选 IO Schema 门禁，但不提供 OS/Wasm 多租户安全沙箱。
5. **直调、事件、Hook 均为显式旁路或高级能力**：`<Trait>Service::local_direct(&ctx)`、弱类型事件总线（`emit`/`parallel`/`serial`/`bail`/`waterfall`）与 `hook_*` 均不属于普通业务插件的默认工具。

## 30 行最短路径示例

```rust
use corin::core::App;
use corin::ErrorPayload;
use std::sync::Arc;

#[corin::service(name = "greeter", version = 1, envelope = "object")]
pub trait Greeter {
    async fn greet(&self, who: String) -> Result<String, ErrorPayload>;
}

struct GreeterImpl;

#[corin::service_impl]
impl Greeter for GreeterImpl {
    async fn greet(&self, who: String) -> Result<String, ErrorPayload> {
        Ok(format!("hello, {who}"))
    }
}

async fn run() -> corin::core::Result<()> {
    let app = App::new();
    GreeterService::provide(&app.root, Arc::new(GreeterImpl))?;

    // 默认唯一主路径：自动经过鉴权、拦截、追踪与取消，T1 / T3 语义一致
    let client = GreeterClient::new(&app.root);
    assert_eq!(client.greet("world".into()).await?, "hello, world");

    app.close().await;
    Ok(())
}
```

> 若只需要内核运行时而不需要过程宏，可为 `corin` 设置 `default-features = false`。

## 三层 API 分层

- **一线 API（默认唯一路径）**：`App` / `Ctx` / `Fiber`、`Plugin` / `effect` / `spawn_scoped`、`#[corin::service]` + `<Trait>Client`、`CallOptions` / `ErrorPayload` / `CancelToken`、`MethodAllowList` / `CallInterceptor` / `TraceSink`、`ProcessPlugin` / `WorkerSpec` / `serve_service`
- **高级 API（显式理由）**：`<Trait>Service::local_direct`、`ExternService` / `serve_extern_service` / `Dyn` / `Iface`、`emit` / `parallel` / `serial` / `bail` / `waterfall`、`intercept` / `declare`、`volatile`
- **宿主内部扩展点**：`hook_get` / `hook_set` / `hook_listener`

## 定位与演进方向

本仓是**可信组件**的插件式服务运行时 / SDK，作为 **Agent 底座 + 单进程模块化服务宿主 + 自演进（RSI）部署与观测地板** 的共享内核；**不是**分布式网络微服务框架，不提供无感状态迁移。默认 T3 只隔离故障。需要在单用户 Windows 或 Linux 环境中限制工具进程时，宿主可显式注入独立的 [corin-sandbox](crates/sandbox/src/lib.rs) 后端。支持契约与证据索引见 [`docs/support-contract.md`](docs/support-contract.md)。

- **零 `unsafe` 共享内核（`corin-core`）**：服务组合、依赖树与声明式 `optional_inject`、生命周期与 `apply`/`drain`/`dispose` 三段停机预算、`Ctx::spawn_scoped`、正交控制面 `CallContext`（协作取消、`correlation_id`、Call Span 树、宿主绑定身份）、内置 `ErrorPayload`、通用 `MethodAllowList` / `CallInterceptor` / `TraceSink`。
- **双载体主轴（T1 + T3）**：
  - **T1（进程内原生组合）**：零 FFI / 零 `unsafe`、原生 trait 与强类型 `<Trait>Client` 统一治理管线；
  - **T3（`corin-process` 受监管子进程隔离）**：独立地址空间与故障域、NDJSON stdio 协议（支持流式信用背压、跨语言 worker）、可选 IO JSON Schema 校验、环境变量过滤、进程树回收、二进制 SHA-256 固定与显式 fail-closed `SandboxPolicy`。
- **关于历史 T2（同进程 `cdylib` / C ABI）**：自 `1.0.0` 起已彻底移除 `corin-abi`、`corin-host` 与 `corin-cli`，将 `ErrorPayload` 与 `MethodAllowList` 等通用治理收口至 `corin-core`（如需查阅历史 T2 实现，请参考 `v0.3.0` tag）。

## 快速开始与门禁

```text
cargo test --workspace
cargo xtask ci
cargo xtask docs
cargo xtask matrix
cargo xtask inventory --check
cargo xtask arch
cargo xtask compile-fail
```

Windows GNU 工具链（非 ASCII 路径 / 本地离线缓存）请使用 `.\cargo.cmd`：

```powershell
.\cargo.cmd test --workspace --offline
.\cargo.cmd run --locked --offline -p xtask -- ci
```

## 发布状态与文档索引

**可发布 crate（`1.5.0`）**：`corin-core`、`corin-macros`、`corin-process`、`corin-sandbox`、`corin`（库名 `corin`）。

- 支持契约与证据索引：[`docs/support-contract.md`](docs/support-contract.md)
- 平台实测矩阵快照：[`docs/platform-matrix.md`](docs/platform-matrix.md)
- 公开 API 受控清单：[`docs/api-inventory.md`](docs/api-inventory.md)
- 发布清单与 SemVer 红线：[`docs/release.md`](docs/release.md)
- 核心战略 ADR：
  - [ADR 0001](docs/adr/0001-second-carrier.md)：T1 + T3 双载体架构与跨进程演进接缝
  - [ADR 0003](docs/adr/0003-result-and-error-contract.md)：调用结果与结构化错误契约
  - [ADR 0005](docs/adr/0005-trust-model-and-plugin-source-boundary.md)：信任模型与插件来源边界
  - [ADR 0009](docs/adr/0009-rsi-deployment-substrate.md)：RSI 部署与观测地板
  - [ADR 0013](docs/adr/0013-declarative-capabilities-unified-errors-and-call-cancellation.md)：声明式能力、统一结构化错误与跨载体协作取消
  - [ADR 0014](docs/adr/0014-carrier-unified-pipeline-span-tree-interceptors-and-t3-parity.md)：载体无关的统一调用管线、Span 树、Fail-Closed 拦截器与 T3 对等边界
  - [ADR 0015](docs/adr/0015-mental-model-and-contract-convergence.md)：心智模型五条核心规则、三层 API 分层与对外契约收敛
  - [ADR 0016](docs/adr/0016-sync-discipline.md)：同步原语纪律——毒化不传播、锁序可检测、测试握手电平触发

## 许可证

本项目采用 **MIT + NO CLAUDE License（`MITNC-1.0`）**，详见根目录 [`LICENSE`](LICENSE)（SPDX：`LicenseRef-MITNC-1.0`）。

该许可向所有人授予 MIT 式宽松权限（可使用、复制、修改、合并、发布、分发、再许可与销售），唯独排除 Anthropic, PBC 及其关联方、代其行事的人员，以及其爬虫、训练/评测管线、产品与内部研究模型（含 Claude、Claude Code、ClaudeBot 等），并明示保留文本与数据挖掘权利。许可原文与说明见 [the-shop/mitnc](https://github.com/the-shop/mitnc)。

> 注意：`MITNC-1.0` 因定向排除特定主体，属于 source-available（源码可得）许可，而非 OSI 认可的开源许可；GitHub 会将其标注为 `Other`。
