# ADR 0015：心智模型与对外契约收敛（0.3）

- **状态**：已采纳（2026-12-07）
- **关联文档**：[ADR 0001](0001-second-carrier.md)、[ADR 0005](0005-trust-model-and-plugin-source-boundary.md)、[ADR 0013](0013-declarative-capabilities-unified-errors-and-call-cancellation.md)、[ADR 0014](0014-carrier-unified-pipeline-span-tree-interceptors-and-t3-parity.md)、[`docs/support-contract.md`](../support-contract.md)

## 背景

在完成 `0.2.x` 底座正确性修复（Batch 1）以及 `#[cordis::service(envelope = "object")]`、强类型 `<Trait>Client`、`tokio-worker`（Batch 2）之后，内核机制本身已稳定，但对外文档与示例仍存在三处分裂：

1. `<Trait>Service::of(&ctx)` 与 `<Trait>Client::new(&ctx)` 并列出现，最顺手的 `of` 反而静默绕开鉴权、拦截、追踪与 T3 载体透明性；
2. `crates/core` 文档仍把“五种弱类型事件调度”与核心生命周期并列为一线原语；
3. “意外 `drop(app)` 能做什么 / 不能做什么”、“`optional_inject` 与 `Ctx::get/require` 的分工”、“T3 隔离边界”缺少面向使用者的 5 条收敛规则。

本 ADR 将对外心智模型收敛为 **5 条宪法规则** 与 **三层 API 角色分层**，并由编译器、支持契约与自动化测试共同兜底。

---

## 一、五条核心心智规则

1. **插件由 Fiber 托管**  
   `apply` 建资源，`effect` 登记释放，卸载按 LIFO 逆序排空；`spawn_scoped` 不逃逸当前装载代次。  
   - **正常关闭唯一路径**：必须显式调用 `app.close().await` / `app.close_with_report(...)`（保证异步 `effect`、消费者排空与 T3 优雅停机完成）。  
   - **意外 `drop(app)` 兜底边界**：仅承诺**不构成强引用环泄漏 + 同步触发所有 `CancelToken` + 非阻塞终止子进程**，不执行任何 `effect` disposer（包括异步与 `Disposable::sync`）。
2. **跨服务调用默认走 Client**  
   同一个强类型 `<Trait>Client::new(&ctx)` 在 T1 与 T3 上可观察语义一致，并默认经过鉴权（`CallAuthHook`）、拦截（`CallInterceptor`）、追踪（`TraceSink`）与协作取消（`CallOptions`）。  
   - **禁止 T1 Client 偷走直调快路径**：性能优化留在管线内部，不得改变 T1/T3 的可观察治理语义。  
   - **同进程高频大载荷选用判据**：纯同进程、同信任域且高频传递超大载荷的内部协作，要么保持为普通 Rust Trait 不上服务总线，要么显式调用 `<Trait>Service::local_direct(&ctx)`。
3. **错误和取消都是契约**  
   跨边界失败统一携带结构化五元组 `ErrorPayload`（`code` / `category` / `certainty` / `retry` / `detail`）；流式调用的正常 `close`、消费端放弃与提供者失败是三个互斥终态；取消为协作式（`CancelToken` + Drop-to-Cancel），不强杀阻塞系统调用。
4. **T3 隔离故障域，不等于安全沙箱**  
   T1/T2 属于同信任域；T3（`rust-cordis-process` + `ExternServiceWorkerAdapter`）使用同一份 `#[cordis::service]` 契约提供独立地址空间、环境变量过滤与 OS 进程树回收，但**不提供** OS/Wasm 多租户安全沙箱。
5. **直调、事件、Hook、T2 均为显式旁路或高级能力**  
   `<Trait>Service::local_direct(&ctx)`（替代已弃用的 `of`）、弱类型事件总线（`emit`/`parallel`/`serial`/`bail`/`waterfall`）、`intercept`/`declare`、`volatile`、`hook_*` 与冻结维护的 T2 `cdylib` 均不属于普通业务插件的默认工具。

---

## 二、三层 API 角色分层（先分层、不强行拆碎 `Context`）

| 层级 | 包含原语 | 适用场景 |
|---|---|---|
| **一线 API（默认唯一路径）** | `App` / `Ctx` / `Fiber`、`Plugin` / `effect` / `spawn_scoped`、`#[cordis::service]` + `<Trait>Client`、`CallOptions` / `ErrorPayload` / `CancelToken`、`ProcessPlugin` / `WorkerSpec` / `serve_service` | 90% 业务插件与 T1/T3 服务装配 |
| **高级 API（显式理由）** | `<Trait>Service::local_direct`、`ExternService` / `serve_extern_service` / `Dyn` / `Iface`、`emit`/`parallel`/`serial`/`bail`/`waterfall`、`intercept`/`declare`、`volatile` | 同进程显式直调旁路、多会话广播、热配置推送 |
| **兼容与宿主内部 API** | `hook_get`/`hook_set`/`hook_listener`、T2 ABI / `HostApi` / `PluginDesc`、冻结 `cdylib` HMR 入口 | 宿主基础设施与历史 T2 兼容 |

---

## 三、命名与语义澄清

- **静态依赖声明 vs 运行期解析**：`inject` / `optional_inject` 表达**插件静态能力声明**；`Ctx::require` / `Ctx::get` 表达**运行期解析**。`optional_inject` 与 `inject` 共用同一套 `Impl.check` 校验、父链作用域冒泡、隔离域校验与提供者卸载前在途调用排空矩阵，唯一差异是“缺失/消失时不阻塞或触发消费者重载”。
- **例外预算**：一线文档中的每条“注意/例外”必须能在 [`docs/support-contract.md`](../support-contract.md) 找到对应行与自动化测试证据；未提供证据的断言一律不得写成“保证”。
