# ADR 0014：载体无关的统一调用管线、Span 树、Fail-Closed 拦截器与 T3 对等边界

- **状态**：已接受（2026-12-04；2026-12-08 随 `0.4.0` 移除 T2 载体同步收口）
- **日期**：2026-12-04（修订 2026-12-08）
- **依据**：[ADR 0001](0001-second-carrier.md)、[ADR 0005](0005-trust-model-and-plugin-source-boundary.md)、[ADR 0009](0009-rsi-deployment-substrate.md)、[ADR 0013](0013-declarative-capabilities-unified-errors-and-call-cancellation.md)
- **决定摘要**：围绕“Agent 底座 + 模块化服务宿主 + RSI 部署观测地板”的真实下游负载，对 `rust-cordis` 底座落地四个正交平面：
  1. **平面一（内核自有 Call Span 树与统一调用管线）**：将 `call_id` / `parent_call_id` 作用域内置于 `rust-cordis-core`（`current_call_id`、`enter_call_span`、`scope_call_span`），`ScopedTaskFuture`（`Ctx::spawn_scoped`）自动继承父 Span 与 `correlation_id`；`call_iface_with` 与 `call_iface_stream_with` 收口到共享预检与统一 `CallSettlementGuard` 归因管线。
  2. **平面二（宿主可装配 Fail-Closed `CallInterceptor` 链）**：在 `App` 上提供 `add_call_interceptor`（返回可逆 `Disposable`），支持顺序参数改写（`AllowWithArgs`）、结构化拒绝（`Deny(ErrorPayload)`）、同步/异步 panic 自动 fail-closed（`interceptor_panic`）与逆序 `after_call` / `after_call_detail`，与 `CallAuthHook` / `MethodAllowList` 平滑共存。
  3. **平面三（T3 载体全对等流式与 Span 透传）**：`cordis-process/1` 线协议以 `"stream"` capability 支持 `ReqStream`、`StreamCredit`、`StreamChunk`、`StreamEnd` 及 `call_id`/`parent_call_id` 透传；`ProcessService` 覆写 `call_stream` / `is_async_stream` / `stream_window`，实现与 T1 对等的信用背压流式执行，对未声明 `"stream"` 的旧 worker 自动降级为单元素值流。
  4. **平面四（显式 Fail-Closed 执行边界与 `ProcessLauncher`）**：为 `WorkerSpec` 提供 `SandboxPolicy`（`SandboxEnforcement::{Advisory, Strict}`）与可插拔 `ProcessLauncher`，在进程边界实现零依赖 OS 收窄（Windows Job UI 限制、Linux `PR_SET_NO_NEW_PRIVS`），在 `Strict` 模式下对当前平台未实现的能力启动前 fail-closed 拒绝。

---

## 1. 关键设计

### 1.1 平面一：内核自有 Call Span 树与统一调用管线

- `crates/core/src/trace.rs` 维护 thread-local `CURRENT_SPAN_ID`（零 `unsafe` RAII `CallSpanGuard`，安全穿过 `catch_unwind` 边界）；
- 未安装 `TraceSink` 且未安装 `CallInterceptor` 时，热路径不分配 `call_id`（`call_id = 0`）、不包裹额外 poll 作用域。

### 1.2 平面二：Fail-Closed `CallInterceptor` 链

- 安装入口收敛于 `App::add_call_interceptor`，不挂在公开 `Store` 上，防止进程内插件篡改或绕过拦截器；
- 执行顺序：
  1. `Store::authorize_call`（`CallAuthHook` / `MethodAllowList`）最先执行；
  2. 预检（服务解析、版本/方法检查、调前取消与生命周期校验）通过后，按注册顺序异步执行 `CallInterceptor::before_call`；
  3. 任一拦截器返回 `Deny(payload)`、`Err(payload)` 或发生同步/异步 panic，立即短路并返回结构化 `ErrorPayload`；
  4. 调用结算（无论 `Ok` / `Err` / 丢弃）后，仅对实际进入的拦截器按逆序执行 `after_call` / `after_call_detail`（同样隔离 panic）。

### 1.3 平面三：T3 载体流式对等与 Span 透传

- 通过 `WorkerHello.capabilities` 协商 `"stream"` 能力，保持 `cordis-process/1` 线协议向后兼容；
- 宿主仅在 `StreamCredit { id, credits }` 到达时由 worker 推进下一批 `StreamChunk`，彻底隔离慢消费者反压。

### 1.4 平面四：显式 Fail-Closed 执行边界与 `ProcessLauncher`

- `SandboxPolicy` 区分 `Advisory`（尽力收敛并报告真实生效能力 `SandboxCapabilities`）与 `Strict`（任一请求的收窄能力在当前 OS 未实现或被拒绝时启动前 fail-closed 失败），严禁静默欺骗。

---

## 2. 不承诺

- `CallInterceptor` 与 `MethodAllowList` 面向控制面拦截、鉴权与审计，不替代进程/OS 级权限隔离；
- 本 ADR 不宣称仅靠 `rust-cordis-process` 默认配置即可隔离任意不可信恶意代码（需叠加 [ADR 0005](0005-trust-model-and-plugin-source-boundary.md) 准入与外层 OS/容器/Wasm 沙箱策略）。
