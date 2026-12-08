# ADR 0013：声明式能力模型、统一结构化错误与跨载体协作取消

- **状态**：已接受（2026-12-02；2026-12-08 随 `0.4.0` 移除 T2 载体后将 `ErrorPayload` 直接内置于 `rust-cordis-core`）
- **日期**：2026-12-02（修订 2026-12-08）
- **依据**：[ADR 0003](0003-result-and-error-contract.md)、[ADR 0005](0005-trust-model-and-plugin-source-boundary.md)、[ADR 0009](0009-rsi-deployment-substrate.md)
- **决定摘要**：一次性从内核底座解决服务编排暴露的三类系统性缺口：
  1. **能力与依赖模型平面**：`Plugin::optional_inject()` + `with_optional_inject` + `#[cordis::plugin(optional_inject(...))]`；挂载建表完成后对 `Fiber::add_inject` / `add_optional_inject` 硬封闭；与 `MethodAllowList::allow_plugin_declared_injects` 打通权限桥接。
  2. **结构化错误模型平面**：`ErrorPayload` 直接内置于零 `unsafe` 的 `rust-cordis-core`（不再经由外部 ABI crate 拆分）；提供 `classify_error_code` / `to_error_payload` 沿 `Error::source()` 链提取稳定错误码；`StreamSink` 在故障落地时即刻快照 `fault_code` 避免被消费者 `.take()` 抹除；T1/T3 `TraceSink` 与 `#[cordis::service]`（三档 autoref 专化）端到端无损保留 `ErrorPayload`。
  3. **调用控制面与跨载体协作取消平面**：引入私有字段可扩展的 `CallOptions` 与 `CallContext`（惰性 Dekker `SeqCst` 栅栏 `CallCancelSlot`，热路径零锁零分配），替换 `ExternService::call` / `call_stream` 的弱类型元数据参数；提供 `Context::call_iface_with` / `call_iface_stream_with`（调前已取消短路 `host_cancel` + `not_executed`、零 `unsafe` `CancellableCallFuture` Drop-to-Cancel、优雅卸载期保护），并由 T3 载体透传取消与截止时间。

---

## 1. 背景：服务编排暴露的三类结构性缺口

1. **能力审阅与运行期依赖分裂**：原生插件无法静态声明可选依赖，运行期动态增改 `inject` 会破坏“挂载前声明即运行时真值”的不变量。
2. **结构化错误在内核与宏边界被压扁**：缺少统一错误类型与 `source()` 链解析，业务错误码在追踪与流故障边界容易退化成泛化字符串。
3. **跨载体调用缺乏正交控制面与协作取消**：缺少统一的 `CallContext` / `CallOptions` 载体无关抽象，无法把 `CancelToken`、deadline 与 Future Drop 一致地传播到 T1 与 T3 提供者。

---

## 2. 决定

### 2.1 平面一：声明式能力模型与 `inject` 挂载后封闭

- `Plugin::optional_inject(&self) -> Vec<String>`（默认空）、`with_optional_inject`、`VolatilePlugin` / `Provided` 包装器全量透传；
- `#[cordis::plugin(optional_inject(...))]` 编译期生成声明；
- `Fiber::new` 建表阶段装载 `optional_inject`（与必需 `inject` 同名时必需优先），在 `internal/plugin` 观察者结束后调用 `Fiber::seal_inject()` 永久封闭，之后调用 `add_inject` / `add_optional_inject` 一律返回 `Err`；
- `ExternService::track_in_flight_calls` 默认开启且与 `trace_native_calls` 解耦，手写未开启追踪的服务同样遵守提供者卸载前在途调用排空。

### 2.2 平面二：零 `unsafe` 内置结构化错误与全链路保真

- `ErrorPayload` 直接定义在 `rust-cordis-core`（`crates/core/src/error.rs`），全内核保持 `#![forbid(unsafe_code)]`；
- `classify_error_code` / `to_error_payload` 沿 `std::error::Error::source()` 链识别 `ErrorPayload`、`StreamError`、`MethodUnauthorized`、`ResolveError`、`IfaceVersionMismatch`、`ValidationError`；
- `StreamSink` 在 `fail_error` / `fail_after_drain` 写入故障时即刻持久化 `fault_code`，避免消费者先 `.take()` 错误对象后丢失追踪码；
- `#[cordis::service]` 生成的 JSON 适配器采用三档 `&self` autoref 专化，同时兼容 `ErrorPayload`、`std::error::Error + Send + Sync + 'static` 与普通 `Display`。

### 2.3 平面三：正交调用控制面（`CallContext`）与协作取消

- `CallOptions` / `CallContext` 承载 `caller_meta`、`caller`、`correlation_id`、`deadline_ms`、`call_id`、`parent_call_id` 与惰性取消槽 `CallCancelSlot`；
- `Context::call_iface_with` / `call_iface_stream_with` 在服务解析前执行调前取消短路（`host_cancel` + `not_executed`），并由 `CancellableCallFuture` 与 `AsyncStream::attach_call_cancel` 实现 Drop-to-Cancel；
- `CallCancelSlot` 采用惰性物化 + Dekker `SeqCst` 栅栏，热路径零锁零分配且消除并发丢信号竞态；
- 发起调用时若提供方处于优雅卸载期（`Unloading`），不挂接已取消的提供方代次令牌，避免误杀消费者收尾调用。

---

## 3. 不承诺

- `CallContext::cancel()` 为**协作式取消信号**，不能强杀处于同步阻塞系统调用或死循环中的同进程线程（硬终止需走 T3 子进程边界）；
- `Plugin::optional_inject()` 属插件自述声明，不代表宿主授权审批；`MethodAllowList` 默认保持 fail-closed 拒绝。

---

## 4. 验收与证据

- `crates/core/tests/three_planes_core.rs`
- `crates/core/tests/runtime_cycles.rs`
- `crates/core/tests/optional_inject.rs`
- `crates/core/tests/call_auth.rs`
- `crates/sdk/tests/three_planes_sdk.rs`
- `crates/process/tests/t3_carrier_contract.rs`
- `examples/modular-service-host/tests/carrier_equivalence.rs`
