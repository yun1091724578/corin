# ADR 0009：RSI 部署与观测底座的位置

- **状态**：已接受（2026-11-18；2026-12-08 随 `0.4.0` 移除 T2 载体同步收敛为纯 T3 方案）
- **日期**：2026-11-18（修订 2026-12-08）
- **依据**：[ADR 0001](0001-second-carrier.md)、[ADR 0005](0005-trust-model-and-plugin-source-boundary.md)、[ADR 0014](0014-carrier-unified-pipeline-span-tree-interceptors-and-t3-parity.md)、`crates/core/src/trace.rs`、`crates/process/`、`examples/rsi-substrate/`
- **决定摘要**：本仓**不实现**自我改进/演化循环，而是演化循环的**部署与观测地板**——依托 **T3 子进程双版本并行金丝雀 + `expected_sha256` 指纹固定 + 可选 IO JSON Schema 边界门禁 + 端到端 `TraceSink` 归因（含 `TraceRecord.variant_sha256`）**，提供确定的候选上线、分流观测与自动回滚原语；演化生成、离线评分与归档留在外部控制器。

---

## 1. 背景：演化循环需要宿主，但不需要宿主参与演化

自改进/演化循环把“生成变体、离线评估、选择父代、归档”放在外部流水线与隔离环境里完成。本仓只解决两个明确的下层问题：

1. **已选中的候选变体如何以隔离进程安全灰度上线、出错如何无损切回基线**——部署与故障域问题；
2. **调用链上的异常与延迟回归如何精确归因到具体一跳与具体变体指纹**——观测归因问题。

被否掉的两个位置：
- **不做演化运行时**：LLM 调用、评分器与父代选择不在 Rust 运行时内核职责内；
- **不做同进程顺序热换评估**：同进程动态库共享全局状态且崩溃波及宿主，历史 T2 方案已彻底移除；候选变体一律走独立 T3 进程。

---

## 2. 决定

### 2.1 T3 金丝雀部署地板

- **双进程隔离运行**：基线版本与候选版本分别由独立 `ProcessPlugin` / `WorkerSupervisor` 托管，拥有独立地址空间、凭据白名单环境与 OS 进程树生命周期；
- **启动前硬门禁**：通过 `WorkerSpec::expected_sha256` 校验二进制指纹，通过 `ProcessServiceConfig::with_method_schema` 强制校验输入/输出契约（fail-closed）；
- **优雅回滚与排空**：回滚或晋升时切换路由并卸载旧代 `Fiber`，依赖 Theorem 63 与三段停机预算排空在飞请求后再终止旧 worker 进程。

### 2.2 端到端归因：`TraceSink` 与 `variant_sha256`

宿主在 `App` 上安装 `TraceSink`（不挂在公开 `Store` 写口上，防止插件篡改），每次受管服务调用（`call_iface` / `call_iface_stream` / `<Trait>Client`）产出至多一条 `TraceRecord`：

- `ts_ms` / `name` / `call_id` / `parent_call_id` / `caller_uid` / `callee_uid` / `callee_plugin` / `elapsed` / `outcome` / `correlation_id` / `variant_sha256`；
- **Call Span 树与多会话关联**：由 `crates/core/src/trace.rs` 维护 `CURRENT_SPAN_ID` 与 `CORRELATION_ID`（`Ctx::spawn_scoped` 与 T3 线协议自动透传）；
- **变体指纹绑定**：`ProcessService` 通过 `ExternService::variant_sha256` 与 `CallContext::record_variant_sha256` 将每次调用精确归因到实际执行的 worker 二进制 SHA-256；
- **不覆盖范围**：事件派发（`emit`/`waterfall` 等）与显式旁路 `<Trait>Service::local_direct` 不产生 `TraceRecord`；未安装 `TraceSink` 且无拦截器时热路径保持零额外开销。

### 2.3 参考验证套件

仓内 `examples/rsi-substrate`（`t3_loop.rs`、`tests/t3_rsi_closed_loop.rs`）提供完整的 T3 闭环参考验证：基线评估 → IO Schema 准入门禁 → T3 双进程金丝雀与 SHA-256 固定 → `TraceRecord.variant_sha256` 归因 → 自动回滚与自动晋升。
