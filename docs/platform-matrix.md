# 保证 × 平台矩阵

> 本表只记录**实际执行过**的平台证据。`待验证` 不等于保证；不能因为“CI 通过”
> 就把未执行的平台填成通过。结构由 `cargo xtask matrix` 检查：每一条保证必须有
> 一行，四个平台列都必须是 `通过` / `失败` / `待验证`，证据列必须引用 `.rs`
> 文件（集成测试或 crate 内 `#[cfg(test)]` 单测）。
>
> `Windows GNU` 是本地 `cargo.cmd` 的工具链；`Windows MSVC` 是 GitHub Actions
> `windows-latest` 的默认目标，必须单独记录，不能拿 GNU 结果代替。

当前基线：2026-12-09（`1.0.0` 移除 T2 载体并将 `ErrorPayload` / `MethodAllowList` 收口至内核后的工作区）在本地 Windows GNU 工具链完成验证；Windows MSVC / Linux / macOS 三平台 CI 待推送后执行并回填快照。
逐条保证的测试名见 `docs/support-contract.md`。

**这是快照，不是持续保证。** 此后任何提交都必须重跑目标平台并更新本表，旧值不自动延续。Windows GNU 列没有 CI run 记录，只有本地执行记录。

## 平台矩阵

| 保证 | Windows GNU | Windows MSVC | Linux | macOS | 证据 |
|---|---|---|---|---|---|
| 撞名的 `provide` 失败后不增长恢复栈 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/weak_audit.rs` |
| 手动释放的 effect 不留在恢复栈 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/weak_audit.rs` |
| 丢弃 `dispose` Future 后剩余恢复栈仍执行 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/lifecycle_races.rs` |
| 结构化关闭报告汇总清理错误并按三段预算约束等待 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/close_report.rs` |
| 提供者先等直接消费者拆完再关资源 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/lifecycle_races.rs` |
| 流式失败端到端保留结构化错误类型 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/stream.rs` |
| 受管后台任务归属 fiber 生命周期（卸载取消并等待、完成摘除、防自锁与释放保序、透传 correlation） | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/spawn_scoped.rs` |
| 同一键原地换值不重挂消费者 | 通过 | 待验证 | 待验证 | 待验证 | `crates/components/tests/registry.rs` |
| 宏声明的配置 schema 为 JSON 对象且输出插件能力元数据 | 通过 | 待验证 | 待验证 | 待验证 | `crates/macros/src/plugin.rs` / `crates/sdk/tests/plugin_macro.rs` |
| Pending 诊断给出精确缺失键与原因 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/pending_diagnostics.rs` / `crates/core/tests/runtime_cycles.rs` |
| 宿主管理调用入口的方法白名单与宿主绑定身份 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/call_auth.rs` |
| 逐跳归因与多会话 correlation_id 传播（iface-only） | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/src/trace_tests.rs` |
| `Store::services_of` 仅列出存活 fiber 的可调用服务 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/services_of.rs` |
| 声明式可选依赖、挂载后硬封闭与在途调用排空 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/three_planes_core.rs` / `crates/core/tests/runtime_cycles.rs` / `crates/core/tests/optional_inject.rs` / `crates/sdk/tests/three_planes_sdk.rs` |
| 内核、T1 TraceSink 与 `#[corin::service]` 统一保留结构化 ErrorPayload 错误码 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/three_planes_core.rs` / `crates/sdk/tests/three_planes_sdk.rs` |
| 跨载体调用控制面与协作取消传播（CallContext 与 Drop-to-Cancel） | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/three_planes_core.rs` / `crates/process/tests/t3_carrier_contract.rs` / `examples/modular-service-host/tests/carrier_equivalence.rs` |
| T3 子进程载体生命周期、取消隔离、故障恢复与环境变量凭据清洗 | 通过 | 待验证 | 待验证 | 待验证 | `crates/process/tests/t3_carrier_contract.rs` |
| T3 子进程载体协议版本协商、SHA-256 二进制固定与可选 IO JSON Schema 门禁 | 通过 | 待验证 | 待验证 | 待验证 | `crates/process/tests/t3_carrier_contract.rs` |
| 未显式关闭直接丢弃 App 断环释放并同步触发取消（明确两层关闭边界） | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/weak_audit.rs` |
| T3 ProcessPlugin 停机遵守 Theorem 63（先排空消费者与在飞调用再停 worker） | 通过 | 待验证 | 待验证 | 待验证 | `crates/process/tests/t3_carrier_contract.rs` |
| 流的正常 close、消费端放弃与提供者失败为三个互斥终态（含 fail_after_drain 保帧） | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/stream.rs` |
| 宿主鉴权钩子仅由宿主控制面安装，插件句柄无法覆盖或清空 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/call_auth.rs` |
| 强类型 Client 最短路径默认经完整治理管线且 T1 与 T3 载体语义等价（已验证核心矩阵） | 通过 | 待验证 | 待验证 | 待验证 | `crates/sdk/tests/mental_model_contract.rs` / `examples/modular-service-host/tests/carrier_equivalence.rs` |
| 内核锁毒化不传播：持锁线程 panic 后同一把锁继续服务 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/lock_discipline.rs` |
| 调试构建检测跨锁类的加锁顺序反转 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/lock_discipline.rs` |
| 内核进入外部代码前未持有内核锁（调试构建自动断言） | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/src/sync.rs` |
| 宿主鉴权钩子的替换与撤销并发执行不死锁 | 通过 | 待验证 | 待验证 | 待验证 | `crates/core/tests/lock_discipline.rs` |
| RSI 控制面血缘审计持久化可重放 | 通过 | 待验证 | 待验证 | 待验证 | `crates/rsi/tests/control_plane.rs` |
| RSI 控制面晋升审批策略 fail-closed（拒绝与 panic 均阻断晋升） | 通过 | 待验证 | 待验证 | 待验证 | `crates/rsi/tests/control_plane.rs` |
| RSI 声明式路由对账对非法规格原子中止且不污染现有路由 | 通过 | 待验证 | 待验证 | 待验证 | `crates/rsi/tests/control_plane.rs` |
