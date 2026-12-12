# 支持契约

本文件把散在 ADR 与 `docs/release.md` 里的边界集中到一处，
并给每一条“保证”标注证据。权威行为以代码与自动化测试为准。

- 本文件回答**这个 SDK 承诺什么、不承诺什么、承诺的东西由哪个测试兜底**。

保证索引检查只验证证据引用的有效性，不能自动证明断言充分或某个平台实际执行。
平台结果以 `docs/platform-matrix.md` 的 run/commit 快照为准；新增保证同步登记到本文件。

## 定位

为**可信组件**提供服务组合、依赖管理、生命周期、统一治理控制面与跨载体（T1 / T3）服务契约。

限定词都不是修辞：

- **可信组件**：T1 与宿主同信任域；realm / scope 提供可见性隔离，不是安全边界。
- **服务组合**：单机进程内组合（T1）与受监管本机子进程隔离（T3）。不是分布式服务发现，也不是远程网络 RPC 框架。
- **双载体主轴**：T1 = 链进宿主的原生插件（零 `unsafe`）；T3 = 进程外子进程载体（`corin-process`，提供独立地址空间/故障域隔离、环境变量清洗、进程树回收、SHA-256 固定与可选 IO Schema 门禁，仍不提供 OS/Wasm 多租户安全沙箱，见 ADR 0005）。

## 分层与归属

| 层 | 承担 | 不承担 |
|---|---|---|
| core | 零 `unsafe` 服务与生命周期机制、统一调用管线、Span 树、结构化 `ErrorPayload`、通用治理（`MethodAllowList` / `CallAuthHook` / `CallInterceptor` / `TraceSink`） | 重试策略、审批流、业务账本、负载均衡、动态库 FFI |
| process（T3） | 受监管子进程生命周期、NDJSON stdio 协议（含流式信用背压）、凭据环境清洗、进程树回收、SHA-256 固定、可选 IO Schema 门禁、显式 fail-closed `SandboxPolicy` | OS/Wasm 多租户安全沙箱、完整文件/网络虚拟化 |
| sdk / macros | 强类型 `<Trait>Client` / 过程宏声明、信封编码适配与一线入口门面 | 隐式补出不存在的权限或调用事实 |
| components | 当前的 `registry`（具名槽位与原地替换） | 修改 core 的基础语义 |
| 宿主产品 / harness | 工具协议、审批、凭据、执行账本、业务恢复与外部沙箱装配 | 把领域需求包装成所有插件的强制机制 |

## 非目标

以下六条不是“以后会做”，而是当前**明确不承诺**。任何一条要变成承诺，
必须先有独立 ADR 与验收标准。

1. **安全沙箱。** T1 与宿主共享地址空间；T3 只解决地址空间与故障域，
   不提供多租户信任边界。真正的不可信代码隔离是 OS / 容器 / MicroVM / Wasm 执行边界的产品决策。
2. **崩溃恢复 / 业务回滚。** `Disposable` 与 effect 是进程内可逆；
   生命周期清理不等于事务回滚，也不等于崩溃后的任务恢复。
3. **无感热插拔。** `registry.replace` 只做**原地换值**：槽位身份不变、依赖者
   epoch 不变（有测试）；在飞调用持有解析时的 `Arc`，因此不会读到半成品——
   这是 `Arc` 的语义，不是额外的回归保证。它不保证状态迁移，也不保证新实现
   与旧实现的契约一致。
4. **分布式网络 RPC 协议。** T3 面向本机受监管子进程 stdio 通信，不替代分布式网络微服务框架。
5. **自动重试安全 / exactly-once。** `ErrorPayload` 传递 `code` / `category` /
   `certainty` / `retry` 等事实字段，这些字段不是重试许可。
   当前没有通用副作用声明、幂等键或分布式账本协议，不能单凭错误载荷证明可安全重放。
   是否重试是策略，由 agent / 宿主 / 领域组件决定。
6. **授权与审批。** 插件声明的 `inject` / `optional_inject` / `provision` / `schema`
   是**插件自述**，不是审批结果；审批流与信任决策归宿主产品。宿主侧提供面向受管
   `call_iface` / `call_iface_stream` 调用入口的 `CallAuthHook`、`MethodAllowList` 与
   `CallInterceptor`，它们不是 OS/Wasm 安全沙箱，也不覆盖显式旁路 `<Trait>Service::local_direct`
   或弱类型事件派发。**关于 `app.close().await` 与意外 `drop(app)`**：正常关闭必须显式调用
   `app.close().await`；意外 `drop(app)` 只承诺断环不泄漏、同步取消任务与非阻塞终止子进程，
   不执行任何 `effect` disposer（ADR 0015）。

## 保证索引

> `cargo xtask docs` 会检查本表：状态为“保证”的行必须引用带 `#[test]` /
> `#[tokio::test]`、未被 `#[ignore]` 的测试；引用不存在的测试、或“保证”行没有证据，
> 命令以非零退出。
>
> 本索引覆盖**跨组件、可独立测试**的保证。

| 保证 | 状态 | 证据 | 备注 |
|---|---|---|---|
| 撞名的 `provide` 失败后不增长恢复栈 | 保证 | `crates/core/tests/weak_audit.rs::failed_provide_does_not_leave_recovery_entries` | 失败次数不影响 `effect_count` 基线 |
| 手动释放的 effect 不留在恢复栈 | 保证 | `crates/core/tests/weak_audit.rs::manually_released_effects_do_not_accumulate` | 长期运行不得线性增长 |
| 丢弃 `dispose` Future 后剩余恢复栈仍执行 | 保证 | `crates/core/tests/lifecycle_races.rs::dropping_dispose_future_keeps_the_remaining_restore_stack` | 清理任务不随 Future 丢弃 |
| 结构化关闭报告汇总清理错误并按三段预算约束等待 | 保证 | `crates/core/tests/close_report.rs::close_with_report_returns_completed_when_clean`、`crates/core/tests/close_report.rs::close_with_report_aggregates_native_disposer_panics_across_tree`、`crates/core/tests/close_report.rs::apply_timeout_ms_fails_hanging_apply_and_rolls_back_partial_effects`、`crates/core/tests/close_report.rs::drain_timeout_ms_defers_stuck_scoped_task_and_reports_timed_out`、`crates/core/tests/close_report.rs::drain_timeout_ms_bounds_waiting_for_stuck_dependent_consumer`、`crates/core/tests/close_report.rs::dispose_timeout_ms_reports_timed_out_while_background_disposer_finishes`、`crates/core/tests/close_report.rs::reentrant_dispose_with_report_returns_deferred_without_deadlock`、`crates/core/tests/close_report.rs::set_lifecycle_policy_rejects_literal_zero_without_overwriting_existing`、`crates/core/tests/close_report.rs::concurrent_dispose_with_report_deduplicates_errors_and_clears_hooks_after_wait`、`crates/core/tests/close_report.rs::fail_dispose_effects_respects_dispose_timeout_and_preserves_lifo`、`crates/core/tests/close_report.rs::child_prior_timeout_is_attributed_in_app_close_with_report`、`crates/core/tests/close_report.rs::lifecycle_policy_budgets_do_not_panic_without_tokio_runtime`、`crates/core/tests/close_report.rs::restart_unload_respects_dispose_timeout_and_blocks_overlapping_load`、`crates/core/tests/close_report.rs::provider_restart_with_slow_consumer_auto_recovers_after_cleanup`、`crates/core/tests/close_report.rs::consumer_slow_unload_on_provider_loss_reactivates_when_provider_returns` | `App::close_with_report` / `Fiber::dispose_with_report` 区分 `Completed` / `CompletedWithErrors` / `TimedOut` / `Deferred`，汇总 disposer panic、内部清理异常与超时；`LifecyclePolicy` 按 `apply` / `drain` / `dispose` 拆分等待预算（缺省均 `None`，`Some(0)` 拒绝，无 Tokio 运行时不 panic）；后台清理归零前阻断并发重挂，清理归零后自动重试装载 |
| 提供者先等直接消费者拆完再关资源 | 保证 | `crates/core/tests/lifecycle_races.rs::provider_waits_for_consumer_before_closing_resources` | 祖先消费者（消费者是提供者的祖先）不在支持范围内：卸载时跳过等待防死锁，提供者可能先关资源并记 `Level::Warn` 告警（见 `crates/core/tests/lifecycle_races.rs::ancestor_consumer_is_outside_supported_scope_and_logged`） |
| 流式失败端到端保留结构化错误类型 | 保证 | `crates/core/tests/stream.rs::fail_error_preserves_concrete_error_type_and_drops_buffer`、`crates/core/tests/stream.rs::call_iface_stream_async_failure_preserves_concrete_error_type` | `StreamSink::fail_error` 与异步/同步 `call_iface_stream` 均直接保留原始 `Error`（可 `downcast_ref::<ErrorPayload>()`） |
| 受管后台任务归属 fiber 生命周期（卸载取消并等待、完成摘除、防自锁与释放保序、透传 correlation） | 保证 | `crates/core/tests/spawn_scoped.rs::spawn_scoped_cancels_and_waits_for_tasks_on_fiber_dispose`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_completing_tasks_do_not_accumulate`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_panicking_task_removes_slot_and_does_not_block_dispose`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_failed_apply_cancels_and_waits_for_tasks`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_rejects_disposed_context`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_outside_tokio_runtime_returns_no_runtime`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_inherits_correlation_id_from_ctx_and_scope`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_returned_token_cancels_single_task_without_affecting_siblings`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_restart_cancels_old_tasks_and_allows_new_generation`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_sync_closure_panic_leaves_no_slot_and_unblocks_dispose`、`crates/core/tests/spawn_scoped.rs::fiber_spawn_scoped_inherits_ambient_correlation_and_rejects_failed_fiber`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_self_dispose_initiates_shutdown_and_exits_without_deadlock`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_reentrant_provider_ancestor_and_restart_do_not_deadlock`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_reentrant_restart_reports_deferred_when_next_gen_apply_fails`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_reentrant_update_with_reports_deferred_when_next_gen_apply_fails`、`crates/core/tests/spawn_scoped.rs::spawn_scoped_unpolled_drop_releases_resources_before_signaling_close`、`crates/core/tests/spawn_scoped.rs::native_stream_unpolled_drop_releases_resources_before_signaling_close` | `Ctx::spawn_scoped` / `Fiber::spawn_scoped` 取消为协作式（依赖任务监听 `CancelToken`）；卸载、重载与 `apply` 失败均先关闸门再取消并等待退出；任务首次 poll 前后被丢弃都保证先释放任务资源再发完成信号；受管任务重入调用所属/祖先/提供者 `dispose`/`settle` 不会自锁，重入调用 `restart`/`update`/`update_with` 触发重载时移交后台执行并显式返回 `Err(ReloadDeferred)`；无运行时返回 `SpawnScopedError::NoRuntime` 而非 panic |
| 同一键原地换值不重挂消费者 | 保证 | `crates/components/tests/registry.rs::consumer_epoch_is_unchanged_when_a_named_impl_is_replaced` | 只覆盖“换值”，不覆盖“状态迁移” |
| 宏声明的配置 schema 为 JSON 对象且输出插件能力元数据 | 保证 | `crates/macros/src/plugin.rs::schema_must_be_a_json_object`、`crates/sdk/tests/plugin_macro.rs::plugin_macro_emits_inject_provision_and_volatile` | 插件自述，不代表宿主审批或运行时自动校验 |
| Pending 诊断给出精确缺失键与原因 | 保证 | `crates/core/tests/pending_diagnostics.rs::missing_inject_reports_missing_key`、`crates/core/tests/pending_diagnostics.rs::version_mismatch_reports_related_provider_key`、`crates/core/tests/pending_diagnostics.rs::unready_provider_is_distinguished_from_missing`、`crates/core/tests/pending_diagnostics.rs::provider_in_another_realm_is_reported_as_realm_mismatch`、`crates/core/tests/pending_diagnostics.rs::provider_that_has_not_applied_is_missing_not_not_ready`、`crates/core/tests/pending_diagnostics.rs::multiple_missing_keys_are_sorted_and_reported_individually`、`crates/core/tests/runtime_cycles.rs::runtime_service_cycle_is_rejected_before_it_can_deadlock` | 五种原因：`missing` / `version_mismatch` / `provider_not_ready` / `realm_mismatch` / `cycle`；提供者尚未 apply/provide 时仍报 `missing` |
| 宿主管理调用入口的方法白名单与宿主绑定身份 | 保证 | `crates/core/tests/call_auth.rs::caller_identity_binds_fiber_and_label_without_trace_sink`、`crates/core/tests/call_auth.rs::call_auth_hook_blocks_call_iface_and_stream_before_provider_and_fails_closed_on_panic`、`crates/core/tests/call_auth.rs::method_allow_list_enforces_host_bound_identity_and_declared_injects` | `MethodAllowList`（`set_method_allow_list_for`，per-App 隔离、默认拒绝）覆盖宿主管理的 `Context::call_iface` 与 `Context::call_iface_stream`，在服务解析与提供者执行之前校验，拒绝统一返回 `MethodUnauthorized` / `ErrorPayload(code=host_unauthorized, category=authorization, certainty=not_executed)`，授权钩子 panic 时按 fail-closed 拒绝；身份直接取自内核绑定的 `Fiber`（与 `TraceSink` 解耦）；**明确不覆盖**显式旁路 `<Trait>Service::local_direct` / `Ctx::get` / `require_as` 与弱类型事件派发 |
| 逐跳归因与多会话 correlation_id 传播（iface-only） | 保证 | `crates/core/src/trace_tests.rs::missing_service_is_recorded_with_call_id_zero`、`crates/core/src/trace_tests.rs::iface_check_failures_are_recorded_with_the_request_name`、`crates/core/src/trace_tests.rs::trace_sink_panic_is_contained`、`crates/core/src/trace_tests.rs::correlation_id_from_ctx_is_recorded_on_resolve_and_check_failures`、`crates/core/src/trace_tests.rs::scope_correlation_survives_await_across_concurrent_tasks` | 记录由宿主安装 `TraceSink` 写出；支持多会话并发 `correlation_id` 与 Call Span 树透传；`#[corin::service]` 默认开启 `trace_native_calls = true` 使 `<Trait>Client` 在 T1/T3 均产记录；事件/waterfall 与 `local_direct` 旁路不覆盖 |
| `Store::services_of` 仅列出存活 fiber 的可调用服务 | 保证 | `crates/core/tests/services_of.rs::services_of_lists_only_callable_services_of_that_fiber`、`crates/core/tests/services_of.rs::services_of_is_empty_while_a_disposed_fiber_still_has_registered_impls` | 只列 `provide_iface` / 带 JSON 面的值，纯数据不列；`UID_DISPOSED` 返回空 |
| 声明式可选依赖、挂载后硬封闭与在途调用排空 | 保证 | `crates/core/tests/three_planes_core.rs::plane1_declarative_optional_inject_and_volatile_forwarding`、`crates/core/tests/runtime_cycles.rs::post_mount_add_inject_and_optional_inject_are_hard_rejected`、`crates/core/tests/optional_inject.rs::optional_consumer_default_untraced_service_still_drains_in_flight_call`、`crates/core/tests/optional_inject.rs::self_spawning_untraced_stream_provider_drains_in_flight_before_dispose`、`crates/sdk/tests/three_planes_sdk.rs::plugin_macro_emits_optional_inject_and_version_and_activates_without_optional` | `Plugin::optional_inject` 与 `#[corin::plugin(optional_inject(...))]` 在挂载建表完成后由 `Fiber::seal_inject` 永久封闭，挂载后 `add_inject` / `add_optional_inject` 硬拒绝；`ExternService::track_in_flight_calls` 默认开启且与 `trace_native_calls` 解耦，手写未开启 tracing 的服务同样遵守提供者卸载前在途调用排空 |
| 内核、T1 TraceSink 与 `#[corin::service]` 统一保留结构化 ErrorPayload 错误码 | 保证 | `crates/core/tests/three_planes_core.rs::plane2_t1_trace_preserves_error_payload_codes_across_value_and_stream`、`crates/sdk/tests/three_planes_sdk.rs::service_macro_preserves_error_payload_std_error_boxed_error_and_display` | `ErrorPayload` 内置于零 `unsafe` 的 `corin-core`；`classify_error_code` / `to_error_payload` 沿 `source()` 链提取错误码；`StreamSink` 在故障落地时快照 `fault_code` 避免被 `.take()` 抹除；`#[corin::service]` 三档 autoref 专化同时兼容 `ErrorPayload`、`std::error::Error` 与普通 `Display`（ADR 0013） |
| 跨载体调用控制面与协作取消传播（CallContext 与 Drop-to-Cancel） | 保证 | `crates/core/tests/three_planes_core.rs::plane3_t1_call_context_cancel_drop_and_graceful_teardown`、`crates/process/tests/t3_carrier_contract.rs::t3_cancel_settles_locally_immediately_without_waiting_for_worker`、`crates/process/tests/t3_carrier_contract.rs::c_upg_2_call_options_deadline_propagates_min_to_t3_worker`、`examples/modular-service-host/tests/carrier_equivalence.rs::t1_and_t3_carriers_satisfy_identical_client_contract_matrix` | `CallContext` / `CallOptions` 与惰性 Dekker `SeqCst` `CallCancelSlot` 提供调前短路（`host_cancel` + `not_executed`）、Drop-to-Cancel 与优雅卸载期保护，并沿 T3 协议透传取消与最小截止时间；协作取消不强杀阻塞系统调用（T3 worker 停机遇到不可抢占残留子任务时显式返回 `TimedOut` 错误由进程边界终止，ADR 0013） |
| T3 子进程载体生命周期、取消隔离、故障恢复与环境变量凭据清洗 | 保证 | `crates/process/tests/t3_carrier_contract.rs::t3_echo_correlation_caller_trace_and_volatile_reconfigure`、`crates/process/tests/t3_carrier_contract.rs::t3_env_credential_isolation_strips_secrets`、`crates/process/tests/t3_carrier_contract.rs::t3_cancel_settles_locally_immediately_without_waiting_for_worker`、`crates/process/tests/t3_carrier_contract.rs::t3_worker_crash_yields_disconnected_unknown_and_lazily_restarts`、`crates/process/tests/t3_carrier_contract.rs::t3_heartbeat_timeout_kills_hung_worker_and_recovers`、`crates/process/tests/t3_carrier_contract.rs::t3_python_cross_language_worker_smoke`、`crates/process/tests/t3_carrier_contract.rs::t3_reused_supervisor_clears_sha256_on_corrupt_restart_and_reports_host_lifecycle_on_shutdown` | `ProcessPlugin` / `ProcessService` / `WorkerSupervisor` 透传 `correlation_id`、宿主绑定 `CallerIdentity` 与 `variant_sha256` 到 `TraceSink`，支持 `apply_volatile` 配置热更、跨语言 worker（如 Python stdio）；子进程启动前清空环境并过滤敏感凭据；调用取消立即在本地以 `host_cancel` 结算；崩溃/心跳超时经 Windows Job Object / Unix 进程组回收并按退避惰性重启，复用 supervisor 在破坏性重启时清空失效 SHA-256 并在停机时返回 `host_lifecycle`；worker 进程内不承诺对抗不可抢占阻塞、写死管道或恶意 handler（超时返回 `TimedOut` 交由 OS 进程边界强杀，见 ADR 0001 §3.5）；**默认载体不提供 OS/Wasm 安全沙箱**（ADR 0001、ADR 0005） |
| T3 子进程载体协议版本协商、SHA-256 二进制固定与可选 IO JSON Schema 门禁 | 保证 | `crates/process/tests/t3_carrier_contract.rs::t3_protocol_mismatch_and_sha256_pinning_fail_closed`、`crates/process/tests/t3_carrier_contract.rs::t3_io_json_schema_gates_invalid_input_and_output` | `WorkerSpec` 强制协议版本协商与可选 `expected_sha256` 二进制指纹校验（不匹配 fail-closed）；`ProcessServiceConfig::with_method_schema` 提供零依赖 JSON Schema 子集输入/输出边界门禁（不支持的关键字 fail-closed，违规返回 `process.schema_violation`） |
| 未显式关闭直接丢弃 App 断环释放并同步触发取消（明确两层关闭边界） | 保证 | `crates/core/tests/weak_audit.rs::dropping_app_with_mounted_plugin_cancels_tasks_and_releases_store` | 正常关闭必调 `app.close().await`；意外 `drop(app)` 同步触发全部 `spawn_scoped` 取消令牌并立即释放 `Store`，不执行任何 `effect` disposer（包括异步与 `Disposable::sync`） |
| T3 ProcessPlugin 停机遵守 Theorem 63（先排空消费者与在飞调用再停 worker） | 保证 | `crates/process/tests/t3_carrier_contract.rs::c_life_2_theorem63_teardown_drains_dependent_before_killing_t3_worker` | `ProcessPlugin` 通过 `try_effect` 而非 `spawn_scoped` 登记 worker 停机，保证下游消费者收尾调用先完成 |
| 流的正常 close、消费端放弃与提供者失败为三个互斥终态（含 fail_after_drain 保帧） | 保证 | `crates/core/tests/stream.rs::c_strm_1_2_3_clean_close_trace_no_sleep_payload_no_double_box_and_panic_classification` | 正常 `close()` + EOF 后丢弃流不触发 `corin.stream.cancelled`，EOF 即时可见最终 `TraceRecord` |
| 宿主鉴权钩子仅由宿主控制面安装，插件句柄无法覆盖或清空 | 保证 | `crates/core/tests/call_auth.rs::c_sec_1_composable_auth_disposed_get_and_version_zero_check` | `Store::set_call_auth_hook` 仅 `App` 可见且支持组合式叠加；`ctx.get` 对已处置上下文与未就绪 `Impl.check` fail-closed |
| 强类型 Client 最短路径默认经完整治理管线且 T1 与 T3 载体语义等价（已验证核心矩阵） | 保证 | `crates/sdk/tests/mental_model_contract.rs::shortest_path_greeter_client_exercises_auth_interceptor_trace_cancel_and_explicit_bypass`、`examples/modular-service-host/tests/carrier_equivalence.rs::t1_and_t3_carriers_satisfy_identical_client_contract_matrix` | `#[corin::service(envelope = "object")]` 生成的 `<Trait>Client::new(&ctx)` 在 T1 与 T3（`serve_service`）上对已验证矩阵（成功、业务 `ErrorPayload`、调前与在飞取消、超时 deadline、并发多路复用、流正常关闭/消费端放弃/`fail_after_drain`/提供者 panic `host_panic`、鉴权拒绝与 `TraceRecord.outcome`）逐字段一致；T3 进程崩溃/断连传输错误、本地取消固有 `certainty="unknown"/retry="unknown"` 及流 panic 前已缓冲块是否送达属于跨进程载体边界 |
| 内核锁毒化不传播：持锁线程 panic 后同一把锁继续服务 | 保证 | `crates/core/tests/lock_discipline.rs::poisoned_kernel_locks_keep_serving_after_a_contained_panic`、`crates/core/tests/lock_discipline.rs::condvar_wait_round_trips_kernel_guards` | `corin_core::sync::{Mutex, RwLock, Condvar}` 统一策略（ADR 0016）；内核与 T1 宿主生产代码由 `cargo xtask arch` 禁止直接使用 `std::sync` 锁；T3 worker 侧 `async_worker.rs` 豁免（毒化即进程级故障） |
| 调试构建与 `lock-audit` 特性检测跨锁类反转与同锁类无序嵌套 | 保证 | `crates/core/tests/lock_discipline.rs::lock_order_inversion_is_reported_before_it_can_deadlock`、`crates/core/tests/lock_discipline.rs::consistent_nesting_and_ranked_same_class_nesting_are_checked` | `debug_assertions` 或 `--features lock-audit`（支持 `--release --features lock-audit`）下检测跨锁类 ABBA 环与同锁类非法嵌套（合法同类嵌套须经 `lock_ranked` 满足严格单调递增秩）；默认发布构建零额外状态 |
| 内核进入外部代码前未持有内核锁（调试构建自动断言） | 保证 | `crates/core/src/sync.rs::foreign_code_runs_and_contains_panics_when_no_kernel_lock_is_held`、`crates/core/src/sync.rs::entering_foreign_code_while_holding_a_kernel_lock_is_reported` | 全部内核外部调用经 `catch_foreign` / `enter_foreign` 进入，由 `cargo xtask arch` 禁止在 `crates/core/src` 生产代码裸调 `catch_unwind`（ADR 0016） |
| 宿主鉴权钩子的替换与撤销并发执行不死锁 | 保证 | `crates/core/tests/lock_discipline.rs::host_auth_hook_replacement_and_disposal_race_without_deadlock` | 主钩子与叠加钩子归一把锁（`CallAuthRegistry`），`authorize_call` 读取原子快照 |
| RSI 控制面血缘审计持久化可重放 | 保证 | `crates/rsi/tests/control_plane.rs::audit_ledger_persists_and_replays_candidate_lineage` | `corin-rsi`（DAG Tier 3，零 `unsafe`）提供 JSONL 追加写血缘账本 `AuditLedger` |
| RSI 控制面晋升审批策略 fail-closed（拒绝与 panic 均阻断晋升） | 保证 | `crates/rsi/tests/control_plane.rs::approval_policy_fails_closed_on_deny_and_panic` | `ApprovalPolicy` 仅显式批准才放行，自定义审批回调 panic 时 fail-closed 拒绝 |
| RSI 声明式路由对账对非法规格原子中止且不污染现有路由 | 保证 | `crates/rsi/tests/control_plane.rs::reconcile_router_weights_is_declarative_and_aborts_atomically_on_invalid_spec` | `reconcile_router_weights` 区分 `Replaced` / `Skipped` / `Aborted`，校验失败不触碰 `VersionRouter` |
| 能力清单来源标注为插件自述 | 声明 | — | schema/provision/volatile/inject 来自插件自述，不是宿主审批或授权；见非目标 #6 |
| 插件来源仅限受控构建与可审查来源 | 声明 | — | ADR 0005；T1 为同仓/受审代码，T3 配合 `expected_sha256`、环境变量清洗与 `SandboxPolicy` 做纵深防御，不承诺无沙箱执行不可信恶意代码 |
| 崩溃后任务恢复 | 非目标 | — | 无持久化账本；见 ADR 0003 |
| 自动重试安全 / exactly-once | 非目标 | — | 当前不提供重试许可判定；见 ADR 0003 |
| 不可信代码隔离 | 非目标 | — | 需要 OS / 容器 / Wasm 执行边界，不是载体单层能提供的 |
| 无感热插拔 | 非目标 | — | 只提供原地换值，不保证状态迁移 |
| 分布式网络 RPC 协议 | 非目标 | — | 本机 T3 协议不等于网络微服务框架；见 ADR 0001 |
| 授权与审批 | 非目标 | — | 插件声明是自述，审批策略归宿主产品 |

## 受管调用与代次清理（未发布）

调用从进入宿主准入路径开始消耗相对预算。T3 载体的本地上限覆盖启动锁、退避、握手和响应等待，派发时只传递剩余预算。值调用和流都在进入提供者前复查截止点。异步等待可被中断，同步阻塞代码仍需自行协作。显式派生子调用时使用 `ctx.child_options()`，再用 `with_timeout` 设置本地上限。选项保留父截止点，延迟派发也会扣减预算。`CallContext::deadline_ms()` 返回向上取整的剩余毫秒，迁移时请单独保存原始配置值用于展示。

- 宿主超时的代码为 `host.timeout`。能证明提供者尚未进入时返回 `not_executed/safe`，已进入且未获得确定答复时返回 `unknown/unknown`。后者原先返回 `retry=safe`。重试前由调用方检查持久状态或使用领域幂等键。拦截器通过 `after_call_detail` 接收同一分类，追踪只携带结果码及归因。
- 在服务调用或 `spawn_scoped` 内使用 `run_tracked_blocking_io`。取消等待不能中断已启动的阻塞线程。卸载及加载失败回滚共享排空预算，超时后关闭报告仍追踪后台任务。脱离 Fiber 的调用以及直接启动的 Tokio 任务没有这项归属。提交点检查、回滚与去重由提供者实现。
- 宿主通过 `Mounted<T>::publish` 发布本代检查用快照，`current` 在本代取消后停止发放。已取出的 Arc 仍有效。调用服务应继续使用生成的 Client。
- 进程适配器用 `WorkerSupervisor::forward` 和 `forward_stream` 继承调用信息。每次启动都在配置前检查 `with_required_capabilities` 声明的必需能力。能力声明用于兼容检查，不能证明第三方实现的行为。

验收见 `crates/core/tests/call_lifetime.rs`、`crates/sdk/tests/mounted.rs` 和 `examples/modular-service-host/tests/carrier_equivalence.rs`。

## 离线执行后端（未发布）

`corin-process::sandbox::launch_managed` 为 T3 和其他标准输入输出协议统一检查隔离能力、接管进程树并回收失败实例。普通启动器保留原有启动行为。Windows 后端使用挂起创建，只有在进程令牌、Job Object 和最终能力检查成功后才恢复执行。使用 `ManagedChild::take_stdio` 获取传输流，使用 `id` 获取进程标识。只有标准库启动的进程能通过 `child_mut` 访问 `std::process::Child`。

Windows 在创建 AppContainer 前先持久化目录、身份和随机标记。重新打开时先按当前用户、包 SID 和配置描述核对归属，拒绝接管不匹配的配置。兼容由旧版成功创建后写入的 v1 记录。无法证明归属的旧孤立配置需要人工核查。Linux 对私有目录描述符持有非阻塞独占 flock，快照打开文件时拒绝跟随末级符号链接。升级前应停止仍使用旧版抽象套接字租约的进程。

管理和执行共用独占租约。`WorkspaceLease::provision` 创建新目录，`WorkspaceLease::acquire` 取得现有目录的管理权限。租约不实现 `ProcessLauncher`，管理操作不创建或回收 AppContainer 配置。需要启动工具时，`into_sandbox` 消费租约且中途不解锁。受管子进程继续持有执行资源直到回收。重复调用 `ManagedChild::with_lease` 会保留所有已绑定的资源。使用管道接收诊断输出时，可调用 `StderrTail::drain` 持续读取，只保留最近 8 KiB。

独立的 `corin-sandbox` 通过 `ProcessLauncher` 注入。其 `OfflineSandbox` 只接受自行创建的本地目录布局和对应的严格策略。宿主负责选择可信父目录、安装程序、准入策略和资源额度。Windows AppContainer 以无网络能力的包身份执行，使用独立的工作区 ACL、私有临时存储、最小环境和标准流句柄白名单。该模型允许操作系统授予 AppContainer 的公共资源，不等于完整文件系统虚拟化。Windows 使用独占文件句柄持有租约，异常退出后只对身份和规范路径记录匹配的配置尝试恢复。没有可信租约记录的旧配置仍可能阻止重开。

Linux 通过固定路径 `/usr/bin/bwrap` 创建用户、网络和 PID 等命名空间，启用 no_new_privs，禁用嵌套用户命名空间。仅挂载运行时所需的系统程序、库和只读安装目录，允许工作区和私有临时目录写入。受管启动器退出或配置失败时，不会直接运行工作程序。宿主应等待协议握手，不能仅根据启动器进程创建成功推断载荷可用。进程组负责清理，未提供 cgroup 资源额度。Linux 租约覆盖同一网络命名空间中的本地目录，禁止跨宿主或跨命名空间共享。其他未实现平台返回 Unsupported。

Windows 验收见 `crates/sandbox/tests/offline.rs`。Linux 安装 Bubblewrap 和 Python 后执行 `cargo test -p corin-sandbox --lib -- --include-ignored`。部署前还需在目标系统策略和实际工具链下复测。默认进程载体和其他第三方启动器不自动获得该后端的能力。

## 用词规则

文档里的每个断言只能落在下面四类之一：

- **保证**：有测试兜底；测试失败即视为契约破坏。
- **声明**：插件或文档的自述，SDK 不验证（例如副作用声明、能力要求）。
- **待验证**：有实现、示例或明确的产物计划，但没有可重复的验收。
- **非目标**：当前不做，也不作为默认预期。

“保证”一词不得用于没有测试的断言。需要表达“我们提供了信息”时，写“提供”或“声明”，
不要写“保证安全”“保证不重复执行”。

## 提案四问

每个新提案必须先回答：

1. 它是机制、契约、策略、领域词汇，还是观测证据？
2. 谁负责执行，并证明它成立？
3. 哪个真实消费者需要它？
4. 应归哪个 crate？能否通过现有扩展点实现？

第 2 问的答案如果是“SDK 提供信息”，文档里就不能写成“SDK 保证”。

## 相关文档

- `docs/release.md`：发布门禁与 SemVer 红线
- `docs/adr/0001-second-carrier.md`：T1 + T3 双载体架构与跨进程演进接缝
- `docs/adr/0003-result-and-error-contract.md`：结果与错误契约
- `docs/adr/0005-trust-model-and-plugin-source-boundary.md`：信任模型与插件来源边界
- `docs/adr/0009-rsi-deployment-substrate.md`：RSI 部署与观测地板
- `docs/adr/0013-declarative-capabilities-unified-errors-and-call-cancellation.md`：声明式能力模型、统一结构化错误与跨载体协作取消
- `docs/adr/0014-carrier-unified-pipeline-span-tree-interceptors-and-t3-parity.md`：载体无关的统一调用管线、Span 树、Fail-Closed 拦截器与 T3 对等边界
- `docs/adr/0015-mental-model-and-contract-convergence.md`：心智模型五条核心规则、三层 API 分层与对外契约收敛
- `docs/adr/0016-sync-discipline.md`：同步原语纪律（毒化不传播、锁序反转检测、测试握手电平触发、rustdoc 契约面）
- `docs/api-inventory.md`：公开 API 受控清单（生成 + 漂移检查）
