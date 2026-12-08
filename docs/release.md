# 发布清单与门禁

## 可发布 crate 与发布顺序

按依赖顺序发布到 crates.io（`cordis-components` 与 `examples/*` 保持 `publish = false`）：

1. `rust-cordis-core`
2. `rust-cordis-macros`
3. `rust-cordis-process`
4. `rust-cordis-sdk`（库名 `cordis`）

## 版本摘要

- **`0.4.0`**（彻底移除 T2 载体并收口通用治理）：
  - **破坏性变更**：彻底移除同进程 `cdylib` / C ABI 载体（`rust-cordis-abi`、`rust-cordis-host`、`cordis-cli`、`cordis::abi` 重导出及所有 T2 动态库夹具/封存工具）。历史 T2 实现保留在 `v0.3.0` tag。
  - **零 `unsafe` 通用治理收口至 `rust-cordis-core`**：`ErrorPayload` 直接内置于 `rust-cordis-core`（不再依赖 `rust-cordis-abi`）；`MethodAllowList`、`set_method_allow_list_for`、`method_allow_list_for`、`set_lifecycle_policy_for`、`lifecycle_policy_for` 下沉至 `rust-cordis-core` 并由 `cordis` SDK 重导出。
  - **流式在途排空与异步 T3 Worker 加固**：修正后台流式任务移交 `StreamSink` 时的在途排空守卫绑定与弱引用观测；强化 `rust-cordis-process` 异步 worker 取消宽限期、截止时间传播与子任务回收闭环。
- **`0.3.0`**（tag `v0.3.0`）：
  - **强类型 Client 成为默认服务调用路径**：`#[cordis::service]` 生成 `<Trait>Client`，T1/T3 统一经过鉴权、拦截、追踪与协作取消；新增推荐新服务使用的 `envelope = "object"` 按参数名编码，原 `<Trait>Service::of` 弃用，显式旁路使用 `<Trait>Service::local_direct(&ctx)`。
  - **调用控制面与结构化结算增强**：`CallOptions` 新增 `with_timeout` / `with_deadline_ms` / `with_correlation_id`；`CallInterceptor::after_call_detail` 提供结构化错误分类，`App::add_call_interceptor` 返回可逆 `Disposable`；阻塞 I/O 统一经 `run_blocking_io` 卸载到 Tokio blocking pool。
  - **异步 T3 Worker 与一线启动入口**：`rust-cordis-process` 新增 `tokio-worker` feature、并发请求多路复用、独立 Ping/Pong、deadline、取消、信用制流背压与 `serve_service`。
  - **生命周期与流终态收敛**：`ProcessPlugin` 在消费者及在飞调用排空后再停 worker；流正常关闭、消费端放弃与提供者失败互斥；意外 `drop(app)` 明确不执行任何 effect disposer。
- **`0.2.2`**（tag `v0.2.2`）：拦截器逆序解退、T3 流控信用 O(1) 合并与 Schema SSOT 校验加固。
- **`0.2.1`**（tag `v0.2.1`，见 [ADR 0014](adr/0014-carrier-unified-pipeline-span-tree-interceptors-and-t3-parity.md)）：内核自有 Call Span 树、Fail-Closed `CallInterceptor` 链、T3 流式背压对等与 `SandboxPolicy` / `ProcessLauncher`。
- **`0.2.0`**（tag `v0.2.0`）：`TraceRecord.variant_sha256`、`rust-cordis-process` `host`/`worker` 拆分、`MethodIoSchema` 门禁与 `examples/modular-service-host`、`examples/rsi-substrate` T3 闭环。
- **`0.1.x` 历史里程碑**：`0.1.11` 独立 T3 进程载体上线；`0.1.9` 三平面底座升级（声明式 `optional_inject`、统一结构化错误、`CallContext` 协作取消）；`0.1.6` `Ctx::spawn_scoped`、三段停机预算 `CloseReport` 与 `MethodAllowList`。

## 发布前门禁

- `cargo xtask ci`：格式检查、公开 API 清单检查、支持契约与平台矩阵检查、架构分层 DAG 守卫、`clippy -D warnings --all-features`、全量测试、doctest 与独立外部消费者测试。
- `cargo xtask package-check`：在隔离目录用打包产物（`core` / `macros` / `process` / `sdk`）构建外部消费者并验证 T1 + T3 调用闭环（验证无本地 `path` 后门）。
- 平台实测快照见 [`docs/platform-matrix.md`](platform-matrix.md)；夜间长稳检查见 [`.github/workflows/nightly-soak.yml`](../.github/workflows/nightly-soak.yml)。
- 许可证：`MIT OR Apache-2.0`（根目录 `LICENSE-MIT` / `LICENSE-APACHE`）。

### SemVer 与发版节奏红线

- **同 minor 系列禁止破坏公开签名**：凡改公有 trait / 类型 / 函数签名必须升 minor 版本并附带迁移说明；CI `semver` job 对可发布库 crate（`rust-cordis-core`、`rust-cordis-process`、`rust-cordis-sdk`）执行 `cargo semver-checks check-release --all-features`。
- **冻结无消费者驱动的高频发版**：在没有明确消费者需求或成组里程碑修复之前，不高频刷 patch 版本。
