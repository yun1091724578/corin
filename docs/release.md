# 发布清单与门禁

## 可发布 crate 与发布顺序

按依赖顺序发布到 crates.io（`corin-components` 与 `examples/*` 保持 `publish = false`）：

1. `corin-core`
2. `corin-macros`
3. `corin-process`
4. `corin-sandbox`
5. `corin`（库名 `corin`）

## 版本摘要

- **`1.5.0`**（tag `v1.5.0`）
  - 原有 `StreamSink` 保持最后一个写端释放时正常结束的语义。需将提前退出视为失败的生产者可以在构造异步任务前调用 `into_managed`，显式传入宿主定义的失败载荷。`with_panic_payload` 仅区分当前线程正在展开的 panic。托管写端不可克隆，显式结算消耗写端，先结算者生效。
  - `fail_with_trailing_payload` 在同一次本地结算中记录一帧和结构化失败。满窗口时仍能提交，读端按已接受数据、尾帧、错误的顺序读取。尾帧占用已有的单个终态槽。T3 仍使用原协议，断连可能中断传递。宿主仍负责业务结果通道与取消策略。
  - `ErrorPayload::try_with_detail` 和 `detail_as` 返回编解码结果。旧 `with_detail`、JSON 字段、缺失值映射为 null 及分类约定保持兼容。升级无需改动现有调用方。

- **`1.4.0`**（tag `v1.4.0`）
  - 调用预算覆盖准入与拦截器，子调用继承剩余预算。启用超时的调用需在带时间驱动的 Tokio 运行时内执行。
  - `Mounted<T>` 和 `run_tracked_blocking_io` 支持按插件世代管理实例与在途工作。T3 取消启动时将子进程回收移出运行时执行线程。
  - 首次发布可选 `corin-sandbox`。宿主可将 `OfflineSandbox` 注入 `ProcessLauncher`。已有启动器可沿用默认 `spawn_managed`。Linux 从早期源码版本升级前先停用旧租约，Windows 对无法证明归属的旧配置拒绝自动清理。详见[支持契约](support-contract.md)。

- **`1.3.0`**（tag `v1.3.0`）：
  - **注册表并发快照与实例隔离**：`provide_checked` 单次读取并返回通过谓词校验的同一份值；`Impl` 引入单调注册 ID，卸载清理仅移除旧注册实例自身的依赖与提交记录，不误删同槽位新注册实例。
  - **T3 协议分帧与 JSON Schema 严格语义**：`read_bounded_line` 使恰好等于上限的 CRLF 边界与读取分块无关；本地 `$ref` 按 RFC 6901 支持数组下标；`integer`、`const`、`enum`、`uniqueItems` 与混合整数/浮点边界比较全部改为无精度损失的数学数值语义。
  - **审计落盘与 Windows GNU 文档测试**：`AuditLedger::append` 写入后调用 `sync_data()` 确保崩溃持久性；`cargo.cmd` 为 `RUSTDOCFLAGS` 补齐 Windows GNU 自包含链接参数。
- **`1.2.1`**（tag `v1.2.1`）：
  - **取消级联与进程树清理修复**：`CancelToken` 维护向上强引用链并在取消时立即释放，修复中间派生句柄 drop 后祖先 `cancel()` 无法抵达叶子令牌的问题；Unix `kill_process_tree` 改为按完整进程组探测存活成员（`kill(-pgid, 0)`）并先收割组长僵尸，避免组长先退出时跳过后代强杀。
  - **RSI 路由对账原子化与排空语义统一**：`VersionRouter::apply_desired` 在单把锁内同时比对 `service_key` 与权重并以 `mark_draining` 语义排空移除版本，消除对账窗口内的零权重瞬间与仅改 `service_key` 被跳过的问题。
- **`1.2.0`**（tag `v1.2.0`）：
  - **公开契约面 rustdoc 与 SDK 可编译 doctest**：全面恢复 `corin-core`、`corin-macros`、`corin-process`、`corin` 一线公开 API 契约文档（`ErrorPayload`、`MethodAllowList`、`AsyncStream`/`StreamSink`、`CancelToken`、`CallInterceptor`、`TraceSink`、`App`、`Ctx`、`FiberState`、`Plugin`、`SandboxPolicy`、`WorkerSpec`、`ProcessServiceConfig` 及全部过程宏），并在 `corin` SDK 根目录提供可编译运行的 `GreeterClient` 最短路径 doctest。
  - **文档与 doctest 硬门禁**：`cargo xtask ci` 新增 `rustdoc` 门禁（`RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked` + `cargo test --doc --workspace --locked`），确保 docs.rs 零断链、零警告且示例代码永不漂移。
- **`1.1.0`**（tag `v1.1.0`，见 [ADR 0016](adr/0016-sync-discipline.md)）：
  - **同步原语纪律与发布态审计**：新增 `corin_core::sync::{Mutex, RwLock, Condvar}`——毒化不传播，调试构建与 `lock-audit` 特性（`corin-core/lock-audit`、`corin/lock-audit`）下按锁类检测跨锁类反转与同锁类无序嵌套（显式单调秩嵌套使用 `Mutex::lock_ranked`）；内核进入外部代码前自动断言未持有内核锁（`Store` 回调封装于 `ForeignList`）；内核、`corin-components` 与 `corin-process` 宿主侧全部迁移，`cargo xtask arch` 禁止直接使用 `std::sync` 锁。
  - **状态机与锁序修复**：修复 `Store` 鉴权钩子 ABBA 锁序反转（主钩子与叠加钩子归一把锁，`authorize_call` 原子快照）；收紧 `FiberState::Disposed` 为严格吸收态并通过单字 `DISPOSING_BIT` 消除 `dispose`/`set_state` TOCTOU。
  - **测试握手**：测试代码禁止边沿触发的 `notify_waiters`，闸门类握手改用电平触发 `Latch`，消除 `cloned_stream_sender_cannot_enqueue_chunks_after_stream_end` 间歇超时。
  - **治理与内部模块**：允许 `///` / `//!` rustdoc 作为契约面（行内注释仍禁止）并新增 crate 根 rustdoc 门禁与文件行数棘轮；新增 `corin-rsi` Tier-3 控制面 crate（保持 `publish = false`）。
- **`1.0.0`**（独立品牌 `corin` 首个稳定版：彻底移除 T2 载体、收口通用治理并完成全套 crate 命名统一）：
  - **品牌与包名统一**：正式更名为 **`corin`**（`corin-core`、`corin-macros`、`corin-process`、`corin`），不再需要 `package = ...` rename；版本从 `1.0.0` 起步。
  - **破坏性变更**：彻底移除历史同进程 `cdylib` / C ABI 载体（`corin-abi`、`corin-host`、`corin-cli` 及所有 T2 动态库夹具/封存工具）。
  - **零 `unsafe` 通用治理收口至 `corin-core`**：`ErrorPayload` 直接内置于 `corin-core`；`MethodAllowList`、`set_method_allow_list_for`、`method_allow_list_for`、`set_lifecycle_policy_for`、`lifecycle_policy_for` 下沉至 `corin-core` 并由 `corin` SDK 重导出。
  - **流式在途排空与异步 T3 Worker 加固**：修正后台流式任务移交 `StreamSink` 时的在途排空守卫绑定与弱引用观测；强化 `corin-process` 异步 worker 取消宽限期、控制/数据面隔离、流终帧围栏与有界停机。
- **`0.3.0`**（tag `v0.3.0`）：
  - **强类型 Client 成为默认服务调用路径**：`#[corin::service]` 生成 `<Trait>Client`，T1/T3 统一经过鉴权、拦截、追踪与协作取消；新增推荐新服务使用的 `envelope = "object"` 按参数名编码，原 `<Trait>Service::of` 弃用，显式旁路使用 `<Trait>Service::local_direct(&ctx)`。
  - **调用控制面与结构化结算增强**：`CallOptions` 新增 `with_timeout` / `with_deadline_ms` / `with_correlation_id`；`CallInterceptor::after_call_detail` 提供结构化错误分类，`App::add_call_interceptor` 返回可逆 `Disposable`；阻塞 I/O 统一经 `run_blocking_io` 卸载到 Tokio blocking pool。
  - **异步 T3 Worker 与一线启动入口**：`corin-process` 新增 `tokio-worker` feature、并发请求多路复用、独立 Ping/Pong、deadline、取消、信用制流背压与 `serve_service`。
  - **生命周期与流终态收敛**：`ProcessPlugin` 在消费者及在飞调用排空后再停 worker；流正常关闭、消费端放弃与提供者失败互斥；意外 `drop(app)` 明确不执行任何 effect disposer。
- **`0.2.2`**（tag `v0.2.2`）：拦截器逆序解退、T3 流控信用 O(1) 合并与 Schema SSOT 校验加固。
- **`0.2.1`**（tag `v0.2.1`，见 [ADR 0014](adr/0014-carrier-unified-pipeline-span-tree-interceptors-and-t3-parity.md)）：内核自有 Call Span 树、Fail-Closed `CallInterceptor` 链、T3 流式背压对等与 `SandboxPolicy` / `ProcessLauncher`。
- **`0.2.0`**（tag `v0.2.0`）：`TraceRecord.variant_sha256`、`corin-process` `host`/`worker` 拆分、`MethodIoSchema` 门禁与 `examples/modular-service-host`、`examples/rsi-substrate` T3 闭环。
- **`0.1.x` 历史里程碑**：`0.1.11` 独立 T3 进程载体上线；`0.1.9` 三平面底座升级（声明式 `optional_inject`、统一结构化错误、`CallContext` 协作取消）；`0.1.6` `Ctx::spawn_scoped`、三段停机预算 `CloseReport` 与 `MethodAllowList`。

## 发布前门禁

- `cargo xtask ci`：格式检查、公开 API 清单检查、支持契约与平台矩阵检查、架构分层/unsafe 边界/无注释硬门禁、`clippy -D warnings --all-features`、全量测试、编译期负例门禁（`compile-fail`）与独立外部消费者测试。
- `cargo xtask package-check`：在隔离目录用打包产物（`core` / `macros` / `process` / `sandbox` / `sdk`）构建外部消费者并验证 T1 + T3 调用闭环（验证无本地 `path` 后门）。
- 平台实测快照见 [`docs/platform-matrix.md`](platform-matrix.md)；夜间长稳检查见 [`.github/workflows/nightly-soak.yml`](../.github/workflows/nightly-soak.yml)。
- 许可证：MIT + NO CLAUDE License（`MITNC-1.0`，SPDX `LicenseRef-MITNC-1.0`），见根目录 `LICENSE`；各 crate 通过 `license-file.workspace = true` 继承。

### SemVer 与发版节奏红线

- **同 minor 系列禁止破坏公开签名**：凡改公有 trait / 类型 / 函数签名必须升 minor 版本并附带迁移说明；CI `semver` job 对可发布库 crate（`corin-core`、`corin-process`、`corin`）执行 `cargo semver-checks check-release --all-features`。
- **冻结无消费者驱动的高频发版**：在没有明确消费者需求或成组里程碑修复之前，不高频刷 patch 版本。
