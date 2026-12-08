# ADR 0001：双载体架构（T1 进程内 + T3 受监管子进程）

- **状态**：已实施并收口（2026-12-08：移除历史 T2 `cdylib` 载体，确立 **T1 + T3** 为唯一双载体主轴）
- **日期**：2026-10-16（2026-12-08 随 `0.4.0` 架构收敛重写）
- **决定**：保持 `rust-cordis-core` 零 `unsafe` 且与载体无关；外部进程载体（T3 `rust-cordis-process`，以及未来可能的 Wasm 载体）均通过标准 `Plugin` + `ExternService` 接口接入内核，不修改内核基础语义。

---

## 1. 背景：载体为什么是可替换的

Cordis 的核心将“插件挂载”建模为**对 `Context` / `Fiber` 的一个可逆 `effect`**，其逆操作撤销服务注册、监听器与后台任务。这一模型不绑定任何特定装载方式：

| 层 | crate | 职责 | 边界 |
|---|---|---|---|
| 内核 | `rust-cordis-core` | 服务容器、依赖树、epoch/Fiber 生命周期、`effect`、`spawn_scoped`、统一调用管线、Span 树、`ErrorPayload`、通用治理（`MethodAllowList` / `CallAuthHook` / `CallInterceptor` / `TraceSink`） | 零 `unsafe`；不感知子进程、OS 句柄或线协议 |
| 门面与宏 | `rust-cordis-sdk` / `rust-cordis-macros` | `#[cordis::service]` / `<Trait>Client` / `#[cordis::plugin]` / 统一信封编解码 | 屏蔽 T1/T3 载体差异 |
| 进程载体（T3） | `rust-cordis-process` | 受监管子进程生命周期、`cordis-process/1` NDJSON stdio 协议、流式信用背压、凭据环境清洗、进程树回收、SHA-256 固定、IO Schema 门禁与 `SandboxPolicy` | 仅经公开 `Plugin` + `ExternService` 接入 `core` |

---

## 2. 双载体定位与诚实边界

- **T1（进程内原生组件）**：编译进宿主二进制，零 IPC 开销，适合高频、核心、与宿主同信任域的受控模块；跨服务调用默认走 `<Trait>Client` 统一治理管线（经统一 JSON 信封编解码以保持与 T3 的可观察语义等价；纯同进程零序列化大载荷内部协作请保持为普通 Rust Trait 或显式调用 `<Trait>Service::local_direct`）。
- **T3（`rust-cordis-process` 独立子进程）**：
  - **解决什么**：让插件运行在**独立地址空间与故障域**中——崩溃/卡死不拖死宿主、可经 Windows Job Object / Unix 进程组回收整棵进程树并惰性重启、支持跨语言 worker（Rust / Python / Node.js 等）。
  - **不解决什么**：
    1. **T3 不是多租户安全沙箱**：SDK 不承诺仅靠进程拆分即可安全运行任意恶意代码；真正的不可信隔离需叠加 OS/容器/MicroVM/Wasm 执行边界（见 [ADR 0005](0005-trust-model-and-plugin-source-boundary.md)）。
    2. **本机 T3 协议不是分布式网络 RPC 框架**：面向受监管本机 stdio 子进程，不承担服务发现、负载均衡或分布式事务。

---

## 3. 跨进程载体契约原则

1. **全异步协议**：跨进程调用以 `Req` / `Res` / `Cancel` 与 `ReqStream` / `StreamCredit` / `StreamChunk` / `StreamEnd` 异步多路复用表达，绝不阻塞宿主异步执行器。
2. **本地立即取消结算**：调用方触发 `CancelToken` 或丢弃 Future 时，宿主向子进程发送 `Cancel` 帧并**立即在本地以 `host_cancel` 结算**，绝不无限等待远端响应。
3. **信用制流式背压**：流式响应仅在宿主回传 `StreamCredit` 后推进，防止慢消费者导致无界内存增长。
4. **生命周期遵守 Theorem 63**：`ProcessPlugin` 通过 `try_effect` 登记 worker 停机，保证下游消费者与在飞调用先排空再终止子进程。
5. **T3 Worker 进程内复杂度红线（不再继续做进程内英雄主义）**：`crates/process/src/async_worker.rs` 仅负责协作取消传播、有限控制/数据面队列、流终态栅栏与有界退场；对于**不可抢占的同步阻塞 / CPU 死循环 / 阻塞 `Drop` / 写死管道 / 恶意自定义 `AsyncWorkerHandler`**，库层只承诺在有界截止时间后诚实返回 `io::ErrorKind::TimedOut`，由 worker 进程退出并由宿主 `WorkerSupervisor` 经 OS 进程树机制强杀与惰性重建。禁止继续向 `async_worker.rs` 叠加新的进程内兜底状态机，由 `cargo xtask arch` 的生产代码行数棘轮硬门禁守护。

---

## 4. 关于历史 T2（同进程 `cdylib` / C ABI）的退场说明

早期版本（`0.1.x`–`0.3.0`）曾提供同进程 `cdylib` 载体（`rust-cordis-abi` / `rust-cordis-host` / `cordis-cli`），用于探索类 JS ESM 动态加载语义。实践表明：
- T2 与宿主共享地址空间，无法隔离崩溃或模型生成代码，且同步原生阻塞不可抢占；
- T2 跨边界仍降级为 JSON，未获得显著零拷贝红利却引入了全仓过半的 FFI / 暂存副本 / 保活复杂度；
- 真实场景均可被 **T1（可信核心）+ T3（动态/隔离/跨语言）** 完整覆盖。

因此自 `0.4.0` 起彻底移除 T2，历史代码归档于 `v0.3.0` tag。
