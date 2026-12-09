# ADR 0016：同步原语纪律——毒化不传播、锁序可检测、测试握手电平触发

- **状态**：已采纳（2026-12-09）
- **关联文档**：[ADR 0001](0001-second-carrier.md)、[ADR 0015](0015-mental-model-and-contract-convergence.md)、[`docs/support-contract.md`](../support-contract.md)
- **决定摘要**：内核与 T1 宿主代码统一使用 `corin_core::sync::{Mutex, RwLock, Condvar}`：锁**不传播毒化**，调试构建中按“锁类”记录加锁顺序并在出现环时立即报告；测试代码中的跨任务握手一律**电平触发**。三条规则均由 `cargo xtask arch` 硬门禁守护，而不是靠评审记忆。

---

## 1. 背景：三个缺陷，同一类根因

2026-12-09 的跨模型评审在 `1.0.0` 中发现三个看似无关的问题：

1. `Store::set_call_auth_hook` 先锁 `call_auth_hook` 再锁 `call_auth_hooks`，而 `add_call_auth_hook` 返回的 `Disposable` 以相反顺序加锁——教科书式 ABBA 死锁；
2. 内核 289 处 `lock().unwrap()` 与 30 余处 `unwrap_or_else(|p| p.into_inner())` 并存：同一个内核对“持锁线程 panic”给出两种相互矛盾的策略；
3. `corin-process` 测试 `cloned_stream_sender_cannot_enqueue_chunks_after_stream_end` 间歇超时：测试用 `Notify::notify_waiters()` 唤醒一个**尚未登记**的等待者，信号丢失。

逐个打补丁只能修掉“被看见的那一个”。它们的共同根因是：**并发正确性依赖每个调用点的人工自律，而没有机制兜底**。

## 2. 决定

### 2.1 毒化不传播（策略统一）

`corin_core::sync::Mutex::lock()` 直接返回守卫，持锁线程曾 panic 也不例外；`RwLock`、`Condvar`、`try_lock`、`into_inner`、`get_mut` 同理。

理由：

- 内核已在插件边界用 `catch_unwind` 把插件 panic 收敛成结构化错误（`host_panic`、`CleanupError`、fail-closed 鉴权等）。若内核锁继续传播毒化，一次**已被收敛**的 panic 会让之后所有触碰同一把锁的无关插件连锁 panic，把局部故障放大为宿主级故障，违背“故障域收敛”的设计方向。
- 内核约定**不在持有内核锁时调用插件回调**；在此约定下，持锁区间只包含内核自身的短临界区。违反该约定的调用点视为内核缺陷修复，而不是让毒化来“兜底”。

### 2.2 锁序反转可检测（机制，而非清单）

`debug_assertions` 构建中，每把锁按**构造位置**（`#[track_caller]`）归入一个锁类；运行期记录“持有 A 时获取 B”的有向边；新边若与已有路径成环，立即 panic，消息给出两端构造位置与完整路径。效果：

- 全部现有测试自动成为死锁探针，覆盖的是“任何两个锁类的反序”，而不只是本次发现的那一对；
- 检测基于“曾经观测到的顺序”，不要求两条反序路径真的并发相遇，因此能在单线程测试中发现潜在死锁；
- 发布构建不携带检测字段与逻辑，`lock` 与 `std` 版本零额外开销。

**边界**：同一锁类内部的嵌套（例如父、子 fiber 的同一字段）无法仅凭锁类排序，不在检测范围内，需要由结构保证固定方向。`static` 锁通过 `const_new` 构造，每个实例自成一类。

本次 ABBA 的修复方式也遵循同一原则：`call_auth_hook` 与 `call_auth_hooks` 合并为单一 `CallAuthRegistry`，由一把锁保护，`has_call_auth` 快照在同一临界区内重算——**相关状态归一把锁**，从结构上消除嵌套，同时修正了 `authorize_call` 分两次加锁读取导致的非原子快照。

### 2.3 测试握手电平触发

测试中的跨任务握手禁止使用 `Notify::notify_waiters()`（边沿触发：信号只送达**此刻已登记**的等待者）。替代方案：

- 单一等待者：`notify_one()`（无人等待时保存许可）；
- 闸门/广播（可能有多个等待者，或等待者稍后才登记）：测试内的 `Latch`（基于 `tokio::sync::watch`，打开后对所有现在与未来的等待者都可见）。

生产代码中的 `notify_waiters` 不受此规则约束：生产路径均以“先 `enable()` 登记、再检查状态位”的模式使用，信号本身不承载状态。

### 2.4 T3 worker 侧的豁免

`crates/process/src/async_worker.rs` 在仅启用 `tokio-worker` 特性时不依赖 `corin-core`，仍使用 `std::sync`。T3 的故障模型本就是“worker 进程失效 → `WorkerSupervisor` 经 OS 进程树回收并惰性重建”（ADR 0001 §3.5），毒化在 worker 内部即进程级故障，与本 ADR 的宿主侧策略不冲突。该豁免登记在 `xtask` 的豁免表中，并做存活校验（文件不再使用 `std::sync` 锁时豁免项必须删除）。

### 2.5 rustdoc 是契约面，行内注释仍禁止

“零注释”硬门禁调整为：`///` 与 `//!` rustdoc 允许（它们进入 `cargo doc` 与 doctest，是公开 API 的契约面）；普通 `//`、`////`、块注释仍禁止。理由：本 ADR 这类不变量（毒化策略、锁序边界）必须在 API 处可发现，而不能只存在于仓外文档。

## 3. 门禁

`cargo xtask arch` 新增两项检查：

| 检查 | 规则 | 失败示例 |
|---|---|---|
| 同步原语纪律 | `crates/{core,components,process,sdk}/src` 生产区禁止 `std::sync::{Mutex, RwLock, Condvar, PoisonError}`；豁免表逐项存活校验 | `use std::sync::{Arc, Mutex};` |
| 测试握手 | `tests/` 目录与 `#[cfg(test)]` 区域禁止 `notify_waiters` | `release.notify_waiters();` |

## 4. 后果

- 内核锁的 panic 语义从“取决于调用点写法”收敛为一条策略；
- 新增的任何锁反序都会在 CI 的调试构建测试中暴露，而不是在生产中以挂死出现；
- `corin_core::sync` 成为公开的高级 API（T1 组件与宿主基础设施使用），新增 API 按 SemVer 属于 minor 变更。
