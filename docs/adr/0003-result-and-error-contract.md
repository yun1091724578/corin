# ADR 0003：调用结果与结构化错误契约

- **状态**：已冻结（核心词汇与结构化 `ErrorPayload` 契约已由 `rust-cordis-core` 与 `rust-cordis-process` 实施）
- **日期**：2026-10-31（2026-12-08 移除已废弃的 T2/ABI 引用）
- **依据**：`crates/core/src/dyn_value.rs`（`ExternService`）、`crates/core/src/error.rs`（`ErrorPayload`）、`crates/sdk/src/typed/service.rs`、`crates/process/`、`docs/support-contract.md`

## 决定摘要

1. **结束原因**与**执行认知**是两个正交维度，不是一个互斥枚举。
2. “确认未执行（`not_executed`）”只能由派发前的拒绝给出，且只限定为**目标业务方法未进入**。
3. 错误保留结构化字段（`code` / `category` / `certainty` / `retry` / `detail`）；人类可读消息 `error` 继续存在，但不是唯一的程序判断依据。
4. SDK 提供重试判断所需的事实，不提供“允许重试”的权威布尔值。
5. 调用 ID、尝试 ID、幂等键是三个独立概念。
6. 内核不引入持久化账本、墓碑、迟到结果恢复、自动补偿或崩溃后重试。

---

## 1. 两个正交维度

| 维度 | 冻结取值 | 回答的问题 |
|---|---|---|
| 结束原因 | `Returned` / `Failed` / `TimedOut` / `Cancelled` / `Disconnected` | 为什么这次调用停止等待 |
| 执行认知 | `NotExecuted` / `Reported` / `Unknown` | 运行时实际掌握什么证据 |

| 组合 | 含义 |
|---|---|
| `Returned` + `Reported` | 提供者报告了成功结果 |
| `Failed` + `Reported` | 提供者报告了业务错误；**不代表没有副作用** |
| `Failed` + `Unknown` | 协议/传输失败，无法确认是否执行 |
| `TimedOut` + `Unknown` | 超时不再等待；不能证明远端已停止 |
| `Cancelled` + `NotExecuted` | 派发前取消，目标业务方法未进入 |
| `Cancelled` + `Unknown` | 派发后取消；**不证明提供者已停止或已撤销** |
| `Disconnected` + `Unknown` | T3 子进程崩溃或通道断开 |

---

## 2. 断言来源

| 来源 | 能断言 | 不能断言 |
|---|---|---|
| 宿主 | 派发前拒绝（鉴权失败、拦截拒绝、解析失败、调前取消）⇒ `not_executed` | 派发后是否执行 |
| 提供者 | 它观察到的业务结果 ⇒ `reported` | 外部系统是否已提交事务 |
| 无充分证据 | `unknown` | — |

`not_executed` 的范围限定为“目标业务方法未进入”。服务解析、前置拦截器或依赖检查本身可能运行逻辑，不能夸大为“整个请求没有任何副作用”。

---

## 3. 结构化错误载荷（`cordis_core::ErrorPayload`）

统一线格式为 JSON 对象，`error` 是必选人类可读消息，其余为开放字符串/JSON 兄弟字段：

```json
{
  "error": "rate limited",
  "code": "provider.rate_limited",
  "category": "business",
  "certainty": "not_executed",
  "retry": "safe",
  "detail": { "status": 429 }
}
```

- 缺省字段统一按 `"unknown"` 处理，未知字段忽略，未知码原样保留；
- `ErrorPayload` 直接内置于零 `unsafe` 的 `rust-cordis-core`，实现 `Display + std::error::Error`，在 T1、T3、`TraceSink`、`CallInterceptor` 与 `#[cordis::service]` 之间保持单一 `TypeId` 无损透传。

---

## 4. 重试与副作用边界

`retry` 字段只表达提供者或传输层掌握的事实（`never` / `safe` / `unknown`），**不是自动重试许可**。是否重试、何时回滚或记录幂等键，由宿主产品或上层 Agent harness 裁决。
