//! 流（ADR 0001 §5）：一次调用产出一串值，而不是一个值。
//!
//! # 形状
//! 一次**流式调用**产生一对东西：[`StreamSink`]（提供者侧，往里推）与
//! [`AsyncStream`]（消费者侧，逐块 `next().await`）。窗口固定为 [`STREAM_WINDOW`]：
//! 缓冲里最多这么多块，满了之后的**非阻塞**推送拿到 [`PushOutcome::Pending`]——
//! 注意它意味着"**块没有被接受**"，提供者必须在窗口腾出位置后重推这一块。
//!
//! # 背压的两半
//! - **异步推送（T1 / 异步载体）**：`sink.send(chunk).await` 自己等窗口——`tokio::sync::mpsc`
//!   提供有界背压，提供者不需要手动处理 credit。
//! - **非阻塞推送 + Observer 回调**：不支持 await 的外部适配层可走 `push`（非阻塞）+
//!   登记一个 credit 回调 id（[`StreamSink::push_awaiting`]）。消费者每取走一块，
//!   [`StreamObserver::credit_available`] 被调用一次，载体据此推进外部背压。
//!
//! # 收尾恰好一次
//! `close`（正常）/ `fail`（失败）/ 丢弃（消费者）三者谁先到谁生效：
//! - `close` **不丢缓冲**：消费者读完剩下的块，然后拿到 `Ok(None)`；
//! - `fail` **立刻给 `Err`**，缓冲丢弃——"流断了就断了"，部分数据不作数
//!   （与真实 LLM 流的处置一致：出错的那一轮产出不作数）；
//! - 消费者丢弃 ⇒ 提供者的下一次推送拿到 [`PushOutcome::Gone`]，**等待中的 credit
//!   回调交给 observer**（载体据此通知提供者停止推送）；
//! - 提供者丢光手柄（没有 `close`）⇒ 消费者读到 `Ok(None)`（"不会再有人写了"）。
//!
//! # 这一层与载体解耦
//! 只用 `tokio::sync`。宿主/载体通过 [`StreamObserver`] 装配自己的记账（追踪结算、credit
//! 投递、卸载排水），core 不认识任何外部传输或线协议类型。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde_json::Value;
use tokio::sync::{mpsc, watch};

use crate::{CancelToken, Result};

/// 窗口：缓冲里最多这么多块（ADR 0001 §5 的验收口径就是 4）。
pub const STREAM_WINDOW: usize = 4;

/// 内核流式通道产生的结构化错误分类。
///
/// 由 [`crate::to_error_payload`] 统一映射为 [`crate::ErrorPayload`]，
/// 消除流取消/异常终止/生命周期关闭退化为非结构化纯文本的问题。
#[non_exhaustive]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StreamErrorKind {
    /// 调用方离场（丢弃流）或所属生命周期取消了在飞流任务。
    Cancelled,
    /// 提供者流式任务在运行期间 panic 或被运行时中止。
    TaskAborted,
    /// 当前上下文没有活跃可托管的 fiber 或 Tokio 运行时，无法启动异步流。
    LifecycleUnavailable,
    /// 提供者的单值结果送达之前，流已被提前收尾或消费者离场。
    ClosedBeforeDelivery,
}

/// 内核流式通道的结构化错误。
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StreamError {
    pub kind: StreamErrorKind,
    pub message: String,
}

impl StreamError {
    pub fn new(kind: StreamErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// 稳定的机器可读错误码。
    pub fn code(&self) -> &'static str {
        match self.kind {
            StreamErrorKind::Cancelled => "cordis.stream.cancelled",
            StreamErrorKind::TaskAborted => "cordis.stream.task_aborted",
            StreamErrorKind::LifecycleUnavailable => "cordis.stream.lifecycle_unavailable",
            StreamErrorKind::ClosedBeforeDelivery => "cordis.stream.closed_before_delivery",
        }
    }

    /// 对应的 ADR 0004 错误类别名。
    pub fn category(&self) -> &'static str {
        match self.kind {
            StreamErrorKind::Cancelled => "cancel",
            StreamErrorKind::TaskAborted => "unknown",
            StreamErrorKind::LifecycleUnavailable => "lifecycle",
            StreamErrorKind::ClosedBeforeDelivery => "protocol",
        }
    }
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StreamError {}

/// 一次推送的结局。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PushOutcome {
    /// 块已经进入缓冲。
    Sent,
    /// 窗口满了：**块没有被接受**，等 credit 再重推（`push_awaiting` 会记下回调 id）。
    Pending,
    /// 流已经不在了（消费者离场 / 已收尾）：停手，别再推。
    Gone,
}

/// 一条流的收尾形态（observer 视角）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamOutcome {
    /// 正常收尾（提供者 `close`）。
    Closed,
    /// 失败收尾：消费者会读到这条理由。
    Failed(String),
    /// 消费者不再读（丢弃）——提供者的推送会拿到 [`PushOutcome::Gone`]。
    Abandoned,
}

/// 外部设施（宿主）对流事件的观察者：core 只报事件，不关心谁来消费。
pub trait StreamObserver: Send + Sync + 'static {
    /// 窗口腾出了一个位置：`on_credit` 是某个等待中的推送登记的回调 id，
    /// `window` 是当前可用的位置数。
    fn credit_available(&self, on_credit: u64, window: usize);
    /// 这条流结束了（**恰好一次**）。`waiting` 是此刻还在等 credit 的回调 id——
    /// 它们已经不可能成功，宿主应当逐个驳回（"别推了"）。
    fn finished(&self, outcome: &StreamOutcome, waiting: Vec<u64>);
}

/// 流的状态：提供者与消费者共享。
struct StreamState {
    life: Mutex<Life>,
    /// 消费者已经离场（`push` 的快速否定判据）。
    gone: AtomicBool,
    /// 收尾通知（消费者 `next()` 与所有等待窗口的 `send`）。用 `watch` 而不是
    /// `Notify`：一次收尾必须唤醒**全部**等待者，且晚到者订阅时仍能看见 `true`。
    done: watch::Sender<bool>,
    /// 外部观察者（宿主装配；同进程直连的 T1 不需要它）。
    observer: OnceLock<Arc<dyn StreamObserver>>,
    /// 活跃的 `StreamSink` 克隆计数：归零时触发隐式 `Closed` 结算，确保未显式调用 `close()`
    /// 的提供者同样释放 `in_flight_guard`、通知观察者并唤醒超时守卫，而不丢失缓冲块。
    sink_count: AtomicUsize,
    window: usize,
}

struct StreamFault {
    /// 首次读取时交付的完整错误对象（保留具体类型，使调用方能 `downcast_ref::<T>()`，
    /// 例如 [`crate::ErrorPayload`]）。
    error: Option<crate::Error>,
    /// 保留可读消息：若消费者在首次 `Err` 后再次轮询 `next()`，仍返回等价文本错误。
    message: String,
}

impl StreamFault {
    fn from_message(message: String) -> Self {
        Self {
            error: None,
            message,
        }
    }

    fn from_error(err: crate::Error) -> Self {
        let message = err.to_string();
        Self {
            error: Some(err),
            message,
        }
    }

    fn take(&mut self) -> crate::Error {
        self.error
            .take()
            .unwrap_or_else(|| self.message.clone().into())
    }
}

struct Life {
    outcome: Option<StreamOutcome>,
    /// 立即失败/放弃时给消费者看的错误（抢占并丢弃缓冲）。
    fault: Option<StreamFault>,
    /// 排空全部已缓冲块（及 `trailing`）后再交付的终态错误（由 `fail_after_drain` 写入）。
    trailing_fault: Option<StreamFault>,
    /// 首次失败/放弃时固化的机器可读错误码（独立于会被消费者 `.take()` 消费的 `fault.error`）。
    fault_code: Option<Box<str>>,
    /// 窗口已满时随 `close_with` 附带的最后一件值（流同时进入 `Closed`，不再接受新块）。
    trailing: Option<Value>,
    /// 等待中的 credit 回调 id（"满了 ⇒ 记下它 ⇒ 每取走一块唤醒一个"）。
    waiting: VecDeque<u64>,
    /// 绑定到本流活跃期的在途调用守卫（自派生流提供者在 `Poll::Ready(Ok(()))` 且流未收尾时挂载）。
    /// 一旦流进入终态或在析构时释放，确保提供者卸载前等待流结束。
    in_flight_guard: Option<crate::context::InFlightCallGuard>,
}

impl StreamState {
    /// 收尾（恰好一次）。返回 `true` = 这次调用是首次收尾。
    fn finish(
        &self,
        outcome: StreamOutcome,
        fault: Option<StreamFault>,
        fault_code: Option<Box<str>>,
    ) -> bool {
        let (waiting, guard) = {
            let mut life = self.life.lock().unwrap();
            if life.outcome.is_some() {
                return false;
            }
            life.outcome = Some(outcome.clone());
            life.fault_code = fault_code;
            if fault.is_some() {
                life.fault = fault;
                life.trailing_fault = None;
                life.trailing = None;
            }
            (
                life.waiting.drain(..).collect::<Vec<_>>(),
                life.in_flight_guard.take(),
            )
        };
        if let Some(observer) = self.observer.get() {
            observer.finished(&outcome, waiting);
        }
        // 更新值并唤醒所有接收者；`send_replace` 即使此刻没有接收者也保留 `true`，
        // 于是"收尾后才订阅"的发送者/消费者不会错过。
        // 必须在 observer.finished 之后调用，确保消费端读到 EOF/Err 时 TraceRecord 已落盘。
        self.done.send_replace(true);
        drop(guard);
        true
    }

    /// 排空式失败收尾（恰好一次）：保留已入队缓冲供消费者顺序读完，随后交付 `trailing_fault`；
    /// 对 observer 立即报告 `StreamOutcome::Failed` 并拒绝后续推送。
    fn finish_after_drain(
        &self,
        outcome: StreamOutcome,
        trailing_fault: StreamFault,
        fault_code: Option<Box<str>>,
    ) -> bool {
        let (waiting, guard) = {
            let mut life = self.life.lock().unwrap();
            if life.outcome.is_some() {
                return false;
            }
            life.outcome = Some(outcome.clone());
            life.fault_code = fault_code;
            life.trailing_fault = Some(trailing_fault);
            (
                life.waiting.drain(..).collect::<Vec<_>>(),
                life.in_flight_guard.take(),
            )
        };
        if let Some(observer) = self.observer.get() {
            observer.finished(&outcome, waiting);
        }
        self.done.send_replace(true);
        drop(guard);
        true
    }

    fn is_finished(&self) -> bool {
        self.life.lock().unwrap().outcome.is_some()
    }

    fn failed_code(&self) -> Option<Box<str>> {
        let life = self.life.lock().unwrap();
        match life.outcome {
            Some(StreamOutcome::Failed(_)) | Some(StreamOutcome::Abandoned) => life
                .fault_code
                .clone()
                .or_else(|| Some("stream_failed".into())),
            _ => None,
        }
    }

    fn take_fault(&self) -> Option<crate::Error> {
        self.life
            .lock()
            .unwrap()
            .fault
            .as_mut()
            .map(StreamFault::take)
    }

    fn take_end_fault(&self) -> Option<crate::Error> {
        let mut life = self.life.lock().unwrap();
        if let Some(fault) = life.fault.as_mut() {
            return Some(fault.take());
        }
        life.trailing_fault.as_mut().map(StreamFault::take)
    }

    fn fail_boxed_error(&self, err: crate::Error) -> PushOutcome {
        let message = err.to_string();
        let code = crate::classify_error_code(err.as_ref(), "stream_failed")
            .into_owned()
            .into_boxed_str();
        if self.finish(
            StreamOutcome::Failed(message),
            Some(StreamFault::from_error(err)),
            Some(code),
        ) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    async fn wait_finished(&self) {
        let mut rx = self.done.subscribe();
        if *rx.borrow() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }
}

/// 轻量的流终态观察/超时句柄：仅持有 `Arc<StreamState>`，不持有 `mpsc::Sender`，
/// 也不增加 `sink_count`，避免超时守护任务阻止隐式 EOF（通道断开）结算。
#[derive(Clone)]
pub(crate) struct StreamWatcher {
    state: Arc<StreamState>,
}

impl StreamWatcher {
    pub(crate) async fn wait_finished(&self) {
        self.state.wait_finished().await;
    }

    pub(crate) fn fail_error_payload(&self, payload: crate::ErrorPayload) -> PushOutcome {
        self.state.fail_boxed_error(Box::new(payload))
    }
}

/// 弱引用流终态探针：供注册到 `StreamState.observer` 的观察者读取 `failed_code`，
/// 避免 `StreamState -> Observer -> StreamSink -> StreamState` 强引用环以及泄漏 `mpsc::Sender`。
#[derive(Clone)]
pub(crate) struct WeakStreamWatcher {
    state: Weak<StreamState>,
}

impl WeakStreamWatcher {
    pub(crate) fn failed_code(&self) -> Option<Box<str>> {
        self.state.upgrade().and_then(|s| s.failed_code())
    }
}

/// 提供者侧的推送句柄。克隆廉价（`mpsc::Sender` + `Arc`）。
pub struct StreamSink {
    tx: mpsc::Sender<Value>,
    state: Arc<StreamState>,
}

impl Clone for StreamSink {
    fn clone(&self) -> Self {
        self.state.sink_count.fetch_add(1, Ordering::Relaxed);
        Self {
            tx: self.tx.clone(),
            state: self.state.clone(),
        }
    }
}

impl Drop for StreamSink {
    fn drop(&mut self) {
        if self.state.sink_count.fetch_sub(1, Ordering::AcqRel) == 1 {
            // 最后一个提供者句柄离场：若尚未显式 `close`/`fail`，按正常 `Closed` 终态结算，
            // 释放移交的 `in_flight_guard`、通知观察者并唤醒终态守卫；已缓冲块仍保留供消费者读完。
            self.state.finish(StreamOutcome::Closed, None, None);
        }
    }
}

impl StreamSink {
    /// 造一条流：返回（提供者侧 `sink`，消费者侧 `stream`）。
    pub fn new(window: usize) -> (StreamSink, AsyncStream) {
        let window = window.max(1);
        let (tx, rx) = mpsc::channel(window);
        let (done, _) = watch::channel(false);
        let state = Arc::new(StreamState {
            life: Mutex::new(Life {
                outcome: None,
                fault: None,
                trailing_fault: None,
                fault_code: None,
                trailing: None,
                waiting: VecDeque::new(),
                in_flight_guard: None,
            }),
            gone: AtomicBool::new(false),
            done,
            observer: OnceLock::new(),
            sink_count: AtomicUsize::new(1),
            window,
        });
        (
            StreamSink {
                tx,
                state: state.clone(),
            },
            AsyncStream {
                rx,
                state,
                cancel: None,
                call_cancel: None,
            },
        )
    }

    pub(crate) fn attach_in_flight_guard(&self, guard: crate::context::InFlightCallGuard) {
        let leftover = {
            let mut life = self.state.life.lock().unwrap();
            if life.outcome.is_none() {
                life.in_flight_guard = Some(guard);
                None
            } else {
                Some(guard)
            }
        };
        drop(leftover);
    }

    /// 装配观察者（宿主用）。**先装配者生效**——一条流只有一次机会。
    pub fn observe(&self, observer: Arc<dyn StreamObserver>) {
        if self.state.observer.set(observer).is_ok() {
            let (outcome, waiting) = {
                let mut life = self.state.life.lock().unwrap();
                (
                    life.outcome.clone(),
                    life.waiting.drain(..).collect::<Vec<_>>(),
                )
            };
            if let Some(outcome) = outcome {
                if let Some(obs) = self.state.observer.get() {
                    obs.finished(&outcome, waiting);
                }
            }
        }
    }

    pub fn window(&self) -> usize {
        self.state.window
    }

    /// 缓冲里当前的块数（诊断用）。
    pub fn buffered(&self) -> usize {
        let trailing = usize::from(self.state.life.lock().unwrap().trailing.is_some());
        (self.tx.max_capacity() - self.tx.capacity()) + trailing
    }

    /// 还有几个等待中的 credit 回调（诊断用）。
    pub fn waiting(&self) -> usize {
        self.state.life.lock().unwrap().waiting.len()
    }

    /// 这条流是否已经收尾（宿主用它决定"要不要再补一件返回值"）。
    pub fn is_finished(&self) -> bool {
        self.state.is_finished()
    }

    pub(crate) fn has_pending_delivery(&self) -> bool {
        let life = self.state.life.lock().unwrap();
        self.tx.max_capacity() > self.tx.capacity()
            || life.trailing.is_some()
            || life.trailing_fault.is_some()
    }

    pub(crate) fn watcher(&self) -> StreamWatcher {
        StreamWatcher {
            state: self.state.clone(),
        }
    }

    pub(crate) fn weak_watcher(&self) -> WeakStreamWatcher {
        WeakStreamWatcher {
            state: Arc::downgrade(&self.state),
        }
    }

    /// 非阻塞推一块：窗口满 ⇒ `Pending`（**块没被接受**），已收尾/消费者离场 ⇒ `Gone`。
    pub fn push(&self, chunk: Value) -> PushOutcome {
        self.push_with(chunk, None)
    }

    /// 与 [`StreamSink::push`] 相同，但窗口满时**记下 `on_credit`**：
    /// 宿主会在窗口腾出位置时用这个 id 回调提供者（跨 ABI 的背压就是它）。
    pub fn push_awaiting(&self, chunk: Value, on_credit: u64) -> PushOutcome {
        self.push_with(chunk, Some(on_credit))
    }

    fn push_with(&self, chunk: Value, on_credit: Option<u64>) -> PushOutcome {
        // 登记与投递在**同一把锁**里：消费者每取走一块也在同一把锁里取走一个 id，
        // 于是"满了、但还没来得及登记"这个丢唤醒窗口在结构上不存在。
        let mut life = self.state.life.lock().unwrap();
        if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
            return PushOutcome::Gone;
        }
        match self.tx.try_send(chunk) {
            Ok(()) => PushOutcome::Sent,
            Err(mpsc::error::TrySendError::Full(_)) => {
                if let Some(id) = on_credit {
                    life.waiting.push_back(id);
                }
                PushOutcome::Pending
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                drop(life);
                self.state.gone.store(true, Ordering::SeqCst);
                PushOutcome::Gone
            }
        }
    }

    /// 异步推一块：窗口满就等（同进程的背压写法，零 ABI 成本）。
    ///
    /// `close`/`fail`/消费者离场必须能**唤醒所有**正在等窗口的 `send`；
    /// 只 await `tx.send` 会让提供者在流已经结束后永久挂起。
    ///
    /// **提交与收尾判定在同一把锁里**：`reserve` 拿到的是"窗口位置"，
    /// 但收尾可能已在等待期间发生；放行前必须复查 `outcome`。否则
    /// `select!` 同时看到"有位置"与"已收尾"时会随机选中数据分支，
    /// 让收尾之后仍有一块数据进入缓冲（消费者随后会读到 EOF 之后的数据）。
    pub async fn send(&self, chunk: Value) -> PushOutcome {
        let chunk = {
            let life = self.state.life.lock().unwrap();
            if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
                return PushOutcome::Gone;
            }
            match self.tx.try_send(chunk) {
                Ok(()) => return PushOutcome::Sent,
                Err(mpsc::error::TrySendError::Full(chunk)) => chunk,
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.state.gone.store(true, Ordering::SeqCst);
                    return PushOutcome::Gone;
                }
            }
        };
        // 先订阅再复查：既覆盖"复查后才收尾"的竞态，也让所有等待中的发送者
        // 在收尾时一起被唤醒（`watch` 是广播，不是一个许可）。
        let mut done = self.state.done.subscribe();
        if *done.borrow() {
            return PushOutcome::Gone;
        }
        tokio::select! {
            reserved = self.tx.reserve() => match reserved {
                Ok(permit) => {
                    // 关键复查：`reserve` 就绪不等于这条流还活着。与 `finish`
                    // 共用 `life` 锁，于是"收尾先发生 ⇒ 这块永远不提交"与
                    // "这块先提交 ⇒ 收尾的 buffer 语义照常"之间只有一个顺序。
                    let life = self.state.life.lock().unwrap();
                    if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
                        drop(permit);
                        return PushOutcome::Gone;
                    }
                    permit.send(chunk);
                    PushOutcome::Sent
                }
                Err(_) => {
                    self.state.gone.store(true, Ordering::SeqCst);
                    PushOutcome::Gone
                }
            },
            _ = done.changed() => PushOutcome::Gone,
        }
    }

    /// 正常收尾：消费者读完缓冲之后拿到 `Ok(None)`。
    pub fn close(&self) -> PushOutcome {
        if self.state.finish(StreamOutcome::Closed, None, None) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    /// 原子补上最后一件值并正常收尾（用于 `ctx_fulfill` / 同步返回值的流路径）。
    ///
    /// 若通道缓冲此刻已满，最后一件值保存在流终态的单一 `trailing` 槽位中，
    /// 由消费者读完通道缓冲后紧接着读出，再收到 `Ok(None)`——绝不因窗口满而静默丢件；
    /// 流同时立即进入 `Closed`，不会绕过背压上限。
    pub fn close_with(&self, chunk: Value) -> PushOutcome {
        let (waiting, guard) = {
            let mut life = self.state.life.lock().unwrap();
            if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
                return PushOutcome::Gone;
            }
            match self.tx.try_send(chunk) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(chunk)) => {
                    life.trailing = Some(chunk);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    drop(life);
                    self.state.gone.store(true, Ordering::SeqCst);
                    return PushOutcome::Gone;
                }
            }
            life.outcome = Some(StreamOutcome::Closed);
            (
                life.waiting.drain(..).collect::<Vec<_>>(),
                life.in_flight_guard.take(),
            )
        };
        if let Some(observer) = self.state.observer.get() {
            observer.finished(&StreamOutcome::Closed, waiting);
        }
        self.state.done.send_replace(true);
        drop(guard);
        PushOutcome::Sent
    }

    /// 失败收尾：消费者**立刻**读到这条理由（缓冲丢弃）。
    pub fn fail(&self, reason: impl Into<String>) -> PushOutcome {
        let reason = reason.into();
        if self.state.finish(
            StreamOutcome::Failed(reason.clone()),
            Some(StreamFault::from_message(reason)),
            Some("stream_failed".into()),
        ) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    /// 失败收尾（保留具体错误类型）：消费者**立刻**在 [`AsyncStream::next`] 收到这条
    /// 错误（缓冲丢弃），并可直接通过 `err.downcast_ref::<T>()` 取回原始错误对象
    /// （例如跨 ABI 的 `ErrorPayload`）。
    ///
    /// 注意：请传入具体错误值 `E`（如 `ErrorPayload`）或直接调用 [`StreamSink::fail_error_payload`] /
    /// [`StreamSink::fail_boxed_error`]，避免传入具体类型的 `Box<E>`——否则 `Into<Error>` 会双重装箱为
    /// `Box<Box<E>>`，导致调用方 `downcast_ref::<E>()` 返回 `None`。
    ///
    /// 与 [`StreamSink::fail`] 共享同一套“收尾恰好一次”语义：流已经收尾或消费者
    /// 已离场时返回 [`PushOutcome::Gone`]。
    pub fn fail_error(&self, err: impl Into<crate::Error>) -> PushOutcome {
        self.fail_boxed_error(err.into())
    }

    /// 直接以 [`crate::Error`] 失败收尾（避免 `Box<T>` 误走 `Into<Error>` 双重装箱）。
    pub fn fail_boxed_error(&self, err: crate::Error) -> PushOutcome {
        self.state.fail_boxed_error(err)
    }

    /// 直接以 [`crate::ErrorPayload`] 失败收尾（避免 `Box<ErrorPayload>` 双重装箱丢失元数据）。
    pub fn fail_error_payload(&self, payload: crate::ErrorPayload) -> PushOutcome {
        self.fail_boxed_error(Box::new(payload))
    }

    /// 排空式失败收尾（保留具体错误类型）：不丢弃已经进入通道缓冲的数据块，
    /// 消费者顺序读完所有缓冲块后再在终态收到 `Err(err)`（保留具体错误类型可 `downcast_ref`）；
    /// 同时立即以 [`StreamOutcome::Failed`] 通知观察者并拒绝后续推送。
    ///
    /// 适用于“流式输出中途出错但前置增量/部分产物仍需交付”的场景（如 LLM 流式生成）。
    pub fn fail_after_drain(&self, err: impl Into<crate::Error>) -> PushOutcome {
        self.fail_after_drain_boxed(err.into())
    }

    /// 直接以 [`crate::Error`] 排空式失败收尾（避免 `Box<T>` 误走 `Into<Error>` 双重装箱）。
    pub fn fail_after_drain_boxed(&self, err: crate::Error) -> PushOutcome {
        let message = err.to_string();
        let code = crate::classify_error_code(err.as_ref(), "stream_failed")
            .into_owned()
            .into_boxed_str();
        if self.state.finish_after_drain(
            StreamOutcome::Failed(message),
            StreamFault::from_error(err),
            Some(code),
        ) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    /// 直接以 [`crate::ErrorPayload`] 排空式失败收尾（避免 `Box<ErrorPayload>` 双重装箱丢失元数据）。
    pub fn fail_after_drain_payload(&self, payload: crate::ErrorPayload) -> PushOutcome {
        self.fail_after_drain_boxed(Box::new(payload))
    }

    pub(crate) fn failed_code(&self) -> Option<Box<str>> {
        self.state.failed_code()
    }
}

/// 消费者侧的异步迭代器。
pub struct AsyncStream {
    rx: mpsc::Receiver<Value>,
    state: Arc<StreamState>,
    /// 提供者任务的生命周期句柄（`call_iface_stream` 派生后台任务时装配）。
    ///
    /// 丢弃流是"消费者离场"的明确信号：提供者任务不该继续跑副作用，
    /// 更不该把整棵上下文树吊住。`Drop` 里只发取消（同步、无 await）；
    /// 真正等待任务结束由 fiber 卸载路径负责。
    cancel: Option<CancelToken>,
    /// 关联的 `CallContext` 取消槽位：丢弃流时同步触发 `cancel_on_drop()`，
    /// 唤醒正在观察 `call_ctx.cancel()` 的 T1/T3 提供者。
    call_cancel: Option<Arc<crate::context::CallCancelSlot>>,
}

impl AsyncStream {
    pub(crate) fn attach_cancel(&mut self, cancel: CancelToken) {
        self.cancel = Some(cancel);
    }

    pub(crate) fn attach_call_cancel(&mut self, slot: Arc<crate::context::CallCancelSlot>) {
        self.call_cancel = Some(slot);
    }

    /// 取下一块。
    ///
    /// - `Ok(Some(chunk))`：一块数据（顺带归还一个窗口位置）；
    /// - `Ok(None)`：流正常结束（已缓冲的块都已交付）；
    /// - `Err(...)`：流失败（提供者 `fail`、提供者被卸载、宿主收回、取消）。
    pub async fn next(&mut self) -> Result<Option<Value>> {
        let mut done = self.state.done.subscribe();
        loop {
            // ①～③ 必须在**同一把 life 锁**里完成：`fail`/`close` 也要拿它。
            // 否则会出现"检查完 fault ⇒ fail 插进来 ⇒ try_recv 仍把旧缓冲交付"
            // 的窗口，或"看到 EOF ⇒ 发送者提交一块"的倒序。
            enum Step {
                Data(Value),
                Trailing(Value),
                End,
                Fault(crate::Error),
                Wait,
            }
            let step = {
                let mut life = self.state.life.lock().unwrap();
                if let Some(fault) = life.fault.as_mut() {
                    Step::Fault(fault.take())
                } else {
                    match self.rx.try_recv() {
                        Ok(chunk) => Step::Data(chunk),
                        Err(mpsc::error::TryRecvError::Disconnected) => {
                            if let Some(last) = life.trailing.take() {
                                Step::Trailing(last)
                            } else {
                                Step::End
                            }
                        }
                        Err(mpsc::error::TryRecvError::Empty) => {
                            if let Some(last) = life.trailing.take() {
                                Step::Trailing(last)
                            } else if life.outcome.is_some() {
                                Step::End
                            } else {
                                Step::Wait
                            }
                        }
                    }
                }
            };
            match step {
                Step::Data(chunk) => {
                    self.credit();
                    return Ok(Some(chunk));
                }
                Step::Trailing(chunk) => return Ok(Some(chunk)),
                Step::End => return self.end(),
                Step::Fault(fault) => return Err(fault),
                Step::Wait => {}
            }
            // ④ 等新块或收尾通知（`watch` 保存收尾值，所以不会丢唤醒）。
            tokio::select! {
                received = self.rx.recv() => match received {
                    Some(chunk) => {
                        // `select!` 可能同时看到"有块"与"已失败"。交付前再复查
                        // 一次 fault；`close` 仍按契约交付收尾前的缓冲。
                        if let Some(fault) = self.state.take_fault() {
                            return Err(fault);
                        }
                        self.credit();
                        return Ok(Some(chunk));
                    }
                    None => {
                        if let Some(fault) = self.state.take_fault() {
                            return Err(fault);
                        }
                        if let Some(last) = self.state.life.lock().unwrap().trailing.take() {
                            return Ok(Some(last));
                        }
                        return self.end();
                    }
                },
                _ = done.changed() => continue,
            }
        }
    }

    fn end(&self) -> Result<Option<Value>> {
        // 防御性收口：即使绕过 `StreamSink::drop` 进入隐式 Disconnected EOF，
        // 也确保按正常 `Closed` 终态结算并释放 `in_flight_guard`。
        self.state.finish(StreamOutcome::Closed, None, None);
        match self.state.take_end_fault() {
            Some(fault) => Err(fault),
            None => Ok(None),
        }
    }

    /// 归还一个窗口位置：唤醒一个等待中的推送者（没人在等就什么也不做）。
    fn credit(&self) {
        let id = { self.state.life.lock().unwrap().waiting.pop_front() };
        let Some(id) = id else { return };
        let window = self.state.window - self.rx.len();
        if let Some(observer) = self.state.observer.get() {
            observer.credit_available(id, window);
        }
    }
}

impl Drop for AsyncStream {
    /// 消费者离场：提供者的下一次推送拿到 `Gone`，等待中的 credit 回调交给
    /// observer 去驳回（否则插件会一直等一个永远不来的额度）。
    fn drop(&mut self) {
        // 先登记"消费者离场"：只有流尚未正常收尾（close/fail）且本次确实由 Drop 转为 Abandoned 时，
        // 才取消提供者任务与 CallContext 槽位；正常 close() + EOF 后的 Drop 不得取消提供者的异步收尾。
        self.state.gone.store(true, Ordering::SeqCst);
        let err = StreamError::new(StreamErrorKind::Cancelled, "消费者已经不再读这条流");
        let code = err.code().into();
        let abandoned = self.state.finish(
            StreamOutcome::Abandoned,
            Some(StreamFault::from_error(Box::new(err))),
            Some(code),
        );
        if abandoned {
            if let Some(slot) = self.call_cancel.take() {
                slot.cancel_on_drop();
            }
            if let Some(cancel) = self.cancel.take() {
                cancel.cancel();
            }
        }
    }
}
