//! 逐跳调用归因、Call Span 树与多会话 `correlation_id` 传播（ADR 0009 / ADR 0014）。
//!
//! 仅记录经由受管调用管线（`call_iface` / `call_iface_stream` / `<Trait>Client`）的调用；
//! T3 变体调用通过 `variant_sha256` 将每次执行精确归因到二进制变体。

#![allow(clippy::missing_const_for_thread_local)]

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{BoxFuture, Result};

/// 一次受管调用的结算结果（成功或携带机器可读错误码的失败）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// 调用正常完成。
    Ok,
    /// 调用失败，携带经 [`crate::classify_error_code`] 提取的错误码。
    Err(Box<str>),
}

/// 一条逐跳调用追踪记录，由宿主 [`TraceSink`] 接收。
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct TraceRecord {
    pub ts_ms: u64,
    pub name: Box<str>,
    pub call_id: u64,
    pub parent_call_id: u64,
    pub caller_uid: u64,
    pub callee_uid: u64,
    pub callee_plugin: Box<str>,
    pub correlation_id: Option<Arc<str>>,
    pub variant_sha256: Option<Arc<str>>,
    pub elapsed: Duration,
    pub outcome: Outcome,
}

impl TraceRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ts_ms: u64,
        name: impl Into<Box<str>>,
        call_id: u64,
        parent_call_id: u64,
        caller_uid: u64,
        callee_uid: u64,
        callee_plugin: impl Into<Box<str>>,
        correlation_id: Option<Arc<str>>,
        elapsed: Duration,
        outcome: Outcome,
    ) -> Self {
        Self {
            ts_ms,
            name: name.into(),
            call_id,
            parent_call_id,
            caller_uid,
            callee_uid,
            callee_plugin: callee_plugin.into(),
            correlation_id,
            variant_sha256: None,
            elapsed,
            outcome,
        }
    }

    pub fn with_variant_sha256(mut self, variant_sha256: Option<Arc<str>>) -> Self {
        self.variant_sha256 = variant_sha256;
        self
    }
}

/// 宿主安装的调用追踪接收器（通过 [`crate::App::set_trace_sink`] 注册）。
pub trait TraceSink: Send + Sync {
    /// 记录一条已结算的受管调用。
    fn record(&self, record: TraceRecord);
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

thread_local! {
    static CALLER_UID: Cell<u64> = const { Cell::new(0) };
    static CORRELATION_ID: RefCell<Option<Arc<str>>> = const { RefCell::new(None) };
    static CURRENT_SPAN_ID: Cell<u64> = const { Cell::new(0) };
}

/// 返回当前线程局部作用域中正在执行的 Call Span ID（无活跃 span 时为 `0`）。
pub fn current_call_id() -> u64 {
    CURRENT_SPAN_ID.with(Cell::get)
}

/// 同步 RAII Span 守卫（`!Send`，禁止跨越 `.await` 持有；异步路径请使用 [`scope_call_span`]）。
pub struct CallSpanGuard {
    previous: u64,
    _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for CallSpanGuard {
    fn drop(&mut self) {
        let prev = self.previous;
        let _ = CURRENT_SPAN_ID.try_with(|cell| cell.set(prev));
    }
}

pub fn enter_call_span(call_id: u64) -> CallSpanGuard {
    let previous = CURRENT_SPAN_ID.with(|cell| cell.replace(call_id));
    CallSpanGuard {
        previous,
        _not_send: std::marker::PhantomData,
    }
}

pub struct ScopedCallSpan<F> {
    call_id: u64,
    inner: F,
}

impl<F: Future + Unpin> Future for ScopedCallSpan<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = (this.call_id != 0).then(|| enter_call_span(this.call_id));
        Pin::new(&mut this.inner).poll(cx)
    }
}

pub fn scope_call_span<F: Future>(call_id: u64, future: F) -> ScopedCallSpan<Pin<Box<F>>> {
    ScopedCallSpan {
        call_id,
        inner: Box::pin(future),
    }
}

pub fn current_caller_uid() -> u64 {
    CALLER_UID.with(Cell::get)
}

pub fn current_correlation_id() -> Option<Arc<str>> {
    CORRELATION_ID.with(|cell| cell.borrow().clone())
}

pub struct CorrelationGuard {
    previous: Option<Arc<str>>,
    _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for CorrelationGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        let _ = CORRELATION_ID.try_with(|cell| {
            *cell.borrow_mut() = previous;
        });
    }
}

pub fn enter_correlation(id: Option<Arc<str>>) -> CorrelationGuard {
    let previous = CORRELATION_ID.with(|cell| std::mem::replace(&mut *cell.borrow_mut(), id));
    CorrelationGuard {
        previous,
        _not_send: std::marker::PhantomData,
    }
}

pub struct ScopedCorrelation<F> {
    id: Arc<str>,
    inner: F,
}

impl<F: Future + Unpin> Future for ScopedCorrelation<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = enter_correlation(Some(this.id.clone()));
        Pin::new(&mut this.inner).poll(cx)
    }
}

pub fn scope_correlation<F: Future>(
    id: impl Into<Arc<str>>,
    future: F,
) -> ScopedCorrelation<Pin<Box<F>>> {
    ScopedCorrelation {
        id: id.into(),
        inner: Box::pin(future),
    }
}

pub struct ScopedCaller<F> {
    uid: u64,
    correlation_id: Option<Arc<str>>,
    call_span_id: u64,
    inner: F,
}

impl<F> ScopedCaller<F> {
    pub fn new(uid: u64, correlation_id: Option<Arc<str>>, inner: F) -> Self {
        Self {
            uid,
            correlation_id,
            call_span_id: 0,
            inner,
        }
    }

    pub(crate) fn with_call_span(mut self, call_id: u64) -> Self {
        self.call_span_id = call_id;
        self
    }
}

pub(crate) struct RestoreCaller(u64, std::marker::PhantomData<std::rc::Rc<()>>);

impl Drop for RestoreCaller {
    fn drop(&mut self) {
        let prev = self.0;
        let _ = CALLER_UID.try_with(|cell| cell.set(prev));
    }
}

pub(crate) fn enter_caller_uid(uid: u64) -> RestoreCaller {
    let prev = CALLER_UID.with(|cell| cell.replace(uid));
    RestoreCaller(prev, std::marker::PhantomData)
}

impl<F: Future + Unpin> Future for ScopedCaller<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let previous = CALLER_UID.with(|cell| cell.replace(this.uid));
        let _restore = RestoreCaller(previous, std::marker::PhantomData);
        let _corr = this
            .correlation_id
            .as_ref()
            .map(|id| enter_correlation(Some(id.clone())));
        let _span = (this.call_span_id != 0).then(|| enter_call_span(this.call_span_id));
        Pin::new(&mut this.inner).poll(cx)
    }
}

pub(crate) fn scope_caller_with_span<T: 'static>(
    future: BoxFuture<Result<T>>,
    caller_uid: u64,
    correlation_id: Option<Arc<str>>,
    call_span_id: u64,
) -> BoxFuture<Result<T>> {
    Box::pin(ScopedCaller::new(caller_uid, correlation_id, future).with_call_span(call_span_id))
}

pub(crate) fn failed(
    name: String,
    parent_call_id: u64,
    caller_uid: u64,
    correlation_id: Option<Arc<str>>,
    service: &str,
    code: &str,
    started: std::time::Instant,
) -> TraceRecord {
    TraceRecord {
        ts_ms: now_ms(),
        name: name.into_boxed_str(),
        call_id: 0,
        parent_call_id,
        caller_uid,
        callee_uid: 0,
        callee_plugin: service.to_string().into_boxed_str(),
        correlation_id,
        variant_sha256: None,
        elapsed: started.elapsed(),
        outcome: Outcome::Err(code.into()),
    }
}

#[cfg(test)]
#[path = "trace_tests.rs"]
mod tests;
