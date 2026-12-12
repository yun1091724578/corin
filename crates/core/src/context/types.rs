use super::deadline::Deadline;
use crate::dyn_value::{BoxFuture, Config, Result};
use crate::fiber::Fiber;
use crate::scope::Scope;
use crate::store::{RealmId, Store};
use crate::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

/// 作用域上下文的共享句柄（[`Arc<Context>`]）。
pub type Ctx = Arc<Context>;

pub(super) fn merge_layer(acc: &mut Option<Config>, layer: Config) {
    if layer.is_null() {
        return;
    }
    if let Config::Object(head) = &layer {
        if let Some(Config::Object(base)) = acc {
            for (key, value) in head {
                base.insert(key.clone(), value.clone());
            }
            return;
        }
    }
    *acc = Some(layer);
}

/// 宿主/内核绑定的调用方身份（来自调用点 `Context` 所属的 `Fiber`，不依赖 `TraceSink` 或线程局部态）。
///
/// - 派生 `isolate` / `intercept` / `filter` 上下文继承所属 `Fiber` 的同一身份；
/// - 插件自行创建的子 fiber 拥有独立的 `fiber_uid` / `plugin`，**不会**继承父行的 `row_label`；
/// - 已处置上下文（`UID_DISPOSED`）的 `is_root` 恒为 `false`（fail-closed）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallerIdentity {
    /// 调用点 fiber 的唯一标识（`UID_ROOT` 表示宿主根上下文，`UID_DISPOSED` 表示已处置）。
    pub fiber_uid: u64,
    /// 绑定到该 fiber 的插件名（根上下文为 `"root"`）。
    pub plugin: String,
    /// 若该 fiber 由宿主装载器挂载，则为不可变配置行标（否则为 `None`）。
    pub row_label: Option<String>,
    /// 是否为存活的宿主根上下文。
    pub is_root: bool,
}

impl std::fmt::Display for CallerIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(label) = &self.row_label {
            write!(f, "row={label} ({}#{})", self.plugin, self.fiber_uid)
        } else {
            write!(f, "{}#{}", self.plugin, self.fiber_uid)
        }
    }
}

/// 宿主管理的 `call_iface` / `call_iface_stream` 调用被方法白名单策略拒绝。
///
/// 拒绝发生在服务解析、接口检查与提供者执行之前，因此提供者代码必然未执行。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MethodUnauthorized {
    pub caller: CallerIdentity,
    pub service: String,
    pub method: String,
    pub reason: String,
}

impl std::fmt::Display for MethodUnauthorized {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "调用被宿主方法白名单拒绝（caller={}, target={}.{}）: {}",
            self.caller, self.service, self.method, self.reason
        )
    }
}

impl std::error::Error for MethodUnauthorized {}

/// 单次受管服务调用的正交控制面选项（取消令牌、超时/截止时间、关联标识）。
#[derive(Clone, Debug, Default)]
pub struct CallOptions {
    inherited: Option<Deadline>,
    pub(super) cancel: Option<crate::CancelToken>,
    pub(super) timeout: Option<std::time::Duration>,
    pub(super) correlation_id: Option<Arc<str>>,
}

impl CallOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_cancel(mut self, cancel: crate::CancelToken) -> Self {
        self.cancel = Some(cancel);
        self
    }

    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {
        self.timeout = Some(std::time::Duration::from_millis(deadline_ms));
        self
    }

    pub fn with_correlation_id(mut self, correlation_id: impl Into<Arc<str>>) -> Self {
        self.correlation_id = Some(correlation_id.into());
        self
    }

    pub fn cancel(&self) -> Option<&crate::CancelToken> {
        self.cancel.as_ref()
    }

    pub fn timeout(&self) -> Option<std::time::Duration> {
        match (self.inherited, self.timeout) {
            (Some(parent), Some(limit)) => Some(parent.remaining().min(limit)),
            (Some(parent), None) => Some(parent.remaining()),
            (None, own) => own,
        }
    }

    pub fn deadline_ms(&self) -> Option<u64> {
        self.timeout()
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }
}

pub(crate) struct CallCancelSlot {
    pub(super) dropped: AtomicBool,
    pub(super) explicit: Option<crate::CancelToken>,
    pub(super) callee_gen: Option<crate::CancelToken>,
    pub(super) caller_token: std::sync::OnceLock<crate::CancelToken>,
    pub(super) full_token: std::sync::OnceLock<crate::CancelToken>,
}

impl CallCancelSlot {
    pub(crate) fn new(
        explicit: Option<crate::CancelToken>,
        callee_gen: Option<crate::CancelToken>,
    ) -> Self {
        Self {
            dropped: AtomicBool::new(false),
            explicit,
            callee_gen,
            caller_token: std::sync::OnceLock::new(),
            full_token: std::sync::OnceLock::new(),
        }
    }

    pub(crate) fn has_caller_cancel_source(&self) -> bool {
        self.explicit.is_some()
    }

    pub(crate) fn cancel_on_drop(&self) {
        self.dropped.store(true, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        if let Some(token) = self.caller_token.get() {
            token.cancel();
        }
        if let Some(token) = self.full_token.get() {
            token.cancel();
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        if self.dropped.load(Ordering::SeqCst) {
            return true;
        }
        if let Some(token) = self.full_token.get() {
            if token.is_cancelled() {
                return true;
            }
        }
        if let Some(token) = self.caller_token.get() {
            if token.is_cancelled() {
                return true;
            }
        }
        self.explicit
            .as_ref()
            .is_some_and(crate::CancelToken::is_cancelled)
            || self
                .callee_gen
                .as_ref()
                .is_some_and(crate::CancelToken::is_cancelled)
    }

    pub(crate) fn caller_token(&self) -> &crate::CancelToken {
        let token = self.caller_token.get_or_init(|| {
            if self.dropped.load(Ordering::SeqCst) {
                return crate::CancelToken::already_cancelled();
            }
            let combined = match &self.explicit {
                None => crate::CancelToken::new(),
                Some(explicit) => explicit.child(),
            };
            if self.dropped.load(Ordering::SeqCst) {
                combined.cancel();
            }
            combined
        });
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.dropped.load(Ordering::SeqCst) {
            token.cancel();
        }
        token
    }

    pub(crate) fn full_token(&self) -> &crate::CancelToken {
        let token = self.full_token.get_or_init(|| {
            if self.dropped.load(Ordering::SeqCst) {
                return crate::CancelToken::already_cancelled();
            }
            let parents = [self.explicit.as_ref(), self.callee_gen.as_ref()];
            let mut active = parents.into_iter().flatten();
            let combined = match active.next() {
                None => crate::CancelToken::new(),
                Some(first) => crate::CancelToken::link_all(std::iter::once(first).chain(active)),
            };
            if self.dropped.load(Ordering::SeqCst) {
                combined.cancel();
            }
            combined
        });
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.dropped.load(Ordering::SeqCst) {
            token.cancel();
        }
        token
    }
}

#[derive(Clone)]
pub struct CallContext {
    pub(super) caller_meta: Option<Config>,
    pub(super) caller: CallerIdentity,
    pub(super) correlation_id: Option<Arc<str>>,
    pub(super) deadline: Option<Deadline>,
    pub(super) call_id: u64,
    pub(super) parent_call_id: u64,
    pub(super) cancel_slot: Arc<CallCancelSlot>,
    pub(super) variant_sha256: Arc<std::sync::OnceLock<Arc<str>>>,
}

impl CallContext {
    pub fn detached(caller_meta: Option<Config>) -> Self {
        Self {
            caller_meta,
            caller: CallerIdentity {
                fiber_uid: crate::fiber::UID_ROOT,
                plugin: "root".to_string(),
                row_label: None,
                is_root: true,
            },
            correlation_id: None,
            deadline: None,
            call_id: 0,
            parent_call_id: 0,
            cancel_slot: Arc::new(CallCancelSlot::new(None, None)),
            variant_sha256: Arc::new(std::sync::OnceLock::new()),
        }
    }

    pub fn with_cancel(mut self, cancel: crate::CancelToken) -> Self {
        self.cancel_slot = Arc::new(CallCancelSlot::new(Some(cancel), None));
        self
    }

    pub fn with_caller(mut self, caller: CallerIdentity) -> Self {
        self.caller = caller;
        self
    }

    pub fn with_correlation_id(mut self, correlation_id: impl Into<Arc<str>>) -> Self {
        self.correlation_id = Some(correlation_id.into());
        self
    }

    pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {
        self.deadline = Some(Deadline::new(std::time::Duration::from_millis(deadline_ms)));
        self
    }

    pub fn with_span_ids(mut self, call_id: u64, parent_call_id: u64) -> Self {
        self.call_id = call_id;
        self.parent_call_id = parent_call_id;
        self
    }

    pub fn caller_meta(&self) -> Option<&Config> {
        self.caller_meta.as_ref()
    }

    pub fn into_caller_meta(self) -> Option<Config> {
        self.caller_meta
    }

    pub fn caller(&self) -> &CallerIdentity {
        &self.caller
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }

    pub fn call_id(&self) -> u64 {
        self.call_id
    }

    pub fn parent_call_id(&self) -> u64 {
        self.parent_call_id
    }

    pub fn correlation_id_arc(&self) -> Option<Arc<str>> {
        self.correlation_id.clone()
    }

    pub fn deadline_ms(&self) -> Option<u64> {
        self.deadline.map(Deadline::milliseconds)
    }

    /// Derive a child call with the same cancellation lineage and an upper bound
    /// on its lifetime. A local timeout can shorten the inherited budget.
    pub fn child_options(&self) -> CallOptions {
        CallOptions {
            cancel: Some(self.cancel().child()),
            inherited: self.deadline,
            correlation_id: self.correlation_id.clone(),
            timeout: None,
        }
    }

    pub fn cancel(&self) -> &crate::CancelToken {
        self.cancel_slot.full_token()
    }

    pub fn caller_cancel(&self) -> &crate::CancelToken {
        self.cancel_slot.caller_token()
    }

    pub fn has_caller_cancel_source(&self) -> bool {
        self.cancel_slot.has_caller_cancel_source()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel_slot.is_cancelled()
    }

    pub fn record_variant_sha256(&self, sha: impl Into<Arc<str>>) {
        let _ = self.variant_sha256.set(sha.into());
    }

    pub fn variant_sha256(&self) -> Option<Arc<str>> {
        self.variant_sha256.get().cloned()
    }
}

impl std::fmt::Debug for CallContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallContext")
            .field("caller", &self.caller)
            .field("correlation_id", &self.correlation_id)
            .field("has_caller_meta", &self.caller_meta.is_some())
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

pub(super) struct CancellableCallFuture {
    pub(super) slot: Arc<CallCancelSlot>,
    pub(super) completed: bool,
    pub(super) inner: BoxFuture<Result<Config>>,
}

impl std::future::Future for CancellableCallFuture {
    type Output = Result<Config>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match self.inner.as_mut().poll(cx) {
            std::task::Poll::Ready(out) => {
                self.completed = true;
                std::task::Poll::Ready(out)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl Drop for CancellableCallFuture {
    fn drop(&mut self) {
        if !self.completed {
            self.slot.cancel_on_drop();
        }
    }
}

pub(super) fn pre_dispatch_cancel_error(service: &str, method: &str) -> crate::Error {
    Box::new(
        crate::ErrorPayload::new(format!("调用 {service}.{method} 在执行前已取消"))
            .with_code("host_cancel")
            .with_category("cancel")
            .with_certainty("not_executed"),
    )
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResolvedConfig {
    pub plugin: Config,
    pub services: std::collections::BTreeMap<String, Config>,
}

pub struct Context {
    pub store: Arc<Store>,
    pub parent: Option<Ctx>,
    pub(super) fiber: Mutex<Option<Weak<Fiber>>>,
    pub isolate: Arc<Scope<Box<str>, RealmId>>,
    pub intercept: Arc<Scope<Box<str>, Config>>,
    pub(super) declare: Arc<Scope<Box<str>, Config>>,
    pub(super) hook_scope: Option<Arc<crate::ScopeAnchor>>,
    pub(super) correlation_id: Option<Arc<str>>,
    pub base_url: Option<String>,
    pub(super) root_keepalive: Mutex<Option<RootKeepalive>>,
}

pub(super) struct RootKeepalive {
    pub(super) _fiber: Arc<Fiber>,
    pub(super) store: Arc<Store>,
}

impl Drop for RootKeepalive {
    fn drop(&mut self) {
        self.store.abort_on_root_drop(&self._fiber);
    }
}

pub(super) struct CallProgress {
    pub(super) entered_interceptors: std::sync::atomic::AtomicUsize,
    phase: std::sync::atomic::AtomicU8,
}

impl CallProgress {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            entered_interceptors: std::sync::atomic::AtomicUsize::new(0),
            phase: std::sync::atomic::AtomicU8::new(Self::PENDING),
        })
    }

    pub(super) fn entered_interceptors(&self) -> usize {
        self.entered_interceptors
            .load(std::sync::atomic::Ordering::Acquire)
    }

    const PENDING: u8 = 0;
    const ENTERED: u8 = 1;
    const CLOSED: u8 = 2;

    pub(super) fn try_enter(&self) -> bool {
        use std::sync::atomic::Ordering::*;
        self.phase
            .compare_exchange(Self::PENDING, Self::ENTERED, AcqRel, Acquire)
            .is_ok()
    }

    /// Linearize the timer against dispatch. Only the winner may claim no execution.
    pub(super) fn close_admission(&self) -> bool {
        use std::sync::atomic::Ordering::*;
        self.phase
            .compare_exchange(Self::PENDING, Self::CLOSED, AcqRel, Acquire)
            == Err(Self::ENTERED)
    }

    pub(super) fn entered_provider(&self) -> bool {
        self.phase.load(std::sync::atomic::Ordering::Acquire) == Self::ENTERED
    }
}

pub(super) fn stream_panic_payload(message: impl Into<String>) -> crate::ErrorPayload {
    crate::ErrorPayload::new(message)
        .with_code("host_panic")
        .with_category("internal")
        .with_certainty("unknown")
        .with_retry("never")
}

pub(crate) struct InFlightCallGuard(Option<Arc<Fiber>>);

impl InFlightCallGuard {
    pub(super) fn new(fiber: Option<Arc<Fiber>>) -> Self {
        if let Some(f) = &fiber {
            f.begin_in_flight_call();
        }
        Self(fiber)
    }
}

impl Drop for InFlightCallGuard {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f.end_in_flight_call();
        }
    }
}

pub(super) struct PreparedIfaceCall {
    pub(super) blocking: Option<crate::blocking::BlockingGroup>,
    pub(super) started: std::time::Instant,
    pub(super) traced: bool,
    pub(super) has_interceptors: bool,
    pub(super) correlation_id: Option<Arc<str>>,
    pub(super) deadline: Option<Deadline>,
    pub(super) caller_uid: u64,
    pub(super) callee_uid: u64,
    pub(super) callee_plugin: String,
    pub(super) call_id: u64,
    pub(super) parent_call_id: u64,
    pub(super) iface: Arc<dyn crate::ExternService>,
    pub(super) cancel_slot: Arc<CallCancelSlot>,
    pub(super) call_variant_slot: Arc<std::sync::OnceLock<Arc<str>>>,
    pub(super) call_ctx: CallContext,
    pub(super) invocation: Option<crate::CallInvocation>,
    pub(super) in_flight_guard: InFlightCallGuard,
}

impl PreparedIfaceCall {
    pub(super) fn active_span_id(&self) -> u64 {
        if (self.traced || self.has_interceptors) && self.iface.trace_native_calls() {
            self.call_id
        } else {
            0
        }
    }
}
