use crate::dyn_value::{BoxFuture, Config, Disposable, Dyn, Result};
use crate::event::{Args, Filter, Mode, Ret};
use crate::fiber::{Fiber, FiberState};
use crate::scope::Scope;
use crate::store::{Inject, Level, RealmId, ResolveError, Store};
use crate::Plugin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

pub type Ctx = Arc<Context>;

fn merge_layer(acc: &mut Option<Config>, layer: Config) {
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallerIdentity {
    pub fiber_uid: u64,
    pub plugin: String,
    pub row_label: Option<String>,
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

#[derive(Clone, Debug, Default)]
pub struct CallOptions {
    cancel: Option<crate::CancelToken>,
    timeout: Option<std::time::Duration>,
    correlation_id: Option<Arc<str>>,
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
        self.timeout
    }

    pub fn deadline_ms(&self) -> Option<u64> {
        self.timeout
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }
}

pub(crate) struct CallCancelSlot {
    dropped: AtomicBool,
    explicit: Option<crate::CancelToken>,
    callee_gen: Option<crate::CancelToken>,
    caller_token: std::sync::OnceLock<crate::CancelToken>,
    full_token: std::sync::OnceLock<crate::CancelToken>,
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
    caller_meta: Option<Config>,
    caller: CallerIdentity,
    correlation_id: Option<Arc<str>>,
    deadline_ms: Option<u64>,
    call_id: u64,
    parent_call_id: u64,
    cancel_slot: Arc<CallCancelSlot>,
    variant_sha256: Arc<std::sync::OnceLock<Arc<str>>>,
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
            deadline_ms: None,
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
        self.deadline_ms = Some(deadline_ms);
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
        self.deadline_ms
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

struct CancellableCallFuture {
    slot: Arc<CallCancelSlot>,
    completed: bool,
    inner: BoxFuture<Result<Config>>,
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

fn pre_dispatch_cancel_error(service: &str, method: &str) -> crate::Error {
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
    fiber: Mutex<Option<Weak<Fiber>>>,
    pub isolate: Arc<Scope<Box<str>, RealmId>>,
    pub intercept: Arc<Scope<Box<str>, Config>>,
    declare: Arc<Scope<Box<str>, Config>>,
    hook_scope: Option<Arc<crate::ScopeAnchor>>,
    correlation_id: Option<Arc<str>>,
    pub base_url: Option<String>,
    root_keepalive: Mutex<Option<RootKeepalive>>,
}

struct RootKeepalive {
    _fiber: Arc<Fiber>,
    store: Arc<Store>,
}

impl Drop for RootKeepalive {
    fn drop(&mut self) {
        self.store.abort_on_root_drop(&self._fiber);
    }
}

struct CallProgress {
    entered_interceptors: std::sync::atomic::AtomicUsize,
    entered_provider: std::sync::atomic::AtomicBool,
}

impl CallProgress {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered_interceptors: std::sync::atomic::AtomicUsize::new(0),
            entered_provider: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn entered_interceptors(&self) -> usize {
        self.entered_interceptors
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn mark_provider_entered(&self) {
        self.entered_provider
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn entered_provider(&self) -> bool {
        self.entered_provider
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

fn stream_panic_payload(message: impl Into<String>) -> crate::ErrorPayload {
    crate::ErrorPayload::new(message)
        .with_code("host_panic")
        .with_category("internal")
        .with_certainty("unknown")
        .with_retry("never")
}

pub(crate) struct InFlightCallGuard(Option<Arc<Fiber>>);

impl InFlightCallGuard {
    fn new(fiber: Option<Arc<Fiber>>) -> Self {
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

struct PreparedIfaceCall {
    started: std::time::Instant,
    traced: bool,
    has_interceptors: bool,
    correlation_id: Option<Arc<str>>,
    timeout: Option<std::time::Duration>,
    caller_uid: u64,
    callee_uid: u64,
    callee_plugin: String,
    call_id: u64,
    parent_call_id: u64,
    iface: Arc<dyn crate::ExternService>,
    cancel_slot: Arc<CallCancelSlot>,
    call_variant_slot: Arc<std::sync::OnceLock<Arc<str>>>,
    call_ctx: CallContext,
    invocation: Option<crate::CallInvocation>,
    in_flight_guard: InFlightCallGuard,
}

impl PreparedIfaceCall {
    fn active_span_id(&self) -> u64 {
        if (self.traced || self.has_interceptors) && self.iface.trace_native_calls() {
            self.call_id
        } else {
            0
        }
    }
}

impl Context {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn assemble(
        store: Arc<Store>,
        parent: Option<Ctx>,
        isolate: Arc<Scope<Box<str>, RealmId>>,
        intercept: Arc<Scope<Box<str>, Config>>,
        declare: Arc<Scope<Box<str>, Config>>,
        hook_scope: Option<Arc<crate::ScopeAnchor>>,
        correlation_id: Option<Arc<str>>,
        fiber: Option<Weak<Fiber>>,
        base_url: Option<String>,
    ) -> Ctx {
        Arc::new(Context {
            store,
            parent,
            fiber: Mutex::new(fiber),
            isolate,
            intercept,
            declare,
            hook_scope,
            correlation_id,
            base_url,
            root_keepalive: Mutex::new(None),
        })
    }

    pub(crate) fn new_root(store: Arc<Store>) -> Ctx {
        Self::assemble(
            store,
            None,
            Scope::root(),
            Scope::root(),
            Scope::root(),
            None,
            None,
            None,
            None,
        )
    }

    pub(crate) fn declarations(&self) -> Arc<Scope<Box<str>, Config>> {
        self.declare.clone()
    }

    pub(crate) fn attach_fiber(&self, fiber: &Arc<Fiber>) {
        *self.fiber.lock().unwrap() = Some(Arc::downgrade(fiber));
    }

    pub(crate) fn attach_root_fiber(&self, fiber: &Arc<Fiber>) {
        *self.root_keepalive.lock().unwrap() = Some(RootKeepalive {
            _fiber: fiber.clone(),
            store: self.store.clone(),
        });
    }

    pub(crate) fn detach_root_for_hook(self: &Ctx) -> (Ctx, Weak<Context>) {
        let mut cursor = self.clone();
        while let Some(parent) = cursor.parent.clone() {
            cursor = parent;
        }
        let fiber = self.fiber.lock().unwrap().clone();
        let detached = Self::assemble(
            self.store.clone(),
            None,
            self.isolate.clone(),
            self.intercept.clone(),
            self.declare.clone(),
            self.hook_scope.clone(),
            self.correlation_id.clone(),
            fiber,
            self.base_url.clone(),
        );
        (detached, Arc::downgrade(&cursor))
    }

    pub(crate) fn detach_root_keepalive(self: &Ctx) -> Ctx {
        let mut chain: Vec<Ctx> = Vec::new();
        let mut cursor = self.clone();
        loop {
            let next = cursor.parent.clone();
            chain.push(cursor);
            match next {
                Some(parent) => cursor = parent,
                None => break,
            }
        }
        let root_has_keepalive = chain
            .last()
            .is_some_and(|root| root.root_keepalive.lock().unwrap().is_some());
        if !root_has_keepalive {
            return self.clone();
        }
        let mut rebuilt_parent: Option<Ctx> = None;
        for node in chain.into_iter().rev() {
            let fiber = node.fiber.lock().unwrap().clone();
            rebuilt_parent = Some(Self::assemble(
                node.store.clone(),
                rebuilt_parent,
                node.isolate.clone(),
                node.intercept.clone(),
                node.declare.clone(),
                node.hook_scope.clone(),
                node.correlation_id.clone(),
                fiber,
                node.base_url.clone(),
            ));
        }
        rebuilt_parent.expect("chain is non-empty")
    }

    pub fn fiber(&self) -> Arc<Fiber> {
        self.fiber_opt()
            .expect("context has no fiber（没有绑定过，或它的 fiber 已经走了）")
    }

    pub fn fiber_opt(&self) -> Option<Arc<Fiber>> {
        self.fiber.lock().unwrap().as_ref().and_then(Weak::upgrade)
    }

    pub(crate) fn has_attached_fiber(&self) -> bool {
        self.fiber.lock().unwrap().is_some()
    }

    pub fn downgrade(self: &Ctx) -> std::sync::Weak<Context> {
        Arc::downgrade(self)
    }

    pub(crate) fn fiber_weak(&self) -> Option<Weak<Fiber>> {
        self.fiber.lock().unwrap().clone()
    }

    pub fn filter(self: &Ctx, predicate: crate::hook_scope::ScopePredicate) -> Ctx {
        let anchor = crate::ScopeAnchor::new(self.fiber_weak(), predicate);
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            self.isolate.clone(),
            self.intercept.clone(),
            self.declare.clone(),
            Some(anchor),
            self.correlation_id.clone(),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn filter_subtree(self: &Ctx) -> Ctx {
        let slot: Arc<Mutex<Option<Weak<crate::ScopeAnchor>>>> = Arc::new(Mutex::new(None));
        let slot_in = slot.clone();
        let scoped = self.filter(Arc::new(move |hook_ctx: &Ctx| {
            let Some(anchor) = slot_in.lock().unwrap().as_ref().and_then(Weak::upgrade) else {
                return false;
            };
            hook_ctx
                .scope()
                .map(|hook_anchor| anchor.is_ancestor_or_self_of(&hook_anchor))
                .unwrap_or(false)
        }));
        *slot.lock().unwrap() = scoped.scope().map(|anchor| Arc::downgrade(&anchor));
        scoped
    }

    pub fn scope(&self) -> Option<Arc<crate::ScopeAnchor>> {
        self.hook_scope.clone()
    }

    pub fn in_scope_of(self: &Ctx, other: &Ctx) -> bool {
        match (self.scope(), other.scope()) {
            (Some(mine), Some(theirs)) => theirs.is_ancestor_or_self_of(&mine),
            _ => false,
        }
    }

    pub fn bind_scope_parent(self: &Ctx, parent: &Ctx) -> std::result::Result<(), String> {
        let (Some(mine), Some(theirs)) = (self.scope(), parent.scope()) else {
            return Err(
                "绑定作用域父键要求两边都是作用域 ctx（用 `filter`/`filter_subtree` 派生）"
                    .to_string(),
            );
        };
        mine.bind_parent(&theirs)
    }

    pub(crate) fn extend_with(
        self: &Ctx,
        intercept: Arc<Scope<Box<str>, Config>>,
        declare: Arc<Scope<Box<str>, Config>>,
    ) -> Ctx {
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            self.isolate.clone(),
            intercept,
            declare,
            self.hook_scope.clone(),
            self.correlation_id.clone(),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn extend(self: &Ctx) -> Ctx {
        self.extend_with(self.intercept.clone(), self.declare.clone())
    }

    pub fn with_correlation(self: &Ctx, id: impl Into<Arc<str>>) -> Ctx {
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            self.isolate.clone(),
            self.intercept.clone(),
            self.declare.clone(),
            self.hook_scope.clone(),
            Some(id.into()),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }

    pub fn correlation_id_arc(&self) -> Option<Arc<str>> {
        self.correlation_id.clone()
    }

    pub fn isolate(self: &Ctx, name: &str, label: Option<RealmId>) -> Ctx {
        let realm = label.unwrap_or_else(|| self.store.alloc_realm());
        let isolate = Scope::child(&self.isolate, name.into(), realm);
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            isolate,
            self.intercept.clone(),
            self.declare.clone(),
            self.hook_scope.clone(),
            self.correlation_id.clone(),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn intercept(self: &Ctx, name: &str, config: Config) -> Ctx {
        let intercept = Scope::child(&self.intercept, name.into(), config);
        self.extend_with(intercept, self.declare.clone())
    }

    fn merge_chain(chain: &Arc<Scope<Box<str>, Config>>, name: &str) -> Option<Config> {
        let mut layers = Vec::new();
        let mut cursor = Some(chain.clone());
        while let Some(scope) = cursor {
            if let Some(found) = scope.own(name) {
                layers.push(found.clone());
            }
            cursor = scope.parent_arc();
        }
        let mut merged: Option<Config> = None;
        for layer in layers.into_iter().rev() {
            merge_layer(&mut merged, layer);
        }
        merged
    }

    pub fn resolve_intercept(&self, name: &str) -> Option<Config> {
        Self::merge_chain(&self.intercept, name)
    }

    pub fn resolve_caller_meta(&self, name: &str) -> Option<Config> {
        let mut merged = Self::merge_chain(&self.declare, name);
        if let Some(intercept) = self.resolve_intercept(name) {
            merge_layer(&mut merged, intercept);
        }
        merged
    }

    pub fn require(self: &Ctx, name: &str) -> std::result::Result<Dyn, ResolveError> {
        self.store.resolve(self, name)
    }

    pub fn get(self: &Ctx, name: &str) -> Option<Dyn> {
        self.store.try_get(self, name, true)
    }

    pub fn require_as<T: Send + Sync + 'static>(
        self: &Ctx,
        name: &str,
    ) -> std::result::Result<Arc<T>, ResolveError> {
        let value = self.require(name)?;
        value
            .downcast::<T>()
            .ok_or_else(|| ResolveError::TypeMismatch {
                name: name.into(),
                expected: std::any::type_name::<T>(),
            })
    }

    pub fn iface<T: ?Sized + Send + Sync + 'static>(
        self: &Ctx,
        name: &str,
    ) -> std::result::Result<Arc<T>, ResolveError> {
        let value = self.require(name)?;
        value
            .downcast::<crate::Iface<T>>()
            .map(|wrapped| wrapped.0.clone())
            .ok_or_else(|| ResolveError::TypeMismatch {
                name: name.into(),
                expected: std::any::type_name::<crate::Iface<T>>(),
            })
    }

    pub fn get_as<T: Send + Sync + 'static>(self: &Ctx, name: &str) -> Option<Arc<T>> {
        self.get(name).and_then(|value| value.downcast::<T>())
    }

    pub fn volatile(self: &Ctx, path: &str) -> Option<Arc<crate::VolatileRef>> {
        self.fiber_opt()?.volatile_ref(path)
    }

    pub fn provide(self: &Ctx, name: &str, value: Dyn) -> Result<Disposable> {
        self.store.provide(self, name, value, None)
    }

    pub fn provide_checked(
        self: &Ctx,
        name: &str,
        value: Dyn,
        check: crate::store::Check,
    ) -> Result<Disposable> {
        self.store.provide(self, name, value, Some(check))
    }

    pub fn set(self: &Ctx, name: &str, value: Dyn) -> Result<()> {
        self.store.set(self, name, value)
    }

    pub fn provide_iface(
        self: &Ctx,
        name: &str,
        iface: Arc<dyn crate::ExternService>,
    ) -> Result<Disposable> {
        self.store
            .provide(self, name, Dyn::new(crate::IfaceRef(iface)), None)
    }

    pub fn caller_identity(&self) -> CallerIdentity {
        match self.fiber_opt() {
            Some(fiber) => {
                let fiber_uid = fiber.uid();
                CallerIdentity {
                    fiber_uid,
                    plugin: fiber.name().to_string(),
                    row_label: fiber.host_label().map(str::to_string),
                    is_root: fiber_uid == crate::fiber::UID_ROOT,
                }
            }
            None => CallerIdentity {
                fiber_uid: crate::fiber::UID_DISPOSED,
                plugin: "<disposed>".to_string(),
                row_label: None,
                is_root: false,
            },
        }
    }

    pub fn call_iface(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
    ) -> BoxFuture<Result<Config>> {
        self.call_iface_with(service, version, method, args, CallOptions::new())
    }

    pub fn call_iface_with(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
        opts: CallOptions,
    ) -> BoxFuture<Result<Config>> {
        let prepared = match self.prepare_iface_call(service, version, method, opts, false) {
            Ok(p) => p,
            Err(err) => return Box::pin(async move { Err(err) }),
        };
        let span_id = prepared.active_span_id();
        let PreparedIfaceCall {
            started,
            traced,
            has_interceptors,
            correlation_id,
            timeout,
            caller_uid,
            callee_uid,
            callee_plugin,
            call_id,
            parent_call_id,
            iface,
            cancel_slot,
            call_variant_slot,
            call_ctx,
            invocation,
            in_flight_guard,
        } = prepared;
        let cancel_slot_timeout = Arc::clone(&cancel_slot);
        let store = self.store.clone();
        let (trace_service, trace_method) = (service.to_string(), method.to_string());
        let check_correlation = correlation_id.clone();
        let inner: BoxFuture<Result<Config>> = Box::pin(async move {
            let _in_flight_guard = in_flight_guard;
            if let Err(err) = Self::check_iface_call(&iface, &trace_service, version, &trace_method)
            {
                if traced {
                    let corr = check_correlation.or_else(crate::trace::current_correlation_id);
                    let code = crate::classify_error_code(err.as_ref(), "iface_check_failed");
                    store.record_trace(crate::trace::failed(
                        format!("{trace_service}.{trace_method}"),
                        parent_call_id,
                        caller_uid,
                        corr,
                        &trace_service,
                        code.as_ref(),
                        started,
                    ));
                }
                return Err(err);
            }
            if call_ctx.is_cancelled() {
                if traced {
                    let corr = check_correlation.or_else(crate::trace::current_correlation_id);
                    store.record_trace(crate::trace::failed(
                        format!("{trace_service}.{trace_method}"),
                        parent_call_id,
                        caller_uid,
                        corr,
                        &trace_service,
                        "host_cancel",
                        started,
                    ));
                }
                return Err(pre_dispatch_cancel_error(&trace_service, &trace_method));
            }
            let interceptors = if has_interceptors {
                Some(store.call_interceptors_snapshot())
            } else {
                None
            };
            let record_native = traced && iface.trace_native_calls();
            let progress = if traced || has_interceptors {
                Some(CallProgress::new())
            } else {
                None
            };
            let mut settlement = if traced || has_interceptors {
                Some(CallSettlementGuard {
                    store: store.clone(),
                    iface: Arc::clone(&iface),
                    call_variant_slot: Arc::clone(&call_variant_slot),
                    name: format!("{trace_service}.{trace_method}"),
                    call_id,
                    parent_call_id,
                    caller_uid,
                    callee_uid,
                    callee_plugin: callee_plugin.clone(),
                    correlation_id: check_correlation.clone(),
                    started,
                    traced,
                    record_native,
                    interceptors: interceptors.clone(),
                    invocation: invocation.clone(),
                    progress: Arc::clone(progress.as_ref().unwrap()),
                    settled: false,
                })
            } else {
                None
            };
            let effective_args =
                if let (Some(chain), Some(inv)) = (interceptors.as_deref(), invocation.as_ref()) {
                    let cancel_tok = call_ctx.cancel();
                    let entered_counter = &progress.as_ref().unwrap().entered_interceptors;
                    match crate::interceptor::run_before_interceptors(
                        chain,
                        inv,
                        args,
                        cancel_tok,
                        entered_counter,
                    )
                    .await
                    {
                        Ok(next) => next,
                        Err(payload) => {
                            let code = payload.code.as_str();
                            let code_str = if code.is_empty() { "iface_error" } else { code };
                            if let Some(g) = settlement.as_mut() {
                                g.settle_with_payload(
                                    crate::trace::Outcome::Err(code_str.into()),
                                    Some(&payload),
                                );
                            }
                            return Err(payload);
                        }
                    }
                } else {
                    args
                };

            if let Some(p) = progress.as_ref() {
                p.mark_provider_entered();
            }
            let call_fut = iface.call(call_ctx, trace_method.clone(), effective_args);
            let result = match timeout {
                Some(dur) => {
                    let mut call_fut = call_fut;
                    let sleep = tokio::time::sleep(dur);
                    tokio::pin!(sleep);
                    let timed = std::future::poll_fn(|cx| {
                        if let std::task::Poll::Ready(res) =
                            std::future::Future::poll(call_fut.as_mut(), cx)
                        {
                            return std::task::Poll::Ready(Ok(res));
                        }
                        if std::future::Future::poll(sleep.as_mut(), cx).is_ready() {
                            cancel_slot_timeout.cancel_on_drop();
                            return std::task::Poll::Ready(Err(()));
                        }
                        std::task::Poll::Pending
                    })
                    .await;
                    match timed {
                        Ok(res) => res,
                        Err(()) => {
                            drop(call_fut);
                            let payload = crate::ErrorPayload::new(format!(
                                "service \"{trace_service}\" 的方法 \"{trace_method}\" 调用超时（{}ms）",
                                dur.as_millis()
                            ))
                            .with_code("host.timeout")
                            .with_category("timeout")
                            .with_certainty("unknown")
                            .with_retry("safe");
                            if let Some(g) = settlement.as_mut() {
                                g.settle_with_payload(
                                    crate::trace::Outcome::Err("host.timeout".into()),
                                    Some(&payload),
                                );
                            }
                            return Err(Box::new(payload));
                        }
                    }
                }
                None => call_fut.await,
            };
            match &result {
                Ok(_) => {
                    if let Some(g) = settlement.as_mut() {
                        g.settle(crate::trace::Outcome::Ok);
                    }
                }
                Err(err) => {
                    let code = crate::classify_error_code(err.as_ref(), "iface_error");
                    if let Some(g) = settlement.as_mut() {
                        g.settle_with_error(
                            crate::trace::Outcome::Err(code.into_owned().into_boxed_str()),
                            err.as_ref(),
                        );
                    }
                }
            }
            result
        });
        let future: BoxFuture<Result<Config>> = Box::pin(CancellableCallFuture {
            slot: cancel_slot,
            completed: false,
            inner,
        });
        if traced || has_interceptors || correlation_id.is_some() || span_id != 0 {
            crate::trace::scope_caller_with_span(future, caller_uid, correlation_id, span_id)
        } else {
            future
        }
    }

    pub fn call_iface_stream(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
    ) -> Result<crate::AsyncStream> {
        self.call_iface_stream_with(service, version, method, args, CallOptions::new())
    }

    pub fn call_iface_stream_with(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
        opts: CallOptions,
    ) -> Result<crate::AsyncStream> {
        let prepared = self.prepare_iface_call(service, version, method, opts, true)?;
        let span_id = prepared.active_span_id();
        let PreparedIfaceCall {
            started,
            traced,
            has_interceptors,
            correlation_id,
            timeout,
            caller_uid,
            callee_uid,
            callee_plugin,
            call_id,
            parent_call_id,
            iface,
            cancel_slot,
            call_variant_slot,
            call_ctx,
            invocation,
            in_flight_guard,
        } = prepared;
        let cancel_slot_watch = Arc::clone(&cancel_slot);

        if let Err(err) = Self::check_iface_call(&iface, service, version, method) {
            if traced {
                let code = crate::classify_error_code(err.as_ref(), "iface_check_failed");
                self.store.record_trace(crate::trace::failed(
                    format!("{service}.{method}"),
                    parent_call_id,
                    caller_uid,
                    correlation_id,
                    service,
                    code.as_ref(),
                    started,
                ));
            }
            return Err(err);
        }
        if iface.is_async_stream() {
            let lifecycle_err = if tokio::runtime::Handle::try_current().is_err() {
                Some(crate::StreamError::new(
                    crate::StreamErrorKind::LifecycleUnavailable,
                    "异步流式调用必须在 Tokio 运行时内发起",
                ))
            } else {
                match self.fiber_opt() {
                    Some(fiber) if fiber.can_spawn_native_task() => None,
                    _ => Some(crate::StreamError::new(
                        crate::StreamErrorKind::LifecycleUnavailable,
                        "当前上下文没有活跃可托管的 fiber：无法将异步流后台任务纳入生命周期",
                    )),
                }
            };
            if let Some(err) = lifecycle_err {
                if traced {
                    self.store.record_trace(crate::trace::failed(
                        format!("{service}.{method}"),
                        parent_call_id,
                        caller_uid,
                        correlation_id,
                        service,
                        err.code(),
                        started,
                    ));
                }
                return Err(Box::new(err));
            }
        }
        let interceptors = if has_interceptors {
            Some(self.store.call_interceptors_snapshot())
        } else {
            None
        };
        let record_native = traced && iface.trace_native_calls();
        let trace_name = format!("{service}.{method}");
        let progress = if traced || has_interceptors {
            Some(CallProgress::new())
        } else {
            None
        };
        let settlement = if traced || has_interceptors {
            Some(CallSettlementGuard {
                store: self.store.clone(),
                iface: Arc::clone(&iface),
                call_variant_slot: Arc::clone(&call_variant_slot),
                name: trace_name.clone(),
                call_id,
                parent_call_id,
                caller_uid,
                callee_uid,
                callee_plugin: callee_plugin.clone(),
                correlation_id: correlation_id.clone(),
                started,
                traced,
                record_native,
                interceptors: interceptors.clone(),
                invocation: invocation.clone(),
                progress: Arc::clone(progress.as_ref().unwrap()),
                settled: false,
            })
        } else {
            None
        };
        let (sink, mut stream) = crate::StreamSink::new(iface.stream_window());
        let shared_settlement = settlement.map(|g| Arc::new(std::sync::Mutex::new(Some(g))));
        if let Some(slot) = &shared_settlement {
            struct TraceStreamObserver {
                state: crate::stream::WeakStreamWatcher,
                settlement: Arc<std::sync::Mutex<Option<CallSettlementGuard>>>,
            }
            impl crate::StreamObserver for TraceStreamObserver {
                fn credit_available(&self, _on_credit: u64, _window: usize) {}
                fn finished(&self, outcome: &crate::StreamOutcome, _waiting: Vec<u64>) {
                    if let Some(mut g) = self
                        .settlement
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                    {
                        let trace_outcome = match outcome {
                            crate::StreamOutcome::Closed => crate::trace::Outcome::Ok,
                            crate::StreamOutcome::Failed(_) | crate::StreamOutcome::Abandoned => {
                                let code = self
                                    .state
                                    .failed_code()
                                    .unwrap_or_else(|| "stream_failed".into());
                                crate::trace::Outcome::Err(code)
                            }
                        };
                        g.settle(trace_outcome);
                    }
                }
            }
            sink.observe(Arc::new(TraceStreamObserver {
                state: sink.weak_watcher(),
                settlement: Arc::clone(slot),
            }));
        }
        let mut future: BoxFuture<Result<()>> = {
            let _caller_guard = crate::trace::enter_caller_uid(caller_uid);
            let _guard = correlation_id
                .as_ref()
                .map(|cid| crate::trace::enter_correlation(Some(cid.clone())));
            let _span_guard = (span_id != 0).then(|| crate::trace::enter_call_span(span_id));
            if let (Some(chain), Some(inv)) = (interceptors.clone(), invocation.clone()) {
                let iface_c = Arc::clone(&iface);
                let method_owned = method.to_string();
                let sink_c = sink.clone();
                let progress_c = progress.clone();
                Box::pin(async move {
                    let cancel_tok = call_ctx.cancel();
                    let entered_counter = &progress_c.as_ref().unwrap().entered_interceptors;
                    let effective_args = match crate::interceptor::run_before_interceptors(
                        &chain,
                        &inv,
                        args,
                        cancel_tok,
                        entered_counter,
                    )
                    .await
                    {
                        Ok(next) => next,
                        Err(payload) => return Err(payload as crate::Error),
                    };
                    if let Some(p) = progress_c.as_ref() {
                        p.mark_provider_entered();
                    }
                    iface_c
                        .call_stream(call_ctx, method_owned, effective_args, sink_c)
                        .await
                })
            } else {
                if let Some(p) = progress.as_ref() {
                    p.mark_provider_entered();
                }
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    iface.call_stream(call_ctx, method.to_string(), args, sink.clone())
                })) {
                    Ok(fut) => fut,
                    Err(payload) => {
                        if let Some(slot) = &shared_settlement {
                            if let Some(mut g) =
                                slot.lock().unwrap_or_else(|e| e.into_inner()).take()
                            {
                                g.settle(crate::trace::Outcome::Err("host_panic".into()));
                            }
                        }
                        let err = stream_panic_payload(format!(
                            "流式服务同步入口执行 panic: {}",
                            crate::panic_message(&*payload)
                        ));
                        sink.fail_error_payload(err);
                        std::panic::resume_unwind(payload);
                    }
                }
            }
        };
        if traced
            || has_interceptors
            || span_id != 0
            || correlation_id.is_some()
            || caller_uid != crate::fiber::UID_ROOT
            || crate::trace::current_caller_uid() != caller_uid
        {
            future = crate::trace::scope_caller_with_span(
                future,
                caller_uid,
                correlation_id.clone(),
                span_id,
            );
        }
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let initial_poll = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            future.as_mut().poll(&mut cx)
        })) {
            Ok(poll) => poll,
            Err(payload) => {
                if let Some(slot) = &shared_settlement {
                    if let Some(mut g) = slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
                        g.settle(crate::trace::Outcome::Err("host_panic".into()));
                    }
                }
                let err = stream_panic_payload(format!(
                    "流式服务同步前缀执行 panic: {}",
                    crate::panic_message(&*payload)
                ));
                sink.fail_error_payload(err);
                std::panic::resume_unwind(payload);
            }
        };
        match initial_poll {
            std::task::Poll::Ready(Ok(())) => {
                if let Some(slot) = &shared_settlement {
                    if sink.is_finished() {
                        if let Some(mut g) = slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
                            let outcome = match sink.failed_code() {
                                Some(code) => crate::trace::Outcome::Err(code),
                                None => crate::trace::Outcome::Ok,
                            };
                            g.progress.mark_provider_entered();
                            g.settle(outcome);
                        }
                    } else if let Some(g) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_mut()
                    {
                        g.progress.mark_provider_entered();
                    }
                }
                if !sink.is_finished() {
                    sink.attach_in_flight_guard(in_flight_guard);
                }
                stream.attach_call_cancel(cancel_slot);
                if let Some(dur) = timeout {
                    if !sink.is_finished() && tokio::runtime::Handle::try_current().is_ok() {
                        let watch_sink = sink.watcher();
                        let watch_cancel = cancel_slot_watch;
                        let svc = service.to_string();
                        let mth = method.to_string();
                        tokio::spawn(async move {
                            tokio::select! {
                                biased;
                                _ = watch_sink.wait_finished() => {}
                                _ = tokio::time::sleep(dur) => {
                                    let payload = crate::ErrorPayload::new(format!(
                                        "service \"{svc}\" 的流式方法 \"{mth}\" 调用超时（{}ms）",
                                        dur.as_millis()
                                    ))
                                    .with_code("host.timeout")
                                    .with_category("timeout")
                                    .with_certainty("unknown")
                                    .with_retry("safe");
                                    watch_sink.fail_error_payload(payload);
                                    watch_cancel.cancel_on_drop();
                                }
                            }
                        });
                    }
                }
                Ok(stream)
            }
            std::task::Poll::Ready(Err(err)) => {
                if sink.is_finished() && sink.has_pending_delivery() {
                    if let Some(slot) = &shared_settlement {
                        if let Some(mut g) = slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
                            let outcome = match sink.failed_code() {
                                Some(code) => crate::trace::Outcome::Err(code),
                                None => crate::trace::Outcome::Ok,
                            };
                            g.progress.mark_provider_entered();
                            g.settle(outcome);
                        }
                    }
                    stream.attach_call_cancel(cancel_slot);
                    Ok(stream)
                } else {
                    if let Some(slot) = &shared_settlement {
                        if let Some(mut g) = slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
                            let code = crate::classify_error_code(err.as_ref(), "iface_error");
                            g.settle_with_error(
                                crate::trace::Outcome::Err(code.into_owned().into_boxed_str()),
                                err.as_ref(),
                            );
                        }
                    }
                    Err(err)
                }
            }
            std::task::Poll::Pending => {
                let Some(fiber) = self.fiber_opt() else {
                    let err = crate::StreamError::new(
                        crate::StreamErrorKind::LifecycleUnavailable,
                        "提供者的流式实现还没就绪，而当前上下文没有绑定 fiber：\
                         无法把后台任务纳入生命周期",
                    );
                    if let Some(slot) = &shared_settlement {
                        if let Some(mut g) = slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
                            g.settle(crate::trace::Outcome::Err(err.code().into()));
                        }
                    }
                    sink.fail_error(err);
                    return Ok(stream);
                };
                let cancel = cancel_slot.full_token().child();
                let task_cancel = cancel.clone();
                let task_sink = sink.clone();
                let task_settlement = shared_settlement.clone();
                if let Err(err) = fiber.spawn_native_task(cancel.clone(), async move {
                    let mut in_flight_guard = Some(in_flight_guard);
                    struct StreamTaskPanicGuard {
                        sink: crate::StreamSink,
                        settled: bool,
                        settlement: Option<Arc<std::sync::Mutex<Option<CallSettlementGuard>>>>,
                    }
                    impl StreamTaskPanicGuard {
                        fn settle_guard(&mut self, outcome: crate::trace::Outcome) {
                            if let Some(slot) = self.settlement.take() {
                                if let Some(mut g) =
                                    slot.lock().unwrap_or_else(|e| e.into_inner()).take()
                                {
                                    g.settle(outcome);
                                }
                            }
                        }
                    }
                    impl Drop for StreamTaskPanicGuard {
                        fn drop(&mut self) {
                            if !self.settled {
                                if std::thread::panicking() {
                                    self.settle_guard(crate::trace::Outcome::Err(
                                        "host_panic".into(),
                                    ));
                                    if !self.sink.is_finished() {
                                        self.sink.fail_error_payload(stream_panic_payload(
                                            "流式服务提供者执行 panic",
                                        ));
                                    }
                                } else {
                                    let err = crate::StreamError::new(
                                        crate::StreamErrorKind::TaskAborted,
                                        "流式服务执行异常终止（任务被中止）",
                                    );
                                    self.settle_guard(crate::trace::Outcome::Err(
                                        err.code().into(),
                                    ));
                                    if !self.sink.is_finished() {
                                        self.sink.fail_error(err);
                                    }
                                }
                            }
                        }
                    }
                    let mut guard = StreamTaskPanicGuard {
                        sink: task_sink.clone(),
                        settled: false,
                        settlement: task_settlement,
                    };
                    if task_cancel.is_cancelled() {
                        let err = crate::StreamError::new(
                            crate::StreamErrorKind::Cancelled,
                            "流式调用已取消：调用方或生命周期已关闭",
                        );
                        if !task_sink.is_finished() {
                            task_sink.fail_error(err);
                        }
                        let code = task_sink
                            .failed_code()
                            .unwrap_or_else(|| "corin.stream.cancelled".into());
                        guard.settle_guard(crate::trace::Outcome::Err(code));
                        guard.settled = true;
                        return;
                    }
                    tokio::select! {
                        biased;
                        _ = task_cancel.cancelled() => {
                            let err = crate::StreamError::new(
                                crate::StreamErrorKind::Cancelled,
                                "流式调用已取消：调用方或生命周期已关闭",
                            );
                            if !task_sink.is_finished() {
                                task_sink.fail_error(err);
                            }
                            let code = task_sink
                                .failed_code()
                                .unwrap_or_else(|| "corin.stream.cancelled".into());
                            guard.settle_guard(crate::trace::Outcome::Err(code));
                            guard.settled = true;
                        }
                        result = future => {
                            match result {
                                Ok(()) => {
                                    if task_sink.is_finished() {
                                        let outcome = match task_sink.failed_code() {
                                            Some(code) => crate::trace::Outcome::Err(code),
                                            None => crate::trace::Outcome::Ok,
                                        };
                                        guard.settle_guard(outcome);
                                    } else {
                                        if let Some(in_flight) = in_flight_guard.take() {
                                            task_sink.attach_in_flight_guard(in_flight);
                                        }
                                        let _ = guard.settlement.take();
                                    }
                                }
                                Err(err) => {
                                    let fallback_code = crate::classify_error_code(err.as_ref(), "iface_error")
                                        .into_owned()
                                        .into_boxed_str();
                                    task_sink.fail_after_drain_boxed(err);
                                    let code = task_sink.failed_code().unwrap_or(fallback_code);
                                    guard.settle_guard(crate::trace::Outcome::Err(code));
                                }
                            }
                            guard.settled = true;
                        }
                    }
                }) {
                    let stream_err = crate::StreamError::new(
                        crate::StreamErrorKind::LifecycleUnavailable,
                        format!("流式调用无法绑定到生命周期: {err}"),
                    );
                    if let Some(slot) = shared_settlement {
                        if let Some(mut g) = slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
                            g.settle(crate::trace::Outcome::Err(stream_err.code().into()));
                        }
                    }
                    sink.fail_error(stream_err);
                    return Ok(stream);
                }
                if let Some(dur) = timeout {
                    if !sink.is_finished() && tokio::runtime::Handle::try_current().is_ok() {
                        let watch_sink = sink.watcher();
                        let watch_cancel = cancel_slot_watch;
                        let svc = service.to_string();
                        let mth = method.to_string();
                        tokio::spawn(async move {
                            tokio::select! {
                                biased;
                                _ = watch_sink.wait_finished() => {}
                                _ = tokio::time::sleep(dur) => {
                                    let payload = crate::ErrorPayload::new(format!(
                                        "service \"{svc}\" 的流式方法 \"{mth}\" 调用超时（{}ms）",
                                        dur.as_millis()
                                    ))
                                    .with_code("host.timeout")
                                    .with_category("timeout")
                                    .with_certainty("unknown")
                                    .with_retry("safe");
                                    watch_sink.fail_error_payload(payload);
                                    watch_cancel.cancel_on_drop();
                                }
                            }
                        });
                    }
                }
                stream.attach_call_cancel(cancel_slot);
                stream.attach_cancel(cancel);
                Ok(stream)
            }
        }
    }

    fn prepare_iface_call(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        opts: CallOptions,
        is_stream: bool,
    ) -> Result<PreparedIfaceCall> {
        let traced = self.store.has_trace_sink();
        let has_interceptors = self.store.has_call_interceptors();
        let started = std::time::Instant::now();
        let correlation_id = opts
            .correlation_id
            .clone()
            .or_else(|| self.correlation_id.clone())
            .or_else(crate::trace::current_correlation_id);
        let timeout = opts.timeout;
        let deadline_ms = timeout.map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        let parent_call_id = if traced || has_interceptors {
            crate::trace::current_call_id()
        } else {
            0
        };
        let caller = self.caller_identity();
        if self.store.has_call_auth_hook() {
            if let Err(err) = self.store.authorize_call(&caller, service, method) {
                if traced {
                    self.store.record_trace(crate::trace::failed(
                        format!("{service}.{method}"),
                        parent_call_id,
                        caller.fiber_uid,
                        correlation_id,
                        service,
                        "host_unauthorized",
                        started,
                    ));
                }
                return Err(err as crate::Error);
            }
        }
        let caller_uid = self
            .fiber_opt()
            .map(|fiber| fiber.uid())
            .unwrap_or_else(|| {
                if self.has_attached_fiber() {
                    crate::fiber::UID_DISPOSED
                } else {
                    crate::fiber::UID_ROOT
                }
            });
        if opts
            .cancel
            .as_ref()
            .is_some_and(crate::CancelToken::is_cancelled)
        {
            if traced {
                self.store.record_trace(crate::trace::failed(
                    format!("{service}.{method}"),
                    parent_call_id,
                    caller_uid,
                    correlation_id,
                    service,
                    "host_cancel",
                    started,
                ));
            }
            return Err(pre_dispatch_cancel_error(service, method));
        }
        if timeout == Some(std::time::Duration::ZERO) {
            if traced {
                self.store.record_trace(crate::trace::failed(
                    format!("{service}.{method}"),
                    parent_call_id,
                    caller_uid,
                    correlation_id,
                    service,
                    "host.timeout",
                    started,
                ));
            }
            return Err(Box::new(
                crate::ErrorPayload::new(format!(
                    "service \"{service}\" 的方法 \"{method}\" 调用在派发前已超时（0ms）"
                ))
                .with_code("host.timeout")
                .with_category("timeout")
                .with_certainty("not_executed")
                .with_retry("safe"),
            ));
        }
        let (iface, caller_meta, callee_fiber) = match self.iface_target_with_owner(service) {
            Ok(triple) => triple,
            Err(err) => {
                if traced {
                    self.store.record_trace(crate::trace::failed(
                        format!("{service}.{method}"),
                        parent_call_id,
                        caller_uid,
                        correlation_id,
                        service,
                        "resolve_failed",
                        started,
                    ));
                }
                return Err(err);
            }
        };
        let callee_gen = callee_fiber
            .as_ref()
            .map(|fiber| fiber.generation_cancel_token())
            .filter(|token| !token.is_cancelled());
        let in_flight_guard = InFlightCallGuard::new(
            iface
                .track_in_flight_calls()
                .then_some(callee_fiber.clone())
                .flatten(),
        );
        let (callee_uid, callee_plugin) = callee_fiber
            .as_ref()
            .map(|fiber| (fiber.uid(), fiber.name().to_string()))
            .unwrap_or_else(|| (0, service.to_string()));
        let call_id = if traced || has_interceptors {
            self.store.alloc_native_call_id()
        } else {
            0
        };
        let cancel_slot = Arc::new(CallCancelSlot::new(opts.cancel, callee_gen));
        let call_variant_slot = Arc::new(std::sync::OnceLock::new());
        let invocation = if has_interceptors {
            Some(crate::CallInvocation {
                service: Arc::from(service),
                version,
                method: Arc::from(method),
                is_stream,
                call_id,
                parent_call_id,
                caller: caller.clone(),
                callee_uid,
                callee_plugin: Arc::from(callee_plugin.as_str()),
                correlation_id: correlation_id.clone(),
                caller_meta: caller_meta.clone(),
            })
        } else {
            None
        };
        let call_ctx = CallContext {
            caller_meta,
            caller,
            correlation_id: correlation_id.clone(),
            deadline_ms,
            call_id,
            parent_call_id,
            cancel_slot: cancel_slot.clone(),
            variant_sha256: Arc::clone(&call_variant_slot),
        };
        Ok(PreparedIfaceCall {
            started,
            traced,
            has_interceptors,
            correlation_id,
            timeout,
            caller_uid,
            callee_uid,
            callee_plugin,
            call_id,
            parent_call_id,
            iface,
            cancel_slot,
            call_variant_slot,
            call_ctx,
            invocation,
            in_flight_guard,
        })
    }

    #[allow(clippy::type_complexity)]
    fn iface_target_with_owner(
        self: &Ctx,
        service: &str,
    ) -> Result<(
        Arc<dyn crate::ExternService>,
        Option<Config>,
        Option<Arc<Fiber>>,
    )> {
        let (value, owner) = self.store.resolve_with_owner(self, service)?;
        let Some(iface) = value.adapter() else {
            return Err(format!(
                "service \"{service}\" 不是可调用接口：它既不是 ctx.provide_iface() 注册的接口，\
                 也没有 JSON 面。提供方需要用其中之一把它暴露成可调用服务\
                 （typed 服务由 `#[corin::service]` 的 provide 自动挂上 JSON 面）"
            )
            .into());
        };
        let caller_meta = self.resolve_caller_meta(service);
        Ok((iface, caller_meta, owner))
    }

    fn check_iface_call(
        iface: &Arc<dyn crate::ExternService>,
        service: &str,
        version: u32,
        method: &str,
    ) -> Result<()> {
        let offered = iface.version();
        if version == 0 || version > offered {
            return Err(crate::IfaceVersionMismatch {
                service: service.to_string(),
                requested: version,
                offered,
            }
            .into());
        }
        if !iface.has_method(method) {
            let methods = iface.methods();
            return Err(format!(
                "service \"{service}\" 没有方法 \"{method}\"；可用方法: {methods:?}"
            )
            .into());
        }
        Ok(())
    }

    pub fn resolved_config(&self) -> ResolvedConfig {
        let Some(fiber) = self.fiber_opt() else {
            return ResolvedConfig::default();
        };
        let services = fiber
            .inject_names()
            .into_iter()
            .map(|name| {
                let merged = self.resolve_caller_meta(&name).unwrap_or(Config::Null);
                (name, merged)
            })
            .collect();
        ResolvedConfig {
            plugin: fiber.resolved(),
            services,
        }
    }

    pub fn on<F>(self: &Ctx, name: &str, handler: F) -> Disposable
    where
        F: Fn(crate::event::Call) -> BoxFuture<Ret> + Send + Sync + 'static,
    {
        self.store.on(self, name, Arc::new(handler), false, false)
    }

    pub fn on_with<F>(self: &Ctx, name: &str, handler: F, prepend: bool, global: bool) -> Disposable
    where
        F: Fn(crate::event::Call) -> BoxFuture<Ret> + Send + Sync + 'static,
    {
        self.store
            .on(self, name, Arc::new(handler), prepend, global)
    }

    pub fn once<F>(self: &Ctx, name: &str, handler: F) -> Disposable
    where
        F: Fn(crate::event::Call) -> BoxFuture<Ret> + Send + Sync + 'static,
    {
        let handler: Arc<F> = Arc::new(handler);
        let slot: Arc<Mutex<Option<Disposable>>> = Arc::new(Mutex::new(None));
        let fired = Arc::new(AtomicBool::new(false));
        let slot_in = slot.clone();
        let fired_in = fired.clone();
        let handler_in = handler.clone();
        let inner = self.on(name, move |call: crate::event::Call| {
            let slot = slot_in.clone();
            let fired = fired_in.clone();
            let handler = handler_in.clone();
            Box::pin(async move {
                if fired.swap(true, Ordering::SeqCst) {
                    return if call.next.is_linked() {
                        call.next.call(call.args).await
                    } else {
                        None
                    };
                }
                let taken = slot.lock().unwrap().take();
                if let Some(disposable) = taken {
                    disposable.run().await;
                }
                (handler)(call).await
            })
        });
        {
            let mut guard = slot.lock().unwrap();
            if fired.load(Ordering::SeqCst) {
                drop(guard);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        inner.run().await;
                    });
                } else {
                    let fut = inner.run();
                    tokio::pin!(fut);
                    let waker = std::task::Waker::noop();
                    let mut cx = std::task::Context::from_waker(waker);
                    let _ = std::future::Future::poll(fut, &mut cx);
                }
            } else {
                *guard = Some(inner);
            }
        }

        let slot_out = slot;
        let fired_out = fired;
        Disposable::new(move || {
            Box::pin(async move {
                fired_out.store(true, Ordering::SeqCst);
                let taken = slot_out.lock().unwrap().take();
                if let Some(disposable) = taken {
                    disposable.run().await;
                }
            })
        })
    }

    pub fn emit(self: &Ctx, name: &str, args: Args) -> BoxFuture<()> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Emit, &name, &ctx, args, None, None)
                .await;
        })
    }

    pub fn parallel(self: &Ctx, name: &str, args: Args) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Parallel, &name, &ctx, args, None, None)
                .await
        })
    }

    pub fn serial(self: &Ctx, name: &str, args: Args) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Serial, &name, &ctx, args, None, None)
                .await
        })
    }

    pub fn bail(self: &Ctx, name: &str, args: Args) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Bail, &name, &ctx, args, None, None)
                .await
        })
    }

    pub fn waterfall(
        self: &Ctx,
        name: &str,
        args: Args,
        tail: Option<BoxFuture<Ret>>,
        filter: Option<Filter>,
    ) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        self.store
            .dispatch(Mode::Waterfall, &name, &ctx, args, tail, filter.as_ref())
    }

    pub fn hook_count(&self, name: &str) -> usize {
        self.store.hook_count(name)
    }

    pub fn effect<F>(self: &Ctx, setup: F) -> Disposable
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        self.fiber().effect(setup)
    }

    pub fn try_effect<F>(self: &Ctx, setup: F) -> std::result::Result<Disposable, String>
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        let Some(fiber) = self.fiber_opt() else {
            return Err("cannot create effect on inactive context".into());
        };
        fiber.try_effect(setup).map_err(|err| err.to_string())
    }

    pub fn generation_cancel_token(&self) -> crate::CancelToken {
        self.fiber_opt()
            .map(|fiber| fiber.generation_cancel_token())
            .unwrap_or_else(crate::CancelToken::already_cancelled)
    }

    pub fn spawn_scoped<F, Fut>(
        self: &Ctx,
        task: F,
    ) -> std::result::Result<crate::CancelToken, crate::SpawnScopedError>
    where
        F: FnOnce(crate::CancelToken) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let Some(fiber) = self.fiber_opt() else {
            return Err(crate::SpawnScopedError::InactiveFiber);
        };
        let correlation_id = self
            .correlation_id
            .clone()
            .or_else(crate::trace::current_correlation_id);
        fiber.spawn_scoped_inner(correlation_id, task)
    }

    pub fn try_plugin(
        self: &Ctx,
        plugin: Arc<dyn Plugin>,
        config: Config,
    ) -> std::result::Result<Arc<Fiber>, String> {
        match self.fiber_opt() {
            Some(fiber)
                if !fiber.is_disposed()
                    && !matches!(fiber.state(), FiberState::Disposed | FiberState::Unloading) => {}
            _ => {
                return Err(
                    "cannot mount plugin on a disposed context（上下文已经关闭或父 fiber 已离开）"
                        .into(),
                );
            }
        }
        let inject = plugin.inject();
        Ok(self.store.plugin(self, plugin, config, inject))
    }

    pub fn plugin(self: &Ctx, plugin: Arc<dyn Plugin>, config: Config) -> Arc<Fiber> {
        self.try_plugin(plugin, config)
            .unwrap_or_else(|err| panic!("{err}"))
    }

    pub fn plugin_and_await(
        self: &Ctx,
        plugin: Arc<dyn Plugin>,
        config: Config,
    ) -> BoxFuture<Result<Arc<Fiber>>> {
        let fiber = match self.try_plugin(plugin, config) {
            Ok(fiber) => fiber,
            Err(err) => return Box::pin(async move { Err(err.into()) }),
        };
        Box::pin(async move {
            fiber.settle().await;
            match fiber.error() {
                Some(err) => Err(err.into()),
                None => Ok(fiber),
            }
        })
    }

    pub fn inject<F>(self: &Ctx, inject: Inject, callback: F) -> Arc<Fiber>
    where
        F: Fn(Ctx) -> BoxFuture<Result<()>> + Send + Sync + 'static,
    {
        let plugin = Arc::new(crate::FnPlugin {
            name: "ctx.inject",
            key: crate::store::unique_key("ctx.inject"),
            inject,
            validator: None,
            f: Arc::new(move |ctx, _config| callback(ctx)),
        });
        self.plugin(plugin, Config::Null)
    }

    pub fn log(&self, level: Level, message: &str) {
        let name = self
            .fiber_opt()
            .map(|f| f.name())
            .unwrap_or_else(|| "root".to_string());
        self.store.log(level, &name, message);
    }

    pub fn is_active(&self) -> bool {
        self.fiber_opt()
            .map(|f| f.state() == FiberState::Active)
            .unwrap_or(false)
    }
}

struct CallSettlementGuard {
    store: Arc<Store>,
    iface: Arc<dyn crate::ExternService>,
    call_variant_slot: Arc<std::sync::OnceLock<Arc<str>>>,
    name: String,
    call_id: u64,
    parent_call_id: u64,
    caller_uid: u64,
    callee_uid: u64,
    callee_plugin: String,
    correlation_id: Option<Arc<str>>,
    started: std::time::Instant,
    traced: bool,
    record_native: bool,
    interceptors: Option<Vec<Arc<dyn crate::CallInterceptor>>>,
    invocation: Option<crate::CallInvocation>,
    progress: Arc<CallProgress>,
    settled: bool,
}

impl CallSettlementGuard {
    fn settle(&mut self, outcome: crate::trace::Outcome) {
        self.settle_inner(outcome, None, None, None, None);
    }

    fn settle_with_payload(
        &mut self,
        outcome: crate::trace::Outcome,
        payload: Option<&crate::ErrorPayload>,
    ) {
        self.settle_inner(
            outcome,
            payload.map(|p| p.code.as_str()).filter(|s| !s.is_empty()),
            payload
                .map(|p| p.category.as_str())
                .filter(|s| !s.is_empty()),
            payload
                .map(|p| p.certainty.as_str())
                .filter(|s| !s.is_empty()),
            payload.map(|p| p.retry.as_str()).filter(|s| !s.is_empty()),
        );
    }

    fn settle_with_error(
        &mut self,
        outcome: crate::trace::Outcome,
        err: &(dyn std::error::Error + 'static),
    ) {
        let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
        let mut found = None;
        while let Some(e) = cur {
            if let Some(payload) = e.downcast_ref::<crate::ErrorPayload>() {
                found = Some(payload);
                break;
            }
            cur = e.source();
        }
        self.settle_with_payload(outcome, found);
    }

    fn settle_inner(
        &mut self,
        outcome: crate::trace::Outcome,
        error_code: Option<&str>,
        error_category: Option<&str>,
        error_certainty: Option<&str>,
        error_retry: Option<&str>,
    ) {
        if self.settled {
            return;
        }
        self.settled = true;
        let elapsed = self.started.elapsed();
        let intercepted_before_provider = !self.progress.entered_provider();
        if let (Some(chain), Some(inv)) = (self.interceptors.as_deref(), self.invocation.as_ref()) {
            let fallback_code = match &outcome {
                crate::trace::Outcome::Ok => None,
                crate::trace::Outcome::Err(code) => Some(code.as_ref()),
            };
            let detail = crate::CallOutcomeDetail {
                outcome: &outcome,
                elapsed,
                error_code: error_code.or(fallback_code),
                error_category,
                error_certainty,
                error_retry,
                entered_provider: !intercepted_before_provider,
            };
            crate::interceptor::run_after_interceptors(
                chain,
                self.progress.entered_interceptors(),
                inv,
                &detail,
            );
        }
        let should_trace = if intercepted_before_provider {
            self.traced
        } else {
            self.record_native
        };
        if should_trace {
            let variant_sha256 = if intercepted_before_provider {
                None
            } else {
                self.call_variant_slot
                    .get()
                    .cloned()
                    .or_else(|| self.iface.variant_sha256())
            };
            let corr = self
                .correlation_id
                .clone()
                .or_else(crate::trace::current_correlation_id);
            self.store.record_trace(crate::trace::TraceRecord {
                ts_ms: crate::trace::now_ms(),
                name: std::mem::take(&mut self.name).into_boxed_str(),
                call_id: self.call_id,
                parent_call_id: self.parent_call_id,
                caller_uid: self.caller_uid,
                callee_uid: self.callee_uid,
                callee_plugin: std::mem::take(&mut self.callee_plugin).into_boxed_str(),
                correlation_id: corr,
                variant_sha256,
                elapsed,
                outcome,
            });
        }
    }
}

impl Drop for CallSettlementGuard {
    fn drop(&mut self) {
        if !self.settled {
            let code = if std::thread::panicking() {
                "host_panic"
            } else {
                "host_cancel"
            };
            self.settle(crate::trace::Outcome::Err(code.into()));
        }
    }
}
