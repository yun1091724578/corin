#![allow(clippy::missing_const_for_thread_local)]

use crate::dyn_value::{BoxFuture, Config, Disposable, Dyn, Error, Result};
use crate::event::{Args, Handler, Mode, Ret, INTERNAL_UPDATE};
use crate::store::{Impl, Inject, Level, RealmId, Runtime, Store};
use crate::{CancelToken, Context, Ctx};
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;

pub const UID_ROOT: u64 = 0;
pub const UID_DISPOSED: u64 = u64::MAX;

pub(crate) enum TeardownWaitCycle {
    Ancestor(Arc<Fiber>),
    CrossSubtree(Arc<Fiber>),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FiberState {
    Pending = 0,
    Loading = 1,
    Active = 2,
    Failed = 3,
    Unloading = 4,
    Disposed = 5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PendingReason {
    Missing,
    VersionMismatch,
    ProviderNotReady,
    RealmMismatch,
    Cycle,
}

impl PendingReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::VersionMismatch => "version_mismatch",
            Self::ProviderNotReady => "provider_not_ready",
            Self::RealmMismatch => "realm_mismatch",
            Self::Cycle => "cycle",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PendingInject {
    pub key: String,
    pub reason: PendingReason,
    pub related: Vec<String>,
}

impl FiberState {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => FiberState::Loading,
            2 => FiberState::Active,
            3 => FiberState::Failed,
            4 => FiberState::Unloading,
            5 => FiberState::Disposed,
            _ => FiberState::Pending,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateOutcome {
    Restarted,
    Vetoed,
    Superseded,
}

struct EffectGate {
    closed: bool,
    in_flight: usize,
    generation_cancel: CancelToken,
}

struct EffectEntry {
    id: u64,
    cell: Arc<Mutex<Option<Disposable>>>,
}

pub struct EffectHandle {
    disposable: Disposable,
    owner: Weak<Fiber>,
    id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SpawnScopedError {
    NoRuntime,
    InactiveFiber,
}

impl std::fmt::Display for SpawnScopedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRuntime => f.write_str("受管后台任务必须在 Tokio 运行时内启动"),
            Self::InactiveFiber => {
                f.write_str("无法在未绑定或已关闭/正在卸载的 fiber 上启动受管后台任务")
            }
        }
    }
}

impl std::error::Error for SpawnScopedError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReloadDeferred {
    fiber_name: String,
    scheduled: bool,
    waiting_for_cleanup: bool,
}

impl ReloadDeferred {
    fn scheduled(fiber_name: String) -> Self {
        Self {
            fiber_name,
            scheduled: true,
            waiting_for_cleanup: false,
        }
    }

    fn unscheduled(fiber_name: String) -> Self {
        Self {
            fiber_name,
            scheduled: false,
            waiting_for_cleanup: false,
        }
    }

    fn waiting_for_cleanup(fiber_name: String, scheduled: bool) -> Self {
        Self {
            fiber_name,
            scheduled,
            waiting_for_cleanup: true,
        }
    }

    pub fn fiber_name(&self) -> &str {
        &self.fiber_name
    }

    pub fn is_scheduled(&self) -> bool {
        self.scheduled
    }

    pub fn is_waiting_for_cleanup(&self) -> bool {
        self.waiting_for_cleanup
    }
}

impl std::fmt::Display for ReloadDeferred {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.waiting_for_cleanup {
            write!(
                f,
                "fiber `{}` 的上一代后台清理尚未完成，重载已受理并推迟到清理归零后自动执行",
                self.fiber_name
            )
        } else if self.scheduled {
            write!(
                f,
                "fiber `{}` 的重入重载请求已受理并移交后台异步执行，无法在当前受管任务内等待新一代 apply() 结果",
                self.fiber_name
            )
        } else {
            write!(
                f,
                "fiber `{}` 的重入重载请求已更新目标状态，但当前线程无 Tokio 运行时，未能调度后台收敛",
                self.fiber_name
            )
        }
    }
}

impl std::error::Error for ReloadDeferred {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LifecyclePolicy {
    pub apply_timeout_ms: Option<u64>,
    pub drain_timeout_ms: Option<u64>,
    pub dispose_timeout_ms: Option<u64>,
}

impl LifecyclePolicy {
    pub fn new(
        apply_timeout_ms: Option<u64>,
        drain_timeout_ms: Option<u64>,
        dispose_timeout_ms: Option<u64>,
    ) -> std::result::Result<Self, String> {
        let policy = Self {
            apply_timeout_ms,
            drain_timeout_ms,
            dispose_timeout_ms,
        };
        policy.validate()?;
        Ok(policy)
    }

    pub(crate) fn validate(self) -> std::result::Result<(), String> {
        let fields = [
            ("apply_timeout_ms", self.apply_timeout_ms),
            ("drain_timeout_ms", self.drain_timeout_ms),
            ("dispose_timeout_ms", self.dispose_timeout_ms),
        ];
        for (name, value) in fields {
            if value == Some(0) {
                return Err(format!(
                    "LifecyclePolicy.{name} 不能为 0；不设上限请传 None，否则请给出正整数毫秒"
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CleanupErrorKind {
    DisposerPanic,
    HostCleanup,
    HostDispose,
    InternalCleanup,
    Timeout,
}

impl CleanupErrorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DisposerPanic => "disposer_panic",
            Self::HostCleanup => "host_cleanup",
            Self::HostDispose => "host_dispose",
            Self::InternalCleanup => "internal_cleanup",
            Self::Timeout => "timeout",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CleanupError {
    pub fiber: String,
    pub uid: u64,
    pub kind: CleanupErrorKind,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseStatus {
    Completed,
    CompletedWithErrors,
    TimedOut,
    Deferred,
}

impl CloseStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::CompletedWithErrors => "completed_with_errors",
            Self::TimedOut => "timed_out",
            Self::Deferred => "deferred",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CloseReport {
    pub status: CloseStatus,
    pub errors: Vec<CleanupError>,
    pub still_running: bool,
    pub elapsed: std::time::Duration,
}

pub struct BackgroundCleanupGuard {
    store: Arc<Store>,
    id: u64,
}

impl BackgroundCleanupGuard {
    pub(crate) fn new(store: Arc<Store>, id: u64) -> Self {
        Self { store, id }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }
}

impl Drop for BackgroundCleanupGuard {
    fn drop(&mut self) {
        self.store.finish_background_cleanup(self.id);
    }
}

struct UpdateSnapshot {
    config: Config,
    resolved: Config,
    volatile: crate::volatile::VolatileTable,
}

#[derive(Default)]
struct UpdateRollbackState {
    baseline: Option<(u64, UpdateSnapshot)>,
    in_flight: Vec<(u64, UpdateSnapshot)>,
    live_rev: u64,
}

struct UpdateChain {
    fiber: Arc<Fiber>,
    rev: u64,
    snapshot: Option<UpdateSnapshot>,
    settled: bool,
}

impl UpdateChain {
    fn mark_accepted(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = self.fiber.update_rollback.lock().unwrap();
        state.in_flight.retain(|(r, _)| *r != self.rev);
        if state.in_flight.is_empty() {
            state.baseline = None;
        } else if let Some(snap) = self.snapshot.take() {
            let replace_baseline = state
                .baseline
                .as_ref()
                .map(|(rev, _)| self.rev > *rev)
                .unwrap_or(true);
            if replace_baseline {
                state.baseline = Some((self.rev, snap));
            }
        }
    }

    fn mark_vetoed(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = self.fiber.update_rollback.lock().unwrap();
        let was_live = state.live_rev == self.rev;
        state.in_flight.retain(|(r, _)| *r != self.rev);
        if was_live {
            let candidate = match (state.in_flight.last(), state.baseline.as_ref()) {
                (Some((r1, s1)), Some((r2, s2))) => {
                    if r1 >= r2 {
                        Some((*r1, s1))
                    } else {
                        Some((*r2, s2))
                    }
                }
                (Some((r1, s1)), None) => Some((*r1, s1)),
                (None, Some((r2, s2))) => Some((*r2, s2)),
                (None, None) => None,
            }
            .map(|(target_rev, s)| {
                (
                    target_rev,
                    UpdateSnapshot {
                        config: s.config.clone(),
                        resolved: s.resolved.clone(),
                        volatile: s.volatile.clone(),
                    },
                )
            });
            if let Some((target_rev, snap)) = candidate {
                state.live_rev = target_rev;
                if !self.fiber.is_disposed() {
                    *self.fiber.config.lock().unwrap() = snap.config;
                    *self.fiber.resolved.lock().unwrap() = snap.resolved;
                    *self.fiber.volatile.lock().unwrap() = snap.volatile;
                }
            } else {
                state.live_rev = 0;
            }
        }
        if state.in_flight.is_empty() {
            state.baseline = None;
        }
    }
    fn cleanup_aborted(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = self.fiber.update_rollback.lock().unwrap();
        state.in_flight.retain(|(r, _)| *r != self.rev);
        if state.in_flight.is_empty() {
            state.baseline = None;
        }
    }
}

impl Drop for UpdateChain {
    fn drop(&mut self) {
        if !self.settled {
            self.cleanup_aborted();
        }
        self.fiber.finish_update_chain(self.rev);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SettleDisposition {
    Completed,
    Deferred,
    DeferredNoRuntime,
    WaitingForCleanup { scheduled: bool },
}

struct NativeTaskSlot {
    cancel: CancelToken,
    done: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

struct NativeTaskDone {
    fiber: Weak<Fiber>,
    id: u64,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for NativeTaskDone {
    fn drop(&mut self) {
        if let Some(fiber) = self.fiber.upgrade() {
            fiber.native_tasks.lock().unwrap().remove(&self.id);
        }
        if let Some(done) = self.done.take() {
            let _ = done.send(());
        }
    }
}

thread_local! {
    static CURRENT_EXECUTION_FIBERS: std::cell::RefCell<Vec<Weak<Fiber>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

struct ExecutionFrameGuard {
    prev_len: usize,
    _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for ExecutionFrameGuard {
    fn drop(&mut self) {
        let prev_len = self.prev_len;
        let _ = CURRENT_EXECUTION_FIBERS.try_with(|cell| {
            cell.borrow_mut().truncate(prev_len);
        });
    }
}

fn enter_execution_fiber(owner: Weak<Fiber>) -> ExecutionFrameGuard {
    let prev_len = CURRENT_EXECUTION_FIBERS.with(|cell| {
        let mut stack = cell.borrow_mut();
        let len = stack.len();
        stack.push(owner);
        len
    });
    ExecutionFrameGuard {
        prev_len,
        _not_send: std::marker::PhantomData,
    }
}

fn enter_execution_fibers(owners: &[Weak<Fiber>]) -> ExecutionFrameGuard {
    let prev_len = CURRENT_EXECUTION_FIBERS.with(|cell| {
        let mut stack = cell.borrow_mut();
        let len = stack.len();
        stack.extend(owners.iter().cloned());
        len
    });
    ExecutionFrameGuard {
        prev_len,
        _not_send: std::marker::PhantomData,
    }
}

pub(crate) fn snapshot_execution_fibers() -> Vec<Weak<Fiber>> {
    CURRENT_EXECUTION_FIBERS.with(|cell| cell.borrow().clone())
}

pub(crate) struct ExecutionFrameFuture<F> {
    fibers: Vec<Weak<Fiber>>,
    caller_uid: Option<u64>,
    correlation_id: Option<Arc<str>>,
    call_span_id: u64,
    inner: F,
}

impl<F> ExecutionFrameFuture<F> {
    pub(crate) fn with_fiber(fiber: Weak<Fiber>, inner: F) -> Self {
        Self {
            fibers: vec![fiber],
            caller_uid: None,
            correlation_id: None,
            call_span_id: 0,
            inner,
        }
    }

    pub(crate) fn inherited_with_span(
        fibers: Vec<Weak<Fiber>>,
        caller_uid: u64,
        correlation_id: Option<Arc<str>>,
        call_span_id: u64,
        inner: F,
    ) -> Self {
        Self {
            fibers,
            caller_uid: (caller_uid != 0).then_some(caller_uid),
            correlation_id,
            call_span_id,
            inner,
        }
    }
}

impl<F: std::future::Future + Unpin> std::future::Future for ExecutionFrameFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _fiber_guard = enter_execution_fibers(&this.fibers);
        let _caller_guard = this.caller_uid.map(crate::trace::enter_caller_uid);
        let _corr_guard = this
            .correlation_id
            .as_ref()
            .map(|cid| crate::trace::enter_correlation(Some(cid.clone())));
        let _span_guard =
            (this.call_span_id != 0).then(|| crate::trace::enter_call_span(this.call_span_id));
        Pin::new(&mut this.inner).poll(cx)
    }
}

fn current_execution_fibers() -> Vec<Arc<Fiber>> {
    CURRENT_EXECUTION_FIBERS.with(|cell| {
        cell.borrow()
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>()
    })
}

fn current_task_waited_by(target: &Arc<Fiber>) -> bool {
    let mut stack = current_execution_fibers();
    if stack.is_empty() {
        return false;
    }
    let target_ptr = Arc::as_ptr(target);
    let mut seen = HashSet::new();
    while let Some(fiber) = stack.pop() {
        let ptr = Arc::as_ptr(&fiber);
        if ptr == target_ptr {
            return true;
        }
        if !seen.insert(ptr as usize) {
            continue;
        }
        if let Some(parent) = fiber.parent_ctx().and_then(|ctx| ctx.fiber_opt()) {
            stack.push(parent);
        }
        let dep_impls: Vec<(Box<str>, Arc<Impl>)> = fiber
            .deps
            .lock()
            .unwrap()
            .iter()
            .map(|((_, k), v)| (k.clone(), v.clone()))
            .collect();
        for (name, dep) in dep_impls {
            if let Some(provider) = dep.fiber.upgrade() {
                if !fiber.is_cycle_blocked(&name) && !fiber.is_ancestor_of(&provider) {
                    stack.push(provider);
                }
            }
        }
        let committed_impls: Vec<(Box<str>, Arc<Impl>)> = fiber
            .committed
            .lock()
            .unwrap()
            .as_ref()
            .map(|view| {
                view.values()
                    .flat_map(|by_name| by_name.iter().map(|(k, v)| (k.clone(), v.clone())))
                    .collect()
            })
            .unwrap_or_default();
        for (name, dep) in committed_impls {
            if let Some(provider) = dep.fiber.upgrade() {
                if !Arc::ptr_eq(&provider, &fiber)
                    && !fiber.is_cycle_blocked(&name)
                    && !fiber.is_ancestor_of(&provider)
                {
                    stack.push(provider);
                }
            }
        }
    }
    false
}

struct ScopedTaskFuture {
    future: Option<BoxFuture<()>>,
    owner: Weak<Fiber>,
    correlation_id: Option<Arc<str>>,
    parent_call_id: u64,
    _done: NativeTaskDone,
}

impl std::future::Future for ScopedTaskFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(fut) = this.future.as_mut() else {
            return Poll::Ready(());
        };
        let _task_guard = enter_execution_fiber(this.owner.clone());
        let _corr_guard = this
            .correlation_id
            .as_ref()
            .map(|cid| crate::trace::enter_correlation(Some(cid.clone())));
        let _span_guard =
            (this.parent_call_id != 0).then(|| crate::trace::enter_call_span(this.parent_call_id));
        match fut.as_mut().poll(cx) {
            Poll::Ready(()) => {
                this.future = None;
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl EffectHandle {
    pub fn detach(self) {
        if let Some(owner) = self.owner.upgrade() {
            owner.remove_effect(self.id);
        }
    }

    pub fn into_disposable(self) -> Disposable {
        self.disposable
    }

    pub async fn run(self) {
        self.disposable.run().await;
    }
}

impl std::fmt::Debug for EffectHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EffectHandle")
            .field("id", &self.id)
            .finish()
    }
}

type HookTable = HashMap<Box<str>, Vec<(u64, Handler)>>;

type CommittedView = HashMap<RealmId, HashMap<Box<str>, Arc<Impl>>>;

#[derive(Default)]
struct UpdateQuiescence {
    active_chains: usize,
    replay_owed: bool,
    replay_scheduled: bool,
    disposed: bool,
}

struct EffectRegistration<'a> {
    fiber: &'a Fiber,
}

impl Drop for EffectRegistration<'_> {
    fn drop(&mut self) {
        let mut gate = self.fiber.effect_gate.lock().unwrap();
        gate.in_flight = gate.in_flight.saturating_sub(1);
        if gate.in_flight == 0 {
            drop(gate);
            self.fiber.effect_notify.notify_waiters();
        }
    }
}

pub struct Fiber {
    uid: AtomicU64,
    id: u64,
    host_label: Option<Arc<str>>,
    ancestor_ids: Arc<[u64]>,
    pub store: Arc<Store>,
    parent: Option<Ctx>,
    ctx: Mutex<Option<Ctx>>,
    ctx_weak: Mutex<Option<Weak<Context>>>,
    pub config: Mutex<Config>,
    resolved: Mutex<Config>,
    volatile: Mutex<crate::volatile::VolatileTable>,
    inject: Mutex<Inject>,
    optional_inject: Mutex<HashSet<Box<str>>>,
    inject_sealed: AtomicBool,
    pub runtime: Option<Arc<Runtime>>,
    #[allow(clippy::type_complexity)]
    deps: Mutex<HashMap<(RealmId, Box<str>), Arc<Impl>>>,
    committed: Mutex<Option<CommittedView>>,
    disposables: Mutex<Vec<EffectEntry>>,
    effect_sn: AtomicU64,
    parent_effect: Mutex<Option<EffectHandle>>,
    effect_gate: Mutex<EffectGate>,
    effect_notify: tokio::sync::Notify,
    native_tasks: Mutex<HashMap<u64, Arc<NativeTaskSlot>>>,
    native_task_sn: AtomicU64,
    dispose_tx: tokio::sync::watch::Sender<bool>,
    hooks: Mutex<HookTable>,
    hook_sn: AtomicU64,
    desired: Mutex<Option<u64>>,
    running: Mutex<Option<u64>>,
    error: Mutex<Option<Error>>,
    cleanup_errors: Mutex<Vec<(u64, CleanupError)>>,
    budgeted_dispose: AtomicBool,
    load_gen: AtomicU64,
    unload_drain_timed_out: AtomicBool,
    effect_bg_cleanups: AtomicUsize,
    effect_bg_notify: tokio::sync::Notify,
    cleanup_retry_scheduled: AtomicBool,
    unsupported_ancestor_logged: AtomicBool,
    cycle_blocked: Mutex<HashSet<Box<str>>>,
    revision: AtomicU64,
    update_rev: AtomicU64,
    committed_rev: Mutex<u64>,
    update_rollback: Mutex<UpdateRollbackState>,
    commit_gate: tokio::sync::Mutex<()>,
    quiescence: Mutex<UpdateQuiescence>,
    replay_gate: tokio::sync::Mutex<()>,
    updates_settled: tokio::sync::Notify,
    state: AtomicU8,
    in_flight_calls: AtomicUsize,
    in_flight_zero: tokio::sync::Notify,
    driver: tokio::sync::Mutex<()>,
}

impl Fiber {
    pub fn root(store: &Arc<Store>) -> Ctx {
        let ctx = Context::new_root(store.clone());
        let (dispose_tx, _) = tokio::sync::watch::channel(false);
        let fiber = Arc::new(Self {
            uid: AtomicU64::new(UID_ROOT),
            id: UID_ROOT,
            host_label: None,
            ancestor_ids: Arc::from([UID_ROOT]),
            store: store.clone(),
            parent: None,
            ctx: Mutex::new(None),
            ctx_weak: Mutex::new(Some(Arc::downgrade(&ctx))),
            config: Mutex::new(Config::Null),
            resolved: Mutex::new(Config::Null),
            volatile: Mutex::new(crate::volatile::VolatileTable::new()),
            inject: Mutex::new(Inject::default()),
            optional_inject: Mutex::new(HashSet::new()),
            inject_sealed: AtomicBool::new(true),
            runtime: None,
            deps: Mutex::new(HashMap::new()),
            committed: Mutex::new(Some(HashMap::new())),
            disposables: Mutex::new(Vec::new()),
            effect_sn: AtomicU64::new(1),
            parent_effect: Mutex::new(None),
            effect_gate: Mutex::new(EffectGate {
                closed: false,
                in_flight: 0,
                generation_cancel: CancelToken::new(),
            }),
            effect_notify: tokio::sync::Notify::new(),
            native_tasks: Mutex::new(HashMap::new()),
            native_task_sn: AtomicU64::new(1),
            dispose_tx,
            hooks: Mutex::new(HashMap::new()),
            hook_sn: AtomicU64::new(1),
            desired: Mutex::new(None),
            running: Mutex::new(None),
            error: Mutex::new(None),
            cleanup_errors: Mutex::new(Vec::new()),
            budgeted_dispose: AtomicBool::new(false),
            load_gen: AtomicU64::new(0),
            unload_drain_timed_out: AtomicBool::new(false),
            effect_bg_cleanups: AtomicUsize::new(0),
            effect_bg_notify: tokio::sync::Notify::new(),
            cleanup_retry_scheduled: AtomicBool::new(false),
            unsupported_ancestor_logged: AtomicBool::new(false),
            cycle_blocked: Mutex::new(HashSet::new()),
            revision: AtomicU64::new(0),
            update_rev: AtomicU64::new(0),
            committed_rev: Mutex::new(0),
            update_rollback: Mutex::new(UpdateRollbackState::default()),
            commit_gate: tokio::sync::Mutex::new(()),
            quiescence: Mutex::new(UpdateQuiescence::default()),
            replay_gate: tokio::sync::Mutex::new(()),
            updates_settled: tokio::sync::Notify::new(),
            state: AtomicU8::new(FiberState::Active as u8),
            in_flight_calls: AtomicUsize::new(0),
            in_flight_zero: tokio::sync::Notify::new(),
            driver: tokio::sync::Mutex::new(()),
        });
        ctx.attach_fiber(&fiber);
        ctx.attach_root_fiber(&fiber);
        store.bind_root_fiber(&fiber);
        ctx
    }

    pub(crate) fn new(
        parent: &Ctx,
        config: Config,
        inject: Inject,
        optional_inject: Vec<String>,
        runtime: Option<Arc<Runtime>>,
        store: &Arc<Store>,
        host_label: Option<Arc<str>>,
    ) -> Arc<Self> {
        let mut declare = parent.declarations();
        for (name, entry) in inject.0.iter() {
            if !entry.is_null() {
                declare = crate::scope::Scope::child(&declare, name.clone(), entry.clone());
            }
        }
        let mut optional_set: HashSet<Box<str>> = HashSet::new();
        for name in optional_inject {
            if !inject.contains(&name) {
                optional_set.insert(name.into_boxed_str());
            }
        }
        let parent = parent.detach_root_keepalive();
        let ctx = parent.extend_with(parent.intercept.clone(), declare);
        let (dispose_tx, _) = tokio::sync::watch::channel(false);
        let id = store.next_fiber_uid();
        let mut ancestors = Vec::with_capacity(4);
        ancestors.push(id);
        if let Some(parent_fiber) = parent.fiber_opt() {
            ancestors.extend_from_slice(&parent_fiber.ancestor_ids);
        } else {
            ancestors.push(UID_ROOT);
        }
        let fiber = Arc::new(Self {
            uid: AtomicU64::new(id),
            id,
            host_label,
            ancestor_ids: Arc::from(ancestors),
            store: store.clone(),
            parent: Some(parent.clone()),
            ctx: Mutex::new(None),
            ctx_weak: Mutex::new(None),
            config: Mutex::new(config),
            resolved: Mutex::new(Config::Null),
            volatile: Mutex::new(crate::volatile::VolatileTable::new()),
            inject: Mutex::new(inject),
            optional_inject: Mutex::new(optional_set),
            inject_sealed: AtomicBool::new(false),
            runtime: runtime.clone(),
            deps: Mutex::new(HashMap::new()),
            committed: Mutex::new(None),
            disposables: Mutex::new(Vec::new()),
            effect_sn: AtomicU64::new(1),
            parent_effect: Mutex::new(None),
            effect_gate: Mutex::new(EffectGate {
                closed: false,
                in_flight: 0,
                generation_cancel: CancelToken::new(),
            }),
            effect_notify: tokio::sync::Notify::new(),
            native_tasks: Mutex::new(HashMap::new()),
            native_task_sn: AtomicU64::new(1),
            dispose_tx,
            hooks: Mutex::new(HashMap::new()),
            hook_sn: AtomicU64::new(1),
            desired: Mutex::new(None),
            running: Mutex::new(None),
            error: Mutex::new(None),
            cleanup_errors: Mutex::new(Vec::new()),
            budgeted_dispose: AtomicBool::new(false),
            load_gen: AtomicU64::new(0),
            unload_drain_timed_out: AtomicBool::new(false),
            effect_bg_cleanups: AtomicUsize::new(0),
            effect_bg_notify: tokio::sync::Notify::new(),
            cleanup_retry_scheduled: AtomicBool::new(false),
            unsupported_ancestor_logged: AtomicBool::new(false),
            cycle_blocked: Mutex::new(HashSet::new()),
            revision: AtomicU64::new(0),
            update_rev: AtomicU64::new(0),
            committed_rev: Mutex::new(0),
            update_rollback: Mutex::new(UpdateRollbackState::default()),
            commit_gate: tokio::sync::Mutex::new(()),
            quiescence: Mutex::new(UpdateQuiescence::default()),
            replay_gate: tokio::sync::Mutex::new(()),
            updates_settled: tokio::sync::Notify::new(),
            state: AtomicU8::new(FiberState::Pending as u8),
            in_flight_calls: AtomicUsize::new(0),
            in_flight_zero: tokio::sync::Notify::new(),
            driver: tokio::sync::Mutex::new(()),
        });
        ctx.attach_fiber(&fiber);
        *fiber.ctx.lock().unwrap() = Some(ctx.clone());

        if let Some(runtime) = &runtime {
            if !store.register_fiber(runtime, &fiber) {
                fiber.fail_closed("plugin runtime was retired before mount".into());
                return fiber;
            }
            if let Some(parent_fiber) = parent.fiber_opt() {
                let this = Arc::downgrade(&fiber);
                let parent_weak = Arc::downgrade(&parent_fiber);
                match parent_fiber.try_effect_registered(move |_| {
                    Disposable::new(move || {
                        let this = this.upgrade();
                        let parent_budgeted = parent_weak
                            .upgrade()
                            .is_some_and(|parent| parent.budgeted_dispose.load(Ordering::SeqCst));
                        Box::pin(async move {
                            if let Some(this) = this {
                                if parent_budgeted {
                                    this.mark_budgeted_dispose();
                                }
                                this.dispose().await;
                            }
                        })
                    })
                }) {
                    Ok(registered) => {
                        *fiber.parent_effect.lock().unwrap() = Some(registered);
                    }
                    Err(err) => {
                        store.unregister_fiber(runtime, &fiber);
                        fiber.fail_closed(err);
                        return fiber;
                    }
                }
            } else {
                store.unregister_fiber(runtime, &fiber);
                fiber.fail_closed("cannot mount plugin on disposed parent context".into());
                return fiber;
            }
            if fiber.is_disposed() {
                return fiber;
            }
            store.fire_plugin(&fiber);
            fiber.inject_sealed.store(true, Ordering::Release);
            for name in fiber.inject_names() {
                fiber.check_impl(&name);
            }
            fiber.refresh_desired();
        }
        fiber
    }

    fn fail_closed(self: &Arc<Self>, err: Error) {
        self.mark_effects_closed();
        *self.error.lock().unwrap() = Some(err);
        self.set_state(FiberState::Failed);
        self.uid.store(UID_DISPOSED, Ordering::SeqCst);
        let old_ctx = self.ctx.lock().unwrap().take();
        drop(old_ctx);
    }

    pub fn uid(&self) -> u64 {
        self.uid.load(Ordering::SeqCst)
    }

    pub fn host_label(&self) -> Option<&str> {
        self.host_label.as_deref()
    }

    pub fn state(&self) -> FiberState {
        FiberState::from_u8(self.state.load(Ordering::SeqCst))
    }

    pub fn is_disposed(&self) -> bool {
        self.uid() == UID_DISPOSED
    }

    pub fn error(&self) -> Option<String> {
        self.error.lock().unwrap().as_ref().map(|e| e.to_string())
    }

    pub fn cleanup_error(&self) -> Option<String> {
        let errors = self.cleanup_errors.lock().unwrap();
        errors
            .iter()
            .find(|(_, err)| err.kind == CleanupErrorKind::InternalCleanup)
            .or_else(|| errors.first())
            .map(|(_, err)| err.message.clone())
    }

    pub fn cleanup_errors(&self) -> Vec<CleanupError> {
        self.cleanup_errors
            .lock()
            .unwrap()
            .iter()
            .map(|(_, err)| err.clone())
            .collect()
    }

    fn cleanup_errors_with_seq(&self) -> Vec<(u64, CleanupError)> {
        self.cleanup_errors.lock().unwrap().clone()
    }

    pub fn record_cleanup_error(&self, kind: CleanupErrorKind, message: impl Into<String>) {
        let _ = self.record_cleanup_error_with_seq(kind, message);
    }

    fn record_cleanup_error_with_seq(
        &self,
        kind: CleanupErrorKind,
        message: impl Into<String>,
    ) -> (u64, CleanupError) {
        let seq = self.store.next_cleanup_error_seq();
        let entry = CleanupError {
            fiber: self.name(),
            uid: self.id,
            kind,
            message: message.into(),
        };
        self.cleanup_errors
            .lock()
            .unwrap()
            .push((seq, entry.clone()));
        self.store
            .broadcast_cleanup_error(&self.ancestor_ids, seq, &entry);
        (seq, entry)
    }

    pub fn defer_background_cleanup(&self) -> BackgroundCleanupGuard {
        let latest_timeout = self
            .cleanup_errors
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(_, err)| err.kind == CleanupErrorKind::Timeout)
            .cloned();
        self.store.register_background_cleanup(
            self.ancestor_ids.clone(),
            self.name(),
            self.id,
            latest_timeout,
        )
    }

    pub(crate) fn defer_background_cleanup_without_error(&self) -> BackgroundCleanupGuard {
        self.store.register_background_cleanup(
            self.ancestor_ids.clone(),
            self.name(),
            self.id,
            None,
        )
    }

    pub fn pending_background_cleanups(&self) -> usize {
        self.store.pending_background_cleanups_under(self.id)
    }

    pub async fn wait_background_cleanups(&self) {
        self.store.wait_background_cleanups_under(self.id).await;
    }

    pub(crate) fn mark_budgeted_dispose(&self) {
        self.budgeted_dispose.store(true, Ordering::SeqCst);
    }

    pub fn should_offload_dispose(&self) -> bool {
        if self.store.lifecycle_policy().dispose_timeout_ms.is_some()
            || self.budgeted_dispose.load(Ordering::SeqCst)
        {
            return true;
        }
        let mut cursor = self.parent_ctx();
        while let Some(ctx) = cursor {
            if let Some(parent) = ctx.fiber_opt() {
                if parent.budgeted_dispose.load(Ordering::SeqCst) {
                    return true;
                }
                cursor = parent.parent_ctx();
            } else {
                cursor = ctx.parent.clone();
            }
        }
        false
    }

    pub fn config(&self) -> Config {
        self.config.lock().unwrap().clone()
    }

    pub fn resolved(&self) -> Config {
        self.resolved.lock().unwrap().clone()
    }

    pub fn volatile_paths(&self) -> Vec<String> {
        self.runtime
            .as_ref()
            .map(|runtime| runtime.plugin.volatile_paths())
            .unwrap_or_default()
    }

    pub fn volatile_ref(&self, path: &str) -> Option<Arc<crate::VolatileRef>> {
        self.volatile.lock().unwrap().get(path).cloned()
    }

    pub fn set_raw_config(&self, config: Config) {
        *self.config.lock().unwrap() = config;
    }

    pub fn commit_volatile(self: &Arc<Self>, candidate: Config) -> Vec<String> {
        if self.state() != FiberState::Active {
            return Vec::new();
        }
        let declared_paths = self
            .runtime
            .as_ref()
            .map(|r| r.plugin.volatile_paths())
            .unwrap_or_default();
        let _rb = self.update_rollback.lock().unwrap();
        *self.resolved.lock().unwrap() = candidate.clone();
        let mut table = self.volatile.lock().unwrap();
        let mut changed = Vec::new();
        let mut handled: HashSet<String> = HashSet::new();

        for path in &declared_paths {
            handled.insert(path.clone());
            let new_val = crate::path_value(&candidate, &crate::split_path(path)).cloned();
            match (table.get(path.as_str()).cloned(), new_val) {
                (Some(reference), Some(val)) => {
                    if reference.get() != val {
                        reference.commit(val);
                        changed.push(path.clone());
                    }
                }
                (Some(reference), None) => {
                    if reference.get() != Config::Null {
                        reference.commit(Config::Null);
                        changed.push(path.clone());
                    }
                }
                (None, Some(val)) => {
                    table.insert(path.clone().into_boxed_str(), crate::VolatileRef::new(val));
                    changed.push(path.clone());
                }
                (None, None) => {}
            }
        }
        for (path_key, reference) in table.iter() {
            let path = path_key.to_string();
            if handled.contains(&path) {
                continue;
            }
            match crate::path_value(&candidate, &crate::split_path(&path)) {
                Some(val) if reference.get() != *val => {
                    reference.commit(val.clone());
                    changed.push(path);
                }
                None if reference.get() != Config::Null => {
                    reference.commit(Config::Null);
                    changed.push(path);
                }
                _ => {}
            }
        }
        changed
    }

    pub async fn resolve_raw(self: &Arc<Self>, raw: &Config) -> Result<Config> {
        if self.is_disposed() {
            return Err("cannot resolve config on disposed fiber".into());
        }
        let Some(runtime) = self.runtime.clone() else {
            return Err("fiber 没有 runtime：无法解析配置".into());
        };
        let Some(ctx) = self.ctx_opt() else {
            return Err("cannot resolve config on disposed fiber".into());
        };
        self.store.resolve_config(&ctx, &runtime, raw.clone()).await
    }

    fn build_volatile_table(
        self: &Arc<Self>,
        resolved: &Config,
        runtime: &Arc<Runtime>,
    ) -> crate::volatile::VolatileTable {
        let paths = runtime.plugin.volatile_paths();
        if let Err(issue) = crate::validate_volatile_paths(&paths) {
            self.store.log(Level::Error, &self.name(), &issue);
            return crate::volatile::VolatileTable::new();
        }
        let mut table = crate::volatile::VolatileTable::new();
        for (path, value) in crate::values_at(resolved, &paths) {
            table.insert(path.into_boxed_str(), crate::VolatileRef::new(value));
        }
        table
    }

    pub fn running_epoch(&self) -> Option<u64> {
        *self.running.lock().unwrap()
    }

    pub fn desired_epoch(&self) -> Option<u64> {
        *self.desired.lock().unwrap()
    }

    pub fn ctx(&self) -> Ctx {
        self.ctx_opt()
            .expect("fiber is disposed: its context is gone")
    }

    pub fn pending_injects(&self) -> Vec<PendingInject> {
        let Some(ctx) = self.ctx_opt() else {
            return Vec::new();
        };
        let mut missing: Vec<String> = {
            let inject = self.inject.lock().unwrap();
            let deps = self.deps.lock().unwrap();
            let realm_for = |name: &str| self.store.realm_of(&ctx, name);
            inject
                .0
                .iter()
                .filter(|(name, _)| !deps.contains_key(&(realm_for(name), name.clone())))
                .map(|(name, _)| name.to_string())
                .collect()
        };
        missing.sort();
        missing.dedup();
        let mut pending = Vec::new();
        for name in missing {
            let related = self.store.related_service_keys(&name);
            let visible = self.store.visible_keys(&ctx, &related);
            let reason = if self.is_cycle_blocked(&name) {
                PendingReason::Cycle
            } else if self.store.lookup_visible(&ctx, &name).is_some() {
                PendingReason::ProviderNotReady
            } else if related.iter().any(|key| key == &name) {
                PendingReason::RealmMismatch
            } else if visible.iter().any(|key| key != &name) {
                PendingReason::VersionMismatch
            } else {
                PendingReason::Missing
            };
            pending.push(PendingInject {
                key: name,
                reason,
                related,
            });
        }
        pending
    }

    pub fn ctx_opt(&self) -> Option<Ctx> {
        let strong = self.ctx.lock().unwrap().clone();
        if strong.is_some() {
            return strong;
        }
        self.ctx_weak
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
    }

    pub fn parent_ctx(&self) -> Option<Ctx> {
        self.parent.clone()
    }

    pub fn is_ancestor_of(&self, other: &Arc<Fiber>) -> bool {
        self.id != other.id && other.ancestor_ids.contains(&self.id)
    }

    pub(crate) fn warn_ancestor_consumer(&self, consumer: &Arc<Fiber>) {
        if self
            .unsupported_ancestor_logged
            .swap(true, Ordering::SeqCst)
        {
            return;
        }
        self.store.log(
            Level::Warn,
            &self.name(),
            &format!(
                "生命周期支持范围外：提供者 <{}#{}> 的消费者 <{}#{}> 是它的祖先，跳过等待；\
                 提供者资源可能早于该消费者剩余的恢复栈关闭",
                self.name(),
                self.uid(),
                consumer.name(),
                consumer.uid()
            ),
        );
    }

    pub(crate) fn warn_teardown_cycle(&self, consumer: &Arc<Fiber>) {
        if self
            .unsupported_ancestor_logged
            .swap(true, Ordering::SeqCst)
        {
            return;
        }
        self.store.log(
            Level::Warn,
            &self.name(),
            &format!(
                "生命周期支持范围外：提供者 <{}#{}> 等待消费者 <{}#{}> 会沿所有权与服务依赖形成卸载等待环，跳过等待；\
                 提供者资源可能早于该消费者剩余的恢复栈关闭",
                self.name(),
                self.uid(),
                consumer.name(),
                consumer.uid()
            ),
        );
    }

    pub(crate) fn find_transitive_ancestor_consumer(
        self: &Arc<Self>,
        consumer: &Arc<Fiber>,
    ) -> Option<Arc<Fiber>> {
        let mut stack = vec![consumer.clone()];
        let mut visited = HashSet::new();
        while let Some(cur) = stack.pop() {
            if !visited.insert(cur.id) {
                continue;
            }
            if cur.is_ancestor_of(self) {
                return Some(cur);
            }
            for next in self.store.direct_dependents_of(&cur) {
                if !visited.contains(&next.id) {
                    stack.push(next);
                }
            }
        }
        None
    }

    pub(crate) fn detect_teardown_wait_cycle(
        self: &Arc<Self>,
        consumer: &Arc<Fiber>,
    ) -> Option<TeardownWaitCycle> {
        if let Some(ancestor) = self.find_transitive_ancestor_consumer(consumer) {
            return Some(TeardownWaitCycle::Ancestor(ancestor));
        }
        let all_fibers = self.store.all_registered_fibers();
        let mut stack = vec![consumer.clone()];
        let mut visited = HashSet::new();
        while let Some(cur) = stack.pop() {
            if !visited.insert(cur.id) {
                continue;
            }
            for candidate in &all_fibers {
                if cur.is_ancestor_of(candidate) {
                    if Arc::ptr_eq(candidate, self) {
                        return Some(TeardownWaitCycle::CrossSubtree(consumer.clone()));
                    }
                    if !visited.contains(&candidate.id) {
                        stack.push(candidate.clone());
                    }
                }
            }
            for dep in self.store.direct_dependents_of(&cur) {
                if cur.find_transitive_ancestor_consumer(&dep).is_some() {
                    continue;
                }
                if Arc::ptr_eq(&dep, self) {
                    return Some(TeardownWaitCycle::CrossSubtree(consumer.clone()));
                }
                if !visited.contains(&dep.id) {
                    stack.push(dep);
                }
            }
        }
        None
    }

    pub(crate) fn fiber_id(&self) -> u64 {
        self.id
    }

    pub(crate) fn unload_drain_timed_out(&self) -> bool {
        self.unload_drain_timed_out.load(Ordering::SeqCst)
    }

    pub(crate) fn has_recorded_dep_on(&self, provider: &Arc<Fiber>) -> bool {
        let cycle_blocked = self.cycle_blocked.lock().unwrap().clone();
        {
            let deps = self.deps.lock().unwrap();
            for ((_, name), impl_) in deps.iter() {
                if cycle_blocked.contains(name.as_ref()) {
                    continue;
                }
                if impl_
                    .fiber
                    .upgrade()
                    .is_some_and(|owner| Arc::ptr_eq(&owner, provider))
                {
                    return true;
                }
            }
        }
        {
            let committed = self.committed.lock().unwrap();
            if let Some(map) = committed.as_ref() {
                for realm_map in map.values() {
                    for (name, impl_) in realm_map {
                        if cycle_blocked.contains(name.as_ref()) {
                            continue;
                        }
                        if impl_
                            .fiber
                            .upgrade()
                            .is_some_and(|owner| Arc::ptr_eq(&owner, provider))
                        {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    pub(crate) fn committed_owned_with_realm(self: &Arc<Self>) -> Vec<(Box<str>, RealmId)> {
        let committed = self.committed.lock().unwrap();
        let Some(map) = committed.as_ref() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (realm, realm_map) in map {
            for (name, impl_) in realm_map {
                if impl_
                    .fiber
                    .upgrade()
                    .is_some_and(|owner| Arc::ptr_eq(&owner, self))
                {
                    out.push((name.clone(), *realm));
                }
            }
        }
        out
    }

    pub fn name(&self) -> String {
        if let Some(runtime) = &self.runtime {
            return runtime.name.to_string();
        }
        let mut cursor = self.parent_ctx();
        while let Some(ctx) = cursor {
            match ctx.fiber_opt() {
                Some(fiber) => {
                    if let Some(runtime) = &fiber.runtime {
                        return runtime.name.to_string();
                    }
                    cursor = fiber.parent_ctx();
                }
                None => cursor = ctx.parent.clone(),
            }
        }
        "root".to_string()
    }

    pub fn assert_active(&self) {
        assert!(
            !self.is_disposed(),
            "cannot create effect on inactive context"
        );
    }

    pub fn dep(&self, name: &str) -> Option<Arc<Impl>> {
        let realm = self
            .ctx_opt()
            .map(|ctx| self.store.realm_of(&ctx, name))
            .unwrap_or_else(|| self.store.default_realm(name));
        let deps = self.deps.lock().unwrap();
        deps.get(&(realm, name.into()))
            .or_else(|| {
                deps.iter()
                    .find(|((_, k), _)| k.as_ref() == name)
                    .map(|(_, v)| v)
            })
            .cloned()
    }

    pub(crate) fn set_dep(&self, name: Box<str>, impl_: Arc<Impl>) {
        let realm = impl_.realm;
        let old = {
            let _graph = self.store.dependency_lock.lock().unwrap();
            self.deps.lock().unwrap().insert((realm, name), impl_)
        };
        drop(old);
    }

    pub(crate) fn remove_dep(&self, name: &str, realm: RealmId) {
        self.remove_dependency(name, realm);
        self.refresh_desired();
    }

    fn remove_dependency(&self, name: &str, realm: RealmId) {
        let removed = {
            let _graph = self.store.dependency_lock.lock().unwrap();
            self.deps.lock().unwrap().remove(&(realm, name.into()))
        };
        drop(removed);
    }

    fn dependency_reaches(self: &Arc<Self>, target: *const Fiber) -> bool {
        let mut stack = vec![self.clone()];
        let mut seen = HashSet::new();
        while let Some(fiber) = stack.pop() {
            if Arc::as_ptr(&fiber) == target {
                return true;
            }
            if !seen.insert(Arc::as_ptr(&fiber) as usize) {
                continue;
            }
            let deps: Vec<Arc<Impl>> = fiber.deps.lock().unwrap().values().cloned().collect();
            for dep in deps {
                if let Some(owner) = dep.fiber.upgrade() {
                    stack.push(owner);
                }
            }
        }
        false
    }

    pub(crate) fn is_cycle_blocked(&self, name: &str) -> bool {
        self.cycle_blocked.lock().unwrap().contains(name)
    }

    fn block_cycle(&self, name: &str) -> bool {
        self.cycle_blocked.lock().unwrap().insert(name.into())
    }

    fn clear_cycle_blocked(&self, name: &str) {
        self.cycle_blocked.lock().unwrap().remove(name);
    }

    pub(crate) fn insert_dependency(&self, name: &str, impl_: Arc<Impl>) -> bool {
        let realm = impl_.realm;
        let key: (RealmId, Box<str>) = (realm, name.into());
        let removed = {
            let _graph = self.store.dependency_lock.lock().unwrap();
            if let Some(existing) = self.deps.lock().unwrap().get(&key) {
                if Arc::ptr_eq(existing, &impl_) {
                    return true;
                }
            }
            if let Some(provider) = impl_.fiber.upgrade() {
                if !std::ptr::eq(provider.as_ref(), self)
                    && provider.dependency_reaches(std::ptr::from_ref(self))
                {
                    let old = self.deps.lock().unwrap().remove(&key);
                    drop(_graph);
                    drop(old);
                    return false;
                }
            }
            self.deps.lock().unwrap().insert(key, impl_)
        };
        drop(removed);
        true
    }

    pub fn committed(&self, name: &str, realm: RealmId) -> Option<Arc<Impl>> {
        self.committed
            .lock()
            .unwrap()
            .as_ref()?
            .get(&realm)?
            .get(name)
            .cloned()
    }

    pub(crate) fn committed_insert(&self, name: Box<str>, impl_: Arc<Impl>) {
        if let Some(map) = self.committed.lock().unwrap().as_mut() {
            map.entry(impl_.realm).or_default().insert(name, impl_);
        }
    }

    pub(crate) fn committed_remove(&self, name: &str, realm: RealmId) {
        let removed = {
            let mut committed = self.committed.lock().unwrap();
            committed.as_mut().and_then(|map| {
                let removed = map
                    .get_mut(&realm)
                    .and_then(|realm_map| realm_map.remove(name));
                if map.get(&realm).is_some_and(HashMap::is_empty) {
                    map.remove(&realm);
                }
                removed
            })
        };
        drop(removed);
    }

    fn resnapshot(&self) {
        let snapshot = { self.deps.lock().unwrap().clone() };
        let mut view: CommittedView = HashMap::new();
        for ((realm, name), impl_) in snapshot {
            view.entry(realm).or_default().insert(name, impl_);
        }
        let old = self.committed.lock().unwrap().replace(view);
        drop(old);
    }

    pub fn declares_inject(&self, name: &str) -> bool {
        self.inject.lock().unwrap().contains(name)
    }

    pub fn declares_optional_inject(&self, name: &str) -> bool {
        self.optional_inject.lock().unwrap().contains(name)
    }

    pub fn add_inject(&self, name: &str) -> std::result::Result<(), String> {
        if self.inject_sealed.load(Ordering::Acquire) {
            return Err(format!(
                "fiber <{}#{}> 的依赖声明已在挂载阶段封闭，禁止运行期追加必需依赖 \"{name}\"",
                self.name(),
                self.uid()
            ));
        }
        let mut inject = self.inject.lock().unwrap();
        if !inject.contains(name) {
            inject.0.push((name.into(), Config::Null));
        }
        drop(inject);
        self.optional_inject.lock().unwrap().remove(name);
        Ok(())
    }

    pub fn inject_names(&self) -> Vec<String> {
        self.inject
            .lock()
            .unwrap()
            .0
            .iter()
            .map(|(n, _)| n.to_string())
            .collect()
    }

    pub fn add_optional_inject(&self, name: &str) -> std::result::Result<(), String> {
        if self.inject_sealed.load(Ordering::Acquire) {
            return Err(format!(
                "fiber <{}#{}> 的依赖声明已在挂载阶段封闭，禁止运行期追加可选依赖 \"{name}\"",
                self.name(),
                self.uid()
            ));
        }
        if self.declares_inject(name) {
            return Ok(());
        }
        self.optional_inject.lock().unwrap().insert(name.into());
        Ok(())
    }

    pub fn optional_inject_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .optional_inject
            .lock()
            .unwrap()
            .iter()
            .map(|name| name.to_string())
            .collect();
        names.sort();
        names
    }

    pub fn check_impl(&self, name: &str) {
        let Some(ctx) = self.ctx_opt() else { return };
        let realm = self.store.realm_of(&ctx, name);
        let impl_ = self.store.lookup(realm);
        let keep = match &impl_ {
            Some(impl_) => {
                let ready = impl_
                    .fiber
                    .upgrade()
                    .map(|f| f.state() == FiberState::Active)
                    .unwrap_or(false);
                if !ready {
                    false
                } else {
                    match impl_.check.clone() {
                        Some(check) => {
                            let value = impl_.get();
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                check(&value)
                            })) {
                                Ok(passed) => passed,
                                Err(payload) => {
                                    let reason = format!(
                                        "服务 \"{name}\" 的 Check 谓词 panic: {}",
                                        crate::panic_message(&*payload)
                                    );
                                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                        || {
                                            self.store.log(Level::Error, &self.name(), &reason);
                                        },
                                    ));
                                    false
                                }
                            }
                        }
                        None => true,
                    }
                }
            }
            None => false,
        };
        if keep {
            let impl_ = impl_.expect("keep implies a resolved implementation");
            if !self.insert_dependency(name, impl_.clone()) {
                if self.block_cycle(name) {
                    let provider = impl_
                        .fiber
                        .upgrade()
                        .map(|fiber| format!("<{}#{}>", fiber.name(), fiber.uid()))
                        .unwrap_or_else(|| "<已卸载的提供者>".to_string());
                    self.store.log(
                        Level::Error,
                        &self.name(),
                        &format!(
                            "检测到运行时服务依赖环：消费者 <{}#{}> 依赖 \"{name}\"（提供者 {provider}）\
                             会形成环，已拒绝这条依赖；消费者保持未满足",
                            self.name(),
                            self.uid()
                        ),
                    );
                }
            } else {
                self.clear_cycle_blocked(name);
            }
        } else {
            self.remove_dependency(name, realm);
        }
    }

    pub fn refresh_desired(&self) {
        if self.is_disposed() || self.runtime.is_none() {
            *self.desired.lock().unwrap() = None;
            return;
        }
        let inject = self.inject.lock().unwrap();
        let deps = self.deps.lock().unwrap();
        let ctx = self.ctx_opt();
        let mut hash = self
            .revision
            .load(Ordering::SeqCst)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut complete = true;
        for (name, _) in inject.0.iter() {
            let realm = ctx
                .as_ref()
                .map(|c| self.store.realm_of(c, name))
                .unwrap_or_else(|| self.store.default_realm(name));
            let found = deps.get(&(realm, name.clone())).or_else(|| {
                if ctx.is_none() {
                    deps.iter().find(|((_, k), _)| k == name).map(|(_, v)| v)
                } else {
                    None
                }
            });
            match found {
                Some(impl_) => {
                    hash = crate::mix(hash, impl_.provider_uid());
                    hash = crate::mix(hash, crate::fnv(name.as_bytes()));
                }
                None => {
                    complete = false;
                    break;
                }
            }
        }
        *self.desired.lock().unwrap() = if complete { Some(hash) } else { None };
    }

    pub fn effect<F>(self: &Arc<Self>, setup: F) -> Disposable
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        let state = self.state();
        assert!(
            state != FiberState::Disposed && state != FiberState::Unloading,
            "cannot create effect on inactive context"
        );
        let _registration = self.begin_effect().unwrap_or_else(|err| panic!("{err}"));
        let ctx = self
            .ctx_opt()
            .expect("fiber is disposed: its context is gone");
        self.track_effect(setup(ctx)).disposable
    }

    pub(crate) fn effect_result<F>(self: &Arc<Self>, setup: F) -> Result<Disposable>
    where
        F: FnOnce(Ctx) -> Result<Disposable> + Send + 'static,
    {
        let state = self.state();
        if state == FiberState::Disposed || state == FiberState::Unloading {
            return Err("cannot create effect on inactive context".into());
        }
        let _registration = self.begin_effect()?;
        let Some(ctx) = self.ctx_opt() else {
            return Err("fiber is disposed: its context is gone".into());
        };
        Ok(self.track_effect(setup(ctx)?).disposable)
    }

    pub fn try_effect<F>(self: &Arc<Self>, setup: F) -> Result<Disposable>
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        self.try_effect_registered(setup)
            .map(|handle| handle.disposable)
    }

    pub fn try_effect_handle<F>(self: &Arc<Self>, setup: F) -> Result<EffectHandle>
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        self.try_effect_registered(setup)
    }

    pub fn generation_cancel_token(&self) -> CancelToken {
        let gate = self
            .effect_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if gate.closed
            || self.is_disposed()
            || matches!(
                self.state(),
                FiberState::Disposed | FiberState::Unloading | FiberState::Failed
            )
        {
            if gate.generation_cancel.is_cancelled() {
                gate.generation_cancel.clone()
            } else {
                CancelToken::already_cancelled()
            }
        } else {
            gate.generation_cancel.clone()
        }
    }

    pub(crate) fn can_spawn_native_task(&self) -> bool {
        let gate = self
            .effect_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        !gate.closed
            && !self.is_disposed()
            && !matches!(
                self.state(),
                FiberState::Disposed | FiberState::Unloading | FiberState::Failed
            )
    }

    pub(crate) fn cancel_on_drop(&self) {
        self.mark_effects_closed();
        let tokens: Vec<CancelToken> = {
            let table = self
                .native_tasks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            table.values().map(|slot| slot.cancel.clone()).collect()
        };
        for token in tokens {
            token.cancel();
        }
    }

    pub(crate) fn drain_effects_for_drop(&self) -> Vec<Disposable> {
        let mut entries = {
            let mut list = self
                .disposables
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut *list)
        };
        let mut out = Vec::with_capacity(entries.len());
        while let Some(entry) = entries.pop() {
            if let Some(d) = entry.cell.lock().unwrap_or_else(|p| p.into_inner()).take() {
                out.push(d);
            }
        }
        out
    }

    pub(crate) fn clear_deps_for_drop(&self) {
        let old_deps = std::mem::take(&mut *self.deps.lock().unwrap_or_else(|p| p.into_inner()));
        let old_committed = self
            .committed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        let old_hooks = std::mem::take(&mut *self.hooks.lock().unwrap_or_else(|p| p.into_inner()));
        drop(old_deps);
        drop(old_committed);
        drop(old_hooks);
    }

    pub(crate) fn begin_in_flight_call(&self) {
        self.in_flight_calls.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn end_in_flight_call(&self) {
        if self.in_flight_calls.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.in_flight_zero.notify_waiters();
        }
    }

    async fn wait_in_flight_calls(&self, deadline: Option<tokio::time::Instant>) {
        loop {
            let notified = self.in_flight_zero.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight_calls.load(Ordering::Acquire) == 0 {
                return;
            }
            match deadline {
                Some(dl) => {
                    if tokio::time::timeout_at(dl, notified).await.is_err() {
                        return;
                    }
                }
                None => notified.await,
            }
        }
    }

    fn try_effect_registered<F>(self: &Arc<Self>, setup: F) -> Result<EffectHandle>
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        if matches!(self.state(), FiberState::Disposed | FiberState::Unloading) {
            return Err("cannot create effect on inactive context".into());
        }
        let _registration = self.begin_effect()?;
        let Some(ctx) = self.ctx_opt() else {
            return Err("fiber is disposed: its context is gone".into());
        };
        let inner = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| setup(ctx))).map_err(
            |payload| {
                format!(
                    "插件在 effect 建立期 panic: {}",
                    crate::panic_message(&*payload)
                )
            },
        )?;
        Ok(self.track_effect(inner))
    }

    fn begin_effect(&self) -> Result<EffectRegistration<'_>> {
        let mut gate = self.effect_gate.lock().unwrap();
        if gate.closed {
            return Err("cannot create effect on inactive context".into());
        }
        gate.in_flight += 1;
        Ok(EffectRegistration { fiber: self })
    }

    fn mark_effects_closed(&self) {
        let token = {
            let mut gate = self
                .effect_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            gate.closed = true;
            gate.generation_cancel.clone()
        };
        token.cancel();
    }

    async fn close_effects(&self) {
        self.mark_effects_closed();
        if self.effect_gate.lock().unwrap().in_flight == 0 {
            return;
        }
        loop {
            let notified = self.effect_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.effect_gate.lock().unwrap().in_flight == 0 {
                return;
            }
            notified.await;
        }
    }

    fn open_effects(&self) -> bool {
        let mut gate = self.effect_gate.lock().unwrap();
        if self.is_disposed() {
            return false;
        }
        gate.closed = false;
        if gate.generation_cancel.is_cancelled() {
            gate.generation_cancel = CancelToken::new();
        }
        true
    }

    fn track_effect(self: &Arc<Self>, inner: Disposable) -> EffectHandle {
        let cell: Arc<Mutex<Option<Disposable>>> = Arc::new(Mutex::new(Some(inner)));
        let id = self.effect_sn.fetch_add(1, Ordering::SeqCst);
        self.disposables.lock().unwrap().push(EffectEntry {
            id,
            cell: cell.clone(),
        });
        EffectHandle {
            disposable: effect_handle(Arc::downgrade(self), id, cell),
            owner: Arc::downgrade(self),
            id,
        }
    }

    fn remove_effect(&self, id: u64) {
        let mut list = self
            .disposables
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if list.last().is_some_and(|entry| entry.id == id) {
            list.pop();
        } else {
            list.retain(|entry| entry.id != id);
        }
    }

    pub fn effect_count(&self) -> usize {
        self.disposables.lock().unwrap().len()
    }

    pub fn scoped_task_count(&self) -> usize {
        self.native_tasks.lock().unwrap().len()
    }

    pub fn spawn_scoped<F, Fut>(
        self: &Arc<Self>,
        task: F,
    ) -> std::result::Result<CancelToken, SpawnScopedError>
    where
        F: FnOnce(CancelToken) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.spawn_scoped_inner(crate::trace::current_correlation_id(), task)
    }

    pub(crate) fn spawn_scoped_inner<F, Fut>(
        self: &Arc<Self>,
        correlation_id: Option<Arc<str>>,
        task: F,
    ) -> std::result::Result<CancelToken, SpawnScopedError>
    where
        F: FnOnce(CancelToken) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let handle =
            tokio::runtime::Handle::try_current().map_err(|_| SpawnScopedError::NoRuntime)?;
        let _registration = self
            .begin_effect()
            .map_err(|_| SpawnScopedError::InactiveFiber)?;
        if self.is_disposed()
            || matches!(
                self.state(),
                FiberState::Disposed | FiberState::Unloading | FiberState::Failed
            )
        {
            return Err(SpawnScopedError::InactiveFiber);
        }
        let cancel = CancelToken::new();
        let parent_call_id = crate::trace::current_call_id();
        let future = {
            let _guard = correlation_id
                .as_ref()
                .map(|cid| crate::trace::enter_correlation(Some(cid.clone())));
            let _span_guard =
                (parent_call_id != 0).then(|| crate::trace::enter_call_span(parent_call_id));
            task(cancel.clone())
        };
        let future: BoxFuture<()> = Box::pin(future);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let id = self.native_task_sn.fetch_add(1, Ordering::SeqCst);
        self.native_tasks.lock().unwrap().insert(
            id,
            Arc::new(NativeTaskSlot {
                cancel: cancel.clone(),
                done: Mutex::new(Some(done_rx)),
            }),
        );
        let done = NativeTaskDone {
            fiber: Arc::downgrade(self),
            id,
            done: Some(done_tx),
        };
        handle.spawn(ScopedTaskFuture {
            future: Some(future),
            owner: Arc::downgrade(self),
            correlation_id,
            parent_call_id,
            _done: done,
        });
        Ok(cancel)
    }

    pub(crate) fn spawn_native_task<F>(
        self: &Arc<Self>,
        cancel: CancelToken,
        future: F,
    ) -> Result<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| "原生后台任务必须在 tokio 运行时里启动".to_string())?;
        let _registration = self.begin_effect()?;
        if self.is_disposed()
            || matches!(
                self.state(),
                FiberState::Disposed | FiberState::Unloading | FiberState::Failed
            )
        {
            return Err("cannot create effect on inactive context".into());
        }
        let future: BoxFuture<()> = Box::pin(future);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let id = self.native_task_sn.fetch_add(1, Ordering::SeqCst);
        self.native_tasks.lock().unwrap().insert(
            id,
            Arc::new(NativeTaskSlot {
                cancel: cancel.clone(),
                done: Mutex::new(Some(done_rx)),
            }),
        );
        let done = NativeTaskDone {
            fiber: Arc::downgrade(self),
            id,
            done: Some(done_tx),
        };
        handle.spawn(ScopedTaskFuture {
            future: Some(future),
            owner: Arc::downgrade(self),
            correlation_id: None,
            parent_call_id: crate::trace::current_call_id(),
            _done: done,
        });
        Ok(())
    }

    async fn dispose_native_tasks(
        self: &Arc<Self>,
        budget: Option<std::time::Duration>,
        deadline: Option<tokio::time::Instant>,
    ) {
        let tasks: Vec<Arc<NativeTaskSlot>> = {
            let mut table = self.native_tasks.lock().unwrap();
            table.drain().map(|(_, slot)| slot).collect()
        };
        for task in &tasks {
            task.cancel.cancel();
        }
        let mut pending: Vec<tokio::sync::oneshot::Receiver<()>> = tasks
            .into_iter()
            .filter_map(|task| task.done.lock().unwrap().take())
            .collect();
        if pending.is_empty() {
            return;
        }
        let Some(deadline) = deadline.filter(|_| tokio::runtime::Handle::try_current().is_ok())
        else {
            for done in pending {
                let _ = done.await;
            }
            return;
        };
        let mut idx = 0usize;
        while idx < pending.len() {
            if tokio::time::timeout_at(deadline, &mut pending[idx])
                .await
                .is_err()
            {
                let leftover: Vec<_> = pending.drain(idx..).collect();
                let budget_ms = budget.map(|d| d.as_millis()).unwrap_or(0);
                let reason = format!(
                    "等待受管后台任务退出超时（预算 {budget_ms} ms，仍有 {} 条任务在后台运行）",
                    leftover.len()
                );
                self.record_cleanup_error(CleanupErrorKind::Timeout, reason.clone());
                self.store.log(Level::Error, &self.name(), &reason);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let guard = self.defer_background_cleanup();
                    handle.spawn(async move {
                        let _guard = guard;
                        for done in leftover {
                            let _ = done.await;
                        }
                    });
                }
                return;
            }
            idx += 1;
        }
    }

    pub(crate) fn push_hook(
        self: &Arc<Self>,
        name: &str,
        handler: Handler,
        prepend: bool,
    ) -> Disposable {
        let fiber = self.clone();
        let name_owned: Box<str> = name.into();
        self.effect(move |_| {
            let sn = fiber.hook_sn.fetch_add(1, Ordering::SeqCst);
            {
                let mut hooks = fiber.hooks.lock().unwrap();
                let list = hooks.entry(name_owned.clone()).or_default();
                if prepend {
                    list.insert(0, (sn, handler));
                } else {
                    list.push((sn, handler));
                }
            }
            let fiber2 = fiber.clone();
            let name2 = name_owned.clone();
            Disposable::sync(move || {
                let removed = {
                    let mut hooks = fiber2.hooks.lock().unwrap();
                    let mut removed = Vec::new();
                    if let Some(list) = hooks.get_mut(&name2) {
                        let mut i = 0;
                        while i < list.len() {
                            if list[i].0 == sn {
                                removed.push(list.remove(i));
                            } else {
                                i += 1;
                            }
                        }
                        if list.is_empty() {
                            hooks.remove(&name2);
                        }
                    }
                    removed
                };
                drop(removed);
            })
        })
    }

    pub(crate) fn own_hooks(&self, name: &str) -> Vec<Handler> {
        self.hooks
            .lock()
            .unwrap()
            .get(name)
            .map(|list| list.iter().map(|(_, handler)| handler.clone()).collect())
            .unwrap_or_default()
    }

    fn set_state(self: &Arc<Self>, next: FiberState) {
        let mut cur = self.state.load(Ordering::SeqCst);
        let prev = loop {
            let prev_state = FiberState::from_u8(cur);
            if prev_state == next {
                return;
            }
            if self.is_disposed() && !matches!(next, FiberState::Disposed | FiberState::Unloading) {
                return;
            }
            match self
                .state
                .compare_exchange(cur, next as u8, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => break prev_state,
                Err(actual) => cur = actual,
            }
        };
        self.emit_status(prev);
        if (prev == FiberState::Active) == (next == FiberState::Active) {
            return;
        }
        if let Some(ctx) = self.ctx_opt() {
            for (name, realm) in self.store.impls_owned_by_with_realm(self) {
                let _ = self.store.notify_realm(&[&name], &ctx, realm, false);
            }
        }
    }

    fn emit_status(self: &Arc<Self>, prev: FiberState) {
        let Some(ctx) = self.ctx_opt() else { return };
        let store = self.store.clone();
        let fiber = self.clone();
        let args: Args = vec![Dyn::shared(fiber), Dyn::new(prev)];
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move {
                store
                    .dispatch(Mode::Emit, "internal/status", &ctx, args, None, None)
                    .await;
            });
        }
    }

    pub fn settle(self: &Arc<Self>) -> crate::dyn_value::BoxFuture<()> {
        let fut = self.settle_inner();
        Box::pin(async move {
            let _ = fut.await;
        })
    }

    fn settle_inner(self: &Arc<Self>) -> crate::dyn_value::BoxFuture<SettleDisposition> {
        let this = self.clone();
        Box::pin(async move {
            if current_task_waited_by(&this) {
                return if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        this.settle().await;
                    });
                    SettleDisposition::Deferred
                } else {
                    SettleDisposition::DeferredNoRuntime
                };
            }
            let _guard = this.driver.lock().await;
            loop {
                if this.is_disposed() {
                    if this.state() == FiberState::Failed && this.ctx_opt().is_none() {
                        break;
                    }
                    if let Err(payload) = CatchPanic::new(this.unload()).await {
                        let reason = format!(
                            "生命周期清理任务 panic: {}",
                            crate::panic_message(&*payload)
                        );
                        this.record_cleanup_error(
                            CleanupErrorKind::InternalCleanup,
                            reason.clone(),
                        );
                        this.store.log(Level::Error, &this.name(), &reason);
                        this.recover_cleanup().await;
                    }
                    break;
                }
                if this.error.lock().unwrap().is_some() {
                    break;
                }
                if this.runtime.is_none() {
                    break;
                }
                let desired = *this.desired.lock().unwrap();
                let running = *this.running.lock().unwrap();
                if desired == running {
                    break;
                }
                if running.is_some() {
                    if let Err(payload) = CatchPanic::new(this.unload()).await {
                        let reason = format!(
                            "生命周期卸载任务 panic: {}",
                            crate::panic_message(&*payload)
                        );
                        this.record_cleanup_error(
                            CleanupErrorKind::InternalCleanup,
                            reason.clone(),
                        );
                        this.store.log(Level::Error, &this.name(), &reason);
                        *this.error.lock().unwrap() = Some(reason.into());
                        *this.running.lock().unwrap() = None;
                        this.close_effects().await;
                        this.dispose_native_tasks(None, None).await;
                        this.dispose_effects().await;
                        let old_committed = this.committed.lock().unwrap().take();
                        drop(old_committed);
                        this.set_state(FiberState::Failed);
                    }
                } else {
                    if this.pending_background_cleanups() > 0 {
                        let scheduled = this.schedule_cleanup_retry();
                        this.set_state(FiberState::Pending);
                        return SettleDisposition::WaitingForCleanup { scheduled };
                    }
                    this.load(desired.expect("desired is Some when running is None"))
                        .await;
                }
            }
            SettleDisposition::Completed
        })
    }

    fn schedule_cleanup_retry(self: &Arc<Self>) -> bool {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return false;
        };
        if self.cleanup_retry_scheduled.swap(true, Ordering::SeqCst) {
            return true;
        }
        let this = self.clone();
        handle.spawn(async move {
            this.wait_background_cleanups().await;
            this.cleanup_retry_scheduled.store(false, Ordering::SeqCst);
            if !this.is_disposed() {
                this.settle().await;
            }
        });
        true
    }

    async fn load(self: &Arc<Self>, epoch: u64) {
        let Some(runtime) = self.runtime.clone() else {
            return;
        };
        let gen = self.load_gen.fetch_add(1, Ordering::SeqCst) + 1;
        if !self.open_effects() {
            return;
        }
        self.set_state(FiberState::Loading);
        self.resnapshot();
        tokio::task::yield_now().await;
        if self.is_disposed() {
            return;
        }
        let Some(ctx) = self.ctx_opt() else { return };
        let (raw, loaded_rev) = {
            let rb = self.update_rollback.lock().unwrap();
            if !rb.in_flight.is_empty() {
                if let Some((base_rev, snap)) = &rb.baseline {
                    (snap.config.clone(), *base_rev)
                } else {
                    (self.config.lock().unwrap().clone(), rb.live_rev)
                }
            } else {
                (self.config.lock().unwrap().clone(), rb.live_rev)
            }
        };
        let resolve_fut = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _frame = enter_execution_fiber(Arc::downgrade(self));
            self.store.resolve_config(&ctx, &runtime, raw)
        })) {
            Ok(fut) => ExecutionFrameFuture::with_fiber(Arc::downgrade(self), fut),
            Err(payload) => {
                let reason = format!(
                    "插件配置解析或校验 panic: {}",
                    crate::panic_message(&*payload)
                );
                self.fail(&ctx, reason.into(), gen).await;
                return;
            }
        };
        let resolved = match CatchPanic::new(resolve_fut).await {
            Ok(Ok(config)) => config,
            Ok(Err(err)) => {
                self.fail(&ctx, err, gen).await;
                return;
            }
            Err(payload) => {
                let reason = format!(
                    "插件配置解析或校验 panic: {}",
                    crate::panic_message(&*payload)
                );
                self.fail(&ctx, reason.into(), gen).await;
                return;
            }
        };
        if self.is_disposed() {
            return;
        }
        let live_table = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _frame = enter_execution_fiber(Arc::downgrade(self));
            self.build_volatile_table(&resolved, &runtime)
        })) {
            Ok(table) => table,
            Err(payload) => {
                let reason = format!(
                    "插件 volatile_paths panic: {}",
                    crate::panic_message(&*payload)
                );
                self.fail(&ctx, reason.into(), gen).await;
                return;
            }
        };
        {
            let mut rb = self.update_rollback.lock().unwrap();
            *self.volatile.lock().unwrap() = live_table.clone();
            if rb.in_flight.is_empty() {
                *self.resolved.lock().unwrap() = resolved.clone();
            } else if let Some((rev, snap)) = rb.baseline.as_mut() {
                if *rev == loaded_rev {
                    snap.resolved = resolved.clone();
                    snap.volatile = live_table;
                }
            }
        }
        let apply = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _frame = enter_execution_fiber(Arc::downgrade(self));
            runtime.plugin.apply(ctx.clone(), resolved)
        })) {
            Ok(future) => ExecutionFrameFuture::with_fiber(Arc::downgrade(self), future),
            Err(payload) => {
                let reason = format!("插件 apply panic: {}", crate::panic_message(&*payload));
                self.fail(&ctx, reason.into(), gen).await;
                return;
            }
        };
        let apply_timeout = self
            .store
            .lifecycle_policy()
            .apply_timeout_ms
            .map(std::time::Duration::from_millis);
        let outcome = match apply_timeout.filter(|_| tokio::runtime::Handle::try_current().is_ok())
        {
            Some(limit) => match tokio::time::timeout(limit, CatchPanic::new(apply)).await {
                Ok(res) => res,
                Err(_) => {
                    let reason = format!("插件 apply 超时（预算 {} ms）", limit.as_millis());
                    self.fail(&ctx, reason.into(), gen).await;
                    return;
                }
            },
            None => CatchPanic::new(apply).await,
        };
        if self.is_disposed() {
            return;
        }
        match outcome {
            Ok(Ok(())) => {
                *self.error.lock().unwrap() = None;
                *self.running.lock().unwrap() = Some(epoch);
                self.set_state(FiberState::Active);
            }
            Ok(Err(err)) => self.fail(&ctx, err, gen).await,
            Err(payload) => {
                let reason = format!("插件 apply panic: {}", crate::panic_message(&*payload));
                self.fail(&ctx, reason.into(), gen).await;
            }
        }
    }

    async fn fail(self: &Arc<Self>, _ctx: &Ctx, err: Error, gen: u64) {
        self.store.log(Level::Error, &self.name(), &err.to_string());
        *self.error.lock().unwrap() = Some(err);
        *self.running.lock().unwrap() = None;
        let drain_budget = self
            .store
            .lifecycle_policy()
            .drain_timeout_ms
            .map(std::time::Duration::from_millis);
        let drain_deadline = drain_budget.map(|limit| tokio::time::Instant::now() + limit);
        self.close_effects().await;
        self.dispose_native_tasks(drain_budget, drain_deadline)
            .await;
        self.dispose_effects_for_fail(gen).await;
        if !self.is_disposed() {
            self.set_state(FiberState::Failed);
        }
    }

    async fn dispose_effects_bounded(
        self: &Arc<Self>,
        gen: u64,
        timeout_prefix: &str,
    ) -> std::result::Result<(), String> {
        let dispose_budget = self
            .store
            .lifecycle_policy()
            .dispose_timeout_ms
            .map(std::time::Duration::from_millis);
        let Some((limit, rt)) = dispose_budget.and_then(|limit| {
            tokio::runtime::Handle::try_current()
                .ok()
                .map(|rt| (limit, rt))
        }) else {
            self.dispose_effects().await;
            if self.load_gen.load(Ordering::SeqCst) == gen {
                let old_committed = self.committed.lock().unwrap().take();
                drop(old_committed);
            }
            return Ok(());
        };
        let mut entries = std::mem::take(&mut *self.disposables.lock().unwrap());
        if entries.is_empty() {
            if self.load_gen.load(Ordering::SeqCst) == gen {
                let old_committed = self.committed.lock().unwrap().take();
                drop(old_committed);
            }
            return Ok(());
        }
        entries.reverse();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let bg_guard = self.defer_background_cleanup_without_error();
        let bg_id = bg_guard.id();
        self.effect_bg_cleanups.fetch_add(1, Ordering::SeqCst);
        struct EffectBgGuard(Arc<Fiber>);
        impl Drop for EffectBgGuard {
            fn drop(&mut self) {
                if self.0.effect_bg_cleanups.fetch_sub(1, Ordering::SeqCst) == 1 {
                    self.0.effect_bg_notify.notify_waiters();
                }
            }
        }
        let effect_bg_guard = EffectBgGuard(self.clone());
        let this = self.clone();
        rt.spawn(async move {
            let _effect_bg = effect_bg_guard;
            this.run_disposable_entries(entries).await;
            if this.load_gen.load(Ordering::SeqCst) == gen {
                let old_committed = this.committed.lock().unwrap().take();
                drop(old_committed);
            }
            drop(bg_guard);
            let _ = done_tx.send(());
        });
        if tokio::time::timeout(limit, done_rx).await.is_err() {
            let reason = format!(
                "{timeout_prefix}（预算 {} ms），剩余恢复栈已移交后台继续执行",
                limit.as_millis()
            );
            let (seq, entry) =
                self.record_cleanup_error_with_seq(CleanupErrorKind::Timeout, reason.clone());
            self.store.set_background_cleanup_error(bg_id, seq, entry);
            self.store.log(Level::Error, &self.name(), &reason);
            return Err(reason);
        }
        Ok(())
    }

    async fn dispose_effects_for_fail(self: &Arc<Self>, gen: u64) {
        let _ = self
            .dispose_effects_bounded(gen, "装载失败回滚清理超时")
            .await;
    }

    fn is_disposed_quiescent(self: &Arc<Self>) -> bool {
        if !self.is_disposed() || self.state() != FiberState::Disposed {
            return false;
        }
        {
            let gate = self.effect_gate.lock().unwrap();
            if !gate.closed || gate.in_flight != 0 {
                return false;
            }
        }
        if self.effect_bg_cleanups.load(Ordering::SeqCst) != 0 {
            return false;
        }
        if !self.disposables.lock().unwrap().is_empty() {
            return false;
        }
        if !self.native_tasks.lock().unwrap().is_empty() {
            return false;
        }
        if self.committed.lock().unwrap().is_some() || self.running.lock().unwrap().is_some() {
            return false;
        }
        self.store.impls_owned_by_with_realm(self).is_empty()
    }

    async fn unload(self: &Arc<Self>) {
        if self.is_disposed_quiescent() {
            return;
        }
        self.unload_drain_timed_out.store(false, Ordering::SeqCst);
        self.set_state(FiberState::Unloading);
        let drain_budget = self
            .store
            .lifecycle_policy()
            .drain_timeout_ms
            .map(std::time::Duration::from_millis);
        let drain_deadline = drain_budget.map(|limit| tokio::time::Instant::now() + limit);
        self.close_effects().await;
        self.dispose_native_tasks(drain_budget, drain_deadline)
            .await;
        self.wait_for_dependents(drain_budget, drain_deadline).await;
        self.wait_in_flight_calls(drain_deadline).await;
        if self.is_disposed() {
            self.dispose_effects().await;
            self.wait_effect_background_cleanups().await;
            let old_committed = self.committed.lock().unwrap().take();
            drop(old_committed);
            *self.running.lock().unwrap() = None;
            self.set_state(FiberState::Disposed);
            return;
        }
        let gen = self.load_gen.load(Ordering::SeqCst);
        if self
            .dispose_effects_bounded(gen, "重载卸载旧代次清理超时")
            .await
            .is_err()
        {
            *self.running.lock().unwrap() = None;
            let next = if self.is_disposed() {
                FiberState::Disposed
            } else {
                FiberState::Pending
            };
            self.set_state(next);
            return;
        }
        *self.running.lock().unwrap() = None;
        let next = if self.is_disposed() {
            FiberState::Disposed
        } else {
            self.open_effects();
            if self.error.lock().unwrap().is_some() {
                FiberState::Failed
            } else {
                FiberState::Pending
            }
        };
        self.set_state(next);
    }

    async fn wait_for_dependents(
        self: &Arc<Self>,
        budget: Option<std::time::Duration>,
        deadline: Option<tokio::time::Instant>,
    ) {
        let Some(ctx) = self.ctx_opt() else { return };
        let mut to_wait: Vec<Arc<Fiber>> = Vec::new();
        let mut seen: HashSet<u64> = HashSet::new();
        let mut owned = self.store.impls_owned_by_with_realm(self);
        for item in self.committed_owned_with_realm() {
            if !owned.contains(&item) {
                owned.push(item);
            }
        }
        for (name, realm) in owned {
            let dependents = self.store.notify_realm(&[&name], &ctx, realm, false);
            for fiber in dependents {
                if Arc::ptr_eq(&fiber, self) || fiber.is_cycle_blocked(name.as_ref()) {
                    continue;
                }
                if let Some(cycle) = self.detect_teardown_wait_cycle(&fiber) {
                    match cycle {
                        TeardownWaitCycle::Ancestor(ancestor) => {
                            self.warn_ancestor_consumer(&ancestor);
                        }
                        TeardownWaitCycle::CrossSubtree(blocking) => {
                            self.warn_teardown_cycle(&blocking);
                        }
                    }
                    continue;
                }
                if seen.insert(fiber.id) {
                    to_wait.push(fiber);
                }
            }
        }
        if to_wait.is_empty() {
            return;
        }
        let Some(deadline) = deadline.filter(|_| tokio::runtime::Handle::try_current().is_ok())
        else {
            for fiber in to_wait {
                if fiber.is_disposed() {
                    fiber.wait_disposed().await;
                } else {
                    fiber.settle().await;
                }
            }
            return;
        };
        let mut iter = to_wait.into_iter();
        while let Some(fiber) = iter.next() {
            let mut wait_fut: BoxFuture<()> = if fiber.is_disposed() {
                let target = fiber.clone();
                Box::pin(async move { target.wait_disposed().await })
            } else {
                fiber.settle()
            };
            if tokio::time::timeout_at(deadline, &mut wait_fut)
                .await
                .is_err()
            {
                let rest: Vec<Arc<Fiber>> = iter.collect();
                self.unload_drain_timed_out.store(true, Ordering::SeqCst);
                let budget_ms = budget.map(|d| d.as_millis()).unwrap_or(0);
                let reason = format!(
                    "等待依赖者 <{}#{}> 卸载超时（预算 {budget_ms} ms，仍有 {} 个依赖者在后台清理）",
                    fiber.name(),
                    fiber.id,
                    rest.len() + 1
                );
                self.record_cleanup_error(CleanupErrorKind::Timeout, reason.clone());
                self.store.log(Level::Error, &self.name(), &reason);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let guard = self.defer_background_cleanup();
                    handle.spawn(async move {
                        let _guard = guard;
                        wait_fut.await;
                        for other in rest {
                            if other.is_disposed() {
                                other.wait_disposed().await;
                            } else {
                                other.settle().await;
                            }
                        }
                    });
                }
                return;
            }
        }
    }

    async fn wait_effect_background_cleanups(&self) {
        loop {
            let notified = self.effect_bg_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.effect_bg_cleanups.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }

    async fn dispose_effects(self: &Arc<Self>) {
        let name = self.name();
        loop {
            let Some(entry) = self.disposables.lock().unwrap().pop() else {
                break;
            };
            self.run_disposable_entry(&name, entry).await;
        }
    }

    async fn run_disposable_entries(self: &Arc<Self>, entries: Vec<EffectEntry>) {
        let name = self.name();
        for entry in entries {
            self.run_disposable_entry(&name, entry).await;
        }
    }

    async fn run_disposable_entry(self: &Arc<Self>, name: &str, entry: EffectEntry) {
        let Some(item) = entry.cell.lock().unwrap().take() else {
            return;
        };
        let owner = Arc::downgrade(self);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                if let Err(err) = handle
                    .spawn(ExecutionFrameFuture::with_fiber(
                        owner,
                        Box::pin(async move { item.run().await }),
                    ))
                    .await
                {
                    let reason = if err.is_panic() {
                        format!(
                            "disposer panicked: {}",
                            crate::panic_message(&*err.into_panic())
                        )
                    } else {
                        "disposer task was cancelled".to_string()
                    };
                    self.record_cleanup_error(CleanupErrorKind::DisposerPanic, reason.clone());
                    self.store.log(Level::Error, name, &reason);
                }
            }
            Err(_) => {
                if let Err(payload) = CatchPanic::new(ExecutionFrameFuture::with_fiber(
                    owner,
                    Box::pin(item.run()),
                ))
                .await
                {
                    let reason = format!("disposer panicked: {}", crate::panic_message(&*payload));
                    self.record_cleanup_error(CleanupErrorKind::DisposerPanic, reason.clone());
                    self.store.log(Level::Error, name, &reason);
                }
            }
        }
    }

    pub async fn restart(self: &Arc<Self>) -> Result<()> {
        if self.is_disposed() {
            return Err("cannot restart disposed fiber".into());
        }
        if self.runtime.is_none() {
            return Err("cannot restart root fiber".into());
        }
        let old_err = self.error.lock().unwrap().take();
        drop(old_err);
        self.revision.fetch_add(1, Ordering::SeqCst);
        self.refresh_desired();
        match self.settle_inner().await {
            SettleDisposition::Completed => {
                if self.is_disposed() {
                    return Err("cannot restart disposed fiber".into());
                }
                match self.error() {
                    Some(err) => Err(err.into()),
                    None => Ok(()),
                }
            }
            SettleDisposition::Deferred => Err(Box::new(ReloadDeferred::scheduled(self.name()))),
            SettleDisposition::DeferredNoRuntime => {
                Err(Box::new(ReloadDeferred::unscheduled(self.name())))
            }
            SettleDisposition::WaitingForCleanup { scheduled } => Err(Box::new(
                ReloadDeferred::waiting_for_cleanup(self.name(), scheduled),
            )),
        }
    }

    pub async fn restart_and_settle(self: &Arc<Self>) -> Result<()> {
        let dependents = self.store.direct_dependents_of(self);
        let res = self.restart().await;
        let post_dependents = self.store.direct_dependents_of(self);
        let mut seen = HashSet::new();
        for dep in dependents.into_iter().chain(post_dependents) {
            if seen.insert(dep.fiber_id()) && !dep.is_disposed() {
                dep.settle().await;
            }
        }
        res
    }

    pub async fn try_update_volatile(
        self: &Arc<Self>,
        config: &Config,
    ) -> Result<Option<Vec<String>>> {
        if self.is_disposed() || self.state() != FiberState::Active {
            return Ok(None);
        }
        let Some(runtime) = self.runtime.clone() else {
            return Ok(None);
        };
        let volatile_paths = runtime.plugin.volatile_paths();
        if volatile_paths.is_empty() || crate::validate_volatile_paths(&volatile_paths).is_err() {
            return Ok(None);
        }
        let epoch_before = self.running_epoch();
        let candidate = self.resolve_raw(config).await?;
        let _commit = self.commit_gate.lock().await;
        if self.state() != FiberState::Active || self.running_epoch() != epoch_before {
            return Ok(None);
        }
        let Some(ctx) = self.ctx_opt() else {
            return Ok(None);
        };
        let old_resolved = self.resolved.lock().unwrap().clone();
        let segments: Vec<Vec<String>> = volatile_paths
            .iter()
            .map(|p| crate::split_path(p))
            .collect();
        if !crate::equal_except_volatile(&old_resolved, &candidate, &segments) {
            return Ok(None);
        }
        let values =
            crate::volatile::diff_volatile_values(&old_resolved, &candidate, &volatile_paths);
        runtime.plugin.apply_volatile(&ctx, &values)?;
        self.set_raw_config(config.clone());
        let changed = self.commit_volatile(candidate);
        self.store.fire_commit(self, config, false);
        self.store.fire_commit_async(self, config, false).await;
        Ok(Some(changed))
    }

    pub async fn update(self: &Arc<Self>, config: Config) -> Result<()> {
        if self.try_update_volatile(&config).await?.is_some() {
            return Ok(());
        }
        self.update_with(config, false).await.map(|_| ())
    }

    pub async fn update_with(
        self: &Arc<Self>,
        config: Config,
        no_save: bool,
    ) -> Result<UpdateOutcome> {
        if self.is_disposed() {
            return Err("cannot update disposed fiber".into());
        }
        if self.runtime.is_none() {
            return Err("cannot update root fiber".into());
        }
        let my_rev = self.update_rev.fetch_add(1, Ordering::SeqCst) + 1;
        let mut resolved_for_loaded: Option<Config> = if self.running.lock().unwrap().is_some() {
            let Some(runtime) = self.runtime.clone() else {
                return Err("fiber 没有 runtime：无法解析配置".into());
            };
            let Some(ctx) = self.ctx_opt() else {
                return Err("cannot update disposed fiber".into());
            };
            Some(
                self.store
                    .resolve_config(&ctx, &runtime, config.clone())
                    .await?,
            )
        } else {
            None
        };

        let mut did_commit = false;
        let mut chain: Option<UpdateChain> = None;
        let resolved: Config;
        loop {
            let _commit = self.commit_gate.lock().await;
            if self.is_disposed() {
                return Err("cannot update disposed fiber".into());
            }
            let now_loaded = self.running.lock().unwrap().is_some();
            if now_loaded && resolved_for_loaded.is_none() {
                drop(_commit);
                let Some(runtime) = self.runtime.clone() else {
                    return Err("fiber 没有 runtime：无法解析配置".into());
                };
                let Some(ctx) = self.ctx_opt() else {
                    return Err("cannot update disposed fiber".into());
                };
                resolved_for_loaded = Some(
                    self.store
                        .resolve_config(&ctx, &runtime, config.clone())
                        .await?,
                );
                continue;
            }
            let current_resolved = resolved_for_loaded
                .clone()
                .unwrap_or_else(|| config.clone());
            let latest = {
                let mut committed_rev = self.committed_rev.lock().unwrap();
                if my_rev > *committed_rev {
                    *committed_rev = my_rev;
                    true
                } else {
                    false
                }
            };
            if latest {
                let new_volatile = if now_loaded {
                    self.runtime
                        .as_ref()
                        .map(|runtime| self.build_volatile_table(&current_resolved, runtime))
                } else {
                    None
                };
                let mut snap_for_chain = None;
                {
                    let mut rb = self.update_rollback.lock().unwrap();
                    let pre_commit = now_loaded.then(|| UpdateSnapshot {
                        config: self.config.lock().unwrap().clone(),
                        resolved: self.resolved.lock().unwrap().clone(),
                        volatile: self.volatile.lock().unwrap().clone(),
                    });
                    *self.config.lock().unwrap() = config.clone();
                    if now_loaded {
                        *self.resolved.lock().unwrap() = current_resolved.clone();
                        if let Some(table) = new_volatile {
                            *self.volatile.lock().unwrap() = table;
                        }
                        let snap = UpdateSnapshot {
                            config: config.clone(),
                            resolved: self.resolved.lock().unwrap().clone(),
                            volatile: self.volatile.lock().unwrap().clone(),
                        };
                        if rb.in_flight.is_empty() {
                            let base_rev = rb.live_rev;
                            rb.baseline = pre_commit.map(|s| (base_rev, s));
                        }
                        rb.in_flight.push((
                            my_rev,
                            UpdateSnapshot {
                                config: snap.config.clone(),
                                resolved: snap.resolved.clone(),
                                volatile: snap.volatile.clone(),
                            },
                        ));
                        rb.live_rev = my_rev;
                        snap_for_chain = Some(snap);
                    } else {
                        rb.live_rev = my_rev;
                        if !rb.in_flight.is_empty() {
                            rb.baseline = Some((
                                my_rev,
                                UpdateSnapshot {
                                    config: config.clone(),
                                    resolved: current_resolved.clone(),
                                    volatile: self.volatile.lock().unwrap().clone(),
                                },
                            ));
                        }
                    }
                }
                if let Some(snap) = snap_for_chain {
                    self.quiescence.lock().unwrap().active_chains += 1;
                    chain = Some(UpdateChain {
                        fiber: self.clone(),
                        rev: my_rev,
                        snapshot: Some(snap),
                        settled: false,
                    });
                }
                *self.error.lock().unwrap() = None;
                did_commit = true;
                self.store.fire_commit(self, &config, no_save);
                self.store.fire_commit_async(self, &config, no_save).await;
            }
            resolved = current_resolved;
            break;
        }
        if !did_commit {
            return Ok(UpdateOutcome::Superseded);
        }
        if self.is_disposed() {
            if let Some(mut chain) = chain {
                chain.mark_vetoed();
            }
            return Err("cannot update disposed fiber".into());
        }

        if let Some(mut chain) = chain {
            let Some(ctx) = self.ctx_opt() else {
                chain.mark_vetoed();
                return Err("cannot update disposed fiber".into());
            };
            let tail_resolved = resolved.clone();
            let tail: BoxFuture<Ret> = Box::pin(async move { Some(Dyn::new(tail_resolved)) });
            let args: Args = vec![
                Dyn::shared(self.clone()),
                Dyn::new(resolved.clone()),
                Dyn::new(no_save),
            ];
            let result = self
                .store
                .dispatch(
                    Mode::Waterfall,
                    INTERNAL_UPDATE,
                    &ctx,
                    args,
                    Some(tail),
                    None,
                )
                .await;
            if self.is_disposed() {
                chain.mark_vetoed();
                return Err("cannot update disposed fiber".into());
            }
            if result.is_none() {
                chain.mark_vetoed();
                return Ok(UpdateOutcome::Vetoed);
            }
            chain.mark_accepted();
        }

        if self.is_disposed() {
            return Err("cannot update disposed fiber".into());
        }
        self.revision.fetch_add(1, Ordering::SeqCst);
        self.refresh_desired();
        match self.settle_inner().await {
            SettleDisposition::Completed => {
                if self.is_disposed() {
                    return Err("cannot update disposed fiber".into());
                }
                match self.error() {
                    Some(err) => Err(err.into()),
                    None => Ok(UpdateOutcome::Restarted),
                }
            }
            SettleDisposition::Deferred => Err(Box::new(ReloadDeferred::scheduled(self.name()))),
            SettleDisposition::DeferredNoRuntime => {
                Err(Box::new(ReloadDeferred::unscheduled(self.name())))
            }
            SettleDisposition::WaitingForCleanup { scheduled } => Err(Box::new(
                ReloadDeferred::waiting_for_cleanup(self.name(), scheduled),
            )),
        }
    }

    pub async fn when_updates_settled(&self) {
        loop {
            let notified = self.updates_settled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let q = self.quiescence.lock().unwrap();
                if q.active_chains == 0 && !q.replay_owed && !q.replay_scheduled {
                    return;
                }
            }
            notified.await;
        }
    }

    fn finish_update_chain(self: &Arc<Self>, rev: u64) {
        let live_rev = self.update_rollback.lock().unwrap().live_rev;
        let disposed = self.is_disposed();
        let (should_schedule, should_notify) = {
            let mut q = self.quiescence.lock().unwrap();
            q.active_chains = q.active_chains.saturating_sub(1);
            if disposed || q.disposed {
                q.disposed = true;
                q.replay_owed = false;
            } else if rev < live_rev {
                q.replay_owed = true;
            }
            if q.active_chains == 0 {
                if q.replay_owed && !q.disposed && !q.replay_scheduled {
                    q.replay_scheduled = true;
                    (true, false)
                } else {
                    (false, !q.replay_scheduled)
                }
            } else {
                (false, false)
            }
        };
        if should_schedule {
            self.spawn_replay_task();
        } else if should_notify {
            self.updates_settled.notify_waiters();
        }
    }

    fn spawn_replay_task(self: &Arc<Self>) {
        let this = self.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    this.run_replay().await;
                });
            }
            Err(_) => {
                {
                    let mut q = self.quiescence.lock().unwrap();
                    q.replay_owed = false;
                    q.replay_scheduled = false;
                }
                self.updates_settled.notify_waiters();
            }
        }
    }

    async fn run_replay(self: &Arc<Self>) {
        struct ReplayScheduledGuard {
            fiber: Arc<Fiber>,
        }
        impl Drop for ReplayScheduledGuard {
            fn drop(&mut self) {
                let panicking = std::thread::panicking();
                let disposed = self.fiber.is_disposed();
                let should_reschedule = {
                    let mut q = self.fiber.quiescence.lock().unwrap();
                    q.replay_scheduled = false;
                    if panicking || disposed || q.disposed {
                        q.disposed |= disposed;
                        q.replay_owed = false;
                        false
                    } else if q.replay_owed && q.active_chains == 0 {
                        q.replay_scheduled = true;
                        true
                    } else {
                        false
                    }
                };
                if should_reschedule {
                    self.fiber.spawn_replay_task();
                } else {
                    self.fiber.updates_settled.notify_waiters();
                }
            }
        }
        let _guard = ReplayScheduledGuard {
            fiber: self.clone(),
        };
        let _gate = self.replay_gate.lock().await;
        loop {
            {
                let mut q = self.quiescence.lock().unwrap();
                if self.is_disposed() || q.disposed {
                    q.disposed = true;
                    q.replay_owed = false;
                    break;
                }
                if q.active_chains != 0 || !q.replay_owed {
                    break;
                }
                q.replay_owed = false;
            }
            let Some(ctx) = self.ctx_opt() else { break };
            if self.running.lock().unwrap().is_none() || self.is_disposed() {
                break;
            }
            let rev = self.update_rev.load(Ordering::SeqCst);
            let resolved = self.resolved.lock().unwrap().clone();
            let tail_resolved = resolved.clone();
            let tail: BoxFuture<Ret> = Box::pin(async move { Some(Dyn::new(tail_resolved)) });
            let args: Args = vec![
                Dyn::shared(self.clone()),
                Dyn::new(resolved),
                Dyn::new(true),
            ];
            let _ = self
                .store
                .dispatch(
                    Mode::Waterfall,
                    INTERNAL_UPDATE,
                    &ctx,
                    args,
                    Some(tail),
                    None,
                )
                .await;
            if self.update_rev.load(Ordering::SeqCst) == rev {
                break;
            }
            {
                let mut q = self.quiescence.lock().unwrap();
                if self.is_disposed() || q.disposed {
                    q.disposed = true;
                    q.replay_owed = false;
                    break;
                }
                q.replay_owed = true;
            }
        }
    }

    pub fn dispose(self: &Arc<Self>) -> crate::dyn_value::BoxFuture<()> {
        let this = self.clone();
        Box::pin(async move {
            let self_reentrant = current_task_waited_by(&this);
            let first = this.uid.swap(UID_DISPOSED, Ordering::SeqCst) != UID_DISPOSED;
            if first && !this.begin_dispose() {
                let _done = DisposeDone(this.clone());
                this.finish_dispose().await;
            }
            if !self_reentrant {
                this.wait_disposed().await;
            }
        })
    }

    pub fn dispose_with_report(
        self: &Arc<Self>,
        timeout: Option<std::time::Duration>,
    ) -> crate::dyn_value::BoxFuture<CloseReport> {
        let this = self.clone();
        Box::pin(async move {
            let started = std::time::Instant::now();
            let effective_timeout = timeout.or_else(|| {
                this.store
                    .lifecycle_policy()
                    .dispose_timeout_ms
                    .map(std::time::Duration::from_millis)
            });
            if effective_timeout.is_some() {
                this.mark_budgeted_dispose();
            }
            let collector = Arc::new(Mutex::new(Vec::<(u64, CleanupError)>::new()));
            this.store
                .attach_cleanup_collector(this.id, Arc::downgrade(&collector));

            let self_reentrant = current_task_waited_by(&this);
            let first = this.uid.swap(UID_DISPOSED, Ordering::SeqCst) != UID_DISPOSED;
            let pre_existing = this.cleanup_errors_with_seq();
            if first && !this.begin_dispose() {
                let _done = DisposeDone(this.clone());
                this.finish_dispose().await;
            }
            if self_reentrant {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let guard = this.defer_background_cleanup_without_error();
                    let target = this.clone();
                    handle.spawn(async move {
                        let _guard = guard;
                        target.wait_disposed().await;
                    });
                }
                let errors = merge_cleanup_errors(pre_existing, Vec::new(), &collector, false);
                return CloseReport {
                    status: CloseStatus::Deferred,
                    errors,
                    still_running: true,
                    elapsed: started.elapsed(),
                };
            }

            let wait_timed_out =
                match effective_timeout.filter(|_| tokio::runtime::Handle::try_current().is_ok()) {
                    Some(limit) => tokio::time::timeout(limit, this.wait_disposed())
                        .await
                        .is_err(),
                    None => {
                        this.wait_disposed().await;
                        false
                    }
                };
            if wait_timed_out {
                let limit_ms = effective_timeout.map(|d| d.as_millis()).unwrap_or(0);
                let reason = format!(
                    "等待 fiber `{}` 关闭超时（预算 {limit_ms} ms），后台清理仍在进行",
                    this.name()
                );
                this.record_cleanup_error(CleanupErrorKind::Timeout, reason.clone());
                this.store.log(Level::Error, &this.name(), &reason);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let guard = this.defer_background_cleanup();
                    let target = this.clone();
                    handle.spawn(async move {
                        let _guard = guard;
                        target.wait_disposed().await;
                    });
                }
            }
            let (bg_count, bg_errors) = this.store.background_cleanups_snapshot_under(this.id);
            let still_running = wait_timed_out || bg_count > 0;
            let errors = merge_cleanup_errors(pre_existing, bg_errors, &collector, still_running);
            let status = if still_running {
                CloseStatus::TimedOut
            } else if !errors.is_empty() {
                CloseStatus::CompletedWithErrors
            } else {
                CloseStatus::Completed
            };
            CloseReport {
                status,
                errors,
                still_running,
                elapsed: started.elapsed(),
            }
        })
    }

    pub(crate) fn is_current_task_waited_by(self: &Arc<Self>) -> bool {
        current_task_waited_by(self)
    }

    fn begin_dispose(self: &Arc<Self>) -> bool {
        self.mark_effects_closed();
        let notify_quiesce = {
            let mut q = self.quiescence.lock().unwrap();
            q.disposed = true;
            q.replay_owed = false;
            q.active_chains == 0 && !q.replay_scheduled
        };
        if notify_quiesce {
            self.updates_settled.notify_waiters();
        }
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.store.fire_plugin(self);
        })) {
            let reason = format!(
                "dispose 阶段 on_plugin 观察者 panic: {}",
                crate::panic_message(&*payload)
            );
            self.record_cleanup_error(CleanupErrorKind::InternalCleanup, reason.clone());
            self.store.log(Level::Error, &self.name(), &reason);
        }
        *self.desired.lock().unwrap() = None;
        *self.error.lock().unwrap() = None;
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.set_state(FiberState::Disposed);
        })) {
            let reason = format!(
                "生命周期状态迁移 panic: {}",
                crate::panic_message(&*payload)
            );
            self.record_cleanup_error(CleanupErrorKind::InternalCleanup, reason.clone());
            self.store.log(Level::Error, &self.name(), &reason);
        }

        let cleanup = self.clone();
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move {
                cleanup.supervise_cleanup().await;
            });
            true
        } else {
            false
        }
    }

    async fn supervise_cleanup(self: &Arc<Self>) {
        let _done = DisposeDone(self.clone());
        let cleanup = self.clone();
        if let Err(err) = tokio::spawn(async move { cleanup.finish_dispose().await }).await {
            let reason = if err.is_panic() {
                "生命周期清理任务 panic".to_string()
            } else {
                "生命周期清理任务被取消".to_string()
            };
            self.record_cleanup_error(CleanupErrorKind::InternalCleanup, reason.clone());
            self.store.log(Level::Error, &self.name(), &reason);
            self.recover_cleanup().await;
        }
    }

    async fn finish_dispose(self: &Arc<Self>) {
        self.settle().await;
        self.store.fire_plugin_dispose_async(self).await;
        self.set_state(FiberState::Disposed);
        self.clear_context();
    }

    async fn recover_cleanup(self: &Arc<Self>) {
        if tokio::runtime::Handle::try_current().is_ok() {
            if tokio::time::timeout(std::time::Duration::from_secs(1), self.close_effects())
                .await
                .is_err()
            {
                let reason = "清理兜底等待 effect setup 超时".to_string();
                self.record_cleanup_error(CleanupErrorKind::Timeout, reason.clone());
                self.store.log(Level::Error, &self.name(), &reason);
            }
        } else {
            self.close_effects().await;
        }
        self.dispose_native_tasks(None, None).await;
        let drain = self.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            if let Err(err) = handle
                .spawn(async move { drain.dispose_effects().await })
                .await
            {
                let reason = if err.is_panic() {
                    "清理兜底排水 panic".to_string()
                } else {
                    "清理兜底排水被取消".to_string()
                };
                self.record_cleanup_error(CleanupErrorKind::InternalCleanup, reason.clone());
                self.store.log(Level::Error, &self.name(), &reason);
            }
        } else {
            drain.dispose_effects().await;
        }
        let old_committed = self.committed.lock().unwrap().take();
        drop(old_committed);
        *self.running.lock().unwrap() = None;
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.set_state(FiberState::Disposed);
        })) {
            let reason = format!(
                "清理兜底状态迁移 panic: {}",
                crate::panic_message(&*payload)
            );
            self.record_cleanup_error(CleanupErrorKind::InternalCleanup, reason.clone());
            self.store.log(Level::Error, &self.name(), &reason);
        }
        self.clear_context();
    }

    pub(crate) fn clear_context(&self) {
        let old_ctx = self.ctx.lock().unwrap().take();
        let old_weak = self.ctx_weak.lock().unwrap().take();
        drop(old_ctx);
        drop(old_weak);
    }

    pub(crate) async fn wait_disposed(self: &Arc<Self>) {
        let mut rx = self.dispose_tx.subscribe();
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
}

struct DisposeDone(Arc<Fiber>);

impl Drop for DisposeDone {
    fn drop(&mut self) {
        if let Some(handle) = self.0.parent_effect.lock().unwrap().take() {
            handle.detach();
        }
        if let Some(runtime) = &self.0.runtime {
            self.0.store.unregister_fiber(runtime, &self.0);
        }
        self.0.dispose_tx.send_replace(true);
    }
}

fn merge_cleanup_errors(
    pre_existing: Vec<(u64, CleanupError)>,
    bg_errors: Vec<(u64, CleanupError)>,
    collector: &Arc<Mutex<Vec<(u64, CleanupError)>>>,
    include_synthetic_bg: bool,
) -> Vec<CleanupError> {
    let collected = collector.lock().unwrap().clone();
    let mut numbered: Vec<(u64, CleanupError)> = Vec::new();
    let mut synthetic: Vec<CleanupError> = Vec::new();
    for (seq, err) in pre_existing.into_iter().chain(collected).chain(bg_errors) {
        if seq == 0 {
            synthetic.push(err);
        } else {
            numbered.push((seq, err));
        }
    }
    numbered.sort_by_key(|(seq, _)| *seq);
    numbered.dedup_by_key(|(seq, _)| *seq);
    let mut out: Vec<CleanupError> = numbered.into_iter().map(|(_, err)| err).collect();
    if include_synthetic_bg {
        for err in synthetic {
            let covered = out.iter().any(|existing| {
                existing.uid == err.uid && existing.kind == CleanupErrorKind::Timeout
            });
            if !covered {
                out.push(err);
            }
        }
    }
    out
}

fn effect_handle(owner: Weak<Fiber>, id: u64, cell: Arc<Mutex<Option<Disposable>>>) -> Disposable {
    Disposable::new(move || {
        let taken = cell.lock().unwrap().take();
        if let Some(owner) = owner.upgrade() {
            owner.remove_effect(id);
        }
        Box::pin(async move {
            if let Some(disposable) = taken {
                disposable.run().await;
            }
        })
    })
}

pub(crate) struct CatchPanic<F>(Pin<Box<F>>);

impl<F> CatchPanic<F> {
    pub(crate) fn new(inner: F) -> Self {
        Self(Box::pin(inner))
    }
}

impl<F: std::future::Future> std::future::Future for CatchPanic<F> {
    type Output = std::result::Result<F::Output, Box<dyn Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let slot = &mut self.get_mut().0;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| slot.as_mut().poll(cx))) {
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}
