#![allow(clippy::missing_const_for_thread_local)]

use crate::dyn_value::{BoxFuture, Config, Disposable};
use crate::event::Handler;
use crate::store::{Impl, RealmId, Store};
use crate::sync::Mutex;
use crate::CancelToken;
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::Poll;

use super::Fiber;

/// 宿主根 fiber 的固定 UID。
pub const UID_ROOT: u64 = 0;
/// 已处置上下文的哨兵 UID（所有鉴权策略对此恒为 fail-closed）。
pub const UID_DISPOSED: u64 = u64::MAX;

pub(crate) enum TeardownWaitCycle {
    Ancestor(Arc<Fiber>),
    CrossSubtree(Arc<Fiber>),
}

/// Fiber 生命周期状态；[`FiberState::Disposed`] 为严格吸收态（仅允许内部卸载收尾路径，拒绝任何重新激活）。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FiberState {
    /// 正在等待声明的必选依赖就绪。
    Pending = 0,
    /// 正在执行插件 `apply`。
    Loading = 1,
    /// 已就绪并对外提供服务。
    Active = 2,
    /// `apply` 失败或依赖校验未通过。
    Failed = 3,
    /// 正在按 LIFO 逆序排空消费者、在途调用与 `effect`。
    Unloading = 4,
    /// 已彻底释放（严格吸收终态）。
    Disposed = 5,
}

/// 插件停留在 [`FiberState::Pending`] 时的精确缺失依赖原因。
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
    pub(super) fn from_u8(v: u8) -> Self {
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

pub(super) struct EffectGate {
    pub(super) blocking: crate::blocking::BlockingGroup,
    pub(super) closed: bool,
    pub(super) in_flight: usize,
    pub(super) generation_cancel: CancelToken,
}

pub(super) struct EffectEntry {
    pub(super) id: u64,
    pub(super) cell: Arc<Mutex<Option<Disposable>>>,
}

pub struct EffectHandle {
    pub(super) disposable: Disposable,
    pub(super) owner: Weak<Fiber>,
    pub(super) id: u64,
}

/// [`Ctx::spawn_scoped`](crate::Context::spawn_scoped) 启动受管后台任务失败的错误类型。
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
    pub(super) fn scheduled(fiber_name: String) -> Self {
        Self {
            fiber_name,
            scheduled: true,
            waiting_for_cleanup: false,
        }
    }

    pub(super) fn unscheduled(fiber_name: String) -> Self {
        Self {
            fiber_name,
            scheduled: false,
            waiting_for_cleanup: false,
        }
    }

    pub(super) fn waiting_for_cleanup(fiber_name: String, scheduled: bool) -> Self {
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
    pub(super) store: Arc<Store>,
    pub(super) id: u64,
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

pub(super) struct UpdateSnapshot {
    pub(super) config: Config,
    pub(super) resolved: Config,
    pub(super) volatile: crate::volatile::VolatileTable,
}

#[derive(Default)]
pub(super) struct UpdateRollbackState {
    pub(super) baseline: Option<(u64, UpdateSnapshot)>,
    pub(super) in_flight: Vec<(u64, UpdateSnapshot)>,
    pub(super) live_rev: u64,
}

pub(super) struct UpdateChain {
    pub(super) fiber: Arc<Fiber>,
    pub(super) rev: u64,
    pub(super) snapshot: Option<UpdateSnapshot>,
    pub(super) settled: bool,
}

impl UpdateChain {
    pub(super) fn mark_accepted(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = self.fiber.update_rollback.lock();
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

    pub(super) fn mark_vetoed(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = self.fiber.update_rollback.lock();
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
                    *self.fiber.config.lock() = snap.config;
                    *self.fiber.resolved.lock() = snap.resolved;
                    *self.fiber.volatile.lock() = snap.volatile;
                }
            } else {
                state.live_rev = 0;
            }
        }
        if state.in_flight.is_empty() {
            state.baseline = None;
        }
    }
    pub(super) fn cleanup_aborted(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut state = self.fiber.update_rollback.lock();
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
pub(super) enum SettleDisposition {
    Completed,
    Deferred,
    DeferredNoRuntime,
    WaitingForCleanup { scheduled: bool },
}

pub(super) struct NativeTaskSlot {
    pub(super) cancel: CancelToken,
    pub(super) done: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

pub(super) struct NativeTaskDone {
    pub(super) fiber: Weak<Fiber>,
    pub(super) id: u64,
    pub(super) done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for NativeTaskDone {
    fn drop(&mut self) {
        if let Some(fiber) = self.fiber.upgrade() {
            fiber.native_tasks.lock().remove(&self.id);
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

pub(super) struct ExecutionFrameGuard {
    pub(super) prev_len: usize,
    pub(super) _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for ExecutionFrameGuard {
    fn drop(&mut self) {
        let prev_len = self.prev_len;
        let _ = CURRENT_EXECUTION_FIBERS.try_with(|cell| {
            cell.borrow_mut().truncate(prev_len);
        });
    }
}

pub(super) fn enter_execution_fiber(owner: Weak<Fiber>) -> ExecutionFrameGuard {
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

pub(super) fn enter_execution_fibers(owners: &[Weak<Fiber>]) -> ExecutionFrameGuard {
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
    pub(super) fibers: Vec<Weak<Fiber>>,
    pub(super) caller_uid: Option<u64>,
    pub(super) correlation_id: Option<Arc<str>>,
    pub(super) call_span_id: u64,
    pub(super) inner: F,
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

pub(super) fn current_execution_fibers() -> Vec<Arc<Fiber>> {
    CURRENT_EXECUTION_FIBERS.with(|cell| {
        cell.borrow()
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>()
    })
}

pub(super) fn current_task_waited_by(target: &Arc<Fiber>) -> bool {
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

pub(super) struct ScopedTaskFuture {
    pub(super) future: Option<BoxFuture<()>>,
    pub(super) owner: Weak<Fiber>,
    pub(super) correlation_id: Option<Arc<str>>,
    pub(super) parent_call_id: u64,
    pub(super) _done: NativeTaskDone,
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

pub(super) type HookTable = HashMap<Box<str>, Vec<(u64, Handler)>>;

pub(super) type CommittedView = HashMap<RealmId, HashMap<Box<str>, Arc<Impl>>>;

#[derive(Default)]
pub(super) struct UpdateQuiescence {
    pub(super) active_chains: usize,
    pub(super) replay_owed: bool,
    pub(super) replay_scheduled: bool,
    pub(super) disposed: bool,
}

pub(super) struct EffectRegistration<'a> {
    pub(super) fiber: &'a Fiber,
}

impl Drop for EffectRegistration<'_> {
    fn drop(&mut self) {
        let mut gate = self.fiber.effect_gate.lock();
        gate.in_flight = gate.in_flight.saturating_sub(1);
        if gate.in_flight == 0 {
            drop(gate);
            self.fiber.effect_notify.notify_waiters();
        }
    }
}
