#![allow(clippy::missing_const_for_thread_local)]

use crate::dyn_value::{Config, Disposable, Error, Result};
use crate::store::{Impl, Inject, Level, RealmId, Runtime, Store};
use crate::sync::Mutex;
use crate::{CancelToken, Context, Ctx};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

mod effects;
mod lifecycle;
mod teardown;
mod types;

pub(crate) use teardown::CatchPanic;
pub(crate) use types::{snapshot_execution_fibers, ExecutionFrameFuture, TeardownWaitCycle};
pub use types::{
    BackgroundCleanupGuard, CleanupError, CleanupErrorKind, CloseReport, CloseStatus, EffectHandle,
    FiberState, LifecyclePolicy, PendingInject, PendingReason, ReloadDeferred, SpawnScopedError,
    UpdateOutcome, UID_DISPOSED, UID_ROOT,
};
use types::{
    CommittedView, EffectEntry, EffectGate, HookTable, NativeTaskSlot, UpdateQuiescence,
    UpdateRollbackState,
};

pub(super) const STATE_MASK: u8 = 0x7F;
pub(super) const DISPOSING_BIT: u8 = 0x80;

pub struct Fiber {
    pub(super) uid: AtomicU64,
    pub(super) id: u64,
    pub(super) host_label: Option<Arc<str>>,
    pub(super) ancestor_ids: Arc<[u64]>,
    pub store: Arc<Store>,
    pub(super) parent: Option<Ctx>,
    pub(super) ctx: Mutex<Option<Ctx>>,
    pub(super) ctx_weak: Mutex<Option<Weak<Context>>>,
    pub config: Mutex<Config>,
    pub(super) resolved: Mutex<Config>,
    pub(super) volatile: Mutex<crate::volatile::VolatileTable>,
    pub(super) inject: Mutex<Inject>,
    pub(super) optional_inject: Mutex<HashSet<Box<str>>>,
    pub(super) inject_sealed: AtomicBool,
    pub runtime: Option<Arc<Runtime>>,
    #[allow(clippy::type_complexity)]
    pub(super) deps: Mutex<HashMap<(RealmId, Box<str>), Arc<Impl>>>,
    pub(super) committed: Mutex<Option<CommittedView>>,
    disposables: Mutex<Vec<EffectEntry>>,
    pub(super) effect_sn: AtomicU64,
    pub(super) parent_effect: Mutex<Option<EffectHandle>>,
    effect_gate: Mutex<EffectGate>,
    pub(super) effect_notify: tokio::sync::Notify,
    native_tasks: Mutex<HashMap<u64, Arc<NativeTaskSlot>>>,
    pub(super) native_task_sn: AtomicU64,
    pub(super) dispose_tx: tokio::sync::watch::Sender<bool>,
    pub(super) hooks: Mutex<HookTable>,
    pub(super) hook_sn: AtomicU64,
    pub(super) desired: Mutex<Option<u64>>,
    pub(super) running: Mutex<Option<u64>>,
    pub(super) error: Mutex<Option<Error>>,
    pub(super) cleanup_errors: Mutex<Vec<(u64, CleanupError)>>,
    pub(super) budgeted_dispose: AtomicBool,
    pub(super) load_gen: AtomicU64,
    pub(super) unload_drain_timed_out: AtomicBool,
    pub(super) effect_bg_cleanups: AtomicUsize,
    pub(super) effect_bg_notify: tokio::sync::Notify,
    pub(super) cleanup_retry_scheduled: AtomicBool,
    pub(super) unsupported_ancestor_logged: AtomicBool,
    pub(super) cycle_blocked: Mutex<HashSet<Box<str>>>,
    pub(super) revision: AtomicU64,
    pub(super) update_rev: AtomicU64,
    pub(super) committed_rev: Mutex<u64>,
    update_rollback: Mutex<UpdateRollbackState>,
    pub(super) commit_gate: tokio::sync::Mutex<()>,
    quiescence: Mutex<UpdateQuiescence>,
    pub(super) replay_gate: tokio::sync::Mutex<()>,
    pub(super) updates_settled: tokio::sync::Notify,
    pub(super) state: AtomicU8,
    pub(super) in_flight_calls: AtomicUsize,
    pub(super) in_flight_zero: tokio::sync::Notify,
    pub(super) driver: tokio::sync::Mutex<()>,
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
                blocking: Default::default(),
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
                blocking: Default::default(),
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
        *fiber.ctx.lock() = Some(ctx.clone());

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
                        *fiber.parent_effect.lock() = Some(registered);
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

    pub(super) fn fail_closed(self: &Arc<Self>, err: Error) {
        self.mark_effects_closed();
        *self.error.lock() = Some(err);
        self.set_state(FiberState::Failed);
        self.mark_disposing();
        self.uid.store(UID_DISPOSED, Ordering::SeqCst);
        let old_ctx = self.ctx.lock().take();
        drop(old_ctx);
    }

    pub fn uid(&self) -> u64 {
        self.uid.load(Ordering::SeqCst)
    }

    pub fn host_label(&self) -> Option<&str> {
        self.host_label.as_deref()
    }

    pub fn state(&self) -> FiberState {
        FiberState::from_u8(self.state.load(Ordering::SeqCst) & STATE_MASK)
    }

    pub(super) fn mark_disposing(&self) {
        self.state.fetch_or(DISPOSING_BIT, Ordering::SeqCst);
    }

    pub fn is_disposed(&self) -> bool {
        self.uid() == UID_DISPOSED
    }

    pub fn error(&self) -> Option<String> {
        self.error.lock().as_ref().map(|e| e.to_string())
    }

    pub fn cleanup_error(&self) -> Option<String> {
        let errors = self.cleanup_errors.lock();
        errors
            .iter()
            .find(|(_, err)| err.kind == CleanupErrorKind::InternalCleanup)
            .or_else(|| errors.first())
            .map(|(_, err)| err.message.clone())
    }

    pub fn cleanup_errors(&self) -> Vec<CleanupError> {
        self.cleanup_errors
            .lock()
            .iter()
            .map(|(_, err)| err.clone())
            .collect()
    }

    pub(super) fn cleanup_errors_with_seq(&self) -> Vec<(u64, CleanupError)> {
        self.cleanup_errors.lock().clone()
    }

    pub fn record_cleanup_error(&self, kind: CleanupErrorKind, message: impl Into<String>) {
        let _ = self.record_cleanup_error_with_seq(kind, message);
    }

    pub(super) fn record_cleanup_error_with_seq(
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
        self.cleanup_errors.lock().push((seq, entry.clone()));
        self.store
            .broadcast_cleanup_error(&self.ancestor_ids, seq, &entry);
        (seq, entry)
    }

    pub fn defer_background_cleanup(&self) -> BackgroundCleanupGuard {
        let latest_timeout = self
            .cleanup_errors
            .lock()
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
        self.config.lock().clone()
    }

    pub fn resolved(&self) -> Config {
        self.resolved.lock().clone()
    }

    pub fn volatile_paths(&self) -> Vec<String> {
        self.runtime
            .as_ref()
            .map(|runtime| runtime.plugin.volatile_paths())
            .unwrap_or_default()
    }

    pub fn volatile_ref(&self, path: &str) -> Option<Arc<crate::VolatileRef>> {
        self.volatile.lock().get(path).cloned()
    }

    pub fn set_raw_config(&self, config: Config) {
        *self.config.lock() = config;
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
        let _rb = self.update_rollback.lock();
        *self.resolved.lock() = candidate.clone();
        let mut table = self.volatile.lock();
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

    pub(super) fn build_volatile_table(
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
        *self.running.lock()
    }

    pub fn desired_epoch(&self) -> Option<u64> {
        *self.desired.lock()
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
            let inject = self.inject.lock();
            let deps = self.deps.lock();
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
        let strong = self.ctx.lock().clone();
        if strong.is_some() {
            return strong;
        }
        self.ctx_weak.lock().as_ref().and_then(Weak::upgrade)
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
        let cycle_blocked = self.cycle_blocked.lock().clone();
        {
            let deps = self.deps.lock();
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
            let committed = self.committed.lock();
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
        let committed = self.committed.lock();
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
        let deps = self.deps.lock();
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
            let _graph = self.store.dependency_lock.lock();
            self.deps.lock().insert((realm, name), impl_)
        };
        drop(old);
    }

    pub(crate) fn remove_dep_for_impl(&self, name: &str, realm: RealmId, impl_id: u64) {
        let removed = {
            let _graph = self.store.dependency_lock.lock();
            let mut deps = self.deps.lock();
            let key: (RealmId, Box<str>) = (realm, name.into());
            if deps
                .get(&key)
                .is_some_and(|existing| existing.id == impl_id)
            {
                deps.remove(&key)
            } else {
                None
            }
        };
        let did_remove = removed.is_some();
        drop(removed);
        if did_remove {
            self.refresh_desired();
        }
    }

    pub(super) fn remove_dependency(&self, name: &str, realm: RealmId) {
        let removed = {
            let _graph = self.store.dependency_lock.lock();
            self.deps.lock().remove(&(realm, name.into()))
        };
        drop(removed);
    }

    pub(super) fn dependency_reaches(self: &Arc<Self>, target: *const Fiber) -> bool {
        let mut stack = vec![self.clone()];
        let mut seen = HashSet::new();
        while let Some(fiber) = stack.pop() {
            if Arc::as_ptr(&fiber) == target {
                return true;
            }
            if !seen.insert(Arc::as_ptr(&fiber) as usize) {
                continue;
            }
            let deps: Vec<Arc<Impl>> = fiber.deps.lock().values().cloned().collect();
            for dep in deps {
                if let Some(owner) = dep.fiber.upgrade() {
                    stack.push(owner);
                }
            }
        }
        false
    }

    pub(crate) fn is_cycle_blocked(&self, name: &str) -> bool {
        self.cycle_blocked.lock().contains(name)
    }

    pub(super) fn block_cycle(&self, name: &str) -> bool {
        self.cycle_blocked.lock().insert(name.into())
    }

    pub(super) fn clear_cycle_blocked(&self, name: &str) {
        self.cycle_blocked.lock().remove(name);
    }

    pub(crate) fn insert_dependency(&self, name: &str, impl_: Arc<Impl>) -> bool {
        let realm = impl_.realm;
        let key: (RealmId, Box<str>) = (realm, name.into());
        let removed = {
            let _graph = self.store.dependency_lock.lock();
            if let Some(existing) = self.deps.lock().get(&key) {
                if Arc::ptr_eq(existing, &impl_) {
                    return true;
                }
            }
            if let Some(provider) = impl_.fiber.upgrade() {
                if !std::ptr::eq(provider.as_ref(), self)
                    && provider.dependency_reaches(std::ptr::from_ref(self))
                {
                    let old = self.deps.lock().remove(&key);
                    drop(_graph);
                    drop(old);
                    return false;
                }
            }
            self.deps.lock().insert(key, impl_)
        };
        drop(removed);
        true
    }

    pub fn committed(&self, name: &str, realm: RealmId) -> Option<Arc<Impl>> {
        self.committed
            .lock()
            .as_ref()?
            .get(&realm)?
            .get(name)
            .cloned()
    }

    pub(crate) fn committed_insert(&self, name: Box<str>, impl_: Arc<Impl>) {
        if let Some(map) = self.committed.lock().as_mut() {
            map.entry(impl_.realm).or_default().insert(name, impl_);
        }
    }

    pub(crate) fn committed_remove_for_impl(&self, name: &str, realm: RealmId, impl_id: u64) {
        let removed = {
            let mut committed = self.committed.lock();
            committed.as_mut().and_then(|map| {
                let matches = map
                    .get(&realm)
                    .and_then(|realm_map| realm_map.get(name))
                    .is_some_and(|existing| existing.id == impl_id);
                if !matches {
                    return None;
                }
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

    pub(super) fn resnapshot(&self) {
        let snapshot = { self.deps.lock().clone() };
        let mut view: CommittedView = HashMap::new();
        for ((realm, name), impl_) in snapshot {
            view.entry(realm).or_default().insert(name, impl_);
        }
        let old = self.committed.lock().replace(view);
        drop(old);
    }

    pub fn declares_inject(&self, name: &str) -> bool {
        self.inject.lock().contains(name)
    }

    pub fn declares_optional_inject(&self, name: &str) -> bool {
        self.optional_inject.lock().contains(name)
    }

    pub fn add_inject(&self, name: &str) -> std::result::Result<(), String> {
        if self.inject_sealed.load(Ordering::Acquire) {
            return Err(format!(
                "fiber <{}#{}> 的依赖声明已在挂载阶段封闭，禁止运行期追加必需依赖 \"{name}\"",
                self.name(),
                self.uid()
            ));
        }
        let mut inject = self.inject.lock();
        if !inject.contains(name) {
            inject.0.push((name.into(), Config::Null));
        }
        drop(inject);
        self.optional_inject.lock().remove(name);
        Ok(())
    }

    pub fn inject_names(&self) -> Vec<String> {
        self.inject
            .lock()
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
        self.optional_inject.lock().insert(name.into());
        Ok(())
    }

    pub fn optional_inject_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .optional_inject
            .lock()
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
                            match crate::sync::catch_foreign(|| check(&value)) {
                                Ok(passed) => passed,
                                Err(payload) => {
                                    let reason = format!(
                                        "服务 \"{name}\" 的 Check 谓词 panic: {}",
                                        crate::panic_message(&*payload)
                                    );
                                    let _ = crate::sync::catch_foreign(|| {
                                        self.store.log(Level::Error, &self.name(), &reason);
                                    });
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
            *self.desired.lock() = None;
            return;
        }
        let inject = self.inject.lock();
        let deps = self.deps.lock();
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
        *self.desired.lock() = if complete { Some(hash) } else { None };
    }
}
