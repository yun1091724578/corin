#![allow(clippy::missing_const_for_thread_local)]

use crate::dyn_value::{BoxFuture, Config, Dyn, Error, Result};
use crate::event::{Args, Mode, Ret, INTERNAL_UPDATE};
use crate::store::Level;
use crate::Ctx;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::teardown::CatchPanic;
use super::types::{
    current_task_waited_by, enter_execution_fiber, CleanupErrorKind, EffectEntry,
    ExecutionFrameFuture, FiberState, ReloadDeferred, SettleDisposition, TeardownWaitCycle,
    UpdateChain, UpdateOutcome, UpdateSnapshot,
};
use super::Fiber;

impl Fiber {
    pub(super) fn emit_status(self: &Arc<Self>, prev: FiberState) {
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

    pub(super) fn settle_inner(self: &Arc<Self>) -> crate::dyn_value::BoxFuture<SettleDisposition> {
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
                if this.error.lock().is_some() {
                    break;
                }
                if this.runtime.is_none() {
                    break;
                }
                let desired = *this.desired.lock();
                let running = *this.running.lock();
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
                        *this.error.lock() = Some(reason.into());
                        *this.running.lock() = None;
                        this.close_effects().await;
                        this.dispose_native_tasks(None, None).await;
                        this.dispose_effects().await;
                        let old_committed = this.committed.lock().take();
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

    pub(super) fn schedule_cleanup_retry(self: &Arc<Self>) -> bool {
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

    pub(super) async fn load(self: &Arc<Self>, epoch: u64) {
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
            let rb = self.update_rollback.lock();
            if !rb.in_flight.is_empty() {
                if let Some((base_rev, snap)) = &rb.baseline {
                    (snap.config.clone(), *base_rev)
                } else {
                    (self.config.lock().clone(), rb.live_rev)
                }
            } else {
                (self.config.lock().clone(), rb.live_rev)
            }
        };
        let resolve_fut = match crate::sync::catch_foreign(|| {
            let _frame = enter_execution_fiber(Arc::downgrade(self));
            self.store.resolve_config(&ctx, &runtime, raw)
        }) {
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
        let live_table = match crate::sync::catch_foreign(|| {
            let _frame = enter_execution_fiber(Arc::downgrade(self));
            self.build_volatile_table(&resolved, &runtime)
        }) {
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
            let mut rb = self.update_rollback.lock();
            *self.volatile.lock() = live_table.clone();
            if rb.in_flight.is_empty() {
                *self.resolved.lock() = resolved.clone();
            } else if let Some((rev, snap)) = rb.baseline.as_mut() {
                if *rev == loaded_rev {
                    snap.resolved = resolved.clone();
                    snap.volatile = live_table;
                }
            }
        }
        let apply = match crate::sync::catch_foreign(|| {
            let _frame = enter_execution_fiber(Arc::downgrade(self));
            runtime.plugin.apply(ctx.clone(), resolved)
        }) {
            Ok(future) => ExecutionFrameFuture::with_fiber(Arc::downgrade(self), future),
            Err(payload) => {
                let reason = format!("插件 apply panic: {}", crate::panic_message(&*payload));
                self.fail(&ctx, reason.into(), gen).await;
                return;
            }
        };
        let apply = crate::blocking::scope(Some(self.blocking_group()), apply);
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
                *self.error.lock() = None;
                *self.running.lock() = Some(epoch);
                self.set_state(FiberState::Active);
            }
            Ok(Err(err)) => self.fail(&ctx, err, gen).await,
            Err(payload) => {
                let reason = format!("插件 apply panic: {}", crate::panic_message(&*payload));
                self.fail(&ctx, reason.into(), gen).await;
            }
        }
    }

    pub(super) async fn fail(self: &Arc<Self>, _ctx: &Ctx, err: Error, gen: u64) {
        self.store.log(Level::Error, &self.name(), &err.to_string());
        *self.error.lock() = Some(err);
        *self.running.lock() = None;
        let drain_budget = self
            .store
            .lifecycle_policy()
            .drain_timeout_ms
            .map(std::time::Duration::from_millis);
        let drain_deadline = drain_budget.map(|limit| tokio::time::Instant::now() + limit);
        self.close_effects().await;
        self.dispose_native_tasks(drain_budget, drain_deadline)
            .await;
        self.drain_blocking(drain_deadline).await;
        self.dispose_effects_for_fail(gen).await;
        if !self.is_disposed() {
            self.set_state(FiberState::Failed);
        }
    }

    pub(super) async fn dispose_effects_bounded(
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
                let old_committed = self.committed.lock().take();
                drop(old_committed);
            }
            return Ok(());
        };
        let mut entries = std::mem::take(&mut *self.disposables.lock());
        if entries.is_empty() {
            if self.load_gen.load(Ordering::SeqCst) == gen {
                let old_committed = self.committed.lock().take();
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
                let old_committed = this.committed.lock().take();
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

    pub(super) async fn dispose_effects_for_fail(self: &Arc<Self>, gen: u64) {
        let _ = self
            .dispose_effects_bounded(gen, "装载失败回滚清理超时")
            .await;
    }

    pub(super) fn is_disposed_quiescent(self: &Arc<Self>) -> bool {
        if !self.is_disposed() || self.state() != FiberState::Disposed {
            return false;
        }
        {
            let gate = self.effect_gate.lock();
            if !gate.closed || gate.in_flight != 0 {
                return false;
            }
        }
        if self.effect_bg_cleanups.load(Ordering::SeqCst) != 0 {
            return false;
        }
        if !self.disposables.lock().is_empty() {
            return false;
        }
        if !self.native_tasks.lock().is_empty() {
            return false;
        }
        if self.committed.lock().is_some() || self.running.lock().is_some() {
            return false;
        }
        self.store.impls_owned_by_with_realm(self).is_empty()
    }

    async fn drain_blocking(&self, drain_deadline: Option<tokio::time::Instant>) {
        let group = self.blocking_group();
        let pending = group.drain(drain_deadline).await;
        if pending > 0 {
            self.unload_drain_timed_out.store(true, Ordering::SeqCst);
            let generation = self.load_gen.load(Ordering::SeqCst);
            let reason = format!("generation {generation} still has {pending} blocking operations after drain timeout");
            self.record_cleanup_error(CleanupErrorKind::Timeout, reason.clone());
            group.track_until_idle(self.defer_background_cleanup());
            self.store.log(Level::Error, &self.name(), &reason);
        }
    }

    pub(super) async fn unload(self: &Arc<Self>) {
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
        self.drain_blocking(drain_deadline).await;
        if self.is_disposed() {
            self.dispose_effects().await;
            self.wait_effect_background_cleanups().await;
            let old_committed = self.committed.lock().take();
            drop(old_committed);
            *self.running.lock() = None;
            self.set_state(FiberState::Disposed);
            return;
        }
        let gen = self.load_gen.load(Ordering::SeqCst);
        if self
            .dispose_effects_bounded(gen, "重载卸载旧代次清理超时")
            .await
            .is_err()
        {
            *self.running.lock() = None;
            let next = if self.is_disposed() {
                FiberState::Disposed
            } else {
                FiberState::Pending
            };
            self.set_state(next);
            return;
        }
        *self.running.lock() = None;
        let next = if self.is_disposed() {
            FiberState::Disposed
        } else {
            self.open_effects();
            if self.error.lock().is_some() {
                FiberState::Failed
            } else {
                FiberState::Pending
            }
        };
        self.set_state(next);
    }

    pub(super) async fn wait_for_dependents(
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

    pub(super) async fn wait_effect_background_cleanups(&self) {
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

    pub(super) async fn dispose_effects(self: &Arc<Self>) {
        let name = self.name();
        loop {
            let Some(entry) = self.disposables.lock().pop() else {
                break;
            };
            self.run_disposable_entry(&name, entry).await;
        }
    }

    pub(super) async fn run_disposable_entries(self: &Arc<Self>, entries: Vec<EffectEntry>) {
        let name = self.name();
        for entry in entries {
            self.run_disposable_entry(&name, entry).await;
        }
    }

    pub(super) async fn run_disposable_entry(self: &Arc<Self>, name: &str, entry: EffectEntry) {
        let Some(item) = entry.cell.lock().take() else {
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
        let old_err = self.error.lock().take();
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
        let old_resolved = self.resolved.lock().clone();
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
        let mut resolved_for_loaded: Option<Config> = if self.running.lock().is_some() {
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
            let now_loaded = self.running.lock().is_some();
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
                let mut committed_rev = self.committed_rev.lock();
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
                    let mut rb = self.update_rollback.lock();
                    let pre_commit = now_loaded.then(|| UpdateSnapshot {
                        config: self.config.lock().clone(),
                        resolved: self.resolved.lock().clone(),
                        volatile: self.volatile.lock().clone(),
                    });
                    *self.config.lock() = config.clone();
                    if now_loaded {
                        *self.resolved.lock() = current_resolved.clone();
                        if let Some(table) = new_volatile {
                            *self.volatile.lock() = table;
                        }
                        let snap = UpdateSnapshot {
                            config: config.clone(),
                            resolved: self.resolved.lock().clone(),
                            volatile: self.volatile.lock().clone(),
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
                                    volatile: self.volatile.lock().clone(),
                                },
                            ));
                        }
                    }
                }
                if let Some(snap) = snap_for_chain {
                    self.quiescence.lock().active_chains += 1;
                    chain = Some(UpdateChain {
                        fiber: self.clone(),
                        rev: my_rev,
                        snapshot: Some(snap),
                        settled: false,
                    });
                }
                *self.error.lock() = None;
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
                let q = self.quiescence.lock();
                if q.active_chains == 0 && !q.replay_owed && !q.replay_scheduled {
                    return;
                }
            }
            notified.await;
        }
    }

    pub(super) fn finish_update_chain(self: &Arc<Self>, rev: u64) {
        let live_rev = self.update_rollback.lock().live_rev;
        let disposed = self.is_disposed();
        let (should_schedule, should_notify) = {
            let mut q = self.quiescence.lock();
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

    pub(super) fn spawn_replay_task(self: &Arc<Self>) {
        let this = self.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    this.run_replay().await;
                });
            }
            Err(_) => {
                {
                    let mut q = self.quiescence.lock();
                    q.replay_owed = false;
                    q.replay_scheduled = false;
                }
                self.updates_settled.notify_waiters();
            }
        }
    }

    pub(super) async fn run_replay(self: &Arc<Self>) {
        struct ReplayScheduledGuard {
            fiber: Arc<Fiber>,
        }
        impl Drop for ReplayScheduledGuard {
            fn drop(&mut self) {
                let panicking = std::thread::panicking();
                let disposed = self.fiber.is_disposed();
                let should_reschedule = {
                    let mut q = self.fiber.quiescence.lock();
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
                let mut q = self.quiescence.lock();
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
            if self.running.lock().is_none() || self.is_disposed() {
                break;
            }
            let rev = self.update_rev.load(Ordering::SeqCst);
            let resolved = self.resolved.lock().clone();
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
                let mut q = self.quiescence.lock();
                if self.is_disposed() || q.disposed {
                    q.disposed = true;
                    q.replay_owed = false;
                    break;
                }
                q.replay_owed = true;
            }
        }
    }
}
