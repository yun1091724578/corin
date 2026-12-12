#![allow(clippy::missing_const_for_thread_local)]

use crate::dyn_value::{BoxFuture, Disposable, Result};
use crate::event::Handler;
use crate::store::Level;
use crate::sync::Mutex;
use crate::{CancelToken, Ctx};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::teardown::effect_handle;
use super::types::{
    CleanupErrorKind, EffectEntry, EffectHandle, EffectRegistration, FiberState, NativeTaskDone,
    NativeTaskSlot, ScopedTaskFuture, SpawnScopedError,
};
use super::Fiber;

impl Fiber {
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

    pub(crate) fn blocking_group(&self) -> crate::blocking::BlockingGroup {
        self.effect_gate.lock().blocking.clone()
    }

    pub fn generation_cancel_token(&self) -> CancelToken {
        let gate = self.effect_gate.lock();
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
        let gate = self.effect_gate.lock();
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
            let table = self.native_tasks.lock();
            table.values().map(|slot| slot.cancel.clone()).collect()
        };
        for token in tokens {
            token.cancel();
        }
    }

    pub(crate) fn drain_effects_for_drop(&self) -> Vec<Disposable> {
        let mut entries = {
            let mut list = self.disposables.lock();
            std::mem::take(&mut *list)
        };
        let mut out = Vec::with_capacity(entries.len());
        while let Some(entry) = entries.pop() {
            if let Some(d) = entry.cell.lock().take() {
                out.push(d);
            }
        }
        out
    }

    pub(crate) fn clear_deps_for_drop(&self) {
        let old_deps = std::mem::take(&mut *self.deps.lock());
        let old_committed = self.committed.lock().take();
        let old_hooks = std::mem::take(&mut *self.hooks.lock());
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

    pub(super) async fn wait_in_flight_calls(&self, deadline: Option<tokio::time::Instant>) {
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

    pub(super) fn try_effect_registered<F>(self: &Arc<Self>, setup: F) -> Result<EffectHandle>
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
        let inner = crate::sync::catch_foreign(|| setup(ctx)).map_err(|payload| {
            format!(
                "插件在 effect 建立期 panic: {}",
                crate::panic_message(&*payload)
            )
        })?;
        Ok(self.track_effect(inner))
    }

    pub(super) fn begin_effect(&self) -> Result<EffectRegistration<'_>> {
        let mut gate = self.effect_gate.lock();
        if gate.closed {
            return Err("cannot create effect on inactive context".into());
        }
        gate.in_flight += 1;
        Ok(EffectRegistration { fiber: self })
    }

    pub(super) fn mark_effects_closed(&self) {
        let token = {
            let mut gate = self.effect_gate.lock();
            gate.closed = true;
            gate.generation_cancel.clone()
        };
        token.cancel();
    }

    pub(super) async fn close_effects(&self) {
        self.mark_effects_closed();
        if self.effect_gate.lock().in_flight == 0 {
            return;
        }
        loop {
            let notified = self.effect_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.effect_gate.lock().in_flight == 0 {
                return;
            }
            notified.await;
        }
    }

    pub(super) fn open_effects(&self) -> bool {
        let mut gate = self.effect_gate.lock();
        if self.is_disposed() {
            return false;
        }
        gate.closed = false;
        if gate.generation_cancel.is_cancelled() {
            gate.generation_cancel = CancelToken::new();
            gate.blocking = Default::default();
        }
        true
    }

    pub(super) fn track_effect(self: &Arc<Self>, inner: Disposable) -> EffectHandle {
        let cell: Arc<Mutex<Option<Disposable>>> = Arc::new(Mutex::new(Some(inner)));
        let id = self.effect_sn.fetch_add(1, Ordering::SeqCst);
        self.disposables.lock().push(EffectEntry {
            id,
            cell: cell.clone(),
        });
        EffectHandle {
            disposable: effect_handle(Arc::downgrade(self), id, cell),
            owner: Arc::downgrade(self),
            id,
        }
    }

    pub(super) fn remove_effect(&self, id: u64) {
        let mut list = self.disposables.lock();
        if list.last().is_some_and(|entry| entry.id == id) {
            list.pop();
        } else {
            list.retain(|entry| entry.id != id);
        }
    }

    pub fn effect_count(&self) -> usize {
        self.disposables.lock().len()
    }

    pub fn scoped_task_count(&self) -> usize {
        self.native_tasks.lock().len()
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
        let future: BoxFuture<()> =
            Box::pin(crate::blocking::scope(Some(self.blocking_group()), future));
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let id = self.native_task_sn.fetch_add(1, Ordering::SeqCst);
        self.native_tasks.lock().insert(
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
        self.native_tasks.lock().insert(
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

    pub(super) async fn dispose_native_tasks(
        self: &Arc<Self>,
        budget: Option<std::time::Duration>,
        deadline: Option<tokio::time::Instant>,
    ) {
        let tasks: Vec<Arc<NativeTaskSlot>> = {
            let mut table = self.native_tasks.lock();
            table.drain().map(|(_, slot)| slot).collect()
        };
        for task in &tasks {
            task.cancel.cancel();
        }
        let mut pending: Vec<tokio::sync::oneshot::Receiver<()>> = tasks
            .into_iter()
            .filter_map(|task| task.done.lock().take())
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
                let mut hooks = fiber.hooks.lock();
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
                    let mut hooks = fiber2.hooks.lock();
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
            .get(name)
            .map(|list| list.iter().map(|(_, handler)| handler.clone()).collect())
            .unwrap_or_default()
    }

    pub(super) fn set_state(self: &Arc<Self>, next: FiberState) {
        let mut cur = self.state.load(Ordering::SeqCst);
        let prev = loop {
            let prev_state = FiberState::from_u8(cur & super::STATE_MASK);
            if prev_state == next {
                return;
            }
            let disposing = (cur & super::DISPOSING_BIT) != 0 || self.is_disposed();
            if disposing && !matches!(next, FiberState::Disposed | FiberState::Unloading) {
                return;
            }
            let next_raw = (cur & super::DISPOSING_BIT) | (next as u8);
            match self
                .state
                .compare_exchange(cur, next_raw, Ordering::SeqCst, Ordering::SeqCst)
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
}
