#![allow(clippy::missing_const_for_thread_local)]

use crate::dyn_value::Disposable;
use crate::store::Level;
use crate::sync::Mutex;
use std::any::Any;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::task::Poll;

use super::types::{
    current_task_waited_by, CleanupError, CleanupErrorKind, CloseReport, CloseStatus, FiberState,
    UID_DISPOSED,
};
use super::Fiber;

impl Fiber {
    pub fn dispose(self: &Arc<Self>) -> crate::dyn_value::BoxFuture<()> {
        let this = self.clone();
        Box::pin(async move {
            let self_reentrant = current_task_waited_by(&this);
            this.mark_disposing();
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
            this.mark_disposing();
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
            let mut q = self.quiescence.lock();
            q.disposed = true;
            q.replay_owed = false;
            q.active_chains == 0 && !q.replay_scheduled
        };
        if notify_quiesce {
            self.updates_settled.notify_waiters();
        }
        if let Err(payload) = crate::sync::catch_foreign(|| {
            self.store.fire_plugin(self);
        }) {
            let reason = format!(
                "dispose 阶段 on_plugin 观察者 panic: {}",
                crate::panic_message(&*payload)
            );
            self.record_cleanup_error(CleanupErrorKind::InternalCleanup, reason.clone());
            self.store.log(Level::Error, &self.name(), &reason);
        }
        *self.desired.lock() = None;
        *self.error.lock() = None;
        if let Err(payload) = crate::sync::catch_foreign(|| {
            self.set_state(FiberState::Disposed);
        }) {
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

    pub(super) async fn recover_cleanup(self: &Arc<Self>) {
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
        let old_committed = self.committed.lock().take();
        drop(old_committed);
        *self.running.lock() = None;
        if let Err(payload) = crate::sync::catch_foreign(|| {
            self.set_state(FiberState::Disposed);
        }) {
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
        let old_ctx = self.ctx.lock().take();
        let old_weak = self.ctx_weak.lock().take();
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

pub(super) struct DisposeDone(Arc<Fiber>);

impl Drop for DisposeDone {
    fn drop(&mut self) {
        let handle = self.0.parent_effect.lock().take();
        if let Some(handle) = handle {
            handle.detach();
        }
        if let Some(runtime) = &self.0.runtime {
            self.0.store.unregister_fiber(runtime, &self.0);
        }
        self.0.dispose_tx.send_replace(true);
    }
}

pub(super) fn merge_cleanup_errors(
    pre_existing: Vec<(u64, CleanupError)>,
    bg_errors: Vec<(u64, CleanupError)>,
    collector: &Arc<Mutex<Vec<(u64, CleanupError)>>>,
    include_synthetic_bg: bool,
) -> Vec<CleanupError> {
    let collected = collector.lock().clone();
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

pub(super) fn effect_handle(
    owner: Weak<Fiber>,
    id: u64,
    cell: Arc<Mutex<Option<Disposable>>>,
) -> Disposable {
    Disposable::new(move || {
        let taken = cell.lock().take();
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
        match crate::sync::catch_foreign(|| slot.as_mut().poll(cx)) {
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}
