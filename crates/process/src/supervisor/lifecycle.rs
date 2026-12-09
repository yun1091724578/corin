use super::{
    build_worker_command, cancel_payload, merge_host_sandbox_capabilities,
    resolve_worker_binary_path, LiveWorker, SupervisorPhase, SupervisorState, WorkerSupervisor,
};
use crate::blocking::{run_blocking_io, BlockingError};
use crate::os_job::ManagedChild;
use crate::sandbox::{DefaultProcessLauncher, ProcessLauncher};
use crate::transport::{start_pipe_io, PendingTable, PipeHandles, SendFrameError, StderrTail};
use crate::wire::{sha256_file_hex, HostToWorker, WireErrorPayload};
use corin_core::sync::Mutex;
use corin_core::CancelToken;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

impl WorkerSupervisor {
    pub async fn shutdown(&self) {
        self.shutdown_cancel.cancel();
        let active = {
            let mut guard = self.state.lock();
            std::mem::replace(&mut guard.phase, SupervisorPhase::Draining).into_worker()
        };
        if let Some(worker) = active {
            self.shutdown_worker_async(worker).await;
        }
        let _gate = self.start_gate.lock().await;
        let leftover = {
            let mut guard = self.state.lock();
            std::mem::replace(&mut guard.phase, SupervisorPhase::Draining).into_worker()
        };
        if let Some(worker) = leftover {
            self.shutdown_worker_async(worker).await;
        }
    }

    pub(super) async fn shutdown_worker_async(&self, worker: Arc<LiveWorker>) {
        let grace = self.spec.shutdown_grace;
        let _ = run_blocking_io(CancelToken::new(), move |_| {
            worker.graceful_shutdown_blocking(grace);
        })
        .await;
    }

    pub(super) async fn reap_worker_async(&self, worker: Arc<LiveWorker>, err: WireErrorPayload) {
        worker.kill_fast(err.clone());
        let _ = run_blocking_io(CancelToken::new(), move |_| {
            worker.kill_and_reap_blocking(err);
        })
        .await;
    }

    pub(super) async fn ping_worker(
        &self,
        worker: &Arc<LiveWorker>,
        timeout: Duration,
        stop: &CancelToken,
    ) -> std::result::Result<(), WireErrorPayload> {
        let seq = worker.pending.alloc_ping_seq();
        let rx = worker.pending.register_ping(seq)?;
        worker
            .writer
            .send_frame(&HostToWorker::Ping { seq })
            .map_err(SendFrameError::into_payload)?;
        tokio::select! {
            biased;
            _ = stop.cancelled() => {
                worker.pending.remove_ping(seq);
                Ok(())
            }
            res = tokio::time::timeout(timeout, rx) => match res {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) => Err(WireErrorPayload::disconnected(
                    &self.spec.error_codes,
                    "worker closed during heartbeat",
                )),
                Err(_) => {
                    worker.pending.remove_ping(seq);
                    Err(WireErrorPayload::disconnected(
                        &self.spec.error_codes,
                        format!(
                            "worker heartbeat ping seq={seq} timed out after {}ms",
                            timeout.as_millis()
                        ),
                    ))
                }
            }
        }
    }

    pub(super) async fn send_configure_and_await(
        &self,
        worker: &Arc<LiveWorker>,
        config: Value,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> std::result::Result<(), WireErrorPayload> {
        let cfg_id = worker.pending.alloc_req_id();
        let cfg_rx = worker.pending.register_request(cfg_id)?;
        worker
            .writer
            .send_frame(&HostToWorker::Configure { id: cfg_id, config })
            .map_err(SendFrameError::into_payload)?;

        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                worker.pending.remove_request(cfg_id);
                Err(cancel_payload(caller_cancel, "not_executed"))
            }
            res = tokio::time::timeout(self.spec.handshake_timeout, cfg_rx) => match res {
                Ok(Ok(Ok(_))) => Ok(()),
                Ok(Ok(Err(err))) => Err(err),
                Ok(Err(_)) => Err(WireErrorPayload::disconnected(
                    &self.spec.error_codes,
                    "worker disconnected during configure handshake",
                )),
                Err(_) => {
                    worker.pending.remove_request(cfg_id);
                    Err(WireErrorPayload::protocol_not_executed(
                        &self.spec.error_codes,
                        format!(
                            "worker configure timed out after {}ms",
                            self.spec.handshake_timeout.as_millis()
                        ),
                    ))
                }
            }
        }
    }

    pub(super) async fn launch_and_handshake(
        self: &Arc<Self>,
        config: Value,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> std::result::Result<Arc<LiveWorker>, WireErrorPayload> {
        let spec = self.spec.clone();
        let (hello_tx, hello_rx) = oneshot::channel();
        let pending = Arc::new(PendingTable::new(hello_tx));
        let stderr_tail = Arc::new(StderrTail::default());

        let sup_weak = Arc::downgrade(self);
        let spawn_pending = Arc::clone(&pending);
        let spawn_tail = Arc::clone(&stderr_tail);
        let caller_cancelled_flag = caller_cancel.clone();
        let sha_cache_snapshot = self.sha_cache.lock().clone();

        let spawned = run_blocking_io(cancel.clone(), move |task_cancel| {
            if task_cancel.is_cancelled() {
                return Err(cancel_payload(
                    &caller_cancelled_flag,
                    "not_executed",
                ));
            }
            let resolved_bin = resolve_worker_binary_path(
                &spec.binary_path,
                &spec.cwd,
                spec.inherit_all_env,
                &spec.env_allowlist,
            );
            let (spawn_target, actual_sha256) = if let Some(expected_hex) = spec.expected_sha256.as_deref() {
                let Some(resolved) = resolved_bin else {
                    return Err(WireErrorPayload::unavailable(
                        &spec.error_codes,
                        format!(
                            "failed resolving worker binary `{}` for SHA-256 verification",
                            spec.binary_path.display()
                        ),
                    ));
                };
                let actual = sha256_file_hex(&resolved).map_err(|e| {
                    WireErrorPayload::unavailable(
                        &spec.error_codes,
                        format!(
                            "failed reading worker binary `{}` for SHA-256 check: {e}",
                            resolved.display()
                        ),
                    )
                })?;
                if !actual.eq_ignore_ascii_case(expected_hex.trim()) {
                    return Err(WireErrorPayload::new(
                        &spec.error_codes.unavailable,
                        "policy",
                        "not_executed",
                        "never",
                        format!(
                            "worker binary SHA-256 mismatch: expected `{expected_hex}`, actual `{actual}`"
                        ),
                    ));
                }
                (resolved, Some(Arc::<str>::from(actual)))
            } else if let Some(resolved) = resolved_bin {
                let meta = std::fs::metadata(&resolved).ok();
                let len_mtime = meta.and_then(|m| Some((m.len(), m.modified().ok()?)));
                let cached = match (&sha_cache_snapshot, len_mtime) {
                    (Some((cp, clen, cmtime, csha)), Some((len, mtime)))
                        if cp == &resolved && *clen == len && *cmtime == mtime =>
                    {
                        Some(Arc::clone(csha))
                    }
                    _ => None,
                };
                let sha = if let Some(s) = cached {
                    Some(s)
                } else {
                    let computed = sha256_file_hex(&resolved).ok().map(Arc::<str>::from);
                    if let (Some(s), Some((len, mtime)), Some(sup)) =
                        (&computed, len_mtime, sup_weak.upgrade())
                    {
                        *sup.sha_cache.lock() =
                            Some((resolved.clone(), len, mtime, Arc::clone(s)));
                    }
                    computed
                };
                (resolved, sha)
            } else {
                (spec.binary_path.clone(), None)
            };
            if task_cancel.is_cancelled() {
                return Err(cancel_payload(
                    &caller_cancelled_flag,
                    "not_executed",
                ));
            }

            let default_launcher = DefaultProcessLauncher;
            let launcher: &dyn ProcessLauncher = spec
                .launcher
                .as_deref()
                .unwrap_or(&default_launcher);
            let pre_caps = merge_host_sandbox_capabilities(
                launcher.supported_capabilities(&spec.sandbox),
                &spec,
                None,
            );
            if let Err(msg) = spec.sandbox.validate_against(pre_caps) {
                return Err(WireErrorPayload::new(
                    "process.sandbox_unsupported",
                    "policy",
                    "not_executed",
                    "never",
                    msg,
                ));
            }

            let mut cmd = build_worker_command(&spec, &spawn_target);
            let launched = launcher.spawn(&mut cmd, &spec.sandbox).map_err(|e| {
                WireErrorPayload::unavailable(
                    &spec.error_codes,
                    format!("failed to spawn worker `{}`: {e}", spec.binary_path.display()),
                )
            })?;
            let pid = launched.child.id();

            let (mut managed, ui_applied) = ManagedChild::attach_with_ui_restrictions(
                launched.child,
                spec.job_limits,
                spec.sandbox.deny_ui_access,
            )
            .map_err(|e| {
                WireErrorPayload::unavailable(
                    &spec.error_codes,
                    format!("failed applying OS resource limits to worker: {e}"),
                )
            })?;

            let final_caps = merge_host_sandbox_capabilities(
                launched.capabilities,
                &spec,
                Some((&managed, ui_applied)),
            );
            if let Err(msg) = spec.sandbox.validate_against(final_caps) {
                managed.terminate_and_reap();
                return Err(WireErrorPayload::new(
                    "process.sandbox_unsupported",
                    "policy",
                    "not_executed",
                    "never",
                    msg,
                ));
            }

            let (stdin, stdout, stderr) = {
                let Some(child_ref) = managed.child_mut() else {
                    return Err(WireErrorPayload::unavailable(
                        &spec.error_codes,
                        "worker child handle missing after spawn",
                    ));
                };
                let Some(stdin) = child_ref.stdin.take() else {
                    return Err(WireErrorPayload::unavailable(
                        &spec.error_codes,
                        "worker stdin pipe missing",
                    ));
                };
                let Some(stdout) = child_ref.stdout.take() else {
                    return Err(WireErrorPayload::unavailable(
                        &spec.error_codes,
                        "worker stdout pipe missing",
                    ));
                };
                let Some(stderr) = child_ref.stderr.take() else {
                    return Err(WireErrorPayload::unavailable(
                        &spec.error_codes,
                        "worker stderr pipe missing",
                    ));
                };
                (stdin, stdout, stderr)
            };

            let live_slot: Arc<Mutex<Option<std::sync::Weak<LiveWorker>>>> =
                Arc::new(Mutex::new(None));
            let slot_for_cb = Arc::clone(&live_slot);
            let on_disconnect: Arc<dyn Fn(WireErrorPayload) + Send + Sync> =
                Arc::new(move |err| {
                    let weak_w = slot_for_cb
                        .lock()
                        .clone();
                    if let (Some(sup), Some(w)) =
                        (sup_weak.upgrade(), weak_w.and_then(|w| w.upgrade()))
                    {
                        sup.handle_worker_failure_sync(&w, err);
                    }
                });

            let writer = start_pipe_io(
                PipeHandles {
                    stdin,
                    stdout,
                    stderr,
                },
                spec.max_frame_bytes,
                spec.error_codes.clone(),
                spawn_pending,
                spawn_tail,
                on_disconnect,
            )
            .map_err(|e| {
                managed.terminate_and_reap();
                WireErrorPayload::unavailable(
                    &spec.error_codes,
                    format!("failed starting worker pipe I/O threads: {e}"),
                )
            })?;

            let live = Arc::new(LiveWorker {
                pid,
                binary_sha256: actual_sha256,
                supports_stream: AtomicBool::new(false),
                sandbox_capabilities: final_caps,
                error_codes: spec.error_codes.clone(),
                writer,
                pending,
                proc_handle: Mutex::new(managed),
            });
            *live_slot.lock() = Some(Arc::downgrade(&live));

            if task_cancel.is_cancelled() {
                let cancel_err = cancel_payload(&caller_cancelled_flag, "not_executed");
                live.kill_and_reap_blocking(cancel_err.clone());
                return Err(cancel_err);
            }
            Ok(live)
        })
        .await;

        let worker = match spawned {
            Ok(Ok(w)) => w,
            Ok(Err(err)) => return Err(err),
            Err(BlockingError::CancelledBeforeStart(_) | BlockingError::CancelledInFlight(_)) => {
                return Err(cancel_payload(caller_cancel, "not_executed"));
            }
            Err(BlockingError::Failed(msg)) => {
                return Err(WireErrorPayload::unavailable(&self.spec.error_codes, msg));
            }
        };

        let hello = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                let err = cancel_payload(caller_cancel, "not_executed");
                self.reap_worker_async(worker, err.clone()).await;
                return Err(err);
            }
            res = tokio::time::timeout(self.spec.handshake_timeout, hello_rx) => match res {
                Ok(Ok(Ok(h))) => h,
                Ok(Ok(Err(err))) => {
                    self.reap_worker_async(worker, err.clone()).await;
                    return Err(err);
                }
                Ok(Err(_)) => {
                    let err = WireErrorPayload::unavailable(
                        &self.spec.error_codes,
                        "worker closed before hello handshake",
                    );
                    self.reap_worker_async(worker, err.clone()).await;
                    return Err(err);
                }
                Err(_) => {
                    let err = WireErrorPayload::protocol_not_executed(
                        &self.spec.error_codes,
                        format!(
                            "worker hello handshake timed out after {}ms",
                            self.spec.handshake_timeout.as_millis()
                        ),
                    );
                    self.reap_worker_async(worker, err.clone()).await;
                    return Err(err);
                }
            }
        };

        if hello.proto != self.spec.protocol_version {
            let err = WireErrorPayload::protocol_not_executed(
                &self.spec.error_codes,
                format!(
                    "worker protocol mismatch: expected `{}`, got `{}`",
                    self.spec.protocol_version, hello.proto
                ),
            );
            self.reap_worker_async(worker, err.clone()).await;
            return Err(err);
        }
        worker
            .supports_stream
            .store(hello.supports_stream(), Ordering::Release);

        if let Err(err) = self
            .send_configure_and_await(&worker, config, cancel, caller_cancel)
            .await
        {
            self.reap_worker_async(worker, err.clone()).await;
            return Err(err);
        }
        Ok(worker)
    }

    pub(super) fn handle_worker_failure_sync(
        &self,
        failed: &Arc<LiveWorker>,
        err: WireErrorPayload,
    ) {
        let (prev, should_reap) = {
            let mut guard = self.state.lock();
            let is_current = matches!(
                &guard.phase,
                SupervisorPhase::Ready(cur) if Arc::ptr_eq(cur, failed)
            );
            if is_current {
                let p = std::mem::replace(&mut guard.phase, SupervisorPhase::Idle);
                self.transition_to_failure_state(&mut guard);
                (Some(p), true)
            } else {
                let draining = matches!(guard.phase, SupervisorPhase::Draining);
                (None, !draining)
            }
        };
        if should_reap {
            failed.kill_and_reap_blocking(err);
        }
        drop(prev);
    }

    pub(super) async fn handle_worker_failure_async(
        &self,
        failed: &Arc<LiveWorker>,
        err: WireErrorPayload,
    ) {
        failed.kill_fast(err.clone());
        let prev = {
            let mut guard = self.state.lock();
            let is_current = matches!(
                &guard.phase,
                SupervisorPhase::Ready(cur) if Arc::ptr_eq(cur, failed)
            );
            if is_current {
                let p = std::mem::replace(&mut guard.phase, SupervisorPhase::Idle);
                self.transition_to_failure_state(&mut guard);
                p.into_worker()
            } else {
                None
            }
        };
        let target = prev.unwrap_or_else(|| Arc::clone(failed));
        self.reap_worker_async(target, err).await;
    }

    pub(super) fn record_success(&self) {
        let mut guard = self.state.lock();
        guard.consecutive_failures = 0;
    }

    pub(super) fn record_failure_locked(&self) {
        let mut guard = self.state.lock();
        if !matches!(guard.phase, SupervisorPhase::Draining) {
            self.transition_to_failure_state(&mut guard);
        }
    }

    pub(super) fn transition_to_failure_state(&self, guard: &mut SupervisorState) {
        let now = Instant::now();
        while let Some(&front) = guard.recent_failures.front() {
            if now.saturating_duration_since(front) > self.spec.restart_window {
                guard.recent_failures.pop_front();
            } else {
                break;
            }
        }
        guard.recent_failures.push_back(now);
        guard.consecutive_failures = guard.consecutive_failures.saturating_add(1);

        if self.spec.max_restarts_in_window > 0
            && guard.recent_failures.len() >= self.spec.max_restarts_in_window
        {
            let until = now.checked_add(self.spec.circuit_cooldown).unwrap_or(now);
            guard.phase = SupervisorPhase::Tripped { until };
            return;
        }

        let shift = guard.consecutive_failures.saturating_sub(1).min(8);
        let base_ms = u64::try_from(self.spec.backoff_base.as_millis()).unwrap_or(u64::MAX);
        let max_ms = u64::try_from(self.spec.backoff_max.as_millis()).unwrap_or(u64::MAX);
        let raw_delay_ms = base_ms.saturating_mul(1u64 << shift).min(max_ms);
        let jitter_pct = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| (d.subsec_nanos() % 25) as u64)
            .unwrap_or(0);
        let delay_ms = raw_delay_ms.saturating_add(raw_delay_ms.saturating_mul(jitter_pct) / 100);
        let next_attempt_at = now
            .checked_add(Duration::from_millis(delay_ms))
            .unwrap_or(now);
        guard.phase = SupervisorPhase::Backoff { next_attempt_at };
    }
}
