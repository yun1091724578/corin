use crate::os_job::{
    apply_filtered_env, is_allowed_env_name, strip_windows_verbatim_prefix, JobLimits, ManagedChild,
};
use crate::sandbox::{ProcessLauncher, SandboxCapabilities, SandboxPolicy};
use crate::transport::{CancelDisposition, FrameWriter, PendingTable};
use crate::wire::{
    HostToWorker, WireCallerIdentity, WireErrorCodes, WireErrorPayload, DEFAULT_MAX_FRAME_BYTES,
    DEFAULT_WIRE_PROTOCOL_VERSION, MAX_ALLOWED_FRAME_BYTES,
};
use corin_core::sync::Mutex;
use corin_core::{CancelToken, Ctx};
use serde_json::Value;
use std::collections::VecDeque;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;

mod calls;
mod lifecycle;
#[cfg(test)]
mod tests;

pub const DEFAULT_HANDSHAKE_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 5_000;
pub const DEFAULT_HEARTBEAT_TIMEOUT_MS: u64 = 15_000;
pub const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 500;
pub const DEFAULT_MAX_RESTARTS_IN_WINDOW: usize = 5;
pub const DEFAULT_RESTART_WINDOW_MS: u64 = 30_000;
pub const DEFAULT_CIRCUIT_COOLDOWN_MS: u64 = 10_000;
pub const DEFAULT_BACKOFF_BASE_MS: u64 = 50;
pub const DEFAULT_BACKOFF_MAX_MS: u64 = 2_000;

/// T3 受监管子进程规格：二进制路径、工作目录、环境变量白名单、SHA-256 固定、心跳/退避与 [`SandboxPolicy`]。
#[derive(Debug, Clone)]
pub struct WorkerSpec {
    pub binary_path: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub protocol_version: String,
    pub error_codes: WireErrorCodes,
    pub inherit_all_env: bool,
    pub env_allowlist: Vec<String>,
    pub expected_sha256: Option<String>,
    pub max_frame_bytes: usize,
    pub handshake_timeout: Duration,
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub shutdown_grace: Duration,
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    pub max_restarts_in_window: usize,
    pub restart_window: Duration,
    pub circuit_cooldown: Duration,
    pub job_limits: JobLimits,
    pub sandbox: SandboxPolicy,
    pub launcher: Option<Arc<dyn ProcessLauncher>>,
}

impl WorkerSpec {
    pub fn new(binary_path: PathBuf, cwd: PathBuf, env_allowlist: Vec<String>) -> Self {
        Self {
            binary_path,
            args: Vec::new(),
            cwd,
            protocol_version: DEFAULT_WIRE_PROTOCOL_VERSION.to_string(),
            error_codes: WireErrorCodes::default(),
            inherit_all_env: false,
            env_allowlist,
            expected_sha256: None,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            handshake_timeout: Duration::from_millis(DEFAULT_HANDSHAKE_TIMEOUT_MS),
            heartbeat_interval: Duration::from_millis(DEFAULT_HEARTBEAT_INTERVAL_MS),
            heartbeat_timeout: Duration::from_millis(DEFAULT_HEARTBEAT_TIMEOUT_MS),
            shutdown_grace: Duration::from_millis(DEFAULT_SHUTDOWN_GRACE_MS),
            backoff_base: Duration::from_millis(DEFAULT_BACKOFF_BASE_MS),
            backoff_max: Duration::from_millis(DEFAULT_BACKOFF_MAX_MS),
            max_restarts_in_window: DEFAULT_MAX_RESTARTS_IN_WINDOW,
            restart_window: Duration::from_millis(DEFAULT_RESTART_WINDOW_MS),
            circuit_cooldown: Duration::from_millis(DEFAULT_CIRCUIT_COOLDOWN_MS),
            job_limits: JobLimits::default(),
            sandbox: SandboxPolicy::default(),
            launcher: None,
        }
    }

    pub fn with_sandbox(mut self, sandbox: SandboxPolicy) -> Self {
        self.sandbox = sandbox;
        self
    }

    pub fn with_launcher(mut self, launcher: Arc<dyn ProcessLauncher>) -> Self {
        self.launcher = Some(launcher);
        self
    }
}

#[derive(Debug, Clone, Default)]
pub struct WorkerCallMeta {
    pub deadline_ms: Option<u64>,
    pub correlation_id: Option<String>,
    pub caller: Option<WireCallerIdentity>,
    pub call_id: Option<u64>,
    pub parent_call_id: Option<u64>,
}

/// Options for forwarding a streaming request through an existing supervisor.
pub struct ForwardStream<'a> {
    pub limit_ms: Option<u64>,
    pub output_schema: Option<&'a Value>,
    pub window: usize,
}

pub(super) enum InFlightKind {
    Request,
    Stream,
}

pub(super) struct InFlightGuard {
    worker: Arc<LiveWorker>,
    id: u64,
    kind: InFlightKind,
    caller_cancel: CancelToken,
    active: bool,
}

impl InFlightGuard {
    pub(super) fn new(
        worker: Arc<LiveWorker>,
        id: u64,
        kind: InFlightKind,
        caller_cancel: CancelToken,
    ) -> Self {
        Self {
            worker,
            id,
            kind,
            caller_cancel,
            active: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.active = false;
    }

    pub(super) fn cancel_now(&mut self, reason: &str) -> CancelDisposition {
        self.active = false;
        match self.kind {
            InFlightKind::Request => self.worker.pending.remove_request(self.id),
            InFlightKind::Stream => self.worker.pending.remove_stream(self.id),
        }
        self.worker
            .writer
            .cancel_request(self.id, reason.to_string())
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.active {
            let reason = if self.caller_cancel.is_cancelled() {
                "host_cancel"
            } else {
                "host_lifecycle"
            };
            let _ = self.cancel_now(reason);
        }
    }
}

pub(super) struct LiveWorker {
    pid: u32,
    binary_sha256: Option<Arc<str>>,
    supports_stream: AtomicBool,
    sandbox_capabilities: SandboxCapabilities,
    error_codes: WireErrorCodes,
    writer: Arc<FrameWriter>,
    pending: Arc<PendingTable>,
    proc_handle: Mutex<Option<ManagedChild>>,
}

impl Drop for LiveWorker {
    fn drop(&mut self) {
        self.pending.fail_all(WireErrorPayload::disconnected(
            &self.error_codes,
            "worker dropped before completing in-flight requests",
        ));
        self.writer.close_immediate();
        if let Some(mut child) = self.proc_handle.lock().take() {
            if !child.is_reaped() {
                child.terminate_fast();
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    runtime.spawn_blocking(move || drop(child));
                }
            }
        }
    }
}

impl LiveWorker {
    pub(super) fn kill_fast(&self, err: WireErrorPayload) {
        self.pending.fail_all(err);
        self.writer.close_immediate();
        if let Some(mut handle) = self.proc_handle.try_lock() {
            if let Some(child) = handle.as_mut() {
                child.terminate_fast();
            }
        }
    }

    pub(super) fn kill_and_reap_blocking(&self, err: WireErrorPayload) {
        self.pending.fail_all(err);
        self.writer.close_immediate();
        if let Some(mut child) = self.proc_handle.lock().take() {
            child.terminate_and_reap();
        }
    }

    pub(super) fn graceful_shutdown_blocking(&self, grace: Duration) {
        let _ = self.writer.send_frame(&HostToWorker::Shutdown {
            deadline_ms: u64::try_from(grace.as_millis()).unwrap_or(500),
        });
        self.writer.close_after_control();
        self.pending.fail_all(WireErrorPayload::host_lifecycle(
            "unknown",
            "worker shutting down",
        ));

        let deadline = Instant::now()
            .checked_add(grace)
            .unwrap_or_else(Instant::now);
        loop {
            let done = {
                let mut handle = self.proc_handle.lock();
                handle.as_mut().is_none_or(|child| {
                    child.is_reaped() || matches!(child.try_wait(), Ok(Some(_)) | Err(_))
                })
            };
            if done {
                return;
            }
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        if let Some(mut child) = self.proc_handle.lock().take() {
            child.terminate_and_reap();
        }
    }
}

pub(super) enum SupervisorPhase {
    Idle,
    Ready(Arc<LiveWorker>),
    Backoff { next_attempt_at: Instant },
    Tripped { until: Instant },
    Draining,
}

impl SupervisorPhase {
    pub(super) fn into_worker(self) -> Option<Arc<LiveWorker>> {
        match self {
            Self::Ready(w) => Some(w),
            _ => None,
        }
    }
}

pub(super) struct SupervisorState {
    phase: SupervisorPhase,
    latest_config: Value,
    config_gen: u64,
    consecutive_failures: u32,
    recent_failures: VecDeque<Instant>,
}

type ShaCacheEntry = (std::path::PathBuf, u64, std::time::SystemTime, Arc<str>);

pub struct WorkerSupervisor {
    required_capabilities: Vec<String>,
    spec: WorkerSpec,
    state: Mutex<SupervisorState>,
    start_gate: AsyncMutex<()>,
    reconfigure_lock: AsyncMutex<()>,
    sha_cache: Mutex<Option<ShaCacheEntry>>,
    shutdown_cancel: CancelToken,
}

impl WorkerSupervisor {
    pub fn new(spec: WorkerSpec, initial_config: Value) -> Arc<Self> {
        Self::with_required_capabilities(spec, initial_config, Vec::new())
    }

    /// Require these advertised methods or semantic capabilities on every
    /// worker generation, before sending configuration or business requests.
    pub fn with_required_capabilities(
        mut spec: WorkerSpec,
        initial_config: Value,
        required_capabilities: Vec<String>,
    ) -> Arc<Self> {
        spec.max_frame_bytes = if spec.max_frame_bytes == 0 {
            DEFAULT_MAX_FRAME_BYTES
        } else {
            spec.max_frame_bytes.clamp(1024, MAX_ALLOWED_FRAME_BYTES)
        };
        if !spec.heartbeat_interval.is_zero() && spec.heartbeat_timeout.is_zero() {
            spec.heartbeat_timeout = Duration::from_millis(50);
        }
        Arc::new(Self {
            spec,
            required_capabilities,
            state: Mutex::new(SupervisorState {
                phase: SupervisorPhase::Idle,
                latest_config: initial_config,
                config_gen: 1,
                consecutive_failures: 0,
                recent_failures: VecDeque::new(),
            }),
            start_gate: AsyncMutex::new(()),
            reconfigure_lock: AsyncMutex::new(()),
            sha_cache: Mutex::new(None),
            shutdown_cancel: CancelToken::new(),
        })
    }

    pub fn attach_to_fiber(self: &Arc<Self>, ctx: &Ctx) -> corin_core::Result<()> {
        let fiber = ctx.fiber_opt().ok_or_else(|| -> corin_core::Error {
            "cannot attach worker to inactive context".into()
        })?;
        let interval = self.spec.heartbeat_interval;
        let timeout = self.spec.heartbeat_timeout;
        let shutdown_cancel = self.shutdown_cancel.clone();

        let hb_token = if !interval.is_zero() {
            let sup = Arc::clone(self);
            let tok = ctx
                .spawn_scoped(move |scoped_cancel| {
                    let stop = CancelToken::link_all([&scoped_cancel, &shutdown_cancel]);
                    async move {
                        loop {
                            tokio::select! {
                                biased;
                                _ = stop.cancelled() => {
                                    return;
                                }
                                _ = tokio::time::sleep(interval) => {}
                            }
                            if stop.is_cancelled() {
                                return;
                            }
                            let maybe_worker = {
                                let guard = sup.state.lock();
                                match &guard.phase {
                                    SupervisorPhase::Ready(w) => Some(Arc::clone(w)),
                                    _ => None,
                                }
                            };
                            let Some(worker) = maybe_worker else {
                                continue;
                            };
                            if let Err(err) = sup.ping_worker(&worker, timeout, &stop).await {
                                if !stop.is_cancelled() {
                                    sup.handle_worker_failure_async(&worker, err).await;
                                }
                            }
                        }
                    }
                })
                .map_err(|e| -> corin_core::Error {
                    format!("failed to attach worker heartbeat: {e}").into()
                })?;
            Some(tok)
        } else {
            None
        };

        let sup_dispose = Arc::clone(self);
        if let Err(err) = fiber.try_effect(move |_| {
            corin_core::Disposable::new(move || {
                Box::pin(async move {
                    sup_dispose.shutdown().await;
                })
            })
        }) {
            if let Some(tok) = hb_token {
                tok.cancel();
            }
            return Err(format!("failed to register worker shutdown effect: {err}").into());
        }
        Ok(())
    }

    pub fn current_worker_pid(&self) -> Option<u32> {
        let guard = self.state.lock();
        match &guard.phase {
            SupervisorPhase::Ready(w) => Some(w.pid),
            _ => None,
        }
    }

    pub fn verified_binary_sha256(&self) -> Option<Arc<str>> {
        let guard = self.state.lock();
        match &guard.phase {
            SupervisorPhase::Ready(w) => w.binary_sha256.clone(),
            _ => None,
        }
    }

    pub fn effective_sandbox_capabilities(&self) -> Option<SandboxCapabilities> {
        let guard = self.state.lock();
        match &guard.phase {
            SupervisorPhase::Ready(w) => Some(w.sandbox_capabilities),
            _ => None,
        }
    }

    pub fn is_tripped(&self) -> bool {
        let guard = self.state.lock();
        matches!(guard.phase, SupervisorPhase::Tripped { until } if Instant::now() < until)
    }

    pub async fn ensure_ready(
        self: &Arc<Self>,
        cancel: &CancelToken,
    ) -> std::result::Result<(), WireErrorPayload> {
        self.ensure_live(cancel, cancel).await.map(|_| ())
    }

    pub(super) async fn ensure_live(
        self: &Arc<Self>,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> std::result::Result<Arc<LiveWorker>, WireErrorPayload> {
        {
            let guard = self.state.lock();
            if let SupervisorPhase::Ready(w) = &guard.phase {
                if !w.pending.is_closed() {
                    return Ok(Arc::clone(w));
                }
            }
        }

        let eff_cancel = CancelToken::link_all([cancel, &self.shutdown_cancel]);

        let _gate = tokio::select! {
            biased;
            _ = eff_cancel.cancelled() => {
                if self.shutdown_cancel.is_cancelled() && !cancel.is_cancelled() {
                    return Err(WireErrorPayload::host_lifecycle(
                        "not_executed",
                        "worker supervisor shut down while waiting for startup",
                    ));
                }
                return Err(WireErrorPayload::host_cancel(
                    "not_executed",
                    "cancelled while waiting for worker startup",
                ));
            }
            g = self.start_gate.lock() => g,
        };

        enum StartPlan {
            AlreadyReady(Arc<LiveWorker>),
            Proceed {
                backoff_wait: Option<Duration>,
                applied_gen: u64,
                config_snapshot: Value,
                stale_worker: Option<Arc<LiveWorker>>,
            },
            Fail {
                err: WireErrorPayload,
                stale_worker: Option<Arc<LiveWorker>>,
            },
        }

        let plan = {
            let mut guard = self.state.lock();
            match &guard.phase {
                SupervisorPhase::Ready(w) if !w.pending.is_closed() => {
                    StartPlan::AlreadyReady(Arc::clone(w))
                }
                SupervisorPhase::Ready(_) => {
                    let prev = std::mem::replace(&mut guard.phase, SupervisorPhase::Idle);
                    self.transition_to_failure_state(&mut guard);
                    match guard.phase {
                        SupervisorPhase::Tripped { until } if Instant::now() < until => {
                            StartPlan::Fail {
                                err: WireErrorPayload::unavailable(
                                    &self.spec.error_codes,
                                    "worker circuit breaker is open after repeated crashes",
                                ),
                                stale_worker: prev.into_worker(),
                            }
                        }
                        SupervisorPhase::Backoff { next_attempt_at } => {
                            let d = next_attempt_at.saturating_duration_since(Instant::now());
                            StartPlan::Proceed {
                                backoff_wait: (!d.is_zero()).then_some(d),
                                applied_gen: guard.config_gen,
                                config_snapshot: guard.latest_config.clone(),
                                stale_worker: prev.into_worker(),
                            }
                        }
                        _ => StartPlan::Proceed {
                            backoff_wait: None,
                            applied_gen: guard.config_gen,
                            config_snapshot: guard.latest_config.clone(),
                            stale_worker: prev.into_worker(),
                        },
                    }
                }
                SupervisorPhase::Draining => StartPlan::Fail {
                    err: WireErrorPayload::host_lifecycle(
                        "not_executed",
                        "worker supervisor is shutting down",
                    ),
                    stale_worker: None,
                },
                SupervisorPhase::Tripped { until } => {
                    let now = Instant::now();
                    if now < *until {
                        StartPlan::Fail {
                            err: WireErrorPayload::unavailable(
                                &self.spec.error_codes,
                                "worker circuit breaker is open after repeated crashes",
                            ),
                            stale_worker: None,
                        }
                    } else {
                        guard.recent_failures.clear();
                        guard.consecutive_failures = 0;
                        guard.phase = SupervisorPhase::Idle;
                        StartPlan::Proceed {
                            backoff_wait: None,
                            applied_gen: guard.config_gen,
                            config_snapshot: guard.latest_config.clone(),
                            stale_worker: None,
                        }
                    }
                }
                SupervisorPhase::Backoff { next_attempt_at } => {
                    let wait = next_attempt_at.saturating_duration_since(Instant::now());
                    StartPlan::Proceed {
                        backoff_wait: (!wait.is_zero()).then_some(wait),
                        applied_gen: guard.config_gen,
                        config_snapshot: guard.latest_config.clone(),
                        stale_worker: None,
                    }
                }
                SupervisorPhase::Idle => StartPlan::Proceed {
                    backoff_wait: None,
                    applied_gen: guard.config_gen,
                    config_snapshot: guard.latest_config.clone(),
                    stale_worker: None,
                },
            }
        };

        let (backoff_wait, mut applied_gen, config_snapshot, stale_worker) = match plan {
            StartPlan::AlreadyReady(w) => return Ok(w),
            StartPlan::Fail { err, stale_worker } => {
                if let Some(dead) = stale_worker {
                    self.reap_worker_async(dead, err.clone()).await;
                }
                return Err(err);
            }
            StartPlan::Proceed {
                backoff_wait,
                applied_gen,
                config_snapshot,
                stale_worker,
            } => (backoff_wait, applied_gen, config_snapshot, stale_worker),
        };

        if let Some(dead) = stale_worker {
            self.reap_worker_async(
                dead,
                WireErrorPayload::disconnected(&self.spec.error_codes, "replacing dead worker"),
            )
            .await;
        }

        if let Some(wait) = backoff_wait {
            tokio::select! {
                biased;
                _ = eff_cancel.cancelled() => {
                    if self.shutdown_cancel.is_cancelled() && !cancel.is_cancelled() {
                        return Err(WireErrorPayload::host_lifecycle(
                            "not_executed",
                            "worker supervisor shut down during restart backoff",
                        ));
                    }
                    return Err(WireErrorPayload::host_cancel(
                        "not_executed",
                        "cancelled during worker restart backoff",
                    ));
                }
                _ = tokio::time::sleep(wait) => {}
            }
            if matches!(self.state.lock().phase, SupervisorPhase::Draining) {
                return Err(WireErrorPayload::host_lifecycle(
                    "not_executed",
                    "worker supervisor is shutting down",
                ));
            }
        }

        let worker = match self
            .launch_and_handshake(config_snapshot, &eff_cancel, caller_cancel)
            .await
        {
            Ok(w) => w,
            Err(err) => {
                if err.category != "cancel" && err.category != "policy" {
                    self.record_failure_locked();
                }
                return Err(err);
            }
        };

        enum PublishStep {
            Draining,
            NeedsConfigure(u64, Value),
            Published(Option<Arc<LiveWorker>>),
        }

        loop {
            let step = {
                let mut guard = self.state.lock();
                if matches!(guard.phase, SupervisorPhase::Draining) {
                    PublishStep::Draining
                } else if guard.config_gen != applied_gen {
                    PublishStep::NeedsConfigure(guard.config_gen, guard.latest_config.clone())
                } else {
                    let prev = std::mem::replace(
                        &mut guard.phase,
                        SupervisorPhase::Ready(Arc::clone(&worker)),
                    );
                    PublishStep::Published(prev.into_worker())
                }
            };

            match step {
                PublishStep::Draining => {
                    self.shutdown_worker_async(worker).await;
                    return Err(WireErrorPayload::host_lifecycle(
                        "not_executed",
                        "worker supervisor shut down during startup",
                    ));
                }
                PublishStep::Published(old) => {
                    if let Some(old_worker) = old {
                        self.reap_worker_async(
                            old_worker,
                            WireErrorPayload::host_lifecycle(
                                "unknown",
                                "superseded by newer worker generation",
                            ),
                        )
                        .await;
                    }
                    return Ok(worker);
                }
                PublishStep::NeedsConfigure(next_gen, next_cfg) => {
                    if let Err(err) = self
                        .send_configure_and_await(&worker, next_cfg, &eff_cancel, caller_cancel)
                        .await
                    {
                        self.reap_worker_async(worker, err.clone()).await;
                        if err.category != "cancel" {
                            self.record_failure_locked();
                        }
                        return Err(err);
                    }
                    applied_gen = next_gen;
                }
            }
        }
    }
}

impl Drop for WorkerSupervisor {
    fn drop(&mut self) {
        self.shutdown_cancel.cancel();
        let active = {
            let mut guard = self.state.lock();
            std::mem::replace(&mut guard.phase, SupervisorPhase::Draining).into_worker()
        };
        if let Some(worker) = active {
            let err = WireErrorPayload::host_lifecycle("unknown", "worker supervisor dropped");
            worker.kill_fast(err.clone());
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || worker.kill_and_reap_blocking(err));
            } else {
                worker.kill_and_reap_blocking(err);
            }
        }
    }
}

pub(super) fn cancel_payload(
    caller_cancel: &CancelToken,
    certainty: &'static str,
) -> WireErrorPayload {
    if caller_cancel.is_cancelled() {
        WireErrorPayload::host_cancel(certainty, "remote worker call cancelled by caller")
    } else {
        WireErrorPayload::host_lifecycle(certainty, "remote worker provider is unloading")
    }
}

pub(super) fn normalize_resolved_path(path: &Path) -> Option<PathBuf> {
    if !path.is_file() {
        return None;
    }
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    #[cfg(windows)]
    let canonical = strip_windows_verbatim_prefix(&canonical);
    Some(canonical)
}

pub(super) fn try_resolve_candidate(path: &Path) -> Option<PathBuf> {
    if let Some(found) = normalize_resolved_path(path) {
        return Some(found);
    }
    #[cfg(windows)]
    if path.extension().is_none() {
        if let Some(found) = normalize_resolved_path(&path.with_extension("exe")) {
            return Some(found);
        }
    }
    None
}

pub(crate) fn resolve_worker_binary_path(
    binary_path: &Path,
    cwd: &Path,
    inherit_all_env: bool,
    env_allowlist: &[String],
) -> Option<PathBuf> {
    if binary_path.as_os_str().is_empty() {
        return None;
    }
    let is_bare_command = binary_path.components().count() == 1
        && matches!(binary_path.components().next(), Some(Component::Normal(_)));
    if !is_bare_command {
        let candidate = if binary_path.is_absolute() {
            binary_path.to_path_buf()
        } else {
            let clean_cwd = strip_windows_verbatim_prefix(cwd);
            clean_cwd.join(binary_path)
        };
        return try_resolve_candidate(&candidate);
    }

    let path_allowed =
        inherit_all_env || is_allowed_env_name(std::ffi::OsStr::new("PATH"), env_allowlist);
    if !path_allowed {
        return None;
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        if let Some(found) = try_resolve_candidate(&dir.join(binary_path)) {
            return Some(found);
        }
    }
    None
}

pub(super) fn build_worker_command(spec: &WorkerSpec, executable: &Path) -> Command {
    let mut cmd = Command::new(executable);
    cmd.args(&spec.args);
    let clean_cwd = strip_windows_verbatim_prefix(&spec.cwd);
    cmd.current_dir(clean_cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    apply_filtered_env(&mut cmd, spec.inherit_all_env, &spec.env_allowlist);
    cmd
}
