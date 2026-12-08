//! Tokio-native concurrent NDJSON stdio worker runtime speaking `cordis-process/1`.
//!
//! Enable with `default-features = false, features = ["tokio-worker"]` in T3 worker binaries
//! so they gain concurrent request dispatch, non-starving `Ping`/`Pong` heartbeats, per-request
//! cancellation (`Cancel` / `deadline_ms`), and async streaming without pulling `rust-cordis-core`.
//!
//! # Complexity & Fault-Domain Red Line (ADR 0001 §3.5)
//! This module is intentionally capped by `cargo xtask arch` (`ASYNC_WORKER_MAX_PROD_LINES`).
//! It handles cooperative cancellation, bounded control/data-plane queueing, per-stream terminal
//! fencing, and bounded shutdown ONLY. Non-preemptable blocking syscalls, CPU loops, wedged stdio
//! pipes, or hostile custom handlers are **out of scope** for in-process recovery: on budget
//! exhaustion this runtime returns `io::ErrorKind::TimedOut`, and the T3 worker binary exits so
//! the host `WorkerSupervisor` reclaims the OS process tree and respawns cleanly.

use crate::wire::{
    read_bounded_line, BoundedLine, HostToWorker, WireErrorCodes, WireErrorPayload, WorkerToHost,
    DEFAULT_MAX_FRAME_BYTES, DEFAULT_WIRE_PROTOCOL_VERSION,
};
use crate::worker::{
    encode_bounded_worker_frame, write_encoded_line, write_worker_frame, WorkerRequest,
};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch, Notify, Semaphore};

fn checked_deadline_after(dur: Duration) -> Option<tokio::time::Instant> {
    tokio::time::Instant::now().checked_add(dur)
}

#[derive(Debug, Default)]
struct SubtaskTracker {
    in_flight: AtomicUsize,
    idle: Notify,
}

impl SubtaskTracker {
    fn track(self: &Arc<Self>) -> SubtaskGuard {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        SubtaskGuard {
            tracker: Arc::clone(self),
        }
    }

    fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    async fn wait_idle(&self) {
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }
}

struct SubtaskGuard {
    tracker: Arc<SubtaskTracker>,
}

impl Drop for SubtaskGuard {
    fn drop(&mut self) {
        if self.tracker.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.tracker.idle.notify_waiters();
        }
    }
}

/// Cooperative cancellation token passed to [`AsyncWorkerHandler`] invocations.
#[derive(Clone, Debug)]
pub struct WorkerCancelToken {
    cancelled: Arc<AtomicBool>,
    notify: Arc<Notify>,
    hard_deadline: Arc<watch::Sender<Option<tokio::time::Instant>>>,
    #[cfg_attr(not(feature = "host"), allow(dead_code))]
    subtasks: Arc<SubtaskTracker>,
}

impl Default for WorkerCancelToken {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII bridge linking a [`WorkerCancelToken`] to a [`cordis_core::CancelToken`];
/// aborts its background relay task immediately on drop so normal calls never leak tasks.
#[cfg(feature = "host")]
pub struct CoreCancelBridge {
    token: cordis_core::CancelToken,
    handle: Option<tokio::task::JoinHandle<()>>,
}

#[cfg(feature = "host")]
impl CoreCancelBridge {
    pub fn token(&self) -> &cordis_core::CancelToken {
        &self.token
    }
}

#[cfg(feature = "host")]
impl Drop for CoreCancelBridge {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl WorkerCancelToken {
    pub fn new() -> Self {
        Self::new_with_subtasks(Arc::new(SubtaskTracker::default()))
    }

    fn new_with_subtasks(subtasks: Arc<SubtaskTracker>) -> Self {
        let (hard_deadline, _) = watch::channel(None);
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
            hard_deadline: Arc::new(hard_deadline),
            subtasks,
        }
    }

    #[cfg(feature = "host")]
    fn track_subtask(&self) -> SubtaskGuard {
        self.subtasks.track()
    }

    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    /// Cancel and tighten an optional absolute hard deadline (e.g. worker `Shutdown` budget).
    /// Calling this again with an earlier deadline tightens the bound and wakes subscribers.
    pub fn cancel_with_deadline(&self, deadline: tokio::time::Instant) {
        self.hard_deadline.send_if_modified(|cur| match *cur {
            Some(existing) if existing <= deadline => false,
            _ => {
                *cur = Some(deadline);
                true
            }
        });
        self.cancel();
    }

    /// Current absolute hard deadline imposed by host shutdown / lifecycle, if any.
    pub fn hard_deadline(&self) -> Option<tokio::time::Instant> {
        *self.hard_deadline.borrow()
    }

    #[cfg(feature = "host")]
    fn subscribe_hard_deadline(&self) -> watch::Receiver<Option<tokio::time::Instant>> {
        self.hard_deadline.subscribe()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub async fn cancelled(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }

    #[cfg(feature = "host")]
    pub fn bridge_core_cancel(&self) -> CoreCancelBridge {
        let core_tok = cordis_core::CancelToken::new();
        if self.is_cancelled() {
            core_tok.cancel();
            return CoreCancelBridge {
                token: core_tok,
                handle: None,
            };
        }
        let worker_tok = self.clone();
        let core_clone = core_tok.clone();
        let subtask_guard = self.track_subtask();
        let handle = tokio::spawn(async move {
            let _subtask_guard = subtask_guard;
            tokio::select! {
                _ = worker_tok.cancelled() => {
                    core_clone.cancel();
                }
                _ = core_clone.cancelled() => {}
            }
        });
        CoreCancelBridge {
            token: core_tok,
            handle: Some(handle),
        }
    }
}

struct StreamFence {
    closed: AtomicBool,
    credits: Arc<Semaphore>,
}

impl StreamFence {
    fn new(credits: Arc<Semaphore>) -> Self {
        Self {
            closed: AtomicBool::new(false),
            credits,
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Mark the stream closed (caller must hold `StdoutWriter.state` lock for chunk/StreamEnd
    /// ordering) and close the credit semaphore to wake any blocked cloned senders.
    fn mark_closed_locked(&self) {
        self.closed.store(true, Ordering::Release);
    }

    fn close_credits(&self) {
        self.credits.close();
    }
}

enum ChunkSendError {
    Cancelled,
    StreamClosed,
    OutboundClosed,
}

/// Async stream chunk sender passed to [`AsyncWorkerHandler::handle_stream`].
#[derive(Clone)]
pub struct AsyncStreamSender {
    id: u64,
    out: Arc<StdoutWriter>,
    cancel: WorkerCancelToken,
    fence: Arc<StreamFence>,
    max_frame_bytes: usize,
    error_codes: WireErrorCodes,
}

impl AsyncStreamSender {
    fn encode_chunk(&self, chunk: Value) -> Result<String, WireErrorPayload> {
        let frame = WorkerToHost::StreamChunk { id: self.id, chunk };
        encode_bounded_worker_frame(&frame, self.max_frame_bytes, &self.error_codes).map_err(|_| {
            WireErrorPayload::protocol_unknown(
                &self.error_codes,
                format!(
                    "worker stream chunk exceeded max_frame_bytes ({})",
                    self.max_frame_bytes
                ),
            )
        })
    }

    pub async fn send(&self, chunk: Value) -> Result<(), WireErrorPayload> {
        if self.fence.is_closed() {
            return Err(WireErrorPayload::disconnected(
                &self.error_codes,
                "worker stream already closed",
            ));
        }
        if self.cancel.is_cancelled() {
            return Err(WireErrorPayload::host_cancel(
                "unknown",
                "worker request cancelled",
            ));
        }
        let credit_permit = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                return Err(WireErrorPayload::host_cancel(
                    "unknown",
                    "worker request cancelled",
                ));
            }
            permit = self.fence.credits.acquire() => {
                match permit {
                    Ok(p) => p,
                    Err(_) => {
                        return Err(WireErrorPayload::disconnected(
                            &self.error_codes,
                            "worker stream credit channel closed",
                        ));
                    }
                }
            }
        };
        let line = self.encode_chunk(chunk)?;
        match self
            .out
            .send_stream_chunk(line, &self.fence, Some(&self.cancel))
            .await
        {
            Ok(()) => {
                credit_permit.forget();
                Ok(())
            }
            Err(ChunkSendError::Cancelled) => {
                // Dropping `credit_permit` restores the unspent credit so the caller can enter
                // cooperative cancel draining (`try_send_draining`) with the same chunk.
                Err(WireErrorPayload::host_cancel(
                    "unknown",
                    "worker request cancelled",
                ))
            }
            Err(ChunkSendError::StreamClosed) => Err(WireErrorPayload::disconnected(
                &self.error_codes,
                "worker stream already closed",
            )),
            Err(ChunkSendError::OutboundClosed) => Err(WireErrorPayload::disconnected(
                &self.error_codes,
                "worker outbound channel closed",
            )),
        }
    }

    /// Best-effort credit-bounded send for cooperative cancel draining.
    ///
    /// Unlike [`Self::send`], this consumes only credits already granted by the host
    /// (`try_acquire`) and does not short-circuit on cancellation. Returns `Ok(true)` if the
    /// chunk was queued, or `Ok(false)` if no credits remain so the caller can continue draining
    /// toward the producer's structured terminal error.
    pub async fn try_send_draining(&self, chunk: Value) -> Result<bool, WireErrorPayload> {
        if self.fence.is_closed() {
            return Err(WireErrorPayload::disconnected(
                &self.error_codes,
                "worker stream already closed",
            ));
        }
        let Ok(credit_permit) = self.fence.credits.try_acquire() else {
            return Ok(false);
        };
        let line = self.encode_chunk(chunk)?;
        match self.out.send_stream_chunk(line, &self.fence, None).await {
            Ok(()) => {
                credit_permit.forget();
                Ok(true)
            }
            Err(ChunkSendError::StreamClosed) => Err(WireErrorPayload::disconnected(
                &self.error_codes,
                "worker stream already closed",
            )),
            Err(ChunkSendError::OutboundClosed) => Err(WireErrorPayload::disconnected(
                &self.error_codes,
                "worker outbound channel closed",
            )),
            Err(ChunkSendError::Cancelled) => unreachable!("draining send does not pass cancel"),
        }
    }
}

/// Concurrent async handler trait implemented by T3 out-of-process worker binaries.
pub trait AsyncWorkerHandler: Send + Sync + 'static {
    fn capabilities(&self) -> Vec<String>;

    fn on_configure(
        &self,
        _config: Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }

    fn handle(
        &self,
        req: WorkerRequest,
        cancel: WorkerCancelToken,
    ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>>;

    fn handle_stream(
        &self,
        req: WorkerRequest,
        cancel: WorkerCancelToken,
        sink: AsyncStreamSender,
    ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
        Box::pin(async move {
            let single = self.handle(req, cancel).await?;
            sink.send(single).await
        })
    }
}

/// Runtime configuration for [`run_async_stdio_worker_with_config`] and [`run_async_stdio_worker_io`].
#[derive(Debug, Clone)]
pub struct AsyncWorkerConfig {
    pub protocol_version: String,
    pub worker_version: String,
    pub max_frame_bytes: usize,
    pub max_inflight: usize,
    pub outbound_queue_capacity: usize,
    pub pong_queue_capacity: usize,
    pub shutdown_drain_cap: Duration,
    pub error_codes: WireErrorCodes,
}

impl Default for AsyncWorkerConfig {
    fn default() -> Self {
        Self {
            protocol_version: DEFAULT_WIRE_PROTOCOL_VERSION.to_string(),
            worker_version: env!("CARGO_PKG_VERSION").to_string(),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_inflight: 64,
            outbound_queue_capacity: 256,
            pong_queue_capacity: 64,
            shutdown_drain_cap: Duration::from_secs(5),
            error_codes: WireErrorCodes::default(),
        }
    }
}

const RECENTLY_CANCELLED_CAP: usize = 256;

struct OutboundFrame {
    line: String,
    holds_permit: bool,
}

struct StdoutQueue {
    closed: bool,
    pongs: VecDeque<u64>,
    /// Bounded control-plane reply queue (`Configure` / early-cancel / overload / duplicate-id).
    /// Separated from data-plane `frame_slots` so the single inbound dispatch loop never blocks on
    /// saturated outbound stream chunks (keeping `Cancel` / `StreamCredit` / `Shutdown` live).
    control_frames: VecDeque<String>,
    frames: VecDeque<OutboundFrame>,
}

struct StdoutWriter {
    state: Mutex<StdoutQueue>,
    cv: Condvar,
    frame_slots: Semaphore,
    pong_cap: usize,
    control_cap: usize,
    max_frame_bytes: usize,
    error_codes: WireErrorCodes,
}

impl StdoutWriter {
    fn new(
        frame_cap: usize,
        pong_cap: usize,
        max_frame_bytes: usize,
        error_codes: WireErrorCodes,
    ) -> Arc<Self> {
        let control_cap = frame_cap.saturating_mul(2).max(64);
        Arc::new(Self {
            state: Mutex::new(StdoutQueue {
                closed: false,
                pongs: VecDeque::with_capacity(pong_cap),
                control_frames: VecDeque::with_capacity(control_cap.min(256)),
                frames: VecDeque::with_capacity(frame_cap),
            }),
            cv: Condvar::new(),
            frame_slots: Semaphore::new(frame_cap),
            pong_cap,
            control_cap,
            max_frame_bytes,
            error_codes,
        })
    }

    fn send_pong(&self, seq: u64) {
        let mut q = self.state.lock().unwrap();
        if q.closed {
            return;
        }
        while q.pongs.len() >= self.pong_cap {
            q.pongs.pop_front();
        }
        q.pongs.push_back(seq);
        self.cv.notify_one();
    }

    /// Synchronously enqueue a control-plane or early-reject reply without waiting on data-plane
    /// `frame_slots`. Returns `false` only if stdout is already closed.
    fn send_control_frame(&self, frame: &WorkerToHost) -> bool {
        let Ok(line) = encode_bounded_worker_frame(frame, self.max_frame_bytes, &self.error_codes)
        else {
            return true;
        };
        let mut q = self.state.lock().unwrap();
        if q.closed {
            return false;
        }
        if q.control_frames.len() < self.control_cap {
            q.control_frames.push_back(line);
            self.cv.notify_one();
        }
        true
    }

    /// Atomically fence a stream under `StdoutQueue`'s lock so no cloned [`AsyncStreamSender`]
    /// can enqueue any chunk after this point, and close its credit semaphore to wake waiters.
    fn close_stream_fence(&self, fence: &StreamFence) {
        {
            let _q = self.state.lock().unwrap();
            fence.mark_closed_locked();
        }
        fence.close_credits();
    }

    /// Synchronously append a terminal fallback frame to the FIFO outbound queue without blocking
    /// on `frame_slots` (bounded by `max_inflight`), preserving strict chunk -> `StreamEnd` order
    /// and atomically fencing `stream_fence` when present.
    fn send_terminal_bypass(&self, frame: &WorkerToHost, stream_fence: Option<&StreamFence>) {
        let encoded = encode_bounded_worker_frame(frame, self.max_frame_bytes, &self.error_codes);
        {
            let mut q = self.state.lock().unwrap();
            if let Some(fence) = stream_fence {
                fence.mark_closed_locked();
            }
            if !q.closed {
                if let Ok(line) = encoded {
                    q.frames.push_back(OutboundFrame {
                        line,
                        holds_permit: false,
                    });
                    self.cv.notify_one();
                }
            }
        }
        if let Some(fence) = stream_fence {
            fence.close_credits();
        }
    }

    async fn send_frame(&self, frame: WorkerToHost) -> Result<(), ()> {
        let line = encode_bounded_worker_frame(&frame, self.max_frame_bytes, &self.error_codes)
            .map_err(|_| ())?;
        self.send_encoded(line).await
    }

    async fn send_encoded(&self, line: String) -> Result<(), ()> {
        let permit = self.frame_slots.acquire().await.map_err(|_| ())?;
        permit.forget();
        let mut q = self.state.lock().unwrap();
        if q.closed {
            self.frame_slots.add_permits(1);
            return Err(());
        }
        q.frames.push_back(OutboundFrame {
            line,
            holds_permit: true,
        });
        self.cv.notify_one();
        Ok(())
    }

    async fn send_stream_chunk(
        &self,
        line: String,
        fence: &StreamFence,
        cancel: Option<&WorkerCancelToken>,
    ) -> Result<(), ChunkSendError> {
        let permit = match cancel {
            Some(tok) => {
                if tok.is_cancelled() {
                    return Err(ChunkSendError::Cancelled);
                }
                tokio::select! {
                    biased;
                    _ = tok.cancelled() => return Err(ChunkSendError::Cancelled),
                    p = self.frame_slots.acquire() => p.map_err(|_| ChunkSendError::OutboundClosed)?,
                }
            }
            None => self
                .frame_slots
                .acquire()
                .await
                .map_err(|_| ChunkSendError::OutboundClosed)?,
        };
        let mut q = self.state.lock().unwrap();
        if fence.is_closed() {
            drop(q);
            drop(permit);
            return Err(ChunkSendError::StreamClosed);
        }
        if q.closed {
            drop(q);
            drop(permit);
            return Err(ChunkSendError::OutboundClosed);
        }
        if cancel.is_some_and(WorkerCancelToken::is_cancelled) {
            drop(q);
            drop(permit);
            return Err(ChunkSendError::Cancelled);
        }
        permit.forget();
        q.frames.push_back(OutboundFrame {
            line,
            holds_permit: true,
        });
        self.cv.notify_one();
        Ok(())
    }

    fn close(&self) {
        let mut q = self.state.lock().unwrap();
        q.closed = true;
        self.frame_slots.close();
        self.cv.notify_all();
    }

    fn pop_next(&self) -> Option<String> {
        let mut q = self.state.lock().unwrap();
        loop {
            if let Some(seq) = q.pongs.pop_front() {
                if let Ok(line) = serde_json::to_string(&WorkerToHost::Pong { seq }) {
                    return Some(line);
                }
            }
            if let Some(line) = q.control_frames.pop_front() {
                return Some(line);
            }
            if let Some(entry) = q.frames.pop_front() {
                if entry.holds_permit {
                    self.frame_slots.add_permits(1);
                }
                return Some(entry.line);
            }
            if q.closed {
                return None;
            }
            q = self.cv.wait(q).unwrap();
        }
    }
}

struct CloseStdoutOnDrop(Arc<StdoutWriter>);

impl Drop for CloseStdoutOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

#[derive(Clone, Copy)]
enum InFlightKind {
    Req,
    Stream,
}

struct ActiveTask {
    token: WorkerCancelToken,
    abort: Option<tokio::task::AbortHandle>,
}

struct InFlightGuard {
    id: u64,
    kind: InFlightKind,
    settled: bool,
    stdout: Arc<StdoutWriter>,
    stream_fence: Option<Arc<StreamFence>>,
    active: Arc<Mutex<HashMap<u64, ActiveTask>>>,
    stream_credits: Arc<Mutex<HashMap<u64, Arc<Semaphore>>>>,
    idle_notify: Arc<Notify>,
}

impl InFlightGuard {
    fn mark_settled(&mut self) {
        self.settled = true;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.settled {
            let err = if std::thread::panicking() {
                WireErrorPayload::new(
                    "host_panic",
                    "internal",
                    "unknown",
                    "never",
                    "worker request task panicked before sending settlement frame",
                )
            } else {
                WireErrorPayload::host_cancel(
                    "unknown",
                    "worker request task aborted during shutdown",
                )
            };
            let frame = match self.kind {
                InFlightKind::Req => WorkerToHost::Res {
                    id: self.id,
                    ok: None,
                    err: Some(err),
                },
                InFlightKind::Stream => WorkerToHost::StreamEnd {
                    id: self.id,
                    err: Some(err),
                },
            };
            self.stdout
                .send_terminal_bypass(&frame, self.stream_fence.as_deref());
        } else if let Some(fence) = self.stream_fence.as_deref() {
            self.stdout.close_stream_fence(fence);
        }
        self.stream_credits.lock().unwrap().remove(&self.id);
        let empty = {
            let mut map = self.active.lock().unwrap();
            map.remove(&self.id);
            map.is_empty()
        };
        if empty {
            self.idle_notify.notify_waiters();
        }
    }
}

enum InboundEvent {
    Frame(HostToWorker),
    Malformed(String),
    TooLong,
    Io(io::Error),
    Eof,
}

/// Run the concurrent `cordis-process/1` stdio loop on process `stdin`/`stdout` with default config.
pub async fn run_async_stdio_worker<H: AsyncWorkerHandler>(handler: H) -> io::Result<()> {
    run_async_stdio_worker_with_config(handler, AsyncWorkerConfig::default()).await
}

/// Run the concurrent `cordis-process/1` stdio loop on process `stdin`/`stdout` with custom config.
pub async fn run_async_stdio_worker_with_config<H: AsyncWorkerHandler>(
    handler: H,
    config: AsyncWorkerConfig,
) -> io::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    run_async_stdio_worker_io(BufReader::new(stdin), stdout, handler, config).await
}

/// Run the concurrent `cordis-process/1` stdio loop over arbitrary `BufRead + Send + 'static`
/// and `Write + Send + 'static` streams.
pub async fn run_async_stdio_worker_io<R, W, H>(
    mut reader: R,
    mut writer: W,
    handler: H,
    config: AsyncWorkerConfig,
) -> io::Result<()>
where
    R: BufRead + Send + 'static,
    W: Write + Send + 'static,
    H: AsyncWorkerHandler,
{
    let handler = Arc::new(handler);
    let max_frame_bytes = config.max_frame_bytes.max(1024);
    let max_inflight = config.max_inflight.max(1);
    let outbound_cap = config.outbound_queue_capacity.max(8);
    let pong_cap = config.pong_queue_capacity.max(8);
    let error_codes = config.error_codes.clone();

    let mut capabilities = handler.capabilities();
    if !capabilities
        .iter()
        .any(|c| c == crate::wire::CAPABILITY_STREAM)
    {
        capabilities.push(crate::wire::CAPABILITY_STREAM.to_string());
    }
    if !capabilities
        .iter()
        .any(|c| c.starts_with("max_frame_bytes="))
    {
        capabilities.push(format!("max_frame_bytes={max_frame_bytes}"));
    }
    write_worker_frame(
        &mut writer,
        &WorkerToHost::Hello {
            proto: config.protocol_version.clone(),
            worker_version: config.worker_version.clone(),
            pid: std::process::id(),
            capabilities,
        },
        max_frame_bytes,
        &error_codes,
    )?;

    let (in_tx, mut in_rx) = mpsc::channel::<InboundEvent>(outbound_cap);
    let stdout = StdoutWriter::new(outbound_cap, pong_cap, max_frame_bytes, error_codes.clone());

    let stdout_in = stdout.clone();
    let reader_handle = std::thread::Builder::new()
        .name("cordis-worker-stdin".to_string())
        .spawn(move || loop {
            match read_bounded_line(&mut reader, max_frame_bytes) {
                Ok(BoundedLine::Eof) => {
                    let _ = in_tx.blocking_send(InboundEvent::Eof);
                    break;
                }
                Ok(BoundedLine::TooLong(_)) => {
                    let _ = in_tx.blocking_send(InboundEvent::TooLong);
                    break;
                }
                Ok(BoundedLine::TruncatedEof(bytes)) | Ok(BoundedLine::Line(bytes)) => {
                    if bytes.iter().all(|b| b.is_ascii_whitespace()) {
                        continue;
                    }
                    match serde_json::from_slice::<HostToWorker>(&bytes) {
                        Ok(HostToWorker::Ping { seq }) => {
                            stdout_in.send_pong(seq);
                        }
                        Ok(frame) => {
                            let is_shutdown = matches!(frame, HostToWorker::Shutdown { .. });
                            if in_tx.blocking_send(InboundEvent::Frame(frame)).is_err()
                                || is_shutdown
                            {
                                break;
                            }
                        }
                        Err(err) => {
                            let _ = in_tx.blocking_send(InboundEvent::Malformed(err.to_string()));
                            break;
                        }
                    }
                }
                Err(err) => {
                    let _ = in_tx.blocking_send(InboundEvent::Io(err));
                    break;
                }
            }
        })?;

    let stdout_out = stdout.clone();
    let (writer_done_tx, writer_done_rx) = tokio::sync::oneshot::channel::<io::Result<()>>();
    let writer_handle = std::thread::Builder::new()
        .name("cordis-worker-stdout".to_string())
        .spawn(move || {
            let _close_guard = CloseStdoutOnDrop(stdout_out.clone());
            let res = (|| -> io::Result<()> {
                while let Some(line) = stdout_out.pop_next() {
                    write_encoded_line(&mut writer, line)?;
                }
                Ok(())
            })();
            let _ = writer_done_tx.send(res);
        })?;

    let active: Arc<Mutex<HashMap<u64, ActiveTask>>> = Arc::new(Mutex::new(HashMap::new()));
    let worker_subtasks = Arc::new(SubtaskTracker::default());
    let stream_credits: Arc<Mutex<HashMap<u64, Arc<Semaphore>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let idle_notify = Arc::new(Notify::new());
    let mut recently_cancelled: VecDeque<u64> = VecDeque::with_capacity(RECENTLY_CANCELLED_CAP);
    let inflight = Arc::new(Semaphore::new(max_inflight));
    let mut shutdown_deadline: Option<Duration> = None;

    let loop_res: io::Result<()> = loop {
        let Some(ev) = in_rx.recv().await else {
            break Ok(());
        };
        match ev {
            InboundEvent::Eof => break Ok(()),
            InboundEvent::Io(err) => break Err(err),
            InboundEvent::TooLong => {
                break Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "inbound host wire frame exceeded max_frame_bytes",
                ));
            }
            InboundEvent::Malformed(msg) => {
                break Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("malformed host wire frame: {msg}"),
                ));
            }
            InboundEvent::Frame(frame) => match frame {
                HostToWorker::Ping { seq } => {
                    stdout.send_pong(seq);
                }
                HostToWorker::Configure { id, config: cfg } => {
                    let res = handler.on_configure(cfg).await;
                    let reply = match res {
                        Ok(()) => WorkerToHost::Res {
                            id,
                            ok: Some(Value::Bool(true)),
                            err: None,
                        },
                        Err(err) => WorkerToHost::Res {
                            id,
                            ok: None,
                            err: Some(err),
                        },
                    };
                    if !stdout.send_control_frame(&reply) {
                        break Ok(());
                    }
                }
                HostToWorker::StreamCredit { id, credits } => {
                    if let Some(sem) = stream_credits.lock().unwrap().get(&id).cloned() {
                        let add = (credits as usize)
                            .min(Semaphore::MAX_PERMITS.saturating_sub(sem.available_permits()));
                        if add > 0 {
                            sem.add_permits(add);
                        }
                    }
                }
                HostToWorker::Cancel { id, .. } => {
                    if let Some(tok) = active.lock().unwrap().get(&id).map(|e| e.token.clone()) {
                        tok.cancel();
                    } else {
                        if recently_cancelled.len() >= RECENTLY_CANCELLED_CAP {
                            recently_cancelled.pop_front();
                        }
                        recently_cancelled.push_back(id);
                    }
                }
                HostToWorker::Shutdown { deadline_ms } => {
                    shutdown_deadline =
                        Some(Duration::from_millis(deadline_ms).min(config.shutdown_drain_cap));
                    break Ok(());
                }
                HostToWorker::Req {
                    id,
                    method,
                    args,
                    deadline_ms,
                    correlation_id,
                    caller,
                    call_id,
                    parent_call_id,
                } => {
                    if let Some(pos) = recently_cancelled.iter().position(|&c| c == id) {
                        recently_cancelled.remove(pos);
                        let _ = stdout.send_control_frame(&WorkerToHost::Res {
                            id,
                            ok: None,
                            err: Some(WireErrorPayload::host_cancel(
                                "not_executed",
                                "request cancelled before dispatch",
                            )),
                        });
                        continue;
                    }
                    let Ok(permit) = inflight.clone().try_acquire_owned() else {
                        let _ = stdout.send_control_frame(&WorkerToHost::Res {
                            id,
                            ok: None,
                            err: Some(WireErrorPayload::new(
                                error_codes.unavailable.clone(),
                                "overload",
                                "not_executed",
                                "safe",
                                format!("worker max_inflight ({max_inflight}) exceeded"),
                            )),
                        });
                        continue;
                    };
                    let token = WorkerCancelToken::new_with_subtasks(worker_subtasks.clone());
                    let inserted = {
                        let mut map = active.lock().unwrap();
                        if let std::collections::hash_map::Entry::Vacant(e) = map.entry(id) {
                            e.insert(ActiveTask {
                                token: token.clone(),
                                abort: None,
                            });
                            true
                        } else {
                            false
                        }
                    };
                    if !inserted {
                        let _ = stdout.send_control_frame(&WorkerToHost::Res {
                            id,
                            ok: None,
                            err: Some(WireErrorPayload::protocol_unknown(
                                &error_codes,
                                format!("duplicate in-flight request id {id}"),
                            )),
                        });
                        continue;
                    }
                    let mut guard = InFlightGuard {
                        id,
                        kind: InFlightKind::Req,
                        settled: false,
                        stdout: stdout.clone(),
                        stream_fence: None,
                        active: active.clone(),
                        stream_credits: stream_credits.clone(),
                        idle_notify: idle_notify.clone(),
                    };
                    let task_subtask = worker_subtasks.track();
                    let handler = handler.clone();
                    let stdout = stdout.clone();
                    let handle = tokio::spawn(async move {
                        let _task_subtask = task_subtask;
                        let _permit = permit;
                        let req = WorkerRequest {
                            id,
                            method,
                            args,
                            deadline_ms,
                            correlation_id,
                            caller,
                            call_id,
                            parent_call_id,
                        };
                        let res = run_with_deadline(
                            deadline_ms,
                            &token,
                            handler.handle(req, token.clone()),
                        )
                        .await;
                        let reply = match res {
                            Ok(val) => WorkerToHost::Res {
                                id,
                                ok: Some(val),
                                err: None,
                            },
                            Err(err) => WorkerToHost::Res {
                                id,
                                ok: None,
                                err: Some(err),
                            },
                        };
                        if stdout.send_frame(reply).await.is_ok() {
                            guard.mark_settled();
                        }
                        drop(guard);
                    });
                    if let Some(entry) = active.lock().unwrap().get_mut(&id) {
                        entry.abort = Some(handle.abort_handle());
                    }
                }
                HostToWorker::ReqStream {
                    id,
                    method,
                    args,
                    initial_credits,
                    deadline_ms,
                    correlation_id,
                    caller,
                    call_id,
                    parent_call_id,
                } => {
                    if let Some(pos) = recently_cancelled.iter().position(|&c| c == id) {
                        recently_cancelled.remove(pos);
                        let _ = stdout.send_control_frame(&WorkerToHost::StreamEnd {
                            id,
                            err: Some(WireErrorPayload::host_cancel(
                                "not_executed",
                                "stream request cancelled before dispatch",
                            )),
                        });
                        continue;
                    }
                    let Ok(permit) = inflight.clone().try_acquire_owned() else {
                        let _ = stdout.send_control_frame(&WorkerToHost::StreamEnd {
                            id,
                            err: Some(WireErrorPayload::new(
                                error_codes.unavailable.clone(),
                                "overload",
                                "not_executed",
                                "safe",
                                format!("worker max_inflight ({max_inflight}) exceeded"),
                            )),
                        });
                        continue;
                    };
                    let token = WorkerCancelToken::new_with_subtasks(worker_subtasks.clone());
                    let credits = Arc::new(Semaphore::new(
                        (initial_credits.max(1) as usize).min(Semaphore::MAX_PERMITS),
                    ));
                    let stream_fence = Arc::new(StreamFence::new(credits.clone()));
                    let inserted = {
                        let mut map = active.lock().unwrap();
                        if let std::collections::hash_map::Entry::Vacant(e) = map.entry(id) {
                            e.insert(ActiveTask {
                                token: token.clone(),
                                abort: None,
                            });
                            true
                        } else {
                            false
                        }
                    };
                    if !inserted {
                        let _ = stdout.send_control_frame(&WorkerToHost::StreamEnd {
                            id,
                            err: Some(WireErrorPayload::protocol_unknown(
                                &error_codes,
                                format!("duplicate in-flight stream request id {id}"),
                            )),
                        });
                        continue;
                    }
                    stream_credits.lock().unwrap().insert(id, credits);
                    let mut guard = InFlightGuard {
                        id,
                        kind: InFlightKind::Stream,
                        settled: false,
                        stdout: stdout.clone(),
                        stream_fence: Some(stream_fence.clone()),
                        active: active.clone(),
                        stream_credits: stream_credits.clone(),
                        idle_notify: idle_notify.clone(),
                    };
                    let task_subtask = worker_subtasks.track();
                    let handler = handler.clone();
                    let stdout = stdout.clone();
                    let codes = error_codes.clone();
                    let handle = tokio::spawn(async move {
                        let _task_subtask = task_subtask;
                        let _permit = permit;
                        let req = WorkerRequest {
                            id,
                            method,
                            args,
                            deadline_ms,
                            correlation_id,
                            caller,
                            call_id,
                            parent_call_id,
                        };
                        let sink = AsyncStreamSender {
                            id,
                            out: stdout.clone(),
                            cancel: token.clone(),
                            fence: stream_fence.clone(),
                            max_frame_bytes,
                            error_codes: codes,
                        };
                        let mut res = run_with_deadline(
                            deadline_ms,
                            &token,
                            handler.handle_stream(req, token.clone(), sink),
                        )
                        .await;
                        // Fence all cloned senders atomically under `StdoutQueue`'s lock BEFORE
                        // enqueuing `StreamEnd` so stray background tasks can never emit
                        // `StreamEnd(id) -> StreamChunk(id)` on the wire.
                        stdout.close_stream_fence(&stream_fence);
                        // Single source of truth at the framework boundary: once a stream has been
                        // cancelled before its terminal frame is sent, it must never settle as a
                        // clean `StreamEnd { err: None }` even if the handler returned `Ok(())`.
                        if res.is_ok() && token.is_cancelled() {
                            res = Err(WireErrorPayload::host_cancel(
                                "unknown",
                                "worker stream cancelled",
                            ));
                        }
                        if stdout
                            .send_frame(WorkerToHost::StreamEnd { id, err: res.err() })
                            .await
                            .is_ok()
                        {
                            guard.mark_settled();
                        }
                        drop(guard);
                    });
                    if let Some(entry) = active.lock().unwrap().get_mut(&id) {
                        entry.abort = Some(handle.abort_handle());
                    }
                }
            },
        }
    };

    // Unified shutdown budget covering BOTH active requests AND retiring tasks / detached reapers
    // via the worker-wide `worker_subtasks` tracker. Cooperative tasks finish and reap cleanly;
    // non-cooperative / blocking tasks that outlive the budget cannot be preempted in-process, so
    // shutdown flushes outbound frames and surfaces `io::ErrorKind::TimedOut` honestly rather than
    // silently returning `Ok(())`.
    const ABORT_REAP_GRACE: Duration = Duration::from_millis(50);
    let shutdown_hard_deadline = shutdown_deadline.and_then(checked_deadline_after);
    let tokens: Vec<WorkerCancelToken> = active
        .lock()
        .unwrap()
        .values()
        .map(|e| e.token.clone())
        .collect();
    for tok in &tokens {
        match (shutdown_deadline, shutdown_hard_deadline) {
            (Some(_), Some(deadline)) => tok.cancel_with_deadline(deadline),
            (Some(_), None) => tok.cancel(),
            (None, _) => tok.cancel_with_deadline(tokio::time::Instant::now()),
        }
    }
    if let Some(deadline) = shutdown_hard_deadline {
        let _ = tokio::time::timeout_at(
            deadline,
            wait_worker_idle(&active, &worker_subtasks, &idle_notify),
        )
        .await;
    } else if shutdown_deadline.is_some() {
        wait_worker_idle(&active, &worker_subtasks, &idle_notify).await;
    }
    let remaining_aborts: Vec<tokio::task::AbortHandle> = active
        .lock()
        .unwrap()
        .values()
        .filter_map(|e| e.abort.clone())
        .collect();
    for abort in remaining_aborts {
        abort.abort();
    }
    if !active.lock().unwrap().is_empty() || worker_subtasks.in_flight() > 0 {
        let _ = tokio::time::timeout(
            ABORT_REAP_GRACE,
            wait_worker_idle(&active, &worker_subtasks, &idle_notify),
        )
        .await;
    }
    const MIN_WRITER_FLUSH_GRACE: Duration = Duration::from_millis(100);
    let unreaped_active = active.lock().unwrap().len();
    let unreaped_subtasks = worker_subtasks.in_flight();
    stdout.close();
    drop(in_rx);
    // Bound waiting on the synchronous stdout writer thread so a blocked pipe `write`/`flush`
    // cannot hang `Shutdown` past its deadline. Because `writer_handle` is a detached OS thread
    // (not a Tokio blocking-pool task), timing out here never wedges Tokio runtime shutdown; T3
    // worker binaries MUST exit the OS process on `TimedOut` so the OS reclaims blocked I/O threads.
    let writer_deadline = match shutdown_hard_deadline {
        Some(hard) => {
            let cap_deadline = hard.checked_add(ABORT_REAP_GRACE).unwrap_or(hard);
            let min_grace = checked_deadline_after(MIN_WRITER_FLUSH_GRACE);
            match min_grace {
                Some(floor) if cap_deadline < floor => Some(floor),
                _ => Some(cap_deadline),
            }
        }
        None => checked_deadline_after(config.shutdown_drain_cap.max(MIN_WRITER_FLUSH_GRACE)),
    };
    let writer_res = match writer_deadline {
        Some(deadline) => match tokio::time::timeout_at(deadline, writer_done_rx).await {
            Ok(Ok(res)) => {
                let _ = writer_handle.join();
                res
            }
            Ok(Err(_)) => {
                let _ = writer_handle.join();
                Err(io::Error::other("worker writer thread panicked"))
            }
            Err(_) => {
                drop(writer_handle);
                drop(reader_handle);
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "worker shutdown timed out waiting for stdout writer flush \
                         (unreaped_active={unreaped_active}, unreaped_subtasks={unreaped_subtasks})"
                    ),
                ));
            }
        },
        None => match writer_done_rx.await {
            Ok(res) => {
                let _ = writer_handle.join();
                res
            }
            Err(_) => {
                let _ = writer_handle.join();
                Err(io::Error::other("worker writer thread panicked"))
            }
        },
    };
    drop(reader_handle);
    loop_res?;
    writer_res?;
    if unreaped_active > 0 || unreaped_subtasks > 0 {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "worker shutdown timed out with {unreaped_active} active and {unreaped_subtasks} unreaped tasks"
            ),
        ));
    }
    Ok(())
}

async fn wait_worker_idle(
    active: &Mutex<HashMap<u64, ActiveTask>>,
    worker_subtasks: &SubtaskTracker,
    idle_notify: &Notify,
) {
    loop {
        let active_notified = idle_notify.notified();
        tokio::pin!(active_notified);
        active_notified.as_mut().enable();
        if !active.lock().unwrap().is_empty() {
            active_notified.await;
            continue;
        }
        if worker_subtasks.in_flight() == 0 {
            return;
        }
        worker_subtasks.wait_idle().await;
    }
}

async fn run_with_deadline<T>(
    deadline_ms: Option<u64>,
    token: &WorkerCancelToken,
    fut: Pin<Box<dyn Future<Output = Result<T, WireErrorPayload>> + Send + '_>>,
) -> Result<T, WireErrorPayload> {
    match deadline_ms {
        Some(0) => {
            token.cancel();
            Err(WireErrorPayload::new(
                "host.timeout",
                "timeout",
                "not_executed",
                "safe",
                "worker request deadline_ms is 0",
            ))
        }
        Some(ms) => match checked_deadline_after(Duration::from_millis(ms)) {
            Some(deadline) => match tokio::time::timeout_at(deadline, fut).await {
                Ok(res) => res,
                Err(_) => {
                    token.cancel();
                    Err(WireErrorPayload::new(
                        "host.timeout",
                        "timeout",
                        "unknown",
                        "safe",
                        format!("worker request exceeded deadline_ms={ms}"),
                    ))
                }
            },
            None => fut.await,
        },
        None => fut.await,
    }
}

#[cfg(feature = "host")]
type OnConfigureCallback = Arc<
    dyn Fn(Value) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send>>
        + Send
        + Sync,
>;

/// Bridge any `#[cordis::service]` (`Arc<dyn ExternService>`) directly onto the T3 async stdio worker runtime.
#[cfg(feature = "host")]
pub struct ExternServiceWorkerAdapter {
    service: Arc<dyn cordis_core::ExternService>,
    on_configure: Option<OnConfigureCallback>,
    cancel_grace: Duration,
}

#[cfg(feature = "host")]
impl ExternServiceWorkerAdapter {
    pub fn new(service: Arc<dyn cordis_core::ExternService>) -> Self {
        Self {
            service,
            on_configure: None,
            cancel_grace: Duration::from_secs(2),
        }
    }

    pub fn with_on_configure<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), WireErrorPayload>> + Send + 'static,
    {
        self.on_configure = Some(Arc::new(move |cfg| Box::pin(callback(cfg))));
        self
    }

    /// Configure the cooperative cancel drain grace period for streaming calls before forcibly
    /// aborting an unresponsive producer task (default: 2s).
    pub fn with_cancel_grace(mut self, grace: Duration) -> Self {
        self.cancel_grace = grace;
        self
    }

    fn build_call_context(
        &self,
        req: &WorkerRequest,
        cancel: &WorkerCancelToken,
    ) -> (cordis_core::CallContext, CoreCancelBridge) {
        let bridge = cancel.bridge_core_cancel();
        let mut ctx = cordis_core::CallContext::detached(None)
            .with_cancel(bridge.token().clone())
            .with_span_ids(req.call_id.unwrap_or(0), req.parent_call_id.unwrap_or(0));
        if let Some(cid) = req.correlation_id.as_deref() {
            ctx = ctx.with_correlation_id(cid);
        }
        if let Some(ms) = req.deadline_ms {
            ctx = ctx.with_deadline_ms(ms);
        }
        if let Some(caller) = req.caller.as_ref() {
            ctx = ctx.with_caller(cordis_core::CallerIdentity {
                fiber_uid: caller.fiber_uid,
                plugin: caller.plugin.clone(),
                row_label: caller.row_label.clone(),
                is_root: caller.is_root,
            });
        }
        (ctx, bridge)
    }

    fn map_core_error(
        err: &(dyn std::error::Error + 'static),
        cancel: &WorkerCancelToken,
    ) -> WireErrorPayload {
        let payload = cordis_core::to_error_payload(err);
        if cancel.is_cancelled() && payload.category == "unknown" {
            return WireErrorPayload::host_cancel("unknown", payload.error);
        }
        WireErrorPayload::from(payload)
    }
}

#[cfg(feature = "host")]
impl AsyncWorkerHandler for ExternServiceWorkerAdapter {
    fn capabilities(&self) -> Vec<String> {
        self.service.methods()
    }

    fn on_configure(
        &self,
        config: Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
        match &self.on_configure {
            Some(cb) => cb(config),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn handle(
        &self,
        req: WorkerRequest,
        cancel: WorkerCancelToken,
    ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
        Box::pin(async move {
            let (call_ctx, _cancel_bridge) = self.build_call_context(&req, &cancel);
            self.service
                .call(call_ctx, req.method, req.args)
                .await
                .map_err(|err| Self::map_core_error(err.as_ref(), &cancel))
        })
    }

    fn handle_stream(
        &self,
        req: WorkerRequest,
        cancel: WorkerCancelToken,
        sender: AsyncStreamSender,
    ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
        Box::pin(async move {
            struct ProdTaskGuard {
                handle: Option<tokio::task::JoinHandle<()>>,
                core_cancel: cordis_core::CancelToken,
            }

            impl ProdTaskGuard {
                fn new(
                    handle: tokio::task::JoinHandle<()>,
                    core_cancel: cordis_core::CancelToken,
                ) -> Self {
                    Self {
                        handle: Some(handle),
                        core_cancel,
                    }
                }

                async fn abort_and_reap_bounded(
                    &mut self,
                    deadline: Option<tokio::time::Instant>,
                    deadline_watch: &mut watch::Receiver<Option<tokio::time::Instant>>,
                ) {
                    const MAX_COOP_REAP: Duration = Duration::from_millis(50);
                    const MIN_ABORT_REAP: Duration = Duration::from_millis(15);
                    self.core_cancel.cancel();
                    if let Some(mut handle) = self.handle.take() {
                        handle.abort();
                        if handle.is_finished() {
                            let _ = handle.await;
                            return;
                        }
                        let cap = checked_deadline_after(MAX_COOP_REAP);
                        let min_floor = checked_deadline_after(MIN_ABORT_REAP);
                        let bounded = [cap, deadline, *deadline_watch.borrow_and_update()]
                            .into_iter()
                            .flatten()
                            .min()
                            .map(|d| match min_floor {
                                Some(floor) if d < floor => floor,
                                _ => d,
                            });
                        let reaped = match bounded {
                            Some(d) => tokio::time::timeout_at(d, &mut handle).await.is_ok(),
                            None => {
                                let _ = (&mut handle).await;
                                true
                            }
                        };
                        if !reaped {
                            // Non-cooperative / blocking producer cannot be preempted in-process:
                            // hand the JoinHandle to a background reaper so this stream can emit
                            // its terminal frame promptly while the producer's `SubtaskGuard`
                            // remains held in the worker-wide `SubtaskTracker` until real exit.
                            tokio::spawn(async move {
                                let _ = handle.await;
                            });
                        }
                    }
                }

                async fn join(&mut self) -> Result<(), tokio::task::JoinError> {
                    match self.handle.as_mut() {
                        Some(handle) => {
                            let res = handle.await;
                            self.handle = None;
                            res
                        }
                        None => Ok(()),
                    }
                }
            }

            impl Drop for ProdTaskGuard {
                fn drop(&mut self) {
                    if let Some(handle) = self.handle.take() {
                        self.core_cancel.cancel();
                        handle.abort();
                    }
                }
            }

            async fn poll_before_deadline<F: Future>(
                deadline: Option<tokio::time::Instant>,
                deadline_watch: &mut watch::Receiver<Option<tokio::time::Instant>>,
                fut: F,
            ) -> Result<F::Output, ()> {
                tokio::pin!(fut);
                loop {
                    let effective = match (deadline, *deadline_watch.borrow_and_update()) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (Some(a), None) => Some(a),
                        (None, Some(b)) => Some(b),
                        (None, None) => None,
                    };
                    if let Some(eff) = effective {
                        if tokio::time::Instant::now() >= eff {
                            return Err(());
                        }
                        tokio::select! {
                            biased;
                            _ = tokio::time::sleep_until(eff) => return Err(()),
                            Ok(()) = deadline_watch.changed() => continue,
                            out = &mut fut => return Ok(out),
                        }
                    } else {
                        tokio::select! {
                            biased;
                            Ok(()) = deadline_watch.changed() => continue,
                            out = &mut fut => return Ok(out),
                        }
                    }
                }
            }

            let compute_cancel_deadline = |grace: Duration,
                                           req_deadline: Option<tokio::time::Instant>,
                                           tok: &WorkerCancelToken|
             -> Option<tokio::time::Instant> {
                [
                    checked_deadline_after(grace),
                    req_deadline,
                    tok.hard_deadline(),
                ]
                .into_iter()
                .flatten()
                .min()
            };

            let req_deadline = req
                .deadline_ms
                .and_then(|ms| checked_deadline_after(Duration::from_millis(ms)));
            let (call_ctx, cancel_bridge) = self.build_call_context(&req, &cancel);
            let core_cancel = cancel_bridge.token().clone();
            let window = self.service.stream_window().max(1);
            let (sink, mut stream) = cordis_core::StreamSink::new(window);
            let svc = self.service.clone();
            let method = req.method;
            let args = req.args;
            let prod_subtask = cancel.track_subtask();
            let mut prod = ProdTaskGuard::new(
                tokio::spawn(async move {
                    let _prod_subtask = prod_subtask;
                    async move {
                        if let Err(err) =
                            svc.call_stream(call_ctx, method, args, sink.clone()).await
                        {
                            sink.fail_after_drain_boxed(err);
                        }
                    }
                    .await;
                }),
                core_cancel.clone(),
            );

            let mut deadline_watch = cancel.subscribe_hard_deadline();
            let mut forward_err: Option<WireErrorPayload> = None;
            let mut cancel_observed = false;
            let mut cancel_deadline: Option<tokio::time::Instant> = None;
            let cancel_grace = self.cancel_grace;
            loop {
                let next = if cancel_observed {
                    match poll_before_deadline(cancel_deadline, &mut deadline_watch, stream.next())
                        .await
                    {
                        Ok(item) => item,
                        Err(()) => {
                            forward_err = Some(WireErrorPayload::host_cancel(
                                "unknown",
                                "worker stream cancelled",
                            ));
                            break;
                        }
                    }
                } else {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            // Propagate cancellation immediately and grant a bounded cooperative
                            // drain window (capped by request and shutdown deadlines) so the
                            // service can deliver buffered frames and its own structured cancel
                            // ErrorPayload (e.g. partial output / certainty).
                            cancel_observed = true;
                            core_cancel.cancel();
                            cancel_deadline =
                                compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                            continue;
                        }
                        item = stream.next() => item,
                    }
                };
                match next {
                    Ok(Some(chunk)) => {
                        if cancel_observed {
                            match poll_before_deadline(
                                cancel_deadline,
                                &mut deadline_watch,
                                sender.try_send_draining(chunk),
                            )
                            .await
                            {
                                Ok(Ok(true)) => {}
                                Ok(Ok(false)) => {
                                    // Zero credits remaining: yield cooperatively so a ready
                                    // producer can finish emitting its terminal cancel error
                                    // while `poll_before_deadline` strictly enforces the bound.
                                    tokio::task::yield_now().await;
                                }
                                Ok(Err(err)) => {
                                    forward_err = Some(err);
                                    break;
                                }
                                Err(()) => {
                                    forward_err = Some(WireErrorPayload::host_cancel(
                                        "unknown",
                                        "worker stream cancelled",
                                    ));
                                    break;
                                }
                            }
                        } else if let Err(err) = sender.send(chunk.clone()).await {
                            if cancel.is_cancelled() {
                                cancel_observed = true;
                                core_cancel.cancel();
                                cancel_deadline =
                                    compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                                match poll_before_deadline(
                                    cancel_deadline,
                                    &mut deadline_watch,
                                    sender.try_send_draining(chunk),
                                )
                                .await
                                {
                                    Ok(Ok(true)) => {}
                                    Ok(Ok(false)) => {
                                        tokio::task::yield_now().await;
                                    }
                                    Ok(Err(drain_err)) => {
                                        forward_err = Some(drain_err);
                                        break;
                                    }
                                    Err(()) => {
                                        forward_err = Some(WireErrorPayload::host_cancel(
                                            "unknown",
                                            "worker stream cancelled",
                                        ));
                                        break;
                                    }
                                }
                            } else {
                                forward_err = Some(err);
                                break;
                            }
                        }
                    }
                    Err(err) => {
                        forward_err = Some(Self::map_core_error(err.as_ref(), &cancel));
                        break;
                    }
                    Ok(None) => break,
                }
            }
            drop(stream);
            if let Some(err) = forward_err {
                drop(cancel_bridge);
                prod.abort_and_reap_bounded(cancel_deadline, &mut deadline_watch)
                    .await;
                return Err(err);
            }
            let prod_res = if cancel_observed || cancel.is_cancelled() {
                if !cancel_observed {
                    cancel_observed = true;
                    core_cancel.cancel();
                    cancel_deadline = compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                }
                match poll_before_deadline(cancel_deadline, &mut deadline_watch, prod.join()).await
                {
                    Ok(res) => res,
                    Err(()) => {
                        drop(cancel_bridge);
                        prod.abort_and_reap_bounded(cancel_deadline, &mut deadline_watch)
                            .await;
                        return Err(WireErrorPayload::host_cancel(
                            "unknown",
                            "worker stream cancelled",
                        ));
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        cancel_observed = true;
                        core_cancel.cancel();
                        cancel_deadline =
                            compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                        match poll_before_deadline(
                            cancel_deadline,
                            &mut deadline_watch,
                            prod.join(),
                        )
                        .await
                        {
                            Ok(res) => res,
                            Err(()) => {
                                drop(cancel_bridge);
                                prod.abort_and_reap_bounded(cancel_deadline, &mut deadline_watch)
                                    .await;
                                return Err(WireErrorPayload::host_cancel(
                                    "unknown",
                                    "worker stream cancelled",
                                ));
                            }
                        }
                    }
                    res = prod.join() => res,
                }
            };
            drop(cancel_bridge);
            if let Err(join_err) = prod_res {
                if join_err.is_panic() {
                    return Err(WireErrorPayload::new(
                        "host_panic",
                        "internal",
                        "unknown",
                        "never",
                        "worker stream provider panicked",
                    ));
                }
            }
            if cancel_observed || cancel.is_cancelled() {
                return Err(WireErrorPayload::host_cancel(
                    "unknown",
                    "worker stream cancelled",
                ));
            }
            Ok(())
        })
    }
}

/// Serve any `#[cordis::service]` (`Arc<dyn ExternService>`) over `stdin`/`stdout` as a concurrent T3 worker.
#[cfg(feature = "host")]
pub async fn serve_extern_service(
    service: Arc<dyn cordis_core::ExternService>,
    config: AsyncWorkerConfig,
) -> io::Result<()> {
    run_async_stdio_worker_with_config(ExternServiceWorkerAdapter::new(service), config).await
}

/// Serve any `#[cordis::service]` contract implementation over `stdin`/`stdout` as a concurrent T3 worker.
///
/// First-class Tier-3 entrypoint: pass `<Trait>Service` and `Arc<Impl>` directly, e.g.
/// `serve_service(GreeterService, Arc::new(GreeterImpl), AsyncWorkerConfig::default()).await`.
#[cfg(feature = "host")]
pub async fn serve_service<S, T>(
    _contract: S,
    service: Arc<T>,
    config: AsyncWorkerConfig,
) -> io::Result<()>
where
    T: Send + Sync + 'static,
    S: cordis_core::ServiceContract<T>,
{
    serve_extern_service(S::build_service(service), config).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufReader;

    struct PipeReader {
        rx: std::sync::mpsc::Receiver<Vec<u8>>,
        buf: Vec<u8>,
        pos: usize,
    }

    impl io::Read for PipeReader {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            while self.pos >= self.buf.len() {
                match self.rx.recv() {
                    Ok(chunk) => {
                        self.buf = chunk;
                        self.pos = 0;
                    }
                    Err(_) => return Ok(0),
                }
            }
            let n = (self.buf.len() - self.pos).min(out.len());
            out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    struct PipeWriter {
        tx: std::sync::mpsc::Sender<Vec<u8>>,
    }

    impl Write for PipeWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let _ = self.tx.send(buf.to_vec());
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct TestAsyncHandler {
        started: Arc<Notify>,
    }

    impl AsyncWorkerHandler for TestAsyncHandler {
        fn capabilities(&self) -> Vec<String> {
            vec!["slow".into(), "stream_nums".into()]
        }

        fn handle(
            &self,
            req: WorkerRequest,
            cancel: WorkerCancelToken,
        ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
            let started = self.started.clone();
            Box::pin(async move {
                match req.method.as_str() {
                    "slow" => {
                        started.notify_waiters();
                        tokio::select! {
                            _ = cancel.cancelled() => Err(WireErrorPayload::host_cancel("unknown", "cancelled")),
                            _ = tokio::time::sleep(Duration::from_secs(5)) => Ok(serde_json::json!({"ok": true})),
                        }
                    }
                    other => Ok(serde_json::json!({"echo": other})),
                }
            })
        }

        fn handle_stream(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
            sink: AsyncStreamSender,
        ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
            Box::pin(async move {
                sink.send(serde_json::json!(1)).await?;
                sink.send(serde_json::json!(2)).await?;
                Ok(())
            })
        }
    }

    fn send_frame(tx: &std::sync::mpsc::Sender<Vec<u8>>, frame: &HostToWorker) {
        let mut line = serde_json::to_string(frame).unwrap();
        line.push('\n');
        tx.send(line.into_bytes()).unwrap();
    }

    fn recv_frames(rx: &std::sync::mpsc::Receiver<Vec<u8>>) -> Vec<WorkerToHost> {
        let mut out = Vec::new();
        while let Ok(bytes) = rx.recv_timeout(Duration::from_secs(2)) {
            let text = String::from_utf8(bytes).unwrap();
            for line in text.lines() {
                if !line.trim().is_empty() {
                    out.push(serde_json::from_str(line).unwrap());
                }
            }
            if !out.is_empty() {
                break;
            }
        }
        out
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_worker_handles_concurrent_ping_cancel_and_stream() {
        let (host_tx, worker_rx) = std::sync::mpsc::channel();
        let (worker_tx, host_rx) = std::sync::mpsc::channel();
        let started = Arc::new(Notify::new());
        let handler = TestAsyncHandler {
            started: started.clone(),
        };

        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: worker_rx,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                handler,
                AsyncWorkerConfig::default(),
            )
            .await
        });

        let hello = recv_frames(&host_rx);
        assert!(matches!(hello.first(), Some(WorkerToHost::Hello { .. })));

        // Start a slow request, wait until it enters, then send Ping and ensure Pong arrives immediately.
        let entered = started.notified();
        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 1,
                method: "slow".into(),
                args: Value::Null,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        entered.await;

        send_frame(&host_tx, &HostToWorker::Ping { seq: 42 });
        let pong = recv_frames(&host_rx);
        assert!(matches!(pong.first(), Some(WorkerToHost::Pong { seq: 42 })));

        // Cancel slow request -> Res with host_cancel.
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 1,
                reason: "test".into(),
            },
        );
        let res = recv_frames(&host_rx);
        assert!(matches!(
            res.first(),
            Some(WorkerToHost::Res { id: 1, ok: None, err: Some(e) }) if e.category == "cancel"
        ));

        // Stream request -> 2 chunks + StreamEnd(None).
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 2,
                method: "stream_nums".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let mut seen = Vec::new();
        while seen.len() < 3 {
            seen.extend(recv_frames(&host_rx));
        }
        assert!(matches!(
            &seen[0],
            WorkerToHost::StreamChunk { id: 2, chunk } if *chunk == serde_json::json!(1)
        ));
        assert!(matches!(
            &seen[1],
            WorkerToHost::StreamChunk { id: 2, chunk } if *chunk == serde_json::json!(2)
        ));
        assert!(matches!(
            &seen[2],
            WorkerToHost::StreamEnd { id: 2, err: None }
        ));

        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
        worker_task.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancel_token_and_ping_bypass_and_recently_cancelled_and_shutdown_drain() {
        // 1. WorkerCancelToken::cancelled() race-free across tasks.
        for _ in 0..20 {
            let tok = WorkerCancelToken::new();
            let tok2 = tok.clone();
            let h = tokio::spawn(async move {
                tok2.cancelled().await;
            });
            tokio::task::yield_now().await;
            tok.cancel();
            tokio::time::timeout(Duration::from_secs(1), h)
                .await
                .expect("cancelled() must not hang")
                .unwrap();
        }

        struct ConfigAndDrainHandler {
            cfg_entered: Arc<Notify>,
            cfg_release: Arc<Notify>,
            slow_entered: Arc<Notify>,
        }

        impl AsyncWorkerHandler for ConfigAndDrainHandler {
            fn capabilities(&self) -> Vec<String> {
                vec!["drainable".into()]
            }

            fn on_configure(
                &self,
                _config: Value,
            ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>>
            {
                let entered = self.cfg_entered.clone();
                let release = self.cfg_release.clone();
                Box::pin(async move {
                    entered.notify_waiters();
                    release.notified().await;
                    Ok(())
                })
            }

            fn handle(
                &self,
                req: WorkerRequest,
                cancel: WorkerCancelToken,
            ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>>
            {
                let slow_entered = self.slow_entered.clone();
                Box::pin(async move {
                    if req.method == "drainable" {
                        slow_entered.notify_waiters();
                        cancel.cancelled().await;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(serde_json::json!({"drained": true}))
                    } else {
                        Ok(Value::Null)
                    }
                })
            }
        }

        let (host_tx, worker_rx) = std::sync::mpsc::channel();
        let (worker_tx, host_rx) = std::sync::mpsc::channel();
        let cfg_entered = Arc::new(Notify::new());
        let cfg_release = Arc::new(Notify::new());
        let slow_entered = Arc::new(Notify::new());
        let handler = ConfigAndDrainHandler {
            cfg_entered: cfg_entered.clone(),
            cfg_release: cfg_release.clone(),
            slow_entered: slow_entered.clone(),
        };

        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: worker_rx,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                handler,
                AsyncWorkerConfig::default(),
            )
            .await
        });

        let hello = recv_frames(&host_rx);
        match hello.first() {
            Some(WorkerToHost::Hello { capabilities, .. }) => {
                assert!(capabilities.iter().any(|c| c == "stream"));
                assert!(
                    capabilities
                        .iter()
                        .any(|c| c.starts_with("max_frame_bytes=")),
                    "Hello must advertise max_frame_bytes capability: {capabilities:?}"
                );
            }
            other => panic!("expected Hello frame, got {other:?}"),
        }

        // 2. Ping short-circuits even while on_configure blocks the dispatch loop.
        let cfg_wait = cfg_entered.notified();
        send_frame(
            &host_tx,
            &HostToWorker::Configure {
                id: 10,
                config: serde_json::json!({"k": 1}),
            },
        );
        cfg_wait.await;
        send_frame(&host_tx, &HostToWorker::Ping { seq: 99 });
        let pong = recv_frames(&host_rx);
        assert!(matches!(pong.first(), Some(WorkerToHost::Pong { seq: 99 })));
        cfg_release.notify_waiters();
        let cfg_res = recv_frames(&host_rx);
        assert!(matches!(
            cfg_res.first(),
            Some(WorkerToHost::Res {
                id: 10,
                ok: Some(_),
                err: None
            })
        ));

        // 3. Cancel overtaking Req hits recently_cancelled -> not_executed.
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 11,
                reason: "early".into(),
            },
        );
        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 11,
                method: "drainable".into(),
                args: Value::Null,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let early_res = recv_frames(&host_rx);
        assert!(matches!(
            early_res.first(),
            Some(WorkerToHost::Res { id: 11, err: Some(e), .. }) if e.certainty == "not_executed"
        ));

        // 4. Shutdown drains in-flight task's final Res before closing stdout.
        let slow_wait = slow_entered.notified();
        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 12,
                method: "drainable".into(),
                args: Value::Null,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        slow_wait.await;
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 1000 });
        let drain_res = recv_frames(&host_rx);
        assert!(matches!(
            drain_res.first(),
            Some(WorkerToHost::Res { id: 12, ok: Some(v), err: None }) if *v == serde_json::json!({"drained": true})
        ));
        worker_task.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn panicking_req_and_stream_tasks_settle_host_panic_and_broken_writer_never_deadlocks() {
        // 1. Panicking Req & ReqStream handlers must emit host_panic instead of hanging host.
        struct PanicHandler;
        impl AsyncWorkerHandler for PanicHandler {
            fn capabilities(&self) -> Vec<String> {
                vec!["boom".into(), "boom_stream".into()]
            }
            fn handle(
                &self,
                _req: WorkerRequest,
                _cancel: WorkerCancelToken,
            ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>>
            {
                Box::pin(async move {
                    panic!("intentional req panic");
                })
            }
            fn handle_stream(
                &self,
                _req: WorkerRequest,
                _cancel: WorkerCancelToken,
                _sink: AsyncStreamSender,
            ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>>
            {
                Box::pin(async move {
                    panic!("intentional stream panic");
                })
            }
        }

        let (host_tx, worker_rx) = std::sync::mpsc::channel();
        let (worker_tx, host_rx) = std::sync::mpsc::channel();
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: worker_rx,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                PanicHandler,
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let hello = recv_frames(&host_rx);
        match hello.first() {
            Some(WorkerToHost::Hello { capabilities, .. }) => {
                assert!(capabilities.iter().any(|c| c == "stream"));
                assert!(
                    capabilities
                        .iter()
                        .any(|c| c.starts_with("max_frame_bytes=")),
                    "Hello must advertise max_frame_bytes capability: {capabilities:?}"
                );
            }
            other => panic!("expected Hello frame, got {other:?}"),
        }

        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 1,
                method: "boom".into(),
                args: Value::Null,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let req_res = recv_frames(&host_rx);
        assert!(matches!(
            req_res.first(),
            Some(WorkerToHost::Res { id: 1, ok: None, err: Some(e) }) if e.code == "host_panic"
        ));

        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 2,
                method: "boom_stream".into(),
                args: Value::Null,
                initial_credits: 2,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let stream_res = recv_frames(&host_rx);
        assert!(matches!(
            stream_res.first(),
            Some(WorkerToHost::StreamEnd { id: 2, err: Some(e) }) if e.code == "host_panic"
        ));
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
        worker_task.await.unwrap().unwrap();

        // 2. BrokenPipe in writer thread closes StdoutWriter via RAII guard so senders never deadlock.
        struct BrokenAfterOneWriter {
            writes: usize,
            broken_notify: Arc<Notify>,
        }
        impl Write for BrokenAfterOneWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.writes += 1;
                if self.writes > 1 {
                    self.broken_notify.notify_waiters();
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken"));
                }
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let (host_tx2, worker_rx2) = std::sync::mpsc::channel();
        let broken_notify = Arc::new(Notify::new());
        let broken_notify_w = broken_notify.clone();
        let broken_wait = broken_notify.notified();
        let cfg = AsyncWorkerConfig {
            outbound_queue_capacity: 8,
            ..AsyncWorkerConfig::default()
        };
        let worker_task2 = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: worker_rx2,
                    buf: Vec::new(),
                    pos: 0,
                }),
                BrokenAfterOneWriter {
                    writes: 0,
                    broken_notify: broken_notify_w,
                },
                PanicHandler,
                cfg,
            )
            .await
        });
        for id in 1..=20 {
            send_frame(
                &host_tx2,
                &HostToWorker::Req {
                    id,
                    method: "boom".into(),
                    args: Value::Null,
                    deadline_ms: None,
                    correlation_id: None,
                    caller: None,
                    call_id: None,
                    parent_call_id: None,
                },
            );
        }
        broken_wait.await;
        drop(host_tx2);
        let res = tokio::time::timeout(Duration::from_secs(2), worker_task2)
            .await
            .expect("broken writer must never deadlock worker")
            .unwrap();
        assert!(res.is_err());
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn core_cancel_bridge_aborts_on_drop_and_extern_adapter_supports_configure_and_stream_panic(
    ) {
        // 1. CoreCancelBridge aborts its background task when dropped after normal completion.
        let tok = WorkerCancelToken::new();
        for _ in 0..50 {
            let bridge = tok.bridge_core_cancel();
            assert!(!bridge.token().is_cancelled());
            drop(bridge);
        }
        tokio::task::yield_now().await;

        // 2. ExternServiceWorkerAdapter::with_on_configure + stream producer panic propagation.
        struct Svc;
        impl cordis_core::ExternService for Svc {
            fn service(&self) -> &str {
                "svc"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["panic_stream".into()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _method: String,
                _args: cordis_core::Config,
            ) -> cordis_core::BoxFuture<cordis_core::Result<cordis_core::Config>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                _ctx: cordis_core::CallContext,
                _method: String,
                _args: cordis_core::Config,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                Box::pin(async move {
                    let _ = sink.send(serde_json::json!(1)).await;
                    panic!("stream producer exploded");
                })
            }
        }

        let adapter =
            ExternServiceWorkerAdapter::new(Arc::new(Svc)).with_on_configure(|cfg| async move {
                if cfg.get("reject").and_then(|v| v.as_bool()) == Some(true) {
                    return Err(WireErrorPayload::new(
                        "bad_cfg",
                        "business",
                        "not_executed",
                        "never",
                        "rejected",
                    ));
                }
                Ok(())
            });

        let (host_tx, worker_rx) = std::sync::mpsc::channel();
        let (worker_tx, host_rx) = std::sync::mpsc::channel();
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: worker_rx,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                adapter,
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let hello = recv_frames(&host_rx);
        match hello.first() {
            Some(WorkerToHost::Hello { capabilities, .. }) => {
                assert!(capabilities.iter().any(|c| c == "stream"));
                assert!(
                    capabilities
                        .iter()
                        .any(|c| c.starts_with("max_frame_bytes=")),
                    "Hello must advertise max_frame_bytes capability: {capabilities:?}"
                );
            }
            other => panic!("expected Hello frame, got {other:?}"),
        }

        send_frame(
            &host_tx,
            &HostToWorker::Configure {
                id: 1,
                config: serde_json::json!({"reject": true}),
            },
        );
        let cfg_res = recv_frames(&host_rx);
        assert!(matches!(
            cfg_res.first(),
            Some(WorkerToHost::Res { id: 1, err: Some(e), .. }) if e.code == "bad_cfg"
        ));

        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 2,
                method: "panic_stream".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let mut seen = Vec::new();
        while seen.len() < 2 {
            seen.extend(recv_frames(&host_rx));
        }
        assert!(matches!(&seen[0], WorkerToHost::StreamChunk { id: 2, .. }));
        assert!(matches!(
            &seen[1],
            WorkerToHost::StreamEnd { id: 2, err: Some(e) } if e.code == "host_panic"
        ));

        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
        worker_task.await.unwrap().unwrap();
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extern_service_worker_adapter_preserves_cooperative_stream_cancel_payload() {
        struct CooperativeCancelStreamSvc;
        impl cordis_core::ExternService for CooperativeCancelStreamSvc {
            fn service(&self) -> &str {
                "coop-cancel"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["run_stream".to_string()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                Box::pin(async move {
                    let _ = sink.send(serde_json::json!({ "delta": "part-1" })).await;
                    ctx.cancel().cancelled().await;
                    let _ = sink
                        .send(serde_json::json!({ "delta": "part-2-flush" }))
                        .await;
                    let payload =
                        cordis_core::ErrorPayload::new("[domain cancelled]\npartial summary")
                            .with_code("host_cancel")
                            .with_category("cancel")
                            .with_certainty("unknown")
                            .with_retry("never");
                    sink.fail_after_drain_payload(payload.clone());
                    Err(Box::new(payload) as cordis_core::Error)
                })
            }
        }

        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let adapter = ExternServiceWorkerAdapter::new(Arc::new(CooperativeCancelStreamSvc));
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                adapter,
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let _hello = recv_frames(&host_rx);

        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 7,
                method: "run_stream".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let first = recv_frames(&host_rx);
        assert!(matches!(
            first.first(),
            Some(WorkerToHost::StreamChunk { id: 7, chunk }) if chunk["delta"] == "part-1"
        ));

        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 7,
                reason: "host_cancel".into(),
            },
        );
        let seen = recv_until(
            &host_rx,
            Duration::from_secs(3),
            "StreamEnd(id=7)",
            |frames| {
                frames
                    .iter()
                    .any(|f| matches!(f, WorkerToHost::StreamEnd { id: 7, .. }))
            },
        );
        assert!(seen.iter().any(|f| matches!(
            f,
            WorkerToHost::StreamChunk { id: 7, chunk } if chunk["delta"] == "part-2-flush"
        )));
        assert!(seen.iter().any(|f| matches!(
            f,
            WorkerToHost::StreamEnd { id: 7, err: Some(e) }
                if e.code == "host_cancel"
                    && e.retry == "never"
                    && e.message.contains("partial summary")
        )));

        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
        join_worker(worker_task, Duration::from_secs(3)).await;
    }

    fn recv_until<F>(
        rx: &std::sync::mpsc::Receiver<Vec<u8>>,
        timeout: Duration,
        desc: &str,
        predicate: F,
    ) -> Vec<WorkerToHost>
    where
        F: Fn(&[WorkerToHost]) -> bool,
    {
        let deadline = std::time::Instant::now() + timeout;
        let mut seen = Vec::new();
        while !predicate(&seen) {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                panic!("timed out waiting for {desc}; frames seen so far: {seen:?}");
            };
            match rx.recv_timeout(remaining.min(Duration::from_millis(200))) {
                Ok(bytes) => {
                    let text = String::from_utf8(bytes).unwrap();
                    for line in text.lines() {
                        if !line.trim().is_empty() {
                            seen.push(serde_json::from_str(line).unwrap());
                        }
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    if predicate(&seen) {
                        break;
                    }
                    panic!("worker stdout disconnected before {desc}; frames seen: {seen:?}");
                }
            }
        }
        seen
    }

    async fn join_worker(handle: tokio::task::JoinHandle<io::Result<()>>, timeout: Duration) {
        let joined = tokio::time::timeout(timeout, handle)
            .await
            .expect("worker task did not exit within timeout")
            .expect("worker task panicked");
        joined.expect("worker io returned error");
    }

    #[cfg(feature = "host")]
    struct DropFlag(Arc<AtomicBool>);
    #[cfg(feature = "host")]
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[cfg(feature = "host")]
    async fn wait_flag(flag: &AtomicBool, timeout: Duration, desc: &str) {
        let deadline = tokio::time::Instant::now() + timeout;
        while !flag.load(Ordering::SeqCst) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {desc}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extern_service_worker_adapter_continuous_ready_zero_credit_respects_cancel_grace() {
        struct FirehoseSvc {
            dropped: Arc<AtomicBool>,
        }
        impl cordis_core::ExternService for FirehoseSvc {
            fn service(&self) -> &str {
                "firehose"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["flood".to_string()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn stream_window(&self) -> usize {
                64
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                let dropped = self.dropped.clone();
                Box::pin(async move {
                    let _guard = DropFlag(dropped);
                    let mut i = 0u64;
                    loop {
                        i += 1;
                        if sink.send(serde_json::json!({ "seq": i })).await
                            != cordis_core::PushOutcome::Sent
                        {
                            return Ok(());
                        }
                    }
                })
            }
        }

        for grace in [Duration::ZERO, Duration::from_millis(30)] {
            let dropped = Arc::new(AtomicBool::new(false));
            let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
            let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
            let adapter = ExternServiceWorkerAdapter::new(Arc::new(FirehoseSvc {
                dropped: dropped.clone(),
            }))
            .with_cancel_grace(grace);
            let worker_task = tokio::spawn(async move {
                run_async_stdio_worker_io(
                    BufReader::new(PipeReader {
                        rx: host_rx_reader,
                        buf: Vec::new(),
                        pos: 0,
                    }),
                    PipeWriter { tx: worker_tx },
                    adapter,
                    AsyncWorkerConfig::default(),
                )
                .await
            });
            let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
                f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
            });

            send_frame(
                &host_tx,
                &HostToWorker::ReqStream {
                    id: 11,
                    method: "flood".into(),
                    args: Value::Null,
                    initial_credits: 1,
                    deadline_ms: None,
                    correlation_id: None,
                    caller: None,
                    call_id: None,
                    parent_call_id: None,
                },
            );
            let _first = recv_until(&host_rx, Duration::from_secs(2), "first chunk", |f| {
                f.iter()
                    .any(|x| matches!(x, WorkerToHost::StreamChunk { id: 11, .. }))
            });

            // Zero credits remain and producer keeps flooding; cancel must terminate promptly.
            send_frame(
                &host_tx,
                &HostToWorker::Cancel {
                    id: 11,
                    reason: "host_cancel".into(),
                },
            );
            let seen = recv_until(
                &host_rx,
                Duration::from_secs(2),
                "StreamEnd(id=11) under zero credits",
                |f| {
                    f.iter()
                        .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 11, .. }))
                },
            );
            assert!(seen.iter().any(|f| matches!(
                f,
                WorkerToHost::StreamEnd { id: 11, err: Some(e) } if e.code == "host_cancel"
            )));
            wait_flag(&dropped, Duration::from_secs(2), "firehose producer drop").await;

            send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
            join_worker(worker_task, Duration::from_secs(2)).await;
        }
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extern_service_worker_adapter_post_cancel_eof_bounds_hung_producer_join() {
        struct CloseThenHangSvc {
            dropped: Arc<AtomicBool>,
        }
        impl cordis_core::ExternService for CloseThenHangSvc {
            fn service(&self) -> &str {
                "close-then-hang"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["run".to_string()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                let dropped = self.dropped.clone();
                Box::pin(async move {
                    let _guard = DropFlag(dropped);
                    let _ = sink.send(serde_json::json!({ "ok": 1 })).await;
                    ctx.cancel().cancelled().await;
                    // Close sink cleanly (yielding `Ok(None)`), then hang forever in cleanup.
                    sink.close();
                    std::future::pending::<()>().await;
                    Ok(())
                })
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let adapter = ExternServiceWorkerAdapter::new(Arc::new(CloseThenHangSvc {
            dropped: dropped.clone(),
        }))
        .with_cancel_grace(Duration::from_millis(40));
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                adapter,
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 12,
                method: "run".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let _first = recv_until(&host_rx, Duration::from_secs(2), "chunk", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamChunk { id: 12, .. }))
        });
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 12,
                reason: "host_cancel".into(),
            },
        );
        let seen = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=12)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 12, .. }))
        });
        assert!(seen.iter().any(|f| matches!(
            f,
            WorkerToHost::StreamEnd { id: 12, err: Some(e) } if e.code == "host_cancel"
        )));
        wait_flag(
            &dropped,
            Duration::from_secs(2),
            "post-cancel EOF hung producer abort",
        )
        .await;

        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
        join_worker(worker_task, Duration::from_secs(2)).await;
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extern_service_worker_adapter_request_deadline_and_shutdown_abort_stubborn_producer() {
        struct StubbornStreamSvc {
            started: Arc<Notify>,
            dropped: Arc<AtomicBool>,
        }
        impl cordis_core::ExternService for StubbornStreamSvc {
            fn service(&self) -> &str {
                "stubborn"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["hang".to_string()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                let started = self.started.clone();
                let dropped = self.dropped.clone();
                Box::pin(async move {
                    let _guard = DropFlag(dropped);
                    let _ = sink.send(serde_json::json!({ "started": true })).await;
                    started.notify_waiters();
                    std::future::pending::<()>().await;
                    Ok(())
                })
            }
        }

        // Subcase 1: Pure request `deadline_ms` WITHOUT explicit `Cancel`.
        // Outer `run_with_deadline` times out and drops the adapter Future; `ProdTaskGuard::drop`
        // must immediately abort the nested producer and emit `host.timeout`.
        {
            let started = Arc::new(Notify::new());
            let dropped = Arc::new(AtomicBool::new(false));
            let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
            let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
            let adapter = ExternServiceWorkerAdapter::new(Arc::new(StubbornStreamSvc {
                started: started.clone(),
                dropped: dropped.clone(),
            }));
            let worker_task = tokio::spawn(async move {
                run_async_stdio_worker_io(
                    BufReader::new(PipeReader {
                        rx: host_rx_reader,
                        buf: Vec::new(),
                        pos: 0,
                    }),
                    PipeWriter { tx: worker_tx },
                    adapter,
                    AsyncWorkerConfig::default(),
                )
                .await
            });
            let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
                f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
            });

            let entered = started.notified();
            tokio::pin!(entered);
            entered.as_mut().enable();
            send_frame(
                &host_tx,
                &HostToWorker::ReqStream {
                    id: 13,
                    method: "hang".into(),
                    args: Value::Null,
                    initial_credits: 4,
                    deadline_ms: Some(150),
                    correlation_id: None,
                    caller: None,
                    call_id: None,
                    parent_call_id: None,
                },
            );
            tokio::time::timeout(Duration::from_secs(2), entered)
                .await
                .expect("stubborn producer must enter before deadline");
            let seen = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=13)", |f| {
                f.iter()
                    .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 13, .. }))
            });
            assert!(
                seen.iter().any(|f| matches!(
                    f,
                    WorkerToHost::StreamEnd { id: 13, err: Some(e) } if e.code == "host.timeout"
                )),
                "pure request deadline must settle as host.timeout, got: {seen:?}"
            );
            wait_flag(
                &dropped,
                Duration::from_secs(1),
                "request deadline RAII producer abort",
            )
            .await;

            send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
            join_worker(worker_task, Duration::from_secs(2)).await;
        }

        // Subcase 2: Shutdown { deadline_ms: 50 } caps default 2s cancel grace and reaps
        // stubborn nested producer BEFORE `run_async_stdio_worker_io` returns.
        {
            let started = Arc::new(Notify::new());
            let dropped = Arc::new(AtomicBool::new(false));
            let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
            let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
            let adapter = ExternServiceWorkerAdapter::new(Arc::new(StubbornStreamSvc {
                started: started.clone(),
                dropped: dropped.clone(),
            }));
            let worker_task = tokio::spawn(async move {
                run_async_stdio_worker_io(
                    BufReader::new(PipeReader {
                        rx: host_rx_reader,
                        buf: Vec::new(),
                        pos: 0,
                    }),
                    PipeWriter { tx: worker_tx },
                    adapter,
                    AsyncWorkerConfig::default(),
                )
                .await
            });
            let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
                f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
            });

            send_frame(
                &host_tx,
                &HostToWorker::ReqStream {
                    id: 14,
                    method: "hang".into(),
                    args: Value::Null,
                    initial_credits: 4,
                    deadline_ms: None,
                    correlation_id: None,
                    caller: None,
                    call_id: None,
                    parent_call_id: None,
                },
            );
            let _first = recv_until(&host_rx, Duration::from_secs(2), "started chunk", |f| {
                f.iter()
                    .any(|x| matches!(x, WorkerToHost::StreamChunk { id: 14, .. }))
            });
            let shutdown_start = std::time::Instant::now();
            send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 50 });
            join_worker(worker_task, Duration::from_millis(800)).await;
            assert!(
                shutdown_start.elapsed() < Duration::from_millis(800),
                "shutdown must be capped by deadline_ms=50, not default 2s grace"
            );
            assert!(
                dropped.load(Ordering::SeqCst),
                "stubborn nested producer must already be reaped before run_async_stdio_worker_io returns"
            );
        }
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extern_service_worker_adapter_cancel_followed_by_ok_eof_still_returns_host_cancel() {
        struct CloseOkOnCancelSvc {
            post_eof_entered: Arc<Notify>,
        }
        impl cordis_core::ExternService for CloseOkOnCancelSvc {
            fn service(&self) -> &str {
                "close-ok"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["stream_cancel".to_string(), "join_cancel".to_string()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                ctx: cordis_core::CallContext,
                method: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                let post_eof_entered = self.post_eof_entered.clone();
                Box::pin(async move {
                    let _ = sink.send(serde_json::json!({ "ok": 1 })).await;
                    if method == "stream_cancel" {
                        // Respond to cancel by closing sink cleanly and returning Ok(()).
                        ctx.cancel().cancelled().await;
                        sink.close();
                        Ok(())
                    } else {
                        // Close sink BEFORE cancel arrives, then wait in post-EOF cleanup until
                        // cancel arrives and return Ok(()).
                        sink.close();
                        post_eof_entered.notify_waiters();
                        ctx.cancel().cancelled().await;
                        Ok(())
                    }
                })
            }
        }

        let post_eof_entered = Arc::new(Notify::new());
        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let adapter = ExternServiceWorkerAdapter::new(Arc::new(CloseOkOnCancelSvc {
            post_eof_entered: post_eof_entered.clone(),
        }));
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                adapter,
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        // Case 1: Cancel during stream loop, producer closes sink and returns Ok(()).
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 21,
                method: "stream_cancel".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let _ = recv_until(&host_rx, Duration::from_secs(2), "chunk(id=21)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamChunk { id: 21, .. }))
        });
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 21,
                reason: "host_cancel".into(),
            },
        );
        let seen1 = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=21)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 21, .. }))
        });
        assert!(
            seen1.iter().any(|f| matches!(
                f,
                WorkerToHost::StreamEnd { id: 21, err: Some(e) } if e.code == "host_cancel"
            )),
            "cancel followed by Ok(()) EOF must still report host_cancel, got: {seen1:?}"
        );

        // Case 2: Cancel during final prod.join(), producer returns Ok(()).
        let entered = post_eof_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 22,
                method: "join_cancel".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        tokio::time::timeout(Duration::from_secs(2), entered)
            .await
            .expect("producer must enter post-EOF cleanup");
        let _ = recv_until(&host_rx, Duration::from_secs(2), "chunk(id=22)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamChunk { id: 22, .. }))
        });
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 22,
                reason: "host_cancel".into(),
            },
        );
        let seen2 = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=22)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 22, .. }))
        });
        assert!(
            seen2.iter().any(|f| matches!(
                f,
                WorkerToHost::StreamEnd { id: 22, err: Some(e) } if e.code == "host_cancel"
            )),
            "cancel during final prod.join() must report host_cancel, got: {seen2:?}"
        );

        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 500 });
        join_worker(worker_task, Duration::from_secs(2)).await;
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_worker_handles_max_deadline_ms_and_max_cancel_grace_without_overflow() {
        struct QuickAndHangingSvc;
        impl cordis_core::ExternService for QuickAndHangingSvc {
            fn service(&self) -> &str {
                "quick"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec![
                    "ping".to_string(),
                    "stream".to_string(),
                    "hang_on_cancel".to_string(),
                ]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                args: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async move { Ok(args) })
            }
            fn call_stream(
                &self,
                _ctx: cordis_core::CallContext,
                method: String,
                args: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                Box::pin(async move {
                    if method == "hang_on_cancel" {
                        let _ = sink.send(serde_json::json!({ "started": true })).await;
                        std::future::pending::<()>().await;
                        return Ok(());
                    }
                    let _ = sink.send(args).await;
                    sink.close();
                    Ok(())
                })
            }
        }

        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let adapter = ExternServiceWorkerAdapter::new(Arc::new(QuickAndHangingSvc))
            .with_cancel_grace(Duration::MAX);
        let cfg = AsyncWorkerConfig {
            shutdown_drain_cap: Duration::MAX,
            ..AsyncWorkerConfig::default()
        };
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                adapter,
                cfg,
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 31,
                method: "ping".into(),
                args: serde_json::json!({"ok": "req"}),
                deadline_ms: Some(u64::MAX),
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let res = recv_until(&host_rx, Duration::from_secs(2), "Res(id=31)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::Res { id: 31, .. }))
        });
        assert!(res.iter().any(|f| matches!(
            f,
            WorkerToHost::Res { id: 31, ok: Some(v), err: None } if v["ok"] == "req"
        )));

        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 32,
                method: "stream".into(),
                args: serde_json::json!({"ok": "stream"}),
                initial_credits: 4,
                deadline_ms: Some(u64::MAX),
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let stream_frames = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=32)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 32, .. }))
        });
        assert!(stream_frames.iter().any(|f| matches!(
            f,
            WorkerToHost::StreamChunk { id: 32, chunk } if chunk["ok"] == "stream"
        )));
        assert!(stream_frames
            .iter()
            .any(|f| matches!(f, WorkerToHost::StreamEnd { id: 32, err: None })));

        // Actually enter the Duration::MAX cancel grace path on a hanging stream, verify no
        // overflow/premature exit, then tighten via a short Shutdown{deadline_ms: 80}.
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 33,
                method: "hang_on_cancel".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: Some(u64::MAX),
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let _ = recv_until(&host_rx, Duration::from_secs(2), "started(id=33)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamChunk { id: 33, .. }))
        });
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 33,
                reason: "host_cancel".into(),
            },
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
        let shutdown_start = std::time::Instant::now();
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 80 });
        let ended = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=33)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 33, .. }))
        });
        assert!(
            ended.iter().any(|f| matches!(
                f,
                WorkerToHost::StreamEnd { id: 33, err: Some(e) } if e.code == "host_cancel"
            )),
            "short shutdown must tighten Duration::MAX cancel grace and settle host_cancel: {ended:?}"
        );
        join_worker(worker_task, Duration::from_secs(2)).await;
        assert!(
            shutdown_start.elapsed() < Duration::from_secs(1),
            "shutdown must complete promptly under deadline_ms=80"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_worker_abort_preserves_chunk_fifo_and_emits_terminal_frame_when_outbound_full() {
        struct GatedPipeWriter {
            tx: std::sync::mpsc::Sender<Vec<u8>>,
            gate: Arc<(Mutex<bool>, Condvar)>,
            gate_armed: bool,
        }

        impl Write for GatedPipeWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if self.gate_armed {
                    let (lock, cv) = &*self.gate;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                }
                let _ = self.tx.send(buf.to_vec());
                if buf.contains(&b'\n') {
                    self.gate_armed = true;
                }
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        struct BurstThenBlockHandler {
            queued_chunks: Arc<Notify>,
        }

        impl AsyncWorkerHandler for BurstThenBlockHandler {
            fn capabilities(&self) -> Vec<String> {
                vec!["burst".into()]
            }
            fn handle(
                &self,
                _req: WorkerRequest,
                _cancel: WorkerCancelToken,
            ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>>
            {
                Box::pin(async { Ok(Value::Null) })
            }
            fn handle_stream(
                &self,
                _req: WorkerRequest,
                _cancel: WorkerCancelToken,
                sink: AsyncStreamSender,
            ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>>
            {
                let queued_chunks = self.queued_chunks.clone();
                Box::pin(async move {
                    // Fill the outbound queue (cap=8) while writer is blocked on chunk 1, then
                    // notify host and keep pushing so the task blocks on `frame_slots`.
                    for i in 1..=8u64 {
                        sink.send(serde_json::json!({ "seq": i })).await?;
                    }
                    queued_chunks.notify_waiters();
                    for i in 9..=32u64 {
                        sink.send(serde_json::json!({ "seq": i })).await?;
                    }
                    Ok(())
                })
            }
        }

        struct OpenGateOnDrop(Arc<(Mutex<bool>, Condvar)>);
        impl Drop for OpenGateOnDrop {
            fn drop(&mut self) {
                let (lock, cv) = &*self.0;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
        }

        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let _gate_drop_guard = OpenGateOnDrop(gate.clone());
        let queued_chunks = Arc::new(Notify::new());
        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let cfg = AsyncWorkerConfig {
            outbound_queue_capacity: 8,
            ..AsyncWorkerConfig::default()
        };
        let gate_w = gate.clone();
        let handler = BurstThenBlockHandler {
            queued_chunks: queued_chunks.clone(),
        };
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                GatedPipeWriter {
                    tx: worker_tx,
                    gate: gate_w,
                    gate_armed: false,
                },
                handler,
                cfg,
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        let ready = queued_chunks.notified();
        tokio::pin!(ready);
        ready.as_mut().enable();
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 41,
                method: "burst".into(),
                args: Value::Null,
                initial_credits: 64,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        tokio::time::timeout(Duration::from_secs(2), ready)
            .await
            .expect("burst handler must enqueue initial chunks");

        // Trigger immediate shutdown abort while outbound queue is full and writer is gated.
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 20 });
        tokio::time::sleep(Duration::from_millis(60)).await;
        {
            let (lock, cv) = &*gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        join_worker(worker_task, Duration::from_secs(2)).await;

        // Collect all remaining frames emitted before stdout closed.
        let mut frames = Vec::new();
        while let Ok(bytes) = host_rx.try_recv() {
            let text = String::from_utf8(bytes).unwrap();
            for line in text.lines() {
                if !line.trim().is_empty() {
                    frames.push(serde_json::from_str::<WorkerToHost>(line).unwrap());
                }
            }
        }
        let req_frames: Vec<&WorkerToHost> = frames
            .iter()
            .filter(|f| {
                matches!(
                    f,
                    WorkerToHost::StreamChunk { id: 41, .. }
                        | WorkerToHost::StreamEnd { id: 41, .. }
                )
            })
            .collect();
        let end_positions: Vec<usize> = req_frames
            .iter()
            .enumerate()
            .filter_map(|(idx, f)| {
                matches!(f, WorkerToHost::StreamEnd { id: 41, .. }).then_some(idx)
            })
            .collect();
        assert_eq!(
            end_positions.len(),
            1,
            "StreamEnd(id=41) must appear exactly once, got: {req_frames:?}"
        );
        let end_idx = end_positions[0];
        assert_eq!(
            end_idx,
            req_frames.len() - 1,
            "no frame for id=41 may ever follow StreamEnd(id=41): {req_frames:?}"
        );
        let seqs: Vec<u64> = req_frames[..end_idx]
            .iter()
            .map(|f| match f {
                WorkerToHost::StreamChunk { id: 41, chunk } => chunk["seq"].as_u64().unwrap(),
                other => panic!("unexpected non-chunk before StreamEnd: {other:?}"),
            })
            .collect();
        assert!(
            seqs.len() >= 8,
            "all 8 initially accepted chunks must precede StreamEnd(id=41) without drop, got: {seqs:?}"
        );
        let expected_seqs: Vec<u64> = (1..=(seqs.len() as u64)).collect();
        assert_eq!(
            seqs, expected_seqs,
            "accepted chunks must preserve strict contiguous FIFO order"
        );
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simultaneous_cancel_and_producer_join_never_settles_ok_eof() {
        // Directly exercises `ExternServiceWorkerAdapter::handle_stream` when `cancel` is already
        // cancelled before the final `prod.join()` select, verifying it never returns `Ok(())`.
        struct InstantCloseSvc;
        impl cordis_core::ExternService for InstantCloseSvc {
            fn service(&self) -> &str {
                "instant"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["go".into()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                Box::pin(async move {
                    sink.close();
                    Ok(())
                })
            }
        }

        let adapter = ExternServiceWorkerAdapter::new(Arc::new(InstantCloseSvc));
        let stdout = StdoutWriter::new(16, 8, 64 * 1024, WireErrorCodes::default());
        let cancel = WorkerCancelToken::new();
        cancel.cancel();
        let sender = AsyncStreamSender {
            id: 51,
            out: stdout,
            cancel: cancel.clone(),
            fence: Arc::new(StreamFence::new(Arc::new(Semaphore::new(4)))),
            max_frame_bytes: 64 * 1024,
            error_codes: WireErrorCodes::default(),
        };
        let req = WorkerRequest {
            id: 51,
            method: "go".into(),
            args: Value::Null,
            deadline_ms: None,
            correlation_id: None,
            caller: None,
            call_id: None,
            parent_call_id: None,
        };
        let err = adapter.handle_stream(req, cancel, sender).await.expect_err(
            "cancelled stream whose producer returns Ok(()) must settle as host_cancel",
        );
        assert_eq!(err.code, "host_cancel");
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn non_cooperative_blocking_producer_hands_off_to_reaper_and_shutdown_reports_timed_out()
    {
        let block_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let blocking_entered = Arc::new(Notify::new());

        struct BlockingDropSvc {
            entered: Arc<Notify>,
            gate: Arc<(Mutex<bool>, Condvar)>,
        }
        impl cordis_core::ExternService for BlockingDropSvc {
            fn service(&self) -> &str {
                "blocker"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["block".into()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                let entered = self.entered.clone();
                let gate = self.gate.clone();
                Box::pin(async move {
                    let _ = sink.send(serde_json::json!({ "ready": true })).await;
                    // Yield once so `handle_stream` is not pinned in this worker thread's
                    // private Tokio LIFO slot when we intentionally block the OS thread below.
                    tokio::task::yield_now().await;
                    entered.notify_waiters();
                    let (lock, cv) = &*gate;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                    Ok(())
                })
            }
        }

        struct ReleaseOnDrop(Arc<(Mutex<bool>, Condvar)>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                let (lock, cv) = &*self.0;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
        }
        let _release = ReleaseOnDrop(block_gate.clone());

        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let adapter = ExternServiceWorkerAdapter::new(Arc::new(BlockingDropSvc {
            entered: blocking_entered.clone(),
            gate: block_gate.clone(),
        }))
        .with_cancel_grace(Duration::from_millis(20));
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                adapter,
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        let entered_fut = blocking_entered.notified();
        tokio::pin!(entered_fut);
        entered_fut.as_mut().enable();
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 61,
                method: "block".into(),
                args: Value::Null,
                initial_credits: 4,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        tokio::time::timeout(Duration::from_secs(2), entered_fut)
            .await
            .expect("producer must enter blocking section");
        tokio::time::sleep(Duration::from_millis(10)).await;

        // 1. Cancel must emit StreamEnd(host_cancel) promptly even though producer is blocked
        //    non-cooperatively (handed off to background reaper, never hanging abort_and_reap).
        let cancel_start = std::time::Instant::now();
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 61,
                reason: "host_cancel".into(),
            },
        );
        let ended = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=61)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 61, .. }))
        });
        assert!(
            ended.iter().any(|f| matches!(
                f,
                WorkerToHost::StreamEnd { id: 61, err: Some(e) } if e.code == "host_cancel"
            )),
            "expected bounded host_cancel terminal frame: {ended:?}"
        );
        assert!(
            cancel_start.elapsed() < Duration::from_millis(500),
            "bounded reap must hand off non-cooperative producer promptly"
        );

        // 2. Request 61 is now REMOVED from `active` (retiring reaper still holds SubtaskGuard!).
        //    Shutdown MUST still track the retiring task and return `TimedOut` instead of `Ok(())`.
        let shutdown_start = std::time::Instant::now();
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 40 });
        let worker_res = tokio::time::timeout(Duration::from_secs(2), worker_task)
            .await
            .expect("shutdown must not hang on retiring non-cooperative task")
            .expect("worker task must not panic");
        let err =
            worker_res.expect_err("shutdown with unreaped retiring task must return TimedOut");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "err={err}");
        assert!(
            shutdown_start.elapsed() < Duration::from_millis(400),
            "shutdown must stay bounded near deadline + single abort reap grace, elapsed={:?}",
            shutdown_start.elapsed()
        );
    }

    #[cfg(feature = "host")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancel_interrupts_stream_send_when_outbound_full_and_writer_blocked() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let producer_cancelled = Arc::new(Notify::new());
        let sent_enough = Arc::new(Notify::new());

        struct ReleaseOnDrop(Arc<(Mutex<bool>, Condvar)>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                let (lock, cv) = &*self.0;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
        }
        let _release = ReleaseOnDrop(gate.clone());

        struct GatedWriter {
            tx: std::sync::mpsc::Sender<Vec<u8>>,
            gate: Arc<(Mutex<bool>, Condvar)>,
            armed: bool,
        }
        impl Write for GatedWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if self.armed {
                    let (lock, cv) = &*self.gate;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                }
                self.tx
                    .send(buf.to_vec())
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "closed"))?;
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.armed = true;
                Ok(())
            }
        }

        struct BurstSvc {
            sent_enough: Arc<Notify>,
            producer_cancelled: Arc<Notify>,
        }
        impl cordis_core::ExternService for BurstSvc {
            fn service(&self) -> &str {
                "burst"
            }
            fn version(&self) -> u32 {
                1
            }
            fn methods(&self) -> Vec<String> {
                vec!["burst".into()]
            }
            fn is_async_stream(&self) -> bool {
                true
            }
            fn stream_window(&self) -> usize {
                2
            }
            fn call(
                &self,
                _ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
            ) -> cordis_core::BoxFuture<cordis_core::Result<Value>> {
                Box::pin(async { Ok(Value::Null) })
            }
            fn call_stream(
                &self,
                ctx: cordis_core::CallContext,
                _m: String,
                _a: Value,
                sink: cordis_core::StreamSink,
            ) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
                let sent_enough = self.sent_enough.clone();
                let producer_cancelled = self.producer_cancelled.clone();
                Box::pin(async move {
                    let cancel = ctx.cancel().clone();
                    for i in 1u64..=32 {
                        let send_fut = sink.send(Value::from(i));
                        tokio::pin!(send_fut);
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                producer_cancelled.notify_waiters();
                                return Err(Box::new(
                                    cordis_core::ErrorPayload::new("producer observed cancel")
                                        .with_code("host_cancel")
                                        .with_category("cancel")
                                        .with_certainty("unknown")
                                        .with_retry("never"),
                                ) as cordis_core::Error);
                            }
                            outcome = &mut send_fut => {
                                if outcome != cordis_core::PushOutcome::Sent {
                                    break;
                                }
                                if i == 10 {
                                    sent_enough.notify_waiters();
                                }
                            }
                        }
                    }
                    cancel.cancelled().await;
                    producer_cancelled.notify_waiters();
                    Ok(())
                })
            }
        }

        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let adapter = ExternServiceWorkerAdapter::new(Arc::new(BurstSvc {
            sent_enough: sent_enough.clone(),
            producer_cancelled: producer_cancelled.clone(),
        }))
        .with_cancel_grace(Duration::from_millis(30));
        let cfg = AsyncWorkerConfig {
            outbound_queue_capacity: 8,
            ..AsyncWorkerConfig::default()
        };
        let gate_w = gate.clone();
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                GatedWriter {
                    tx: worker_tx,
                    gate: gate_w,
                    armed: false,
                },
                adapter,
                cfg,
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        let ready = sent_enough.notified();
        tokio::pin!(ready);
        ready.as_mut().enable();
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 71,
                method: "burst".into(),
                args: Value::Null,
                initial_credits: 64,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        tokio::time::timeout(Duration::from_secs(2), ready)
            .await
            .expect("burst producer must saturate outbound queue");
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Outbound queue is now FULL (cap=8) and writer is blocked, while the stream still holds
        // ample credits (64). Explicit Cancel MUST interrupt `AsyncStreamSender::send()`'s
        // `frame_slots.acquire()` wait and propagate cancellation to the producer WHILE the writer
        // is still blocked.
        let cancel_seen = producer_cancelled.notified();
        tokio::pin!(cancel_seen);
        cancel_seen.as_mut().enable();
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 71,
                reason: "host_cancel".into(),
            },
        );
        tokio::time::timeout(Duration::from_secs(1), cancel_seen)
            .await
            .expect(
                "explicit Cancel must interrupt send() and reach producer even with full outbound",
            );

        // Unblock writer and verify StreamEnd(host_cancel) arrives behind queued chunks.
        {
            let (lock, cv) = &*gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        let frames = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=71)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 71, .. }))
        });
        assert!(
            frames.iter().any(|f| matches!(
                f,
                WorkerToHost::StreamEnd { id: 71, err: Some(e) } if e.code == "host_cancel"
            )),
            "expected host_cancel StreamEnd after unblocking writer: {frames:?}"
        );
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 200 });
        join_worker(worker_task, Duration::from_secs(2)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_bounds_blocked_stdout_writer_and_returns_timed_out() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));

        struct ReleaseOnDrop(Arc<(Mutex<bool>, Condvar)>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                let (lock, cv) = &*self.0;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
        }
        let _release = ReleaseOnDrop(gate.clone());

        struct BlockedAfterHelloWriter {
            tx: std::sync::mpsc::Sender<Vec<u8>>,
            gate: Arc<(Mutex<bool>, Condvar)>,
            armed: bool,
        }
        impl Write for BlockedAfterHelloWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if self.armed {
                    let (lock, cv) = &*self.gate;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                }
                self.tx
                    .send(buf.to_vec())
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "closed"))?;
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.armed = true;
                Ok(())
            }
        }

        struct SimpleEchoHandler;
        impl AsyncWorkerHandler for SimpleEchoHandler {
            fn capabilities(&self) -> Vec<String> {
                vec![crate::wire::CAPABILITY_STREAM.to_string()]
            }
            fn handle(
                &self,
                req: WorkerRequest,
                _cancel: WorkerCancelToken,
            ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>>
            {
                Box::pin(async move { Ok(req.args) })
            }
            fn handle_stream(
                &self,
                _req: WorkerRequest,
                _cancel: WorkerCancelToken,
                _sender: AsyncStreamSender,
            ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>>
            {
                Box::pin(async { Ok(()) })
            }
        }

        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let gate_w = gate.clone();
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                BlockedAfterHelloWriter {
                    tx: worker_tx,
                    gate: gate_w,
                    armed: false,
                },
                SimpleEchoHandler,
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        // Trigger a response so the writer thread enters blocking `write()` and stays stuck.
        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 72,
                method: "echo".into(),
                args: Value::from("block-me"),
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        tokio::time::sleep(Duration::from_millis(20)).await;

        let start = std::time::Instant::now();
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 40 });
        let worker_res = tokio::time::timeout(Duration::from_secs(2), worker_task)
            .await
            .expect("shutdown must not hang forever on blocked stdout writer")
            .expect("worker task must not panic");
        let err = worker_res.expect_err("blocked writer must surface TimedOut error");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "err={err}");
        assert!(
            start.elapsed() < Duration::from_millis(600),
            "bounded writer shutdown took too long: {:?}",
            start.elapsed()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocked_writer_and_full_outbound_never_block_control_dispatch_loop() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let saturated = Arc::new(Notify::new());
        let second_cancelled = Arc::new(Notify::new());

        struct ReleaseOnDrop(Arc<(Mutex<bool>, Condvar)>);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                let (lock, cv) = &*self.0;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
        }
        let _release = ReleaseOnDrop(gate.clone());

        struct GatedWriter {
            tx: std::sync::mpsc::Sender<Vec<u8>>,
            gate: Arc<(Mutex<bool>, Condvar)>,
            armed: bool,
        }
        impl Write for GatedWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if self.armed {
                    let (lock, cv) = &*self.gate;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                }
                self.tx
                    .send(buf.to_vec())
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "closed"))?;
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.armed = true;
                Ok(())
            }
        }

        struct ControlLivenessHandler {
            saturated: Arc<Notify>,
            second_cancelled: Arc<Notify>,
        }
        impl AsyncWorkerHandler for ControlLivenessHandler {
            fn capabilities(&self) -> Vec<String> {
                vec![crate::wire::CAPABILITY_STREAM.to_string()]
            }
            fn handle(
                &self,
                req: WorkerRequest,
                cancel: WorkerCancelToken,
            ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>>
            {
                let cancelled_notify = self.second_cancelled.clone();
                Box::pin(async move {
                    if req.method == "wait_cancel" {
                        cancel.cancelled().await;
                        cancelled_notify.notify_waiters();
                        return Err(WireErrorPayload::host_cancel("unknown", "cancelled"));
                    }
                    Ok(req.args)
                })
            }
            fn handle_stream(
                &self,
                _req: WorkerRequest,
                cancel: WorkerCancelToken,
                sender: AsyncStreamSender,
            ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>>
            {
                let saturated = self.saturated.clone();
                Box::pin(async move {
                    for i in 1u64..=32 {
                        if i == 9 {
                            saturated.notify_waiters();
                        }
                        if sender.send(Value::from(i)).await.is_err() {
                            return Err(WireErrorPayload::host_cancel("unknown", "cancelled"));
                        }
                    }
                    cancel.cancelled().await;
                    Err(WireErrorPayload::host_cancel("unknown", "cancelled"))
                })
            }
        }

        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let cfg = AsyncWorkerConfig {
            outbound_queue_capacity: 8,
            max_inflight: 2,
            ..AsyncWorkerConfig::default()
        };
        let gate_w = gate.clone();
        let saturated_h = saturated.clone();
        let second_cancelled_h = second_cancelled.clone();
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                GatedWriter {
                    tx: worker_tx,
                    gate: gate_w,
                    armed: false,
                },
                ControlLivenessHandler {
                    saturated: saturated_h,
                    second_cancelled: second_cancelled_h,
                },
                cfg,
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        let sat_fut = saturated.notified();
        tokio::pin!(sat_fut);
        sat_fut.as_mut().enable();
        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 81,
                method: "flood".into(),
                args: Value::Null,
                initial_credits: 64,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        tokio::time::timeout(Duration::from_secs(2), sat_fut)
            .await
            .expect("flood stream must saturate outbound queue");
        // Start a second active request (`max_inflight == 2` is now full).
        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 82,
                method: "wait_cancel".into(),
                args: Value::Null,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        tokio::time::sleep(Duration::from_millis(15)).await;

        // While outbound is 100% full and writer is blocked, send Configure + early-cancel +
        // overload + duplicate-id frames that previously wedged the single dispatch loop,
        // followed by Cancel(82). Cancel(82) MUST still be dispatched immediately!
        send_frame(
            &host_tx,
            &HostToWorker::Configure {
                id: 83,
                config: Value::Null,
            },
        );
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 84,
                reason: "early".into(),
            },
        );
        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 84,
                method: "echo".into(),
                args: Value::Null,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        send_frame(
            &host_tx,
            &HostToWorker::Req {
                id: 85,
                method: "echo".into(),
                args: Value::Null,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );

        let cancel_82 = second_cancelled.notified();
        tokio::pin!(cancel_82);
        cancel_82.as_mut().enable();
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 82,
                reason: "host_cancel".into(),
            },
        );
        tokio::time::timeout(Duration::from_secs(1), cancel_82)
            .await
            .expect(
                "control dispatch loop must stay live and deliver Cancel despite full outbound",
            );

        // Unblock writer and verify Configure + early-cancel + overload replies all drain cleanly.
        {
            let (lock, cv) = &*gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        send_frame(
            &host_tx,
            &HostToWorker::Cancel {
                id: 81,
                reason: "host_cancel".into(),
            },
        );
        let frames = recv_until(&host_rx, Duration::from_secs(2), "control replies", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Res { id: 83, ok: Some(Value::Bool(true)), .. }))
                && f.iter().any(|x| matches!(x, WorkerToHost::Res { id: 84, err: Some(e), .. } if e.code == "host_cancel"))
                && f.iter().any(|x| matches!(x, WorkerToHost::Res { id: 85, err: Some(e), .. } if e.category == "overload"))
        });
        assert!(!frames.is_empty());
        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 200 });
        join_worker(worker_task, Duration::from_secs(2)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cloned_stream_sender_cannot_enqueue_chunks_after_stream_end() {
        let late_send_failed = Arc::new(Notify::new());
        let trigger_late_send = Arc::new(Notify::new());

        struct StrayCloneHandler {
            trigger: Arc<Notify>,
            failed: Arc<Notify>,
        }
        impl AsyncWorkerHandler for StrayCloneHandler {
            fn capabilities(&self) -> Vec<String> {
                vec![crate::wire::CAPABILITY_STREAM.to_string()]
            }
            fn handle(
                &self,
                _req: WorkerRequest,
                _cancel: WorkerCancelToken,
            ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>>
            {
                Box::pin(async { Ok(Value::Null) })
            }
            fn handle_stream(
                &self,
                _req: WorkerRequest,
                _cancel: WorkerCancelToken,
                sender: AsyncStreamSender,
            ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>>
            {
                let trigger = self.trigger.clone();
                let failed = self.failed.clone();
                Box::pin(async move {
                    sender.send(Value::from("before-end")).await?;
                    let stray = sender.clone();
                    tokio::spawn(async move {
                        trigger.notified().await;
                        let send_err = stray
                            .send(Value::from("illegal-after-end"))
                            .await
                            .expect_err("cloned sender must fail once StreamEnd fence is closed");
                        assert_eq!(send_err.category, "transport");
                        let drain_err = stray
                            .try_send_draining(Value::from("illegal-drain-after-end"))
                            .await
                            .expect_err("cloned try_send_draining must fail after StreamEnd");
                        assert_eq!(drain_err.category, "transport");
                        failed.notify_waiters();
                    });
                    Ok(())
                })
            }
        }

        let (host_tx, host_rx_reader) = std::sync::mpsc::channel::<Vec<u8>>();
        let (worker_tx, host_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let trigger_h = trigger_late_send.clone();
        let failed_h = late_send_failed.clone();
        let worker_task = tokio::spawn(async move {
            run_async_stdio_worker_io(
                BufReader::new(PipeReader {
                    rx: host_rx_reader,
                    buf: Vec::new(),
                    pos: 0,
                }),
                PipeWriter { tx: worker_tx },
                StrayCloneHandler {
                    trigger: trigger_h,
                    failed: failed_h,
                },
                AsyncWorkerConfig::default(),
            )
            .await
        });
        let _hello = recv_until(&host_rx, Duration::from_secs(2), "Hello", |f| {
            f.iter().any(|x| matches!(x, WorkerToHost::Hello { .. }))
        });

        send_frame(
            &host_tx,
            &HostToWorker::ReqStream {
                id: 91,
                method: "stray".into(),
                args: Value::Null,
                initial_credits: 8,
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            },
        );
        let first_frames = recv_until(&host_rx, Duration::from_secs(2), "StreamEnd(id=91)", |f| {
            f.iter()
                .any(|x| matches!(x, WorkerToHost::StreamEnd { id: 91, err: None }))
        });
        assert!(
            first_frames
                .iter()
                .any(|f| matches!(f, WorkerToHost::StreamChunk { id: 91, chunk } if chunk == "before-end")),
            "expected pre-end chunk: {first_frames:?}"
        );

        // Now let the stray background clone attempt to push after StreamEnd was already emitted.
        let done = late_send_failed.notified();
        tokio::pin!(done);
        done.as_mut().enable();
        trigger_late_send.notify_waiters();
        tokio::time::timeout(Duration::from_secs(2), done)
            .await
            .expect("stray clone must fail immediately against closed stream fence");

        send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 200 });
        join_worker(worker_task, Duration::from_secs(2)).await;

        // Drain any remaining frames and assert ZERO StreamChunk(91) appeared after StreamEnd(91).
        let mut extra = Vec::new();
        while let Ok(bytes) = host_rx.try_recv() {
            let text = String::from_utf8(bytes).unwrap();
            for line in text.lines() {
                if !line.trim().is_empty() {
                    extra.push(serde_json::from_str::<WorkerToHost>(line).unwrap());
                }
            }
        }
        assert!(
            !extra
                .iter()
                .any(|f| matches!(f, WorkerToHost::StreamChunk { id: 91, .. })),
            "no StreamChunk may ever appear after StreamEnd: {extra:?}"
        );
    }
}
