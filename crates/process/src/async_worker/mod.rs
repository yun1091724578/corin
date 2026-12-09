//! 异步 T3 Worker 运行时（`tokio-worker` 特性）：支持多路并发请求、独立 Ping/Pong、
//! deadline、协作取消、信用制流背压以及一线入口 `serve_service`（启用 `host` 特性时可用）。

use crate::wire::{
    WireErrorCodes, WireErrorPayload, WorkerToHost, DEFAULT_MAX_FRAME_BYTES,
    DEFAULT_WIRE_PROTOCOL_VERSION,
};
use crate::worker::{encode_bounded_worker_frame, WorkerRequest};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Notify, Semaphore};

#[cfg(feature = "host")]
mod adapter;
mod runtime;
#[cfg(test)]
mod tests;

#[cfg(feature = "host")]
pub use adapter::{serve_extern_service, serve_service, ExternServiceWorkerAdapter};
pub use runtime::{
    run_async_stdio_worker, run_async_stdio_worker_io, run_async_stdio_worker_with_config,
};

pub(super) fn checked_deadline_after(dur: Duration) -> Option<tokio::time::Instant> {
    tokio::time::Instant::now().checked_add(dur)
}

#[derive(Debug, Default)]
pub(super) struct SubtaskTracker {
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

pub(super) struct SubtaskGuard {
    tracker: Arc<SubtaskTracker>,
}

impl Drop for SubtaskGuard {
    fn drop(&mut self) {
        if self.tracker.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.tracker.idle.notify_waiters();
        }
    }
}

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

#[cfg(feature = "host")]
pub struct CoreCancelBridge {
    token: corin_core::CancelToken,
    handle: Option<tokio::task::JoinHandle<()>>,
}

#[cfg(feature = "host")]
impl CoreCancelBridge {
    pub fn token(&self) -> &corin_core::CancelToken {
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
        let core_tok = corin_core::CancelToken::new();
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

pub(super) struct StreamFence {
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

    fn mark_closed_locked(&self) {
        self.closed.store(true, Ordering::Release);
    }

    fn close_credits(&self) {
        self.credits.close();
    }
}

pub(super) enum ChunkSendError {
    Cancelled,
    StreamClosed,
    OutboundClosed,
}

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
            Err(ChunkSendError::Cancelled) => Err(WireErrorPayload::host_cancel(
                "unknown",
                "worker request cancelled",
            )),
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

pub(super) const RECENTLY_CANCELLED_CAP: usize = 256;

pub(super) struct OutboundFrame {
    line: String,
    holds_permit: bool,
}

pub(super) struct StdoutQueue {
    closed: bool,
    pongs: VecDeque<u64>,
    control_frames: VecDeque<String>,
    frames: VecDeque<OutboundFrame>,
}

pub(super) struct StdoutWriter {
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

    fn close_stream_fence(&self, fence: &StreamFence) {
        {
            let _q = self.state.lock().unwrap();
            fence.mark_closed_locked();
        }
        fence.close_credits();
    }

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

pub(super) struct CloseStdoutOnDrop(Arc<StdoutWriter>);

impl Drop for CloseStdoutOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

#[derive(Clone, Copy)]
pub(super) enum InFlightKind {
    Req,
    Stream,
}

pub(super) struct ActiveTask {
    token: WorkerCancelToken,
    abort: Option<tokio::task::AbortHandle>,
}

pub(super) struct InFlightGuard {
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
