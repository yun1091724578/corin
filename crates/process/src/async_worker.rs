//! Tokio-native concurrent NDJSON stdio worker runtime speaking `cordis-process/1`.
//!
//! Enable with `default-features = false, features = ["tokio-worker"]` in T3 worker binaries
//! so they gain concurrent request dispatch, non-starving `Ping`/`Pong` heartbeats, per-request
//! cancellation (`Cancel` / `deadline_ms`), and async streaming without pulling `rust-cordis-core`.

use crate::wire::{
    read_bounded_line, BoundedLine, HostToWorker, WireErrorCodes, WireErrorPayload, WorkerToHost,
    DEFAULT_MAX_FRAME_BYTES, DEFAULT_WIRE_PROTOCOL_VERSION,
};
use crate::worker::{write_worker_frame, WorkerRequest};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, Notify, Semaphore};

/// Cooperative cancellation token passed to [`AsyncWorkerHandler`] invocations.
#[derive(Clone, Debug)]
pub struct WorkerCancelToken {
    cancelled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl Default for WorkerCancelToken {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerCancelToken {
    pub fn new() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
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
    pub fn to_core_cancel_token(&self) -> cordis_core::CancelToken {
        let core_tok = cordis_core::CancelToken::new();
        if self.is_cancelled() {
            core_tok.cancel();
            return core_tok;
        }
        let worker_tok = self.clone();
        let core_clone = core_tok.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = worker_tok.cancelled() => {
                    core_clone.cancel();
                }
                _ = core_clone.cancelled() => {}
            }
        });
        core_tok
    }
}

/// Async stream chunk sender passed to [`AsyncWorkerHandler::handle_stream`].
#[derive(Clone)]
pub struct AsyncStreamSender {
    id: u64,
    out: Arc<StdoutWriter>,
    cancel: WorkerCancelToken,
    credits: Arc<Semaphore>,
    max_frame_bytes: usize,
    error_codes: WireErrorCodes,
}

impl AsyncStreamSender {
    pub async fn send(&self, chunk: Value) -> Result<(), WireErrorPayload> {
        if self.cancel.is_cancelled() {
            return Err(WireErrorPayload::host_cancel(
                "unknown",
                "worker request cancelled",
            ));
        }
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                return Err(WireErrorPayload::host_cancel(
                    "unknown",
                    "worker request cancelled",
                ));
            }
            permit = self.credits.acquire() => {
                match permit {
                    Ok(p) => p.forget(),
                    Err(_) => {
                        return Err(WireErrorPayload::disconnected(
                            &self.error_codes,
                            "worker stream credit channel closed",
                        ));
                    }
                }
            }
        }
        let frame = WorkerToHost::StreamChunk { id: self.id, chunk };
        let encoded_len = serde_json::to_string(&frame)
            .map(|s| s.len())
            .map_err(|e| WireErrorPayload::protocol_unknown(&self.error_codes, e.to_string()))?;
        if encoded_len > self.max_frame_bytes {
            return Err(WireErrorPayload::protocol_unknown(
                &self.error_codes,
                format!(
                    "worker stream chunk ({encoded_len} bytes) exceeds max_frame_bytes ({})",
                    self.max_frame_bytes
                ),
            ));
        }
        self.out.send_frame(frame).await.map_err(|_| {
            WireErrorPayload::disconnected(&self.error_codes, "worker outbound channel closed")
        })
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

struct StdoutQueue {
    closed: bool,
    pongs: VecDeque<u64>,
    frames: VecDeque<WorkerToHost>,
}

struct StdoutWriter {
    state: Mutex<StdoutQueue>,
    cv: Condvar,
    frame_slots: Semaphore,
    pong_cap: usize,
}

impl StdoutWriter {
    fn new(frame_cap: usize, pong_cap: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(StdoutQueue {
                closed: false,
                pongs: VecDeque::with_capacity(pong_cap),
                frames: VecDeque::with_capacity(frame_cap),
            }),
            cv: Condvar::new(),
            frame_slots: Semaphore::new(frame_cap),
            pong_cap,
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

    async fn send_frame(&self, frame: WorkerToHost) -> Result<(), ()> {
        let permit = self.frame_slots.acquire().await.map_err(|_| ())?;
        permit.forget();
        let mut q = self.state.lock().unwrap();
        if q.closed {
            self.frame_slots.add_permits(1);
            return Err(());
        }
        q.frames.push_back(frame);
        self.cv.notify_one();
        Ok(())
    }

    fn close(&self) {
        let mut q = self.state.lock().unwrap();
        q.closed = true;
        self.frame_slots.close();
        self.cv.notify_all();
    }

    fn pop_next(&self) -> Option<WorkerToHost> {
        let mut q = self.state.lock().unwrap();
        loop {
            if let Some(seq) = q.pongs.pop_front() {
                return Some(WorkerToHost::Pong { seq });
            }
            if let Some(frame) = q.frames.pop_front() {
                self.frame_slots.add_permits(1);
                return Some(frame);
            }
            if q.closed {
                return None;
            }
            q = self.cv.wait(q).unwrap();
        }
    }
}

struct InFlightGuard {
    id: u64,
    active: Arc<Mutex<HashMap<u64, WorkerCancelToken>>>,
    stream_credits: Arc<Mutex<HashMap<u64, Arc<Semaphore>>>>,
    idle_notify: Arc<Notify>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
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
    write_worker_frame(
        &mut writer,
        &WorkerToHost::Hello {
            proto: DEFAULT_WIRE_PROTOCOL_VERSION.to_string(),
            worker_version: config.worker_version.clone(),
            pid: std::process::id(),
            capabilities,
        },
        max_frame_bytes,
        &error_codes,
    )?;

    let (in_tx, mut in_rx) = mpsc::channel::<InboundEvent>(outbound_cap);
    let stdout = StdoutWriter::new(outbound_cap, pong_cap);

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

    let writer_codes = error_codes.clone();
    let stdout_out = stdout.clone();
    let writer_handle = std::thread::Builder::new()
        .name("cordis-worker-stdout".to_string())
        .spawn(move || -> io::Result<()> {
            while let Some(frame) = stdout_out.pop_next() {
                write_worker_frame(&mut writer, &frame, max_frame_bytes, &writer_codes)?;
            }
            Ok(())
        })?;

    let active: Arc<Mutex<HashMap<u64, WorkerCancelToken>>> = Arc::new(Mutex::new(HashMap::new()));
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
                    if stdout.send_frame(reply).await.is_err() {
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
                    if let Some(tok) = active.lock().unwrap().get(&id).cloned() {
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
                        let _ = stdout
                            .send_frame(WorkerToHost::Res {
                                id,
                                ok: None,
                                err: Some(WireErrorPayload::host_cancel(
                                    "not_executed",
                                    "request cancelled before dispatch",
                                )),
                            })
                            .await;
                        continue;
                    }
                    let Ok(permit) = inflight.clone().try_acquire_owned() else {
                        let _ = stdout
                            .send_frame(WorkerToHost::Res {
                                id,
                                ok: None,
                                err: Some(WireErrorPayload::new(
                                    error_codes.unavailable.clone(),
                                    "overload",
                                    "not_executed",
                                    "safe",
                                    format!("worker max_inflight ({max_inflight}) exceeded"),
                                )),
                            })
                            .await;
                        continue;
                    };
                    let token = WorkerCancelToken::new();
                    active.lock().unwrap().insert(id, token.clone());
                    let guard = InFlightGuard {
                        id,
                        active: active.clone(),
                        stream_credits: stream_credits.clone(),
                        idle_notify: idle_notify.clone(),
                    };
                    let handler = handler.clone();
                    let stdout = stdout.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let _guard = guard;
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
                        let _ = stdout.send_frame(reply).await;
                    });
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
                        let _ = stdout
                            .send_frame(WorkerToHost::StreamEnd {
                                id,
                                err: Some(WireErrorPayload::host_cancel(
                                    "not_executed",
                                    "stream request cancelled before dispatch",
                                )),
                            })
                            .await;
                        continue;
                    }
                    let Ok(permit) = inflight.clone().try_acquire_owned() else {
                        let _ = stdout
                            .send_frame(WorkerToHost::StreamEnd {
                                id,
                                err: Some(WireErrorPayload::new(
                                    error_codes.unavailable.clone(),
                                    "overload",
                                    "not_executed",
                                    "safe",
                                    format!("worker max_inflight ({max_inflight}) exceeded"),
                                )),
                            })
                            .await;
                        continue;
                    };
                    let token = WorkerCancelToken::new();
                    let credits = Arc::new(Semaphore::new(
                        (initial_credits.max(1) as usize).min(Semaphore::MAX_PERMITS),
                    ));
                    active.lock().unwrap().insert(id, token.clone());
                    stream_credits.lock().unwrap().insert(id, credits.clone());
                    let guard = InFlightGuard {
                        id,
                        active: active.clone(),
                        stream_credits: stream_credits.clone(),
                        idle_notify: idle_notify.clone(),
                    };
                    let handler = handler.clone();
                    let stdout = stdout.clone();
                    let codes = error_codes.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let _guard = guard;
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
                            credits,
                            max_frame_bytes,
                            error_codes: codes,
                        };
                        let res = run_with_deadline(
                            deadline_ms,
                            &token,
                            handler.handle_stream(req, token.clone(), sink),
                        )
                        .await;
                        let _ = stdout
                            .send_frame(WorkerToHost::StreamEnd { id, err: res.err() })
                            .await;
                    });
                }
            },
        }
    };

    let tokens: Vec<WorkerCancelToken> = active.lock().unwrap().values().cloned().collect();
    for tok in tokens {
        tok.cancel();
    }
    if let Some(drain_budget) = shutdown_deadline {
        let _ = tokio::time::timeout(drain_budget, wait_for_drain(&active, &idle_notify)).await;
    }
    stdout.close();
    drop(in_rx);
    let writer_res = writer_handle
        .join()
        .unwrap_or_else(|_| Err(io::Error::other("worker writer thread panicked")));
    drop(reader_handle);
    loop_res?;
    writer_res
}

async fn wait_for_drain(active: &Mutex<HashMap<u64, WorkerCancelToken>>, idle_notify: &Notify) {
    loop {
        let notified = idle_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if active.lock().unwrap().is_empty() {
            return;
        }
        notified.await;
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
        Some(ms) => match tokio::time::timeout(Duration::from_millis(ms), fut).await {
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
    }
}

/// Bridge any `#[cordis::service]` (`Arc<dyn ExternService>`) directly onto the T3 async stdio worker runtime.
#[cfg(feature = "host")]
pub struct ExternServiceWorkerAdapter {
    service: Arc<dyn cordis_core::ExternService>,
}

#[cfg(feature = "host")]
impl ExternServiceWorkerAdapter {
    pub fn new(service: Arc<dyn cordis_core::ExternService>) -> Self {
        Self { service }
    }

    fn build_call_context(
        &self,
        req: &WorkerRequest,
        cancel: &WorkerCancelToken,
    ) -> cordis_core::CallContext {
        let mut ctx = cordis_core::CallContext::detached(None)
            .with_cancel(cancel.to_core_cancel_token())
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
        ctx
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

    fn handle(
        &self,
        req: WorkerRequest,
        cancel: WorkerCancelToken,
    ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
        Box::pin(async move {
            let call_ctx = self.build_call_context(&req, &cancel);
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
            let call_ctx = self.build_call_context(&req, &cancel);
            let window = self.service.stream_window().max(1);
            let (sink, mut stream) = cordis_core::StreamSink::new(window);
            let svc = self.service.clone();
            let method = req.method;
            let args = req.args;
            let prod = tokio::spawn(async move {
                if let Err(err) = svc.call_stream(call_ctx, method, args, sink.clone()).await {
                    sink.fail_boxed_error(err);
                }
            });

            let mut forward_err: Option<WireErrorPayload> = None;
            loop {
                let next = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        forward_err = Some(WireErrorPayload::host_cancel("unknown", "worker stream cancelled"));
                        break;
                    }
                    item = stream.next() => item,
                };
                match next {
                    Ok(Some(chunk)) => {
                        if let Err(err) = sender.send(chunk).await {
                            forward_err = Some(err);
                            break;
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
            let _ = prod.await;
            match forward_err {
                Some(err) => Err(err),
                None => Ok(()),
            }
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

        let _hello = recv_frames(&host_rx);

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
}
