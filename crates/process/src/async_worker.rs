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
use std::collections::HashMap;
use std::future::Future;
use std::io::{self, BufRead, BufReader, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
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
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// Async stream chunk sender passed to [`AsyncWorkerHandler::handle_stream`].
#[derive(Clone)]
pub struct AsyncStreamSender {
    id: u64,
    tx: mpsc::Sender<WorkerToHost>,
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
        self.tx.send(frame).await.map_err(|_| {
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
    pub error_codes: WireErrorCodes,
}

impl Default for AsyncWorkerConfig {
    fn default() -> Self {
        Self {
            worker_version: env!("CARGO_PKG_VERSION").to_string(),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_inflight: 64,
            outbound_queue_capacity: 256,
            error_codes: WireErrorCodes::default(),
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
    let error_codes = config.error_codes.clone();

    write_worker_frame(
        &mut writer,
        &WorkerToHost::Hello {
            proto: DEFAULT_WIRE_PROTOCOL_VERSION.to_string(),
            worker_version: config.worker_version.clone(),
            pid: std::process::id(),
            capabilities: handler.capabilities(),
        },
        max_frame_bytes,
        &error_codes,
    )?;

    let (in_tx, mut in_rx) = mpsc::channel::<InboundEvent>(outbound_cap);
    let (out_tx, mut out_rx) = mpsc::channel::<WorkerToHost>(outbound_cap);

    let reader_handle = std::thread::spawn(move || loop {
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
                let ev = match serde_json::from_slice::<HostToWorker>(&bytes) {
                    Ok(frame) => InboundEvent::Frame(frame),
                    Err(err) => InboundEvent::Malformed(err.to_string()),
                };
                if in_tx.blocking_send(ev).is_err() {
                    break;
                }
            }
            Err(err) => {
                let _ = in_tx.blocking_send(InboundEvent::Io(err));
                break;
            }
        }
    });

    let writer_codes = error_codes.clone();
    let writer_handle = std::thread::spawn(move || -> io::Result<()> {
        while let Some(frame) = out_rx.blocking_recv() {
            write_worker_frame(&mut writer, &frame, max_frame_bytes, &writer_codes)?;
        }
        Ok(())
    });

    let active: Arc<Mutex<HashMap<u64, WorkerCancelToken>>> = Arc::new(Mutex::new(HashMap::new()));
    let stream_credits: Arc<Mutex<HashMap<u64, Arc<Semaphore>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let inflight = Arc::new(Semaphore::new(max_inflight));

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
                    if out_tx.send(WorkerToHost::Pong { seq }).await.is_err() {
                        break Ok(());
                    }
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
                    if out_tx.send(reply).await.is_err() {
                        break Ok(());
                    }
                }
                HostToWorker::StreamCredit { id, credits } => {
                    if let Some(sem) = stream_credits.lock().unwrap().get(&id).cloned() {
                        sem.add_permits(credits as usize);
                    }
                }
                HostToWorker::Cancel { id, .. } => {
                    if let Some(tok) = active.lock().unwrap().get(&id).cloned() {
                        tok.cancel();
                    }
                }
                HostToWorker::Shutdown { .. } => {
                    let tokens: Vec<WorkerCancelToken> =
                        active.lock().unwrap().values().cloned().collect();
                    for tok in tokens {
                        tok.cancel();
                    }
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
                    let Ok(permit) = inflight.clone().try_acquire_owned() else {
                        let _ = out_tx
                            .send(WorkerToHost::Res {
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
                    let handler = handler.clone();
                    let out_tx = out_tx.clone();
                    let active = active.clone();
                    tokio::spawn(async move {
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
                        active.lock().unwrap().remove(&id);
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
                        let _ = out_tx.send(reply).await;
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
                    let Ok(permit) = inflight.clone().try_acquire_owned() else {
                        let _ = out_tx
                            .send(WorkerToHost::StreamEnd {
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
                    let credits = Arc::new(Semaphore::new(initial_credits.max(1) as usize));
                    active.lock().unwrap().insert(id, token.clone());
                    stream_credits.lock().unwrap().insert(id, credits.clone());
                    let handler = handler.clone();
                    let out_tx = out_tx.clone();
                    let active = active.clone();
                    let stream_credits = stream_credits.clone();
                    let codes = error_codes.clone();
                    tokio::spawn(async move {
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
                            tx: out_tx.clone(),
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
                        active.lock().unwrap().remove(&id);
                        stream_credits.lock().unwrap().remove(&id);
                        let _ = out_tx
                            .send(WorkerToHost::StreamEnd { id, err: res.err() })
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
    drop(out_tx);
    drop(in_rx);
    let writer_res = writer_handle
        .join()
        .unwrap_or_else(|_| Err(io::Error::other("worker writer thread panicked")));
    drop(reader_handle);
    loop_res?;
    writer_res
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
}
