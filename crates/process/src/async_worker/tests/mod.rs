use super::*;
use crate::wire::HostToWorker;
use std::io::{self, BufReader, Write};
mod part2;

struct Latch(tokio::sync::watch::Sender<bool>);

impl Latch {
    fn new() -> Self {
        Self(tokio::sync::watch::channel(false).0)
    }

    fn open(&self) {
        self.0.send_replace(true);
    }

    async fn wait(&self) {
        let mut rx = self.0.subscribe();
        let _ = rx.wait_for(|open| *open).await;
    }
}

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
    started: Arc<Latch>,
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
                    started.open();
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
    let started = Arc::new(Latch::new());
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

    let entered = started.wait();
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
        cfg_entered: Arc<Latch>,
        cfg_release: Arc<Latch>,
        slow_entered: Arc<Latch>,
    }

    impl AsyncWorkerHandler for ConfigAndDrainHandler {
        fn capabilities(&self) -> Vec<String> {
            vec!["drainable".into()]
        }

        fn on_configure(
            &self,
            _config: Value,
        ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
            let entered = self.cfg_entered.clone();
            let release = self.cfg_release.clone();
            Box::pin(async move {
                entered.open();
                release.wait().await;
                Ok(())
            })
        }

        fn handle(
            &self,
            req: WorkerRequest,
            cancel: WorkerCancelToken,
        ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
            let slow_entered = self.slow_entered.clone();
            Box::pin(async move {
                if req.method == "drainable" {
                    slow_entered.open();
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
    let cfg_entered = Arc::new(Latch::new());
    let cfg_release = Arc::new(Latch::new());
    let slow_entered = Arc::new(Latch::new());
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

    let cfg_wait = cfg_entered.wait();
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
    cfg_release.open();
    let cfg_res = recv_frames(&host_rx);
    assert!(matches!(
        cfg_res.first(),
        Some(WorkerToHost::Res {
            id: 10,
            ok: Some(_),
            err: None
        })
    ));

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

    let slow_wait = slow_entered.wait();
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
    struct PanicHandler;
    impl AsyncWorkerHandler for PanicHandler {
        fn capabilities(&self) -> Vec<String> {
            vec!["boom".into(), "boom_stream".into()]
        }
        fn handle(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
        ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
            Box::pin(async move {
                panic!("intentional req panic");
            })
        }
        fn handle_stream(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
            _sink: AsyncStreamSender,
        ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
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

    struct BrokenAfterOneWriter {
        writes: usize,
        broken_notify: Arc<Latch>,
    }
    impl Write for BrokenAfterOneWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.writes += 1;
            if self.writes > 1 {
                self.broken_notify.open();
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken"));
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let (host_tx2, worker_rx2) = std::sync::mpsc::channel();
    let broken_notify = Arc::new(Latch::new());
    let broken_notify_w = broken_notify.clone();
    let broken_wait = broken_notify.wait();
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
async fn core_cancel_bridge_aborts_on_drop_and_extern_adapter_supports_configure_and_stream_panic()
{
    let tok = WorkerCancelToken::new();
    for _ in 0..50 {
        let bridge = tok.bridge_core_cancel();
        assert!(!bridge.token().is_cancelled());
        drop(bridge);
    }
    tokio::task::yield_now().await;

    struct Svc;
    impl corin_core::ExternService for Svc {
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
            _ctx: corin_core::CallContext,
            _method: String,
            _args: corin_core::Config,
        ) -> corin_core::BoxFuture<corin_core::Result<corin_core::Config>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn call_stream(
            &self,
            _ctx: corin_core::CallContext,
            _method: String,
            _args: corin_core::Config,
            sink: corin_core::StreamSink,
        ) -> corin_core::BoxFuture<corin_core::Result<()>> {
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
    impl corin_core::ExternService for CooperativeCancelStreamSvc {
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
            _ctx: corin_core::CallContext,
            _m: String,
            _a: Value,
        ) -> corin_core::BoxFuture<corin_core::Result<Value>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn call_stream(
            &self,
            ctx: corin_core::CallContext,
            _m: String,
            _a: Value,
            sink: corin_core::StreamSink,
        ) -> corin_core::BoxFuture<corin_core::Result<()>> {
            Box::pin(async move {
                let _ = sink.send(serde_json::json!({ "delta": "part-1" })).await;
                ctx.cancel().cancelled().await;
                let _ = sink
                    .send(serde_json::json!({ "delta": "part-2-flush" }))
                    .await;
                let payload = corin_core::ErrorPayload::new("[domain cancelled]\npartial summary")
                    .with_code("host_cancel")
                    .with_category("cancel")
                    .with_certainty("unknown")
                    .with_retry("never");
                sink.fail_after_drain_payload(payload.clone());
                Err(Box::new(payload) as corin_core::Error)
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
    impl corin_core::ExternService for FirehoseSvc {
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
            _ctx: corin_core::CallContext,
            _m: String,
            _a: Value,
        ) -> corin_core::BoxFuture<corin_core::Result<Value>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn call_stream(
            &self,
            _ctx: corin_core::CallContext,
            _m: String,
            _a: Value,
            sink: corin_core::StreamSink,
        ) -> corin_core::BoxFuture<corin_core::Result<()>> {
            let dropped = self.dropped.clone();
            Box::pin(async move {
                let _guard = DropFlag(dropped);
                let mut i = 0u64;
                loop {
                    i += 1;
                    if sink.send(serde_json::json!({ "seq": i })).await
                        != corin_core::PushOutcome::Sent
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
    impl corin_core::ExternService for CloseThenHangSvc {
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
            _ctx: corin_core::CallContext,
            _m: String,
            _a: Value,
        ) -> corin_core::BoxFuture<corin_core::Result<Value>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn call_stream(
            &self,
            ctx: corin_core::CallContext,
            _m: String,
            _a: Value,
            sink: corin_core::StreamSink,
        ) -> corin_core::BoxFuture<corin_core::Result<()>> {
            let dropped = self.dropped.clone();
            Box::pin(async move {
                let _guard = DropFlag(dropped);
                let _ = sink.send(serde_json::json!({ "ok": 1 })).await;
                ctx.cancel().cancelled().await;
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
