use super::*;
use std::io::BufReader;

#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extern_service_worker_adapter_request_deadline_and_shutdown_abort_stubborn_producer() {
    struct StubbornStreamSvc {
        started: Arc<Latch>,
        dropped: Arc<AtomicBool>,
    }
    impl corin_core::ExternService for StubbornStreamSvc {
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
            let started = self.started.clone();
            let dropped = self.dropped.clone();
            Box::pin(async move {
                let _guard = DropFlag(dropped);
                let _ = sink.send(serde_json::json!({ "started": true })).await;
                started.open();
                std::future::pending::<()>().await;
                Ok(())
            })
        }
    }

    {
        let started = Arc::new(Latch::new());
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

        let entered = started.wait();
        tokio::pin!(entered);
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
                WorkerToHost::StreamEnd { id: 13, err: Some(e) } if e.code == "host.timeout" && e.certainty=="unknown" && e.retry=="unknown"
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

    {
        let started = Arc::new(Latch::new());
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
        post_eof_entered: Arc<Latch>,
    }
    impl corin_core::ExternService for CloseOkOnCancelSvc {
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
            _ctx: corin_core::CallContext,
            _m: String,
            _a: Value,
        ) -> corin_core::BoxFuture<corin_core::Result<Value>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn call_stream(
            &self,
            ctx: corin_core::CallContext,
            method: String,
            _a: Value,
            sink: corin_core::StreamSink,
        ) -> corin_core::BoxFuture<corin_core::Result<()>> {
            let post_eof_entered = self.post_eof_entered.clone();
            Box::pin(async move {
                let _ = sink.send(serde_json::json!({ "ok": 1 })).await;
                if method == "stream_cancel" {
                    ctx.cancel().cancelled().await;
                    sink.close();
                    Ok(())
                } else {
                    sink.close();
                    post_eof_entered.open();
                    ctx.cancel().cancelled().await;
                    Ok(())
                }
            })
        }
    }

    let post_eof_entered = Arc::new(Latch::new());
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

    let entered = post_eof_entered.wait();
    tokio::pin!(entered);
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
    impl corin_core::ExternService for QuickAndHangingSvc {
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
            _ctx: corin_core::CallContext,
            _m: String,
            args: Value,
        ) -> corin_core::BoxFuture<corin_core::Result<Value>> {
            Box::pin(async move { Ok(args) })
        }
        fn call_stream(
            &self,
            _ctx: corin_core::CallContext,
            method: String,
            args: Value,
            sink: corin_core::StreamSink,
        ) -> corin_core::BoxFuture<corin_core::Result<()>> {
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
        queued_chunks: Arc<Latch>,
    }

    impl AsyncWorkerHandler for BurstThenBlockHandler {
        fn capabilities(&self) -> Vec<String> {
            vec!["burst".into()]
        }
        fn handle(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
        ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn handle_stream(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
            sink: AsyncStreamSender,
        ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
            let queued_chunks = self.queued_chunks.clone();
            Box::pin(async move {
                for i in 1..=8u64 {
                    sink.send(serde_json::json!({ "seq": i })).await?;
                }
                queued_chunks.open();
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
    let queued_chunks = Arc::new(Latch::new());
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

    let ready = queued_chunks.wait();
    tokio::pin!(ready);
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

    send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 20 });
    tokio::time::sleep(Duration::from_millis(60)).await;
    {
        let (lock, cv) = &*gate;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    join_worker(worker_task, Duration::from_secs(2)).await;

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
                WorkerToHost::StreamChunk { id: 41, .. } | WorkerToHost::StreamEnd { id: 41, .. }
            )
        })
        .collect();
    let end_positions: Vec<usize> = req_frames
        .iter()
        .enumerate()
        .filter_map(|(idx, f)| matches!(f, WorkerToHost::StreamEnd { id: 41, .. }).then_some(idx))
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
    struct InstantCloseSvc;
    impl corin_core::ExternService for InstantCloseSvc {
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
    let err = adapter
        .handle_stream(req, cancel, sender)
        .await
        .expect_err("cancelled stream whose producer returns Ok(()) must settle as host_cancel");
    assert_eq!(err.code, "host_cancel");
}

#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_cooperative_blocking_producer_hands_off_to_reaper_and_shutdown_reports_timed_out() {
    let block_gate = Arc::new((Mutex::new(false), Condvar::new()));
    let blocking_entered = Arc::new(Latch::new());

    struct BlockingDropSvc {
        entered: Arc<Latch>,
        gate: Arc<(Mutex<bool>, Condvar)>,
    }
    impl corin_core::ExternService for BlockingDropSvc {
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
            let entered = self.entered.clone();
            let gate = self.gate.clone();
            Box::pin(async move {
                let _ = sink.send(serde_json::json!({ "ready": true })).await;
                tokio::task::yield_now().await;
                entered.open();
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

    let entered_fut = blocking_entered.wait();
    tokio::pin!(entered_fut);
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

    let shutdown_start = std::time::Instant::now();
    send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 40 });
    let worker_res = tokio::time::timeout(Duration::from_secs(2), worker_task)
        .await
        .expect("shutdown must not hang on retiring non-cooperative task")
        .expect("worker task must not panic");
    let err = worker_res.expect_err("shutdown with unreaped retiring task must return TimedOut");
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
    let producer_cancelled = Arc::new(Latch::new());
    let sent_enough = Arc::new(Latch::new());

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
        sent_enough: Arc<Latch>,
        producer_cancelled: Arc<Latch>,
    }
    impl corin_core::ExternService for BurstSvc {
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
                            producer_cancelled.open();
                            return Err(Box::new(
                                corin_core::ErrorPayload::new("producer observed cancel")
                                    .with_code("host_cancel")
                                    .with_category("cancel")
                                    .with_certainty("unknown")
                                    .with_retry("never"),
                            ) as corin_core::Error);
                        }
                        outcome = &mut send_fut => {
                            if outcome != corin_core::PushOutcome::Sent {
                                break;
                            }
                            if i == 10 {
                                sent_enough.open();
                            }
                        }
                    }
                }
                cancel.cancelled().await;
                producer_cancelled.open();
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

    let ready = sent_enough.wait();
    tokio::pin!(ready);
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

    let cancel_seen = producer_cancelled.wait();
    tokio::pin!(cancel_seen);
    send_frame(
        &host_tx,
        &HostToWorker::Cancel {
            id: 71,
            reason: "host_cancel".into(),
        },
    );
    tokio::time::timeout(Duration::from_secs(1), cancel_seen)
        .await
        .expect("explicit Cancel must interrupt send() and reach producer even with full outbound");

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
        ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
            Box::pin(async move { Ok(req.args) })
        }
        fn handle_stream(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
            _sender: AsyncStreamSender,
        ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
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
    let saturated = Arc::new(Latch::new());
    let second_cancelled = Arc::new(Latch::new());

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
        saturated: Arc<Latch>,
        second_cancelled: Arc<Latch>,
    }
    impl AsyncWorkerHandler for ControlLivenessHandler {
        fn capabilities(&self) -> Vec<String> {
            vec![crate::wire::CAPABILITY_STREAM.to_string()]
        }
        fn handle(
            &self,
            req: WorkerRequest,
            cancel: WorkerCancelToken,
        ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
            let cancelled_notify = self.second_cancelled.clone();
            Box::pin(async move {
                if req.method == "wait_cancel" {
                    cancel.cancelled().await;
                    cancelled_notify.open();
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
        ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
            let saturated = self.saturated.clone();
            Box::pin(async move {
                for i in 1u64..=32 {
                    if i == 9 {
                        saturated.open();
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

    let sat_fut = saturated.wait();
    tokio::pin!(sat_fut);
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

    let cancel_82 = second_cancelled.wait();
    tokio::pin!(cancel_82);
    send_frame(
        &host_tx,
        &HostToWorker::Cancel {
            id: 82,
            reason: "host_cancel".into(),
        },
    );
    tokio::time::timeout(Duration::from_secs(1), cancel_82)
        .await
        .expect("control dispatch loop must stay live and deliver Cancel despite full outbound");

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
    let late_send_failed = Arc::new(Latch::new());
    let trigger_late_send = Arc::new(Latch::new());

    struct StrayCloneHandler {
        trigger: Arc<Latch>,
        failed: Arc<Latch>,
    }
    impl AsyncWorkerHandler for StrayCloneHandler {
        fn capabilities(&self) -> Vec<String> {
            vec![crate::wire::CAPABILITY_STREAM.to_string()]
        }
        fn handle(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
        ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
            Box::pin(async { Ok(Value::Null) })
        }
        fn handle_stream(
            &self,
            _req: WorkerRequest,
            _cancel: WorkerCancelToken,
            sender: AsyncStreamSender,
        ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
            let trigger = self.trigger.clone();
            let failed = self.failed.clone();
            Box::pin(async move {
                sender.send(Value::from("before-end")).await?;
                let stray = sender.clone();
                tokio::spawn(async move {
                    trigger.wait().await;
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
                    failed.open();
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
        first_frames.iter().any(
            |f| matches!(f, WorkerToHost::StreamChunk { id: 91, chunk } if chunk == "before-end")
        ),
        "expected pre-end chunk: {first_frames:?}"
    );

    let done = late_send_failed.wait();
    tokio::pin!(done);
    trigger_late_send.open();
    tokio::time::timeout(Duration::from_secs(2), done)
        .await
        .expect("stray clone must fail immediately against closed stream fence");

    send_frame(&host_tx, &HostToWorker::Shutdown { deadline_ms: 200 });
    join_worker(worker_task, Duration::from_secs(2)).await;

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
