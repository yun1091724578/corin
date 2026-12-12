use super::{
    checked_deadline_after, ActiveTask, AsyncStreamSender, AsyncWorkerConfig, AsyncWorkerHandler,
    CloseStdoutOnDrop, InFlightGuard, InFlightKind, StdoutWriter, StreamFence, SubtaskTracker,
    WorkerCancelToken, RECENTLY_CANCELLED_CAP,
};
use crate::wire::{read_bounded_line, BoundedLine, HostToWorker, WireErrorPayload, WorkerToHost};
use crate::worker::{write_encoded_line, write_worker_frame, WorkerRequest};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Write};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, Notify, Semaphore};

enum InboundEvent {
    Frame(HostToWorker),
    Malformed(String),
    TooLong,
    Io(io::Error),
    Eof,
}

pub async fn run_async_stdio_worker<H: AsyncWorkerHandler>(handler: H) -> io::Result<()> {
    run_async_stdio_worker_with_config(handler, AsyncWorkerConfig::default()).await
}

pub async fn run_async_stdio_worker_with_config<H: AsyncWorkerHandler>(
    handler: H,
    config: AsyncWorkerConfig,
) -> io::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    run_async_stdio_worker_io(BufReader::new(stdin), stdout, handler, config).await
}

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
        .name("corin-worker-stdin".to_string())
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
        .name("corin-worker-stdout".to_string())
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
                        stdout.close_stream_fence(&stream_fence);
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
                        "unknown",
                        format!("worker request exceeded deadline_ms={ms}"),
                    ))
                }
            },
            None => fut.await,
        },
        None => fut.await,
    }
}
