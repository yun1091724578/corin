use super::*;
use crate::os_job::default_safe_env_allowlist;
use crate::transport::FrameWriter;
use crate::transport::SendFrameError;
use serde_json::json;

#[test]
fn resolve_worker_binary_path_uses_spec_cwd_and_windows_exe_suffix() {
    let dir = std::env::temp_dir().join(format!(
        "corin-resolve-bin-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let sub = dir.join("bin");
    std::fs::create_dir_all(&sub).unwrap();
    let file_name = if cfg!(windows) {
        "my_worker.exe"
    } else {
        "my_worker"
    };
    let target = sub.join(file_name);
    std::fs::write(&target, b"dummy").unwrap();

    let query = Path::new("bin/my_worker");
    let resolved = resolve_worker_binary_path(query, &dir, false, &default_safe_env_allowlist())
        .expect("must resolve relative to spec.cwd");
    let expected = strip_windows_verbatim_prefix(&std::fs::canonicalize(&target).unwrap());
    assert_eq!(resolved, expected);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn max_frame_bytes_is_clamped_and_queue_overflow_does_not_mark_broken() {
    let mut spec = WorkerSpec::new(
        PathBuf::from("nonexistent"),
        std::env::temp_dir(),
        default_safe_env_allowlist(),
    );
    spec.max_frame_bytes = usize::MAX;
    let sup = WorkerSupervisor::new(spec, Value::Null);
    assert_eq!(sup.spec.max_frame_bytes, MAX_ALLOWED_FRAME_BYTES);

    let writer = FrameWriter::new(1024, WireErrorCodes::default());
    for i in 1..=256u64 {
        writer
            .send_frame(&HostToWorker::Req {
                id: i,
                method: "echo".to_string(),
                args: json!({}),
                deadline_ms: None,
                correlation_id: None,
                caller: None,
                call_id: None,
                parent_call_id: None,
            })
            .expect("enqueue within cap");
    }
    let err = writer
        .send_frame(&HostToWorker::Req {
            id: 257,
            method: "echo".to_string(),
            args: json!({}),
            deadline_ms: None,
            correlation_id: None,
            caller: None,
            call_id: None,
            parent_call_id: None,
        })
        .expect_err("257th queued request must trigger Overloaded");
    match err {
        SendFrameError::Overloaded(payload) => {
            assert_eq!(payload.category, "capacity");
            assert_eq!(payload.certainty, "not_executed");
        }
        SendFrameError::Broken(payload) => {
            panic!("queue full must not be classified as Broken: {payload:?}");
        }
    }
    assert_eq!(
        writer.cancel_request(256, "host_cancel".to_string()),
        CancelDisposition::ExcisedBeforeSend
    );
    assert_eq!(
        writer.cancel_request(999, "host_cancel".to_string()),
        CancelDisposition::DispatchedToWorker
    );
}

#[test]
fn update_config_paths_handles_nested_dot_paths_and_rejects_invalid_paths_atomically() {
    let spec = WorkerSpec::new(
        std::env::temp_dir().join("dummy-worker"),
        std::env::temp_dir(),
        default_safe_env_allowlist(),
    );
    let sup = WorkerSupervisor::new(
        spec,
        json!({
            "timeout": 10,
            "nested": { "keep": true, "limit": 5 }
        }),
    );
    sup.update_config_paths(&[
        ("timeout".to_string(), json!(20)),
        ("nested.limit".to_string(), json!(99)),
        ("deep.a.b".to_string(), json!("ok")),
        (" ".to_string(), json!(2)),
    ])
    .expect("valid flat, nested, and whitespace paths");

    let err = sup
        .update_config_paths(&[
            ("timeout".to_string(), json!(999)),
            ("a..b".to_string(), json!(1)),
        ])
        .expect_err("invalid path must reject atomically");
    assert_eq!(err.code, "process.invalid_config_path");
    assert_eq!(err.certainty, "not_executed");

    let overlap_err = sup
        .update_config_paths(&[
            ("timeout".to_string(), json!(888)),
            ("nested".to_string(), json!({})),
            ("nested.limit".to_string(), json!(1)),
        ])
        .expect_err("overlapping parent/child paths must reject atomically");
    assert_eq!(overlap_err.code, "process.invalid_config_path");
    assert_eq!(overlap_err.certainty, "not_executed");

    let latest = sup.state.lock().latest_config.clone();
    assert_eq!(latest["timeout"], json!(20));
    assert_eq!(latest["nested"]["keep"], json!(true));
    assert_eq!(latest["nested"]["limit"], json!(99));
    assert_eq!(latest["deep"]["a"]["b"], json!("ok"));
    assert_eq!(latest[" "], json!(2));
}

#[tokio::test]
async fn waiting_for_start_gate_respects_local_call_budget() {
    let spec = WorkerSpec::new(
        PathBuf::from("unused"),
        std::env::temp_dir(),
        default_safe_env_allowlist(),
    );
    let sup = WorkerSupervisor::new(spec, Value::Null);
    let _held = sup.start_gate.lock().await;
    let cancel = CancelToken::new();
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        sup.call("test", Value::Null, Some(20), None, None, &cancel, &cancel),
    )
    .await
    .expect("blocked on startup gate")
    .unwrap_err();
    assert_eq!(
        (
            err.code.as_str(),
            err.certainty.as_str(),
            err.retry.as_str()
        ),
        ("host.timeout", "not_executed", "safe")
    );
    assert!(!cancel.is_cancelled());
}

#[test]
fn stderr_drain_retains_only_the_tail() {
    let tail = Arc::new(crate::StderrTail::default());
    let data = "x".repeat(128 * 1024) + "done";
    tail.drain(Box::new(std::io::Cursor::new(data))).unwrap();
    let log = tail.snapshot_lossy_after_drain(std::time::Duration::from_secs(2));
    assert!(log.ends_with("done"));
    assert!(log.len() <= 8192);
}

#[tokio::test(flavor = "current_thread")]
async fn unpublished_worker_releases_process_lease_off_runtime_thread() {
    struct Lease(Option<tokio::sync::oneshot::Sender<std::thread::ThreadId>>);
    impl Drop for Lease {
        fn drop(&mut self) {
            let _ = self.0.take().unwrap().send(std::thread::current().id());
        }
    }
    let (send, released) = tokio::sync::oneshot::channel();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .arg("--list")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut command, 0);
    let child = command.spawn().unwrap();
    let pid = child.id();
    let child = ManagedChild::attach(child, JobLimits::default())
        .unwrap()
        .with_lease(Arc::new(Lease(Some(send))));
    let (hello, _rx) = tokio::sync::oneshot::channel();
    let worker = LiveWorker {
        pid,
        binary_sha256: None,
        supports_stream: AtomicBool::new(false),
        sandbox_capabilities: SandboxCapabilities::default(),
        error_codes: WireErrorCodes::default(),
        writer: Arc::new(FrameWriter::new(1024, WireErrorCodes::default())),
        pending: Arc::new(PendingTable::new(hello)),
        proc_handle: Mutex::new(Some(child)),
    };
    drop(worker);
    let thread = tokio::time::timeout(Duration::from_secs(5), released)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(thread, std::thread::current().id());
}
