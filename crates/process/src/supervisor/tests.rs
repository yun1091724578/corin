use super::*;
use crate::sandbox::DefaultProcessLauncher;
use crate::transport::SendFrameError;
use crate::os_job::default_safe_env_allowlist;
use crate::transport::FrameWriter;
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

#[test]
fn merge_host_sandbox_capabilities_is_symmetric_across_pre_and_post_launch() {
    let mut spec = WorkerSpec::new(
        std::env::temp_dir().join("dummy-worker"),
        std::env::temp_dir(),
        default_safe_env_allowlist(),
    );
    spec.sandbox = SandboxPolicy::strict().with_deny_ui_access(true);
    let launcher = DefaultProcessLauncher;
    let pre = super::merge_host_sandbox_capabilities(
        launcher.supported_capabilities(&spec.sandbox),
        &spec,
        None,
    );
    assert!(pre.env_filtered);
    assert!(pre.process_tree_isolated);
    assert_eq!(pre.ui_isolated, cfg!(windows));
    assert!(!pre.resource_limits_applied);
}
