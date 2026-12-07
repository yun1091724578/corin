use cordis_core::{
    to_error_payload, App, BoxFuture, CallInterceptor, CallInvocation, CallOptions,
    CallOutcomeDetail, CancelToken, Config, InterceptDecision, Outcome, TraceRecord, TraceSink,
};
use cordis_process::{default_safe_env_allowlist, ProcessPlugin, ProcessServiceConfig, WorkerSpec};
use modular_service_host::carrier_equiv_contract::{
    EquivContractClient, EquivContractService, EquivImpl,
};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct TraceCollector(Arc<Mutex<Vec<TraceRecord>>>);

impl TraceSink for TraceCollector {
    fn record(&self, record: TraceRecord) {
        self.0.lock().unwrap().push(record);
    }
}

struct RecordingInterceptor {
    before: Arc<Mutex<Vec<(String, String)>>>,
    after: Arc<Mutex<Vec<(String, String)>>>,
}

impl CallInterceptor for RecordingInterceptor {
    fn name(&self) -> &str {
        "equiv-recorder"
    }

    fn before_call(
        &self,
        call: CallInvocation,
        args: Config,
        _cancel: CancelToken,
    ) -> BoxFuture<std::result::Result<InterceptDecision, cordis_core::ErrorPayload>> {
        let before = self.before.clone();
        Box::pin(async move {
            before
                .lock()
                .unwrap()
                .push((call.service.to_string(), call.method.to_string()));
            Ok(InterceptDecision::AllowWithArgs(args))
        })
    }

    fn after_call_detail(&self, call: &CallInvocation, detail: &CallOutcomeDetail<'_>) {
        let kind = match detail.outcome {
            Outcome::Ok => "ok".to_string(),
            Outcome::Err(code) => format!("err:{code}"),
        };
        self.after
            .lock()
            .unwrap()
            .push((call.method.to_string(), kind));
    }
}

async fn run_equiv_matrix(app: &App, traces: &Arc<Mutex<Vec<TraceRecord>>>, label: &str) {
    let before = Arc::new(Mutex::new(Vec::new()));
    let after = Arc::new(Mutex::new(Vec::new()));
    let interceptor = app.add_call_interceptor(Arc::new(RecordingInterceptor {
        before: before.clone(),
        after: after.clone(),
    }));
    let client = EquivContractClient::new(&app.root);

    // 1. Success call + TraceRecord Ok + CallInterceptor Value detail
    let before_tr = traces.lock().unwrap().len();
    assert_eq!(
        client.echo("hello".into()).await.unwrap(),
        "echo:hello",
        "{label}"
    );
    let rec = traces.lock().unwrap()[before_tr].clone();
    assert_eq!(rec.outcome, Outcome::Ok, "{label}: expected Ok trace");
    assert_eq!(
        before.lock().unwrap().last().cloned(),
        Some(("equiv@1".to_string(), "echo".to_string())),
        "{label}"
    );
    assert_eq!(
        after.lock().unwrap().last().cloned(),
        Some(("echo".to_string(), "ok".to_string())),
        "{label}"
    );

    // 2. Structured ErrorPayload preservation (code, category, certainty, retry, detail)
    let err = client.echo("fail".into()).await.unwrap_err();
    let payload = to_error_payload(err.as_ref());
    assert_eq!(payload.code, "equiv.business_fail", "{label}");
    assert_eq!(payload.category, "business", "{label}");
    assert_eq!(payload.certainty, "not_executed", "{label}");
    assert_eq!(payload.retry, "never", "{label}");
    assert_eq!(payload.detail, json!({ "reason": "bad_input" }), "{label}");

    // 3. Cooperative cancellation in-flight
    let cancel = CancelToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel_trigger.cancel();
    });
    let cancel_err = EquivContractClient::new(&app.root)
        .with_options(CallOptions::new().with_cancel(cancel))
        .slow_wait()
        .await
        .unwrap_err();
    assert_eq!(
        to_error_payload(cancel_err.as_ref()).category,
        "cancel",
        "{label}"
    );

    // 4. Clean stream close -> all chunks + EOF + TraceRecord Outcome::Ok (not cancelled!)
    let before_stream = traces.lock().unwrap().len();
    let mut stream = client.count_stream(3, false).unwrap();
    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await.unwrap() {
        chunks.push(item);
    }
    drop(stream);
    assert_eq!(
        chunks,
        vec![Value::from(1), Value::from(2), Value::from(3)],
        "{label}"
    );
    let stream_rec = traces.lock().unwrap()[before_stream].clone();
    assert_eq!(
        stream_rec.outcome,
        Outcome::Ok,
        "{label}: clean close must record Outcome::Ok"
    );

    // 5. Consumer mid-stream abandon (drop AsyncStream early) leaves carrier healthy
    {
        let mut abandoned = client.count_stream(5, false).unwrap();
        let first = abandoned.next().await.unwrap();
        assert_eq!(first, Some(Value::from(1)), "{label}");
    }
    assert_eq!(
        client.echo("after-abandon".into()).await.unwrap(),
        "echo:after-abandon",
        "{label}"
    );

    // 6. Stream fail_after_drain preserves buffered chunks before delivering ErrorPayload
    let mut failing = client.count_stream(2, true).unwrap();
    let mut seen = Vec::new();
    let mut trailing_err = None;
    loop {
        match failing.next().await {
            Ok(Some(v)) => seen.push(v),
            Ok(None) => break,
            Err(e) => {
                trailing_err = Some(e);
                break;
            }
        }
    }
    assert_eq!(
        seen,
        vec![Value::from(1), Value::from(2)],
        "{label}: buffered chunks lost"
    );
    let err_payload = to_error_payload(trailing_err.expect("trailing stream error").as_ref());
    assert_eq!(err_payload.code, "equiv.stream_fail", "{label}");
    assert_eq!(err_payload.detail, json!({ "emitted": 2 }), "{label}");

    // 7. Stream producer panic surfaces Err (never silent Ok(None) EOF) on both T1 and T3
    let mut panicking = client.panic_stream().unwrap();
    let mut panic_err = None;
    loop {
        match panicking.next().await {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(e) => {
                panic_err = Some(e);
                break;
            }
        }
    }
    assert!(
        panic_err.is_some(),
        "{label}: stream provider panic must surface Err, never silent EOF"
    );

    // 8. Auth hook denies both T1 and T3 identically
    app.set_call_auth_hook(Some(Arc::new(|_caller, _svc, _m| Err("denied".into()))));
    let auth_err = client.echo("blocked".into()).await.unwrap_err();
    assert_eq!(
        to_error_payload(auth_err.as_ref()).category,
        "authorization",
        "{label}"
    );
    app.set_call_auth_hook(None);
    interceptor.run().await;
}

#[tokio::test]
async fn t1_and_t3_carriers_satisfy_identical_client_contract_matrix() {
    // T1 carrier
    {
        let app = App::new();
        let traces = Arc::new(Mutex::new(Vec::new()));
        assert!(app.set_trace_sink(Arc::new(TraceCollector(traces.clone()))));
        EquivContractService::provide(&app.root, Arc::new(EquivImpl)).unwrap();
        run_equiv_matrix(&app, &traces, "T1").await;
        app.close().await;
    }

    // T3 carrier (same EquivContract trait served via ExternServiceWorkerAdapter + serve_extern_service)
    {
        let app = App::new();
        let traces = Arc::new(Mutex::new(Vec::new()));
        assert!(app.set_trace_sink(Arc::new(TraceCollector(traces.clone()))));

        let worker_bin = PathBuf::from(env!("CARGO_BIN_EXE_carrier-equiv-worker"));
        let mut spec = WorkerSpec::new(
            worker_bin,
            std::env::temp_dir(),
            default_safe_env_allowlist(),
        );
        spec.heartbeat_interval = Duration::from_millis(200);
        spec.heartbeat_timeout = Duration::from_secs(2);
        let cfg = ProcessServiceConfig::new("equiv", 1, spec)
            .with_methods(["echo", "slow_wait", "count_stream", "panic_stream"])
            .with_eager_start(true);
        app.plugin(Arc::new(ProcessPlugin::new("equiv-t3", cfg)), Config::Null)
            .await
            .unwrap();

        run_equiv_matrix(&app, &traces, "T3").await;
        app.close().await;
    }
}
