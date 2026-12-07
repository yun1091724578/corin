use cordis_core::{
    plugin_fn, run_blocking_io, scope_correlation, App, BlockingError, BoxFuture, CallContext,
    CallInterceptor, CallInvocation, CallOptions, CallOutcomeDetail, CancelToken, Config, Ctx,
    ErrorPayload, ExternService, Inject, InterceptDecision, StreamSink,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct TestTimeoutSvc {
    seen_corr: Arc<Mutex<Option<String>>>,
    seen_deadline: Arc<Mutex<Option<u64>>>,
    cancelled_flag: Arc<AtomicBool>,
}

impl ExternService for TestTimeoutSvc {
    fn service(&self) -> &str {
        "timeout-svc"
    }
    fn version(&self) -> u32 {
        1
    }
    fn methods(&self) -> Vec<String> {
        vec!["slow".into(), "echo_meta".into(), "slow_stream".into()]
    }
    fn trace_native_calls(&self) -> bool {
        true
    }
    fn is_async_stream(&self) -> bool {
        true
    }
    fn call(
        &self,
        ctx: CallContext,
        method: String,
        _args: Config,
    ) -> BoxFuture<cordis_core::Result<Config>> {
        let seen_corr = self.seen_corr.clone();
        let seen_deadline = self.seen_deadline.clone();
        let cancelled_flag = self.cancelled_flag.clone();
        Box::pin(async move {
            *seen_corr.lock().unwrap() = ctx.correlation_id().map(str::to_string);
            *seen_deadline.lock().unwrap() = ctx.deadline_ms();
            match method.as_str() {
                "echo_meta" => Ok(Config::from(
                    ctx.correlation_id().unwrap_or("<none>").to_string(),
                )),
                "slow" => {
                    struct CancelDropGuard(CallContext, Arc<AtomicBool>);
                    impl Drop for CancelDropGuard {
                        fn drop(&mut self) {
                            if self.0.cancel().is_cancelled() {
                                self.1.store(true, Ordering::SeqCst);
                            }
                        }
                    }
                    let _guard = CancelDropGuard(ctx.clone(), cancelled_flag.clone());
                    tokio::select! {
                        _ = ctx.cancel().cancelled() => {
                            cancelled_flag.store(true, Ordering::SeqCst);
                            Err("cancelled".into())
                        }
                        _ = tokio::time::sleep(Duration::from_secs(5)) => Ok(Config::Bool(true)),
                    }
                }
                _ => Err("unknown".into()),
            }
        })
    }
    fn call_stream(
        &self,
        ctx: CallContext,
        _method: String,
        _args: Config,
        sink: StreamSink,
    ) -> BoxFuture<cordis_core::Result<()>> {
        let cancelled_flag = self.cancelled_flag.clone();
        Box::pin(async move {
            struct StreamCancelDropGuard(CallContext, Arc<AtomicBool>);
            impl Drop for StreamCancelDropGuard {
                fn drop(&mut self) {
                    if self.0.cancel().is_cancelled() {
                        self.1.store(true, Ordering::SeqCst);
                    }
                }
            }
            let _guard = StreamCancelDropGuard(ctx.clone(), cancelled_flag.clone());
            let _ = sink.send(Config::from(1)).await;
            ctx.cancel().cancelled().await;
            cancelled_flag.store(true, Ordering::SeqCst);
            Ok(())
        })
    }
}

#[tokio::test]
async fn call_options_timeout_correlation_and_stream_timeout() {
    let app = App::new();
    let seen_corr = Arc::new(Mutex::new(None));
    let seen_deadline = Arc::new(Mutex::new(None));
    let cancelled_flag = Arc::new(AtomicBool::new(false));
    let svc = Arc::new(TestTimeoutSvc {
        seen_corr: seen_corr.clone(),
        seen_deadline: seen_deadline.clone(),
        cancelled_flag: cancelled_flag.clone(),
    });
    let _prov = app
        .plugin(
            plugin_fn("prov", Inject::default(), move |ctx: Ctx, _| {
                let svc = svc.clone();
                Box::pin(async move {
                    ctx.provide_iface("timeout-svc@1", svc)?;
                    Ok(())
                })
            }),
            Config::Null,
        )
        .await
        .unwrap();

    // 1. Duration::ZERO -> pre-dispatch host.timeout (not_executed)
    let err0 = app
        .root
        .call_iface_with(
            "timeout-svc@1",
            1,
            "echo_meta",
            Config::Null,
            CallOptions::new().with_timeout(Duration::ZERO),
        )
        .await
        .unwrap_err();
    let p0 = err0.downcast_ref::<ErrorPayload>().unwrap();
    assert_eq!(p0.code, "host.timeout");
    assert_eq!(p0.category, "timeout");
    assert_eq!(p0.certainty, "not_executed");
    assert_eq!(p0.retry, "safe");

    // 2. CallOptions::with_correlation_id overrides Ctx::with_correlation & TLS scope_correlation
    let ctx_corr = app.root.with_correlation("ctx-corr");
    let res = scope_correlation("tls-corr", async {
        ctx_corr
            .call_iface_with(
                "timeout-svc@1",
                1,
                "echo_meta",
                Config::Null,
                CallOptions::new()
                    .with_correlation_id("opts-corr")
                    .with_deadline_ms(500),
            )
            .await
    })
    .await
    .unwrap();
    assert_eq!(res, Config::from("opts-corr"));
    assert_eq!(seen_corr.lock().unwrap().as_deref(), Some("opts-corr"));
    assert_eq!(*seen_deadline.lock().unwrap(), Some(500));

    // 3. In-flight unary timeout cancels provider & returns host.timeout (unknown)
    let err1 = app
        .root
        .call_iface_with(
            "timeout-svc@1",
            1,
            "slow",
            Config::Null,
            CallOptions::new().with_timeout(Duration::from_millis(30)),
        )
        .await
        .unwrap_err();
    let p1 = err1.downcast_ref::<ErrorPayload>().unwrap();
    assert_eq!(p1.code, "host.timeout");
    assert_eq!(p1.category, "timeout");
    assert_eq!(p1.certainty, "unknown");
    assert_eq!(p1.retry, "safe");
    for _ in 0..50 {
        if cancelled_flag.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(cancelled_flag.load(Ordering::SeqCst));

    // 4. In-flight stream timeout cancels stream provider & delivers ErrorPayload
    cancelled_flag.store(false, Ordering::SeqCst);
    let mut stream = app
        .root
        .call_iface_stream_with(
            "timeout-svc@1",
            1,
            "slow_stream",
            Config::Null,
            CallOptions::new().with_timeout(Duration::from_millis(40)),
        )
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first, Config::from(1));
    let stream_err = stream.next().await.unwrap_err();
    let sp = stream_err.downcast_ref::<ErrorPayload>().unwrap();
    assert_eq!(sp.code, "host.timeout");
    assert_eq!(sp.category, "timeout");
    for _ in 0..50 {
        if cancelled_flag.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(cancelled_flag.load(Ordering::SeqCst));

    app.close().await;
}

#[tokio::test]
async fn run_blocking_io_handles_success_and_cancellation() {
    let tok = CancelToken::new();
    let val = run_blocking_io(tok.clone(), |_| 42usize).await.unwrap();
    assert_eq!(val, 42);

    let pre = CancelToken::new();
    pre.cancel();
    assert!(matches!(
        run_blocking_io(pre, |_| 1usize).await,
        Err(BlockingError::CancelledBeforeStart(_))
    ));

    let inflight = CancelToken::new();
    let inflight_c = inflight.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        inflight_c.cancel();
    });
    let res = run_blocking_io(inflight, |c| {
        for _ in 0..40 {
            if c.is_cancelled() {
                std::thread::sleep(Duration::from_millis(50));
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        0usize
    })
    .await;
    assert!(matches!(res, Err(BlockingError::CancelledInFlight(_))));
}

#[tokio::test]
async fn add_call_interceptor_returns_disposable_and_reports_outcome_detail() {
    type DetailLog = Arc<Mutex<Vec<(Option<String>, Option<String>, bool)>>>;
    struct DetailInterceptor {
        before_hits: Arc<AtomicUsize>,
        details: DetailLog,
        deny: bool,
    }
    impl CallInterceptor for DetailInterceptor {
        fn name(&self) -> &str {
            "detail-interceptor"
        }
        fn before_call(
            &self,
            _call: CallInvocation,
            _args: Config,
            _cancel: CancelToken,
        ) -> BoxFuture<std::result::Result<InterceptDecision, ErrorPayload>> {
            self.before_hits.fetch_add(1, Ordering::SeqCst);
            let deny = self.deny;
            Box::pin(async move {
                if deny {
                    Ok(InterceptDecision::Deny(
                        ErrorPayload::new("denied")
                            .with_code("policy.deny")
                            .with_category("auth")
                            .with_certainty("not_executed")
                            .with_retry("never"),
                    ))
                } else {
                    Ok(InterceptDecision::Allow)
                }
            })
        }
        fn after_call_detail(&self, _call: &CallInvocation, detail: &CallOutcomeDetail<'_>) {
            self.details.lock().unwrap().push((
                detail.error_code.map(str::to_string),
                detail.error_category.map(str::to_string),
                detail.entered_provider,
            ));
        }
    }

    let app = App::new();
    let svc = Arc::new(TestTimeoutSvc {
        seen_corr: Arc::new(Mutex::new(None)),
        seen_deadline: Arc::new(Mutex::new(None)),
        cancelled_flag: Arc::new(AtomicBool::new(false)),
    });
    let _prov = app
        .plugin(
            plugin_fn("prov", Inject::default(), move |ctx: Ctx, _| {
                let svc = svc.clone();
                Box::pin(async move {
                    ctx.provide_iface("timeout-svc@1", svc)?;
                    Ok(())
                })
            }),
            Config::Null,
        )
        .await
        .unwrap();

    let hits = Arc::new(AtomicUsize::new(0));
    let details = Arc::new(Mutex::new(Vec::new()));
    let disp = app.add_call_interceptor(Arc::new(DetailInterceptor {
        before_hits: hits.clone(),
        details: details.clone(),
        deny: true,
    }));

    let err = app
        .root
        .call_iface("timeout-svc@1", 1, "echo_meta", Config::Null)
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<ErrorPayload>().unwrap().code,
        "policy.deny"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        details.lock().unwrap().as_slice(),
        &[(
            Some("policy.deny".to_string()),
            Some("auth".to_string()),
            false
        )]
    );

    // Dispose the interceptor -> subsequent calls bypass it completely
    disp.run().await;
    let ok = app
        .root
        .call_iface("timeout-svc@1", 1, "echo_meta", Config::Null)
        .await
        .unwrap();
    assert_eq!(ok, Config::from("<none>"));
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    app.close().await;
}
