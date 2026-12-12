use corin_core::{
    to_error_payload, App, BoxFuture, CallContext, CallInterceptor, CallInvocation, CallOptions,
    CancelToken, Config, ErrorPayload, ExternService, InterceptDecision, Result,
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};
use tokio::time::{sleep, Instant};
struct Gate(Arc<AtomicUsize>);
impl CallInterceptor for Gate {
    fn after_call_detail(&self, call: &CallInvocation, d: &corin_core::CallOutcomeDetail<'_>) {
        let entered = call.method.as_ref() == "slow_reply";
        assert_eq!(d.entered_provider, entered);
        assert_eq!(d.error_code, Some("host.timeout"));
        assert_eq!(d.error_category, Some("timeout"));
        assert_eq!(
            d.error_certainty,
            Some(if entered { "unknown" } else { "not_executed" })
        );
        assert_eq!(
            d.error_retry,
            Some(if entered { "unknown" } else { "safe" })
        );
        self.0.fetch_add(1, SeqCst);
    }
    fn name(&self) -> &str {
        "gate"
    }
    fn before_call(
        &self,
        call: CallInvocation,
        _: Config,
        _: CancelToken,
    ) -> BoxFuture<std::result::Result<InterceptDecision, ErrorPayload>> {
        Box::pin(async move {
            if call.method.as_ref() == "slow_gate" {
                sleep(Duration::from_millis(120)).await;
            }
            Ok(InterceptDecision::Allow)
        })
    }
}
struct Store(Arc<AtomicUsize>);
impl ExternService for Store {
    fn service(&self) -> &str {
        "demo"
    }
    fn version(&self) -> u32 {
        1
    }
    fn methods(&self) -> Vec<String> {
        vec!["slow_gate".into(), "slow_reply".into()]
    }
    fn call(&self, ctx: CallContext, method: String, _: Config) -> BoxFuture<Result<Config>> {
        let writes = self.0.clone();
        Box::pin(async move {
            writes.fetch_add(1, SeqCst);
            if method == "slow_reply" {
                sleep(Duration::from_millis(120)).await;
            }
            Ok(Config::from(ctx.deadline_ms().unwrap_or_default()))
        })
    }
}
#[tokio::test(start_paused = true)]
async fn deadlines_cover_middleware_and_settle_once_on_both_faces() {
    let app = App::new();
    let observed = Arc::new(AtomicUsize::new(0));
    app.add_call_interceptor(Arc::new(Gate(observed.clone())));
    let writes = Arc::new(AtomicUsize::new(0));
    app.root
        .provide_iface("demo@1", Arc::new(Store(writes.clone())))
        .unwrap();
    for method in ["slow_gate", "slow_reply"] {
        for stream in [false, true] {
            let opts = CallOptions::new().with_timeout(Duration::from_millis(30));
            let start = Instant::now();
            let before = writes.load(SeqCst);
            let result = if stream {
                let mut rx = app
                    .root
                    .call_iface_stream_with("demo@1", 1, method, Config::Null, opts)
                    .unwrap();
                rx.next().await.map(|v| v.unwrap_or_default())
            } else {
                app.root
                    .call_iface_with("demo@1", 1, method, Config::Null, opts)
                    .await
            };
            let err = result.unwrap_err();
            let p = to_error_payload(err.as_ref());
            let entered = method == "slow_reply";
            assert_eq!(p.code, "host.timeout");
            assert_eq!(
                p.certainty,
                if entered { "unknown" } else { "not_executed" }
            );
            assert_eq!(p.retry, if entered { "unknown" } else { "safe" });
            assert_eq!(start.elapsed(), Duration::from_millis(30));
            assert_eq!(writes.load(SeqCst) - before, usize::from(entered));
        }
    }
    app.close().await;
    assert_eq!(observed.load(SeqCst), 4);
}

#[tokio::test(start_paused = true)]
async fn child_options_cannot_renew_parent_budget() {
    let parent = CallContext::detached(None).with_deadline_ms(200);
    let child = parent.child_options().with_timeout(Duration::from_secs(5));
    tokio::time::advance(Duration::from_millis(75)).await;
    assert_eq!(child.deadline_ms(), Some(125));
    assert_eq!(parent.deadline_ms(), Some(125));
    parent.cancel().cancel();
    assert!(child.cancel().unwrap().is_cancelled());
}

#[tokio::test]
async fn cancelled_write_stays_in_drain_until_real_exit() {
    let app = App::new();
    let (entered, active) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let (returned, waited) = tokio::sync::oneshot::channel();
    let token = CancelToken::new();
    let child = token.child();
    let count = Arc::new(AtomicUsize::new(0));
    let c = count.clone();
    app.root
        .spawn_scoped(move |_| async move {
            let r = corin_core::run_tracked_blocking_io(child, move |_| {
                entered.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(5)).unwrap();
                c.fetch_add(1, SeqCst);
            })
            .await;
            let _ = returned.send(r);
        })
        .unwrap();
    active.await.unwrap();
    token.cancel();
    assert!(matches!(
        waited.await.unwrap(),
        Err(corin_core::BlockingError::CancelledInFlight(_))
    ));
    let close = app.close();
    tokio::pin!(close);
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut close)
        .await
        .is_err());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), close)
        .await
        .unwrap();
    assert_eq!(count.load(SeqCst), 1);
}

#[tokio::test]
async fn drain_timeout_reports_outstanding_generation() {
    let app = App::new();
    app.set_lifecycle_policy(corin_core::LifecyclePolicy::new(None, Some(30), None).unwrap())
        .unwrap();
    let (entered, active) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let (returned, waited) = tokio::sync::oneshot::channel();
    let cancel = CancelToken::new();
    let child = cancel.child();
    app.root
        .spawn_scoped(move |_| async move {
            let r = corin_core::run_tracked_blocking_io(child, move |_| {
                entered.send(()).unwrap();
                let _ = gate.recv_timeout(Duration::from_secs(5));
            })
            .await;
            let _ = returned.send(r);
        })
        .unwrap();
    active.await.unwrap();
    cancel.cancel();
    waited.await.unwrap().unwrap_err();
    let report = tokio::time::timeout(Duration::from_secs(2), app.close_with_report(None))
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(report.still_running);
    assert_eq!(report.status, corin_core::CloseStatus::TimedOut);
    assert!(
        report
            .errors
            .iter()
            .any(|e| e.kind == corin_core::CleanupErrorKind::Timeout
                && e.message.contains("generation")
                && e.message.contains("1 blocking")),
        "{:?}",
        report.errors
    );
}

#[test]
fn timed_calls_without_runtime_reject_before_provider_entry() {
    let app = App::new();
    let writes = Arc::new(AtomicUsize::new(0));
    app.root
        .provide_iface("demo@1", Arc::new(Store(writes.clone())))
        .unwrap();
    let opts = || CallOptions::new().with_timeout(Duration::from_secs(1));
    let mut future = app
        .root
        .call_iface_with("demo@1", 1, "slow_reply", Config::Null, opts());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(matches!(
        future.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Err(_))
    ));
    assert!(app
        .root
        .call_iface_stream_with("demo@1", 1, "slow_reply", Config::Null, opts())
        .is_err());
    assert_eq!(writes.load(SeqCst), 0);
}

#[tokio::test]
async fn apply_blocking_work_drains_on_dispose() {
    let app = App::new();
    let release = Arc::new(std::sync::Barrier::new(2));
    let gate = release.clone();
    let fiber = app
        .plugin(
            corin_core::plugin_fn("apply-io", corin_core::Inject::default(), move |_, _| {
                let gate = gate.clone();
                Box::pin(async move {
                    let child = CancelToken::new();
                    let cancel = child.clone();
                    let result = corin_core::run_tracked_blocking_io(child, move |_| {
                        cancel.cancel();
                        gate.wait();
                    })
                    .await;
                    assert!(matches!(
                        result,
                        Err(corin_core::BlockingError::CancelledInFlight(_))
                    ));
                    Ok(())
                })
            }),
            Config::Null,
        )
        .await
        .unwrap();
    let dispose = fiber.dispose();
    tokio::pin!(dispose);
    let early = tokio::time::timeout(Duration::from_millis(40), &mut dispose).await;
    release.wait();
    assert!(early.is_err());
    tokio::time::timeout(Duration::from_secs(2), dispose)
        .await
        .unwrap();
    app.close().await;
}
