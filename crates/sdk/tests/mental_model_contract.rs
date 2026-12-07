use cordis::core::{
    to_error_payload, App, BoxFuture, CallInterceptor, CallInvocation, CallOptions, CancelToken,
    Config, InterceptDecision, Outcome, TraceRecord, TraceSink,
};
use cordis::ErrorPayload;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[cordis::service(name = "greeter", version = 1, envelope = "object")]
pub trait Greeter {
    async fn greet(&self, who: String) -> Result<String, ErrorPayload>;
}

#[derive(Default)]
struct GreeterImpl {
    calls: AtomicUsize,
}

#[cordis::service_impl]
impl Greeter for GreeterImpl {
    async fn greet(&self, who: String) -> Result<String, ErrorPayload> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if who.trim().is_empty() {
            return Err(ErrorPayload::new("empty name")
                .with_code("greeter.empty_name")
                .with_category("business")
                .with_certainty("not_executed")
                .with_retry("never"));
        }
        Ok(format!("hello, {who}"))
    }
}

struct TraceCollector(Arc<Mutex<Vec<TraceRecord>>>);

impl TraceSink for TraceCollector {
    fn record(&self, record: TraceRecord) {
        self.0.lock().unwrap().push(record);
    }
}

struct RewriteInterceptor {
    seen: Arc<Mutex<Vec<(String, String)>>>,
}

impl CallInterceptor for RewriteInterceptor {
    fn name(&self) -> &str {
        "rewrite"
    }

    fn before_call(
        &self,
        call: CallInvocation,
        args: Config,
        _cancel: CancelToken,
    ) -> BoxFuture<Result<InterceptDecision, ErrorPayload>> {
        let seen = self.seen.clone();
        Box::pin(async move {
            seen.lock()
                .unwrap()
                .push((call.service.to_string(), call.method.to_string()));
            Ok(InterceptDecision::AllowWithArgs(args))
        })
    }
}

#[tokio::test]
async fn shortest_path_greeter_client_exercises_auth_interceptor_trace_cancel_and_explicit_bypass()
{
    let app = App::new();
    let traces = Arc::new(Mutex::new(Vec::new()));
    assert!(app.set_trace_sink(Arc::new(TraceCollector(traces.clone()))));

    let intercepted = Arc::new(Mutex::new(Vec::new()));
    let interceptor_disp = app.add_call_interceptor(Arc::new(RewriteInterceptor {
        seen: intercepted.clone(),
    }));

    let impl_arc = Arc::new(GreeterImpl::default());
    GreeterService::provide(&app.root, impl_arc.clone()).unwrap();

    let client = GreeterClient::new(&app.root);

    // 1. Default Client path hits interceptor + trace (no extra flags required).
    assert_eq!(client.greet("World".into()).await.unwrap(), "hello, World");
    assert_eq!(intercepted.lock().unwrap().len(), 1);
    assert_eq!(traces.lock().unwrap().last().unwrap().outcome, Outcome::Ok);

    // 2. Business error preserves structured ErrorPayload & trace code.
    let err = client.greet("   ".into()).await.unwrap_err();
    let payload = to_error_payload(err.as_ref());
    assert_eq!(payload.code, "greeter.empty_name");
    assert_eq!(payload.category, "business");
    assert_eq!(
        traces.lock().unwrap().last().unwrap().outcome,
        Outcome::Err("greeter.empty_name".into())
    );

    // 3. CallOptions::with_cancel short-circuits before provider.
    let before_calls = impl_arc.calls.load(Ordering::SeqCst);
    let cancel = CancelToken::new();
    cancel.cancel();
    let cancelled = GreeterClient::new(&app.root)
        .with_options(CallOptions::new().with_cancel(cancel))
        .greet("Never".into())
        .await
        .unwrap_err();
    assert_eq!(to_error_payload(cancelled.as_ref()).category, "cancel");
    assert_eq!(impl_arc.calls.load(Ordering::SeqCst), before_calls);

    // 4. App::set_call_auth_hook blocks Client calls before provider.
    app.set_call_auth_hook(Some(Arc::new(
        |_caller, _svc, _method| Err("denied".into()),
    )));
    let denied = client.greet("Blocked".into()).await.unwrap_err();
    assert_eq!(to_error_payload(denied.as_ref()).category, "authorization");
    app.set_call_auth_hook(None);

    // 5. Removing interceptor via Disposable stops further interception.
    interceptor_disp.run().await;
    let count_before = intercepted.lock().unwrap().len();
    assert_eq!(client.greet("After".into()).await.unwrap(), "hello, After");
    assert_eq!(intercepted.lock().unwrap().len(), count_before);

    // 6. local_direct is an explicit T1-only bypass (does not go through auth/interceptor/trace).
    let traces_before_bypass = traces.lock().unwrap().len();
    app.set_call_auth_hook(Some(Arc::new(
        |_caller, _svc, _method| Err("denied".into()),
    )));
    let direct = GreeterService::local_direct(&app.root).unwrap();
    assert_eq!(
        direct.greet("Bypass".into()).await.unwrap(),
        "hello, Bypass"
    );
    assert_eq!(traces.lock().unwrap().len(), traces_before_bypass);

    app.close().await;
}
