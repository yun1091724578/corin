//! 独立外部消费者契约测试：仅使用公开路径依赖验证 T1 强类型 Client、统一治理与 MethodAllowList。

use cordis::core::{
    plugin_fn, App, CallInterceptor, CallInvocation, Config, Ctx, InterceptDecision,
    MethodUnauthorized, Outcome, TraceRecord, TraceSink,
};
use cordis::{method_allow_list_for, set_method_allow_list_for, ErrorPayload, MethodAllowList};
use std::sync::{Arc, Mutex};

#[cordis::service(name = "greeter", version = 1, envelope = "object")]
pub trait Greeter {
    async fn greet(&self, who: String) -> Result<String, ErrorPayload>;
}

struct GreeterImpl;

#[cordis::service_impl]
impl Greeter for GreeterImpl {
    async fn greet(&self, who: String) -> Result<String, ErrorPayload> {
        if who.is_empty() {
            return Err(ErrorPayload::new("empty name")
                .with_code("greeter.empty")
                .with_category("business")
                .with_certainty("reported")
                .with_retry("never"));
        }
        Ok(format!("hello, {who}"))
    }
}

struct Collector(Arc<Mutex<Vec<TraceRecord>>>);

impl TraceSink for Collector {
    fn record(&self, record: TraceRecord) {
        self.0.lock().unwrap().push(record);
    }
}

struct PassThroughInterceptor;

impl CallInterceptor for PassThroughInterceptor {
    fn name(&self) -> &str {
        "pass-through"
    }

    fn before_call(
        &self,
        _inv: CallInvocation,
        _args: Config,
        _cancel: cordis::core::CancelToken,
    ) -> cordis::core::BoxFuture<Result<InterceptDecision, ErrorPayload>> {
        Box::pin(async { Ok(InterceptDecision::Allow) })
    }
}

#[tokio::test]
async fn external_consumer_exercises_typed_client_allow_list_interceptor_and_trace() {
    let app = App::new();
    let traces = Arc::new(Mutex::new(Vec::new()));
    assert!(app.set_trace_sink(Arc::new(Collector(traces.clone()))));
    let _interceptor = app.add_call_interceptor(Arc::new(PassThroughInterceptor));

    GreeterService::provide(&app.root, Arc::new(GreeterImpl)).expect("provide greeter");

    let policy = MethodAllowList::new().allow_plugin_method("allowed-caller", "greeter@1", "greet");
    set_method_allow_list_for(&app, Some(policy.clone()));
    assert_eq!(method_allow_list_for(&app.root), Some(policy));

    let allowed = app
        .plugin(
            plugin_fn(
                "allowed-caller",
                cordis::core::Inject::of(&["greeter@1"]),
                |_ctx: Ctx, _| Box::pin(async { Ok(()) }),
            ),
            Config::Null,
        )
        .await
        .expect("mount allowed-caller");

    let client = GreeterClient::new(&allowed.ctx());
    assert_eq!(client.greet("world".into()).await.unwrap(), "hello, world");

    let biz_err = client.greet(String::new()).await.expect_err("empty name");
    let payload = biz_err
        .downcast_ref::<ErrorPayload>()
        .expect("structured ErrorPayload");
    assert_eq!(payload.code, "greeter.empty");

    let denied = app
        .plugin(
            plugin_fn(
                "blocked-caller",
                cordis::core::Inject::of(&["greeter@1"]),
                |_ctx: Ctx, _| Box::pin(async { Ok(()) }),
            ),
            Config::Null,
        )
        .await
        .expect("mount blocked-caller");
    let blocked_client = GreeterClient::new(&denied.ctx());
    let unauth = blocked_client
        .greet("world".into())
        .await
        .expect_err("must be denied");
    assert!(unauth.downcast_ref::<MethodUnauthorized>().is_some());

    {
        let recorded = traces.lock().unwrap();
        assert!(recorded.iter().any(|r| r.outcome == Outcome::Ok));
        assert!(recorded
            .iter()
            .any(|r| r.outcome == Outcome::Err("greeter.empty".into())));
    }

    app.close().await;
}
