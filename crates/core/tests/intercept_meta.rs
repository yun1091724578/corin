use corin_core::{
    App, CallContext, Config, Ctx, ExternService, FiberState, Inject, Plugin, ResolvedConfig,
    Result,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Echo;

impl ExternService for Echo {
    fn service(&self) -> &str {
        "svc"
    }

    fn version(&self) -> u32 {
        1
    }

    fn methods(&self) -> Vec<String> {
        vec!["hello".into()]
    }

    fn call(
        &self,
        call_ctx: CallContext,
        _method: String,
        _args: Config,
    ) -> corin_core::BoxFuture<Result<Config>> {
        let caller_meta = call_ctx.into_caller_meta();
        Box::pin(async move { Ok(json!({ "meta": caller_meta })) })
    }
}

struct Recorder(&'static Mutex<Vec<Config>>);

impl ExternService for Recorder {
    fn service(&self) -> &str {
        "svc"
    }

    fn version(&self) -> u32 {
        1
    }

    fn methods(&self) -> Vec<String> {
        vec!["hello".into()]
    }

    fn call(
        &self,
        call_ctx: CallContext,
        _method: String,
        _args: Config,
    ) -> corin_core::BoxFuture<Result<Config>> {
        self.0
            .lock()
            .unwrap()
            .push(call_ctx.into_caller_meta().unwrap_or(Config::Null));
        Box::pin(async move { Ok(Config::Null) })
    }
}

fn provider(name: &'static str, service: Arc<dyn ExternService>) -> Arc<dyn Plugin> {
    corin_core::plugin_fn(name, Inject::default(), move |ctx: Ctx, _config: Config| {
        let service = service.clone();
        Box::pin(async move {
            ctx.provide_iface("svc", service)?;
            Ok(())
        })
    })
}

fn consumer(
    name: &'static str,
    slot: &'static Mutex<Option<Ctx>>,
    inject: Inject,
) -> Arc<dyn Plugin> {
    corin_core::plugin_fn(name, inject, move |ctx: Ctx, _config: Config| {
        Box::pin(async move {
            *slot.lock().unwrap() = Some(ctx);
            Ok(())
        })
    })
}

fn captured(slot: &Mutex<Option<Ctx>>) -> Ctx {
    slot.lock().unwrap().clone().expect("消费者应已装载")
}

async fn meta_at(ctx: &Ctx) -> Config {
    let answer = ctx
        .call_iface("svc", 1, "hello", json!({}))
        .await
        .expect("接口调用应成功");
    answer["meta"].clone()
}

async fn until(what: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..300 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("等待超时：{what}");
}

static T1_CTX: Mutex<Option<Ctx>> = Mutex::new(None);

#[tokio::test]
async fn providers_see_the_merged_metadata_of_declaration_and_context() {
    let app = App::new();
    app.plugin(provider("t1-provider", Arc::new(Echo)), Config::Null)
        .await
        .unwrap();

    let site = app.root.intercept("svc", json!({ "b": 2 }));
    let consumer = consumer(
        "t1-consumer",
        &T1_CTX,
        Inject(vec![("svc".into(), json!({ "a": 1 }))]),
    );
    site.plugin_and_await(consumer, Config::Null).await.unwrap();

    assert_eq!(
        meta_at(&captured(&T1_CTX)).await,
        json!({ "a": 1, "b": 2 }),
        "声明（a）与上下文（b）两路都要到达提供者"
    );
}

static T2_CTX: Mutex<Option<Ctx>> = Mutex::new(None);

#[tokio::test]
async fn context_carried_metadata_overrides_the_component_declaration() {
    let app = App::new();
    app.plugin(provider("t2-provider", Arc::new(Echo)), Config::Null)
        .await
        .unwrap();

    let site = app.root.intercept("svc", json!({ "a": 2 }));
    let consumer = consumer(
        "t2-consumer",
        &T2_CTX,
        Inject(vec![("svc".into(), json!({ "a": 1, "b": 1 }))]),
    );
    site.plugin_and_await(consumer, Config::Null).await.unwrap();

    assert_eq!(
        meta_at(&captured(&T2_CTX)).await,
        json!({ "a": 2, "b": 1 }),
        "context 的 a=2 必须覆盖声明的 a=1；声明里独有的 b 保留"
    );
}

static T3_CTX: Mutex<Option<Ctx>> = Mutex::new(None);

#[tokio::test]
async fn nearest_intercept_layer_wins_over_an_ancestor() {
    let app = App::new();
    app.plugin(provider("t3-provider", Arc::new(Echo)), Config::Null)
        .await
        .unwrap();

    let ancestor = app.root.intercept("svc", json!({ "a": 1, "b": 1 }));
    let nearest = ancestor.intercept("svc", json!({ "b": 2 }));
    let consumer = consumer(
        "t3-consumer",
        &T3_CTX,
        Inject(vec![("svc".into(), json!({ "d": 0 }))]),
    );
    nearest
        .plugin_and_await(consumer, Config::Null)
        .await
        .unwrap();

    assert_eq!(
        meta_at(&captured(&T3_CTX)).await,
        json!({ "a": 1, "b": 2, "d": 0 }),
        "最近层 b=2 覆盖祖先 b=1；祖先的 a 与声明的 d 都要保留（声明垫底）"
    );
}

static T4_SEEN: Mutex<Vec<Config>> = Mutex::new(Vec::new());
static T4_CTX: Mutex<Option<Ctx>> = Mutex::new(None);
static T4_APPLIES: AtomicUsize = AtomicUsize::new(0);

#[tokio::test]
async fn changing_intercept_does_not_restart_the_fiber() {
    let app = App::new();
    let provider_fiber = app
        .plugin(
            provider("t4-provider", Arc::new(Recorder(&T4_SEEN))),
            Config::Null,
        )
        .await
        .unwrap();

    let site = app.root.intercept("svc", json!({ "a": 1 }));
    let consumer = corin_core::plugin_fn(
        "t4-consumer",
        Inject::of(&["svc"]),
        |ctx: Ctx, _config: Config| {
            Box::pin(async move {
                T4_APPLIES.fetch_add(1, Ordering::SeqCst);
                *T4_CTX.lock().unwrap() = Some(ctx);
                Ok(())
            })
        },
    );
    let consumer_fiber = site.plugin_and_await(consumer, Config::Null).await.unwrap();
    let (consumer_uid, provider_uid) = (consumer_fiber.uid(), provider_fiber.uid());

    let ctx = captured(&T4_CTX);
    ctx.call_iface("svc", 1, "hello", json!({})).await.unwrap();
    let deeper = ctx.intercept("svc", json!({ "b": 2 }));
    deeper
        .call_iface("svc", 1, "hello", json!({}))
        .await
        .unwrap();

    assert_eq!(
        *T4_SEEN.lock().unwrap(),
        vec![json!({ "a": 1 }), json!({ "a": 1, "b": 2 })],
        "同一 fiber 的两条链各看各的：说明合并发生在**调用时**，不是挂载时"
    );
    assert_eq!(
        T4_APPLIES.load(Ordering::SeqCst),
        1,
        "叠加 intercept 不该重跑 apply"
    );
    assert_eq!(
        consumer_fiber.uid(),
        consumer_uid,
        "消费者不该被重启（uid 稳定）"
    );
    assert_eq!(provider_fiber.uid(), provider_uid, "提供者不该被重启");
    assert_eq!(consumer_fiber.state(), FiberState::Active);
}

static T5_SEEN: Mutex<Option<ResolvedConfig>> = Mutex::new(None);

#[tokio::test]
async fn service_config_reaches_the_plugin_through_resolved_config() {
    let app = App::new();
    app.plugin(provider("t5-provider", Arc::new(Echo)), Config::Null)
        .await
        .unwrap();

    let site = app.root.intercept("svc", json!({ "b": 2 }));
    let consumer = corin_core::plugin_fn(
        "t5-consumer",
        Inject(vec![("svc".into(), json!({ "a": 1 }))]),
        |ctx: Ctx, _config: Config| {
            Box::pin(async move {
                *T5_SEEN.lock().unwrap() = Some(ctx.resolved_config());
                Ok(())
            })
        },
    );
    site.plugin_and_await(consumer, json!({ "level": 3 }))
        .await
        .unwrap();

    let resolved = T5_SEEN.lock().unwrap().clone().expect("插件应已装载");
    assert_eq!(
        resolved.plugin,
        json!({ "level": 3 }),
        "plugin 是插件**实际拿到**的配置"
    );
    assert_eq!(
        resolved.services.get("svc"),
        Some(&json!({ "a": 1, "b": 2 })),
        "services 里是调用点合并结果（声明 ⊕ intercept 链，右偏）"
    );
    assert!(
        !resolved.services.contains_key("other"),
        "没声明过的服务名不该凭空出现"
    );
}

static T6_FIRST: Mutex<Vec<Config>> = Mutex::new(Vec::new());
static T6_SECOND: Mutex<Vec<Config>> = Mutex::new(Vec::new());
static T6_CTX: Mutex<Option<Ctx>> = Mutex::new(None);
static T6_APPLIES: AtomicUsize = AtomicUsize::new(0);

#[tokio::test]
async fn intercept_metadata_survives_a_provider_replacement() {
    let app = App::new();
    let first = app
        .plugin(
            provider("t6-first", Arc::new(Recorder(&T6_FIRST))),
            Config::Null,
        )
        .await
        .unwrap();

    let site = app.root.intercept("svc", json!({ "b": 2 }));
    let consumer = corin_core::plugin_fn(
        "t6-consumer",
        Inject(vec![("svc".into(), json!({ "a": 1 }))]),
        |ctx: Ctx, _config: Config| {
            Box::pin(async move {
                T6_APPLIES.fetch_add(1, Ordering::SeqCst);
                *T6_CTX.lock().unwrap() = Some(ctx);
                Ok(())
            })
        },
    );
    let consumer_fiber = site.plugin_and_await(consumer, Config::Null).await.unwrap();
    let ctx = captured(&T6_CTX);
    ctx.call_iface("svc", 1, "hello", json!({})).await.unwrap();

    first.dispose().await;
    let second = app
        .plugin(
            provider("t6-second", Arc::new(Recorder(&T6_SECOND))),
            Config::Null,
        )
        .await
        .unwrap();
    assert_eq!(second.state(), FiberState::Active, "新提供者应就绪");
    until("消费者重新激活", || {
        consumer_fiber.state() == FiberState::Active
    })
    .await;

    ctx.call_iface("svc", 1, "hello", json!({})).await.unwrap();

    assert_eq!(*T6_FIRST.lock().unwrap(), vec![json!({ "a": 1, "b": 2 })]);
    assert_eq!(
        *T6_SECOND.lock().unwrap(),
        vec![json!({ "a": 1, "b": 2 })],
        "新提供者看到同一份合并元数据：它来自调用点的链，不是提供者自己的状态"
    );
    assert_eq!(
        T6_APPLIES.load(Ordering::SeqCst),
        2,
        "依赖消失 ⇒ 卸载；回来 ⇒ 重装（恰好两次 apply）"
    );
    assert_eq!(consumer_fiber.state(), FiberState::Active);
}
