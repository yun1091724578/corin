use corin_core::{App, Config, Ctx, Dyn, Inject};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

fn read_string(ctx: &Ctx, name: &str) -> String {
    match ctx.require(name) {
        Ok(value) => match value.downcast::<String>() {
            Some(text) => format!("Ok({})", *text),
            None => "Err(type mismatch)".to_string(),
        },
        Err(err) => format!("Err({err})"),
    }
}

#[tokio::test]
async fn committed_view_is_scoped_by_realm() {
    let app = App::new();
    let provider = corin_core::plugin_fn("realm-view", Inject::default(), |ctx: Ctx, _cfg| {
        Box::pin(async move {
            ctx.provide("svc", Dyn::new(String::from("default")))?;
            let isolated = ctx.isolate("svc", Some(7));
            isolated.provide("svc", Dyn::new(String::from("isolated")))?;
            Ok(())
        })
    });
    let fiber = app.plugin(provider, Config::Null).await.unwrap();
    let base = fiber.ctx();

    let get_string = |ctx: &Ctx| {
        ctx.get("svc")
            .and_then(|value| value.downcast::<String>())
            .map(|value| (*value).clone())
    };

    assert_eq!(get_string(&base).as_deref(), Some("default"));
    assert_eq!(read_string(&base, "svc"), "Ok(default)");

    let isolated = base.isolate("svc", Some(7));
    assert_eq!(get_string(&isolated).as_deref(), Some("isolated"));
    assert_eq!(read_string(&isolated, "svc"), "Ok(isolated)");

    let stranger = base.isolate("svc", Some(8));
    assert_eq!(get_string(&stranger), None, "get() 不得跨域回退");
    let error = read_string(&stranger, "svc");
    assert!(
        !error.contains("default") && !error.contains("isolated"),
        "require() 不得返回其它域的值：{error}"
    );
}

#[tokio::test]
async fn consumer_can_read_departing_service_during_its_own_teardown() {
    let app = App::new();
    let observed: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

    let provider = corin_core::plugin_fn("provider", Inject::default(), |ctx: Ctx, _cfg| {
        Box::pin(async move {
            ctx.provide("svc", Dyn::new(String::from("still-here")))?;
            Ok(())
        })
    });

    let slot = observed.clone();
    let consumer =
        corin_core::plugin_fn("consumer", Inject::of(&["svc"]), move |ctx: Ctx, _cfg| {
            let slot = slot.clone();
            Box::pin(async move {
                ctx.effect(move |ctx| {
                    corin_core::Disposable::new(move || {
                        Box::pin(async move {
                            *slot.lock().unwrap() = Some(read_string(&ctx, "svc"));
                        })
                    })
                });
                Ok(())
            })
        });

    let provider_fiber = app.root.plugin(provider, Config::Null);
    provider_fiber.settle().await;
    let consumer_fiber = app.root.plugin(consumer, Config::Null);
    consumer_fiber.settle().await;
    assert_eq!(consumer_fiber.state(), corin_core::FiberState::Active);

    provider_fiber.dispose().await;
    consumer_fiber.settle().await;
    assert_eq!(consumer_fiber.state(), corin_core::FiberState::Pending);

    let seen = observed.lock().unwrap().clone().expect("disposer 应当跑过");
    assert_eq!(
        seen, "Ok(still-here)",
        "拆除期间应当仍能读到正在离开的依赖（committed view）"
    );
}

#[tokio::test]
async fn provider_can_read_its_own_service_while_active_and_until_its_provide_effect_is_released() {
    let app = App::new();
    let read_late: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let read_early: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

    let late_slot = read_late.clone();
    let early_slot = read_early.clone();
    let provider = corin_core::plugin_fn("provider", Inject::default(), move |ctx: Ctx, _cfg| {
        let late_slot = late_slot.clone();
        let early_slot = early_slot.clone();
        Box::pin(async move {
            ctx.effect(move |ctx| {
                corin_core::Disposable::new(move || {
                    Box::pin(async move {
                        *late_slot.lock().unwrap() = Some(read_string(&ctx, "svc"));
                    })
                })
            });

            ctx.provide("svc", Dyn::new(String::from("mine")))?;

            ctx.effect(move |ctx| {
                corin_core::Disposable::new(move || {
                    Box::pin(async move {
                        *early_slot.lock().unwrap() = Some(read_string(&ctx, "svc"));
                    })
                })
            });

            Ok(())
        })
    });

    let provider_fiber = app.root.plugin(provider, Config::Null);
    provider_fiber.settle().await;
    assert_eq!(provider_fiber.state(), corin_core::FiberState::Active);

    assert_eq!(
        read_string(&provider_fiber.ctx(), "svc"),
        "Ok(mine)",
        "激活期间应当能读到自己提供的服务（reflect.ts:193）"
    );

    provider_fiber.dispose().await;

    assert_eq!(
        read_early
            .lock()
            .unwrap()
            .clone()
            .expect("early disposer 应当跑过"),
        "Ok(mine)",
        "provide 的 disposer 还没跑时，应当仍能读到自己提供的服务"
    );
    assert_eq!(
        read_late
            .lock()
            .unwrap()
            .clone()
            .expect("late disposer 应当跑过"),
        "Err(cannot get property \"svc\" without inject)",
        "provide 的 disposer 跑完后，自己提供的服务应当已从自己的视图里摘掉"
    );
}

#[tokio::test]
async fn committed_view_is_resnapshotted_on_every_activation() {
    let app = App::new();
    let generation = Arc::new(AtomicU32::new(0));
    let reads: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));

    let gen = generation.clone();
    let provider = corin_core::plugin_fn("provider", Inject::default(), move |ctx: Ctx, _cfg| {
        let value = gen.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move {
            ctx.provide("svc", Dyn::new(value))?;
            Ok(())
        })
    });

    let seen = reads.clone();
    let consumer =
        corin_core::plugin_fn("consumer", Inject::of(&["svc"]), move |ctx: Ctx, _cfg| {
            let seen = seen.clone();
            Box::pin(async move {
                let value = match ctx.require("svc") {
                    Ok(dyn_value) => match dyn_value.downcast::<u32>() {
                        Some(v) => *v,
                        None => return Err("svc is not a u32".into()),
                    },
                    Err(err) => return Err(err.to_string().into()),
                };
                seen.lock().unwrap().push(value);
                Ok(())
            })
        });

    let provider_fiber = app.root.plugin(provider, Config::Null);
    provider_fiber.settle().await;
    let consumer_fiber = app.root.plugin(consumer, Config::Null);
    consumer_fiber.settle().await;
    assert_eq!(*reads.lock().unwrap(), vec![1]);

    provider_fiber.restart().await.unwrap();
    consumer_fiber.settle().await;
    assert_eq!(
        *reads.lock().unwrap(),
        vec![1, 2],
        "提供者重启后，消费方应当重新激活并读到新值"
    );
}
