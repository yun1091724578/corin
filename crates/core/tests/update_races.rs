use corin_core::{App, Call, Config, Ctx, Dyn, Inject, Plugin, UpdateOutcome};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

fn json(value: &str) -> Config {
    serde_json::from_str(value).unwrap()
}

fn value_of(config: &Config) -> i64 {
    config
        .get("value")
        .and_then(|value| value.as_i64())
        .unwrap_or_default()
}

fn gated_plugin(
    current: Arc<AtomicI64>,
    applies: Arc<AtomicUsize>,
    started: Arc<Notify>,
    release: Arc<Notify>,
    veto_value: Option<i64>,
) -> Arc<dyn Plugin> {
    Arc::new(corin_core::FnPlugin {
        name: "update-race",
        key: corin_core::unique_key("update-race"),
        inject: Inject::default(),
        validator: None,
        f: Arc::new(move |ctx: Ctx, config: Config| {
            let current = current.clone();
            let applies = applies.clone();
            let started = started.clone();
            let release = release.clone();
            Box::pin(async move {
                applies.fetch_add(1, Ordering::SeqCst);
                current.store(value_of(&config), Ordering::SeqCst);

                let hook_current = current.clone();
                let hook_started = started.clone();
                let hook_release = release.clone();
                ctx.on("internal/update", move |call: Call| {
                    let current = hook_current.clone();
                    let started = hook_started.clone();
                    let release = hook_release.clone();
                    Box::pin(async move {
                        let config = call.args[1]
                            .downcast::<Config>()
                            .expect("第二个实参是 resolved config");
                        let value = value_of(&config);
                        if value == 1 {
                            started.notify_one();
                            release.notified().await;
                        }
                        if veto_value == Some(value) {
                            return None;
                        }
                        current.store(value, Ordering::SeqCst);
                        Some(Dyn::new(true))
                    })
                });

                ctx.provide("race.value", Dyn::new(value_of(&config)))?;
                Ok(())
            })
        }),
    })
}

fn spawn_update(
    fiber: &Arc<corin_core::Fiber>,
    value: i64,
) -> tokio::task::JoinHandle<UpdateOutcome> {
    let fiber = fiber.clone();
    tokio::spawn(async move {
        fiber
            .update_with(json(&format!(r#"{{"value":{value}}}"#)), false)
            .await
            .expect("update 不应返回 Err")
    })
}

#[tokio::test]
async fn superseded_handler_cannot_overwrite_latest_state() {
    let app = App::new();
    let current = Arc::new(AtomicI64::new(-1));
    let applies = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let fiber = app.root.plugin(
        gated_plugin(
            current.clone(),
            applies.clone(),
            started.clone(),
            release.clone(),
            None,
        ),
        json(r#"{"value":0}"#),
    );
    fiber.settle().await;
    assert_eq!(current.load(Ordering::SeqCst), 0);

    let first = spawn_update(&fiber, 1);
    started.notified().await;

    let second = fiber
        .update_with(json(r#"{"value":2}"#), false)
        .await
        .expect("second update");
    assert_eq!(second, UpdateOutcome::Restarted);

    release.notify_one();
    assert_eq!(first.await.unwrap(), UpdateOutcome::Restarted);

    fiber.when_updates_settled().await;
    assert_eq!(
        current.load(Ordering::SeqCst),
        2,
        "旧 handler 的写入必须被 replay 修正"
    );
    assert_eq!(value_of(&fiber.resolved()), 2);
    assert_eq!(value_of(&fiber.config()), 2);
}

#[tokio::test]
async fn superseded_veto_does_not_rollback_newer_config() {
    let app = App::new();
    let current = Arc::new(AtomicI64::new(-1));
    let applies = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let fiber = app.root.plugin(
        gated_plugin(
            current.clone(),
            applies.clone(),
            started.clone(),
            release.clone(),
            Some(1),
        ),
        json(r#"{"value":0}"#),
    );
    fiber.settle().await;

    let first = spawn_update(&fiber, 1);
    started.notified().await;

    let second = fiber
        .update_with(json(r#"{"value":2}"#), false)
        .await
        .expect("second update");
    assert_eq!(second, UpdateOutcome::Restarted);

    release.notify_one();
    assert_eq!(first.await.unwrap(), UpdateOutcome::Vetoed);

    fiber.when_updates_settled().await;
    assert_eq!(current.load(Ordering::SeqCst), 2, "旧否决不能覆盖新配置");
    assert_eq!(value_of(&fiber.resolved()), 2);
    assert_eq!(value_of(&fiber.config()), 2);
}

#[tokio::test]
async fn burst_of_updates_settles_on_the_last_value() {
    let app = App::new();
    let current = Arc::new(AtomicI64::new(-1));
    let applies = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let fiber = app.root.plugin(
        gated_plugin(
            current.clone(),
            applies.clone(),
            started.clone(),
            release.clone(),
            None,
        ),
        json(r#"{"value":0}"#),
    );
    fiber.settle().await;

    let mut pending = Vec::new();
    for value in 1..=5 {
        pending.push(spawn_update(&fiber, value));
    }
    started.notified().await;
    release.notify_one();

    for task in pending {
        let outcome = task.await.unwrap();
        assert!(
            matches!(
                outcome,
                UpdateOutcome::Restarted | UpdateOutcome::Superseded
            ),
            "并发 update 只允许重启或被更新版本超越：{outcome:?}"
        );
    }

    fiber.when_updates_settled().await;
    assert_eq!(current.load(Ordering::SeqCst), 5);
    assert_eq!(value_of(&fiber.resolved()), 5);
    assert_eq!(value_of(&fiber.config()), 5);
}

#[tokio::test]
async fn settled_helper_returns_without_updates() {
    let app = App::new();
    let fiber = app.root.plugin(
        gated_plugin(
            Arc::new(AtomicI64::new(-1)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            None,
        ),
        json(r#"{"value":0}"#),
    );
    fiber.settle().await;
    tokio::time::timeout(
        std::time::Duration::from_millis(100),
        fiber.when_updates_settled(),
    )
    .await
    .expect("没有 update 时不该等待");
}
