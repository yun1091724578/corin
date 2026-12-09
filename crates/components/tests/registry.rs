use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;

use corin_components::registry;
use corin_core::{plugin_fn, App, Config, Ctx, Dyn, ExternValue, FiberState, Inject};
use serde_json::json;

fn read_model(ctx: &Ctx) -> String {
    ctx.require_as::<ExternValue>("llm@1")
        .ok()
        .and_then(|value| {
            value
                .0
                .get("model")
                .and_then(|model| model.as_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| "?".to_string())
}

fn value(model: &str) -> Dyn {
    Dyn::new(ExternValue(json!({ "model": model })))
}

static T1_APPLIES: AtomicU32 = AtomicU32::new(0);
static T1_READS: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[tokio::test]
async fn consumer_epoch_is_unchanged_when_a_named_impl_is_replaced() {
    let app = App::new();
    let registry_fiber = app.plugin(registry::plugin(), Config::Null).await.unwrap();
    assert_eq!(registry_fiber.state(), FiberState::Active);
    let handle = registry::handle(&app.root).expect("注册表必须已挂载");
    let disposer = handle.put("llm@1", value("a")).expect("槽位注册必须成功");

    let consumer = plugin_fn("agent-loop", Inject::of(&["llm@1"]), |ctx: Ctx, _cfg| {
        Box::pin(async move {
            T1_APPLIES.fetch_add(1, Ordering::SeqCst);
            let mine = ctx.downgrade();
            ctx.on("t1/read", move |_call| {
                let mine = mine.clone();
                Box::pin(async move {
                    if let Some(ctx) = mine.upgrade() {
                        T1_READS.lock().unwrap().push(read_model(&ctx));
                    }
                    None
                })
            });
            Ok(())
        })
    });
    let consumer_fiber = app.plugin(consumer, Config::Null).await.unwrap();
    assert_eq!(consumer_fiber.state(), FiberState::Active);
    let epoch = consumer_fiber.running_epoch().expect("已激活 ⇒ 有 epoch");
    assert_eq!(T1_APPLIES.load(Ordering::SeqCst), 1);

    app.root.emit("t1/read", vec![]).await;

    handle
        .replace("llm@1", value("b"))
        .expect("已注册的槽位必须能原地换值");
    consumer_fiber.settle().await;

    assert_eq!(
        consumer_fiber.running_epoch(),
        Some(epoch),
        "换适配器不得改变依赖者的 epoch（A7）"
    );
    assert_eq!(
        consumer_fiber.desired_epoch(),
        Some(epoch),
        "连期望的 epoch 都不该动"
    );
    assert_eq!(T1_APPLIES.load(Ordering::SeqCst), 1, "不得重挂消费方");

    app.root.emit("t1/read", vec![]).await;
    assert_eq!(
        T1_READS.lock().unwrap().clone(),
        vec!["a".to_string(), "b".to_string()],
        "依赖者必须在**同一个提交视图**上读到当下的值"
    );

    disposer.run().await;
}

#[tokio::test]
async fn replacing_is_a_single_synchronous_write() {
    let app = App::new();
    let registry_fiber = app.plugin(registry::plugin(), Config::Null).await.unwrap();
    let handle = registry::handle(&app.root).unwrap();
    let _disposer = handle.put("llm@1", value("a")).unwrap();
    let epoch = registry_fiber.running_epoch();
    let effects = registry_fiber.effect_count();

    handle.replace("llm@1", value("b")).unwrap();
    assert_eq!(read_model(&app.root), "b", "同步写 ⇒ 返回即可见");

    for index in 0..5 {
        handle
            .replace("llm@1", value(&format!("m{index}")))
            .expect("反复原地换值都必须成功");
    }
    registry_fiber.settle().await;
    assert_eq!(
        registry_fiber.running_epoch(),
        epoch,
        "连写 5 次不得让注册表重挂"
    );
    assert_eq!(
        registry_fiber.effect_count(),
        effects,
        "原地换值不得增加 effect（它只是一次写，不是一次注册）"
    );
    assert_eq!(read_model(&app.root), "m4", "最后一次写赢");
    assert_eq!(
        handle.names(),
        vec!["llm@1".to_string()],
        "表里也不该多出条目"
    );
    let via_handle = handle
        .get("llm@1")
        .and_then(|value| value.downcast::<ExternValue>())
        .expect("句柄必须能读到槽位");
    assert_eq!(via_handle.0["model"], json!("m4"));
}

#[tokio::test]
async fn disposer_removes_the_entry() {
    let app = App::new();
    app.plugin(registry::plugin(), Config::Null).await.unwrap();
    let handle = registry::handle(&app.root).unwrap();

    let consumer = plugin_fn("consumer", Inject::of(&["llm@1"]), |_ctx: Ctx, _cfg| {
        Box::pin(async { Ok(()) })
    });
    let consumer_fiber = app.plugin(consumer, Config::Null).await.unwrap();
    assert_eq!(
        consumer_fiber.state(),
        FiberState::Pending,
        "槽位还没注册 ⇒ 依赖未齐"
    );

    let disposer = handle.put("llm@1", value("a")).unwrap();
    consumer_fiber.settle().await;
    assert_eq!(
        consumer_fiber.state(),
        FiberState::Active,
        "槽位就位 ⇒ 消费方被拉起"
    );
    assert_eq!(handle.names(), vec!["llm@1".to_string()]);
    assert_eq!(
        handle
            .get("llm@1")
            .and_then(|value| value.downcast::<ExternValue>())
            .map(|exposed| exposed.0["model"].clone()),
        Some(json!("a"))
    );

    disposer.run().await;

    assert!(
        app.root.require("llm@1").is_err(),
        "条目必须真的从服务表里消失"
    );
    assert!(handle.get("llm@1").is_none(), "摘除之后读不到值");
    assert!(handle.names().is_empty(), "表里也不该留下名字");
    consumer_fiber.settle().await;
    assert_eq!(
        consumer_fiber.state(),
        FiberState::Pending,
        "依赖者跟着回到未激活"
    );
}

#[tokio::test]
async fn empty_registry_degrades_gracefully() {
    let app = App::new();
    let registry_fiber = app.plugin(registry::plugin(), Config::Null).await.unwrap();
    let handle = registry::handle(&app.root).expect("注册表必须已挂载");

    assert!(handle.names().is_empty());
    assert!(handle.get("nope").is_none());
    let err = handle.replace("nope", value("a")).unwrap_err().to_string();
    assert!(
        err.contains("nope") && err.contains("put"),
        "换一个没注册过的槽位要说清怎么办：{err}"
    );

    registry_fiber.dispose().await;
    assert!(handle.names().is_empty(), "卸载之后不得再报出槽位");
    assert!(handle.get("llm@1").is_none());
    let err = handle.put("llm@1", value("a")).unwrap_err().to_string();
    assert!(err.contains("注册表"), "卸载之后注册要说清原因：{err}");
}

#[tokio::test]
async fn typed_registry_face_shares_the_table_with_the_native_handle() {
    let app = App::new();
    app.plugin(registry::plugin(), Config::Null).await.unwrap();
    let handle = registry::handle(&app.root).unwrap();
    let _disposer = handle.put("llm@1", value("native")).unwrap();

    let got = app
        .root
        .call_iface("registry@1", 1, "get", json!(["llm@1"]))
        .await
        .unwrap();
    assert_eq!(got["model"], json!("native"));

    app.root
        .call_iface(
            "registry@1",
            1,
            "replace",
            json!(["llm@1", { "model": "json" }]),
        )
        .await
        .unwrap();
    assert_eq!(read_model(&app.root), "json");

    let missing = app
        .root
        .call_iface("registry@1", 1, "get", json!(["mcp@1"]))
        .await
        .unwrap();
    assert!(missing.is_null());

    let put = app
        .root
        .call_iface(
            "registry@1",
            1,
            "put",
            json!(["mcp@1", { "url": "http://x" }]),
        )
        .await
        .unwrap();
    assert!(put.is_null(), "`put` 的返回是 `null`（Rust 的 `()`）");
    assert_eq!(
        handle.names(),
        vec!["llm@1".to_string(), "mcp@1".to_string()]
    );

    let names = app
        .root
        .call_iface("registry@1", 1, "names", json!([]))
        .await
        .unwrap();
    assert_eq!(names, json!(["llm@1", "mcp@1"]));

    let err = app
        .root
        .call_iface("registry@1", 1, "nope", json!([]))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("replace") && err.contains("nope"), "{err}");
}

#[tokio::test]
async fn r3_p2_registry_handle_retired_after_restart_no_split_brain() {
    let app = App::new();
    let reg_fiber = app.root.plugin(registry::plugin(), Config::Null);
    reg_fiber.settle().await;

    let handle_v1 = registry::handle(&app.root).expect("v1 handle");
    let _d = handle_v1.put("llm@1", Dyn::new(1u32)).unwrap();
    assert_eq!(handle_v1.names(), vec!["llm@1".to_string()]);

    reg_fiber.restart().await.unwrap();
    let handle_v2 = registry::handle(&app.root).expect("v2 handle");

    assert!(
        handle_v1.names().is_empty(),
        "重启后旧 RegistryHandle 的 names() 必须优雅降级为空"
    );
    assert!(
        handle_v1.get("llm@1").is_none(),
        "重启后旧 RegistryHandle 的 get() 必须返回 None"
    );
    assert!(
        handle_v1.put("ghost", Dyn::new(9u32)).is_err(),
        "重启后旧 RegistryHandle 不得向新代注册表注入幽灵槽位"
    );

    let _d2 = handle_v2.put("llm@1", Dyn::new(2u32)).unwrap();
    assert!(
        handle_v1.replace("llm@1", Dyn::new(99u32)).is_err(),
        "重启后旧 RegistryHandle 不得覆盖新代槽位"
    );
    assert_eq!(
        handle_v2
            .get("llm@1")
            .and_then(|v| v.downcast::<u32>().map(|n| *n)),
        Some(2)
    );
    app.close().await;
}

#[tokio::test]
async fn r4_p1_concurrent_registry_put_replace_and_restart_no_cross_generation_split_brain() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let app = App::new();
    let reg_fiber = app.root.plugin(registry::plugin(), Config::Null);
    reg_fiber.settle().await;

    for round in 0..20u32 {
        let h1 = registry::handle(&app.root).expect("gen-1 handle");
        let _seed = h1.put("shared", Dyn::new(100u32 + round)).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_put = stop.clone();
        let h1_put = h1.clone();
        let t_put = std::thread::spawn(move || {
            let mut i = 0u32;
            while !stop_put.load(Ordering::Relaxed) {
                let _ = h1_put.put("raced_slot", Dyn::new(i));
                i = i.wrapping_add(1);
            }
        });

        let stop_rep = stop.clone();
        let h1_rep = h1.clone();
        let t_rep = std::thread::spawn(move || {
            while !stop_rep.load(Ordering::Relaxed) {
                let _ = h1_rep.replace("shared", Dyn::new(9999u32));
            }
        });

        reg_fiber.restart().await.unwrap();
        let h2 = registry::handle(&app.root).expect("gen-2 handle");
        let d_shared = h2
            .put("shared", Dyn::new(200u32 + round))
            .expect("Gen-2 must be able to put `shared` without collision");
        let d_raced = h2
            .put("raced_slot", Dyn::new(300u32 + round))
            .expect("Gen-2 must NEVER be bricked by a retired Gen-1 handle's raced put()");

        std::thread::sleep(std::time::Duration::from_millis(5));
        stop.store(true, Ordering::Relaxed);
        t_put.join().unwrap();
        t_rep.join().unwrap();

        assert_eq!(
            h2.get("shared")
                .and_then(|v| v.downcast::<u32>().map(|n| *n)),
            Some(200u32 + round),
            "退役 Gen-1 句柄的 replace() 不得静默覆写 Gen-2 的槽位值 (round={round})"
        );
        assert_eq!(
            h2.get("raced_slot")
                .and_then(|v| v.downcast::<u32>().map(|n| *n)),
            Some(300u32 + round)
        );
        d_shared.run().await;
        d_raced.run().await;
    }
    app.close().await;
}

#[tokio::test]
async fn r5_p1_registry_replace_drop_reentrancy_during_teardown_never_deadlocks() {
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    struct ReentrantDrop {
        handle: Arc<registry::RegistryHandle>,
        entered_drop: Arc<Barrier>,
    }

    impl Drop for ReentrantDrop {
        fn drop(&mut self) {
            self.entered_drop.wait();
            std::thread::sleep(Duration::from_millis(40));
            let _ = self.handle.get("reentrant");
            let _ = self.handle.names();
        }
    }

    let app = App::new();
    let reg_fiber = app.root.plugin(registry::plugin(), Config::Null);
    reg_fiber.settle().await;
    let handle = registry::handle(&app.root).expect("registry handle");

    let entered_drop = Arc::new(Barrier::new(2));
    let _disposer = handle.put("reentrant", Dyn::new(0u32)).unwrap();
    handle
        .replace(
            "reentrant",
            Dyn::new(ReentrantDrop {
                handle: handle.clone(),
                entered_drop: entered_drop.clone(),
            }),
        )
        .unwrap();

    let h_rep = handle.clone();
    let rep_thread = std::thread::spawn(move || h_rep.replace("reentrant", Dyn::new(42u32)));

    entered_drop.wait();

    tokio::time::timeout(Duration::from_secs(2), reg_fiber.dispose())
        .await
        .expect("replace() 旧值 Drop 重入 handle.* 与 teardown 并发时发生死锁");

    let rep_res = rep_thread.join().expect("replace thread panicked");
    assert!(rep_res.is_ok(), "replace 应正常完成: {rep_res:?}");
    app.close().await;
}
