use corin_core::{plugin_fn, App, BoxFuture, Config, Ctx, Disposable, FiberState, Inject, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while !condition() {
        assert!(Instant::now() < deadline, "等 {what} 超时");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn native_apply_panic_fails_fiber_not_hangs() {
    let app = App::new();
    let plugin = plugin_fn("panicky", Inject::default(), |_ctx: Ctx, _cfg: Config| {
        let future: BoxFuture<Result<()>> = Box::pin(async { panic!("apply 内爆了") });
        future
    });
    let fiber = app.root.plugin(plugin, Config::Null);

    wait_until("apply panic 后收敛到 FAILED", || {
        fiber.state() == FiberState::Failed
    })
    .await;
    let error = fiber.error().expect("失败的 fiber 必须留下可读错误");
    assert!(error.contains("panic"), "{error}");
}

#[tokio::test]
async fn synchronous_apply_panic_fails_fiber_not_hangs() {
    let app = App::new();
    let plugin = plugin_fn(
        "sync-panicky",
        Inject::default(),
        |_ctx: Ctx, _cfg: Config| -> BoxFuture<Result<()>> {
            panic!("apply 在返回 future 之前爆了")
        },
    );
    let fiber = app.root.plugin(plugin, Config::Null);

    wait_until("同步 apply panic 后收敛到 FAILED", || {
        fiber.state() == FiberState::Failed
    })
    .await;
    let error = fiber.error().expect("失败的 fiber 必须留下可读错误");
    assert!(error.contains("panic"), "{error}");
}

#[tokio::test]
async fn preempted_apply_emits_then_leaves_no_tracked_residue() {
    let app = App::new();
    let emitted = Arc::new(AtomicUsize::new(0));
    let cleaned = Arc::new(AtomicUsize::new(0));

    let seen = emitted.clone();
    app.root.on("probe", move |_call| {
        seen.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { None })
    });

    let cleaned_in = cleaned.clone();
    let plugin = plugin_fn("slow", Inject::default(), move |ctx: Ctx, _cfg: Config| {
        let cleaned = cleaned_in.clone();
        Box::pin(async move {
            ctx.effect(move |_| {
                Disposable::sync(move || {
                    cleaned.fetch_add(1, Ordering::SeqCst);
                })
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            ctx.emit("probe", vec![]).await;
            Ok(())
        })
    });

    let fiber = app.root.plugin(plugin, Config::Null);
    wait_until("apply 注册 effect", || fiber.effect_count() == 1).await;

    fiber.dispose().await;

    assert_eq!(
        cleaned.load(Ordering::SeqCst),
        1,
        "被抢占的 apply 注册的 effect 仍然会被回收"
    );
    assert_eq!(fiber.effect_count(), 0, "tracked effect 不得留下残留");
    assert_eq!(
        emitted.load(Ordering::SeqCst),
        1,
        "抢占点之后的 emit 依然到达监听者——emission 不等价（P2-13）"
    );
}
