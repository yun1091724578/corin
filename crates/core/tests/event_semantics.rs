use corin_core::{is_bailed, App, BoxFuture, Call, Ctx, Dyn, ExternValue, Filter, Mode, Ret};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn reply(value: Ret) -> impl Fn(Call) -> BoxFuture<Ret> + Send + Sync + 'static {
    move |_call: Call| {
        let value = value.clone();
        Box::pin(async move { value })
    }
}

#[test]
fn bail_values_match_corin() {
    assert!(
        !is_bailed(&None),
        "None 对应 JS 的 null/undefined，不是 bail 值"
    );

    assert!(
        !is_bailed(&Some(Dyn::new(false))),
        "false 在 JS 里不是 bail 值（events.ts:7），必须与 None 同等对待"
    );

    assert!(is_bailed(&Some(Dyn::new(true))));
    assert!(is_bailed(&Some(Dyn::new(()))));
    assert!(
        is_bailed(&Some(Dyn::new(0u32))),
        "0 是 bail 值（JS 只排除 null/false/undefined）"
    );
    assert!(is_bailed(&Some(Dyn::new(String::new()))), "空串是 bail 值");
}

#[tokio::test]
async fn a_false_result_does_not_short_circuit_bail_dispatch() {
    let app = App::new();
    let calls = Arc::new(AtomicUsize::new(0));

    let seen = calls.clone();
    let _abstain = app.root.on("perm", move |_call: Call| {
        let seen = seen.clone();
        Box::pin(async move {
            seen.fetch_add(1, Ordering::SeqCst);
            Some(Dyn::new(false))
        })
    });

    let seen = calls.clone();
    let _decide = app.root.on("perm", move |_call: Call| {
        let seen = seen.clone();
        Box::pin(async move {
            seen.fetch_add(1, Ordering::SeqCst);
            Some(Dyn::new(String::from("second")))
        })
    });

    let result = app
        .store
        .dispatch(Mode::Bail, "perm", &app.root, Vec::new(), None, None)
        .await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "第一个 handler 返回 false 不应截断派发"
    );
    assert_eq!(
        result
            .and_then(|v| v.downcast::<String>())
            .map(|s| (*s).clone()),
        Some(String::from("second")),
        "应当拿到第二个 handler 的结论，而不是那个 false"
    );
}

#[tokio::test]
async fn a_false_result_does_not_short_circuit_serial_dispatch() {
    let app = App::new();
    let _first = app.root.on("perm", reply(Some(Dyn::new(false))));
    let _second = app.root.on("perm", reply(Some(Dyn::new(42u32))));

    let result = app
        .store
        .dispatch(Mode::Serial, "perm", &app.root, Vec::new(), None, None)
        .await;

    assert_eq!(
        result.and_then(|v| v.downcast::<u32>()).map(|v| *v),
        Some(42)
    );
}

#[tokio::test]
async fn parallel_runs_handlers_concurrently_and_waits_for_all() {
    let app = App::new();
    let completed = Arc::new(AtomicUsize::new(0));

    for _ in 0..4 {
        let completed = completed.clone();
        let _hook = app.root.on("tick", move |_call: Call| {
            let completed = completed.clone();
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                completed.fetch_add(1, Ordering::SeqCst);
                None
            })
        });
    }

    let started = Instant::now();
    app.store
        .dispatch(Mode::Parallel, "tick", &app.root, Vec::new(), None, None)
        .await;
    let elapsed = started.elapsed();

    assert_eq!(
        completed.load(Ordering::SeqCst),
        4,
        "parallel 必须等所有 handler 跑完"
    );
    assert!(
        elapsed < Duration::from_millis(250),
        "parallel 必须是并发的：4 个各 100ms 的 handler 串行要 400ms，实测 {elapsed:?}"
    );
}

#[tokio::test]
async fn parallel_does_not_return_before_the_slowest_handler_finishes() {
    let app = App::new();
    let slow_done = Arc::new(AtomicUsize::new(0));

    let _fast = app.root.on("tick", reply(None));

    let done = slow_done.clone();
    let _slow = app.root.on("tick", move |_call: Call| {
        let done = done.clone();
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            done.fetch_add(1, Ordering::SeqCst);
            None
        })
    });

    app.store
        .dispatch(Mode::Parallel, "tick", &app.root, Vec::new(), None, None)
        .await;

    assert_eq!(
        slow_done.load(Ordering::SeqCst),
        1,
        "派发返回时，最慢的 handler 也应当已经跑完"
    );
}

#[test]
fn extern_false_is_not_a_bail_value() {
    assert!(
        !is_bailed(&Some(Dyn::new(ExternValue(json!(false))))),
        "跨 ABI 的 JSON false 必须与原生 false 同义（不短路）"
    );
    assert!(
        !is_bailed(&Some(Dyn::new(ExternValue(json!(null))))),
        "跨 ABI 的 JSON null 与 JS 的 null 同义（不短路）"
    );
    assert!(is_bailed(&Some(Dyn::new(ExternValue(json!(0))))));
    assert!(is_bailed(&Some(Dyn::new(ExternValue(json!(""))))));
    assert!(is_bailed(&Some(Dyn::new(ExternValue(json!(true))))));
}

#[tokio::test]
async fn abi_false_does_not_short_circuit_bail() {
    let app = App::new();
    let calls = Arc::new(AtomicUsize::new(0));

    let seen = calls.clone();
    let _abstain = app.root.on("perm-abi", move |_call: Call| {
        let seen = seen.clone();
        Box::pin(async move {
            seen.fetch_add(1, Ordering::SeqCst);
            Some(Dyn::new(ExternValue(json!(false))))
        })
    });
    let seen = calls.clone();
    let _decide = app.root.on("perm-abi", move |_call: Call| {
        let seen = seen.clone();
        Box::pin(async move {
            seen.fetch_add(1, Ordering::SeqCst);
            Some(Dyn::new(ExternValue(json!("second"))))
        })
    });

    let result = app
        .store
        .dispatch(Mode::Bail, "perm-abi", &app.root, Vec::new(), None, None)
        .await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "跨 ABI 的 false 不应截断派发"
    );
    let value = result
        .and_then(|value| value.downcast::<ExternValue>())
        .map(|value| value.0.clone());
    assert_eq!(value, Some(json!("second")), "应当拿到第二个监听器的结论");
}

#[test]
fn filter_predicate_can_query_hook_count_without_deadlock() {
    let app = App::new();
    app.root
        .on("lock-probe", |_call: Call| Box::pin(async { None }));

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let store = app.store.clone();
    let ctx = app.root.clone();
    let filter: Filter = Arc::new(|hook_ctx: &Ctx| {
        let _ = hook_ctx.hook_count("lock-probe");
        true
    });

    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async move {
            store
                .dispatch(
                    Mode::Emit,
                    "lock-probe",
                    &ctx,
                    Vec::new(),
                    None,
                    Some(&filter),
                )
                .await;
        });
        let _ = done_tx.send(());
    });

    assert!(
        done_rx.recv_timeout(Duration::from_secs(1)).is_ok(),
        "filter 调用 hook_count 时发生自死锁（Hook 表锁未释放）"
    );
    thread.join().expect("filter 线程不应 panic");
}
