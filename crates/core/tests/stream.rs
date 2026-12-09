use corin_core::{
    plugin_fn, App, BoxFuture, Config, Ctx, ExternService, Inject, PushOutcome, Result,
    StreamObserver, StreamOutcome, StreamSink, STREAM_WINDOW,
};
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{oneshot, Notify};

#[derive(Default)]
struct Recorder {
    credits: Mutex<Vec<(u64, usize)>>,
    finished: Mutex<Vec<(String, Vec<u64>)>>,
}

impl StreamObserver for Recorder {
    fn credit_available(&self, on_credit: u64, window: usize) {
        self.credits.lock().unwrap().push((on_credit, window));
    }

    fn finished(&self, outcome: &StreamOutcome, waiting: Vec<u64>) {
        self.finished
            .lock()
            .unwrap()
            .push((format!("{outcome:?}"), waiting));
    }
}

fn recorder(sink: &StreamSink) -> Arc<Recorder> {
    let recorder = Arc::new(Recorder::default());
    sink.observe(recorder.clone());
    recorder
}

#[tokio::test]
async fn fail_wakes_a_send_blocked_on_a_full_window() {
    let (sink, mut stream) = StreamSink::new(1);
    assert_eq!(sink.send(json!(1)).await, PushOutcome::Sent);

    let sender = sink.clone();
    let blocked = tokio::spawn(async move { sender.send(json!(2)).await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    sink.fail("boom");
    let outcome = tokio::time::timeout(Duration::from_secs(1), blocked)
        .await
        .expect("fail 必须唤醒阻塞中的 send")
        .expect("send task 不应 panic");
    assert_eq!(outcome, PushOutcome::Gone, "流已收尾，块不能被接受");
    assert!(stream.next().await.is_err(), "消费者必须先读到失败原因");
}

#[tokio::test]
async fn close_wakes_every_send_blocked_on_a_full_window() {
    let (sink, mut stream) = StreamSink::new(1);
    assert_eq!(sink.send(json!(1)).await, PushOutcome::Sent);

    let first = tokio::spawn({
        let sink = sink.clone();
        async move { sink.send(json!(2)).await }
    });
    let second = tokio::spawn({
        let sink = sink.clone();
        async move { sink.send(json!(3)).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !first.is_finished() && !second.is_finished(),
        "两个发送者都应先被窗口挡住"
    );

    sink.close();
    for sender in [first, second] {
        let outcome = tokio::time::timeout(Duration::from_secs(1), sender)
            .await
            .expect("close 必须唤醒所有阻塞中的 send")
            .expect("send task 不应 panic");
        assert_eq!(outcome, PushOutcome::Gone, "流已收尾，块不能被接受");
    }

    assert_eq!(stream.next().await.unwrap(), Some(json!(1)));
    assert_eq!(stream.next().await.unwrap(), None);
}

#[tokio::test]
async fn pushes_stop_at_the_window_and_a_credit_wakes_exactly_one_waiter() {
    let (sink, mut stream) = StreamSink::new(STREAM_WINDOW);
    let recorder = recorder(&sink);

    for index in 1..=STREAM_WINDOW {
        assert_eq!(
            sink.push(json!(index)),
            PushOutcome::Sent,
            "窗口内的第 {index} 块必须被接受"
        );
    }
    assert_eq!(
        sink.push_awaiting(json!(99), 42),
        PushOutcome::Pending,
        "满窗口必须挡住推送"
    );
    assert_eq!(
        sink.push_awaiting(json!(100), 43),
        PushOutcome::Pending,
        "继续推仍然被挡（不会悄悄扩容）"
    );
    assert!(
        recorder.credits.lock().unwrap().is_empty(),
        "消费者还没取走东西，credit 不该提前到"
    );

    assert_eq!(stream.next().await.unwrap(), Some(json!(1)));
    assert_eq!(
        recorder.credits.lock().unwrap().clone(),
        vec![(42, 1)],
        "取走一块 ⇒ 恰好唤醒一个等待者，并报出可用窗口"
    );

    assert_eq!(
        sink.push(json!(5)),
        PushOutcome::Sent,
        "腾出来的位置确实可用"
    );
    assert_eq!(sink.buffered(), STREAM_WINDOW, "缓冲永远不超过窗口");
}

#[tokio::test]
async fn close_delivers_the_buffer_then_ends_cleanly() {
    let (sink, mut stream) = StreamSink::new(STREAM_WINDOW);
    let recorder = recorder(&sink);
    assert_eq!(sink.push(json!(1)), PushOutcome::Sent);
    assert_eq!(sink.push(json!(2)), PushOutcome::Sent);
    assert_eq!(sink.close(), PushOutcome::Sent);

    assert_eq!(
        stream.next().await.unwrap(),
        Some(json!(1)),
        "正常收尾不丢已经缓冲的块"
    );
    assert_eq!(stream.next().await.unwrap(), Some(json!(2)));
    assert_eq!(
        stream.next().await.unwrap(),
        None,
        "收尾之后是 Ok(None)，不是错误"
    );
    assert_eq!(sink.close(), PushOutcome::Gone, "重复收尾是幂等的 Gone");
    assert_eq!(sink.push(json!(3)), PushOutcome::Gone, "收尾之后不许再推");
    assert_eq!(recorder.finished.lock().unwrap().len(), 1, "收尾恰好一次");
}

#[tokio::test]
async fn fail_ends_the_stream_with_the_error_and_drops_the_buffer() {
    let (sink, mut stream) = StreamSink::new(STREAM_WINDOW);
    let recorder = recorder(&sink);
    sink.push(json!(1));
    sink.push(json!(2));
    assert_eq!(sink.fail("boom"), PushOutcome::Sent);

    let err = stream.next().await.expect_err("失败必须以错误结束");
    assert!(err.to_string().contains("boom"), "{err}");
    assert_eq!(
        recorder.finished.lock().unwrap().len(),
        1,
        "失败也恰好收尾一次"
    );
}

#[tokio::test]
async fn a_sink_that_is_dropped_ends_the_stream_cleanly() {
    let (sink, mut stream) = StreamSink::new(STREAM_WINDOW);
    sink.push(json!(1));
    drop(sink);
    assert_eq!(stream.next().await.unwrap(), Some(json!(1)));
    assert_eq!(
        stream.next().await.unwrap(),
        None,
        "提供者丢了手柄 ⇒ 流正常结束（不是错误）"
    );
}

#[tokio::test]
async fn dropping_the_consumer_marks_the_stream_gone_and_hands_waiting_ids_to_the_observer() {
    let (sink, stream) = StreamSink::new(STREAM_WINDOW);
    let recorder = recorder(&sink);
    for index in 1..=STREAM_WINDOW {
        sink.push(json!(index));
    }
    assert_eq!(sink.push_awaiting(json!(9), 7), PushOutcome::Pending);

    drop(stream);

    assert_eq!(
        sink.push(json!(10)),
        PushOutcome::Gone,
        "消费者走了 ⇒ 推送立刻拿到 Gone"
    );
    let finished = recorder.finished.lock().unwrap().clone();
    assert_eq!(finished.len(), 1, "离场也恰好收尾一次");
    assert!(finished[0].0.contains("Abandoned"), "{finished:?}");
    assert_eq!(
        finished[0].1,
        vec![7],
        "等待中的 credit 回调必须交给宿主去驳回"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn fail_wins_over_buffered_data_when_both_are_ready() {
    for round in 0..200 {
        let (sink, mut stream) = StreamSink::new(STREAM_WINDOW);
        let next = tokio::spawn(async move { stream.next().await });
        tokio::time::sleep(Duration::from_millis(1)).await;

        sink.push(json!(1));
        sink.fail("boom");

        let outcome = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .expect("消费者必须被唤醒")
            .expect("next 不得 panic");
        assert!(
            outcome.is_err(),
            "第 {round} 轮：流已经失败，next 却交付了数据：{outcome:?}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn close_prevents_a_pending_send_from_committing_after_eof() {
    for round in 0..200 {
        let (sink, mut stream) = StreamSink::new(1);
        assert_eq!(sink.push(json!(1)), PushOutcome::Sent);

        let sender = tokio::spawn({
            let sink = sink.clone();
            async move { sink.send(json!(2)).await }
        });
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(
            !sender.is_finished(),
            "第 {round} 轮：窗口满时 send 必须先挂起"
        );

        assert_eq!(stream.next().await.unwrap(), Some(json!(1)));
        sink.close();

        let outcome = tokio::time::timeout(Duration::from_secs(1), sender)
            .await
            .expect("send 必须被收尾唤醒")
            .expect("send 不得 panic");
        assert_eq!(
            outcome,
            PushOutcome::Gone,
            "第 {round} 轮：close 之后挂起的 send 仍提交了数据"
        );
        assert_eq!(
            stream.next().await.unwrap(),
            None,
            "第 {round} 轮：消费者已经读到 EOF，不得再出现数据"
        );
    }
}

#[tokio::test]
async fn send_waits_for_room_instead_of_failing() {
    let (sink, mut stream) = StreamSink::new(2);
    assert_eq!(sink.send(json!(1)).await, PushOutcome::Sent);
    assert_eq!(sink.send(json!(2)).await, PushOutcome::Sent);

    let pushing = tokio::spawn({
        let sink = sink.clone();
        async move { sink.send(json!(3)).await }
    });
    tokio::task::yield_now().await;
    assert!(!pushing.is_finished(), "窗口满时 send 必须等，而不是失败");

    assert_eq!(stream.next().await.unwrap(), Some(json!(1)));
    assert_eq!(
        pushing.await.unwrap(),
        PushOutcome::Sent,
        "腾出位置之后 send 立刻完成"
    );
    assert_eq!(stream.next().await.unwrap(), Some(json!(2)));
    assert_eq!(stream.next().await.unwrap(), Some(json!(3)));
}

struct ValueProvider;

impl ExternService for ValueProvider {
    fn service(&self) -> &str {
        "svc"
    }

    fn version(&self) -> u32 {
        1
    }

    fn methods(&self) -> Vec<String> {
        vec!["get".to_string()]
    }

    fn call(
        &self,
        _call_ctx: corin_core::CallContext,
        method: String,
        _args: Config,
    ) -> BoxFuture<Result<Config>> {
        Box::pin(async move {
            if method != "get" {
                return Err(format!("没有方法 {method}").into());
            }
            Ok(json!({ "v": 1 }))
        })
    }
}

struct ChunkProvider;

impl ExternService for ChunkProvider {
    fn service(&self) -> &str {
        "svc"
    }

    fn version(&self) -> u32 {
        1
    }

    fn methods(&self) -> Vec<String> {
        vec!["chunks".to_string()]
    }

    fn call(
        &self,
        _call_ctx: corin_core::CallContext,
        _method: String,
        _args: Config,
    ) -> BoxFuture<Result<Config>> {
        Box::pin(async move { Err("这个服务只能按流调用".into()) })
    }

    fn call_stream(
        &self,
        _call_ctx: corin_core::CallContext,
        _method: String,
        _args: Config,
        sink: StreamSink,
    ) -> BoxFuture<Result<()>> {
        Box::pin(async move {
            for index in 1..=6 {
                if sink.send(json!(index)).await == PushOutcome::Gone {
                    return Ok(());
                }
            }
            sink.close();
            Ok(())
        })
    }
}

fn provider(name: &'static str, service: Arc<dyn ExternService>) -> Arc<dyn corin_core::Plugin> {
    plugin_fn(name, Inject::default(), move |ctx: Ctx, _config: Config| {
        let service = service.clone();
        Box::pin(async move {
            ctx.provide_iface("svc", service)?;
            Ok(())
        })
    })
}

async fn app_with(name: &'static str, service: Arc<dyn ExternService>) -> App {
    let app = App::new();
    let fiber = app.root.plugin(provider(name, service), Config::Null);
    fiber.settle().await;
    assert_eq!(fiber.state(), corin_core::FiberState::Active);
    app
}

#[tokio::test]
async fn a_plain_value_becomes_a_one_item_stream() {
    let app = app_with("value", Arc::new(ValueProvider)).await;
    let mut stream = app
        .root
        .call_iface_stream("svc", 1, "get", json!([]))
        .expect("开流");
    assert_eq!(
        stream.next().await.unwrap(),
        Some(json!({ "v": 1 })),
        "返回值就是长度 1 的流"
    );
    assert_eq!(stream.next().await.unwrap(), None);
}

#[tokio::test]
async fn a_t1_provider_can_stream_across_the_window() {
    let app = app_with("chunks", Arc::new(ChunkProvider)).await;
    let mut stream = app
        .root
        .call_iface_stream("svc", 1, "chunks", json!([]))
        .expect("开流");
    let mut seen = Vec::new();
    while let Some(chunk) = stream.next().await.unwrap() {
        seen.push(chunk);
    }
    assert_eq!(
        seen,
        (1..=6).map(|index| json!(index)).collect::<Vec<_>>(),
        "跨窗口的块必须按序到达"
    );
}

struct SlowProvider {
    started: Arc<AtomicBool>,
    side_effect: Arc<AtomicBool>,
}

impl ExternService for SlowProvider {
    fn service(&self) -> &str {
        "svc"
    }

    fn version(&self) -> u32 {
        1
    }

    fn methods(&self) -> Vec<String> {
        vec!["slow".to_string()]
    }

    fn call(
        &self,
        _call_ctx: corin_core::CallContext,
        _method: String,
        _args: Config,
    ) -> BoxFuture<Result<Config>> {
        Box::pin(async move { Err("这个服务只能按流调用".into()) })
    }

    fn call_stream(
        &self,
        _call_ctx: corin_core::CallContext,
        _method: String,
        _args: Config,
        sink: StreamSink,
    ) -> BoxFuture<Result<()>> {
        let started = self.started.clone();
        let side_effect = self.side_effect.clone();
        Box::pin(async move {
            started.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(300)).await;
            side_effect.store(true, Ordering::SeqCst);
            sink.close();
            Ok(())
        })
    }
}

async fn wait_until(flag: &AtomicBool) {
    for _ in 0..200 {
        if flag.load(Ordering::SeqCst) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("等待条件超时");
}

#[tokio::test]
async fn app_close_cancels_and_waits_for_a_native_stream_task() {
    let started = Arc::new(AtomicBool::new(false));
    let side_effect = Arc::new(AtomicBool::new(false));
    let app = app_with(
        "slow",
        Arc::new(SlowProvider {
            started: started.clone(),
            side_effect: side_effect.clone(),
        }),
    )
    .await;

    let _stream = app
        .root
        .call_iface_stream("svc", 1, "slow", json!([]))
        .expect("开流");
    wait_until(&started).await;

    tokio::time::timeout(Duration::from_secs(2), app.close())
        .await
        .expect("App::close 不得因为等待流任务而挂起");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !side_effect.load(Ordering::SeqCst),
        "App::close 返回后原生流任务仍在执行副作用"
    );
}

#[tokio::test]
async fn dropping_the_stream_cancels_its_native_provider_task() {
    let started = Arc::new(AtomicBool::new(false));
    let side_effect = Arc::new(AtomicBool::new(false));
    let app = app_with(
        "slow",
        Arc::new(SlowProvider {
            started: started.clone(),
            side_effect: side_effect.clone(),
        }),
    )
    .await;

    let stream = app
        .root
        .call_iface_stream("svc", 1, "slow", json!([]))
        .expect("开流");
    wait_until(&started).await;
    drop(stream);

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !side_effect.load(Ordering::SeqCst),
        "丢弃流之后提供者任务仍在执行副作用"
    );
    app.close().await;
}

struct CancelRaceProvider {
    gate: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    side_effect: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
    enter_first: bool,
    entered: Arc<Notify>,
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl ExternService for CancelRaceProvider {
    fn service(&self) -> &str {
        "svc"
    }

    fn version(&self) -> u32 {
        1
    }

    fn methods(&self) -> Vec<String> {
        vec!["race".to_string()]
    }

    fn call(
        &self,
        _call_ctx: corin_core::CallContext,
        _method: String,
        _args: Config,
    ) -> BoxFuture<Result<Config>> {
        Box::pin(async move { Err("这个服务只能按流调用".into()) })
    }

    fn call_stream(
        &self,
        _call_ctx: corin_core::CallContext,
        _method: String,
        _args: Config,
        sink: StreamSink,
    ) -> BoxFuture<Result<()>> {
        let (tx, rx) = oneshot::channel();
        *self.gate.lock().unwrap() = Some(tx);
        self.finished.store(false, Ordering::SeqCst);
        let side_effect = self.side_effect.clone();
        let finished = self.finished.clone();
        let enter_first = self.enter_first;
        let entered = self.entered.clone();
        Box::pin(async move {
            let _finished = DropFlag(finished);
            if enter_first {
                tokio::task::yield_now().await;
                entered.notify_one();
            }
            rx.await.ok();
            side_effect.store(true, Ordering::SeqCst);
            sink.close();
            Ok(())
        })
    }
}

async fn run_cancel_race(enter_first: bool) {
    let gate = Arc::new(Mutex::new(None));
    let side_effect = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(Notify::new());
    let app = app_with(
        "cancel-race",
        Arc::new(CancelRaceProvider {
            gate: gate.clone(),
            side_effect: side_effect.clone(),
            finished: finished.clone(),
            enter_first,
            entered: entered.clone(),
        }),
    )
    .await;

    for round in 0..1000 {
        let stream = app
            .root
            .call_iface_stream("svc", 1, "race", json!([]))
            .expect("开流");
        let tx = gate
            .lock()
            .unwrap()
            .take()
            .expect("call_stream 必须同步登记结果闸门");

        if enter_first {
            tokio::time::timeout(Duration::from_secs(1), entered.notified())
                .await
                .expect("后台任务必须先进入等待");
        }

        drop(stream);
        tx.send(()).expect("业务 future 仍持有接收端");

        for _ in 0..100 {
            if finished.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            finished.load(Ordering::SeqCst),
            "第 {round} 轮：后台任务没有完成选择"
        );
        assert!(
            !side_effect.load(Ordering::SeqCst),
            "第 {round} 轮：取消已发生，但业务 future 仍执行了副作用"
        );
    }

    app.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancel_before_task_start_wins_when_result_is_already_ready() {
    run_cancel_race(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancel_wins_when_waiting_task_sees_cancel_and_result_ready_together() {
    run_cancel_race(true).await;
}

#[tokio::test]
async fn stream_calls_enforce_the_same_contract_as_value_calls() {
    let app = app_with("value", Arc::new(ValueProvider)).await;

    let missing = app
        .root
        .call_iface_stream("nope", 1, "get", json!([]))
        .err()
        .expect("缺服务必须当场失败");
    assert!(missing.to_string().contains("nope"), "{missing}");

    let method = app
        .root
        .call_iface_stream("svc", 1, "nope", json!([]))
        .err()
        .expect("未知方法必须失败");
    assert!(method.to_string().contains("可用方法"), "{method}");

    let version = app
        .root
        .call_iface_stream("svc", 9, "get", json!([]))
        .err()
        .expect("请求版本高于提供版本必须失败");
    assert!(version.to_string().contains("版本"), "{version}");
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StructuredStreamErr {
    code: &'static str,
    message: &'static str,
}

impl std::fmt::Display for StructuredStreamErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for StructuredStreamErr {}

#[tokio::test]
async fn fail_error_preserves_concrete_error_type_and_drops_buffer() {
    let (sink, mut stream) = StreamSink::new(1);
    let recorder = recorder(&sink);
    assert_eq!(sink.send(json!(1)).await, PushOutcome::Sent);

    let sender = sink.clone();
    let blocked = tokio::spawn(async move { sender.send(json!(2)).await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let typed_err = StructuredStreamErr {
        code: "E_RATE_LIMITED",
        message: "upstream 429",
    };
    assert_eq!(sink.fail_error(typed_err.clone()), PushOutcome::Sent);
    assert_eq!(
        sink.fail_error(StructuredStreamErr {
            code: "E_SECOND",
            message: "ignored",
        }),
        PushOutcome::Gone,
        "收尾恰好一次，二次 fail_error 返回 Gone"
    );

    let blocked_outcome = tokio::time::timeout(Duration::from_secs(1), blocked)
        .await
        .expect("fail_error 必须唤醒阻塞中的 send")
        .unwrap();
    assert_eq!(blocked_outcome, PushOutcome::Gone);

    let err = stream.next().await.expect_err("必须立刻收到结构化错误");
    assert_eq!(err.to_string(), "upstream 429");
    let recovered = err
        .downcast_ref::<StructuredStreamErr>()
        .expect("首次 next() 必须能直接 downcast 到原始错误类型");
    assert_eq!(recovered, &typed_err);

    let second = stream.next().await.expect_err("再次轮询仍须返回错误");
    assert_eq!(second.to_string(), "upstream 429");
    assert_eq!(recorder.finished.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn call_iface_stream_async_failure_preserves_concrete_error_type() {
    struct AsyncFailProvider;
    impl ExternService for AsyncFailProvider {
        fn service(&self) -> &str {
            "svc"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec!["fail_async".to_string()]
        }
        fn call(
            &self,
            _call_ctx: corin_core::CallContext,
            _method: String,
            _args: Config,
        ) -> BoxFuture<Result<Config>> {
            Box::pin(async move { Err("unused".into()) })
        }
        fn call_stream(
            &self,
            _call_ctx: corin_core::CallContext,
            _method: String,
            _args: Config,
            _sink: StreamSink,
        ) -> BoxFuture<Result<()>> {
            Box::pin(async move {
                tokio::task::yield_now().await;
                Err(Box::new(StructuredStreamErr {
                    code: "E_ASYNC_FAIL",
                    message: "failed after pending",
                }) as corin_core::Error)
            })
        }
    }

    let app = app_with("async-fail", Arc::new(AsyncFailProvider)).await;
    let mut stream = app
        .root
        .call_iface_stream("svc", 1, "fail_async", json!([]))
        .expect("异步挂起流应先返回 AsyncStream");
    let err = stream
        .next()
        .await
        .expect_err("异步 call_stream 失败必须传递到流消费者");
    assert_eq!(err.to_string(), "failed after pending");
    let recovered = err
        .downcast_ref::<StructuredStreamErr>()
        .expect("异步 call_stream 失败必须保留具体错误类型");
    assert_eq!(recovered.code, "E_ASYNC_FAIL");
    app.close().await;
}

#[tokio::test]
async fn fail_after_drain_delivers_buffered_chunks_then_typed_error_and_reports_failed_outcome() {
    let (sink, mut stream) = StreamSink::new(4);
    let recorder = recorder(&sink);
    assert_eq!(sink.send(json!("a")).await, PushOutcome::Sent);
    assert_eq!(sink.send(json!("b")).await, PushOutcome::Sent);

    let typed_err = StructuredStreamErr {
        code: "E_MID_STREAM",
        message: "mid-stream reset",
    };
    assert_eq!(sink.fail_after_drain(typed_err.clone()), PushOutcome::Sent);
    assert_eq!(sink.send(json!("c")).await, PushOutcome::Gone);

    {
        let finished = recorder.finished.lock().unwrap();
        assert_eq!(finished.len(), 1);
        assert_eq!(
            finished[0].0,
            format!(
                "{:?}",
                StreamOutcome::Failed("mid-stream reset".to_string())
            )
        );
    }

    assert_eq!(stream.next().await.unwrap(), Some(json!("a")));
    assert_eq!(stream.next().await.unwrap(), Some(json!("b")));
    let err = stream
        .next()
        .await
        .expect_err("buffered chunks drained; must deliver trailing error");
    assert_eq!(err.downcast_ref::<StructuredStreamErr>(), Some(&typed_err));
    assert!(stream.next().await.is_err());
}

#[tokio::test]
async fn custom_stream_window_and_async_stream_precheck_and_t1_tracing() {
    use corin_core::{
        current_correlation_id, scope_correlation, Outcome, StreamError, StreamErrorKind,
        TraceRecord, TraceSink,
    };
    use std::sync::atomic::AtomicUsize;

    struct CustomAsyncStreamSvc {
        calls: Arc<AtomicUsize>,
        observed_window: Arc<AtomicUsize>,
        observed_cid: Arc<Mutex<Option<String>>>,
    }

    impl ExternService for CustomAsyncStreamSvc {
        fn service(&self) -> &str {
            "custom-stream@1"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec!["value".into(), "stream".into()]
        }
        fn stream_window(&self) -> usize {
            16
        }
        fn is_async_stream(&self) -> bool {
            true
        }
        fn trace_native_calls(&self) -> bool {
            true
        }
        fn call(
            &self,
            _call_ctx: corin_core::CallContext,
            _method: String,
            _args: Config,
        ) -> BoxFuture<Result<Config>> {
            let observed_cid = self.observed_cid.clone();
            Box::pin(async move {
                tokio::task::yield_now().await;
                *observed_cid.lock().unwrap() = current_correlation_id().map(|s| s.to_string());
                Ok(json!("ok-val"))
            })
        }
        fn call_stream(
            &self,
            _call_ctx: corin_core::CallContext,
            _method: String,
            _args: Config,
            sink: StreamSink,
        ) -> BoxFuture<Result<()>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.observed_window.store(sink.window(), Ordering::SeqCst);
            Box::pin(async move {
                tokio::task::yield_now().await;
                let _ = sink.send(json!(1)).await;
                sink.close();
                Ok(())
            })
        }
    }

    struct TraceCollector(Arc<Mutex<Vec<TraceRecord>>>);
    impl TraceSink for TraceCollector {
        fn record(&self, record: TraceRecord) {
            self.0.lock().unwrap().push(record);
        }
    }

    let app_no_trace = App::new();
    let observed_cid = Arc::new(Mutex::new(None));
    let svc_no_trace = Arc::new(CustomAsyncStreamSvc {
        calls: Arc::new(AtomicUsize::new(0)),
        observed_window: Arc::new(AtomicUsize::new(0)),
        observed_cid: observed_cid.clone(),
    });
    app_no_trace
        .root
        .provide_iface("custom-stream@1", svc_no_trace)
        .unwrap();
    #[allow(clippy::async_yields_async)]
    let fut = scope_correlation("cid-from-scope", async {
        app_no_trace
            .root
            .call_iface("custom-stream@1", 1, "value", json!({}))
    })
    .await;
    let res = tokio::spawn(fut).await.unwrap().unwrap();
    assert_eq!(res, json!("ok-val"));
    assert_eq!(
        observed_cid.lock().unwrap().as_deref(),
        Some("cid-from-scope")
    );
    app_no_trace.close().await;

    let app = App::new();
    let traces = Arc::new(Mutex::new(Vec::new()));
    assert!(app.set_trace_sink(Arc::new(TraceCollector(traces.clone()))));
    let calls = Arc::new(AtomicUsize::new(0));
    let observed_window = Arc::new(AtomicUsize::new(0));
    let svc = Arc::new(CustomAsyncStreamSvc {
        calls: calls.clone(),
        observed_window: observed_window.clone(),
        observed_cid: Arc::new(Mutex::new(None)),
    });
    app.root.provide_iface("custom-stream@1", svc).unwrap();

    let mut st = app
        .root
        .call_iface_stream("custom-stream@1", 1, "stream", json!({}))
        .expect("stream open");
    assert_eq!(observed_window.load(Ordering::SeqCst), 16);
    assert_eq!(st.next().await.unwrap(), Some(json!(1)));
    assert_eq!(st.next().await.unwrap(), None);
    let _ = app
        .root
        .call_iface("custom-stream@1", 1, "value", json!({}))
        .await
        .unwrap();

    tokio::task::yield_now().await;
    {
        let list = traces.lock().unwrap();
        assert!(
            list.iter()
                .any(|r| &*r.name == "custom-stream@1.stream" && r.outcome == Outcome::Ok),
            "T1 call_iface_stream must emit TraceRecord: {list:?}"
        );
        assert!(
            list.iter()
                .any(|r| &*r.name == "custom-stream@1.value" && r.outcome == Outcome::Ok),
            "T1 call_iface must emit TraceRecord: {list:?}"
        );
    }

    let calls_before = calls.load(Ordering::SeqCst);
    let caller_ctx_slot: Arc<Mutex<Option<Ctx>>> = Arc::new(Mutex::new(None));
    let slot_in = caller_ctx_slot.clone();
    let caller_fiber = app
        .plugin(
            plugin_fn(
                "disposed-caller",
                Inject::of(&["custom-stream@1"]),
                move |ctx: Ctx, _| {
                    let slot_in = slot_in.clone();
                    Box::pin(async move {
                        *slot_in.lock().unwrap() = Some(ctx);
                        Ok(())
                    })
                },
            ),
            Config::Null,
        )
        .await
        .unwrap();
    let caller_ctx = caller_ctx_slot.lock().unwrap().clone().unwrap();
    caller_fiber.dispose().await;
    assert!(caller_ctx
        .call_iface_stream("custom-stream@1", 1, "stream", json!({}))
        .is_err());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        calls_before,
        "disposed caller must never trigger call_stream side effects"
    );

    let slow_app = app_with(
        "slow-structured",
        Arc::new(SlowProvider {
            started: Arc::new(AtomicBool::new(false)),
            side_effect: Arc::new(AtomicBool::new(false)),
        }),
    )
    .await;
    let mut slow_stream = slow_app
        .root
        .call_iface_stream("svc", 1, "slow", json!([]))
        .unwrap();
    slow_app.close().await;
    let cancel_err = slow_stream
        .next()
        .await
        .expect_err("App::close must fail active stream");
    let se = cancel_err
        .downcast_ref::<StreamError>()
        .expect("kernel stream cancel must carry structured StreamError");
    assert_eq!(se.kind, StreamErrorKind::Cancelled);
    assert_eq!(se.code(), "corin.stream.cancelled");

    app.close().await;
}

#[tokio::test]
async fn c_strm_1_2_3_clean_close_trace_no_sleep_payload_no_double_box_and_panic_classification() {
    use corin_core::{ErrorPayload, Outcome, TraceRecord, TraceSink};

    struct Collector(Arc<Mutex<Vec<TraceRecord>>>);
    impl TraceSink for Collector {
        fn record(&self, record: TraceRecord) {
            self.0.lock().unwrap().push(record);
        }
    }

    struct StreamEdgeSvc;
    impl ExternService for StreamEdgeSvc {
        fn service(&self) -> &str {
            "strm-edge@1"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec![
                "clean_then_yield".into(),
                "fail_then_err".into(),
                "sync_panic".into(),
            ]
        }
        fn trace_native_calls(&self) -> bool {
            true
        }
        fn call(
            &self,
            _call_ctx: corin_core::CallContext,
            _method: String,
            _args: Config,
        ) -> BoxFuture<Result<Config>> {
            Box::pin(async { Ok(Config::Null) })
        }
        fn call_stream(
            &self,
            _call_ctx: corin_core::CallContext,
            method: String,
            _args: Config,
            sink: StreamSink,
        ) -> BoxFuture<Result<()>> {
            match method.as_str() {
                "clean_then_yield" => Box::pin(async move {
                    let _ = sink.send(json!("item-1")).await;
                    sink.close();
                    tokio::task::yield_now().await;
                    Ok(())
                }),
                "fail_then_err" => Box::pin(async move {
                    let _ = sink.send(json!("partial")).await;
                    sink.fail_after_drain_payload(
                        ErrorPayload::new("primary stream fault")
                            .with_code("primary_code")
                            .with_category("provider")
                            .with_certainty("executed"),
                    );
                    Err("secondary_ignored_err".into())
                }),
                "sync_panic" => {
                    panic!("sync prefix panic before first await");
                }
                _ => Box::pin(async { Err("unknown".into()) }),
            }
        }
    }

    let app = App::new();
    let traces = Arc::new(Mutex::new(Vec::new()));
    assert!(app.set_trace_sink(Arc::new(Collector(traces.clone()))));
    app.root
        .provide_iface("strm-edge@1", Arc::new(StreamEdgeSvc))
        .unwrap();

    {
        let mut s = app
            .root
            .call_iface_stream("strm-edge@1", 1, "clean_then_yield", json!([]))
            .unwrap();
        assert_eq!(s.next().await.unwrap(), Some(json!("item-1")));
        assert_eq!(s.next().await.unwrap(), None);
        drop(s);
    }
    {
        let list = traces.lock().unwrap();
        let rec = list.last().expect("trace recorded immediately on EOF");
        assert_eq!(rec.name.as_ref(), "strm-edge@1.clean_then_yield");
        assert_eq!(rec.outcome, Outcome::Ok);
    }

    {
        let mut s = app
            .root
            .call_iface_stream("strm-edge@1", 1, "fail_then_err", json!([]))
            .unwrap();
        assert_eq!(s.next().await.unwrap(), Some(json!("partial")));
        let err = s.next().await.unwrap_err();
        let payload = err
            .downcast_ref::<ErrorPayload>()
            .expect("fail_after_drain_payload 不得双重装箱");
        assert_eq!(payload.code, "primary_code");
        assert_eq!(payload.category, "provider");
    }
    {
        let list = traces.lock().unwrap();
        let rec = list.last().unwrap();
        assert_eq!(rec.outcome, Outcome::Err("primary_code".into()));
    }

    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = app
            .root
            .call_iface_stream("strm-edge@1", 1, "sync_panic", json!([]));
    }));
    assert!(panic_res.is_err());
    {
        let list = traces.lock().unwrap();
        let rec = list.last().unwrap();
        assert_eq!(rec.outcome, Outcome::Err("host_panic".into()));
    }

    app.close().await;
}
