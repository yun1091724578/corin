//! 行级 optional inject：不阻塞装载，但声明了访问意图。

use cordis_core::{plugin_fn, App, Config, Ctx, Dyn, Inject, Plugin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn reader(applies: Arc<AtomicUsize>, seen: Arc<Mutex<Vec<String>>>) -> Arc<dyn Plugin> {
    plugin_fn(
        "optional-reader",
        Inject::default(),
        move |ctx: Ctx, _cfg| {
            let applies = applies.clone();
            let seen = seen.clone();
            Box::pin(async move {
                applies.fetch_add(1, Ordering::SeqCst);
                let required = match ctx.require("optional-svc") {
                    Ok(_) => "ok".to_string(),
                    Err(err) => err.to_string(),
                };
                let has = ctx.get("optional-svc").is_some();
                seen.lock()
                    .unwrap()
                    .push(format!("require={required};get={has}"));
                Ok(())
            })
        },
    )
}

#[tokio::test]
async fn optional_inject_does_not_block_and_reports_inactive_when_missing() {
    let app = App::new();
    let applies = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let fiber = app.store.plugin_with_optional(
        &app.root,
        reader(applies.clone(), seen.clone()),
        Config::Null,
        Inject::default(),
        &["optional-svc".to_string()],
    );
    fiber.settle().await;

    assert!(!fiber.is_disposed(), "可选依赖缺席不得阻塞激活");
    assert_eq!(applies.load(Ordering::SeqCst), 1);
    let log = seen.lock().unwrap().clone();
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(
        log[0].contains("inactive context"),
        "声明过的可选依赖缺席应是 Inactive，而不是 NoInject：{log:?}"
    );
    assert!(log[0].contains("get=false"), "{log:?}");
}

#[tokio::test]
async fn optional_inject_is_readable_when_the_service_exists() {
    let app = App::new();
    let provider = plugin_fn("optional-provider", Inject::default(), |ctx: Ctx, _cfg| {
        Box::pin(async move {
            ctx.provide("optional-svc", Dyn::new(7u32))?;
            Ok(())
        })
    });
    app.plugin(provider, Config::Null).await.unwrap();

    let applies = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let fiber = app.store.plugin_with_optional(
        &app.root,
        reader(applies.clone(), seen.clone()),
        Config::Null,
        Inject::default(),
        &["optional-svc".to_string()],
    );
    fiber.settle().await;

    assert!(!fiber.is_disposed());
    let log = seen.lock().unwrap().clone();
    assert_eq!(log, vec!["require=ok;get=true".to_string()], "{log:?}");
}

#[tokio::test]
async fn optional_provider_changes_do_not_reload_the_consumer() {
    let app = App::new();
    let provider = plugin_fn("optional-provider", Inject::default(), |ctx: Ctx, _cfg| {
        Box::pin(async move {
            ctx.provide("optional-svc", Dyn::new(7u32))?;
            Ok(())
        })
    });
    let provider = app.plugin(provider, Config::Null).await.unwrap();

    let applies = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let consumer = app.store.plugin_with_optional(
        &app.root,
        reader(applies.clone(), seen.clone()),
        Config::Null,
        Inject::default(),
        &["optional-svc".to_string()],
    );
    consumer.settle().await;
    assert_eq!(applies.load(Ordering::SeqCst), 1);

    provider.dispose().await;
    tokio::task::yield_now().await;
    consumer.settle().await;

    assert!(!consumer.is_disposed(), "可选依赖消失不应自动卸载消费者");
    assert_eq!(
        applies.load(Ordering::SeqCst),
        1,
        "可选依赖变化不应触发重新 apply"
    );
}

#[tokio::test]
async fn optional_inject_respects_check_predicate_and_parent_bubbling() {
    let app = App::new();
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ready_c = ready.clone();
    let provider = plugin_fn(
        "checked-opt-provider",
        Inject::default(),
        move |ctx: Ctx, _cfg| {
            let ready_c = ready_c.clone();
            Box::pin(async move {
                ctx.provide_checked(
                    "checked-opt",
                    Dyn::new(42u32),
                    Arc::new(move |_| ready_c.load(Ordering::SeqCst)),
                )?;
                Ok(())
            })
        },
    );
    app.plugin(provider, Config::Null).await.unwrap();

    // 父 fiber 声明 optional_inject，子 fiber 不声明，验证沿父链冒泡。
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_c = seen.clone();
    let parent = plugin_fn("opt-parent", Inject::default(), move |ctx: Ctx, _cfg| {
        let seen_c = seen_c.clone();
        Box::pin(async move {
            let child = plugin_fn("opt-child", Inject::default(), move |cctx: Ctx, _cfg| {
                let seen_c = seen_c.clone();
                Box::pin(async move {
                    let before = cctx.require("checked-opt").is_ok();
                    seen_c.lock().unwrap().push(before);
                    Ok(())
                })
            });
            ctx.plugin_and_await(child, Config::Null).await?;
            Ok(())
        })
    });
    let f = app.store.plugin_with_optional(
        &app.root,
        parent,
        Config::Null,
        Inject::default(),
        &["checked-opt".to_string()],
    );
    f.settle().await;
    assert_eq!(
        *seen.lock().unwrap(),
        vec![false],
        "check=false 时 optional_inject 必须拒绝解析"
    );

    ready.store(true, Ordering::SeqCst);
    assert!(
        f.ctx_opt().unwrap().require("checked-opt").is_ok(),
        "check=true 后 optional_inject 应可解析"
    );
    app.close().await;
}

#[tokio::test]
async fn optional_consumer_in_flight_call_drains_before_provider_disposer_and_notifies() {
    use cordis_core::{BoxFuture, CallContext, ExternService};

    struct SlowSvc {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        in_flight: Arc<AtomicUsize>,
    }
    impl ExternService for SlowSvc {
        fn service(&self) -> &str {
            "slow-opt"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec!["ping".to_string()]
        }
        fn trace_native_calls(&self) -> bool {
            true
        }
        fn call(
            &self,
            _ctx: CallContext,
            _m: String,
            _a: Config,
        ) -> BoxFuture<cordis_core::Result<Config>> {
            let entered = self.entered.clone();
            let release = self.release.clone();
            let in_flight = self.in_flight.clone();
            Box::pin(async move {
                in_flight.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                release.notified().await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(Config::from(true))
            })
        }
    }

    let app = App::new();
    let seen_service_events = Arc::new(AtomicUsize::new(0));
    let seen_c = seen_service_events.clone();
    let _sub = app.root.on("internal/service", move |call| {
        let seen_c = seen_c.clone();
        Box::pin(async move {
            if call
                .args
                .first()
                .and_then(|d| d.downcast::<String>())
                .is_some_and(|n| n.as_str() == "slow-opt@1")
            {
                seen_c.fetch_add(1, Ordering::SeqCst);
            }
            None
        }) as BoxFuture<cordis_core::Ret>
    });

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let in_flight = Arc::new(AtomicUsize::new(0));
    let disposer_saw_in_flight = Arc::new(AtomicUsize::new(999));

    let entered_c = entered.clone();
    let release_c = release.clone();
    let in_flight_c = in_flight.clone();
    let disposer_saw_c = disposer_saw_in_flight.clone();

    let provider = plugin_fn("slow-provider", Inject::default(), move |ctx: Ctx, _cfg| {
        let entered_c = entered_c.clone();
        let release_c = release_c.clone();
        let in_flight_c = in_flight_c.clone();
        let disposer_saw_c = disposer_saw_c.clone();
        Box::pin(async move {
            let in_flight_d = in_flight_c.clone();
            ctx.effect(move |_| {
                cordis_core::Disposable::new(move || {
                    Box::pin(async move {
                        disposer_saw_c.store(in_flight_d.load(Ordering::SeqCst), Ordering::SeqCst);
                    })
                })
            });
            ctx.provide_iface(
                "slow-opt@1",
                Arc::new(SlowSvc {
                    entered: entered_c,
                    release: release_c,
                    in_flight: in_flight_c,
                }),
            )?;
            Ok(())
        })
    });
    let prov = app.plugin(provider, Config::Null).await.unwrap();
    let consumer = app.store.plugin_with_optional(
        &app.root,
        plugin_fn("opt-caller", Inject::default(), |_, _| {
            Box::pin(async { Ok(()) })
        }),
        Config::Null,
        Inject::default(),
        &["slow-opt@1".to_string()],
    );
    consumer.settle().await;
    let cctx = consumer.ctx_opt().unwrap();

    let call_task =
        tokio::spawn(async move { cctx.call_iface("slow-opt@1", 1, "ping", Config::Null).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .expect("call should enter SlowSvc::call within 5s");

    let dispose_task = tokio::spawn(async move { prov.dispose().await });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        999,
        "在途调用尚未结束，provider disposer 不得提前运行"
    );

    release.notify_one();
    assert!(call_task.await.unwrap().is_ok());
    dispose_task.await.unwrap();
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        0,
        "provider disposer 执行时在途调用必须已排空"
    );
    tokio::task::yield_now().await;
    assert!(
        seen_service_events.load(Ordering::SeqCst) >= 1,
        "internal/service 应通知可选服务变更"
    );
    app.close().await;
}

#[tokio::test]
async fn optional_consumer_default_untraced_service_still_drains_in_flight_call() {
    use cordis_core::{BoxFuture, CallContext, ExternService};

    // Intentionally does NOT override `trace_native_calls()`, keeping default `false`.
    struct UntracedSlowSvc {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        in_flight: Arc<AtomicUsize>,
    }
    impl ExternService for UntracedSlowSvc {
        fn service(&self) -> &str {
            "slow-untraced"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec!["ping".to_string()]
        }
        fn call(
            &self,
            _ctx: CallContext,
            _m: String,
            _a: Config,
        ) -> BoxFuture<cordis_core::Result<Config>> {
            let entered = self.entered.clone();
            let release = self.release.clone();
            let in_flight = self.in_flight.clone();
            Box::pin(async move {
                in_flight.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                release.notified().await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(Config::from(true))
            })
        }
    }

    let app = App::new();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let in_flight = Arc::new(AtomicUsize::new(0));
    let disposer_saw_in_flight = Arc::new(AtomicUsize::new(999));

    let entered_c = entered.clone();
    let release_c = release.clone();
    let in_flight_c = in_flight.clone();
    let disposer_saw_c = disposer_saw_in_flight.clone();

    let provider = plugin_fn(
        "untraced-provider",
        Inject::default(),
        move |ctx: Ctx, _cfg| {
            let entered_c = entered_c.clone();
            let release_c = release_c.clone();
            let in_flight_c = in_flight_c.clone();
            let disposer_saw_c = disposer_saw_c.clone();
            Box::pin(async move {
                let in_flight_d = in_flight_c.clone();
                ctx.effect(move |_| {
                    cordis_core::Disposable::new(move || {
                        Box::pin(async move {
                            disposer_saw_c
                                .store(in_flight_d.load(Ordering::SeqCst), Ordering::SeqCst);
                        })
                    })
                });
                ctx.provide_iface(
                    "slow-untraced@1",
                    Arc::new(UntracedSlowSvc {
                        entered: entered_c,
                        release: release_c,
                        in_flight: in_flight_c,
                    }),
                )?;
                Ok(())
            })
        },
    );
    let prov = app.plugin(provider, Config::Null).await.unwrap();
    let consumer = app.store.plugin_with_optional(
        &app.root,
        plugin_fn("opt-untraced-caller", Inject::default(), |_, _| {
            Box::pin(async { Ok(()) })
        }),
        Config::Null,
        Inject::default(),
        &["slow-untraced@1".to_string()],
    );
    consumer.settle().await;
    let cctx = consumer.ctx_opt().unwrap();

    let call_task = tokio::spawn(async move {
        cctx.call_iface("slow-untraced@1", 1, "ping", Config::Null)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .expect("call should enter UntracedSlowSvc::call within 5s");

    let dispose_task = tokio::spawn(async move { prov.dispose().await });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        999,
        "即使未开启 trace_native_calls，在途调用未结束前 provider disposer 也不得提前运行"
    );

    release.notify_one();
    assert!(call_task.await.unwrap().is_ok());
    dispose_task.await.unwrap();
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        0,
        "provider disposer 执行时在途调用必须已排空"
    );
    app.close().await;
}

#[tokio::test]
async fn self_spawning_untraced_stream_provider_drains_in_flight_before_dispose() {
    use cordis_core::{BoxFuture, CallContext, ExternService, StreamSink};

    // Hand-written ExternService (default `trace_native_calls() == false`) whose `call_stream`
    // spawns its own background task and returns `Ready(Ok(()))` before closing the sink.
    struct SelfSpawningStreamSvc {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        in_flight: Arc<AtomicUsize>,
    }
    impl ExternService for SelfSpawningStreamSvc {
        fn service(&self) -> &str {
            "self-spawn-stream"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec!["watch".to_string()]
        }
        fn call(
            &self,
            _ctx: CallContext,
            _m: String,
            _a: Config,
        ) -> BoxFuture<cordis_core::Result<Config>> {
            Box::pin(async { Ok(Config::Null) })
        }
        fn call_stream(
            &self,
            _ctx: CallContext,
            _m: String,
            _a: Config,
            sink: StreamSink,
        ) -> BoxFuture<cordis_core::Result<()>> {
            let entered = self.entered.clone();
            let release = self.release.clone();
            let in_flight = self.in_flight.clone();
            in_flight.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let _ = sink.send(Config::from("chunk-1")).await;
                entered.notify_one();
                release.notified().await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                sink.close();
            });
            Box::pin(async { Ok(()) })
        }
    }

    let app = App::new();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let in_flight = Arc::new(AtomicUsize::new(0));
    let disposer_saw_in_flight = Arc::new(AtomicUsize::new(999));

    let entered_c = entered.clone();
    let release_c = release.clone();
    let in_flight_c = in_flight.clone();
    let disposer_saw_c = disposer_saw_in_flight.clone();

    let provider = plugin_fn(
        "self-spawn-stream-provider",
        Inject::default(),
        move |ctx: Ctx, _cfg| {
            let entered_c = entered_c.clone();
            let release_c = release_c.clone();
            let in_flight_c = in_flight_c.clone();
            let disposer_saw_c = disposer_saw_c.clone();
            Box::pin(async move {
                let in_flight_d = in_flight_c.clone();
                ctx.effect(move |_| {
                    cordis_core::Disposable::new(move || {
                        Box::pin(async move {
                            disposer_saw_c
                                .store(in_flight_d.load(Ordering::SeqCst), Ordering::SeqCst);
                        })
                    })
                });
                ctx.provide_iface(
                    "self-spawn-stream@1",
                    Arc::new(SelfSpawningStreamSvc {
                        entered: entered_c,
                        release: release_c,
                        in_flight: in_flight_c,
                    }),
                )?;
                Ok(())
            })
        },
    );
    let prov = app.plugin(provider, Config::Null).await.unwrap();

    let mut stream = app
        .root
        .call_iface_stream("self-spawn-stream@1", 1, "watch", Config::Null)
        .expect("open self-spawning stream");
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .expect("stream task should enter within 5s");
    assert_eq!(stream.next().await.unwrap(), Some(Config::from("chunk-1")));

    let dispose_task = tokio::spawn(async move { prov.dispose().await });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        999,
        "自派生流尚未收尾，provider disposer 不得提前运行"
    );

    release.notify_one();
    assert_eq!(stream.next().await.unwrap(), None);
    drop(stream);
    dispose_task.await.unwrap();
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        0,
        "provider disposer 执行时自派生流必须已排空"
    );
    app.close().await;
}

#[tokio::test]
async fn async_handoff_stream_provider_drains_in_flight_before_dispose() {
    use cordis_core::{BoxFuture, CallContext, ExternService, StreamSink};

    // Async `call_stream` that yields (`Poll::Pending`) during async setup before handing `sink`
    // off to a background task and returning `Ok(())` while the stream is still open.
    struct AsyncHandoffStreamSvc {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        in_flight: Arc<AtomicUsize>,
    }
    impl ExternService for AsyncHandoffStreamSvc {
        fn service(&self) -> &str {
            "async-handoff-stream"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec!["watch".to_string()]
        }
        fn call(
            &self,
            _ctx: CallContext,
            _m: String,
            _a: Config,
        ) -> BoxFuture<cordis_core::Result<Config>> {
            Box::pin(async { Ok(Config::Null) })
        }
        fn call_stream(
            &self,
            _ctx: CallContext,
            _m: String,
            _a: Config,
            sink: StreamSink,
        ) -> BoxFuture<cordis_core::Result<()>> {
            let entered = self.entered.clone();
            let release = self.release.clone();
            let in_flight = self.in_flight.clone();
            Box::pin(async move {
                // Force `Poll::Pending` before handing off the sink to a background task.
                tokio::task::yield_now().await;
                in_flight.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let _ = sink.send(Config::from("async-chunk-1")).await;
                    entered.notify_one();
                    release.notified().await;
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    sink.close();
                });
                Ok(())
            })
        }
    }

    let app = App::new();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let in_flight = Arc::new(AtomicUsize::new(0));
    let disposer_saw_in_flight = Arc::new(AtomicUsize::new(999));

    let entered_c = entered.clone();
    let release_c = release.clone();
    let in_flight_c = in_flight.clone();
    let disposer_saw_c = disposer_saw_in_flight.clone();

    let provider = plugin_fn(
        "async-handoff-stream-provider",
        Inject::default(),
        move |ctx: Ctx, _cfg| {
            let entered_c = entered_c.clone();
            let release_c = release_c.clone();
            let in_flight_c = in_flight_c.clone();
            let disposer_saw_c = disposer_saw_c.clone();
            Box::pin(async move {
                let in_flight_d = in_flight_c.clone();
                ctx.effect(move |_| {
                    cordis_core::Disposable::new(move || {
                        Box::pin(async move {
                            disposer_saw_c
                                .store(in_flight_d.load(Ordering::SeqCst), Ordering::SeqCst);
                        })
                    })
                });
                ctx.provide_iface(
                    "async-handoff-stream@1",
                    Arc::new(AsyncHandoffStreamSvc {
                        entered: entered_c,
                        release: release_c,
                        in_flight: in_flight_c,
                    }),
                )?;
                Ok(())
            })
        },
    );
    let prov = app.plugin(provider, Config::Null).await.unwrap();

    let mut stream = app
        .root
        .call_iface_stream("async-handoff-stream@1", 1, "watch", Config::Null)
        .expect("open async handoff stream");
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .expect("async handoff stream task should enter within 5s");
    assert_eq!(
        stream.next().await.unwrap(),
        Some(Config::from("async-chunk-1"))
    );

    let dispose_task = tokio::spawn(async move { prov.dispose().await });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        999,
        "Poll::Pending 后后台移交 sink 尚未收尾，provider disposer 不得提前运行"
    );

    release.notify_one();
    assert_eq!(stream.next().await.unwrap(), None);
    drop(stream);
    dispose_task.await.unwrap();
    assert_eq!(
        disposer_saw_in_flight.load(Ordering::SeqCst),
        0,
        "provider disposer 执行时异步移交的流必须已排空"
    );
    app.close().await;
}

#[tokio::test]
async fn implicit_eof_releases_handoff_in_flight_guard_while_stream_retained() {
    use cordis_core::{
        BoxFuture, CallContext, CallOptions, ExternService, Outcome, StreamSink, TraceRecord,
        TraceSink,
    };
    use std::sync::Mutex;

    struct TraceCollector(Arc<Mutex<Vec<TraceRecord>>>);
    impl TraceSink for TraceCollector {
        fn record(&self, record: TraceRecord) {
            self.0.lock().unwrap().push(record);
        }
    }

    struct ImplicitEofHandoffSvc {
        release: Arc<tokio::sync::Notify>,
        in_flight: Arc<AtomicUsize>,
    }

    impl ExternService for ImplicitEofHandoffSvc {
        fn service(&self) -> &str {
            "implicit-eof-stream"
        }
        fn version(&self) -> u32 {
            1
        }
        fn methods(&self) -> Vec<String> {
            vec!["watch".to_string()]
        }
        fn is_async_stream(&self) -> bool {
            true
        }
        fn trace_native_calls(&self) -> bool {
            true
        }
        fn call(
            &self,
            _ctx: CallContext,
            _method: String,
            _args: Config,
        ) -> BoxFuture<cordis_core::Result<Config>> {
            Box::pin(async { Ok(Config::Null) })
        }
        fn call_stream(
            &self,
            _ctx: CallContext,
            _method: String,
            _args: Config,
            sink: StreamSink,
        ) -> BoxFuture<cordis_core::Result<()>> {
            let release = self.release.clone();
            let in_flight = self.in_flight.clone();
            Box::pin(async move {
                tokio::task::yield_now().await;
                in_flight.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let _ = sink.send(Config::from("implicit-chunk-1")).await;
                    release.notified().await;
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    // Intentionally drop `sink` WITHOUT calling `sink.close()` (implicit EOF).
                    drop(sink);
                });
                Ok(())
            })
        }
    }

    let app = App::new();
    let traces = Arc::new(Mutex::new(Vec::new()));
    assert!(app.set_trace_sink(Arc::new(TraceCollector(traces.clone()))));

    let release = Arc::new(tokio::sync::Notify::new());
    let in_flight = Arc::new(AtomicUsize::new(0));
    let disposer_saw_in_flight = Arc::new(AtomicUsize::new(999));

    let release_c = release.clone();
    let in_flight_c = in_flight.clone();
    let disposer_saw_c = disposer_saw_in_flight.clone();
    let provider = plugin_fn(
        "implicit-eof-provider",
        Inject::default(),
        move |ctx: Ctx, _| {
            let release_c = release_c.clone();
            let in_flight_c = in_flight_c.clone();
            let disposer_saw_c = disposer_saw_c.clone();
            Box::pin(async move {
                let in_flight_d = in_flight_c.clone();
                ctx.effect(move |_| {
                    cordis_core::Disposable::new(move || {
                        Box::pin(async move {
                            disposer_saw_c
                                .store(in_flight_d.load(Ordering::SeqCst), Ordering::SeqCst);
                        })
                    })
                });
                ctx.provide_iface(
                    "implicit-eof-stream@1",
                    Arc::new(ImplicitEofHandoffSvc {
                        release: release_c,
                        in_flight: in_flight_c,
                    }),
                )?;
                Ok(())
            })
        },
    );
    let prov = app.plugin(provider, Config::Null).await.unwrap();

    // Also attach a CallOptions timeout to prove the timeout watcher does NOT retain a
    // `StreamSink` clone that would block implicit EOF disconnection.
    let mut stream = app
        .root
        .call_iface_stream_with(
            "implicit-eof-stream@1",
            1,
            "watch",
            Config::Null,
            CallOptions::new().with_timeout(std::time::Duration::from_secs(30)),
        )
        .expect("open implicit EOF handoff stream");

    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(3), stream.next())
            .await
            .expect("chunk-1 must arrive")
            .unwrap(),
        Some(Config::from("implicit-chunk-1"))
    );

    release.notify_one();
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(3), stream.next())
            .await
            .expect("implicit EOF must arrive without waiting for timeout")
            .unwrap(),
        None
    );

    // Keep `stream` ALIVE across provider disposal — implicit EOF must have already released
    // `in_flight_guard` and settled the trace observer as `Outcome::Ok`.
    tokio::time::timeout(std::time::Duration::from_secs(3), prov.dispose())
        .await
        .expect(
            "prov.dispose() must not hang while consumer retains AsyncStream after implicit EOF",
        );
    assert_eq!(disposer_saw_in_flight.load(Ordering::SeqCst), 0);

    {
        let recorded = traces.lock().unwrap();
        let rec = recorded
            .iter()
            .find(|r| r.name.as_ref() == "implicit-eof-stream@1.watch")
            .expect("implicit EOF must settle TraceRecord before stream drop");
        assert_eq!(rec.outcome, Outcome::Ok);
    }

    drop(stream);
    app.close().await;
}
