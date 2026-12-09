use corin_core::{App, Config, Ctx, Disposable, Dyn, Fiber, Inject, UpdateOutcome};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn json(value: &str) -> Config {
    serde_json::from_str(value).unwrap()
}

fn counting_plugin(
    name: &'static str,
    applies: Arc<AtomicUsize>,
    hook: Option<Arc<dyn Fn(corin_core::Call) + Send + Sync>>,
) -> Arc<dyn corin_core::Plugin> {
    let svc = format!("svc.{name}");
    Arc::new(corin_core::FnPlugin {
        name,
        key: corin_core::unique_key(name),
        inject: Inject::default(),
        validator: None,
        f: Arc::new(move |ctx: Ctx, _cfg: Config| {
            let applies = applies.clone();
            let hook = hook.clone();
            let svc = svc.clone();
            Box::pin(async move {
                applies.fetch_add(1, Ordering::SeqCst);
                if let Some(hook) = hook {
                    ctx.on("internal/update", move |call: corin_core::Call| {
                        hook(call);
                        Box::pin(async { Some(Dyn::new(true)) })
                    });
                }
                ctx.provide(&svc, Dyn::new(true))?;
                Ok(())
            })
        }),
    })
}

fn plain_plugin(name: &'static str) -> Arc<dyn corin_core::Plugin> {
    corin_core::plugin_fn(name, Inject::default(), |_ctx: Ctx, _cfg| {
        Box::pin(async { Ok(()) })
    })
}

#[tokio::test]
async fn per_fiber_update_hook_only_runs_for_its_fiber() {
    let app = App::new();
    let log = Arc::new(Mutex::new(Vec::<String>::new()));

    let make = |label: &'static str, log: Arc<Mutex<Vec<String>>>| {
        let hook: Arc<dyn Fn(corin_core::Call) + Send + Sync> = Arc::new(move |_call| {
            log.lock().unwrap().push(label.to_string());
        });
        counting_plugin(label, Arc::new(AtomicUsize::new(0)), Some(hook))
    };

    let fiber_a = app.root.plugin(make("a", log.clone()), Config::Null);
    fiber_a.settle().await;
    let fiber_b = app.root.plugin(make("b", log.clone()), Config::Null);
    fiber_b.settle().await;
    assert_eq!(fiber_a.state(), corin_core::FiberState::Active);
    assert_eq!(fiber_b.state(), corin_core::FiberState::Active);

    let outcome = fiber_a
        .update_with(json(r#"{"v":1}"#), false)
        .await
        .unwrap();
    assert_eq!(outcome, UpdateOutcome::Restarted);

    let lines = log.lock().unwrap().clone();
    assert_eq!(
        lines,
        vec!["a".to_string()],
        "只有 a 自己的钩子应当运行：{lines:?}"
    );
}

#[tokio::test]
async fn global_update_hooks_run_for_every_fiber() {
    let app = App::new();
    let seen = Arc::new(Mutex::new(Vec::<u64>::new()));

    {
        let seen = seen.clone();
        app.root.on_with(
            "internal/update",
            move |call: corin_core::Call| {
                let seen = seen.clone();
                Box::pin(async move {
                    let fiber = call.args[0]
                        .downcast::<Fiber>()
                        .expect("第一个实参是 fiber");
                    seen.lock().unwrap().push(fiber.uid());
                    call.next.call(call.args.clone()).await
                })
            },
            false,
            true,
        );
    }

    let fiber_a = app.root.plugin(plain_plugin("ga"), Config::Null);
    fiber_a.settle().await;
    let fiber_b = app.root.plugin(plain_plugin("gb"), Config::Null);
    fiber_b.settle().await;

    fiber_a
        .update_with(json(r#"{"v":1}"#), false)
        .await
        .unwrap();
    fiber_b
        .update_with(json(r#"{"v":2}"#), false)
        .await
        .unwrap();

    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![fiber_a.uid(), fiber_b.uid()],
        "全局钩子应逐个 fiber 运行：{seen:?}"
    );
}

#[tokio::test]
async fn update_args_carry_fiber_resolved_config_and_no_save() {
    let app = App::new();
    let config_runs = Arc::new(AtomicUsize::new(0));
    let recorded: Arc<Mutex<Vec<(u64, Config, bool)>>> = Arc::new(Mutex::new(Vec::new()));

    {
        let config_runs = config_runs.clone();
        app.root
            .on("internal/config", move |call: corin_core::Call| {
                let config_runs = config_runs.clone();
                Box::pin(async move {
                    config_runs.fetch_add(1, Ordering::SeqCst);
                    let raw = call.args[1].downcast::<Config>().expect("raw config");
                    let mut object = raw.as_object().cloned().unwrap_or_default();
                    object.insert("resolved_by_hook".to_string(), serde_json::json!(true));
                    Some(Dyn::new(Config::Object(object)))
                })
            });
    }

    {
        let recorded_in_hook = recorded.clone();
        let hook: Arc<dyn Fn(corin_core::Call) + Send + Sync> = Arc::new(move |call| {
            let fiber = call.args[0].downcast::<Fiber>().expect("fiber 实参");
            let resolved = call.args[1].downcast::<Config>().expect("resolved 实参");
            let resolved = (*resolved).clone();
            let no_save = call.args[2].downcast::<bool>().map(|v| *v).unwrap_or(false);
            recorded_in_hook
                .lock()
                .unwrap()
                .push((fiber.uid(), resolved, no_save));
        });
        let fiber = app.root.plugin(
            counting_plugin("args", Arc::new(AtomicUsize::new(0)), Some(hook)),
            Config::Null,
        );
        fiber.settle().await;

        let outcome = fiber.update_with(json(r#"{"v":1}"#), true).await.unwrap();
        assert_eq!(outcome, UpdateOutcome::Restarted);

        let recorded = recorded.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1, "钩子应恰好跑一次：{recorded:?}");
        assert_eq!(recorded[0].0, fiber.uid(), "第一个实参必须是本 fiber");
        assert_eq!(
            recorded[0].1["resolved_by_hook"],
            serde_json::json!(true),
            "第二个实参必须是 resolved 配置"
        );
        assert_eq!(
            recorded[0].1["v"],
            serde_json::json!(1),
            "raw 的字段必须还在"
        );
        assert!(recorded[0].2, "第三个实参必须原样带出 no_save");
        assert!(
            config_runs.load(Ordering::SeqCst) >= 1,
            "解析路径必须真的跑过"
        );
    }
}

#[tokio::test]
async fn internal_config_listener_receives_fiber() {
    let app = App::new();
    let recorded: Arc<Mutex<Vec<(u64, Config)>>> = Arc::new(Mutex::new(Vec::new()));

    {
        let recorded_in_hook = recorded.clone();
        app.root
            .on("internal/config", move |call: corin_core::Call| {
                let recorded = recorded_in_hook.clone();
                Box::pin(async move {
                    let fiber = call.args[0]
                        .downcast::<Fiber>()
                        .expect("首实参必须是 fiber");
                    let raw = call.args[1]
                        .downcast::<Config>()
                        .expect("第二实参必须是 raw config");
                    recorded.lock().unwrap().push((fiber.uid(), (*raw).clone()));
                    call.next.call(call.args.clone()).await
                })
            });
    }

    let fiber = app.root.plugin(plain_plugin("cfg"), Config::Null);
    fiber.settle().await;

    fiber.update_with(json(r#"{"v":1}"#), false).await.unwrap();

    let recorded = recorded.lock().unwrap().clone();
    assert!(!recorded.is_empty(), "internal/config 必须被派发过");
    assert!(
        recorded.iter().all(|(uid, _)| *uid == fiber.uid()),
        "首实参必须是正在解析的 fiber：{recorded:?}"
    );
    assert!(
        recorded.iter().any(|(_, raw)| raw == &json(r#"{"v":1}"#)),
        "第二实参必须是 raw（update 传进来的那份）：{recorded:?}"
    );
}

#[tokio::test]
async fn commit_receives_raw_config_waterfall_receives_resolved() {
    let app = App::new();
    let committed: Arc<Mutex<Vec<Config>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_resolved: Arc<Mutex<Vec<Config>>> = Arc::new(Mutex::new(Vec::new()));

    {
        let committed = committed.clone();
        app.store
            .clone()
            .on_commit(&app.root, move |_fiber, config, _no_save| {
                committed.lock().unwrap().push(config.clone())
            });
    }
    {
        app.root.on("internal/config", |call: corin_core::Call| {
            Box::pin(async move {
                let raw = call.args[1].downcast::<Config>().expect("raw config");
                let mut object = raw.as_object().cloned().unwrap_or_default();
                object.insert("resolved_by_hook".to_string(), serde_json::json!(true));
                Some(Dyn::new(Config::Object(object)))
            })
        });
    }

    let hook: Arc<dyn Fn(corin_core::Call) + Send + Sync> = Arc::new({
        let seen_resolved = seen_resolved.clone();
        move |call| {
            let resolved = call.args[1].downcast::<Config>().expect("resolved 实参");
            seen_resolved.lock().unwrap().push((*resolved).clone());
        }
    });
    let fiber = app.root.plugin(
        counting_plugin("raw-resolved", Arc::new(AtomicUsize::new(0)), Some(hook)),
        Config::Null,
    );
    fiber.settle().await;

    let raw = json(r#"{"v":1}"#);
    fiber.update_with(raw.clone(), false).await.unwrap();

    let committed = committed.lock().unwrap().clone();
    let resolved = seen_resolved.lock().unwrap().clone();
    assert_eq!(committed.len(), 1, "commit 应恰好一次");
    assert_eq!(committed[0], raw, "commit 载荷必须是 raw（未解析）");
    assert_eq!(resolved.len(), 1, "update 钩子应恰好一次");
    assert_eq!(
        resolved[0]["resolved_by_hook"],
        serde_json::json!(true),
        "waterfall 载荷必须是 resolved"
    );
    assert_ne!(
        committed[0], resolved[0],
        "两者必须真的不同（否则这条测试没有意义）"
    );
}

#[tokio::test]
async fn commit_fires_before_waterfall_and_survives_veto() {
    let app = App::new();
    let order = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        let order = order.clone();
        app.store
            .clone()
            .on_commit(&app.root, move |_fiber, _config, _no_save| {
                order.lock().unwrap().push("commit".to_string())
            });
    }
    let hook: Arc<dyn Fn(corin_core::Call) + Send + Sync> = Arc::new({
        let order = order.clone();
        move |_call| order.lock().unwrap().push("update".to_string())
    });

    let applies = Arc::new(AtomicUsize::new(0));
    let fiber = app.root.plugin(
        counting_plugin_vetoing("order", applies.clone(), hook),
        Config::Null,
    );
    fiber.settle().await;

    let outcome = fiber.update_with(json(r#"{"v":1}"#), false).await.unwrap();
    assert_eq!(outcome, UpdateOutcome::Vetoed, "钩子返回 None 应否决");
    assert_eq!(
        order.lock().unwrap().clone(),
        vec!["commit".to_string(), "update".to_string()],
        "commit 必须先发生，且否决不改变这一点"
    );
    assert_eq!(applies.load(Ordering::SeqCst), 1, "否决后不得重启");
}

fn counting_plugin_vetoing(
    name: &'static str,
    applies: Arc<AtomicUsize>,
    hook: Arc<dyn Fn(corin_core::Call) + Send + Sync>,
) -> Arc<dyn corin_core::Plugin> {
    let svc = format!("svc.{name}");
    Arc::new(corin_core::FnPlugin {
        name,
        key: corin_core::unique_key(name),
        inject: Inject::default(),
        validator: None,
        f: Arc::new(move |ctx: Ctx, _cfg: Config| {
            let applies = applies.clone();
            let hook = hook.clone();
            let svc = svc.clone();
            Box::pin(async move {
                applies.fetch_add(1, Ordering::SeqCst);
                ctx.on("internal/update", move |call: corin_core::Call| {
                    hook(call);
                    Box::pin(async { None })
                });
                ctx.provide(&svc, Dyn::new(true))?;
                Ok(())
            })
        }),
    })
}

#[tokio::test]
async fn fiber_config_set_before_dispatch() {
    let app = App::new();
    let observed: Arc<Mutex<Option<(Config, Config)>>> = Arc::new(Mutex::new(None));

    {
        app.root.on("internal/config", |call: corin_core::Call| {
            Box::pin(async move {
                let raw = call.args[1].downcast::<Config>().expect("raw config");
                let mut object = raw.as_object().cloned().unwrap_or_default();
                object.insert("resolved_by_hook".to_string(), serde_json::json!(true));
                Some(Dyn::new(Config::Object(object)))
            })
        });
    }
    let hook: Arc<dyn Fn(corin_core::Call) + Send + Sync> = Arc::new({
        let observed = observed.clone();
        move |call| {
            let fiber = call.args[0].downcast::<Fiber>().expect("fiber 实参");
            let resolved = call.args[1].downcast::<Config>().expect("resolved 实参");
            *observed.lock().unwrap() = Some((fiber.config(), (*resolved).clone()));
        }
    });
    let fiber = app.root.plugin(
        counting_plugin("assign", Arc::new(AtomicUsize::new(0)), Some(hook)),
        Config::Null,
    );
    fiber.settle().await;

    let new_raw = json(r#"{"v":"new"}"#);
    fiber.update_with(new_raw.clone(), false).await.unwrap();

    let (current, resolved) = observed.lock().unwrap().clone().expect("钩子应已运行");
    assert_eq!(current, new_raw, "派发时 fiber.config 必须已是新 raw 配置");
    assert_eq!(
        resolved["resolved_by_hook"],
        serde_json::json!(true),
        "resolved 是另一份值"
    );
    assert_ne!(current, resolved, "raw 与 resolved 必须可区分");
}

#[tokio::test]
async fn veto_prevents_restart_and_reports_vetoed() {
    let app = App::new();
    let applies = Arc::new(AtomicUsize::new(0));
    let hook: Arc<dyn Fn(corin_core::Call) + Send + Sync> = Arc::new(|_call| {});
    let fiber = app.root.plugin(
        counting_plugin_vetoing("veto", applies.clone(), hook),
        Config::Null,
    );
    fiber.settle().await;
    assert_eq!(fiber.state(), corin_core::FiberState::Active);

    let outcome = fiber.update_with(json(r#"{"v":1}"#), false).await.unwrap();
    assert_eq!(outcome, UpdateOutcome::Vetoed, "被否决不是错误");
    assert_eq!(fiber.state(), corin_core::FiberState::Active);
    assert_eq!(applies.load(Ordering::SeqCst), 1, "否决不重启");
    assert!(
        app.root.get_as::<bool>("svc.veto").is_some(),
        "旧实例必须仍在服务"
    );
}

#[tokio::test]
async fn veto_restores_resolved_and_volatile_reference() {
    let app = App::new();
    let seen: Arc<Mutex<Option<Arc<corin_core::VolatileRef>>>> = Arc::new(Mutex::new(None));
    let seen_in = seen.clone();
    let base = corin_core::plugin_fn("vol-veto", Inject::default(), move |ctx: Ctx, _cfg| {
        let seen = seen_in.clone();
        Box::pin(async move {
            ctx.on("internal/update", |_call| Box::pin(async { None }));
            *seen.lock().unwrap() = ctx.volatile("data");
            Ok(())
        })
    });
    let plugin = corin_core::declare_volatile(base, &["data"]);
    let fiber = app.root.plugin(plugin, json(r#"{"data":1}"#));
    fiber.settle().await;

    let old = seen
        .lock()
        .unwrap()
        .clone()
        .expect("插件应拿到 volatile 引用");
    assert_eq!(old.get(), serde_json::json!(1));

    let outcome = fiber
        .update_with(json(r#"{"data":2}"#), false)
        .await
        .unwrap();
    assert_eq!(outcome, UpdateOutcome::Vetoed);

    assert_eq!(
        fiber.resolved()["data"],
        serde_json::json!(1),
        "resolved 必须回滚"
    );
    assert_eq!(old.get(), serde_json::json!(1), "旧引用不能被候选改写");
    let current = fiber.volatile_ref("data").expect("引用仍在");
    assert!(Arc::ptr_eq(&old, &current), "否决后必须保留原来的引用身份");
}

#[tokio::test]
async fn listener_hook_can_take_over_registration() {
    let app = App::new();
    let taken = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));

    {
        let taken = taken.clone();
        app.store.clone().hook_listener(
            &app.root,
            move |_ctx: &Ctx, name: &str, _handler, _prepend, _global| {
                if name == "shadowed" {
                    taken.fetch_add(1, Ordering::SeqCst);
                    return Some(Disposable::sync(|| {}));
                }
                None
            },
        );
    }

    let calls2 = calls.clone();
    let plugin = corin_core::plugin_fn(
        "shadowed-registrar",
        Inject::default(),
        move |ctx: Ctx, _cfg| {
            let calls = calls2.clone();
            Box::pin(async move {
                ctx.on("shadowed", move |_call: corin_core::Call| {
                    let calls = calls.clone();
                    Box::pin(async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        None
                    })
                });
                Ok(())
            })
        },
    );
    let fiber = app.root.plugin(plugin, Config::Null);
    fiber.settle().await;

    app.root.emit("shadowed", vec![]).await;
    assert_eq!(taken.load(Ordering::SeqCst), 1, "钩子必须被咨询到");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "被接管的注册不得进入事件表"
    );
}

#[tokio::test]
async fn waterfall_null_is_treated_as_veto() {
    let app = App::new();
    let applies = Arc::new(AtomicUsize::new(0));

    let plugin = Arc::new(corin_core::FnPlugin {
        name: "null-veto",
        key: corin_core::unique_key("null-veto"),
        inject: Inject::default(),
        validator: None,
        f: Arc::new({
            let applies = applies.clone();
            move |ctx: Ctx, _cfg: Config| {
                let applies = applies.clone();
                Box::pin(async move {
                    applies.fetch_add(1, Ordering::SeqCst);
                    ctx.on("internal/update", |call: corin_core::Call| {
                        Box::pin(async move {
                            let _ = call.next.call(call.args.clone()).await;
                            None
                        })
                    });
                    Ok(())
                })
            }
        }),
    });
    let fiber = app.root.plugin(plugin, Config::Null);
    fiber.settle().await;

    let outcome = fiber.update_with(json(r#"{"v":1}"#), false).await.unwrap();
    assert_eq!(
        outcome,
        UpdateOutcome::Vetoed,
        "None 统一解释为否决（已知偏差）"
    );
    assert_eq!(applies.load(Ordering::SeqCst), 1, "否决 ⇒ 不重启");
}

#[tokio::test]
async fn update_validation_failure_returns_err_and_fiber_stays() {
    let app = App::new();
    let applies = Arc::new(AtomicUsize::new(0));

    let plugin = corin_core::plugin_fn_validated(
        "validated",
        Inject::default(),
        |raw: Config| {
            if raw.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
                Ok(raw)
            } else {
                Err(corin_core::ValidationError {
                    issues: vec!["ok: required".into()],
                })
            }
        },
        {
            let applies = applies.clone();
            move |ctx: Ctx, _cfg| {
                let applies = applies.clone();
                Box::pin(async move {
                    applies.fetch_add(1, Ordering::SeqCst);
                    ctx.provide("svc", Dyn::new(true))?;
                    Ok(())
                })
            }
        },
    );
    let fiber = app.root.plugin(plugin, json(r#"{"ok":true}"#));
    fiber.settle().await;
    assert_eq!(fiber.state(), corin_core::FiberState::Active);

    let error = fiber
        .update_with(json(r#"{"ok":false}"#), false)
        .await
        .expect_err("校验失败必须返回 Err");
    assert!(error.to_string().contains("ok: required"), "{error}");
    assert_eq!(
        fiber.state(),
        corin_core::FiberState::Active,
        "fiber 不得被打成 FAILED"
    );
    assert_eq!(fiber.config(), json(r#"{"ok":true}"#), "旧配置必须原地不动");
    assert_eq!(applies.load(Ordering::SeqCst), 1, "不得重启");
    assert!(
        app.root.get_as::<bool>("svc").is_some(),
        "旧实例必须仍在服务"
    );
}
