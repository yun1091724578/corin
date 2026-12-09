use std::sync::Mutex;

use corin::core::{App, Config, Ctx, Dyn, ExternValue, Inject, Ret};
use corin::events;
use corin::typed::events::decode_ret;
use serde_json::json;

#[derive(Clone, Debug, PartialEq, ::corin::serde::Serialize, ::corin::serde::Deserialize)]
#[serde(crate = "::corin::serde")]
pub struct StepReport {
    pub round: u32,
}

#[derive(Clone, Debug, PartialEq, ::corin::serde::Serialize, ::corin::serde::Deserialize)]
#[serde(crate = "::corin::serde")]
pub struct Invoke {
    pub tool: String,
    pub prompt: String,
}

#[derive(Clone, Debug, PartialEq, ::corin::serde::Serialize, ::corin::serde::Deserialize)]
#[serde(crate = "::corin::serde")]
pub struct Decision {
    pub allow: bool,
    pub reason: String,
}

#[events]
#[derive(Clone, Debug)]
pub enum AgentEvents {
    #[event("agent/pre-step")]
    PreStep(StepReport),
    #[event("tools/before-invoke", mode = "waterfall")]
    BeforeInvoke(Invoke),
    #[event("tool/decide", mode = "bail")]
    Decide(Decision),
    #[event("tool/observe", mode = "serial")]
    Observe(Invoke),
}

static T7_SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());
static T8_TYPED: Mutex<Vec<String>> = Mutex::new(Vec::new());
static T8_RAW: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[tokio::test]
async fn events_macro_generates_verbatim_names_and_dispatch_modes() {
    assert_eq!(AgentEvents::PRE_STEP, "agent/pre-step");
    assert_eq!(AgentEvents::BEFORE_INVOKE, "tools/before-invoke");
    assert_eq!(AgentEvents::DECIDE, "tool/decide");
    assert_eq!(AgentEvents::OBSERVE, "tool/observe");

    let app = App::new();
    let listeners =
        corin::core::plugin_fn("typed-listeners", Inject::default(), |ctx: Ctx, _cfg| {
            Box::pin(async move {
                AgentEvents::on_pre_step(&ctx, |payload: StepReport| {
                    Box::pin(async move {
                        T7_SEEN
                            .lock()
                            .unwrap()
                            .push(format!("pre-step#{}", payload.round));
                        Ok(())
                    })
                });

                AgentEvents::on_observe(&ctx, |payload: Invoke| {
                    Box::pin(async move {
                        T7_SEEN
                            .lock()
                            .unwrap()
                            .push(format!("observe:{}", payload.tool));
                        Ok(None)
                    })
                });
                AgentEvents::on_observe(&ctx, |payload: Invoke| {
                    Box::pin(async move {
                        T7_SEEN
                            .lock()
                            .unwrap()
                            .push(format!("observe2:{}", payload.tool));
                        Ok(None)
                    })
                });

                AgentEvents::on_decide(&ctx, |payload: Decision| {
                    Box::pin(async move {
                        T7_SEEN
                            .lock()
                            .unwrap()
                            .push(format!("decide:{}", payload.reason));
                        Ok(None)
                    })
                });
                AgentEvents::on_decide(&ctx, |payload: Decision| {
                    Box::pin(async move {
                        if payload.allow {
                            Ok(Some(payload))
                        } else {
                            Ok(None)
                        }
                    })
                });
                AgentEvents::on_decide(&ctx, |_payload: Decision| {
                    Box::pin(async move {
                        T7_SEEN
                            .lock()
                            .unwrap()
                            .push("decide:不该跑到这里".to_string());
                        Ok(None)
                    })
                });
                Ok(())
            })
        });
    let fiber = app.plugin(listeners, Config::Null).await.unwrap();
    let ctx = app.root.clone();

    AgentEvents::pre_step(&ctx, StepReport { round: 3 }).await;

    let observed = AgentEvents::observe(
        &ctx,
        Invoke {
            tool: "search".to_string(),
            prompt: "p".to_string(),
        },
    )
    .await;
    assert!(observed.is_none(), "serial 的返回值同样被丢弃");

    let decided = AgentEvents::decide(
        &ctx,
        Decision {
            allow: true,
            reason: "allow it".to_string(),
        },
    )
    .await;
    let decision = decode_ret::<Decision>(decided).unwrap().unwrap();
    assert_eq!(decision.reason, "allow it");

    let seen = T7_SEEN.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![
            "pre-step#3".to_string(),
            "observe:search".to_string(),
            "observe2:search".to_string(),
            "decide:allow it".to_string(),
        ],
        "四种模式的语义必须各就各位"
    );

    fiber.dispose().await;
    assert_eq!(ctx.hook_count("agent/pre-step"), 0);
    assert_eq!(ctx.hook_count("tool/observe"), 0);
    assert_eq!(ctx.hook_count("tool/decide"), 0);
}

#[tokio::test]
async fn typed_waterfall_payload_is_shared_with_json_listeners() {
    let app = App::new();
    let interceptor =
        corin::core::plugin_fn("typed-interceptor", Inject::default(), |ctx: Ctx, _cfg| {
            Box::pin(async move {
                AgentEvents::on_before_invoke(&ctx, |payload: Invoke, next| {
                    Box::pin(async move {
                        if payload.prompt.contains("blocked") {
                            return Ok(None);
                        }
                        let rewritten = Invoke {
                            tool: payload.tool,
                            prompt: format!("{} +guard", payload.prompt),
                        };
                        next.call(rewritten).await
                    })
                });

                ctx.on("tools/before-invoke", |call| {
                    Box::pin(async move {
                        let seen = call
                            .args
                            .first()
                            .and_then(|arg| arg.downcast::<ExternValue>())?;
                        T8_RAW.lock().unwrap().push(seen.0.to_string());
                        let next_args = call.args.clone();
                        call.next.call(next_args).await
                    })
                });

                AgentEvents::on_before_invoke(&ctx, |payload: Invoke, _next| {
                    Box::pin(async move {
                        T8_TYPED
                            .lock()
                            .unwrap()
                            .push(format!("{}|{}", payload.tool, payload.prompt));
                        Ok(Some(Invoke {
                            tool: payload.tool,
                            prompt: format!("{} [seen]", payload.prompt),
                        }))
                    })
                });
                Ok(())
            })
        });
    app.plugin(interceptor, Config::Null).await.unwrap();
    let ctx = app.root.clone();

    let ret = AgentEvents::before_invoke(
        &ctx,
        Invoke {
            tool: "web".to_string(),
            prompt: "p".to_string(),
        },
        None,
    )
    .await;
    let out = decode_ret::<Invoke>(ret).unwrap().unwrap();
    assert_eq!(out.prompt, "p +guard [seen]", "链尾的决定必须原路回流");

    assert_eq!(
        T8_TYPED.lock().unwrap().clone(),
        vec!["web|p +guard".to_string()],
        "typed 拦截器的改写必须先到下游"
    );
    let raw = T8_RAW.lock().unwrap().clone();
    assert_eq!(raw.len(), 1, "报文层监听器必须也被调用");
    assert_eq!(
        raw[0],
        json!({ "tool": "web", "prompt": "p +guard" }).to_string(),
        "两侧看到的必须是同一份 JSON 载荷"
    );

    T8_TYPED.lock().unwrap().clear();
    T8_RAW.lock().unwrap().clear();
    let ret = AgentEvents::before_invoke(
        &ctx,
        Invoke {
            tool: "web".to_string(),
            prompt: "blocked".to_string(),
        },
        None,
    )
    .await;
    assert!(ret.is_none(), "不调 next 即短路");
    assert!(T8_TYPED.lock().unwrap().is_empty());
    assert!(T8_RAW.lock().unwrap().is_empty());

    let tail: Option<corin::core::BoxFuture<Ret>> = Some(Box::pin(async {
        Some(Dyn::new(ExternValue(
            json!({ "tool": "web", "prompt": "tail" }),
        )))
    }));
    let ret = AgentEvents::before_invoke(
        &ctx,
        Invoke {
            tool: "web".to_string(),
            prompt: "blocked".to_string(),
        },
        tail,
    )
    .await;
    assert!(ret.is_none(), "首个监听器短路 ⇒ 尾也不会跑");
}
