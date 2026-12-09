use std::sync::{Arc, Mutex};

use corin::core::{App, Config, Ctx, FiberState, Inject};
use corin::{service, service_impl};

#[service(name = "tools", version = 1)]
pub trait ToolsV1 {
    async fn invoke(&self, name: String) -> Result<String, String>;
}

#[service(name = "tools", version = 2)]
pub trait ToolsV2 {
    async fn invoke(&self, name: String) -> Result<String, String>;
}

#[derive(Default, Clone)]
struct ToolsV1Impl;

#[derive(Default, Clone)]
struct ToolsV2Impl;

#[service_impl]
impl ToolsV1 for ToolsV1Impl {
    async fn invoke(&self, name: String) -> Result<String, String> {
        Ok(format!("v1:{name}"))
    }
}

#[service_impl]
impl ToolsV2 for ToolsV2Impl {
    async fn invoke(&self, name: String) -> Result<String, String> {
        Ok(format!("v2:{name}"))
    }
}

static T8_SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[tokio::test]
async fn key_namespacing_prevents_collision_between_two_tools_at_v1() {
    assert_eq!(ToolsV1Service::KEY, "tools@1");
    assert_eq!(ToolsV2Service::KEY, "tools@2");

    let app = App::new();
    let v1 = corin::core::plugin_fn("tools-v1", Inject::default(), |ctx: Ctx, _cfg| {
        Box::pin(async move {
            ToolsV1Service::provide(&ctx, Arc::new(ToolsV1Impl))?;
            Ok(())
        })
    });
    let v2 = corin::core::plugin_fn("tools-v2", Inject::default(), |ctx: Ctx, _cfg| {
        Box::pin(async move {
            ToolsV2Service::provide(&ctx, Arc::new(ToolsV2Impl))?;
            Ok(())
        })
    });
    let v1_fiber = app.plugin(v1, Config::Null).await.unwrap();
    let v2_fiber = app.plugin(v2, Config::Null).await.unwrap();
    assert_eq!(v1_fiber.state(), FiberState::Active);
    assert_eq!(v2_fiber.state(), FiberState::Active);

    let consumer = corin::core::plugin_fn(
        "tools-consumer",
        Inject::of(&["tools@2"]),
        |ctx: Ctx, _cfg| {
            Box::pin(async move {
                let v2 = ToolsV2Service::local_direct(&ctx)?;
                let answer = v2
                    .invoke("search".into())
                    .await
                    .map_err(|err| -> corin::core::Error { err.into() })?;
                let unseen = match ToolsV1Service::local_direct(&ctx) {
                    Ok(_) => "Ok(读到了没声明的版本)".to_string(),
                    Err(err) => err.to_string(),
                };
                T8_SEEN.lock().unwrap().extend([answer, unseen]);
                Ok(())
            })
        },
    );
    app.plugin(consumer, Config::Null).await.unwrap();
    let seen = T8_SEEN.lock().unwrap().clone();
    assert_eq!(seen[0], "v2:search", "`tools@2` 的访问器必须命中 v2 的实现");
    assert!(
        seen[1].contains("without inject"),
        "没声明的键读不到：{seen:?}"
    );

    let pending = corin::core::plugin_fn(
        "tools-pending",
        Inject::of(&["tools@3"]),
        |ctx: Ctx, _cfg| {
            Box::pin(async move {
                let _ = ToolsV2Service::local_direct(&ctx);
                Ok(())
            })
        },
    );
    let pending_fiber = app.plugin(pending, Config::Null).await.unwrap();
    assert_eq!(
        pending_fiber.state(),
        FiberState::Pending,
        "声明了一个没人提供的键 ⇒ 停在 Pending"
    );

    let duplicate =
        corin::core::plugin_fn("tools-duplicate", Inject::default(), |ctx: Ctx, _cfg| {
            Box::pin(async move {
                match ToolsV2Service::provide(&ctx, Arc::new(ToolsV2Impl)) {
                    Ok(_) => Err("tools@2 被注册了两次".into()),
                    Err(_) => Ok(()),
                }
            })
        });
    app.plugin(duplicate, Config::Null).await.unwrap();
}
