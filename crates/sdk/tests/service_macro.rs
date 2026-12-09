use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use corin::core::{App, Config, Ctx, Dyn, Iface, Inject, ResolveError, ServiceFuture};
use corin::{service, service_impl};
use serde_json::json;

#[service(name = "greeter", version = 1)]
pub trait Greeter {
    async fn greet(&self, who: String) -> Result<String, String>;
    async fn calls(&self) -> Result<u32, String>;
}

#[service(name = "greeter", version = 1)]
pub trait Impostor {
    async fn greet(&self, who: String) -> Result<String, String>;
}

#[derive(Default, Clone)]
struct GreeterImpl {
    calls: Arc<AtomicU32>,
}

#[service_impl]
impl Greeter for GreeterImpl {
    async fn greet(&self, who: String) -> Result<String, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let normalized = normalize(who).await?;
        Ok(format!("hello, {normalized}"))
    }

    async fn calls(&self) -> Result<u32, String> {
        Ok(self.calls.load(Ordering::SeqCst))
    }
}

#[service_impl]
impl Impostor for GreeterImpl {
    async fn greet(&self, who: String) -> Result<String, String> {
        Ok(format!("impostor, {who}"))
    }
}

async fn normalize(who: String) -> Result<String, String> {
    if who.trim().is_empty() {
        return Err("空名字".to_string());
    }
    Ok(who.trim().to_lowercase())
}

static T1_GREETING: Mutex<Vec<String>> = Mutex::new(Vec::new());
static T4_SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());
static T5_SEEN: Mutex<Option<String>> = Mutex::new(None);
static T9_SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn provider(
) -> impl Fn(Ctx, Config) -> corin::core::BoxFuture<corin::core::Result<()>> + Send + Sync + 'static
{
    |ctx: Ctx, _cfg| {
        Box::pin(async move {
            GreeterService::provide(&ctx, Arc::new(GreeterImpl::default()))?;
            Ok(())
        })
    }
}

#[tokio::test]
async fn service_macro_generates_key_and_typed_accessor() {
    assert_eq!(GreeterService::NAME, "greeter");
    assert_eq!(GreeterService::MAJOR, 1);
    assert_eq!(
        GreeterService::KEY,
        "greeter@1",
        "键 = `<name>@<major>`（§6.6 路线 1）"
    );

    let app = App::new();
    app.plugin(
        corin::core::plugin_fn("greeter-provider", Inject::default(), provider()),
        Config::Null,
    )
    .await
    .unwrap();

    let consumer = corin::core::plugin_fn(
        "greeter-consumer",
        Inject::of(&["greeter@1"]),
        |ctx: Ctx, _cfg| {
            Box::pin(async move {
                let greeter = GreeterClient::new(&ctx);
                let greeting = greeter.greet("World".into()).await?;
                T1_GREETING.lock().unwrap().push(greeting);
                Ok(())
            })
        },
    );
    app.plugin(consumer, Config::Null).await.unwrap();

    assert_eq!(T1_GREETING.lock().unwrap().as_slice(), ["hello, world"]);
}

#[tokio::test]
async fn async_service_methods_are_dyn_compatible() {
    fn assert_send_sync<T: ?Sized + Send + Sync>() {}
    assert_send_sync::<dyn Greeter>();

    let typed: Arc<dyn Greeter> = Arc::new(GreeterImpl::default());
    let value = Dyn::new(Iface::<dyn Greeter>(typed.clone()));
    assert!(
        value.downcast::<Iface<dyn Greeter>>().is_some(),
        "`Iface<dyn Greeter>` 必须原样取回（不是 `Arc<Arc<dyn Greeter>>`）"
    );

    let future: ServiceFuture<'_, Result<String, String>> = typed.greet("A".to_string());
    assert_eq!(future.await.unwrap(), "hello, a");
}

#[tokio::test]
async fn service_impl_macro_lets_authors_write_async_fn() {
    let typed: Arc<dyn Greeter> = Arc::new(GreeterImpl::default());
    assert_eq!(
        typed.greet("  MiXeD  ".to_string()).await.unwrap(),
        "hello, mixed"
    );
    assert_eq!(
        typed.greet("   ".to_string()).await.unwrap_err(),
        "空名字",
        "`?` 必须照常短路，错误类型原样穿过（E: Display）"
    );
    assert_eq!(typed.calls().await.unwrap(), 2);
}

#[tokio::test]
async fn typed_accessor_and_json_adapter_dispatch_to_the_same_impl() {
    let app = App::new();
    app.plugin(
        corin::core::plugin_fn("greeter-provider", Inject::default(), provider()),
        Config::Null,
    )
    .await
    .unwrap();

    let consumer = corin::core::plugin_fn(
        "greeter-consumer",
        Inject::of(&["greeter@1"]),
        |ctx: Ctx, _cfg| {
            Box::pin(async move {
                let greeter = GreeterService::local_direct(&ctx)?;
                let typed = greeter.greet("typed".into()).await.map_err(to_error)?;

                let json_out = ctx
                    .call_iface("greeter@1", 1, "greet", json!(["json"]))
                    .await?;
                let json_out = json_out.as_str().unwrap_or_default().to_string();

                let mismatch = ctx
                    .call_iface("greeter@1", 2, "greet", json!(["x"]))
                    .await
                    .unwrap_err()
                    .to_string();

                let calls = greeter.calls().await.map_err(to_error)?.to_string();

                T4_SEEN
                    .lock()
                    .unwrap()
                    .extend([typed, json_out, mismatch, calls]);
                Ok(())
            })
        },
    );
    app.plugin(consumer, Config::Null).await.unwrap();

    let seen = T4_SEEN.lock().unwrap().clone();
    assert_eq!(seen[0], "hello, typed");
    assert_eq!(seen[1], "hello, json", "JSON 面必须打到同一份实现");
    assert!(
        seen[2].contains("greeter@1") && seen[2].contains("接口版本"),
        "{seen:?}"
    );
    assert_eq!(seen[3], "2", "typed + JSON 各算一次");
}

#[tokio::test]
async fn typed_accessor_reports_type_mismatch_not_noinject() {
    let app = App::new();
    app.plugin(
        corin::core::plugin_fn("greeter-provider", Inject::default(), provider()),
        Config::Null,
    )
    .await
    .unwrap();

    let consumer = corin::core::plugin_fn(
        "impostor-consumer",
        Inject::of(&["greeter@1"]),
        |ctx: Ctx, _cfg| {
            Box::pin(async move {
                let outcome = match ImpostorService::local_direct(&ctx) {
                    Ok(_) => "Ok(拿到了不该拿到的实现)".to_string(),
                    Err(ResolveError::TypeMismatch { name, expected }) => {
                        format!("TypeMismatch({name}, {expected})")
                    }
                    Err(other) => format!("{other:?}"),
                };
                #[allow(deprecated)]
                let legacy_ok = ImpostorService::of(&ctx).is_err();
                assert!(legacy_ok);
                let conflict = match GreeterService::provide(&ctx, Arc::new(GreeterImpl::default()))
                {
                    Ok(_) => "Ok(重复注册被接受了)".to_string(),
                    Err(err) => err.to_string(),
                };
                T5_SEEN
                    .lock()
                    .unwrap()
                    .replace(format!("{outcome} | {conflict}"));
                Ok(())
            })
        },
    );
    app.plugin(consumer, Config::Null).await.unwrap();

    let seen = T5_SEEN.lock().unwrap().clone().unwrap_or_default();
    assert!(
        seen.starts_with("TypeMismatch(greeter@1,"),
        "必须是 TypeMismatch：{seen}"
    );
    assert!(
        seen.contains("Iface<dyn"),
        "错误里要能看出期望的类型：{seen}"
    );
    assert!(!seen.contains("NoInject"), "绝不能伪装成 NoInject：{seen}");
    assert!(seen.contains("已被"), "同 key 二次注册必须被拒：{seen}");
}

#[tokio::test]
async fn json_adapter_shape_checks_the_argument_envelope() {
    let adapter = GreeterService::adapter(Arc::new(GreeterImpl::default()));
    assert_eq!(adapter.service(), "greeter");
    assert_eq!(adapter.version(), 1);
    let mut methods = adapter.methods();
    methods.sort();
    assert_eq!(methods, vec!["calls".to_string(), "greet".to_string()]);

    let not_array = adapter
        .call(
            corin::CallContext::detached(None),
            "greet".to_string(),
            json!({ "who": "x" }),
        )
        .await
        .unwrap_err()
        .to_string();
    let wrong_arity = adapter
        .call(
            corin::CallContext::detached(None),
            "greet".to_string(),
            json!(["a", "b"]),
        )
        .await
        .unwrap_err()
        .to_string();
    let bad_arg = adapter
        .call(
            corin::CallContext::detached(None),
            "greet".to_string(),
            json!([42]),
        )
        .await
        .unwrap_err()
        .to_string();
    let ok = adapter
        .call(
            corin::CallContext::detached(None),
            "greet".to_string(),
            json!(["z"]),
        )
        .await
        .unwrap();

    T9_SEEN
        .lock()
        .unwrap()
        .extend([not_array, wrong_arity, bad_arg, ok.to_string()]);
    let seen = T9_SEEN.lock().unwrap().clone();
    assert!(
        seen[0].contains("信封"),
        "不是数组 ⇒ 明确说信封形状：{seen:?}"
    );
    assert!(
        seen[1].contains('1') && seen[1].contains('2'),
        "元数不符 ⇒ 报出期望与实到：{seen:?}"
    );
    assert!(
        seen[2].contains("who"),
        "参数解不出来 ⇒ 带上参数名：{seen:?}"
    );
    assert_eq!(seen[3], "\"hello, z\"");
}

fn to_error<E: std::fmt::Display>(err: E) -> corin::core::Error {
    err.to_string().into()
}
