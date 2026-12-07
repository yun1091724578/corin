use cordis::core::{App, CallOptions, Config, StreamSink};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct FlattenInput {
    query: String,
    limit: u32,
}

#[cordis::service(
    name = "obj_tool",
    version = 1,
    envelope = "object",
    variant_sha256 = "sha256-default-v1"
)]
pub trait ObjTool {
    async fn ping(&self) -> Result<String, String>;
    async fn search(&self, query: String, limit: Option<u32>) -> Result<String, String>;
    async fn run_dto(&self, #[flatten] input: FlattenInput) -> Result<String, String>;
    #[stream]
    async fn events(&self, topic: String, sink: StreamSink) -> Result<(), String>;
}

struct ObjToolImpl;

#[cordis::service_impl]
impl ObjTool for ObjToolImpl {
    async fn ping(&self) -> Result<String, String> {
        Ok("pong".to_string())
    }

    async fn search(&self, query: String, limit: Option<u32>) -> Result<String, String> {
        Ok(format!("{query}:{}", limit.unwrap_or(10)))
    }

    async fn run_dto(&self, input: FlattenInput) -> Result<String, String> {
        Ok(format!("{}#{}", input.query, input.limit))
    }

    async fn events(&self, topic: String, sink: StreamSink) -> Result<(), String> {
        let _ = sink.send(json!({ "topic": topic, "seq": 1 })).await;
        sink.close();
        Ok(())
    }
}

#[cordis::config]
#[serde(rename_all = "camelCase")]
#[derive(Debug, PartialEq, Eq)]
struct RenamedCfg {
    max_retries: u32,
    #[serde(rename = "endpointUrl", alias = "url")]
    endpoint_url: String,
}

#[tokio::test]
async fn object_envelope_flatten_variant_is_method_stream_and_typed_client() {
    let app = App::new();
    let impl_arc = Arc::new(ObjToolImpl);

    let adapter = ObjToolService::adapter(impl_arc.clone());
    assert_eq!(
        adapter.variant_sha256().as_deref(),
        Some("sha256-default-v1")
    );
    assert!(adapter.is_method_stream("events"));
    assert!(!adapter.is_method_stream("ping"));

    let custom_adapter =
        ObjToolService::adapter_with_variant(impl_arc.clone(), Some(Arc::from("sha256-override")));
    assert_eq!(
        custom_adapter.variant_sha256().as_deref(),
        Some("sha256-override")
    );

    ObjToolService::provide_with_variant(&app.root, impl_arc, Some(Arc::from("sha256-v2")))
        .unwrap();

    // Direct JSON calls with object envelope, Null for 0-arg, omitted Option<u32>, and flatten DTO
    assert_eq!(
        app.root
            .call_iface("obj_tool@1", 1, "ping", Config::Null)
            .await
            .unwrap(),
        json!("pong")
    );
    assert_eq!(
        app.root
            .call_iface("obj_tool@1", 1, "search", json!({ "query": "rust" }))
            .await
            .unwrap(),
        json!("rust:10")
    );
    assert_eq!(
        app.root
            .call_iface(
                "obj_tool@1",
                1,
                "run_dto",
                json!({ "query": "abc", "limit": 7 })
            )
            .await
            .unwrap(),
        json!("abc#7")
    );

    // Generated <Trait>Client
    let client = ObjToolClient::new(&app.root);
    assert_eq!(client.ping().await.unwrap(), "pong");
    assert_eq!(
        client.search("cordis".into(), Some(42)).await.unwrap(),
        "cordis:42"
    );
    let client_with_opts = ObjToolClient::new(&app.root)
        .with_options(CallOptions::new().with_correlation_id("cid-client-opts"));
    assert_eq!(
        client_with_opts
            .run_dto(FlattenInput {
                query: "dto".into(),
                limit: 3,
            })
            .await
            .unwrap(),
        "dto#3"
    );
    assert_eq!(
        client
            .run_dto_with(
                FlattenInput {
                    query: "dto2".into(),
                    limit: 4,
                },
                CallOptions::new().with_correlation_id("cid-client"),
            )
            .await
            .unwrap(),
        "dto2#4"
    );

    let mut stream = client
        .events_with("news".into(), CallOptions::new())
        .unwrap();
    let chunk = stream.next().await.unwrap().unwrap();
    assert_eq!(chunk, json!({ "topic": "news", "seq": 1 }));
    assert!(stream.next().await.unwrap().is_none());

    app.close().await;
}

#[test]
fn config_to_config_returns_result_and_probes_serde_renames() {
    let cfg = RenamedCfg::parse(json!({
        "maxRetries": 3,
        "url": "https://example.com"
    }))
    .unwrap();
    assert_eq!(cfg.max_retries, 3);
    assert_eq!(cfg.endpoint_url, "https://example.com");

    let serialized = cfg.to_config().unwrap();
    assert_eq!(
        serialized,
        json!({
            "maxRetries": 3,
            "endpointUrl": "https://example.com"
        })
    );

    let err = RenamedCfg::parse(json!({
        "maxRetries": "not-a-number",
        "endpointUrl": "https://example.com"
    }))
    .unwrap_err();
    assert!(
        err.issues.iter().any(|i| i.starts_with("maxRetries:")),
        "expected camelCase field probe in issues, got {:?}",
        err.issues
    );

    let err_alias = RenamedCfg::parse(json!({
        "maxRetries": 1,
        "url": 12345
    }))
    .unwrap_err();
    assert!(
        err_alias.issues.iter().any(|i| i.starts_with("url:")),
        "expected alias field probe in issues, got {:?}",
        err_alias.issues
    );
}
