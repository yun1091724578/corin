//! 平台统一结构化错误载荷、分类与转换（ADR 0003 / ADR 0009 / ADR 0013）。
//!
//! [`ErrorPayload`] 直接内置于零 `unsafe` 的 `corin-core`，线格式为 JSON 对象，
//! `error` 是人类可读消息，其余为开放字符串/JSON 兄弟字段。

use serde_json::{json, Value};
use std::borrow::Cow;

/// 一条跨边界结构化错误五元组。字段值本身是开放字符串：本层只负责传输与归类，不替调用方裁决重试。
///
/// `#[non_exhaustive]` 保留未来追加字段的空间；外部调用方应通过 [`ErrorPayload::new`]
/// 与 `with_*` 构造，而不直接写结构体字面量。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct ErrorPayload {
    /// 人类可读消息；即使结构化字段全部缺失也必须保留。
    pub error: String,
    /// 稳定机器可读错误码；未知值原样保留。
    pub code: String,
    /// 错误类别（解析/协议/业务/超时/取消/生命周期/未知）。
    pub category: String,
    /// 执行认知（`not_executed` / `reported` / `unknown`）。
    pub certainty: String,
    /// 重试事实（`never` / `safe` / `unknown`）；不是重试许可。
    pub retry: String,
    /// 可选结构化细节（任意 JSON）。
    pub detail: Value,
}

impl ErrorPayload {
    /// 构造只带消息的错误；其余结构化字段显式为 `"unknown"`。
    pub fn new(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            code: "unknown".to_string(),
            category: "unknown".to_string(),
            certainty: "unknown".to_string(),
            retry: "unknown".to_string(),
            detail: Value::Null,
        }
    }

    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = code.into();
        self
    }

    pub fn with_category(mut self, category: impl Into<String>) -> Self {
        self.category = category.into();
        self
    }

    pub fn with_certainty(mut self, certainty: impl Into<String>) -> Self {
        self.certainty = certainty.into();
        self
    }

    pub fn with_retry(mut self, retry: impl Into<String>) -> Self {
        self.retry = retry.into();
        self
    }

    pub fn with_detail(mut self, detail: Value) -> Self {
        self.detail = detail;
        self
    }

    /// Serialize a typed detail without silently substituting null on failure.
    pub fn try_with_detail<T: serde::Serialize>(mut self, detail: T) -> serde_json::Result<Self> {
        self.detail = serde_json::to_value(detail)?;
        Ok(self)
    }

    /// Decode directly from the stored JSON. Missing wire details remain JSON null.
    pub fn detail_as<'a, T: serde::Deserialize<'a>>(&'a self) -> serde_json::Result<T> {
        T::deserialize(&self.detail)
    }

    /// 编码为线格式 JSON 字符串；永远包含 `error` 字段。
    pub fn to_json(&self) -> String {
        json!({
            "error": self.error,
            "code": self.code,
            "category": self.category,
            "certainty": self.certainty,
            "retry": self.retry,
            "detail": self.detail,
        })
        .to_string()
    }

    /// 解析线格式 JSON。若不是 JSON 对象或缺少 `error` 字符串，返回 `None`（由调用方保留原文）。
    pub fn from_json(text: &str) -> Option<Self> {
        let value: Value = serde_json::from_str(text).ok()?;
        let object = value.as_object()?;
        let error = object.get("error")?.as_str()?.to_string();
        let field = |name: &str| {
            object
                .get(name)
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string()
        };
        Some(Self {
            error,
            code: field("code"),
            category: field("category"),
            certainty: field("certainty"),
            retry: field("retry"),
            detail: object.get("detail").cloned().unwrap_or(Value::Null),
        })
    }
}

impl std::fmt::Display for ErrorPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.error)
    }
}

impl std::error::Error for ErrorPayload {}

/// 沿 `std::error::Error::source()` 链提取稳定的机器可读错误码。
///
/// 识别顺序：
/// 1. [`ErrorPayload`]（`code` 非空且不为 `"unknown"` 时原样透传；否则继续沿链查找或回落 `fallback`）；
/// 2. [`crate::StreamError`]（`corin.stream.*`）；
/// 3. [`crate::MethodUnauthorized`]（`"host_unauthorized"`）；
/// 4. [`crate::ResolveError`]（`"resolve_failed"`）；
/// 5. [`crate::IfaceVersionMismatch`]（`"iface_version_mismatch"`）；
/// 6. [`crate::ValidationError`]（`"invalid_config"`）；
/// 7. [`crate::ReloadDeferred`]（`"reload_deferred"`）与 [`crate::SpawnScopedError`]（`"spawn_scoped_failed"`）。
///
/// 全链均无结构化码时返回 `fallback`（例如 `"iface_error"` / `"stream_failed"`）。
pub fn classify_error_code<'a>(
    err: &'a (dyn std::error::Error + 'static),
    fallback: &'a str,
) -> Cow<'a, str> {
    let mut current: Option<&'a (dyn std::error::Error + 'static)> = Some(err);
    while let Some(node) = current {
        if let Some(payload) = node.downcast_ref::<ErrorPayload>() {
            if !payload.code.is_empty() && payload.code != "unknown" {
                return Cow::Borrowed(payload.code.as_str());
            }
        }
        if let Some(stream_err) = node.downcast_ref::<crate::StreamError>() {
            return Cow::Borrowed(stream_err.code());
        }
        if node.downcast_ref::<crate::MethodUnauthorized>().is_some() {
            return Cow::Borrowed("host_unauthorized");
        }
        if node.downcast_ref::<crate::ResolveError>().is_some() {
            return Cow::Borrowed("resolve_failed");
        }
        if node.downcast_ref::<crate::IfaceVersionMismatch>().is_some() {
            return Cow::Borrowed("iface_version_mismatch");
        }
        if node.downcast_ref::<crate::ValidationError>().is_some() {
            return Cow::Borrowed("invalid_config");
        }
        if node.downcast_ref::<crate::ReloadDeferred>().is_some() {
            return Cow::Borrowed("reload_deferred");
        }
        if node.downcast_ref::<crate::SpawnScopedError>().is_some() {
            return Cow::Borrowed("spawn_scoped_failed");
        }
        current = node.source();
    }
    Cow::Borrowed(fallback)
}

/// 将任意内核/插件错误统一转换为结构化 [`ErrorPayload`]。
///
/// 沿 `source()` 链查找最内层的结构化载体，同时保留最外层的可读错误消息（`err.to_string()`），
/// 供跨载体传输与上层编排消费复用。
pub fn to_error_payload(err: &(dyn std::error::Error + 'static)) -> ErrorPayload {
    let outer_message = err.to_string();
    let mut fallback_payload: Option<ErrorPayload> = None;
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(node) = current {
        if let Some(payload) = node.downcast_ref::<ErrorPayload>() {
            let mut out = payload.clone();
            out.error = outer_message.clone();
            if !out.code.is_empty() && out.code != "unknown" {
                return out;
            }
            if fallback_payload.is_none() {
                fallback_payload = Some(out);
            }
        }
        if node.downcast_ref::<crate::MethodUnauthorized>().is_some() {
            return ErrorPayload::new(outer_message)
                .with_code("host_unauthorized")
                .with_category("authorization")
                .with_certainty("not_executed");
        }
        if let Some(stream_err) = node.downcast_ref::<crate::StreamError>() {
            let certainty = match stream_err.kind {
                crate::StreamErrorKind::LifecycleUnavailable => "not_executed",
                _ => "unknown",
            };
            return ErrorPayload::new(outer_message)
                .with_code(stream_err.code())
                .with_category(stream_err.category())
                .with_certainty(certainty)
                .with_retry("unknown");
        }
        if node.downcast_ref::<crate::ResolveError>().is_some() {
            return ErrorPayload::new(outer_message)
                .with_code("resolve_failed")
                .with_category("resolve")
                .with_certainty("not_executed");
        }
        if node.downcast_ref::<crate::IfaceVersionMismatch>().is_some() {
            return ErrorPayload::new(outer_message)
                .with_code("iface_version_mismatch")
                .with_category("protocol")
                .with_certainty("not_executed");
        }
        if node.downcast_ref::<crate::ValidationError>().is_some() {
            return ErrorPayload::new(outer_message)
                .with_code("invalid_config")
                .with_category("protocol")
                .with_certainty("not_executed");
        }
        if node.downcast_ref::<crate::ReloadDeferred>().is_some() {
            return ErrorPayload::new(outer_message)
                .with_code("reload_deferred")
                .with_category("lifecycle")
                .with_certainty("unknown");
        }
        if node.downcast_ref::<crate::SpawnScopedError>().is_some() {
            return ErrorPayload::new(outer_message)
                .with_code("spawn_scoped_failed")
                .with_category("lifecycle")
                .with_certainty("not_executed");
        }
        current = node.source();
    }
    fallback_payload.unwrap_or_else(|| ErrorPayload::new(outer_message))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fmt;

    #[derive(Debug)]
    struct WrappedError {
        msg: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    }

    impl fmt::Display for WrappedError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(&self.msg)
        }
    }

    impl std::error::Error for WrappedError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(self.source.as_ref())
        }
    }

    #[test]
    fn classifies_direct_and_chained_error_payloads() {
        let payload = ErrorPayload::new("rate limited")
            .with_code("provider.rate_limited")
            .with_category("business")
            .with_certainty("not_executed")
            .with_retry("safe")
            .with_detail(json!({"retry_after_ms": 5000}));
        assert_eq!(
            classify_error_code(&payload, "iface_error"),
            "provider.rate_limited"
        );

        let wrapped = WrappedError {
            msg: "engine call failed: rate limited".to_string(),
            source: Box::new(payload.clone()),
        };
        assert_eq!(
            classify_error_code(&wrapped, "iface_error"),
            "provider.rate_limited"
        );
        let converted = to_error_payload(&wrapped);
        assert_eq!(converted.error, "engine call failed: rate limited");
        assert_eq!(converted.code, "provider.rate_limited");
        assert_eq!(converted.category, "business");
        assert_eq!(converted.certainty, "not_executed");
        assert_eq!(converted.retry, "safe");
        assert_eq!(converted.detail, json!({"retry_after_ms": 5000}));
    }

    #[test]
    fn unknown_error_payload_code_falls_back_to_context_default() {
        let unknown = ErrorPayload::new("plain boom");
        assert_eq!(unknown.code, "unknown");
        assert_eq!(classify_error_code(&unknown, "iface_error"), "iface_error");
        assert_eq!(
            classify_error_code(&unknown, "stream_failed"),
            "stream_failed"
        );
    }

    #[test]
    fn classifies_builtin_kernel_errors() {
        let resolve = crate::ResolveError::NoInject("tools@1".into());
        assert_eq!(
            classify_error_code(&resolve, "iface_error"),
            "resolve_failed"
        );
        let payload = to_error_payload(&resolve);
        assert_eq!(payload.code, "resolve_failed");
        assert_eq!(payload.category, "resolve");
        assert_eq!(payload.certainty, "not_executed");

        let mismatch = crate::IfaceVersionMismatch {
            service: "tools@1".into(),
            requested: 2,
            offered: 1,
        };
        assert_eq!(
            classify_error_code(&mismatch, "iface_error"),
            "iface_version_mismatch"
        );
        assert_eq!(to_error_payload(&mismatch).certainty, "not_executed");
    }

    #[test]
    fn error_payload_round_trips_json_and_downcasts() {
        let payload = ErrorPayload::new("rate limited")
            .with_code("provider.rate_limited")
            .with_category("business")
            .with_certainty("not_executed")
            .with_retry("safe")
            .with_detail(json!({ "status": 429, "retry_after_ms": 5000 }));
        let encoded = payload.to_json();
        assert_eq!(ErrorPayload::from_json(&encoded), Some(payload.clone()));
        assert_eq!(ErrorPayload::from_json("plain text"), None);
        let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(payload.clone());
        assert_eq!(boxed.to_string(), "rate limited");
        assert_eq!(boxed.downcast_ref::<ErrorPayload>(), Some(&payload));
    }
}
