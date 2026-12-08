//! typed 服务的 **JSON 线协议信封**（M6 / ADR 0015）：`#[cordis::service]` 生成的客户端与适配器共用的编解码胶水。
//!
//! 支持两种线协议信封形态：
//! - **`envelope = "object"`（推荐主路径）**：方法调用的负载为按参数名键控的 JSON 对象
//!   `{ "param1": v1, ... }`（支持 `#[flatten]`），适用于 T1/T3 对等调用与 `MethodIoSchema` 校验；
//! - **默认位置数组（兼容形态）**：负载为 JSON 数组 `[a1, a2, ...]`，位置 = 参数位置。
//!
//! 两种形态的参数解包与形状校验均**在这里统一完成**（宿主侧对任意 JSON 服务值的形状校验属于领域契约，不在这层）。

use cordis_core::{Config, Error};
use serde::de::DeserializeOwned;
use serde::Serialize;

/// 一次方法调用的参数信封游标。
///
/// 方法体按声明顺序 `take` 参数；参数名只进诊断消息（"第几个参数解不出来"）。
pub struct Envelope {
    service: &'static str,
    method: String,
    args: std::vec::IntoIter<Config>,
}

impl Envelope {
    /// 取下一个参数（按方法声明顺序调用）。
    pub fn take<A: DeserializeOwned>(&mut self, name: &str) -> Result<A, Error> {
        let Some(raw) = self.args.next() else {
            return Err(message(
                self.service,
                &self.method,
                format!("缺参数 `{name}`（信封比方法声明短）"),
            ));
        };
        serde_json::from_value(raw).map_err(|err| {
            message(
                self.service,
                &self.method,
                format!("参数 `{name}` 解不出来: {err}"),
            )
        })
    }
}

/// 校验信封形状并开一个游标：必须是**长度等于方法元数**的 JSON 数组。
pub fn open(
    service: &'static str,
    method: &str,
    args: Config,
    arity: usize,
) -> Result<Envelope, Error> {
    match args {
        Config::Array(values) if values.len() == arity => Ok(Envelope {
            service,
            method: method.to_string(),
            args: values.into_iter(),
        }),
        Config::Array(values) => Err(message(
            service,
            method,
            format!(
                "参数信封长度不符：期望 {arity} 个参数，收到 {} 个",
                values.len()
            ),
        )),
        other => Err(message(
            service,
            method,
            format!("参数信封必须是 JSON 数组（长度 {arity}），收到 {other}"),
        )),
    }
}

/// 对象参数信封游标（`#[cordis::service(envelope = "object")]` 使用）。
pub struct ObjectEnvelope {
    service: &'static str,
    method: String,
    fields: serde_json::Map<String, Config>,
}

impl ObjectEnvelope {
    /// 按字段名取出参数；字段缺失时对 `Option<T>` 等可空类型回退 `Value::Null`，否则报错。
    pub fn take<A: DeserializeOwned>(&mut self, name: &str) -> Result<A, Error> {
        let raw = match self.fields.remove(name) {
            Some(v) => v,
            None => {
                if let Ok(default_none) = serde_json::from_value::<A>(Config::Null) {
                    return Ok(default_none);
                }
                return Err(message(
                    self.service,
                    &self.method,
                    format!("缺参数 `{name}`（对象信封中未提供该字段）"),
                ));
            }
        };
        serde_json::from_value(raw).map_err(|err| {
            message(
                self.service,
                &self.method,
                format!("参数 `{name}` 解不出来: {err}"),
            )
        })
    }
}

/// 校验对象信封形状并开一个游标（0 参数方法也接受 `Null` 或 `{}`）。
pub fn open_object(
    service: &'static str,
    method: &str,
    args: Config,
) -> Result<ObjectEnvelope, Error> {
    match args {
        Config::Object(fields) => Ok(ObjectEnvelope {
            service,
            method: method.to_string(),
            fields,
        }),
        Config::Null => Ok(ObjectEnvelope {
            service,
            method: method.to_string(),
            fields: serde_json::Map::new(),
        }),
        other => Err(message(
            service,
            method,
            format!("参数信封必须是 JSON 对象（或 Null），收到 {other}"),
        )),
    }
}

/// 校验并解出单个 `#[flatten]` DTO 参数。
pub fn open_flatten<A: DeserializeOwned>(
    service: &'static str,
    method: &str,
    args: Config,
    name: &str,
) -> Result<A, Error> {
    serde_json::from_value(args)
        .map_err(|err| message(service, method, format!("参数 `{name}` 解不出来: {err}")))
}

/// 客户端编码单个参数为 JSON。
pub fn encode_arg<T: Serialize>(
    service: &str,
    method: &str,
    name: &str,
    value: T,
) -> Result<Config, Error> {
    serde_json::to_value(value)
        .map_err(|err| message(service, method, format!("参数 `{name}` 无法序列化: {err}")))
}

/// 客户端解码服务返回值。
pub fn decode_reply<T: DeserializeOwned>(
    service: &str,
    method: &str,
    value: Config,
) -> Result<T, Error> {
    serde_json::from_value(value)
        .map_err(|err| protocol_error(service, method, format!("返回值无法反序列化: {err}")))
}

/// 方法返回值 → JSON。
pub fn reply<T: Serialize>(service: &str, method: &str, value: T) -> Result<Config, Error> {
    serde_json::to_value(value)
        .map_err(|err| protocol_error(service, method, format!("返回值无法序列化: {err}")))
}

/// 方法自己的错误（`E: Display`）→ 内核的错误类型。**错误照原话带出去**，不改写。
pub fn returned_error<E: std::fmt::Display>(service: &str, method: &str, err: E) -> Error {
    format!("service \"{service}\" 的方法 \"{method}\" 返回错误: {err}").into()
}

/// 保留错误链的 typed 服务业务错误包装（用于 `E: std::error::Error + Send + Sync + 'static`）。
#[derive(Debug)]
struct ServiceReturnedError<E> {
    message: String,
    source: E,
}

impl<E> std::fmt::Display for ServiceReturnedError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl<E: std::error::Error + 'static> std::error::Error for ServiceReturnedError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// 保留装箱动态错误内层具体类型的包装（用于 `E = cordis_core::Error`）。
#[derive(Debug)]
struct BoxedServiceReturnedError {
    message: String,
    source: Error,
}

impl std::fmt::Display for BoxedServiceReturnedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BoxedServiceReturnedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// `#[cordis::service]` 宏使用的 autoref 特化载体：不收紧 `E: Display` 约束，
/// 同时无损保留 `ErrorPayload`、`cordis_core::Error` 以及任意 `std::error::Error` 的 source 链。
pub struct ErrorAdapter<E>(std::cell::RefCell<Option<E>>);

impl<E> ErrorAdapter<E> {
    pub fn new(err: E) -> Self {
        Self(std::cell::RefCell::new(Some(err)))
    }
}

pub trait IntoServiceErrorPayload {
    fn convert_service_error(&self, service: &str, method: &str) -> Error;
}

impl IntoServiceErrorPayload for &&ErrorAdapter<cordis_core::ErrorPayload> {
    fn convert_service_error(&self, service: &str, method: &str) -> Error {
        let mut payload = self
            .0
            .borrow_mut()
            .take()
            .expect("ErrorAdapter::convert_service_error called once");
        payload.error = format!(
            "service \"{service}\" 的方法 \"{method}\" 返回错误: {}",
            payload.error
        );
        Box::new(payload)
    }
}

impl IntoServiceErrorPayload for &&ErrorAdapter<Error> {
    fn convert_service_error(&self, service: &str, method: &str) -> Error {
        let err = self
            .0
            .borrow_mut()
            .take()
            .expect("ErrorAdapter::convert_service_error called once");
        let message = format!("service \"{service}\" 的方法 \"{method}\" 返回错误: {err}");
        Box::new(BoxedServiceReturnedError {
            message,
            source: err,
        })
    }
}

pub trait IntoServiceStdError {
    fn convert_service_error(&self, service: &str, method: &str) -> Error;
}

impl<E: std::error::Error + Send + Sync + 'static> IntoServiceStdError for &ErrorAdapter<E> {
    fn convert_service_error(&self, service: &str, method: &str) -> Error {
        let err = self
            .0
            .borrow_mut()
            .take()
            .expect("ErrorAdapter::convert_service_error called once");
        let message = format!("service \"{service}\" 的方法 \"{method}\" 返回错误: {err}");
        Box::new(ServiceReturnedError {
            message,
            source: err,
        })
    }
}

pub trait IntoServiceDisplayError {
    fn convert_service_error(&self, service: &str, method: &str) -> Error;
}

impl<E: std::fmt::Display> IntoServiceDisplayError for ErrorAdapter<E> {
    fn convert_service_error(&self, service: &str, method: &str) -> Error {
        let err = self
            .0
            .borrow_mut()
            .take()
            .expect("ErrorAdapter::convert_service_error called once");
        returned_error(service, method, err)
    }
}

/// 方法名不存在：**列出可用方法**（可执行的诊断，与 `Ctx::call_iface` 同一口径，并携带结构化 `ErrorPayload`）。
pub fn unknown_method(service: &str, method: &str, known: &[&str]) -> Error {
    Box::new(
        cordis_core::ErrorPayload::new(format!(
            "service \"{service}\" 没有方法 \"{method}\"；可用方法: {known:?}"
        ))
        .with_code(format!("{service}.bad_request"))
        .with_category("business")
        .with_certainty("not_executed")
        .with_retry("never"),
    )
}

/// 流式方法被 `call_iface`（单值调用）调用时明确报错。
pub fn stream_only_method(service: &str, method: &str) -> Error {
    message(
        service,
        method,
        "流式方法必须通过 call_iface_stream 调用".to_string(),
    )
}

/// 将单值 `call` 返回值包装为“长度 1 的流”（供 `#[cordis::service]` 生成的 `call_stream` 回退分支复用）。
pub fn deliver_single_value_stream(
    value: cordis_core::BoxFuture<cordis_core::Result<Config>>,
    sink: cordis_core::StreamSink,
) -> cordis_core::BoxFuture<cordis_core::Result<()>> {
    Box::pin(async move {
        let value = value.await?;
        match sink.push(value) {
            cordis_core::PushOutcome::Sent => {
                sink.close();
                Ok(())
            }
            _ => Err(Box::new(cordis_core::StreamError::new(
                cordis_core::StreamErrorKind::ClosedBeforeDelivery,
                "流在提供者的返回值送达之前就结束了",
            )) as Error),
        }
    })
}

fn message(service: &str, method: &str, detail: String) -> Error {
    Box::new(
        cordis_core::ErrorPayload::new(format!(
            "service \"{service}\" 的方法 \"{method}\"：{detail}"
        ))
        .with_code(format!("{service}.bad_request"))
        .with_category("business")
        .with_certainty("not_executed")
        .with_retry("never"),
    )
}

fn protocol_error(service: &str, method: &str, detail: String) -> Error {
    Box::new(
        cordis_core::ErrorPayload::new(format!(
            "service \"{service}\" 的方法 \"{method}\"：{detail}"
        ))
        .with_code(format!("{service}.protocol"))
        .with_category("protocol")
        .with_certainty("unknown")
        .with_retry("never"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cordis_core::to_error_payload;

    #[test]
    fn envelope_and_unknown_method_errors_carry_structured_payload() {
        let err = open_object("tools", "execute", serde_json::json!(42))
            .err()
            .unwrap();
        let p = to_error_payload(err.as_ref());
        assert_eq!(p.code, "tools.bad_request");
        assert_eq!(p.category, "business");
        assert_eq!(p.certainty, "not_executed");
        assert_eq!(p.retry, "never");

        let err2 = unknown_method("tools", "nope", &["list", "execute"]);
        let p2 = to_error_payload(err2.as_ref());
        assert_eq!(p2.code, "tools.bad_request");
        assert_eq!(p2.category, "business");
        assert_eq!(p2.certainty, "not_executed");
        assert_eq!(p2.retry, "never");
        assert!(p2.error.contains("nope"));

        let err3 = decode_reply::<u64>("tools", "execute", serde_json::json!("bad")).unwrap_err();
        let p3 = to_error_payload(err3.as_ref());
        assert_eq!(p3.code, "tools.protocol");
        assert_eq!(p3.category, "protocol");
        assert_eq!(p3.certainty, "unknown");
        assert_eq!(p3.retry, "never");
    }
}
