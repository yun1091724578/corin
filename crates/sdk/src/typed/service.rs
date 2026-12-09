use corin_core::{Config, Error};
use serde::de::DeserializeOwned;
use serde::Serialize;

pub struct Envelope {
    service: &'static str,
    method: String,
    args: std::vec::IntoIter<Config>,
}

impl Envelope {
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

pub struct ObjectEnvelope {
    service: &'static str,
    method: String,
    fields: serde_json::Map<String, Config>,
}

impl ObjectEnvelope {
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

pub fn open_flatten<A: DeserializeOwned>(
    service: &'static str,
    method: &str,
    args: Config,
    name: &str,
) -> Result<A, Error> {
    serde_json::from_value(args)
        .map_err(|err| message(service, method, format!("参数 `{name}` 解不出来: {err}")))
}

pub fn encode_arg<T: Serialize>(
    service: &str,
    method: &str,
    name: &str,
    value: T,
) -> Result<Config, Error> {
    serde_json::to_value(value)
        .map_err(|err| message(service, method, format!("参数 `{name}` 无法序列化: {err}")))
}

pub fn decode_reply<T: DeserializeOwned>(
    service: &str,
    method: &str,
    value: Config,
) -> Result<T, Error> {
    serde_json::from_value(value)
        .map_err(|err| protocol_error(service, method, format!("返回值无法反序列化: {err}")))
}

pub fn reply<T: Serialize>(service: &str, method: &str, value: T) -> Result<Config, Error> {
    serde_json::to_value(value)
        .map_err(|err| protocol_error(service, method, format!("返回值无法序列化: {err}")))
}

pub fn returned_error<E: std::fmt::Display>(service: &str, method: &str, err: E) -> Error {
    format!("service \"{service}\" 的方法 \"{method}\" 返回错误: {err}").into()
}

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

pub struct ErrorAdapter<E>(std::cell::RefCell<Option<E>>);

impl<E> ErrorAdapter<E> {
    pub fn new(err: E) -> Self {
        Self(std::cell::RefCell::new(Some(err)))
    }
}

pub trait IntoServiceErrorPayload {
    fn convert_service_error(&self, service: &str, method: &str) -> Error;
}

impl IntoServiceErrorPayload for &&ErrorAdapter<corin_core::ErrorPayload> {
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

pub fn unknown_method(service: &str, method: &str, known: &[&str]) -> Error {
    Box::new(
        corin_core::ErrorPayload::new(format!(
            "service \"{service}\" 没有方法 \"{method}\"；可用方法: {known:?}"
        ))
        .with_code(format!("{service}.bad_request"))
        .with_category("business")
        .with_certainty("not_executed")
        .with_retry("never"),
    )
}

pub fn stream_only_method(service: &str, method: &str) -> Error {
    message(
        service,
        method,
        "流式方法必须通过 call_iface_stream 调用".to_string(),
    )
}

pub fn deliver_single_value_stream(
    value: corin_core::BoxFuture<corin_core::Result<Config>>,
    sink: corin_core::StreamSink,
) -> corin_core::BoxFuture<corin_core::Result<()>> {
    Box::pin(async move {
        let value = value.await?;
        match sink.push(value) {
            corin_core::PushOutcome::Sent => {
                sink.close();
                Ok(())
            }
            _ => Err(Box::new(corin_core::StreamError::new(
                corin_core::StreamErrorKind::ClosedBeforeDelivery,
                "流在提供者的返回值送达之前就结束了",
            )) as Error),
        }
    })
}

fn message(service: &str, method: &str, detail: String) -> Error {
    Box::new(
        corin_core::ErrorPayload::new(format!(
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
        corin_core::ErrorPayload::new(format!(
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
    use corin_core::to_error_payload;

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
