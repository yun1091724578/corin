use corin_core::{Args, BoxFuture, Config, Ctx, Dyn, Error, ExternValue, Level, Next, Ret};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::marker::PhantomData;

pub fn encode_payload<P: Serialize>(event: &str, payload: &P) -> Result<Dyn, Error> {
    let value = serde_json::to_value(payload).map_err(|err| -> Error {
        format!("事件 \"{event}\" 的载荷无法序列化: {err}").into()
    })?;
    Ok(Dyn::new(ExternValue(value)))
}

pub fn args_or_log<P: Serialize>(ctx: &Ctx, event: &str, payload: &P) -> Option<Args> {
    match encode_payload(event, payload) {
        Ok(encoded) => Some(vec![encoded]),
        Err(err) => {
            ctx.log(Level::Error, &err.to_string());
            None
        }
    }
}

pub fn decode_payload<P: DeserializeOwned>(args: &Args, event: &str) -> Result<P, Error> {
    let raw = args.first().and_then(payload_of).ok_or_else(|| -> Error {
        format!("事件 \"{event}\" 的载荷不是 JSON 信封（`ExternValue`）").into()
    })?;
    serde_json::from_value(raw).map_err(|err| -> Error {
        format!("事件 \"{event}\" 的载荷解不回 typed 形态: {err}").into()
    })
}

pub fn decode_ret<P: DeserializeOwned>(ret: Ret) -> Result<Option<P>, Error> {
    let Some(value) = ret else {
        return Ok(None);
    };
    let raw = payload_of(&value).ok_or_else(|| -> Error {
        "事件返回值不是 JSON 信封（`ExternValue`）".into()
    })?;
    if raw.is_null() {
        return Ok(None);
    }
    serde_json::from_value(raw)
        .map(Some)
        .map_err(|err| -> Error { format!("事件返回值解不回 typed 载荷: {err}").into() })
}

pub struct TypedNext<P> {
    next: Next,
    event: &'static str,
    _marker: PhantomData<fn(P)>,
}

impl<P> TypedNext<P> {
    pub fn new(next: Next, event: &'static str) -> Self {
        Self {
            next,
            event,
            _marker: PhantomData,
        }
    }

    pub fn event(&self) -> &'static str {
        self.event
    }
}

impl<P: Serialize + DeserializeOwned + Send + 'static> TypedNext<P> {
    pub fn call(self, payload: P) -> BoxFuture<Result<Option<P>, Error>> {
        let event = self.event;
        let next = self.next;
        match encode_payload(event, &payload) {
            Ok(encoded) => Box::pin(async move { decode_ret::<P>(next.call(vec![encoded]).await) }),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }
}

fn payload_of(value: &Dyn) -> Option<Config> {
    if let Some(exposed) = value.downcast::<ExternValue>() {
        return Some(exposed.0.clone());
    }
    value.downcast::<Config>().map(|config| (*config).clone())
}
