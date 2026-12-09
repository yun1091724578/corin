use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

pub type ServiceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type Config = serde_json::Value;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;

pub fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "未知的 panic 载荷".to_string()
    }
}

#[derive(Clone)]
pub struct Dyn(Arc<dyn Any + Send + Sync>, Option<Arc<dyn ExternService>>);

impl Dyn {
    pub fn new<T: Any + Send + Sync>(value: T) -> Self {
        Self(Arc::new(value), None)
    }

    pub fn shared<T: Any + Send + Sync>(value: Arc<T>) -> Self {
        Self(value as Arc<dyn Any + Send + Sync>, None)
    }

    pub fn with_adapter(self, adapter: Arc<dyn ExternService>) -> Self {
        Self(self.0, Some(adapter))
    }

    pub fn adapter(&self) -> Option<Arc<dyn ExternService>> {
        match &self.1 {
            Some(adapter) => Some(adapter.clone()),
            None => self
                .0
                .clone()
                .downcast::<IfaceRef>()
                .ok()
                .map(|iface| iface.0.clone()),
        }
    }

    pub fn downcast<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        self.0.clone().downcast::<T>().ok()
    }

    pub fn is<T: Any + Send + Sync>(&self) -> bool {
        self.0.is::<T>()
    }
}

impl std::fmt::Debug for Dyn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Dyn(<dyn>)")
    }
}

#[derive(Clone, Debug)]
pub struct ExternValue(pub Config);

pub trait ExternService: Send + Sync + 'static {
    fn service(&self) -> &str;
    fn version(&self) -> u32;
    fn methods(&self) -> Vec<String>;
    fn has_method(&self, method: &str) -> bool {
        self.methods().iter().any(|known| known == method)
    }
    fn stream_window(&self) -> usize {
        crate::STREAM_WINDOW
    }
    fn is_async_stream(&self) -> bool {
        false
    }
    fn is_method_stream(&self, _method: &str) -> bool {
        self.is_async_stream()
    }
    fn trace_native_calls(&self) -> bool {
        false
    }
    fn track_in_flight_calls(&self) -> bool {
        true
    }
    fn variant_sha256(&self) -> Option<Arc<str>> {
        None
    }
    fn call(
        &self,
        ctx: crate::CallContext,
        method: String,
        args: Config,
    ) -> BoxFuture<Result<Config>>;

    fn call_stream(
        &self,
        ctx: crate::CallContext,
        method: String,
        args: Config,
        sink: crate::StreamSink,
    ) -> BoxFuture<Result<()>> {
        let value = self.call(ctx, method, args);
        Box::pin(async move {
            let value = value.await?;
            match sink.push(value) {
                crate::PushOutcome::Sent => {
                    sink.close();
                    Ok(())
                }
                _ => Err(Box::new(crate::StreamError::new(
                    crate::StreamErrorKind::ClosedBeforeDelivery,
                    "流在提供者的返回值送达之前就结束了",
                )) as Error),
            }
        })
    }
}

pub trait ServiceContract<T: Send + Sync + 'static> {
    fn build_service(value: Arc<T>) -> Arc<dyn ExternService>;
}

#[derive(Clone)]
pub struct IfaceRef(pub Arc<dyn ExternService>);

impl std::fmt::Debug for IfaceRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "IfaceRef({}@{})", self.0.service(), self.0.version())
    }
}

#[derive(Debug, Clone)]
pub struct IfaceVersionMismatch {
    pub service: String,
    pub requested: u32,
    pub offered: u32,
}

impl std::fmt::Display for IfaceVersionMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "service \"{}\" 请求接口版本 {}，但提供方最高只到 {}；\
             接口只能追加方法，请求更高版本意味着该插件是为更新的宿主/提供方编译的",
            self.service, self.requested, self.offered
        )
    }
}

impl std::error::Error for IfaceVersionMismatch {}

pub struct Disposable(Option<Box<dyn FnOnce() -> BoxFuture<()> + Send>>);

impl Disposable {
    pub fn new<F>(f: F) -> Self
    where
        F: FnOnce() -> BoxFuture<()> + Send + 'static,
    {
        Self(Some(Box::new(f)))
    }

    pub fn sync<F>(f: F) -> Self
    where
        F: FnOnce() + Send + 'static,
    {
        Self::new(move || {
            f();
            Box::pin(async {})
        })
    }

    pub fn noop() -> Self {
        Self::sync(|| {})
    }

    pub async fn run(self) {
        if let Some(f) = self.0 {
            crate::sync::enter_foreign();
            f().await
        }
    }
}

impl std::fmt::Debug for Disposable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Disposable")
    }
}

pub fn group(items: Vec<Disposable>) -> Disposable {
    Disposable::new(move || {
        Box::pin(async move {
            for item in items.into_iter().rev() {
                item.run().await;
            }
        })
    })
}
