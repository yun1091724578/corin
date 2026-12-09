use crate::context::CallerIdentity;
use crate::dyn_value::{BoxFuture, Config, Disposable, Dyn, Result};
use crate::event::Handler;
use crate::fiber::Fiber;
use crate::sync::Mutex;
use crate::Ctx;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

pub type RealmId = u32;

pub type Check = Arc<dyn Fn(&Dyn) -> bool + Send + Sync>;

pub type ListenerHook =
    Arc<dyn Fn(&Ctx, &str, &Handler, bool, bool) -> Option<Disposable> + Send + Sync>;

pub type GetHook = Arc<dyn Fn(&Ctx, &str) -> Option<Dyn> + Send + Sync>;

pub type SetHook = Arc<dyn Fn(&Ctx, &str, &Dyn) -> Option<Result<()>> + Send + Sync>;

pub type CallAuthHook =
    Arc<dyn Fn(&CallerIdentity, &str, &str) -> std::result::Result<(), String> + Send + Sync>;

#[derive(Default)]
pub(super) struct CallAuthRegistry {
    pub(super) primary: Option<CallAuthHook>,
    pub(super) extra: Vec<(u64, CallAuthHook)>,
}

impl CallAuthRegistry {
    pub(super) fn is_enabled(&self) -> bool {
        self.primary.is_some() || !self.extra.is_empty()
    }

    pub(super) fn snapshot(&self) -> Vec<CallAuthHook> {
        self.primary
            .iter()
            .cloned()
            .chain(self.extra.iter().map(|(_, h)| h.clone()))
            .collect()
    }

    pub(super) fn remove(&mut self, sn: u64) -> Vec<(u64, CallAuthHook)> {
        let (removed, kept) = std::mem::take(&mut self.extra)
            .into_iter()
            .partition(|(entry, _)| *entry == sn);
        self.extra = kept;
        removed
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceInfo {
    pub name: String,
    pub version: u32,
    pub methods: Vec<String>,
}

pub struct Impl {
    pub name: Box<str>,
    pub value: Mutex<Dyn>,
    pub fiber: Weak<Fiber>,
    pub check: Option<Check>,
    pub realm: RealmId,
}

impl Impl {
    pub fn new(
        name: Box<str>,
        value: Dyn,
        fiber: Weak<Fiber>,
        check: Option<Check>,
        realm: RealmId,
    ) -> Self {
        Self {
            name,
            value: Mutex::new(value),
            fiber,
            check,
            realm,
        }
    }

    pub fn get(&self) -> Dyn {
        self.value.lock().clone()
    }

    pub fn provider_uid(&self) -> u64 {
        self.fiber.upgrade().map(|f| f.uid()).unwrap_or(u64::MAX)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Inject(pub Vec<(Box<str>, Config)>);

impl Inject {
    pub fn of(names: &[&str]) -> Self {
        Self(names.iter().map(|n| ((*n).into(), Config::Null)).collect())
    }
    pub fn contains(&self, name: &str) -> bool {
        self.0.iter().any(|(n, _)| &**n == name)
    }
    pub fn with(mut self, name: &str, config: Config) -> Self {
        if let Some(slot) = self.0.iter_mut().find(|(n, _)| &**n == name) {
            slot.1 = config;
        } else {
            self.0.push((name.into(), config));
        }
        self
    }
}

pub type PluginKey = Arc<str>;

pub fn unique_key(name: &str) -> PluginKey {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let sn = COUNTER.fetch_add(1, Ordering::SeqCst);
    Arc::from(format!("{name}#{sn}").as_str())
}

pub trait Plugin: Send + Sync + 'static {
    fn name(&self) -> &str;

    fn key(&self) -> PluginKey {
        Arc::from(self.name())
    }

    fn version(&self) -> Option<&str> {
        None
    }

    fn inject(&self) -> Inject {
        Inject::default()
    }

    fn optional_inject(&self) -> Vec<String> {
        Vec::new()
    }

    fn provision(&self) -> Vec<String> {
        Vec::new()
    }

    fn config_schema(&self) -> Option<String> {
        None
    }

    fn validate(&self, raw: Config) -> std::result::Result<Config, ValidationError> {
        Ok(raw)
    }

    fn volatile_paths(&self) -> Vec<String> {
        Vec::new()
    }

    fn apply_volatile(&self, ctx: &Ctx, values: &[(String, Config)]) -> Result<()> {
        let _ = (ctx, values);
        Ok(())
    }

    fn apply(&self, ctx: Ctx, config: Config) -> BoxFuture<Result<()>>;
}

pub fn with_provision(plugin: Arc<dyn Plugin>, provision: Vec<String>) -> Arc<dyn Plugin> {
    Arc::new(Provisioned {
        inner: plugin,
        provision,
    })
}

pub(super) struct Provisioned {
    pub(super) inner: Arc<dyn Plugin>,
    pub(super) provision: Vec<String>,
}

impl Plugin for Provisioned {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn version(&self) -> Option<&str> {
        self.inner.version()
    }

    fn key(&self) -> PluginKey {
        self.inner.key()
    }

    fn inject(&self) -> Inject {
        self.inner.inject()
    }

    fn optional_inject(&self) -> Vec<String> {
        self.inner.optional_inject()
    }

    fn provision(&self) -> Vec<String> {
        self.provision.clone()
    }

    fn validate(&self, raw: Config) -> std::result::Result<Config, ValidationError> {
        self.inner.validate(raw)
    }

    fn config_schema(&self) -> Option<String> {
        self.inner.config_schema()
    }

    fn volatile_paths(&self) -> Vec<String> {
        self.inner.volatile_paths()
    }

    fn apply_volatile(&self, ctx: &Ctx, values: &[(String, Config)]) -> Result<()> {
        self.inner.apply_volatile(ctx, values)
    }

    fn apply(&self, ctx: Ctx, config: Config) -> BoxFuture<Result<()>> {
        self.inner.apply(ctx, config)
    }
}

pub fn with_optional_inject(
    plugin: Arc<dyn Plugin>,
    optional_inject: Vec<String>,
) -> Arc<dyn Plugin> {
    Arc::new(OptionalInjected {
        inner: plugin,
        optional_inject,
    })
}

pub(super) struct OptionalInjected {
    pub(super) inner: Arc<dyn Plugin>,
    pub(super) optional_inject: Vec<String>,
}

impl Plugin for OptionalInjected {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn version(&self) -> Option<&str> {
        self.inner.version()
    }

    fn key(&self) -> PluginKey {
        self.inner.key()
    }

    fn inject(&self) -> Inject {
        self.inner.inject()
    }

    fn optional_inject(&self) -> Vec<String> {
        self.optional_inject.clone()
    }

    fn provision(&self) -> Vec<String> {
        self.inner.provision()
    }

    fn validate(&self, raw: Config) -> std::result::Result<Config, ValidationError> {
        self.inner.validate(raw)
    }

    fn config_schema(&self) -> Option<String> {
        self.inner.config_schema()
    }

    fn volatile_paths(&self) -> Vec<String> {
        self.inner.volatile_paths()
    }

    fn apply_volatile(&self, ctx: &Ctx, values: &[(String, Config)]) -> Result<()> {
        self.inner.apply_volatile(ctx, values)
    }

    fn apply(&self, ctx: Ctx, config: Config) -> BoxFuture<Result<()>> {
        self.inner.apply(ctx, config)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProvisionReport {
    pub plugin: String,
    pub uid: u64,
    pub declared: Vec<String>,
    pub installed: Vec<String>,
    pub issues: Vec<String>,
}

impl ProvisionReport {
    pub fn is_opaque(&self) -> bool {
        self.declared.is_empty()
    }
}

#[derive(Debug, Clone)]
pub struct ValidationError {
    pub issues: Vec<String>,
}

impl std::fmt::Display for ValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid config:")?;
        for issue in &self.issues {
            write!(f, "\n  - {issue}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ValidationError {}

pub type Validator =
    Arc<dyn Fn(Config) -> std::result::Result<Config, ValidationError> + Send + Sync>;
pub(super) type PluginObserver = Arc<dyn Fn(&Arc<Fiber>) + Send + Sync>;
pub(super) type CommitObserver = Arc<dyn Fn(&Arc<Fiber>, &Config, bool) + Send + Sync>;
pub(super) type NamedRealms = HashMap<(Box<str>, Box<str>), RealmId>;

pub struct FnPlugin {
    pub name: &'static str,
    pub key: PluginKey,
    pub inject: Inject,
    pub validator: Option<Validator>,
    pub f: Arc<dyn Fn(Ctx, Config) -> BoxFuture<Result<()>> + Send + Sync>,
}

impl Plugin for FnPlugin {
    fn name(&self) -> &str {
        self.name
    }
    fn key(&self) -> PluginKey {
        self.key.clone()
    }
    fn inject(&self) -> Inject {
        self.inject.clone()
    }
    fn validate(&self, raw: Config) -> std::result::Result<Config, ValidationError> {
        match &self.validator {
            Some(v) => v(raw),
            None => Ok(raw),
        }
    }
    fn apply(&self, ctx: Ctx, config: Config) -> BoxFuture<Result<()>> {
        (self.f)(ctx, config)
    }
}

pub struct Runtime {
    pub key: PluginKey,
    pub name: String,
    pub plugin: Arc<dyn Plugin>,
    pub fibers: Mutex<Vec<Arc<Fiber>>>,
    pub(crate) retired: AtomicBool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

pub type LogSink = Arc<dyn Fn(Level, &str, &str) + Send + Sync>;
pub(super) type AsyncCommitObserver =
    Arc<dyn Fn(Arc<Fiber>, Config, bool) -> BoxFuture<()> + Send + Sync>;
pub(super) type AsyncPluginObserver = Arc<dyn Fn(Arc<Fiber>) -> BoxFuture<()> + Send + Sync>;

pub(super) type CleanupErrorLog = Mutex<Vec<(u64, crate::fiber::CleanupError)>>;

pub(super) struct CleanupCollector {
    pub(super) root_id: u64,
    pub(super) errors: Weak<CleanupErrorLog>,
}

pub(super) struct BackgroundCleanupEntry {
    pub(super) id: u64,
    pub(super) ancestors: Arc<[u64]>,
    pub(super) fiber_name: String,
    pub(super) fiber_uid: u64,
    pub(super) error: Option<(u64, crate::fiber::CleanupError)>,
}

#[derive(Debug, Clone)]
pub enum ResolveError {
    Inactive(String),
    NoInject(String),
    OutOfRealm(String),
    TypeMismatch {
        name: String,
        expected: &'static str,
    },
}

impl std::fmt::Display for ResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResolveError::Inactive(name) => {
                write!(
                    f,
                    "cannot get required service \"{name}\" in inactive context"
                )
            }
            ResolveError::NoInject(name) => {
                write!(f, "cannot get property \"{name}\" without inject")
            }
            ResolveError::OutOfRealm(name) => {
                write!(f, "cannot get property \"{name}\" across isolate boundary")
            }
            ResolveError::TypeMismatch { name, expected } => {
                write!(
                    f,
                    "cannot use property \"{name}\" as {expected}: value has another type"
                )
            }
        }
    }
}

impl std::error::Error for ResolveError {}
