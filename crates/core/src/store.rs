use crate::context::{CallerIdentity, MethodUnauthorized};
use crate::dyn_value::{BoxFuture, Config, Disposable, Dyn, Result};
use crate::event::{self, Args, Filter, Handler, Hook, Mode, Ret};
use crate::fiber::Fiber;
use crate::trace::{TraceRecord, TraceSink};
use crate::{Context, Ctx};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

pub type RealmId = u32;

pub type Check = Arc<dyn Fn(&Dyn) -> bool + Send + Sync>;

pub type ListenerHook =
    Arc<dyn Fn(&Ctx, &str, &Handler, bool, bool) -> Option<Disposable> + Send + Sync>;

pub type GetHook = Arc<dyn Fn(&Ctx, &str) -> Option<Dyn> + Send + Sync>;

pub type SetHook = Arc<dyn Fn(&Ctx, &str, &Dyn) -> Option<Result<()>> + Send + Sync>;

pub type CallAuthHook =
    Arc<dyn Fn(&CallerIdentity, &str, &str) -> std::result::Result<(), String> + Send + Sync>;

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
        self.value.lock().unwrap().clone()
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

struct Provisioned {
    inner: Arc<dyn Plugin>,
    provision: Vec<String>,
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

struct OptionalInjected {
    inner: Arc<dyn Plugin>,
    optional_inject: Vec<String>,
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
type PluginObserver = Arc<dyn Fn(&Arc<Fiber>) + Send + Sync>;
type CommitObserver = Arc<dyn Fn(&Arc<Fiber>, &Config, bool) + Send + Sync>;
type NamedRealms = HashMap<(Box<str>, Box<str>), RealmId>;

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
type AsyncCommitObserver = Arc<dyn Fn(Arc<Fiber>, Config, bool) -> BoxFuture<()> + Send + Sync>;
type AsyncPluginObserver = Arc<dyn Fn(Arc<Fiber>) -> BoxFuture<()> + Send + Sync>;

type CleanupErrorLog = Mutex<Vec<(u64, crate::fiber::CleanupError)>>;

struct CleanupCollector {
    root_id: u64,
    errors: Weak<CleanupErrorLog>,
}

struct BackgroundCleanupEntry {
    id: u64,
    ancestors: Arc<[u64]>,
    fiber_name: String,
    fiber_uid: u64,
    error: Option<(u64, crate::fiber::CleanupError)>,
}

pub struct Store {
    impls: Mutex<HashMap<RealmId, Arc<Impl>>>,
    realms: Mutex<HashMap<Box<str>, RealmId>>,
    runtimes: Mutex<Vec<Arc<Runtime>>>,
    pub(crate) dependency_lock: Mutex<()>,
    hooks: Mutex<HashMap<Box<str>, Vec<Arc<Hook>>>>,
    root_fiber: Mutex<Option<Weak<Fiber>>>,
    plugin_observers: Mutex<Vec<(u64, PluginObserver)>>,
    async_plugin_dispose_observers: Mutex<Vec<(u64, AsyncPluginObserver)>>,
    commit_observers: Mutex<Vec<(u64, CommitObserver)>>,
    async_commit_observers: Mutex<Vec<(u64, AsyncCommitObserver)>>,
    has_listener_hooks: AtomicBool,
    listener_hooks: Mutex<Vec<(u64, ListenerHook)>>,
    has_get_hooks: AtomicBool,
    get_hooks: Mutex<Vec<(u64, GetHook)>>,
    has_set_hooks: AtomicBool,
    set_hooks: Mutex<Vec<(u64, SetHook)>>,
    named_realms: Mutex<NamedRealms>,
    next_realm: AtomicU32,
    hook_sn: AtomicU64,
    observer_sn: AtomicU64,
    fiber_sn: AtomicU64,
    log_sink: Mutex<LogSink>,
    trace_sink: OnceLock<Arc<dyn TraceSink>>,
    has_call_auth: AtomicBool,
    call_auth_hook: Mutex<Option<CallAuthHook>>,
    call_auth_hooks: Mutex<Vec<(u64, CallAuthHook)>>,
    has_call_interceptors: AtomicBool,
    call_interceptors: Mutex<Vec<(u64, Arc<dyn crate::CallInterceptor>)>>,
    next_native_call_id: AtomicU64,
    lifecycle_policy: Mutex<crate::fiber::LifecyclePolicy>,
    cleanup_collectors: Mutex<Vec<CleanupCollector>>,
    cleanup_error_sn: AtomicU64,
    background_cleanups: Mutex<Vec<BackgroundCleanupEntry>>,
    background_cleanup_sn: AtomicU64,
    background_cleanup_notify: tokio::sync::Notify,
    extensions: Mutex<HashMap<std::any::TypeId, Arc<dyn std::any::Any + Send + Sync>>>,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Store {
    pub fn new() -> Self {
        let store = Self {
            impls: Mutex::new(HashMap::new()),
            realms: Mutex::new(HashMap::new()),
            runtimes: Mutex::new(Vec::new()),
            dependency_lock: Mutex::new(()),
            hooks: Mutex::new(HashMap::new()),
            root_fiber: Mutex::new(None),
            plugin_observers: Mutex::new(Vec::new()),
            async_plugin_dispose_observers: Mutex::new(Vec::new()),
            commit_observers: Mutex::new(Vec::new()),
            async_commit_observers: Mutex::new(Vec::new()),
            has_listener_hooks: AtomicBool::new(false),
            listener_hooks: Mutex::new(Vec::new()),
            has_get_hooks: AtomicBool::new(false),
            get_hooks: Mutex::new(Vec::new()),
            has_set_hooks: AtomicBool::new(false),
            set_hooks: Mutex::new(Vec::new()),
            named_realms: Mutex::new(HashMap::new()),
            next_realm: AtomicU32::new(1),
            hook_sn: AtomicU64::new(1),
            observer_sn: AtomicU64::new(1),
            fiber_sn: AtomicU64::new(1),
            log_sink: Mutex::new(Arc::new(|level, name, msg| {
                eprintln!("[{level:?}] {name}: {msg}");
            })),
            trace_sink: OnceLock::new(),
            has_call_auth: AtomicBool::new(false),
            call_auth_hook: Mutex::new(None),
            call_auth_hooks: Mutex::new(Vec::new()),
            has_call_interceptors: AtomicBool::new(false),
            call_interceptors: Mutex::new(Vec::new()),
            next_native_call_id: AtomicU64::new(1),
            lifecycle_policy: Mutex::new(crate::fiber::LifecyclePolicy::default()),
            cleanup_collectors: Mutex::new(Vec::new()),
            cleanup_error_sn: AtomicU64::new(1),
            background_cleanups: Mutex::new(Vec::new()),
            background_cleanup_sn: AtomicU64::new(1),
            background_cleanup_notify: tokio::sync::Notify::new(),
            extensions: Mutex::new(HashMap::new()),
        };
        store
    }

    pub fn set_log_sink(&self, sink: LogSink) {
        let old = std::mem::replace(&mut *self.log_sink.lock().unwrap(), sink);
        drop(old);
    }

    pub fn set_lifecycle_policy(
        &self,
        policy: crate::fiber::LifecyclePolicy,
    ) -> std::result::Result<(), String> {
        policy.validate()?;
        *self.lifecycle_policy.lock().unwrap() = policy;
        Ok(())
    }

    pub fn lifecycle_policy(&self) -> crate::fiber::LifecyclePolicy {
        *self.lifecycle_policy.lock().unwrap()
    }

    pub fn set_extension<T: Send + Sync + 'static>(&self, value: T) {
        let old = self
            .extensions
            .lock()
            .unwrap()
            .insert(std::any::TypeId::of::<T>(), Arc::new(value));
        drop(old);
    }

    pub fn remove_extension<T: Send + Sync + 'static>(&self) {
        let old = self
            .extensions
            .lock()
            .unwrap()
            .remove(&std::any::TypeId::of::<T>());
        drop(old);
    }

    pub fn extension<T: Clone + Send + Sync + 'static>(&self) -> Option<T> {
        self.extensions
            .lock()
            .unwrap()
            .get(&std::any::TypeId::of::<T>())
            .and_then(|v| v.downcast_ref::<T>())
            .cloned()
    }

    pub(crate) fn set_call_auth_hook(&self, hook: Option<CallAuthHook>) {
        let old = {
            let mut slot = self.call_auth_hook.lock().unwrap();
            let old = std::mem::replace(&mut *slot, hook);
            let has_extra = !self.call_auth_hooks.lock().unwrap().is_empty();
            let enabled = slot.is_some() || has_extra;
            self.has_call_auth.store(enabled, Ordering::Release);
            old
        };
        drop(old);
    }

    pub(crate) fn add_call_auth_hook(self: &Arc<Self>, hook: CallAuthHook) -> Disposable {
        let sn = self.observer_sn.fetch_add(1, Ordering::SeqCst);
        {
            let mut hooks = self.call_auth_hooks.lock().unwrap();
            hooks.push((sn, hook));
            self.has_call_auth.store(true, Ordering::Release);
        }
        let store = Arc::clone(self);
        Disposable::sync(move || {
            let removed = {
                let mut hooks = store.call_auth_hooks.lock().unwrap();
                let mut out = Vec::new();
                let mut i = 0;
                while i < hooks.len() {
                    if hooks[i].0 == sn {
                        out.push(hooks.remove(i));
                    } else {
                        i += 1;
                    }
                }
                let has_primary = store.call_auth_hook.lock().unwrap().is_some();
                store
                    .has_call_auth
                    .store(has_primary || !hooks.is_empty(), Ordering::Release);
                out
            };
            drop(removed);
        })
    }

    pub fn has_call_auth_hook(&self) -> bool {
        self.has_call_auth.load(Ordering::Acquire)
    }

    pub(crate) fn add_call_interceptor(
        self: &Arc<Self>,
        interceptor: Arc<dyn crate::CallInterceptor>,
    ) -> crate::Disposable {
        let id = self.hook_sn.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.call_interceptors.lock().unwrap();
            guard.push((id, interceptor));
            self.has_call_interceptors.store(true, Ordering::Release);
        }
        let store = Arc::downgrade(self);
        crate::Disposable::new(move || {
            Box::pin(async move {
                if let Some(store) = store.upgrade() {
                    let mut guard = store.call_interceptors.lock().unwrap();
                    guard.retain(|(entry_id, _)| *entry_id != id);
                    store
                        .has_call_interceptors
                        .store(!guard.is_empty(), Ordering::Release);
                }
            })
        })
    }

    pub(crate) fn has_call_interceptors(&self) -> bool {
        self.has_call_interceptors.load(Ordering::Acquire)
    }

    pub(crate) fn call_interceptors_snapshot(&self) -> Vec<Arc<dyn crate::CallInterceptor>> {
        self.call_interceptors
            .lock()
            .unwrap()
            .iter()
            .map(|(_, interceptor)| Arc::clone(interceptor))
            .collect()
    }

    pub(crate) fn alloc_native_call_id(&self) -> u64 {
        const NATIVE_CALL_ID_BIT: u64 = 1u64 << 63;
        let seq = self.next_native_call_id.fetch_add(1, Ordering::Relaxed) & !NATIVE_CALL_ID_BIT;
        let non_zero = if seq == 0 { 1 } else { seq };
        NATIVE_CALL_ID_BIT | non_zero
    }

    pub fn authorize_call(
        &self,
        caller: &CallerIdentity,
        service: &str,
        method: &str,
    ) -> std::result::Result<(), Box<MethodUnauthorized>> {
        if !self.has_call_auth.load(Ordering::Acquire) {
            return Ok(());
        }
        let primary = self.call_auth_hook.lock().unwrap().clone();
        let extras: Vec<CallAuthHook> = self
            .call_auth_hooks
            .lock()
            .unwrap()
            .iter()
            .map(|(_, h)| h.clone())
            .collect();
        for hook in primary.into_iter().chain(extras) {
            let decision = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook(caller, service, method)
            }));
            match decision {
                Ok(Ok(())) => {}
                Ok(Err(reason)) => {
                    return Err(Box::new(MethodUnauthorized {
                        caller: caller.clone(),
                        service: service.to_string(),
                        method: method.to_string(),
                        reason,
                    }));
                }
                Err(payload) => {
                    return Err(Box::new(MethodUnauthorized {
                        caller: caller.clone(),
                        service: service.to_string(),
                        method: method.to_string(),
                        reason: format!(
                            "调用授权策略执行 panic（fail-closed）: {}",
                            crate::panic_message(&*payload)
                        ),
                    }));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn next_cleanup_error_seq(&self) -> u64 {
        self.cleanup_error_sn.fetch_add(1, Ordering::SeqCst)
    }

    pub(crate) fn attach_cleanup_collector(&self, root_id: u64, errors: Weak<CleanupErrorLog>) {
        let mut collectors = self.cleanup_collectors.lock().unwrap();
        collectors.retain(|entry| entry.errors.strong_count() > 0);
        collectors.push(CleanupCollector { root_id, errors });
    }

    pub(crate) fn broadcast_cleanup_error(
        &self,
        ancestors: &[u64],
        seq: u64,
        error: &crate::fiber::CleanupError,
    ) {
        let targets: Vec<Arc<CleanupErrorLog>> = {
            let mut collectors = self.cleanup_collectors.lock().unwrap();
            collectors.retain(|entry| entry.errors.strong_count() > 0);
            collectors
                .iter()
                .filter(|entry| ancestors.contains(&entry.root_id))
                .filter_map(|entry| entry.errors.upgrade())
                .collect()
        };
        for target in targets {
            target.lock().unwrap().push((seq, error.clone()));
        }
    }

    pub(crate) fn register_background_cleanup(
        self: &Arc<Self>,
        ancestors: Arc<[u64]>,
        fiber_name: String,
        fiber_uid: u64,
        error: Option<(u64, crate::fiber::CleanupError)>,
    ) -> crate::fiber::BackgroundCleanupGuard {
        let id = self.background_cleanup_sn.fetch_add(1, Ordering::SeqCst);
        self.background_cleanups
            .lock()
            .unwrap()
            .push(BackgroundCleanupEntry {
                id,
                ancestors,
                fiber_name,
                fiber_uid,
                error,
            });
        crate::fiber::BackgroundCleanupGuard::new(Arc::clone(self), id)
    }

    pub(crate) fn set_background_cleanup_error(
        &self,
        id: u64,
        seq: u64,
        error: crate::fiber::CleanupError,
    ) {
        let mut list = self.background_cleanups.lock().unwrap();
        if let Some(entry) = list.iter_mut().find(|entry| entry.id == id) {
            entry.error = Some((seq, error));
        }
    }

    pub(crate) fn finish_background_cleanup(&self, id: u64) {
        {
            let mut list = self.background_cleanups.lock().unwrap();
            list.retain(|entry| entry.id != id);
        }
        self.background_cleanup_notify.notify_waiters();
    }

    pub fn pending_background_cleanups(&self) -> usize {
        self.background_cleanups.lock().unwrap().len()
    }

    pub(crate) fn pending_background_cleanups_under(&self, root_id: u64) -> usize {
        self.background_cleanups
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.ancestors.contains(&root_id))
            .count()
    }

    pub(crate) fn background_cleanups_snapshot_under(
        &self,
        root_id: u64,
    ) -> (usize, Vec<(u64, crate::fiber::CleanupError)>) {
        let list = self.background_cleanups.lock().unwrap();
        let mut count = 0usize;
        let mut errors = Vec::new();
        for entry in list
            .iter()
            .filter(|entry| entry.ancestors.contains(&root_id))
        {
            count += 1;
            if let Some((seq, err)) = &entry.error {
                errors.push((*seq, err.clone()));
            } else {
                errors.push((
                    0,
                    crate::fiber::CleanupError {
                        fiber: entry.fiber_name.clone(),
                        uid: entry.fiber_uid,
                        kind: crate::fiber::CleanupErrorKind::Timeout,
                        message: format!(
                            "fiber `{}#{}` 仍有后台清理任务尚未完成",
                            entry.fiber_name, entry.fiber_uid
                        ),
                    },
                ));
            }
        }
        (count, errors)
    }

    pub async fn wait_background_cleanups(&self) {
        loop {
            let notified = self.background_cleanup_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.pending_background_cleanups() == 0 {
                return;
            }
            notified.await;
        }
    }

    pub(crate) async fn wait_background_cleanups_except(&self, skip_id: u64) {
        loop {
            let notified = self.background_cleanup_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let remaining = self
                .background_cleanups
                .lock()
                .unwrap()
                .iter()
                .filter(|entry| entry.id != skip_id)
                .count();
            if remaining == 0 {
                return;
            }
            notified.await;
        }
    }

    pub(crate) async fn wait_background_cleanups_under(&self, root_id: u64) {
        loop {
            let notified = self.background_cleanup_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.pending_background_cleanups_under(root_id) == 0 {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn install_trace_sink(&self, sink: Arc<dyn TraceSink>) -> bool {
        self.trace_sink.set(sink).is_ok()
    }

    pub fn has_trace_sink(&self) -> bool {
        self.trace_sink.get().is_some()
    }

    pub fn record_trace(&self, record: TraceRecord) {
        if let Some(sink) = self.trace_sink.get() {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                sink.record(record);
            }))
            .is_err()
            {
                eprintln!("[corin] trace sink 在记录时 panic（已截获并丢弃该条记录）");
            }
        }
    }

    pub fn log(&self, level: Level, name: &str, message: &str) {
        let sink = self.log_sink.lock().unwrap().clone();
        sink(level, name, message);
    }

    pub fn next_fiber_uid(&self) -> u64 {
        self.fiber_sn.fetch_add(1, Ordering::SeqCst)
    }

    pub fn alloc_realm(&self) -> RealmId {
        self.next_realm.fetch_add(1, Ordering::SeqCst)
    }

    pub fn named_realm(&self, name: &str, label: &str) -> RealmId {
        let mut realms = self.named_realms.lock().unwrap();
        if let Some(realm) = realms.get(&(name.into(), label.into())) {
            return *realm;
        }
        let realm = self.next_realm.fetch_add(1, Ordering::SeqCst);
        realms.insert((name.into(), label.into()), realm);
        realm
    }

    pub fn named_realm_count(&self) -> usize {
        self.named_realms.lock().unwrap().len()
    }

    pub fn default_realm_count(&self) -> usize {
        self.realms.lock().unwrap().len()
    }

    pub fn lookup(&self, realm: RealmId) -> Option<Arc<Impl>> {
        self.impls.lock().unwrap().get(&realm).cloned()
    }

    pub(crate) fn default_realm(&self, name: &str) -> RealmId {
        let mut realms = self.realms.lock().unwrap();
        if let Some(realm) = realms.get(name) {
            return *realm;
        }
        let realm = self.next_realm.fetch_add(1, Ordering::SeqCst);
        realms.insert(name.into(), realm);
        realm
    }

    pub(crate) fn lookup_visible(&self, ctx: &Ctx, name: &str) -> Option<Arc<Impl>> {
        let realm = ctx
            .isolate
            .get(name)
            .copied()
            .or_else(|| self.realms.lock().unwrap().get(name).copied())?;
        self.lookup(realm)
    }

    pub(crate) fn related_service_keys(&self, missing: &str) -> Vec<String> {
        let base = missing.split('@').next().unwrap_or(missing);
        let mut keys: Vec<String> = self
            .impls
            .lock()
            .unwrap()
            .values()
            .map(|impl_| impl_.name.to_string())
            .filter(|key| key.as_str() == missing || key.split('@').next() == Some(base))
            .collect();
        keys.sort();
        keys.dedup();
        keys
    }

    pub(crate) fn visible_keys(&self, ctx: &Ctx, candidates: &[String]) -> Vec<String> {
        candidates
            .iter()
            .filter(|key| self.lookup_visible(ctx, key).is_some())
            .cloned()
            .collect()
    }

    pub fn on_plugin<F>(self: &Arc<Self>, ctx: &Ctx, observer: F) -> crate::Disposable
    where
        F: Fn(&Arc<Fiber>) + Send + Sync + 'static,
    {
        let store = self.clone();
        let observer: PluginObserver = Arc::new(observer);
        ctx.fiber().effect(move |_| {
            let sn = store.observer_sn.fetch_add(1, Ordering::SeqCst);
            store.plugin_observers.lock().unwrap().push((sn, observer));
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = remove_by_sn(&store2.plugin_observers, sn);
                drop(removed);
            })
        })
    }

    pub fn on_commit<F>(self: &Arc<Self>, ctx: &Ctx, observer: F) -> crate::Disposable
    where
        F: Fn(&Arc<Fiber>, &Config, bool) + Send + Sync + 'static,
    {
        let store = self.clone();
        let observer: CommitObserver = Arc::new(observer);
        ctx.fiber().effect(move |_| {
            let sn = store.observer_sn.fetch_add(1, Ordering::SeqCst);
            store.commit_observers.lock().unwrap().push((sn, observer));
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = remove_by_sn(&store2.commit_observers, sn);
                drop(removed);
            })
        })
    }

    pub fn on_commit_async<F>(self: &Arc<Self>, ctx: &Ctx, observer: F) -> crate::Disposable
    where
        F: Fn(Arc<Fiber>, Config, bool) -> BoxFuture<()> + Send + Sync + 'static,
    {
        let store = self.clone();
        let observer: AsyncCommitObserver = Arc::new(observer);
        ctx.fiber().effect(move |_| {
            let sn = store.observer_sn.fetch_add(1, Ordering::SeqCst);
            store
                .async_commit_observers
                .lock()
                .unwrap()
                .push((sn, observer));
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = remove_by_sn(&store2.async_commit_observers, sn);
                drop(removed);
            })
        })
    }

    pub fn on_plugin_dispose_async<F>(self: &Arc<Self>, ctx: &Ctx, observer: F) -> crate::Disposable
    where
        F: Fn(Arc<Fiber>) -> BoxFuture<()> + Send + Sync + 'static,
    {
        let store = self.clone();
        let observer: AsyncPluginObserver = Arc::new(observer);
        ctx.fiber().effect(move |_| {
            let sn = store.observer_sn.fetch_add(1, Ordering::SeqCst);
            store
                .async_plugin_dispose_observers
                .lock()
                .unwrap()
                .push((sn, observer));
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = remove_by_sn(&store2.async_plugin_dispose_observers, sn);
                drop(removed);
            })
        })
    }

    pub(crate) fn fire_plugin(&self, fiber: &Arc<Fiber>) {
        let observers: Vec<_> = self
            .plugin_observers
            .lock()
            .unwrap()
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            observer(fiber);
        }
    }

    pub(crate) async fn fire_plugin_dispose_async(&self, fiber: &Arc<Fiber>) {
        let observers: Vec<_> = self
            .async_plugin_dispose_observers
            .lock()
            .unwrap()
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            let fut = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                observer(fiber.clone())
            })) {
                Ok(fut) => fut,
                Err(payload) => {
                    let msg = format!(
                        "on_plugin_dispose_async 观察者构造阶段 panic: {}",
                        crate::panic_message(&*payload)
                    );
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        self.log(Level::Error, &fiber.name(), &msg);
                    }));
                    continue;
                }
            };
            if let Err(payload) = crate::fiber::CatchPanic::new(fut).await {
                let msg = format!(
                    "on_plugin_dispose_async 观察者 panic: {}",
                    crate::panic_message(&*payload)
                );
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.log(Level::Error, &fiber.name(), &msg);
                }));
            }
        }
    }

    pub(crate) fn fire_commit(&self, fiber: &Arc<Fiber>, config: &Config, no_save: bool) {
        let observers: Vec<_> = self
            .commit_observers
            .lock()
            .unwrap()
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            observer(fiber, config, no_save);
        }
    }

    pub(crate) async fn fire_commit_async(
        &self,
        fiber: &Arc<Fiber>,
        config: &Config,
        no_save: bool,
    ) {
        let observers: Vec<_> = self
            .async_commit_observers
            .lock()
            .unwrap()
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            observer(fiber.clone(), config.clone(), no_save).await;
        }
    }

    pub(crate) fn builtin_hook(
        &self,
        ctx: &Ctx,
        name: &str,
        handler: Handler,
        global: bool,
        prepend: bool,
    ) {
        let sn = self.hook_sn.fetch_add(1, Ordering::SeqCst);
        let hook = Arc::new(event::owned_weak(ctx, handler, global, sn));
        let mut hooks = self.hooks.lock().unwrap();
        let list = hooks.entry(name.into()).or_default();
        if prepend {
            list.insert(0, hook);
        } else {
            list.push(hook);
        }
    }

    pub fn realm_of(&self, ctx: &Context, name: &str) -> RealmId {
        if let Some(realm) = ctx.isolate.get(name) {
            return *realm;
        }
        let mut realms = self.realms.lock().unwrap();
        if let Some(realm) = realms.get(name) {
            return *realm;
        }
        let realm = self.next_realm.fetch_add(1, Ordering::SeqCst);
        realms.insert(name.into(), realm);
        realm
    }

    pub fn resolve(&self, ctx: &Ctx, name: &str) -> std::result::Result<Dyn, ResolveError> {
        self.resolve_with_owner(ctx, name).map(|(value, _)| value)
    }

    pub(crate) fn resolve_with_owner(
        &self,
        ctx: &Ctx,
        name: &str,
    ) -> std::result::Result<(Dyn, Option<Arc<Fiber>>), ResolveError> {
        let initial_fiber = match ctx.fiber_opt() {
            Some(fiber) => {
                if fiber.state() == crate::fiber::FiberState::Disposed {
                    return Err(ResolveError::Inactive(name.into()));
                }
                if fiber.runtime.is_none() {
                    return self
                        .try_get_with_owner(ctx, name, false)
                        .ok_or_else(|| ResolveError::NoInject(name.into()));
                }
                fiber
            }
            None => {
                if ctx.has_attached_fiber() {
                    return Err(ResolveError::Inactive(name.into()));
                }
                return self
                    .try_get_with_owner(ctx, name, false)
                    .ok_or_else(|| ResolveError::NoInject(name.into()));
            }
        };
        if self.has_get_hooks.load(Ordering::Acquire) {
            let get_hooks: Vec<GetHook> = self
                .get_hooks
                .lock()
                .unwrap()
                .iter()
                .map(|(_, h)| h.clone())
                .collect();
            for hook in get_hooks {
                if let Some(value) = hook(ctx, name) {
                    return Ok((value, None));
                }
            }
        }
        if initial_fiber.declares_optional_inject(name) && !initial_fiber.declares_inject(name) {
            return self
                .try_get_with_owner(ctx, name, true)
                .ok_or_else(|| ResolveError::Inactive(name.into()));
        }
        let realm = self.realm_of(ctx, name);
        let mut fiber = initial_fiber;
        loop {
            if let Some(impl_) = fiber.committed(name, realm) {
                let owner = impl_.fiber.upgrade();
                return Ok((impl_.get(), owner));
            }
            if fiber.declares_inject(name) {
                return Err(ResolveError::Inactive(name.into()));
            }
            if fiber.declares_optional_inject(name) {
                return self
                    .try_get_with_owner(ctx, name, true)
                    .ok_or_else(|| ResolveError::Inactive(name.into()));
            }
            if fiber.runtime.is_none() {
                return Err(ResolveError::NoInject(name.into()));
            }
            let Some(parent) = fiber.parent_ctx() else {
                return Err(ResolveError::NoInject(name.into()));
            };
            if self.realm_of(&parent, name) != realm {
                return Err(ResolveError::OutOfRealm(name.into()));
            }
            match parent.fiber_opt() {
                Some(next) => fiber = next,
                None => return Err(ResolveError::NoInject(name.into())),
            }
        }
    }

    pub fn try_get(&self, ctx: &Ctx, name: &str, strict: bool) -> Option<Dyn> {
        self.try_get_with_owner(ctx, name, strict)
            .map(|(value, _)| value)
    }

    fn try_get_with_owner(
        &self,
        ctx: &Ctx,
        name: &str,
        strict: bool,
    ) -> Option<(Dyn, Option<Arc<Fiber>>)> {
        if let Some(caller_fiber) = ctx.fiber_opt() {
            if caller_fiber.state() == crate::fiber::FiberState::Disposed {
                return None;
            }
        } else if ctx.has_attached_fiber() {
            return None;
        }
        let realm = self.realm_of(ctx, name);
        let impl_ = self.impls.lock().unwrap().get(&realm).cloned()?;
        let owner_fiber = impl_.fiber.upgrade();
        if strict {
            let active = owner_fiber
                .as_ref()
                .map(|f| f.state() == crate::fiber::FiberState::Active)
                .unwrap_or(false);
            if !active {
                return None;
            }
        }
        if let Some(check) = impl_.check.clone() {
            let value = impl_.get();
            let passed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check(&value)))
                .unwrap_or(false);
            if !passed {
                return None;
            }
        }
        Some((impl_.get(), owner_fiber))
    }

    pub fn provide(
        self: &Arc<Self>,
        ctx: &Ctx,
        name: &str,
        value: Dyn,
        check: Option<Check>,
    ) -> Result<Disposable> {
        let Some(fiber) = ctx.fiber_opt() else {
            return Err(format!("cannot provide service \"{name}\" on inactive context").into());
        };
        let store = Arc::clone(self);
        let ctx_in = ctx.clone();
        let name_owned: Box<str> = name.into();
        let fiber_for_setup = fiber.clone();
        let disposable = fiber.effect_result(move |_| {
            let ctx = ctx_in;
            let realm = store.realm_of(&ctx, &name_owned);
            let impl_ = Arc::new(Impl::new(
                name_owned.clone(),
                value,
                Arc::downgrade(&fiber_for_setup),
                check,
                realm,
            ));
            {
                let mut impls = store.impls.lock().unwrap();
                if let Some(prev) = impls.get(&realm) {
                    let provider = prev
                        .fiber
                        .upgrade()
                        .map(|fiber| format!("<{}#{}>", fiber.name(), fiber.uid()))
                        .unwrap_or_else(|| "<已卸载的提供者>".to_string());
                    return Err(format!("service \"{name_owned}\" 已被 {provider} 注册").into());
                }
                impls.insert(realm, impl_.clone());
            }
            fiber_for_setup.set_dep(name_owned.clone(), impl_.clone());
            fiber_for_setup.committed_insert(name_owned.clone(), impl_.clone());
            let store2 = Arc::clone(&store);
            let hook_ctx2 = event::HookCtx::from_ctx(&ctx);
            let name2 = name_owned.clone();
            Ok(Disposable::new(move || {
                Box::pin(async move {
                    let removed = { store2.impls.lock().unwrap().remove(&realm) };
                    drop(removed);
                    let Some(ctx2) = hook_ctx2.upgrade() else {
                        return;
                    };
                    let dependents = store2.notify(&[&name2], &ctx2, true);
                    let provider_fiber = ctx2.fiber_opt();
                    let provider_tearing_down = provider_fiber.as_ref().is_none_or(|p| {
                        p.is_disposed() || p.state() == crate::fiber::FiberState::Unloading
                    });
                    let skip_all_after_drain_timeout = provider_tearing_down
                        && provider_fiber
                            .as_ref()
                            .is_some_and(|p| p.unload_drain_timed_out());
                    if !skip_all_after_drain_timeout {
                        let mut to_wait: Vec<Arc<Fiber>> = Vec::new();
                        let mut seen: std::collections::HashSet<u64> =
                            std::collections::HashSet::new();
                        for fiber in dependents {
                            if provider_fiber
                                .as_ref()
                                .is_some_and(|provider| Arc::ptr_eq(provider, &fiber))
                            {
                                continue;
                            }
                            if fiber.is_cycle_blocked(&name2) {
                                continue;
                            }
                            if let Some(provider) = &provider_fiber {
                                if let Some(cycle) = provider.detect_teardown_wait_cycle(&fiber) {
                                    match cycle {
                                        crate::fiber::TeardownWaitCycle::Ancestor(ancestor) => {
                                            provider.warn_ancestor_consumer(&ancestor);
                                        }
                                        crate::fiber::TeardownWaitCycle::CrossSubtree(blocking) => {
                                            provider.warn_teardown_cycle(&blocking);
                                        }
                                    }
                                    continue;
                                }
                            }
                            if provider_tearing_down
                                && (fiber.is_disposed()
                                    || fiber.state() == crate::fiber::FiberState::Unloading)
                            {
                                continue;
                            }
                            if seen.insert(fiber.fiber_id()) {
                                to_wait.push(fiber);
                            }
                        }
                        let drain_budget = store2
                            .lifecycle_policy()
                            .drain_timeout_ms
                            .map(std::time::Duration::from_millis);
                        let deadline = drain_budget
                            .filter(|_| tokio::runtime::Handle::try_current().is_ok())
                            .map(|limit| tokio::time::Instant::now() + limit);
                        match deadline {
                            None => {
                                for fiber in to_wait {
                                    if fiber.is_disposed() {
                                        fiber.wait_disposed().await;
                                    } else {
                                        fiber.settle().await;
                                    }
                                }
                            }
                            Some(deadline) => {
                                let mut iter = to_wait.into_iter();
                                while let Some(fiber) = iter.next() {
                                    let mut wait_fut: BoxFuture<()> = if fiber.is_disposed() {
                                        let target = fiber.clone();
                                        Box::pin(async move { target.wait_disposed().await })
                                    } else {
                                        fiber.settle()
                                    };
                                    if tokio::time::timeout_at(deadline, &mut wait_fut)
                                        .await
                                        .is_err()
                                    {
                                        let rest: Vec<Arc<Fiber>> = iter.collect();
                                        let budget_ms =
                                            drain_budget.map(|d| d.as_millis()).unwrap_or(0);
                                        let reason = format!(
                                            "等待依赖者 <{}#{}> 卸载超时（预算 {budget_ms} ms，仍有 {} 个依赖者在后台清理）",
                                            fiber.name(),
                                            fiber.fiber_id(),
                                            rest.len() + 1
                                        );
                                        if let Some(provider) = &provider_fiber {
                                            provider.record_cleanup_error(
                                                crate::fiber::CleanupErrorKind::Timeout,
                                                reason.clone(),
                                            );
                                            store2.log(Level::Error, &provider.name(), &reason);
                                        } else {
                                            store2.log(Level::Error, &name2, &reason);
                                        }
                                        if let Ok(handle) = tokio::runtime::Handle::try_current() {
                                            let guard = provider_fiber
                                                .as_ref()
                                                .map(|p| p.defer_background_cleanup());
                                            handle.spawn(async move {
                                                let _guard = guard;
                                                wait_fut.await;
                                                for other in rest {
                                                    if other.is_disposed() {
                                                        other.wait_disposed().await;
                                                    } else {
                                                        other.settle().await;
                                                    }
                                                }
                                            });
                                        }
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    if let Some(provider) = provider_fiber {
                        provider.remove_dep(&name2, realm);
                        provider.committed_remove(&name2, realm);
                    }
                })
            }))
        })?;
        if fiber.state() == crate::fiber::FiberState::Active {
            self.notify(&[name], ctx, true);
        }
        Ok(disposable)
    }

    pub fn set(self: &Arc<Self>, ctx: &Ctx, name: &str, value: Dyn) -> Result<()> {
        if self.has_set_hooks.load(Ordering::Acquire) {
            let set_hooks: Vec<SetHook> = self
                .set_hooks
                .lock()
                .unwrap()
                .iter()
                .map(|(_, h)| h.clone())
                .collect();
            for hook in set_hooks {
                if let Some(result) = hook(ctx, name, &value) {
                    return result;
                }
            }
        }
        let Some(caller_fiber) = ctx.fiber_opt() else {
            return Err(format!("cannot set property \"{name}\" on inactive context").into());
        };
        if caller_fiber.is_disposed() {
            return Err(format!("cannot set property \"{name}\" on disposed fiber").into());
        }
        let realm = self.realm_of(ctx, name);
        let impl_ = {
            let impls = self.impls.lock().unwrap();
            impls
                .get(&realm)
                .cloned()
                .ok_or_else(|| format!("cannot set property \"{name}\" without provide"))?
        };
        let same_owner = impl_
            .fiber
            .upgrade()
            .is_some_and(|owner| Arc::ptr_eq(&owner, &caller_fiber));
        if !same_owner {
            return Err(format!("cannot set property \"{name}\" in multiple fibers").into());
        }
        let old = {
            let mut slot = impl_.value.lock().unwrap();
            std::mem::replace(&mut *slot, value)
        };
        drop(old);
        if impl_.check.is_some() {
            self.notify_realm(&[name], ctx, realm, false);
        }
        Ok(())
    }

    pub fn notify(
        self: &Arc<Self>,
        names: &[&str],
        provider_ctx: &Ctx,
        broadcast_events: bool,
    ) -> Vec<Arc<Fiber>> {
        self.notify_inner(names, provider_ctx, None, broadcast_events)
    }

    pub fn notify_realm(
        self: &Arc<Self>,
        names: &[&str],
        provider_ctx: &Ctx,
        realm: RealmId,
        broadcast_events: bool,
    ) -> Vec<Arc<Fiber>> {
        self.notify_inner(names, provider_ctx, Some(realm), broadcast_events)
    }

    fn notify_inner(
        self: &Arc<Self>,
        names: &[&str],
        provider_ctx: &Ctx,
        realm_override: Option<RealmId>,
        broadcast_events: bool,
    ) -> Vec<Arc<Fiber>> {
        let mut touched: Vec<Arc<Fiber>> = Vec::new();
        let runtimes: Vec<Arc<Runtime>> = self.runtimes.lock().unwrap().clone();
        for runtime in runtimes {
            let fibers: Vec<Arc<Fiber>> = runtime.fibers.lock().unwrap().clone();
            for fiber in fibers {
                let mut hit = false;
                for name in names {
                    if !fiber.declares_inject(name) {
                        continue;
                    }
                    let Some(fctx) = fiber.ctx_opt() else {
                        continue;
                    };
                    let provider_realm =
                        realm_override.unwrap_or_else(|| self.realm_of(provider_ctx, name));
                    if self.realm_of(&fctx, name) != provider_realm {
                        continue;
                    }
                    hit = true;
                    fiber.check_impl(name);
                }
                if !hit {
                    continue;
                }
                fiber.refresh_desired();
                touched.push(fiber);
            }
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            for fiber in &touched {
                let fiber = fiber.clone();
                tokio::spawn(async move { fiber.settle().await });
            }
            if broadcast_events {
                for name in names {
                    let store = Arc::clone(self);
                    let ctx = provider_ctx.clone();
                    let name = (*name).to_string();
                    let (value, filter) = match realm_override {
                        Some(target_realm) => {
                            let value = self.lookup(target_realm).map(|impl_| impl_.get());
                            let store_f = Arc::clone(self);
                            let name_f: Box<str> = name.as_str().into();
                            let filter: Filter = Arc::new(move |hook_ctx: &Ctx| {
                                store_f.realm_of(hook_ctx, &name_f) == target_realm
                            });
                            (value, Some(filter))
                        }
                        None => (
                            self.try_get(provider_ctx, &name, false),
                            self.realm_filter(provider_ctx, &name),
                        ),
                    };
                    tokio::spawn(async move {
                        let args: Args = vec![Dyn::new(name), Dyn::new(value)];
                        store
                            .dispatch(
                                Mode::Emit,
                                "internal/service",
                                &ctx,
                                args,
                                None,
                                filter.as_ref(),
                            )
                            .await;
                    });
                }
            }
        }
        touched
    }

    pub fn impls_owned_by(&self, fiber: &Arc<Fiber>) -> Vec<Box<str>> {
        self.impls
            .lock()
            .unwrap()
            .values()
            .filter(|impl_| {
                impl_
                    .fiber
                    .upgrade()
                    .map(|f| Arc::ptr_eq(&f, fiber))
                    .unwrap_or(false)
            })
            .map(|impl_| impl_.name.clone())
            .collect()
    }

    pub fn impls_owned_by_with_realm(&self, fiber: &Arc<Fiber>) -> Vec<(Box<str>, RealmId)> {
        self.impls
            .lock()
            .unwrap()
            .values()
            .filter(|impl_| {
                impl_
                    .fiber
                    .upgrade()
                    .map(|f| Arc::ptr_eq(&f, fiber))
                    .unwrap_or(false)
            })
            .map(|impl_| (impl_.name.clone(), impl_.realm))
            .collect()
    }

    pub(crate) fn all_registered_fibers(&self) -> Vec<Arc<Fiber>> {
        let runtimes: Vec<Arc<Runtime>> = self.runtimes.lock().unwrap().clone();
        let mut out = Vec::new();
        for runtime in runtimes {
            let fibers: Vec<Arc<Fiber>> = runtime.fibers.lock().unwrap().clone();
            out.extend(fibers);
        }
        out
    }

    pub(crate) fn direct_dependents_of(&self, provider: &Arc<Fiber>) -> Vec<Arc<Fiber>> {
        let mut owned = self.impls_owned_by_with_realm(provider);
        for item in provider.committed_owned_with_realm() {
            if !owned.contains(&item) {
                owned.push(item);
            }
        }
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        for fiber in self.all_registered_fibers() {
            if Arc::ptr_eq(&fiber, provider) {
                continue;
            }
            let mut depends = fiber.has_recorded_dep_on(provider);
            if !depends && !owned.is_empty() {
                let fctx = fiber.ctx_opt();
                for (name, realm) in &owned {
                    if !fiber.declares_inject(name) || fiber.is_cycle_blocked(name) {
                        continue;
                    }
                    if fctx
                        .as_ref()
                        .is_none_or(|ctx| self.realm_of(ctx, name) == *realm)
                    {
                        depends = true;
                        break;
                    }
                }
            }
            if depends && seen.insert(fiber.fiber_id()) {
                out.push(fiber);
            }
        }
        out
    }

    pub fn services_of(&self, fiber: &Arc<Fiber>) -> Vec<ServiceInfo> {
        if fiber.uid() == crate::fiber::UID_DISPOSED {
            return Vec::new();
        }
        let registered: Vec<(String, Arc<dyn crate::ExternService>)> = {
            let impls = self.impls.lock().unwrap();
            impls
                .values()
                .filter(|impl_| {
                    impl_
                        .fiber
                        .upgrade()
                        .map(|own| Arc::ptr_eq(&own, fiber))
                        .unwrap_or(false)
                })
                .filter_map(|impl_| {
                    impl_
                        .get()
                        .adapter()
                        .map(|adapter| (impl_.name.to_string(), adapter))
                })
                .collect()
        };
        let mut services: Vec<ServiceInfo> = registered
            .into_iter()
            .map(|(name, iface)| {
                let mut methods = iface.methods();
                methods.sort();
                methods.dedup();
                ServiceInfo {
                    name,
                    version: iface.version(),
                    methods,
                }
            })
            .collect();
        services.sort_by(|a, b| {
            a.name
                .cmp(&b.name)
                .then(a.version.cmp(&b.version))
                .then(a.methods.cmp(&b.methods))
        });
        services.dedup();
        services
    }

    pub fn check_provision(&self, plugin: &Arc<dyn Plugin>, fiber: &Arc<Fiber>) -> ProvisionReport {
        let declared = plugin.provision();
        let mut installed: Vec<String> = self
            .impls_owned_by(fiber)
            .iter()
            .map(|name| name.to_string())
            .collect();
        installed.sort();
        let mut issues = Vec::new();
        if !declared.is_empty() {
            for key in &installed {
                if !declared.iter().any(|allowed| allowed == key) {
                    issues.push(format!(
                        "key \"{key}\" 装上了但**不在声明里**（Def 48）：声明 = {declared:?}"
                    ));
                }
            }
            if fiber.state() == crate::FiberState::Active {
                for key in &declared {
                    if !installed.iter().any(|name| name == key) {
                        issues.push(format!(
                            "key \"{key}\" **声明了但激活结束时没有安装**（Def 76）"
                        ));
                    }
                }
            }
        }
        ProvisionReport {
            plugin: plugin.name().to_string(),
            uid: fiber.uid(),
            declared,
            installed,
            issues,
        }
    }

    pub fn provision_report(&self) -> Vec<ProvisionReport> {
        let mut out = Vec::new();
        for runtime in self.runtimes.lock().unwrap().clone() {
            for fiber in runtime.fibers.lock().unwrap().clone() {
                out.push(self.check_provision(&runtime.plugin, &fiber));
            }
        }
        out
    }

    pub fn on(
        self: &Arc<Self>,
        ctx: &Ctx,
        name: &str,
        handler: Handler,
        prepend: bool,
        global: bool,
    ) -> Disposable {
        if name == crate::event::INTERNAL_UPDATE && !global {
            return ctx.fiber().push_hook(name, handler, prepend);
        }
        if self.has_listener_hooks.load(Ordering::Acquire) {
            let listener_hooks: Vec<ListenerHook> = self
                .listener_hooks
                .lock()
                .unwrap()
                .iter()
                .map(|(_, hook)| hook.clone())
                .collect();
            for hook in listener_hooks {
                if let Some(taken) = hook(ctx, name, &handler, prepend, global) {
                    return taken;
                }
            }
        }
        let store = Arc::clone(self);
        let ctx2 = ctx.clone();
        let name_owned: Box<str> = name.into();
        ctx.fiber().effect(move |_| {
            let sn = store.hook_sn.fetch_add(1, Ordering::SeqCst);
            let hook = Arc::new(event::owned(&ctx2, handler, global, sn));
            {
                let mut hooks = store.hooks.lock().unwrap();
                let list = hooks.entry(name_owned.clone()).or_default();
                if prepend {
                    list.insert(0, hook);
                } else {
                    list.push(hook);
                }
            }
            let store2 = store.clone();
            let name2 = name_owned.clone();
            crate::Disposable::sync(move || {
                let removed = {
                    let mut hooks = store2.hooks.lock().unwrap();
                    let mut removed = Vec::new();
                    if let Some(list) = hooks.get_mut(&name2) {
                        let mut i = 0;
                        while i < list.len() {
                            if list[i].sn == sn {
                                removed.push(list.remove(i));
                            } else {
                                i += 1;
                            }
                        }
                        if list.is_empty() {
                            hooks.remove(&name2);
                        }
                    }
                    removed
                };
                drop(removed);
            })
        })
    }

    pub fn hook_count(&self, name: &str) -> usize {
        self.hooks
            .lock()
            .unwrap()
            .get(name)
            .map(|l| l.len())
            .unwrap_or(0)
    }

    pub(crate) fn abort_on_root_drop(&self, root_fiber: &Arc<Fiber>) {
        if root_fiber.is_disposed() {
            self.clear_hooks();
            return;
        }
        let runtimes = std::mem::take(&mut *self.runtimes.lock().unwrap());
        let mut fibers = Vec::new();
        for runtime in &runtimes {
            let mut list = runtime.fibers.lock().unwrap();
            fibers.extend(std::mem::take(&mut *list));
        }
        let mut disposables = Vec::new();
        for fiber in fibers.iter().rev() {
            fiber.cancel_on_drop();
            disposables.extend(fiber.drain_effects_for_drop());
        }
        root_fiber.cancel_on_drop();
        disposables.extend(root_fiber.drain_effects_for_drop());

        self.clear_hooks();
        let old_impls = std::mem::take(&mut *self.impls.lock().unwrap());
        let old_auth = self.call_auth_hook.lock().unwrap().take();
        let old_auth_hooks = std::mem::take(&mut *self.call_auth_hooks.lock().unwrap());
        self.has_call_auth.store(false, Ordering::Release);
        let old_interceptors = std::mem::take(&mut *self.call_interceptors.lock().unwrap());
        self.has_call_interceptors.store(false, Ordering::Release);
        let old_ext = std::mem::take(&mut *self.extensions.lock().unwrap());
        let old_plugin_obs = std::mem::take(&mut *self.plugin_observers.lock().unwrap());
        let old_async_plugin_obs =
            std::mem::take(&mut *self.async_plugin_dispose_observers.lock().unwrap());
        let old_commit_obs = std::mem::take(&mut *self.commit_observers.lock().unwrap());
        let old_async_commit_obs =
            std::mem::take(&mut *self.async_commit_observers.lock().unwrap());
        let old_listener_hooks = std::mem::take(&mut *self.listener_hooks.lock().unwrap());
        self.has_listener_hooks.store(false, Ordering::Release);
        let old_get_hooks = std::mem::take(&mut *self.get_hooks.lock().unwrap());
        self.has_get_hooks.store(false, Ordering::Release);
        let old_set_hooks = std::mem::take(&mut *self.set_hooks.lock().unwrap());
        self.has_set_hooks.store(false, Ordering::Release);
        let old_collectors = std::mem::take(&mut *self.cleanup_collectors.lock().unwrap());
        let old_bg = std::mem::take(&mut *self.background_cleanups.lock().unwrap());

        for fiber in &fibers {
            fiber.clear_deps_for_drop();
            fiber.clear_context();
        }
        root_fiber.clear_deps_for_drop();
        root_fiber.clear_context();

        drop(disposables);
        drop(old_impls);
        drop(old_auth);
        drop(old_auth_hooks);
        drop(old_interceptors);
        drop(old_ext);
        drop(old_plugin_obs);
        drop(old_async_plugin_obs);
        drop(old_commit_obs);
        drop(old_async_commit_obs);
        drop(old_listener_hooks);
        drop(old_get_hooks);
        drop(old_set_hooks);
        drop(old_collectors);
        drop(old_bg);
        drop(fibers);
        drop(runtimes);
    }

    pub(crate) fn clear_hooks(&self) {
        let old = std::mem::take(&mut *self.hooks.lock().unwrap());
        drop(old);
    }

    pub fn hook_listener<F>(self: &Arc<Self>, ctx: &Ctx, hook: F) -> crate::Disposable
    where
        F: Fn(&Ctx, &str, &Handler, bool, bool) -> Option<Disposable> + Send + Sync + 'static,
    {
        let store = self.clone();
        let hook: ListenerHook = Arc::new(hook);
        ctx.fiber().effect(move |_| {
            let sn = store.observer_sn.fetch_add(1, Ordering::SeqCst);
            {
                let mut list = store.listener_hooks.lock().unwrap();
                list.push((sn, hook));
                store.has_listener_hooks.store(true, Ordering::Release);
            }
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = {
                    let mut list = store2.listener_hooks.lock().unwrap();
                    let mut out = Vec::new();
                    let mut i = 0;
                    while i < list.len() {
                        if list[i].0 == sn {
                            out.push(list.remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    store2
                        .has_listener_hooks
                        .store(!list.is_empty(), Ordering::Release);
                    out
                };
                drop(removed);
            })
        })
    }

    pub fn hook_get<F>(self: &Arc<Self>, ctx: &Ctx, hook: F) -> crate::Disposable
    where
        F: Fn(&Ctx, &str) -> Option<Dyn> + Send + Sync + 'static,
    {
        let store = self.clone();
        let hook: GetHook = Arc::new(hook);
        ctx.fiber().effect(move |_| {
            let sn = store.observer_sn.fetch_add(1, Ordering::SeqCst);
            {
                let mut list = store.get_hooks.lock().unwrap();
                list.push((sn, hook));
                store.has_get_hooks.store(true, Ordering::Release);
            }
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = {
                    let mut list = store2.get_hooks.lock().unwrap();
                    let mut out = Vec::new();
                    let mut i = 0;
                    while i < list.len() {
                        if list[i].0 == sn {
                            out.push(list.remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    store2
                        .has_get_hooks
                        .store(!list.is_empty(), Ordering::Release);
                    out
                };
                drop(removed);
            })
        })
    }

    pub fn hook_set<F>(self: &Arc<Self>, ctx: &Ctx, hook: F) -> crate::Disposable
    where
        F: Fn(&Ctx, &str, &Dyn) -> Option<Result<()>> + Send + Sync + 'static,
    {
        let store = self.clone();
        let hook: SetHook = Arc::new(hook);
        ctx.fiber().effect(move |_| {
            let sn = store.observer_sn.fetch_add(1, Ordering::SeqCst);
            {
                let mut list = store.set_hooks.lock().unwrap();
                list.push((sn, hook));
                store.has_set_hooks.store(true, Ordering::Release);
            }
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = {
                    let mut list = store2.set_hooks.lock().unwrap();
                    let mut out = Vec::new();
                    let mut i = 0;
                    while i < list.len() {
                        if list[i].0 == sn {
                            out.push(list.remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    store2
                        .has_set_hooks
                        .store(!list.is_empty(), Ordering::Release);
                    out
                };
                drop(removed);
            })
        })
    }

    fn handlers(&self, name: &str, filter: Option<&Filter>, from: &Ctx) -> Vec<Handler> {
        let dispatch_scope = from.scope();
        let snapshot = {
            let hooks = self.hooks.lock().unwrap();
            hooks.get(name).cloned().unwrap_or_default()
        };
        let mut handlers = Vec::with_capacity(snapshot.len());
        for hook in &snapshot {
            let Some(hook_ctx) = hook.ctx.upgrade() else {
                continue;
            };
            if let Some(filter) = filter {
                if !hook.global && !filter(&hook_ctx) {
                    continue;
                }
            }
            if crate::hook_scope::allows(
                dispatch_scope.as_ref(),
                hook.global,
                hook.scope.as_ref(),
                &hook_ctx,
            ) {
                handlers.push(hook.handler.clone());
            }
        }
        handlers
    }

    pub fn hook_scopes(&self, name: &str) -> Vec<u64> {
        let hooks = self.hooks.lock().unwrap();
        let mut uids: Vec<u64> = hooks
            .get(name)
            .map(|list| {
                list.iter()
                    .filter_map(|hook| hook.scope.as_ref().map(|s| s.uid()))
                    .collect()
            })
            .unwrap_or_default();
        uids.sort_unstable();
        uids.dedup();
        uids
    }

    pub fn dispatch(
        self: &Arc<Self>,
        mode: Mode,
        name: &str,
        ctx: &Ctx,
        args: Args,
        tail: Option<BoxFuture<Ret>>,
        filter: Option<&Filter>,
    ) -> BoxFuture<Ret> {
        self.dispatch_cancellable(mode, name, ctx, args, tail, filter, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_cancellable(
        self: &Arc<Self>,
        mode: Mode,
        name: &str,
        ctx: &Ctx,
        args: Args,
        tail: Option<BoxFuture<Ret>>,
        filter: Option<&Filter>,
        cancel: Option<crate::CancelToken>,
    ) -> BoxFuture<Ret> {
        let handlers = self.handlers(name, filter, ctx);
        let store = self.clone();
        let ctx = ctx.clone();
        let name_owned = name.to_string();
        Box::pin(async move {
            if !name_owned.starts_with("internal/") && store.hook_count("internal/dispatch") > 0 {
                let label = name_owned.clone();
                let argc = args.len();
                store
                    .dispatch(
                        Mode::Emit,
                        "internal/dispatch",
                        &ctx,
                        vec![Dyn::new(mode.as_str()), Dyn::new(label), Dyn::new(argc)],
                        None,
                        None,
                    )
                    .await;
            }
            event::dispatch(mode, handlers, ctx, args, tail, cancel).await
        })
    }

    pub fn realm_filter(self: &Arc<Self>, provider: &Ctx, name: &str) -> Option<Filter> {
        let store = self.clone();
        let provider = provider.clone();
        let name: Box<str> = name.into();
        Some(Arc::new(move |hook_ctx: &Ctx| {
            store.realm_of(hook_ctx, &name) == store.realm_of(&provider, &name)
        }))
    }

    pub fn fiber_filter(self: &Arc<Self>, fiber: &Arc<Fiber>) -> Option<Filter> {
        let target = fiber.uid();
        Some(Arc::new(move |hook_ctx: &Ctx| {
            let mut cursor = hook_ctx.fiber_opt();
            while let Some(fiber) = cursor {
                if fiber.uid() == target {
                    return true;
                }
                cursor = fiber.parent_ctx().and_then(|ctx| ctx.fiber_opt());
            }
            false
        }))
    }

    pub fn plugin(
        self: &Arc<Self>,
        parent: &Ctx,
        plugin: Arc<dyn Plugin>,
        config: Config,
        inject: Inject,
    ) -> Arc<Fiber> {
        self.plugin_with_optional(parent, plugin, config, inject, &[])
    }

    pub fn plugin_with_optional(
        self: &Arc<Self>,
        parent: &Ctx,
        plugin: Arc<dyn Plugin>,
        config: Config,
        inject: Inject,
        optional_inject: &[String],
    ) -> Arc<Fiber> {
        self.plugin_with_host_label(parent, plugin, config, inject, optional_inject, None)
    }

    pub fn plugin_with_host_label(
        self: &Arc<Self>,
        parent: &Ctx,
        plugin: Arc<dyn Plugin>,
        config: Config,
        inject: Inject,
        optional_inject: &[String],
        host_label: Option<&str>,
    ) -> Arc<Fiber> {
        let mut combined_optional = plugin.optional_inject();
        for name in optional_inject {
            if !combined_optional.iter().any(|existing| existing == name) {
                combined_optional.push(name.clone());
            }
        }
        let runtime = self.runtime_for(&plugin);
        let fiber = Fiber::new(
            parent,
            config,
            inject,
            combined_optional,
            Some(runtime),
            self,
            host_label.map(Arc::<str>::from),
        );
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let fiber = fiber.clone();
            handle.spawn(async move { fiber.settle().await });
        }
        fiber
    }

    fn runtime_for(self: &Arc<Self>, plugin: &Arc<dyn Plugin>) -> Arc<Runtime> {
        let key = plugin.key();
        let mut runtimes = self.runtimes.lock().unwrap();
        if let Some(existing) = runtimes
            .iter()
            .find(|r| !r.retired.load(Ordering::Acquire) && r.key == key)
        {
            return existing.clone();
        }
        let runtime = Arc::new(Runtime {
            key,
            name: plugin.name().to_string(),
            plugin: plugin.clone(),
            fibers: Mutex::new(Vec::new()),
            retired: AtomicBool::new(false),
        });
        runtimes.push(runtime.clone());
        runtime
    }

    pub fn runtime_count(&self) -> usize {
        self.runtimes.lock().unwrap().len()
    }

    pub fn fibers_by_plugin_name(&self, name: &str) -> Vec<Arc<Fiber>> {
        self.runtimes
            .lock()
            .unwrap()
            .iter()
            .filter(|runtime| runtime.name == name)
            .flat_map(|runtime| runtime.fibers.lock().unwrap().clone())
            .collect()
    }

    pub(crate) fn bind_root_fiber(&self, fiber: &Arc<Fiber>) {
        *self.root_fiber.lock().unwrap() = Some(Arc::downgrade(fiber));
    }

    pub fn root_fiber(&self) -> Option<Arc<Fiber>> {
        self.root_fiber
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
    }

    pub fn inventory(&self) -> Vec<(String, usize, String)> {
        self.runtimes
            .lock()
            .unwrap()
            .iter()
            .map(|runtime| {
                (
                    runtime.name.clone(),
                    runtime.fibers.lock().unwrap().len(),
                    runtime.key.to_string(),
                )
            })
            .collect()
    }

    pub fn delete_plugin(&self, key: &str) -> Vec<Arc<Fiber>> {
        let mut removed_runtimes = Vec::new();
        let mut fibers = Vec::new();
        {
            let mut runtimes = self.runtimes.lock().unwrap();
            let mut i = 0;
            while i < runtimes.len() {
                if !runtimes[i].retired.load(Ordering::Acquire) && &*runtimes[i].key == key {
                    runtimes[i].retired.store(true, Ordering::Release);
                    let live = runtimes[i].fibers.lock().unwrap().clone();
                    if live.is_empty() {
                        removed_runtimes.push(runtimes.remove(i));
                        continue;
                    }
                    fibers.extend(live);
                }
                i += 1;
            }
        }
        drop(removed_runtimes);
        fibers
    }

    pub(crate) fn register_fiber(&self, runtime: &Arc<Runtime>, fiber: &Arc<Fiber>) -> bool {
        let mut runtimes = self.runtimes.lock().unwrap();
        if runtime.retired.load(Ordering::Acquire) {
            return false;
        }
        if !runtimes.iter().any(|r| Arc::ptr_eq(r, runtime)) {
            runtimes.push(runtime.clone());
        }
        runtime.fibers.lock().unwrap().push(fiber.clone());
        true
    }

    pub(crate) fn unregister_fiber(&self, runtime: &Arc<Runtime>, fiber: &Arc<Fiber>) {
        let mut removed_fibers = Vec::new();
        let mut removed_runtimes = Vec::new();
        {
            let mut runtimes = self.runtimes.lock().unwrap();
            let is_empty = {
                let mut fibers = runtime.fibers.lock().unwrap();
                let mut i = 0;
                while i < fibers.len() {
                    if Arc::ptr_eq(&fibers[i], fiber) {
                        removed_fibers.push(fibers.remove(i));
                    } else {
                        i += 1;
                    }
                }
                fibers.is_empty()
            };
            if is_empty {
                let mut i = 0;
                while i < runtimes.len() {
                    if Arc::ptr_eq(&runtimes[i], runtime) {
                        removed_runtimes.push(runtimes.remove(i));
                    } else {
                        i += 1;
                    }
                }
            }
        }
        drop(removed_fibers);
        drop(removed_runtimes);
    }

    pub fn resolve_config(
        self: &Arc<Self>,
        ctx: &Ctx,
        runtime: &Arc<Runtime>,
        raw: Config,
    ) -> BoxFuture<Result<Config>> {
        let Some(fiber) = ctx.fiber_opt() else {
            return Box::pin(async { Err("cannot resolve config on inactive context".into()) });
        };
        if fiber.is_disposed() {
            return Box::pin(async { Err("cannot resolve config on disposed fiber".into()) });
        }
        let plugin = runtime.plugin.clone();
        let handlers = self.handlers("internal/config", None, ctx);
        let ctx = ctx.clone();
        Box::pin(async move {
            let tail_raw = raw.clone();
            let tail: BoxFuture<Ret> = Box::pin(async move { Some(Dyn::new(tail_raw)) });
            let result = event::dispatch(
                Mode::Waterfall,
                handlers,
                ctx,
                vec![Dyn::shared(fiber), Dyn::new(raw.clone())],
                Some(tail),
                None,
            )
            .await;
            let final_raw = match result {
                Some(value) => match value.downcast::<Config>() {
                    Some(config) => (*config).clone(),
                    None => {
                        return Err(
                            "internal/config 的监听者返回了非配置值（应当原样透传或替换配置）"
                                .to_string()
                                .into(),
                        )
                    }
                },
                None => {
                    return Err(
                        "internal/config 解析被监听者中断（没有任何监听者给出配置值）——\
                                最常见的原因是某个 `!!js` 监听者求值失败，它的错误日志里带具体路径"
                            .to_string()
                            .into(),
                    )
                }
            };
            plugin.validate(final_raw).map_err(|err| err.into())
        })
    }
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

fn remove_by_sn<T>(list: &Mutex<Vec<(u64, T)>>, sn: u64) -> Vec<(u64, T)> {
    let mut guard = list.lock().unwrap();
    let mut removed = Vec::new();
    let mut i = 0;
    while i < guard.len() {
        if guard[i].0 == sn {
            removed.push(guard.remove(i));
        } else {
            i += 1;
        }
    }
    removed
}
