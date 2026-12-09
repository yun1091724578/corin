use crate::context::{CallerIdentity, MethodUnauthorized};
use crate::dyn_value::{BoxFuture, Config, Disposable};
use crate::event::{self, Handler, Hook};
use crate::fiber::Fiber;
use crate::sync::Mutex;
use crate::trace::{TraceRecord, TraceSink};
use crate::{Context, Ctx};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

mod events;
mod registry;
mod types;

pub use types::{
    unique_key, with_optional_inject, with_provision, CallAuthHook, Check, FnPlugin, GetHook, Impl,
    Inject, Level, ListenerHook, LogSink, Plugin, PluginKey, ProvisionReport, RealmId,
    ResolveError, Runtime, ServiceInfo, SetHook, ValidationError,
};
use types::{
    AsyncCommitObserver, AsyncPluginObserver, BackgroundCleanupEntry, CallAuthRegistry,
    CleanupCollector, CleanupErrorLog, CommitObserver, NamedRealms, PluginObserver,
};

pub struct Store {
    pub(super) impls: Mutex<HashMap<RealmId, Arc<Impl>>>,
    pub(super) realms: Mutex<HashMap<Box<str>, RealmId>>,
    pub(super) runtimes: Mutex<Vec<Arc<Runtime>>>,
    pub(crate) dependency_lock: Mutex<()>,
    pub(super) hooks: Mutex<HashMap<Box<str>, Vec<Arc<Hook>>>>,
    pub(super) root_fiber: Mutex<Option<Weak<Fiber>>>,
    pub(super) plugin_observers: Mutex<Vec<(u64, PluginObserver)>>,
    pub(super) async_plugin_dispose_observers: Mutex<Vec<(u64, AsyncPluginObserver)>>,
    pub(super) commit_observers: Mutex<Vec<(u64, CommitObserver)>>,
    pub(super) async_commit_observers: Mutex<Vec<(u64, AsyncCommitObserver)>>,
    pub(super) has_listener_hooks: AtomicBool,
    pub(super) listener_hooks: Mutex<Vec<(u64, ListenerHook)>>,
    pub(super) has_get_hooks: AtomicBool,
    pub(super) get_hooks: Mutex<Vec<(u64, GetHook)>>,
    pub(super) has_set_hooks: AtomicBool,
    pub(super) set_hooks: Mutex<Vec<(u64, SetHook)>>,
    pub(super) named_realms: Mutex<NamedRealms>,
    pub(super) next_realm: AtomicU32,
    pub(super) hook_sn: AtomicU64,
    pub(super) observer_sn: AtomicU64,
    pub(super) fiber_sn: AtomicU64,
    pub(super) log_sink: Mutex<LogSink>,
    pub(super) trace_sink: OnceLock<Arc<dyn TraceSink>>,
    pub(super) has_call_auth: AtomicBool,
    call_auth: Mutex<CallAuthRegistry>,
    pub(super) has_call_interceptors: AtomicBool,
    pub(super) call_interceptors: Mutex<Vec<(u64, Arc<dyn crate::CallInterceptor>)>>,
    pub(super) next_native_call_id: AtomicU64,
    pub(super) lifecycle_policy: Mutex<crate::fiber::LifecyclePolicy>,
    cleanup_collectors: Mutex<Vec<CleanupCollector>>,
    pub(super) cleanup_error_sn: AtomicU64,
    background_cleanups: Mutex<Vec<BackgroundCleanupEntry>>,
    pub(super) background_cleanup_sn: AtomicU64,
    pub(super) background_cleanup_notify: tokio::sync::Notify,
    pub(super) extensions: Mutex<HashMap<std::any::TypeId, Arc<dyn std::any::Any + Send + Sync>>>,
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
            call_auth: Mutex::new(CallAuthRegistry::default()),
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
        let old = std::mem::replace(&mut *self.log_sink.lock(), sink);
        drop(old);
    }

    pub fn set_lifecycle_policy(
        &self,
        policy: crate::fiber::LifecyclePolicy,
    ) -> std::result::Result<(), String> {
        policy.validate()?;
        *self.lifecycle_policy.lock() = policy;
        Ok(())
    }

    pub fn lifecycle_policy(&self) -> crate::fiber::LifecyclePolicy {
        *self.lifecycle_policy.lock()
    }

    pub fn set_extension<T: Send + Sync + 'static>(&self, value: T) {
        let old = self
            .extensions
            .lock()
            .insert(std::any::TypeId::of::<T>(), Arc::new(value));
        drop(old);
    }

    pub fn remove_extension<T: Send + Sync + 'static>(&self) {
        let old = self.extensions.lock().remove(&std::any::TypeId::of::<T>());
        drop(old);
    }

    pub fn extension<T: Clone + Send + Sync + 'static>(&self) -> Option<T> {
        self.extensions
            .lock()
            .get(&std::any::TypeId::of::<T>())
            .and_then(|v| v.downcast_ref::<T>())
            .cloned()
    }

    fn update_call_auth<R>(&self, f: impl FnOnce(&mut CallAuthRegistry) -> R) -> R {
        let mut registry = self.call_auth.lock();
        let out = f(&mut registry);
        self.has_call_auth
            .store(registry.is_enabled(), Ordering::Release);
        out
    }

    pub(crate) fn set_call_auth_hook(&self, hook: Option<CallAuthHook>) {
        let old = self.update_call_auth(|r| std::mem::replace(&mut r.primary, hook));
        drop(old);
    }

    pub(crate) fn add_call_auth_hook(self: &Arc<Self>, hook: CallAuthHook) -> Disposable {
        let sn = self.observer_sn.fetch_add(1, Ordering::SeqCst);
        self.update_call_auth(|r| r.extra.push((sn, hook)));
        let store = Arc::clone(self);
        Disposable::sync(move || {
            let removed = store.update_call_auth(|r| r.remove(sn));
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
            let mut guard = self.call_interceptors.lock();
            guard.push((id, interceptor));
            self.has_call_interceptors.store(true, Ordering::Release);
        }
        let store = Arc::downgrade(self);
        crate::Disposable::new(move || {
            Box::pin(async move {
                if let Some(store) = store.upgrade() {
                    let mut guard = store.call_interceptors.lock();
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
        let hooks = self.call_auth.lock().snapshot();
        for hook in hooks {
            let decision = crate::sync::catch_foreign(|| hook(caller, service, method));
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
        let mut collectors = self.cleanup_collectors.lock();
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
            let mut collectors = self.cleanup_collectors.lock();
            collectors.retain(|entry| entry.errors.strong_count() > 0);
            collectors
                .iter()
                .filter(|entry| ancestors.contains(&entry.root_id))
                .filter_map(|entry| entry.errors.upgrade())
                .collect()
        };
        for target in targets {
            target.lock().push((seq, error.clone()));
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
        let mut list = self.background_cleanups.lock();
        if let Some(entry) = list.iter_mut().find(|entry| entry.id == id) {
            entry.error = Some((seq, error));
        }
    }

    pub(crate) fn finish_background_cleanup(&self, id: u64) {
        {
            let mut list = self.background_cleanups.lock();
            list.retain(|entry| entry.id != id);
        }
        self.background_cleanup_notify.notify_waiters();
    }

    pub fn pending_background_cleanups(&self) -> usize {
        self.background_cleanups.lock().len()
    }

    pub(crate) fn pending_background_cleanups_under(&self, root_id: u64) -> usize {
        self.background_cleanups
            .lock()
            .iter()
            .filter(|entry| entry.ancestors.contains(&root_id))
            .count()
    }

    pub(crate) fn background_cleanups_snapshot_under(
        &self,
        root_id: u64,
    ) -> (usize, Vec<(u64, crate::fiber::CleanupError)>) {
        let list = self.background_cleanups.lock();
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
            if crate::sync::catch_foreign(|| {
                sink.record(record);
            })
            .is_err()
            {
                eprintln!("[corin] trace sink 在记录时 panic（已截获并丢弃该条记录）");
            }
        }
    }

    pub fn log(&self, level: Level, name: &str, message: &str) {
        let sink = self.log_sink.lock().clone();
        crate::sync::enter_foreign();
        sink(level, name, message);
    }

    pub fn next_fiber_uid(&self) -> u64 {
        self.fiber_sn.fetch_add(1, Ordering::SeqCst)
    }

    pub fn alloc_realm(&self) -> RealmId {
        self.next_realm.fetch_add(1, Ordering::SeqCst)
    }

    pub fn named_realm(&self, name: &str, label: &str) -> RealmId {
        let mut realms = self.named_realms.lock();
        if let Some(realm) = realms.get(&(name.into(), label.into())) {
            return *realm;
        }
        let realm = self.next_realm.fetch_add(1, Ordering::SeqCst);
        realms.insert((name.into(), label.into()), realm);
        realm
    }

    pub fn named_realm_count(&self) -> usize {
        self.named_realms.lock().len()
    }

    pub fn default_realm_count(&self) -> usize {
        self.realms.lock().len()
    }

    pub fn lookup(&self, realm: RealmId) -> Option<Arc<Impl>> {
        self.impls.lock().get(&realm).cloned()
    }

    pub(crate) fn default_realm(&self, name: &str) -> RealmId {
        let mut realms = self.realms.lock();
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
            .or_else(|| self.realms.lock().get(name).copied())?;
        self.lookup(realm)
    }

    pub(crate) fn related_service_keys(&self, missing: &str) -> Vec<String> {
        let base = missing.split('@').next().unwrap_or(missing);
        let mut keys: Vec<String> = self
            .impls
            .lock()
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
            store.plugin_observers.lock().push((sn, observer));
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
            store.commit_observers.lock().push((sn, observer));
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
            store.async_commit_observers.lock().push((sn, observer));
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
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            crate::sync::enter_foreign();
            observer(fiber);
        }
    }

    pub(crate) async fn fire_plugin_dispose_async(&self, fiber: &Arc<Fiber>) {
        let observers: Vec<_> = self
            .async_plugin_dispose_observers
            .lock()
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            let fut = match crate::sync::catch_foreign(|| observer(fiber.clone())) {
                Ok(fut) => fut,
                Err(payload) => {
                    let msg = format!(
                        "on_plugin_dispose_async 观察者构造阶段 panic: {}",
                        crate::panic_message(&*payload)
                    );
                    let _ = crate::sync::catch_foreign(|| {
                        self.log(Level::Error, &fiber.name(), &msg);
                    });
                    continue;
                }
            };
            if let Err(payload) = crate::fiber::CatchPanic::new(fut).await {
                let msg = format!(
                    "on_plugin_dispose_async 观察者 panic: {}",
                    crate::panic_message(&*payload)
                );
                let _ = crate::sync::catch_foreign(|| {
                    self.log(Level::Error, &fiber.name(), &msg);
                });
            }
        }
    }

    pub(crate) fn fire_commit(&self, fiber: &Arc<Fiber>, config: &Config, no_save: bool) {
        let observers: Vec<_> = self
            .commit_observers
            .lock()
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            crate::sync::enter_foreign();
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
            .iter()
            .map(|(_, f)| f.clone())
            .collect();
        for observer in observers {
            crate::sync::enter_foreign();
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
        let mut hooks = self.hooks.lock();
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
        let mut realms = self.realms.lock();
        if let Some(realm) = realms.get(name) {
            return *realm;
        }
        let realm = self.next_realm.fetch_add(1, Ordering::SeqCst);
        realms.insert(name.into(), realm);
        realm
    }
}

pub(super) fn remove_by_sn<T>(list: &Mutex<Vec<(u64, T)>>, sn: u64) -> Vec<(u64, T)> {
    let mut guard = list.lock();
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
