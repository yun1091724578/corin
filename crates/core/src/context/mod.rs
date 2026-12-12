use crate::dyn_value::{BoxFuture, Config, Disposable, Dyn, Result};
use crate::event::{Args, Filter, Mode, Ret};
use crate::fiber::{Fiber, FiberState};
use crate::scope::Scope;
use crate::store::{Inject, Level, RealmId, ResolveError, Store};
use crate::sync::Mutex;
use crate::Plugin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

mod call;
mod deadline;
mod types;

use types::{merge_layer, RootKeepalive};
pub(crate) use types::{CallCancelSlot, InFlightCallGuard};
pub use types::{
    CallContext, CallOptions, CallerIdentity, Context, Ctx, MethodUnauthorized, ResolvedConfig,
};

impl Context {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn assemble(
        store: Arc<Store>,
        parent: Option<Ctx>,
        isolate: Arc<Scope<Box<str>, RealmId>>,
        intercept: Arc<Scope<Box<str>, Config>>,
        declare: Arc<Scope<Box<str>, Config>>,
        hook_scope: Option<Arc<crate::ScopeAnchor>>,
        correlation_id: Option<Arc<str>>,
        fiber: Option<Weak<Fiber>>,
        base_url: Option<String>,
    ) -> Ctx {
        Arc::new(Context {
            store,
            parent,
            fiber: Mutex::new(fiber),
            isolate,
            intercept,
            declare,
            hook_scope,
            correlation_id,
            base_url,
            root_keepalive: Mutex::new(None),
        })
    }

    pub(crate) fn new_root(store: Arc<Store>) -> Ctx {
        Self::assemble(
            store,
            None,
            Scope::root(),
            Scope::root(),
            Scope::root(),
            None,
            None,
            None,
            None,
        )
    }

    pub(crate) fn declarations(&self) -> Arc<Scope<Box<str>, Config>> {
        self.declare.clone()
    }

    pub(crate) fn attach_fiber(&self, fiber: &Arc<Fiber>) {
        *self.fiber.lock() = Some(Arc::downgrade(fiber));
    }

    pub(crate) fn attach_root_fiber(&self, fiber: &Arc<Fiber>) {
        *self.root_keepalive.lock() = Some(RootKeepalive {
            _fiber: fiber.clone(),
            store: self.store.clone(),
        });
    }

    pub(crate) fn detach_root_for_hook(self: &Ctx) -> (Ctx, Weak<Context>) {
        let mut cursor = self.clone();
        while let Some(parent) = cursor.parent.clone() {
            cursor = parent;
        }
        let fiber = self.fiber.lock().clone();
        let detached = Self::assemble(
            self.store.clone(),
            None,
            self.isolate.clone(),
            self.intercept.clone(),
            self.declare.clone(),
            self.hook_scope.clone(),
            self.correlation_id.clone(),
            fiber,
            self.base_url.clone(),
        );
        (detached, Arc::downgrade(&cursor))
    }

    pub(crate) fn detach_root_keepalive(self: &Ctx) -> Ctx {
        let mut chain: Vec<Ctx> = Vec::new();
        let mut cursor = self.clone();
        loop {
            let next = cursor.parent.clone();
            chain.push(cursor);
            match next {
                Some(parent) => cursor = parent,
                None => break,
            }
        }
        let root_has_keepalive = chain
            .last()
            .is_some_and(|root| root.root_keepalive.lock().is_some());
        if !root_has_keepalive {
            return self.clone();
        }
        let mut rebuilt_parent: Option<Ctx> = None;
        for node in chain.into_iter().rev() {
            let fiber = node.fiber.lock().clone();
            rebuilt_parent = Some(Self::assemble(
                node.store.clone(),
                rebuilt_parent,
                node.isolate.clone(),
                node.intercept.clone(),
                node.declare.clone(),
                node.hook_scope.clone(),
                node.correlation_id.clone(),
                fiber,
                node.base_url.clone(),
            ));
        }
        rebuilt_parent.expect("chain is non-empty")
    }

    pub fn fiber(&self) -> Arc<Fiber> {
        self.fiber_opt()
            .expect("context has no fiber（没有绑定过，或它的 fiber 已经走了）")
    }

    pub fn fiber_opt(&self) -> Option<Arc<Fiber>> {
        self.fiber.lock().as_ref().and_then(Weak::upgrade)
    }

    pub(crate) fn has_attached_fiber(&self) -> bool {
        self.fiber.lock().is_some()
    }

    pub fn downgrade(self: &Ctx) -> std::sync::Weak<Context> {
        Arc::downgrade(self)
    }

    pub(crate) fn fiber_weak(&self) -> Option<Weak<Fiber>> {
        self.fiber.lock().clone()
    }

    pub fn filter(self: &Ctx, predicate: crate::hook_scope::ScopePredicate) -> Ctx {
        let anchor = crate::ScopeAnchor::new(self.fiber_weak(), predicate);
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            self.isolate.clone(),
            self.intercept.clone(),
            self.declare.clone(),
            Some(anchor),
            self.correlation_id.clone(),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn filter_subtree(self: &Ctx) -> Ctx {
        let slot: Arc<Mutex<Option<Weak<crate::ScopeAnchor>>>> = Arc::new(Mutex::new(None));
        let slot_in = slot.clone();
        let scoped = self.filter(Arc::new(move |hook_ctx: &Ctx| {
            let Some(anchor) = slot_in.lock().as_ref().and_then(Weak::upgrade) else {
                return false;
            };
            hook_ctx
                .scope()
                .map(|hook_anchor| anchor.is_ancestor_or_self_of(&hook_anchor))
                .unwrap_or(false)
        }));
        *slot.lock() = scoped.scope().map(|anchor| Arc::downgrade(&anchor));
        scoped
    }

    pub fn scope(&self) -> Option<Arc<crate::ScopeAnchor>> {
        self.hook_scope.clone()
    }

    pub fn in_scope_of(self: &Ctx, other: &Ctx) -> bool {
        match (self.scope(), other.scope()) {
            (Some(mine), Some(theirs)) => theirs.is_ancestor_or_self_of(&mine),
            _ => false,
        }
    }

    pub fn bind_scope_parent(self: &Ctx, parent: &Ctx) -> std::result::Result<(), String> {
        let (Some(mine), Some(theirs)) = (self.scope(), parent.scope()) else {
            return Err(
                "绑定作用域父键要求两边都是作用域 ctx（用 `filter`/`filter_subtree` 派生）"
                    .to_string(),
            );
        };
        mine.bind_parent(&theirs)
    }

    pub(crate) fn extend_with(
        self: &Ctx,
        intercept: Arc<Scope<Box<str>, Config>>,
        declare: Arc<Scope<Box<str>, Config>>,
    ) -> Ctx {
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            self.isolate.clone(),
            intercept,
            declare,
            self.hook_scope.clone(),
            self.correlation_id.clone(),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn extend(self: &Ctx) -> Ctx {
        self.extend_with(self.intercept.clone(), self.declare.clone())
    }

    pub fn with_correlation(self: &Ctx, id: impl Into<Arc<str>>) -> Ctx {
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            self.isolate.clone(),
            self.intercept.clone(),
            self.declare.clone(),
            self.hook_scope.clone(),
            Some(id.into()),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }

    pub fn correlation_id_arc(&self) -> Option<Arc<str>> {
        self.correlation_id.clone()
    }

    pub fn isolate(self: &Ctx, name: &str, label: Option<RealmId>) -> Ctx {
        let realm = label.unwrap_or_else(|| self.store.alloc_realm());
        let isolate = Scope::child(&self.isolate, name.into(), realm);
        Self::assemble(
            self.store.clone(),
            Some(self.clone()),
            isolate,
            self.intercept.clone(),
            self.declare.clone(),
            self.hook_scope.clone(),
            self.correlation_id.clone(),
            self.fiber_weak(),
            self.base_url.clone(),
        )
    }

    pub fn intercept(self: &Ctx, name: &str, config: Config) -> Ctx {
        let intercept = Scope::child(&self.intercept, name.into(), config);
        self.extend_with(intercept, self.declare.clone())
    }

    pub(super) fn merge_chain(chain: &Arc<Scope<Box<str>, Config>>, name: &str) -> Option<Config> {
        let mut layers = Vec::new();
        let mut cursor = Some(chain.clone());
        while let Some(scope) = cursor {
            if let Some(found) = scope.own(name) {
                layers.push(found.clone());
            }
            cursor = scope.parent_arc();
        }
        let mut merged: Option<Config> = None;
        for layer in layers.into_iter().rev() {
            merge_layer(&mut merged, layer);
        }
        merged
    }

    pub fn resolve_intercept(&self, name: &str) -> Option<Config> {
        Self::merge_chain(&self.intercept, name)
    }

    pub fn resolve_caller_meta(&self, name: &str) -> Option<Config> {
        let mut merged = Self::merge_chain(&self.declare, name);
        if let Some(intercept) = self.resolve_intercept(name) {
            merge_layer(&mut merged, intercept);
        }
        merged
    }

    pub fn require(self: &Ctx, name: &str) -> std::result::Result<Dyn, ResolveError> {
        self.store.resolve(self, name)
    }

    pub fn get(self: &Ctx, name: &str) -> Option<Dyn> {
        self.store.try_get(self, name, true)
    }

    pub fn require_as<T: Send + Sync + 'static>(
        self: &Ctx,
        name: &str,
    ) -> std::result::Result<Arc<T>, ResolveError> {
        let value = self.require(name)?;
        value
            .downcast::<T>()
            .ok_or_else(|| ResolveError::TypeMismatch {
                name: name.into(),
                expected: std::any::type_name::<T>(),
            })
    }

    pub fn iface<T: ?Sized + Send + Sync + 'static>(
        self: &Ctx,
        name: &str,
    ) -> std::result::Result<Arc<T>, ResolveError> {
        let value = self.require(name)?;
        value
            .downcast::<crate::Iface<T>>()
            .map(|wrapped| wrapped.0.clone())
            .ok_or_else(|| ResolveError::TypeMismatch {
                name: name.into(),
                expected: std::any::type_name::<crate::Iface<T>>(),
            })
    }

    pub fn get_as<T: Send + Sync + 'static>(self: &Ctx, name: &str) -> Option<Arc<T>> {
        self.get(name).and_then(|value| value.downcast::<T>())
    }

    pub fn volatile(self: &Ctx, path: &str) -> Option<Arc<crate::VolatileRef>> {
        self.fiber_opt()?.volatile_ref(path)
    }

    pub fn provide(self: &Ctx, name: &str, value: Dyn) -> Result<Disposable> {
        self.store.provide(self, name, value, None)
    }

    pub fn provide_checked(
        self: &Ctx,
        name: &str,
        value: Dyn,
        check: crate::store::Check,
    ) -> Result<Disposable> {
        self.store.provide(self, name, value, Some(check))
    }

    pub fn set(self: &Ctx, name: &str, value: Dyn) -> Result<()> {
        self.store.set(self, name, value)
    }

    pub fn provide_iface(
        self: &Ctx,
        name: &str,
        iface: Arc<dyn crate::ExternService>,
    ) -> Result<Disposable> {
        self.store
            .provide(self, name, Dyn::new(crate::IfaceRef(iface)), None)
    }

    pub fn caller_identity(&self) -> CallerIdentity {
        match self.fiber_opt() {
            Some(fiber) => {
                let fiber_uid = fiber.uid();
                CallerIdentity {
                    fiber_uid,
                    plugin: fiber.name().to_string(),
                    row_label: fiber.host_label().map(str::to_string),
                    is_root: fiber_uid == crate::fiber::UID_ROOT,
                }
            }
            None => CallerIdentity {
                fiber_uid: crate::fiber::UID_DISPOSED,
                plugin: "<disposed>".to_string(),
                row_label: None,
                is_root: false,
            },
        }
    }

    pub fn resolved_config(&self) -> ResolvedConfig {
        let Some(fiber) = self.fiber_opt() else {
            return ResolvedConfig::default();
        };
        let services = fiber
            .inject_names()
            .into_iter()
            .map(|name| {
                let merged = self.resolve_caller_meta(&name).unwrap_or(Config::Null);
                (name, merged)
            })
            .collect();
        ResolvedConfig {
            plugin: fiber.resolved(),
            services,
        }
    }

    pub fn on<F>(self: &Ctx, name: &str, handler: F) -> Disposable
    where
        F: Fn(crate::event::Call) -> BoxFuture<Ret> + Send + Sync + 'static,
    {
        self.store.on(self, name, Arc::new(handler), false, false)
    }

    pub fn on_with<F>(self: &Ctx, name: &str, handler: F, prepend: bool, global: bool) -> Disposable
    where
        F: Fn(crate::event::Call) -> BoxFuture<Ret> + Send + Sync + 'static,
    {
        self.store
            .on(self, name, Arc::new(handler), prepend, global)
    }

    pub fn once<F>(self: &Ctx, name: &str, handler: F) -> Disposable
    where
        F: Fn(crate::event::Call) -> BoxFuture<Ret> + Send + Sync + 'static,
    {
        let handler: Arc<F> = Arc::new(handler);
        let slot: Arc<Mutex<Option<Disposable>>> = Arc::new(Mutex::new(None));
        let fired = Arc::new(AtomicBool::new(false));
        let slot_in = slot.clone();
        let fired_in = fired.clone();
        let handler_in = handler.clone();
        let inner = self.on(name, move |call: crate::event::Call| {
            let slot = slot_in.clone();
            let fired = fired_in.clone();
            let handler = handler_in.clone();
            Box::pin(async move {
                if fired.swap(true, Ordering::SeqCst) {
                    return if call.next.is_linked() {
                        call.next.call(call.args).await
                    } else {
                        None
                    };
                }
                let taken = slot.lock().take();
                if let Some(disposable) = taken {
                    disposable.run().await;
                }
                crate::sync::enter_foreign();
                (handler)(call).await
            })
        });
        {
            let mut guard = slot.lock();
            if fired.load(Ordering::SeqCst) {
                drop(guard);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        inner.run().await;
                    });
                } else {
                    let fut = inner.run();
                    tokio::pin!(fut);
                    let waker = std::task::Waker::noop();
                    let mut cx = std::task::Context::from_waker(waker);
                    let _ = std::future::Future::poll(fut, &mut cx);
                }
            } else {
                *guard = Some(inner);
            }
        }

        let slot_out = slot;
        let fired_out = fired;
        Disposable::new(move || {
            Box::pin(async move {
                fired_out.store(true, Ordering::SeqCst);
                let taken = slot_out.lock().take();
                if let Some(disposable) = taken {
                    disposable.run().await;
                }
            })
        })
    }

    pub fn emit(self: &Ctx, name: &str, args: Args) -> BoxFuture<()> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Emit, &name, &ctx, args, None, None)
                .await;
        })
    }

    pub fn parallel(self: &Ctx, name: &str, args: Args) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Parallel, &name, &ctx, args, None, None)
                .await
        })
    }

    pub fn serial(self: &Ctx, name: &str, args: Args) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Serial, &name, &ctx, args, None, None)
                .await
        })
    }

    pub fn bail(self: &Ctx, name: &str, args: Args) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            ctx.store
                .dispatch(Mode::Bail, &name, &ctx, args, None, None)
                .await
        })
    }

    pub fn waterfall(
        self: &Ctx,
        name: &str,
        args: Args,
        tail: Option<BoxFuture<Ret>>,
        filter: Option<Filter>,
    ) -> BoxFuture<Ret> {
        let ctx = self.clone();
        let name = name.to_string();
        self.store
            .dispatch(Mode::Waterfall, &name, &ctx, args, tail, filter.as_ref())
    }

    pub fn hook_count(&self, name: &str) -> usize {
        self.store.hook_count(name)
    }

    pub fn effect<F>(self: &Ctx, setup: F) -> Disposable
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        self.fiber().effect(setup)
    }

    pub fn try_effect<F>(self: &Ctx, setup: F) -> std::result::Result<Disposable, String>
    where
        F: FnOnce(Ctx) -> Disposable + Send + 'static,
    {
        let Some(fiber) = self.fiber_opt() else {
            return Err("cannot create effect on inactive context".into());
        };
        fiber.try_effect(setup).map_err(|err| err.to_string())
    }

    pub fn generation_cancel_token(&self) -> crate::CancelToken {
        self.fiber_opt()
            .map(|fiber| fiber.generation_cancel_token())
            .unwrap_or_else(crate::CancelToken::already_cancelled)
    }

    pub fn spawn_scoped<F, Fut>(
        self: &Ctx,
        task: F,
    ) -> std::result::Result<crate::CancelToken, crate::SpawnScopedError>
    where
        F: FnOnce(crate::CancelToken) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let Some(fiber) = self.fiber_opt() else {
            return Err(crate::SpawnScopedError::InactiveFiber);
        };
        let correlation_id = self
            .correlation_id
            .clone()
            .or_else(crate::trace::current_correlation_id);
        fiber.spawn_scoped_inner(correlation_id, task)
    }

    pub fn try_plugin(
        self: &Ctx,
        plugin: Arc<dyn Plugin>,
        config: Config,
    ) -> std::result::Result<Arc<Fiber>, String> {
        match self.fiber_opt() {
            Some(fiber)
                if !fiber.is_disposed()
                    && !matches!(fiber.state(), FiberState::Disposed | FiberState::Unloading) => {}
            _ => {
                return Err(
                    "cannot mount plugin on a disposed context（上下文已经关闭或父 fiber 已离开）"
                        .into(),
                );
            }
        }
        let inject = plugin.inject();
        Ok(self.store.plugin(self, plugin, config, inject))
    }

    pub fn plugin(self: &Ctx, plugin: Arc<dyn Plugin>, config: Config) -> Arc<Fiber> {
        self.try_plugin(plugin, config)
            .unwrap_or_else(|err| panic!("{err}"))
    }

    pub fn plugin_and_await(
        self: &Ctx,
        plugin: Arc<dyn Plugin>,
        config: Config,
    ) -> BoxFuture<Result<Arc<Fiber>>> {
        let fiber = match self.try_plugin(plugin, config) {
            Ok(fiber) => fiber,
            Err(err) => return Box::pin(async move { Err(err.into()) }),
        };
        Box::pin(async move {
            fiber.settle().await;
            match fiber.error() {
                Some(err) => Err(err.into()),
                None => Ok(fiber),
            }
        })
    }

    pub fn inject<F>(self: &Ctx, inject: Inject, callback: F) -> Arc<Fiber>
    where
        F: Fn(Ctx) -> BoxFuture<Result<()>> + Send + Sync + 'static,
    {
        let plugin = Arc::new(crate::FnPlugin {
            name: "ctx.inject",
            key: crate::store::unique_key("ctx.inject"),
            inject,
            validator: None,
            f: Arc::new(move |ctx, _config| callback(ctx)),
        });
        self.plugin(plugin, Config::Null)
    }

    pub fn log(&self, level: Level, message: &str) {
        let name = self
            .fiber_opt()
            .map(|f| f.name())
            .unwrap_or_else(|| "root".to_string());
        self.store.log(level, &name, message);
    }

    pub fn is_active(&self) -> bool {
        self.fiber_opt()
            .map(|f| f.state() == FiberState::Active)
            .unwrap_or(false)
    }
}
