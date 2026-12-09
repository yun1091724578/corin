use crate::dyn_value::{BoxFuture, Config, Disposable, Dyn, Result};
use crate::event::{self, Args, Filter, Handler, Mode, Ret};
use crate::fiber::Fiber;
use crate::sync::Mutex;
use crate::Ctx;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use super::types::{GetHook, Inject, ListenerHook, Plugin, Runtime, SetHook};
use super::Store;

impl Store {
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
                .iter()
                .map(|(_, hook)| hook.clone())
                .collect();
            for hook in listener_hooks {
                crate::sync::enter_foreign();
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
                let mut hooks = store.hooks.lock();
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
                    let mut hooks = store2.hooks.lock();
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
        self.hooks.lock().get(name).map(|l| l.len()).unwrap_or(0)
    }

    pub(crate) fn abort_on_root_drop(&self, root_fiber: &Arc<Fiber>) {
        if root_fiber.is_disposed() {
            self.clear_hooks();
            return;
        }
        let runtimes = std::mem::take(&mut *self.runtimes.lock());
        let mut fibers = Vec::new();
        for runtime in &runtimes {
            let mut list = runtime.fibers.lock();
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
        let old_impls = std::mem::take(&mut *self.impls.lock());
        let old_auth = self.update_call_auth(std::mem::take);
        let old_interceptors = std::mem::take(&mut *self.call_interceptors.lock());
        self.has_call_interceptors.store(false, Ordering::Release);
        let old_ext = std::mem::take(&mut *self.extensions.lock());
        let old_plugin_obs = std::mem::take(&mut *self.plugin_observers.lock());
        let old_async_plugin_obs = std::mem::take(&mut *self.async_plugin_dispose_observers.lock());
        let old_commit_obs = std::mem::take(&mut *self.commit_observers.lock());
        let old_async_commit_obs = std::mem::take(&mut *self.async_commit_observers.lock());
        let old_listener_hooks = std::mem::take(&mut *self.listener_hooks.lock());
        self.has_listener_hooks.store(false, Ordering::Release);
        let old_get_hooks = std::mem::take(&mut *self.get_hooks.lock());
        self.has_get_hooks.store(false, Ordering::Release);
        let old_set_hooks = std::mem::take(&mut *self.set_hooks.lock());
        self.has_set_hooks.store(false, Ordering::Release);
        let old_collectors = std::mem::take(&mut *self.cleanup_collectors.lock());
        let old_bg = std::mem::take(&mut *self.background_cleanups.lock());

        for fiber in &fibers {
            fiber.clear_deps_for_drop();
            fiber.clear_context();
        }
        root_fiber.clear_deps_for_drop();
        root_fiber.clear_context();

        drop(disposables);
        drop(old_impls);
        drop(old_auth);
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
        let old = std::mem::take(&mut *self.hooks.lock());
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
                let mut list = store.listener_hooks.lock();
                list.push((sn, hook));
                store.has_listener_hooks.store(true, Ordering::Release);
            }
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = {
                    let mut list = store2.listener_hooks.lock();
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
                let mut list = store.get_hooks.lock();
                list.push((sn, hook));
                store.has_get_hooks.store(true, Ordering::Release);
            }
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = {
                    let mut list = store2.get_hooks.lock();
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
                let mut list = store.set_hooks.lock();
                list.push((sn, hook));
                store.has_set_hooks.store(true, Ordering::Release);
            }
            let store2 = store.clone();
            crate::Disposable::sync(move || {
                let removed = {
                    let mut list = store2.set_hooks.lock();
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

    pub(super) fn handlers(&self, name: &str, filter: Option<&Filter>, from: &Ctx) -> Vec<Handler> {
        let dispatch_scope = from.scope();
        let snapshot = {
            let hooks = self.hooks.lock();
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
        let hooks = self.hooks.lock();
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

    pub(super) fn runtime_for(self: &Arc<Self>, plugin: &Arc<dyn Plugin>) -> Arc<Runtime> {
        let key = plugin.key();
        let mut runtimes = self.runtimes.lock();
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
        self.runtimes.lock().len()
    }

    pub fn fibers_by_plugin_name(&self, name: &str) -> Vec<Arc<Fiber>> {
        self.runtimes
            .lock()
            .iter()
            .filter(|runtime| runtime.name == name)
            .flat_map(|runtime| runtime.fibers.lock().clone())
            .collect()
    }

    pub(crate) fn bind_root_fiber(&self, fiber: &Arc<Fiber>) {
        *self.root_fiber.lock() = Some(Arc::downgrade(fiber));
    }

    pub fn root_fiber(&self) -> Option<Arc<Fiber>> {
        self.root_fiber.lock().as_ref().and_then(Weak::upgrade)
    }

    pub fn inventory(&self) -> Vec<(String, usize, String)> {
        self.runtimes
            .lock()
            .iter()
            .map(|runtime| {
                (
                    runtime.name.clone(),
                    runtime.fibers.lock().len(),
                    runtime.key.to_string(),
                )
            })
            .collect()
    }

    pub fn delete_plugin(&self, key: &str) -> Vec<Arc<Fiber>> {
        let mut removed_runtimes = Vec::new();
        let mut fibers = Vec::new();
        {
            let mut runtimes = self.runtimes.lock();
            let mut i = 0;
            while i < runtimes.len() {
                if !runtimes[i].retired.load(Ordering::Acquire) && &*runtimes[i].key == key {
                    runtimes[i].retired.store(true, Ordering::Release);
                    let live = runtimes[i].fibers.lock().clone();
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
        let mut runtimes = self.runtimes.lock();
        if runtime.retired.load(Ordering::Acquire) {
            return false;
        }
        if !runtimes.iter().any(|r| Arc::ptr_eq(r, runtime)) {
            runtimes.push(runtime.clone());
        }
        runtime.fibers.lock().push(fiber.clone());
        true
    }

    pub(crate) fn unregister_fiber(&self, runtime: &Arc<Runtime>, fiber: &Arc<Fiber>) {
        let mut removed_fibers = Vec::new();
        let mut removed_runtimes = Vec::new();
        {
            let mut runtimes = self.runtimes.lock();
            let is_empty = {
                let mut fibers = runtime.fibers.lock();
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
