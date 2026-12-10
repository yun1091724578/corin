use crate::dyn_value::{BoxFuture, Disposable, Dyn, Result};
use crate::event::{self, Args, Filter, Mode};
use crate::fiber::Fiber;
use crate::Ctx;
use std::sync::Arc;

use super::types::{
    Check, Impl, Level, Plugin, ProvisionReport, RealmId, ResolveError, Runtime, ServiceInfo,
};
use super::Store;

impl Store {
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
        if let Some(value) = self.get_hooks.find_map(|hook| hook(ctx, name)) {
            return Ok((value, None));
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

    pub(super) fn try_get_with_owner(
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
        let impl_ = self.impls.lock().get(&realm).cloned()?;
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
        let value = impl_.get();
        if let Some(check) = impl_.check.clone() {
            let passed = crate::sync::catch_foreign(|| check(&value)).unwrap_or(false);
            if !passed {
                return None;
            }
        }
        Some((value, owner_fiber))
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
                let mut impls = store.impls.lock();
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
            let impl_id = impl_.id;
            let store2 = Arc::clone(&store);
            let hook_ctx2 = event::HookCtx::from_ctx(&ctx);
            let name2 = name_owned.clone();
            Ok(Disposable::new(move || {
                Box::pin(async move {
                    let removed = {
                        let mut impls = store2.impls.lock();
                        if impls
                            .get(&realm)
                            .is_some_and(|existing| existing.id == impl_id)
                        {
                            impls.remove(&realm)
                        } else {
                            None
                        }
                    };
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
                        provider.remove_dep_for_impl(&name2, realm, impl_id);
                        provider.committed_remove_for_impl(&name2, realm, impl_id);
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
        if let Some(result) = self.set_hooks.find_map(|hook| hook(ctx, name, &value)) {
            return result;
        }
        let Some(caller_fiber) = ctx.fiber_opt() else {
            return Err(format!("cannot set property \"{name}\" on inactive context").into());
        };
        if caller_fiber.is_disposed() {
            return Err(format!("cannot set property \"{name}\" on disposed fiber").into());
        }
        let realm = self.realm_of(ctx, name);
        let impl_ = {
            let impls = self.impls.lock();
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
            let mut slot = impl_.value.lock();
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

    pub(super) fn notify_inner(
        self: &Arc<Self>,
        names: &[&str],
        provider_ctx: &Ctx,
        realm_override: Option<RealmId>,
        broadcast_events: bool,
    ) -> Vec<Arc<Fiber>> {
        let mut touched: Vec<Arc<Fiber>> = Vec::new();
        let runtimes: Vec<Arc<Runtime>> = self.runtimes.lock().clone();
        for runtime in runtimes {
            let fibers: Vec<Arc<Fiber>> = runtime.fibers.lock().clone();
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
        let runtimes: Vec<Arc<Runtime>> = self.runtimes.lock().clone();
        let mut out = Vec::new();
        for runtime in runtimes {
            let fibers: Vec<Arc<Fiber>> = runtime.fibers.lock().clone();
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
            let impls = self.impls.lock();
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
        for runtime in self.runtimes.lock().clone() {
            for fiber in runtime.fibers.lock().clone() {
                out.push(self.check_provision(&runtime.plugin, &fiber));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use crate::{plugin_fn, App, Config, Ctx, Disposable, Dyn, Inject};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn provide_checked_returns_exact_value_that_passed_predicate() {
        let app = App::new();
        let ctx_for_check = app.root.clone();
        let armed = Arc::new(AtomicBool::new(false));
        let armed_cb = Arc::clone(&armed);

        let _disp = app
            .root
            .provide_checked(
                "checked_svc",
                Dyn::new(1_u32),
                Arc::new(move |val| {
                    let is_one = val.downcast::<u32>().as_deref().copied() == Some(1);
                    if is_one && armed_cb.swap(false, Ordering::SeqCst) {
                        let _ = ctx_for_check.set("checked_svc", Dyn::new(999_u32));
                    }
                    is_one
                }),
            )
            .unwrap();

        armed.store(true, Ordering::SeqCst);
        let got = app.root.get("checked_svc").unwrap();
        assert_eq!(got.downcast::<u32>().as_deref().copied(), Some(1));
        assert!(app.root.get("checked_svc").is_none());
        app.close().await;
    }

    #[tokio::test]
    async fn old_registration_cleanup_preserves_reregistered_records() {
        let app = App::new();
        let first_disp = app.root.provide("rebind_svc", Dyn::new(10_u32)).unwrap();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let block_once = Arc::new(AtomicBool::new(true));
        let started_cb = Arc::clone(&started);
        let release_cb = Arc::clone(&release);
        let block_once_cb = Arc::clone(&block_once);

        let consumer = app
            .plugin(
                plugin_fn(
                    "blocking-consumer",
                    Inject::of(&["rebind_svc"]),
                    move |ctx: Ctx, _| {
                        let started = Arc::clone(&started_cb);
                        let release = Arc::clone(&release_cb);
                        let block_once = Arc::clone(&block_once_cb);
                        Box::pin(async move {
                            ctx.effect(move |_| {
                                Disposable::new(move || {
                                    Box::pin(async move {
                                        if block_once.swap(false, Ordering::SeqCst) {
                                            started.notify_one();
                                            release.notified().await;
                                        }
                                    })
                                })
                            });
                            Ok(())
                        })
                    },
                ),
                Config::Null,
            )
            .await
            .unwrap();
        consumer.settle().await;

        let dispose_task = tokio::spawn(async move {
            first_disp.run().await;
        });
        started.notified().await;

        let _second_disp = app.root.provide("rebind_svc", Dyn::new(20_u32)).unwrap();
        release.notify_one();
        dispose_task.await.unwrap();

        assert_eq!(
            app.root
                .get("rebind_svc")
                .and_then(|v| v.downcast::<u32>().as_deref().copied()),
            Some(20)
        );
        let root_fiber = app.root.fiber_opt().unwrap();
        let realm = app.root.store.realm_of(&app.root, "rebind_svc");
        assert!(root_fiber.committed("rebind_svc", realm).is_some());
        app.close().await;
    }
}
