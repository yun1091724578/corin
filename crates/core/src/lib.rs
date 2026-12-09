#![forbid(unsafe_code)]

//! Corin 零 `unsafe` 确定性插件内核（DAG Tier 1，ADR 0001 / ADR 0015 / ADR 0016）。
//!
//! 负责服务容器（[`Store`]）、作用域上下文（[`Context`] / [`Ctx`]）、epoch 驱动的
//! 监督树生命周期（[`Fiber`]）、可逆资源管理（[`Disposable`]）、协作取消（[`CancelToken`]）、
//! 统一治理管线（[`CallAuthHook`] / [`MethodAllowList`] / [`CallInterceptor`] / [`TraceSink`]）、
//! 结构化五元组错误（[`ErrorPayload`]）以及内核同步原语纪律（[`sync`]）。
//!
//! 详细契约与非目标边界见仓库根目录 `docs/support-contract.md`。

mod blocking;
mod cancel;
mod context;
mod dyn_value;
mod error;
mod event;
mod fiber;
mod hook_scope;
mod iface;
mod interceptor;
mod policy;
mod scope;
mod store;
mod stream;
pub mod sync;
mod trace;
mod volatile;

pub use blocking::{run_blocking_io, BlockingError};
pub use cancel::CancelToken;
pub use context::{
    CallContext, CallOptions, CallerIdentity, Context, Ctx, MethodUnauthorized, ResolvedConfig,
};
pub use dyn_value::{
    group, panic_message, BoxFuture, Config, Disposable, Dyn, Error, ExternService, ExternValue,
    IfaceRef, IfaceVersionMismatch, Result, ServiceContract, ServiceFuture,
};
pub use error::{classify_error_code, to_error_payload, ErrorPayload};
pub use event::{is_bailed, Args, Call, Filter, Handler, Mode, Next, Ret};
pub use fiber::{
    BackgroundCleanupGuard, CleanupError, CleanupErrorKind, CloseReport, CloseStatus, EffectHandle,
    Fiber, FiberState, LifecyclePolicy, PendingInject, PendingReason, ReloadDeferred,
    SpawnScopedError, UpdateOutcome, UID_DISPOSED, UID_ROOT,
};
pub use hook_scope::{ScopeAnchor, ScopePredicate};
pub use iface::Iface;
pub use interceptor::{CallInterceptor, CallInvocation, CallOutcomeDetail, InterceptDecision};
pub use policy::{
    lifecycle_policy_for, method_allow_list_for, set_lifecycle_policy_for,
    set_method_allow_list_for, MethodAllowList,
};
pub use scope::Scope;
pub use store::{
    unique_key, with_optional_inject, with_provision, CallAuthHook, Check, FnPlugin, GetHook, Impl,
    Inject, Level, ListenerHook, LogSink, Plugin, PluginKey, ProvisionReport, RealmId,
    ResolveError, Runtime, ServiceInfo, SetHook, Store, ValidationError,
};
pub use stream::{
    AsyncStream, PushOutcome, StreamError, StreamErrorKind, StreamObserver, StreamOutcome,
    StreamSink, STREAM_WINDOW,
};
pub use trace::{
    current_call_id, current_caller_uid, current_correlation_id, enter_call_span,
    enter_correlation, scope_call_span, scope_correlation, CallSpanGuard, CorrelationGuard,
    Outcome, ScopedCallSpan, ScopedCorrelation, TraceRecord, TraceSink,
};
pub use volatile::{
    declare_volatile, diff_volatile_values, equal_except_volatile, path_value, split_path,
    validate_volatile_paths, values_at, without_volatile, VolatileRef, VolatileValues,
};

use std::sync::Arc;

pub fn mix(hash: u64, value: u64) -> u64 {
    let mut h = hash ^ value.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    h ^= h >> 30;
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94D0_49BB_1331_11EB);
    h ^ (h >> 31)
}

pub fn fnv(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xCBF2_9CE4_8422_2325;
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
    hash
}

pub struct App {
    pub store: Arc<Store>,
    pub root: Ctx,
}

impl App {
    pub fn new() -> Self {
        let store = Arc::new(Store::new());
        let root = crate::Fiber::root(&store);
        let splice: event::Handler = Arc::new(|call: event::Call| {
            let own = call
                .ctx
                .fiber_opt()
                .map(|fiber| fiber.own_hooks(event::INTERNAL_UPDATE))
                .unwrap_or_default();
            let ctx = call.ctx.clone();
            let args = call.args.clone();
            let next_args = call.args.clone();
            let cancel = call.cancel.clone();
            let downstream: BoxFuture<event::Ret> =
                Box::pin(async move { call.next.call(next_args).await });
            event::run_waterfall(own, ctx, args, downstream, cancel)
        });
        store.builtin_hook(&root, event::INTERNAL_UPDATE, splice, true, true);
        Self { store, root }
    }

    pub fn root_fiber(&self) -> Arc<crate::Fiber> {
        self.root.fiber()
    }

    pub fn set_trace_sink(&self, sink: Arc<dyn crate::TraceSink>) -> bool {
        self.store.install_trace_sink(sink)
    }

    pub fn set_call_auth_hook(&self, hook: Option<crate::CallAuthHook>) {
        self.store.set_call_auth_hook(hook);
    }

    pub fn add_call_auth_hook(&self, hook: crate::CallAuthHook) -> crate::Disposable {
        self.store.add_call_auth_hook(hook)
    }

    pub fn add_call_interceptor(
        &self,
        interceptor: Arc<dyn crate::CallInterceptor>,
    ) -> crate::Disposable {
        self.store.add_call_interceptor(interceptor)
    }

    pub fn set_lifecycle_policy(&self, policy: LifecyclePolicy) -> std::result::Result<(), String> {
        self.store.set_lifecycle_policy(policy)
    }

    pub fn lifecycle_policy(&self) -> LifecyclePolicy {
        self.store.lifecycle_policy()
    }

    pub async fn plugin(&self, plugin: Arc<dyn Plugin>, config: Config) -> Result<Arc<Fiber>> {
        self.root.plugin_and_await(plugin, config).await
    }

    pub async fn close_with_report(self, timeout: Option<std::time::Duration>) -> CloseReport {
        let root = self.root_fiber();
        let report = root.dispose_with_report(timeout).await;
        if report.still_running {
            let store = self.store.clone();
            let root_ctx = self.root;
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let finalize_guard = root.defer_background_cleanup_without_error();
                let finalize_id = finalize_guard.id();
                handle.spawn(async move {
                    root.wait_disposed().await;
                    store.wait_background_cleanups_except(finalize_id).await;
                    store.clear_hooks();
                    drop(root_ctx);
                    drop(finalize_guard);
                });
            } else {
                store.clear_hooks();
                drop(root_ctx);
            }
        } else {
            self.store.clear_hooks();
        }
        report
    }

    pub async fn close(self) {
        let root = self.root_fiber();
        let reentrant = root.is_current_task_waited_by();
        root.dispose().await;
        if reentrant {
            let store = self.store.clone();
            let root_ctx = self.root;
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    root.wait_disposed().await;
                    store.clear_hooks();
                    drop(root_ctx);
                });
            } else {
                self.store.clear_hooks();
                drop(root_ctx);
            }
        } else {
            self.store.clear_hooks();
        }
    }
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

pub fn plugin_fn<F>(name: &'static str, inject: Inject, apply: F) -> Arc<dyn Plugin>
where
    F: Fn(Ctx, Config) -> BoxFuture<Result<()>> + Send + Sync + 'static,
{
    Arc::new(FnPlugin {
        name,
        key: store::unique_key(name),
        inject,
        validator: None,
        f: Arc::new(apply),
    })
}

pub fn plugin_fn_validated<F, V>(
    name: &'static str,
    inject: Inject,
    validate: V,
    apply: F,
) -> Arc<dyn Plugin>
where
    F: Fn(Ctx, Config) -> BoxFuture<Result<()>> + Send + Sync + 'static,
    V: Fn(Config) -> std::result::Result<Config, ValidationError> + Send + Sync + 'static,
{
    Arc::new(FnPlugin {
        name,
        key: store::unique_key(name),
        inject,
        validator: Some(Arc::new(validate)),
        f: Arc::new(apply),
    })
}
