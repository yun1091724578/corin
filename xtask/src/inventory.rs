use std::collections::HashMap;
use std::path::{Path, PathBuf};

struct PublicItem {
    item: &'static str,
    kind: &'static str,
    source: &'static str,
    marker: &'static str,
}

const PUBLIC_ITEMS: &[PublicItem] = &[
    PublicItem {
        item: "App",
        kind: "struct",
        source: "crates/core/src/lib.rs",
        marker: "pub struct App",
    },
    PublicItem {
        item: "App::set_trace_sink",
        kind: "fn",
        source: "crates/core/src/lib.rs",
        marker: "pub fn set_trace_sink",
    },
    PublicItem {
        item: "App::set_call_auth_hook",
        kind: "fn",
        source: "crates/core/src/lib.rs",
        marker: "pub fn set_call_auth_hook",
    },
    PublicItem {
        item: "App::add_call_auth_hook",
        kind: "fn",
        source: "crates/core/src/lib.rs",
        marker: "pub fn add_call_auth_hook",
    },
    PublicItem {
        item: "App::add_call_interceptor",
        kind: "fn",
        source: "crates/core/src/lib.rs",
        marker: "pub fn add_call_interceptor",
    },
    PublicItem {
        item: "CallInterceptor",
        kind: "trait",
        source: "crates/core/src/interceptor.rs",
        marker: "pub trait CallInterceptor",
    },
    PublicItem {
        item: "CallOutcomeDetail",
        kind: "struct",
        source: "crates/core/src/interceptor.rs",
        marker: "pub struct CallOutcomeDetail",
    },
    PublicItem {
        item: "CallInterceptor::after_call_detail",
        kind: "fn",
        source: "crates/core/src/interceptor.rs",
        marker: "fn after_call_detail(",
    },
    PublicItem {
        item: "CallOptions::with_timeout",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_timeout(",
    },
    PublicItem {
        item: "CallOptions::with_deadline_ms",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {\n        self.timeout = Some(std::time::Duration::from_millis(deadline_ms));",
    },
    PublicItem {
        item: "CallOptions::with_correlation_id",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_correlation_id(mut self, correlation_id: impl Into<Arc<str>>) -> Self {\n        self.correlation_id = Some(correlation_id.into());\n        self\n    }\n\n    pub fn cancel(&self)",
    },
    PublicItem {
        item: "CallContext::deadline_ms",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn deadline_ms(&self) -> Option<u64> {\n        self.deadline.map(Deadline::milliseconds)\n    }",
    },
    PublicItem {
        item: "CallContext::with_caller",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_caller(",
    },
    PublicItem {
        item: "CallContext::with_correlation_id",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_correlation_id(mut self, correlation_id: impl Into<Arc<str>>) -> Self {\n        self.correlation_id = Some(correlation_id.into());\n        self\n    }\n\n    pub fn with_deadline_ms(",
    },
    PublicItem {
        item: "CallContext::with_deadline_ms",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {\n        self.deadline = Some(Deadline::new(",
    },
    PublicItem {
        item: "CallContext::with_span_ids",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_span_ids(",
    },
    PublicItem {
        item: "BlockingError",
        kind: "enum",
        source: "crates/core/src/blocking.rs",
        marker: "pub enum BlockingError",
    },
    PublicItem {
        item: "CallContext::child_options",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn child_options(",
    },
    PublicItem {
        item: "run_tracked_blocking_io",
        kind: "fn",
        source: "crates/core/src/blocking.rs",
        marker: "pub async fn run_tracked_blocking_io",
    },
    PublicItem {
        item: "Mounted::publish",
        kind: "fn",
        source: "crates/sdk/src/mounted.rs",
        marker: "pub fn publish(",
    },
    PublicItem {
        item: "Mounted::current",
        kind: "fn",
        source: "crates/sdk/src/mounted.rs",
        marker: "pub fn current(",
    },
    PublicItem {
        item: "Mounted",
        kind: "struct",
        source: "crates/sdk/src/mounted.rs",
        marker: "pub struct Mounted",
    },
    PublicItem {
        item: "WorkerSupervisor::with_required_capabilities",
        kind: "fn",
        source: "crates/process/src/supervisor/mod.rs",
        marker: "pub fn with_required_capabilities(",
    },
    PublicItem {
        item: "WorkerSupervisor::forward",
        kind: "fn",
        source: "crates/process/src/supervisor/calls.rs",
        marker: "pub async fn forward(",
    },
    PublicItem {
        item: "WorkerSupervisor::forward_stream",
        kind: "fn",
        source: "crates/process/src/supervisor/calls.rs",
        marker: "pub async fn forward_stream(",
    },
    PublicItem {
        item: "ForwardStream",
        kind: "struct",
        source: "crates/process/src/supervisor/mod.rs",
        marker: "pub struct ForwardStream",
    },
    PublicItem {
        item: "ExternServiceWorkerAdapter::with_capability",
        kind: "fn",
        source: "crates/process/src/async_worker/adapter.rs",
        marker: "pub fn with_capability(",
    },
    PublicItem {
        item: "run_blocking_io",
        kind: "fn",
        source: "crates/core/src/blocking.rs",
        marker: "pub async fn run_blocking_io",
    },
    PublicItem {
        item: "ExternService::is_method_stream",
        kind: "fn",
        source: "crates/core/src/dyn_value.rs",
        marker: "fn is_method_stream(",
    },
    PublicItem {
        item: "CallInvocation",
        kind: "struct",
        source: "crates/core/src/interceptor.rs",
        marker: "pub struct CallInvocation",
    },
    PublicItem {
        item: "InterceptDecision",
        kind: "enum",
        source: "crates/core/src/interceptor.rs",
        marker: "pub enum InterceptDecision",
    },
    PublicItem {
        item: "CallContext::call_id",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn call_id(&self) -> u64",
    },
    PublicItem {
        item: "CallContext::parent_call_id",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn parent_call_id(&self) -> u64",
    },
    PublicItem {
        item: "current_call_id",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn current_call_id() -> u64",
    },
    PublicItem {
        item: "enter_call_span",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn enter_call_span(call_id: u64)",
    },
    PublicItem {
        item: "scope_call_span",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn scope_call_span<F: Future>",
    },
    PublicItem {
        item: "App::set_lifecycle_policy",
        kind: "fn",
        source: "crates/core/src/lib.rs",
        marker: "pub fn set_lifecycle_policy(",
    },
    PublicItem {
        item: "App::lifecycle_policy",
        kind: "fn",
        source: "crates/core/src/lib.rs",
        marker: "pub fn lifecycle_policy(&self) -> LifecyclePolicy",
    },
    PublicItem {
        item: "App::close_with_report",
        kind: "fn",
        source: "crates/core/src/lib.rs",
        marker: "pub async fn close_with_report(",
    },
    PublicItem {
        item: "Store::set_lifecycle_policy",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn set_lifecycle_policy(",
    },
    PublicItem {
        item: "Store::lifecycle_policy",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn lifecycle_policy(&self) -> crate::fiber::LifecyclePolicy",
    },
    PublicItem {
        item: "Store::pending_background_cleanups",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn pending_background_cleanups(&self) -> usize",
    },
    PublicItem {
        item: "Store::wait_background_cleanups",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub async fn wait_background_cleanups(&self)",
    },
    PublicItem {
        item: "CallAuthHook",
        kind: "type",
        source: "crates/core/src/store.rs",
        marker: "pub type CallAuthHook =",
    },
    PublicItem {
        item: "Store::has_call_auth_hook",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn has_call_auth_hook(&self) -> bool",
    },
    PublicItem {
        item: "Store::authorize_call",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn authorize_call(",
    },
    PublicItem {
        item: "Store::plugin_with_host_label",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn plugin_with_host_label(",
    },
    PublicItem {
        item: "CallerIdentity",
        kind: "struct",
        source: "crates/core/src/context.rs",
        marker: "pub struct CallerIdentity",
    },
    PublicItem {
        item: "MethodUnauthorized",
        kind: "struct",
        source: "crates/core/src/context.rs",
        marker: "pub struct MethodUnauthorized",
    },
    PublicItem {
        item: "Context::caller_identity",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn caller_identity(&self) -> CallerIdentity",
    },
    PublicItem {
        item: "Fiber::host_label",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn host_label(&self) -> Option<&str>",
    },
    PublicItem {
        item: "Store::record_trace",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn record_trace",
    },
    PublicItem {
        item: "Store::has_trace_sink",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn has_trace_sink",
    },
    PublicItem {
        item: "Store::services_of",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn services_of",
    },
    PublicItem {
        item: "ServiceInfo",
        kind: "struct",
        source: "crates/core/src/store.rs",
        marker: "pub struct ServiceInfo",
    },
    PublicItem {
        item: "current_caller_uid",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn current_caller_uid",
    },
    PublicItem {
        item: "current_correlation_id",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn current_correlation_id",
    },
    PublicItem {
        item: "enter_correlation",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn enter_correlation",
    },
    PublicItem {
        item: "scope_correlation",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn scope_correlation",
    },
    PublicItem {
        item: "TraceRecord",
        kind: "struct",
        source: "crates/core/src/trace.rs",
        marker: "pub struct TraceRecord",
    },
    PublicItem {
        item: "TraceRecord::new",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn new(\n        ts_ms: u64,",
    },
    PublicItem {
        item: "TraceRecord::with_variant_sha256",
        kind: "fn",
        source: "crates/core/src/trace.rs",
        marker: "pub fn with_variant_sha256(",
    },
    PublicItem {
        item: "Outcome",
        kind: "enum",
        source: "crates/core/src/trace.rs",
        marker: "pub enum Outcome",
    },
    PublicItem {
        item: "TraceSink",
        kind: "trait",
        source: "crates/core/src/trace.rs",
        marker: "pub trait TraceSink",
    },
    PublicItem {
        item: "Context",
        kind: "struct",
        source: "crates/core/src/context.rs",
        marker: "pub struct Context",
    },
    PublicItem {
        item: "Context::with_correlation",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn with_correlation(",
    },
    PublicItem {
        item: "Context::correlation_id",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn correlation_id(&self) -> Option<&str> {\n        self.correlation_id.as_deref()\n    }\n\n    pub fn correlation_id_arc(&self)",
    },
    PublicItem {
        item: "Context::correlation_id_arc",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn correlation_id_arc(&self) -> Option<Arc<str>> {\n        self.correlation_id.clone()\n    }\n\n    pub fn isolate(",
    },
    PublicItem {
        item: "Context::spawn_scoped",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn spawn_scoped<",
    },
    PublicItem {
        item: "CallOptions",
        kind: "struct",
        source: "crates/core/src/context.rs",
        marker: "pub struct CallOptions",
    },
    PublicItem {
        item: "CallContext",
        kind: "struct",
        source: "crates/core/src/context.rs",
        marker: "pub struct CallContext",
    },
    PublicItem {
        item: "CallContext::record_variant_sha256",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn record_variant_sha256(",
    },
    PublicItem {
        item: "CallContext::variant_sha256",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn variant_sha256(",
    },
    PublicItem {
        item: "Context::call_iface_with",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn call_iface_with(",
    },
    PublicItem {
        item: "Context::call_iface_stream_with",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn call_iface_stream_with(",
    },
    PublicItem {
        item: "Ctx",
        kind: "type alias",
        source: "crates/core/src/context.rs",
        marker: "pub type Ctx = Arc<Context>",
    },
    PublicItem {
        item: "Fiber",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct Fiber",
    },
    PublicItem {
        item: "Fiber::spawn_scoped",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn spawn_scoped<",
    },
    PublicItem {
        item: "Fiber::scoped_task_count",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn scoped_task_count(&self) -> usize",
    },
    PublicItem {
        item: "SpawnScopedError",
        kind: "enum",
        source: "crates/core/src/fiber.rs",
        marker: "pub enum SpawnScopedError",
    },
    PublicItem {
        item: "ReloadDeferred",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct ReloadDeferred",
    },
    PublicItem {
        item: "LifecyclePolicy",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct LifecyclePolicy",
    },
    PublicItem {
        item: "LifecyclePolicy::new",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn new(\n        apply_timeout_ms: Option<u64>,",
    },
    PublicItem {
        item: "CleanupErrorKind",
        kind: "enum",
        source: "crates/core/src/fiber.rs",
        marker: "pub enum CleanupErrorKind",
    },
    PublicItem {
        item: "CleanupError",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct CleanupError",
    },
    PublicItem {
        item: "CloseStatus",
        kind: "enum",
        source: "crates/core/src/fiber.rs",
        marker: "pub enum CloseStatus",
    },
    PublicItem {
        item: "CloseReport",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct CloseReport",
    },
    PublicItem {
        item: "BackgroundCleanupGuard",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct BackgroundCleanupGuard",
    },
    PublicItem {
        item: "Fiber::cleanup_errors",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn cleanup_errors(&self) -> Vec<CleanupError>",
    },
    PublicItem {
        item: "Fiber::record_cleanup_error",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn record_cleanup_error(&self, kind: CleanupErrorKind, message: impl Into<String>)",
    },
    PublicItem {
        item: "Fiber::defer_background_cleanup",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn defer_background_cleanup(&self) -> BackgroundCleanupGuard",
    },
    PublicItem {
        item: "Fiber::pending_background_cleanups",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn pending_background_cleanups(&self) -> usize",
    },
    PublicItem {
        item: "Fiber::wait_background_cleanups",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub async fn wait_background_cleanups(&self)",
    },
    PublicItem {
        item: "Fiber::should_offload_dispose",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn should_offload_dispose(&self) -> bool",
    },
    PublicItem {
        item: "Fiber::dispose_with_report",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn dispose_with_report(",
    },
    PublicItem {
        item: "FiberState",
        kind: "enum",
        source: "crates/core/src/fiber.rs",
        marker: "pub enum FiberState",
    },
    PublicItem {
        item: "Plugin",
        kind: "trait",
        source: "crates/core/src/store.rs",
        marker: "pub trait Plugin",
    },
    PublicItem {
        item: "ExternService",
        kind: "trait",
        source: "crates/core/src/dyn_value.rs",
        marker: "pub trait ExternService",
    },
    PublicItem {
        item: "ExternService::track_in_flight_calls",
        kind: "fn",
        source: "crates/core/src/dyn_value.rs",
        marker: "fn track_in_flight_calls(",
    },
    PublicItem {
        item: "ExternService::variant_sha256",
        kind: "fn",
        source: "crates/core/src/dyn_value.rs",
        marker: "fn variant_sha256(",
    },
    PublicItem {
        item: "ServiceContract",
        kind: "trait",
        source: "crates/core/src/dyn_value.rs",
        marker: "pub trait ServiceContract",
    },
    PublicItem {
        item: "ExternValue",
        kind: "struct",
        source: "crates/core/src/dyn_value.rs",
        marker: "pub struct ExternValue",
    },
    PublicItem {
        item: "IfaceRef",
        kind: "struct",
        source: "crates/core/src/dyn_value.rs",
        marker: "pub struct IfaceRef",
    },
    PublicItem {
        item: "ResolveError",
        kind: "enum",
        source: "crates/core/src/store.rs",
        marker: "pub enum ResolveError",
    },
    PublicItem {
        item: "IfaceVersionMismatch",
        kind: "struct",
        source: "crates/core/src/dyn_value.rs",
        marker: "pub struct IfaceVersionMismatch",
    },
    PublicItem {
        item: "ErrorPayload",
        kind: "struct",
        source: "crates/core/src/error.rs",
        marker: "pub struct ErrorPayload",
    },
    PublicItem {
        item: "classify_error_code",
        kind: "fn",
        source: "crates/core/src/error.rs",
        marker: "pub fn classify_error_code<",
    },
    PublicItem {
        item: "to_error_payload",
        kind: "fn",
        source: "crates/core/src/error.rs",
        marker: "pub fn to_error_payload(",
    },
    PublicItem {
        item: "Plugin::version",
        kind: "method",
        source: "crates/core/src/store.rs",
        marker: "fn version(&self) -> Option<&str> {\n        None\n    }",
    },
    PublicItem {
        item: "Plugin::optional_inject",
        kind: "method",
        source: "crates/core/src/store.rs",
        marker: "fn optional_inject(&self) -> Vec<String> {\n        Vec::new()\n    }",
    },
    PublicItem {
        item: "with_optional_inject",
        kind: "fn",
        source: "crates/core/src/store.rs",
        marker: "pub fn with_optional_inject(",
    },
    PublicItem {
        item: "Plugin::config_schema",
        kind: "method",
        source: "crates/core/src/store.rs",
        marker: "fn config_schema(&self) -> Option<String> {\n        None\n    }",
    },
    PublicItem {
        item: "PendingReason",
        kind: "enum",
        source: "crates/core/src/fiber.rs",
        marker: "pub enum PendingReason",
    },
    PublicItem {
        item: "PendingInject",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct PendingInject",
    },
    PublicItem {
        item: "Fiber::pending_injects",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn pending_injects(&self) -> Vec<PendingInject>",
    },
    PublicItem {
        item: "STREAM_WINDOW",
        kind: "const",
        source: "crates/core/src/stream.rs",
        marker: "pub const STREAM_WINDOW",
    },
    PublicItem {
        item: "StreamErrorKind",
        kind: "enum",
        source: "crates/core/src/stream.rs",
        marker: "pub enum StreamErrorKind",
    },
    PublicItem {
        item: "StreamError",
        kind: "struct",
        source: "crates/core/src/stream.rs",
        marker: "pub struct StreamError",
    },
    PublicItem {
        item: "StreamSink::fail_error",
        kind: "fn",
        source: "crates/core/src/stream.rs",
        marker: "pub fn fail_error(",
    },
    PublicItem {
        item: "StreamSink::fail_after_drain",
        kind: "fn",
        source: "crates/core/src/stream.rs",
        marker: "pub fn fail_after_drain(",
    },
    PublicItem {
        item: "EffectHandle",
        kind: "struct",
        source: "crates/core/src/fiber.rs",
        marker: "pub struct EffectHandle",
    },
    PublicItem {
        item: "Fiber::try_effect_handle",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn try_effect_handle<",
    },
    PublicItem {
        item: "Fiber::generation_cancel_token",
        kind: "fn",
        source: "crates/core/src/fiber.rs",
        marker: "pub fn generation_cancel_token(&self) -> CancelToken",
    },
    PublicItem {
        item: "Context::generation_cancel_token",
        kind: "fn",
        source: "crates/core/src/context.rs",
        marker: "pub fn generation_cancel_token(&self) -> crate::CancelToken",
    },
    PublicItem {
        item: "CancelToken::already_cancelled",
        kind: "fn",
        source: "crates/core/src/cancel.rs",
        marker: "pub fn already_cancelled() -> Self",
    },
    PublicItem {
        item: "CancelToken::child",
        kind: "fn",
        source: "crates/core/src/cancel.rs",
        marker: "pub fn child(&self) -> Self",
    },
    PublicItem {
        item: "CancelToken::link_all",
        kind: "fn",
        source: "crates/core/src/cancel.rs",
        marker: "pub fn link_all<'a>(",
    },
    PublicItem {
        item: "set_lifecycle_policy_for",
        kind: "fn",
        source: "crates/core/src/policy.rs",
        marker: "pub fn set_lifecycle_policy_for(",
    },
    PublicItem {
        item: "lifecycle_policy_for",
        kind: "fn",
        source: "crates/core/src/policy.rs",
        marker: "pub fn lifecycle_policy_for(",
    },
    PublicItem {
        item: "MethodAllowList",
        kind: "struct",
        source: "crates/core/src/policy.rs",
        marker: "pub struct MethodAllowList",
    },
    PublicItem {
        item: "MethodAllowList::allow_row_declared_injects",
        kind: "fn",
        source: "crates/core/src/policy.rs",
        marker: "pub fn allow_row_declared_injects(",
    },
    PublicItem {
        item: "MethodAllowList::allow_plugin_declared_injects",
        kind: "fn",
        source: "crates/core/src/policy.rs",
        marker: "pub fn allow_plugin_declared_injects(",
    },
    PublicItem {
        item: "set_method_allow_list_for",
        kind: "fn",
        source: "crates/core/src/policy.rs",
        marker: "pub fn set_method_allow_list_for(",
    },
    PublicItem {
        item: "method_allow_list_for",
        kind: "fn",
        source: "crates/core/src/policy.rs",
        marker: "pub fn method_allow_list_for(",
    },
    PublicItem {
        item: "service",
        kind: "attribute macro",
        source: "crates/macros/src/lib.rs",
        marker: "pub fn service(",
    },
    PublicItem {
        item: "service_impl",
        kind: "attribute macro",
        source: "crates/macros/src/lib.rs",
        marker: "pub fn service_impl(",
    },
    PublicItem {
        item: "ProcessServiceConfig",
        kind: "struct",
        source: "crates/process/src/service.rs",
        marker: "pub struct ProcessServiceConfig",
    },
    PublicItem {
        item: "ProcessService",
        kind: "struct",
        source: "crates/process/src/service.rs",
        marker: "pub struct ProcessService {",
    },
    PublicItem {
        item: "ProcessPlugin",
        kind: "struct",
        source: "crates/process/src/service.rs",
        marker: "pub struct ProcessPlugin",
    },
    PublicItem {
        item: "WorkerSpec",
        kind: "struct",
        source: "crates/process/src/supervisor.rs",
        marker: "pub struct WorkerSpec",
    },
    PublicItem {
        item: "WorkerSupervisor",
        kind: "struct",
        source: "crates/process/src/supervisor.rs",
        marker: "pub struct WorkerSupervisor",
    },
    PublicItem {
        item: "JobLimits",
        kind: "struct",
        source: "crates/process/src/os_job.rs",
        marker: "pub struct JobLimits",
    },
    PublicItem {
        item: "MethodIoSchema",
        kind: "struct",
        source: "crates/process/src/schema.rs",
        marker: "pub struct MethodIoSchema",
    },
    PublicItem {
        item: "validate_json_schema",
        kind: "fn",
        source: "crates/process/src/schema.rs",
        marker: "pub fn validate_json_schema(",
    },
    PublicItem {
        item: "HostToWorker",
        kind: "enum",
        source: "crates/process/src/wire.rs",
        marker: "pub enum HostToWorker",
    },
    PublicItem {
        item: "WorkerToHost",
        kind: "enum",
        source: "crates/process/src/wire.rs",
        marker: "pub enum WorkerToHost",
    },
    PublicItem {
        item: "WireErrorPayload",
        kind: "struct",
        source: "crates/process/src/wire.rs",
        marker: "pub struct WireErrorPayload",
    },
    PublicItem {
        item: "WireErrorCodes",
        kind: "struct",
        source: "crates/process/src/wire.rs",
        marker: "pub struct WireErrorCodes",
    },
    PublicItem {
        item: "StdioWorkerHandler",
        kind: "trait",
        source: "crates/process/src/worker.rs",
        marker: "pub trait StdioWorkerHandler",
    },
    PublicItem {
        item: "run_stdio_worker",
        kind: "fn",
        source: "crates/process/src/worker.rs",
        marker: "pub fn run_stdio_worker<H: StdioWorkerHandler>(",
    },
    PublicItem {
        item: "CAPABILITY_STREAM",
        kind: "const",
        source: "crates/process/src/wire.rs",
        marker: "pub const CAPABILITY_STREAM",
    },
    PublicItem {
        item: "WorkerCallMeta",
        kind: "struct",
        source: "crates/process/src/supervisor.rs",
        marker: "pub struct WorkerCallMeta",
    },
    PublicItem {
        item: "launch_managed",
        kind: "fn",
        source: "crates/process/src/sandbox.rs",
        marker: "pub fn launch_managed(",
    },
    PublicItem {
        item: "ProcessLauncher::spawn_managed",
        kind: "fn",
        source: "crates/process/src/sandbox.rs",
        marker: "fn spawn_managed(",
    },
    PublicItem {
        item: "ManagedChild::take_stdio",
        kind: "fn",
        source: "crates/process/src/os_job.rs",
        marker: "pub fn take_stdio(",
    },
    PublicItem {
        item: "ManagedChild::attach_suspended",
        kind: "fn",
        source: "crates/process/src/os_job.rs",
        marker: "pub fn attach_suspended(",
    },
    PublicItem {
        item: "WorkspaceLease",
        kind: "struct",
        source: "crates/sandbox/src/lib.rs",
        marker: "pub struct WorkspaceLease",
    },
    PublicItem {
        item: "WorkspaceLease::provision",
        kind: "fn",
        source: "crates/sandbox/src/lib.rs",
        marker: "pub fn provision(",
    },
    PublicItem {
        item: "WorkspaceLease::acquire",
        kind: "fn",
        source: "crates/sandbox/src/lib.rs",
        marker: "pub fn acquire(",
    },
    PublicItem {
        item: "WorkspaceLease::into_sandbox",
        kind: "fn",
        source: "crates/sandbox/src/lib.rs",
        marker: "pub fn into_sandbox(",
    },
    PublicItem {
        item: "OfflineSandbox",
        kind: "struct",
        source: "crates/sandbox/src/lib.rs",
        marker: "pub struct OfflineSandbox",
    },
    PublicItem {
        item: "OfflineSandbox::initialize",
        kind: "fn",
        source: "crates/sandbox/src/lib.rs",
        marker: "pub fn initialize(",
    },
    PublicItem {
        item: "OfflineSandbox::open",
        kind: "fn",
        source: "crates/sandbox/src/lib.rs",
        marker: "pub fn open(",
    },
    PublicItem {
        item: "SandboxEnforcement",
        kind: "enum",
        source: "crates/process/src/sandbox.rs",
        marker: "pub enum SandboxEnforcement",
    },
    PublicItem {
        item: "SandboxPolicy",
        kind: "struct",
        source: "crates/process/src/sandbox.rs",
        marker: "pub struct SandboxPolicy",
    },
    PublicItem {
        item: "SandboxCapabilities",
        kind: "struct",
        source: "crates/process/src/sandbox.rs",
        marker: "pub struct SandboxCapabilities",
    },
    PublicItem {
        item: "LaunchedProcess",
        kind: "struct",
        source: "crates/process/src/sandbox.rs",
        marker: "pub struct LaunchedProcess",
    },
    PublicItem {
        item: "ProcessLauncher",
        kind: "trait",
        source: "crates/process/src/sandbox.rs",
        marker: "pub trait ProcessLauncher",
    },
    PublicItem {
        item: "DefaultProcessLauncher",
        kind: "struct",
        source: "crates/process/src/sandbox.rs",
        marker: "pub struct DefaultProcessLauncher",
    },
    PublicItem {
        item: "CoreCancelBridge",
        kind: "struct",
        source: "crates/process/src/async_worker.rs",
        marker: "pub struct CoreCancelBridge",
    },
    PublicItem {
        item: "ExternServiceWorkerAdapter",
        kind: "struct",
        source: "crates/process/src/async_worker.rs",
        marker: "pub struct ExternServiceWorkerAdapter",
    },
    PublicItem {
        item: "serve_extern_service",
        kind: "fn",
        source: "crates/process/src/async_worker.rs",
        marker: "pub async fn serve_extern_service(",
    },
    PublicItem {
        item: "serve_service",
        kind: "fn",
        source: "crates/process/src/async_worker.rs",
        marker: "pub async fn serve_service<",
    },
];

fn unique_marker(source: &str, marker: &str) -> Result<(), String> {
    let count = source.match_indices(marker).count();
    if count == 1 {
        Ok(())
    } else {
        Err(format!(
            "marker `{marker}` 命中 {count} 次（必须恰好 1 次）"
        ))
    }
}

fn read(root: &Path, source: &str) -> Result<String, String> {
    let direct = root.join(source);
    if direct.is_file() {
        return std::fs::read_to_string(&direct)
            .map(|text| text.replace("\r\n", "\n"))
            .map_err(|err| format!("读取 {source} 失败: {err}"));
    }
    if let Some(stem) = source.strip_suffix(".rs") {
        let dir = root.join(stem);
        if dir.is_dir() {
            let mut entries: Vec<_> = std::fs::read_dir(&dir)
                .map_err(|err| format!("读取模块目录 {stem} 失败: {err}"))?
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| {
                    p.is_file()
                        && p.extension().and_then(|s| s.to_str()) == Some("rs")
                        && p.file_name().and_then(|s| s.to_str()) != Some("tests.rs")
                })
                .collect();
            entries.sort();
            let mut combined = String::new();
            for path in entries {
                let text = std::fs::read_to_string(&path)
                    .map_err(|err| format!("读取 {} 失败: {err}", path.display()))?;
                combined.push_str(&text.replace("\r\n", "\n"));
                combined.push('\n');
            }
            if !combined.is_empty() {
                return Ok(combined);
            }
        }
    }
    Err(format!("读取 {source} 失败: 文件与同名模块目录均不存在"))
}

fn source_text<'a>(
    root: &Path,
    cache: &'a mut HashMap<&'static str, String>,
    source: &'static str,
) -> Result<&'a str, String> {
    if !cache.contains_key(source) {
        cache.insert(source, read(root, source)?);
    }
    Ok(cache.get(source).expect("刚插入").as_str())
}

pub fn render(root: &Path) -> Result<String, String> {
    let mut cache: HashMap<&'static str, String> = HashMap::new();
    let mut out = String::new();
    out.push_str("# 契约公开面清单（受控子集）\n\n");
    out.push_str(
        "> 由 `cargo xtask inventory --write` 生成；`cargo xtask inventory --check` 在 CI 比对。\n",
    );
    out.push_str(
        "> 范围：`corin-core` / `corin-macros` / `corin-process` / `corin` / `corin-sandbox` 的受控公开入口（`ErrorPayload` 字段见 `crates/core/src/error.rs`）。**不是**所有 crate 的 `pub`。\n",
    );
    out.push_str("> 新增/删除受控入口必须同步本文件。\n\n");

    out.push_str("## 核心 / 宏 / T3 载体公开入口（受控子集）\n\n");
    out.push_str("| 项 | 形态 | 位置 |\n|---|---|---|\n");
    for item in PUBLIC_ITEMS {
        let text = source_text(root, &mut cache, item.source)?;
        unique_marker(text, item.marker)
            .map_err(|err| format!("{}（{}）：{err}", item.item, item.kind))?;
        out.push_str(&format!(
            "| `{}` | {} | `{}` |\n",
            item.item, item.kind, item.source
        ));
    }

    Ok(out)
}

pub fn default_path() -> PathBuf {
    repo_root().join("docs").join("api-inventory.md")
}

pub fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask 的上一级是仓库根")
        .to_path_buf()
}

pub fn check_path(path: &Path) -> Vec<String> {
    let actual = match std::fs::read_to_string(path) {
        Ok(text) => text.replace("\r\n", "\n"),
        Err(err) => return vec![format!("读取 {} 失败: {err}", path.display())],
    };
    let expected = match render(&repo_root()) {
        Ok(text) => text,
        Err(err) => return vec![err],
    };
    if actual == expected {
        Vec::new()
    } else {
        vec![format!(
            "{} 与源码不一致；运行 `cargo xtask inventory --write` 重新生成",
            path.display()
        )]
    }
}

pub fn write_path(path: &Path) -> Result<(), String> {
    let expected = render(&repo_root())?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|err| format!("创建 {} 失败: {err}", parent.display()))?;
    }
    std::fs::write(path, expected).map_err(|err| format!("写入 {} 失败: {err}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_normalizes_crlf_before_marker_matching() {
        let dir = std::env::temp_dir().join(format!("corin-inventory-crlf-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("创建临时目录");
        std::fs::write(dir.join("source.rs"), "first\r\nsecond\r\n").expect("写临时源码");
        let text = read(&dir, "source.rs").expect("读取临时源码");
        assert_eq!(text, "first\nsecond\n");
        assert!(
            unique_marker(&text, "first\nsecond").is_ok(),
            "CRLF 源码归一化后必须能匹配多行 marker"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn real_catalog_counts_are_pinned() {
        assert_eq!(PUBLIC_ITEMS.len(), 173, "受控公开入口数量漂移");
    }

    #[test]
    fn renders_the_real_catalog() {
        let text = render(&repo_root()).expect("真实源码必须能生成清单");
        for expected in [
            "`service`",
            "`service_impl`",
            "`Context`",
            "`CallContext`",
            "`CallOptions`",
            "`Context::call_iface_with`",
            "`Context::spawn_scoped`",
            "`Plugin::optional_inject`",
            "`classify_error_code`",
            "`ReloadDeferred`",
            "`LifecyclePolicy`",
            "`CloseReport`",
            "`MethodAllowList`",
            "`CallerIdentity`",
            "`StreamSink::fail_error`",
            "`ErrorPayload`",
            "`ProcessPlugin`",
            "`serve_service`",
        ] {
            assert!(text.contains(expected), "清单缺少 {expected}");
        }
    }

    #[test]
    fn marker_must_be_unique() {
        let source = "pub fn foo(...)\npub fn foo_bar(...)";
        assert!(unique_marker(source, "pub fn foo(").is_ok());
        assert!(
            unique_marker(source, "pub fn foo").is_err(),
            "同前缀的兄弟函数必须让 marker 失败"
        );
        assert!(
            unique_marker(source, "pub fn nope(").is_err(),
            "缺失的 marker 必须失败"
        );
    }
}
