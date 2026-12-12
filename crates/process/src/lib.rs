#![allow(clippy::result_large_err)]

//! Corin Tier-3 受监管子进程载体（DAG Tier 2，ADR 0001 / ADR 0005）。
//!
//! 复用同一份服务契约，通过 NDJSON stdio 线协议（[`wire`]）提供独立地址空间、
//! 凭据环境变量清洗、OS 进程树回收、SHA-256 二进制指纹固定、信用制流式背压与
//! 可选 IO JSON Schema 门禁（[`schema`]）。
//!
//! **边界声明**：T3 隔离故障域，不等于多租户 OS/Wasm 安全沙箱。

#[cfg(feature = "tokio-worker")]
pub mod async_worker;
#[cfg(feature = "host")]
pub mod blocking;
#[cfg(feature = "host")]
pub mod os_job;
#[cfg(feature = "host")]
pub mod sandbox;
pub mod schema;
#[cfg(feature = "host")]
pub mod service;
#[cfg(feature = "host")]
pub mod supervisor;
#[cfg(feature = "host")]
mod transport;
pub use transport::StderrTail;
pub mod wire;
pub mod worker;

#[cfg(feature = "tokio-worker")]
pub use async_worker::{
    run_async_stdio_worker, run_async_stdio_worker_io, run_async_stdio_worker_with_config,
    AsyncStreamSender, AsyncWorkerConfig, AsyncWorkerHandler, WorkerCancelToken,
};
#[cfg(all(feature = "host", feature = "tokio-worker"))]
pub use async_worker::{
    serve_extern_service, serve_service, CoreCancelBridge, ExternServiceWorkerAdapter,
};
#[cfg(feature = "host")]
pub use blocking::{run_blocking_io, BlockingError};
#[cfg(feature = "host")]
pub use os_job::{
    apply_filtered_env, default_safe_env_allowlist, is_allowed_env_name, is_sensitive_env_name,
    kill_process_tree, strip_windows_verbatim_prefix, JobLimits, ManagedChild,
};
#[cfg(feature = "host")]
pub use sandbox::{
    DefaultProcessLauncher, LaunchedProcess, ProcessLauncher, SandboxCapabilities,
    SandboxEnforcement, SandboxPolicy,
};
pub use schema::{
    validate_json_schema, validate_json_schema_definition, validate_json_schema_prevalidated,
    MethodIoSchema,
};
#[cfg(feature = "host")]
pub use service::{ProcessPlugin, ProcessService, ProcessServiceConfig};
#[cfg(feature = "host")]
pub use supervisor::{
    WorkerCallMeta, WorkerSpec, WorkerSupervisor, DEFAULT_BACKOFF_BASE_MS, DEFAULT_BACKOFF_MAX_MS,
    DEFAULT_CIRCUIT_COOLDOWN_MS, DEFAULT_HANDSHAKE_TIMEOUT_MS, DEFAULT_HEARTBEAT_INTERVAL_MS,
    DEFAULT_HEARTBEAT_TIMEOUT_MS, DEFAULT_MAX_RESTARTS_IN_WINDOW, DEFAULT_RESTART_WINDOW_MS,
    DEFAULT_SHUTDOWN_GRACE_MS,
};
pub use wire::{
    read_bounded_line, sha256_file_hex, BoundedLine, HostToWorker, WireCallerIdentity,
    WireErrorCodes, WireErrorPayload, WorkerHello, WorkerToHost, CAPABILITY_STREAM,
    DEFAULT_MAX_FRAME_BYTES, DEFAULT_WIRE_PROTOCOL_VERSION, MAX_ALLOWED_FRAME_BYTES,
};
pub use worker::{run_stdio_worker, run_stdio_worker_io, StdioWorkerHandler, WorkerRequest};
