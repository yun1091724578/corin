#![forbid(unsafe_code)]

//! Corin Tier-3 RSI 部署与治理控制面（ADR 0009）。
//!
//! 本 crate 位于架构 DAG 的 Tier 3（仅依赖 `corin-core` 与 `corin-process`，
//! 与 `corin-components` 无横向依赖），将示例中的部署原语提升为可复用的控制面：
//!
//! - [`router`]：加权金丝雀分流、会话粘滞与优雅排空（[`VersionRouter`]）；
//! - [`trace`]：按 `variant_sha256` 归因的 JSONL 追踪落盘与统计（[`AsyncJsonlSink`]）；
//! - [`audit`]：持久化候选血缘与决策审计账本（[`AuditLedger`]）；
//! - [`approval`]：Fail-Closed 宿主晋升审批策略（[`ApprovalPolicy`]）；
//! - [`reconcile`]：声明式期望状态与事务化对账报告（[`DesiredSpec`]、[`ReconcileReport`]）。

pub mod approval;
pub mod audit;
pub mod reconcile;
pub mod router;
pub mod trace;

pub use approval::{ApprovalDecision, ApprovalPolicy, ApprovalRequest};
pub use audit::{AuditLedger, DecisionKind, LineageRecord};
pub use reconcile::{
    reconcile_router_weights, DesiredSpec, ReconcileOutcome, ReconcileReport, VariantSpec,
};
pub use router::{VersionLease, VersionRouter};
pub use trace::{
    attribute_by_variant_sha256, window, AsyncJsonlSink, JsonlSink, VariantAttribution,
};
