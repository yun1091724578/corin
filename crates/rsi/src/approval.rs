//! Fail-Closed 宿主晋升审批策略。
//!
//! 任何审批回调发生 panic 或显式拒绝时，一律按拒绝处理，绝不静默放行晋升。

use std::sync::Arc;

/// 提交给宿主审批策略的候选晋升请求。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApprovalRequest {
    /// 候选版本号标识。
    pub candidate_version: String,
    /// 候选二进制 SHA-256 指纹。
    pub candidate_sha256: String,
    /// 当前基线 SHA-256 指纹。
    pub baseline_sha256: String,
    /// 候选摘要说明（例如灰度指标与影子对比结果）。
    pub summary: String,
}

/// 审批决策结果。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApprovalDecision {
    /// 批准晋升。
    Approved,
    /// 拒绝晋升，附带原因。
    Denied(String),
}

type ApprovalHook = Arc<dyn Fn(&ApprovalRequest) -> ApprovalDecision + Send + Sync>;

/// 宿主侧晋升审批策略（默认 fail-closed）。
#[derive(Clone)]
pub enum ApprovalPolicy {
    /// 显式自动批准（仅适用于离线评估或受控 CI 流水线）。
    AutoApprove,
    /// 始终拒绝（需人工离线操作）。
    DenyAll,
    /// 由宿主注入的自定义审批回调；回调 panic 时 fail-closed 为拒绝。
    Custom(ApprovalHook),
}

impl ApprovalPolicy {
    /// 构造自定义审批回调策略。
    pub fn custom<F>(f: F) -> Self
    where
        F: Fn(&ApprovalRequest) -> ApprovalDecision + Send + Sync + 'static,
    {
        Self::Custom(Arc::new(f))
    }

    /// 对候选晋升请求执行审批判定（fail-closed）。
    pub fn evaluate(&self, req: &ApprovalRequest) -> ApprovalDecision {
        match self {
            Self::AutoApprove => ApprovalDecision::Approved,
            Self::DenyAll => ApprovalDecision::Denied("host approval policy is deny_all".into()),
            Self::Custom(hook) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(req))) {
                    Ok(decision) => decision,
                    Err(_) => {
                        ApprovalDecision::Denied("host approval hook panicked (fail-closed)".into())
                    }
                }
            }
        }
    }
}
