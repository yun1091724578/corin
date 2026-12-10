//! 声明式期望变体清单与事务化路由对账。
//!
//! 吸收声明式配置即数据与事务化替换报告的设计思想，在 Corin 中以 T3 独立进程与
//! [`VersionRouter`] 权重作为执行面。校验失败时不触碰路由器；校验通过后由路由器在同一把锁内
//! 整体提交整份清单（含服务键变更与旧版本排空），读者与并发对账都不会观察到半成品状态。

use crate::router::VersionRouter;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// 单个变体的声明式目标配置。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VariantSpec {
    /// 变体版本名（须唯一且非空）。
    pub version: String,
    /// 对应的服务键。
    pub service_key: String,
    /// 目标路由权重。
    pub weight: u32,
}

/// 声明式期望路由清单（配置即数据）。
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesiredSpec {
    /// 目标变体列表。
    pub variants: Vec<VariantSpec>,
}

/// 事务化对账的最终状态分类。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileOutcome {
    /// 期望状态已全部生效。
    Replaced,
    /// 期望状态与当前状态一致，无需变更。
    Skipped,
    /// 期望状态校验失败，未修改路由器。
    Aborted,
}

/// 事务化对账结果报告。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    /// 对账结果分类。
    pub outcome: ReconcileOutcome,
    /// 新增或更新权重的版本列表。
    pub updated: Vec<String>,
    /// 被置为排空状态的旧版本列表（与 [`VersionRouter::begin_drain`] 语义一致，可用
    /// [`VersionRouter::wait_drained`] 等待）。
    pub drained: Vec<String>,
    /// 若被中止，记录原因。
    pub reason: Option<String>,
}

/// 将声明式 [`DesiredSpec`] 事务化对账到 [`VersionRouter`]。
///
/// 校验规则（fail-closed）：
/// 1. `variants` 不能为空；
/// 2. 版本名与服务键均不能为空且版本名不得重复；
/// 3. 至少存在一个权重大于 0 的存活变体。
///
/// 若任一校验失败，直接返回 [`ReconcileOutcome::Aborted`] 且不触碰路由器。
pub fn reconcile_router_weights(router: &VersionRouter, spec: &DesiredSpec) -> ReconcileReport {
    if spec.variants.is_empty() {
        return ReconcileReport {
            outcome: ReconcileOutcome::Aborted,
            updated: Vec::new(),
            drained: Vec::new(),
            reason: Some("desired spec has no variants".into()),
        };
    }

    let mut desired_map: BTreeMap<&str, &VariantSpec> = BTreeMap::new();
    let mut total_weight: u64 = 0;
    for variant in &spec.variants {
        if variant.version.trim().is_empty() || variant.service_key.trim().is_empty() {
            return ReconcileReport {
                outcome: ReconcileOutcome::Aborted,
                updated: Vec::new(),
                drained: Vec::new(),
                reason: Some("variant version and service_key must be non-empty".into()),
            };
        }
        if desired_map.insert(&variant.version, variant).is_some() {
            return ReconcileReport {
                outcome: ReconcileOutcome::Aborted,
                updated: Vec::new(),
                drained: Vec::new(),
                reason: Some(format!("duplicate variant version `{}`", variant.version)),
            };
        }
        total_weight += u64::from(variant.weight);
    }
    if total_weight == 0 {
        return ReconcileReport {
            outcome: ReconcileOutcome::Aborted,
            updated: Vec::new(),
            drained: Vec::new(),
            reason: Some("total desired weight must be greater than zero".into()),
        };
    }

    let desired: Vec<(&str, &str, u32)> = desired_map
        .values()
        .map(|v| (v.version.as_str(), v.service_key.as_str(), v.weight))
        .collect();
    let (updated, drained) = router.apply_desired(&desired);

    let outcome = if updated.is_empty() && drained.is_empty() {
        ReconcileOutcome::Skipped
    } else {
        ReconcileOutcome::Replaced
    };
    ReconcileReport {
        outcome,
        updated,
        drained,
        reason: None,
    }
}
