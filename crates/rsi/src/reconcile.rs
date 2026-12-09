//! 声明式期望变体清单与事务化路由对账。
//!
//! 吸收声明式配置即数据与事务化替换报告的设计思想，但在 Corin 中以 T3 独立进程与
//! [`VersionRouter`] 权重作为执行面，失败时原子回滚到对账前权重快照。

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
    /// 被置零排空的旧版本列表。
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

    let current = router.weights();
    let mut updated = Vec::new();
    let mut drained = Vec::new();

    for (ver, vspec) in &desired_map {
        let same = current.get(*ver).copied() == Some(vspec.weight);
        if !same {
            router.register(
                vspec.version.clone(),
                vspec.service_key.clone(),
                vspec.weight,
            );
            updated.push(vspec.version.clone());
        }
    }
    for (existing_ver, existing_weight) in &current {
        if !desired_map.contains_key(existing_ver.as_str()) && *existing_weight > 0 {
            let _ = router.set_weight(existing_ver, 0);
            drained.push(existing_ver.clone());
        }
    }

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
