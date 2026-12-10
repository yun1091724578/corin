//! 持久化候选血缘与决策审计账本（JSONL 追加写）。

use corin_core::sync::Mutex;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

/// 候选版本在治理闭环中的最终裁决类型。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionKind {
    /// 未通过离线/Schema 准入门禁，拒绝进入灰度。
    RejectAtGate,
    /// 金丝雀或影子对比回归，已回滚到基线。
    Rollback,
    /// 通过灰度与审批，已晋升为新基线。
    Promote,
    /// 宿主审批策略拒绝晋升（fail-closed）。
    ApprovalDenied,
}

/// 单次候选评估与裁决的持久化血缘记录。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineageRecord {
    /// 毫秒级 Unix 时间戳。
    pub ts_ms: u64,
    /// 候选版本号标识。
    pub candidate_version: String,
    /// 候选二进制 SHA-256 指纹。
    pub candidate_sha256: String,
    /// 对应父代基线的 SHA-256 指纹。
    pub parent_baseline_sha256: String,
    /// 最终裁决结果。
    pub decision: DecisionKind,
    /// 可读裁决原因。
    pub reason: String,
}

/// 面向 RSI 控制面的 JSONL 持久化审计账本。
pub struct AuditLedger {
    path: PathBuf,
    file: Mutex<File>,
}

impl AuditLedger {
    /// 打开或创建 JSONL 审计账本（追加模式，不覆盖历史血缘）。
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            file: Mutex::new(file),
        })
    }

    /// 追加一条血缘裁决记录并立即落盘。
    pub fn append(&self, record: &LineageRecord) -> std::io::Result<()> {
        let line = serde_json::to_string(record)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        let mut file = self.file.lock();
        writeln!(file, "{line}")?;
        file.flush()?;
        file.sync_data()
    }

    /// 读取账本中全部有效血缘记录。
    pub fn read_all(&self) -> std::io::Result<Vec<LineageRecord>> {
        let raw = std::fs::read_to_string(&self.path)?;
        let mut out = Vec::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: LineageRecord = serde_json::from_str(trimmed)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
            out.push(rec);
        }
        Ok(out)
    }

    /// 返回账本文件路径。
    pub fn path(&self) -> &Path {
        &self.path
    }
}
