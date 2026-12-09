#![forbid(unsafe_code)]
#![allow(clippy::missing_const_for_thread_local)]

//! Corin 可选组件层（DAG Tier 3）：提供具名服务槽位与原地换值注册表（[`registry`]）。
//!
//! **边界声明**：原地换值不保证状态迁移，仅保持槽位身份与依赖者 epoch 不变。

pub mod registry;
