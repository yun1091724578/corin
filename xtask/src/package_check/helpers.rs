use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::{FRESHNESS_SLACK, ROOT_MARKER};

pub(super) struct Captured {
    pub(super) success: bool,
    pub(super) code: Option<i32>,
    pub(super) stdout: String,
    pub(super) stderr: String,
}

pub(super) fn headline(reused: bool, packaged: usize) -> String {
    if reused {
        "package-check 调试复跑完成（--reuse-dir，不作为发布证据）：复用现有解包产物与消费者 → \
         构建 → 服务调用与关闭校验"
            .to_string()
    } else {
        format!(
            "package-check 通过：{packaged} 个 crate 打包 → 解包 → 隔离消费者构建 → 服务调用与关闭校验"
        )
    }
}

pub(super) fn consumer_exe(root: &Path) -> PathBuf {
    root.join("target").join("debug").join(format!(
        "corin-package-consumer{}",
        std::env::consts::EXE_SUFFIX
    ))
}

pub(super) fn cargo_home_note() -> String {
    match std::env::var_os("CARGO_HOME") {
        Some(value) => {
            let home = PathBuf::from(value);
            let credentials = ["credentials", "credentials.toml"]
                .iter()
                .any(|name| home.join(name).exists());
            format!(
                "{}（凭据文件：{}）",
                home.display(),
                if credentials {
                    "存在，本检查未读取也未写入"
                } else {
                    "不存在"
                }
            )
        }
        None => "(未设置)".to_string(),
    }
}

pub(super) fn tail_lines(text: &str, count: usize) -> String {
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let start = lines.len().saturating_sub(count);
    lines[start..].join("\n")
}

pub(super) fn toml_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

pub(super) fn workspace_version(repo: &Path) -> Result<String, String> {
    let manifest = repo.join("Cargo.toml");
    let text = fs::read_to_string(&manifest)
        .map_err(|err| format!("读取 {} 失败：{err}", manifest.display()))?;
    let mut in_workspace_pkg = false;
    for raw in text.lines() {
        let line = raw.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            in_workspace_pkg = line == "[workspace.package]";
            continue;
        }
        if in_workspace_pkg {
            if let Some((key, value)) = line.split_once('=') {
                if key.trim() == "version" {
                    let version = value.trim().trim_matches('"').trim_matches('\'');
                    if !version.is_empty() {
                        return Ok(version.to_string());
                    }
                }
            }
        }
    }
    Err(format!(
        "{} 中未找到 [workspace.package].version",
        manifest.display()
    ))
}

pub(super) fn unpacked_version(dir: &Path) -> Result<String, String> {
    let manifest = dir.join("Cargo.toml");
    let text = fs::read_to_string(&manifest)
        .map_err(|err| format!("读取 {} 失败：{err}", manifest.display()))?;
    text.lines()
        .find_map(|line| {
            let line = line.trim();
            (line.starts_with("version = \"") && line.ends_with('"'))
                .then(|| {
                    line.trim_start_matches("version = \"")
                        .trim_end_matches('"')
                })
                .map(str::to_string)
        })
        .ok_or_else(|| format!("{} 缺少 version 字段", manifest.display()))
}

pub(super) fn canonical(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

pub(super) fn deepest_existing_ancestor(path: &Path) -> PathBuf {
    let mut current = path;
    loop {
        if current.exists() {
            return current.to_path_buf();
        }
        match current.parent() {
            Some(parent) => current = parent,
            None => return path.to_path_buf(),
        }
    }
}

pub(super) fn assert_outside_repo(root: &Path, repo: &Path) -> Result<(), String> {
    if root
        .components()
        .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return Err(format!(
            "临时目录不能含 `..`（无法静态判断它是否落在仓库内）：{}",
            root.display()
        ));
    }
    let resolved = canonical(&deepest_existing_ancestor(root));
    let repo = canonical(repo);
    if resolved.starts_with(&repo) {
        return Err(format!(
            "临时目录不能位于仓库内（消费者必须与源码隔离，否则源码里的 Cargo 配置会漏进来）：{}（规范化后 {}）",
            root.display(),
            resolved.display()
        ));
    }
    Ok(())
}

#[derive(Debug)]
pub(super) enum RemoveOutcome {
    Absent,
    Removed,
}

pub(super) fn remove_owned_dir(root: &Path) -> Result<RemoveOutcome, String> {
    if !root.exists() {
        return Ok(RemoveOutcome::Absent);
    }
    if !root.join(ROOT_MARKER).exists() {
        let empty = fs::read_dir(root)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(false);
        if !empty {
            return Err(format!(
                "目录已存在、非空，而且不是 package-check 的临时目录（缺 {ROOT_MARKER}）：\
                 这是外来目录，拒绝清空 {}（换一个 --dir，或确认内容后手工删除）",
                root.display()
            ));
        }
    }
    fs::remove_dir_all(root).map_err(|err| {
        format!(
            "删除 package-check 自己的临时目录 {} 失败（可能还有进程占用）：{err}",
            root.display()
        )
    })?;
    Ok(RemoveOutcome::Removed)
}

pub(super) fn write_marker(root: &Path) -> Result<(), String> {
    fs::write(
        root.join(ROOT_MARKER),
        b"cargo xtask package-check temp root\n",
    )
    .map_err(|err| format!("写标记文件 {ROOT_MARKER} 失败（{}）：{err}", root.display()))
}

pub(super) fn is_fresh(modified: SystemTime, started: SystemTime) -> bool {
    match modified.checked_add(FRESHNESS_SLACK) {
        Some(deadline) => deadline >= started,
        None => true,
    }
}

pub(super) fn assert_artifact_only(
    label: &str,
    text: &str,
    base: &Path,
    allowed: &Path,
    repo: &Path,
) -> Result<(), String> {
    let repo_text = repo.to_string_lossy().into_owned();
    let normalized = text.replace('\\', "/");
    if !repo_text.is_empty() && normalized.contains(&repo_text.replace('\\', "/")) {
        return Err(format!(
            "{label} 出现了仓库根路径 {repo_text}（消费者必须只用打包产物）"
        ));
    }
    let allowed = canonical(allowed);
    for value in path_values(text) {
        let path = Path::new(&value);
        if path.is_absolute() {
            if !canonical(path).starts_with(&allowed) {
                return Err(format!(
                    "{label} 出现指向解包目录之外的 path：{value}（只允许 {}）",
                    allowed.display()
                ));
            }
            if !path.exists() {
                return Err(format!("{label} 的 path 不存在：{value}"));
            }
            continue;
        }
        if value.contains("..") {
            return Err(format!(
                "{label} 出现越出包目录的相对 path：{value}（不能用 .. 退回源码树）"
            ));
        }
        let resolved = base.join(path);
        if !resolved.exists() {
            return Err(format!(
                "{label} 的相对 path 不存在：{value}（{}）",
                resolved.display()
            ));
        }
    }
    Ok(())
}

pub(super) fn path_values(text: &str) -> Vec<String> {
    let mut values = Vec::new();
    let mut rest = text;
    while let Some(index) = rest.find("path") {
        rest = &rest[index + "path".len()..];
        let trimmed = rest.trim_start();
        let Some(after) = trimmed.strip_prefix('=') else {
            continue;
        };
        let after = after.trim_start();
        let Some(after) = after.strip_prefix('"') else {
            continue;
        };
        let Some(end) = after.find('"') else {
            continue;
        };
        values.push(after[..end].to_string());
        rest = &after[end + 1..];
    }
    values
}
