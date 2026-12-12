use serde_json::Value as JsonValue;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

use super::workflows::parse_toml_string_field;
use super::{CrateRule, CRATE_RULES};

pub(super) fn check_workspace_crate_dag(repo_root: &Path) -> Vec<String> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let output = match Command::new(&cargo)
        .args(["metadata", "--no-deps", "--format-version", "1", "--locked"])
        .current_dir(repo_root)
        .output()
    {
        Ok(o) => o,
        Err(err) => return vec![format!("执行 cargo metadata 失败: {err}")],
    };
    if !output.status.success() {
        return vec![format!(
            "cargo metadata 退出失败 ({:?}): {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr).trim()
        )];
    }
    let metadata: JsonValue = match serde_json::from_slice(&output.stdout) {
        Ok(v) => v,
        Err(err) => return vec![format!("解析 cargo metadata JSON 失败: {err}")],
    };
    check_metadata_dag(&metadata, repo_root, CRATE_RULES)
}

pub(super) fn is_under_crates_dir(manifest_path: &str, repo_root: &Path) -> bool {
    let norm_manifest = manifest_path.replace('\\', "/").to_ascii_lowercase();
    let norm_crates = repo_root
        .join("crates")
        .to_string_lossy()
        .replace('\\', "/")
        .to_ascii_lowercase();
    let prefix = if norm_crates.ends_with('/') {
        norm_crates
    } else {
        format!("{norm_crates}/")
    };
    norm_manifest.starts_with(&prefix)
}

pub(super) fn check_metadata_dag(
    metadata: &JsonValue,
    repo_root: &Path,
    rules: &[CrateRule],
) -> Vec<String> {
    let mut violations = Vec::new();
    let rule_map: BTreeMap<&str, &CrateRule> = rules.iter().map(|r| (r.name, r)).collect();
    let Some(packages) = metadata.get("packages").and_then(JsonValue::as_array) else {
        return vec!["cargo metadata 缺少 packages 数组".to_string()];
    };

    let mut seen_crates: BTreeSet<String> = BTreeSet::new();
    let mut adj: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for pkg in packages {
        let Some(name) = pkg.get("name").and_then(JsonValue::as_str) else {
            continue;
        };
        let Some(manifest_path) = pkg.get("manifest_path").and_then(JsonValue::as_str) else {
            continue;
        };
        let dependencies = pkg.get("dependencies").and_then(JsonValue::as_array);
        if let Some(deps) = dependencies {
            adj.insert(
                name.to_string(),
                deps.iter()
                    .filter_map(|dep| dep.get("name")?.as_str().map(str::to_owned))
                    .collect(),
            );
        }
        if !is_under_crates_dir(manifest_path, repo_root) {
            continue;
        }
        seen_crates.insert(name.to_string());
        let Some(rule) = rule_map.get(name) else {
            violations.push(format!(
                "crates/* 下存在未登记分层的 workspace crate `{name}`（{manifest_path}）— 必须在 xtask/src/arch.rs 的 CRATE_RULES 中显式声明层级"
            ));
            continue;
        };
        let mut tokio_dep_keys: BTreeSet<String> = BTreeSet::from(["tokio".to_string()]);
        if let Some(deps) = dependencies {
            for dep in deps {
                let Some(dep_name) = dep.get("name").and_then(JsonValue::as_str) else {
                    continue;
                };
                let dev = dep.get("kind").and_then(JsonValue::as_str) == Some("dev");
                if dev && !rule_map.contains_key(dep_name) {
                    continue;
                }
                if rule.forbidden_deps.contains(&dep_name) {
                    violations.push(format!("{name} (tier {}) 禁止依赖 `{dep_name}`", rule.tier));
                }
                if dep_name == "tokio" {
                    if let Some(rename) = dep.get("rename").and_then(JsonValue::as_str) {
                        tokio_dep_keys.insert(rename.to_string());
                    }
                    if let Some(features) = dep.get("features").and_then(JsonValue::as_array) {
                        for feat in features.iter().filter_map(JsonValue::as_str) {
                            if rule.forbidden_tokio_features.contains(&feat) {
                                violations.push(format!(
                                    "{name} (tier {}) 禁止开启 tokio 的 `{feat}` feature",
                                    rule.tier
                                ));
                            }
                        }
                    }
                }
                if let Some(target_rule) = rule_map.get(dep_name) {
                    if target_rule.tier > rule.tier {
                        violations.push(format!(
                            "逆向跨层依赖：{name} (tier {}) 不得依赖 {dep_name} (tier {})",
                            rule.tier, target_rule.tier
                        ));
                    } else if target_rule.tier == rule.tier {
                        violations.push(format!(
                            "同层横向依赖：{name} (tier {}) 不得依赖同层 {dep_name} (tier {})",
                            rule.tier, target_rule.tier
                        ));
                    }
                }
            }
        }

        if let Some(pkg_features) = pkg.get("features").and_then(JsonValue::as_object) {
            for (feat_name, entries) in pkg_features {
                let Some(list) = entries.as_array() else {
                    continue;
                };
                for entry in list.iter().filter_map(JsonValue::as_str) {
                    if let Some((raw_dep, forwarded_feat)) = entry.split_once('/') {
                        let dep_key = raw_dep.strip_suffix('?').unwrap_or(raw_dep);
                        if tokio_dep_keys.contains(dep_key)
                            && rule.forbidden_tokio_features.contains(&forwarded_feat)
                        {
                            violations.push(format!(
                                "{name} (tier {}) 的 Cargo feature `{feat_name}` 转发开启了禁止的 tokio feature `{forwarded_feat}`（`{entry}`）",
                                rule.tier
                            ));
                        }
                    }
                }
            }
        }
    }

    for registered in rule_map.keys() {
        if !seen_crates.contains(*registered) {
            violations.push(format!(
                "CRATE_RULES 中的 `{registered}` 在 workspace `crates/` 下不存在（请清理过期条目）"
            ));
        }
    }

    let mut visiting = BTreeSet::new();
    let mut visited = BTreeSet::new();
    for node in adj.keys() {
        if !visited.contains(node) {
            detect_cycle(node, &adj, &mut visiting, &mut visited, &mut violations);
        }
    }

    violations
}

pub(super) fn detect_cycle(
    node: &str,
    adj: &BTreeMap<String, Vec<String>>,
    visiting: &mut BTreeSet<String>,
    visited: &mut BTreeSet<String>,
    violations: &mut Vec<String>,
) {
    visiting.insert(node.to_string());
    if let Some(neighbors) = adj.get(node) {
        for next in neighbors {
            if visiting.contains(next) {
                violations.push(format!("检测到 workspace crate 依赖环: {node} -> {next}"));
            } else if !visited.contains(next) {
                detect_cycle(next, adj, visiting, visited, violations);
            }
        }
    }
    visiting.remove(node);
    visited.insert(node.to_string());
}

pub(super) fn check_consumer_lockfile_sync(repo_root: &Path) -> Vec<String> {
    let root_manifest = match std::fs::read_to_string(repo_root.join("Cargo.toml")) {
        Ok(t) => t,
        Err(err) => return vec![format!("读取根 Cargo.toml 失败: {err}")],
    };
    let expected_version =
        match parse_toml_string_field(&root_manifest, "workspace.package", "version") {
            Ok(Some(v)) => v,
            Ok(None) => return vec!["根 Cargo.toml 缺少 [workspace.package].version".to_string()],
            Err(err) => return vec![format!("解析根 Cargo.toml version 失败: {err}")],
        };
    let lock_path = repo_root
        .join("tests")
        .join("consumer-service")
        .join("Cargo.lock");
    let lock_text = match std::fs::read_to_string(&lock_path) {
        Ok(t) => t,
        Err(err) => {
            return vec![format!(
                "缺少或无法读取独立消费者锁文件（{}）: {err}",
                lock_path.display()
            )];
        }
    };
    check_consumer_lockfile_str(&lock_text, &expected_version)
}

pub(super) fn check_consumer_lockfile_str(lock_text: &str, expected_version: &str) -> Vec<String> {
    const TRACKED: &[&str] = &["corin-core", "corin-macros", "corin-process", "corin"];
    let mut found: BTreeMap<String, String> = BTreeMap::new();
    let mut in_pkg = false;
    let mut cur_name: Option<String> = None;
    let mut cur_ver: Option<String> = None;

    let mut flush = |name: &mut Option<String>, ver: &mut Option<String>| {
        if let (Some(n), Some(v)) = (name.take(), ver.take()) {
            if TRACKED.contains(&n.as_str()) {
                found.insert(n, v);
            }
        } else {
            *name = None;
            *ver = None;
        }
    };

    for raw in lock_text.lines() {
        let line = raw.trim();
        if line == "[[package]]" {
            flush(&mut cur_name, &mut cur_ver);
            in_pkg = true;
            continue;
        }
        if line.starts_with('[') {
            flush(&mut cur_name, &mut cur_ver);
            in_pkg = false;
            continue;
        }
        if !in_pkg {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let val = v.trim().trim_matches('"').to_string();
            match k.trim() {
                "name" => cur_name = Some(val),
                "version" => cur_ver = Some(val),
                _ => {}
            }
        }
    }
    flush(&mut cur_name, &mut cur_ver);

    let mut violations = Vec::new();
    for pkg in TRACKED {
        match found.get(*pkg) {
            Some(ver) if ver == expected_version => {}
            Some(ver) => violations.push(format!(
                "tests/consumer-service/Cargo.lock 中 `{pkg}` 锁定版本为 `{ver}`，落后于 workspace 版本 `{expected_version}`（`cargo xtask consumer` 的 `--locked` 将失败）"
            )),
            None => violations.push(format!(
                "tests/consumer-service/Cargo.lock 中缺少 `{pkg}` 条目"
            )),
        }
    }
    violations
}

pub(super) fn collect_markdown_files(repo_root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Ok(entries) = std::fs::read_dir(repo_root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("md") {
                files.push(path);
            }
        }
    }
    let mut stack = vec![repo_root.join("docs")];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("md") {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

pub(super) fn extract_docs_md_refs(text: &str) -> Vec<(usize, String)> {
    let mut refs = Vec::new();
    let mut in_fence = false;
    for (idx, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }
        let mut cursor = 0usize;
        while let Some(pos) = line[cursor..].find("docs/") {
            let start = cursor + pos;
            let prev_ok = start == 0
                || matches!(
                    line.as_bytes()[start - 1],
                    b' ' | b'\t' | b'`' | b'(' | b'[' | b'"' | b'\'' | b':'
                )
                || !line.as_bytes()[start - 1].is_ascii();
            let rest = &line[start..];
            let end_rel = rest
                .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '-' | '_')))
                .unwrap_or(rest.len());
            let candidate = &rest[..end_rel];
            if prev_ok
                && candidate.ends_with(".md")
                && !candidate.contains('*')
                && !candidate.contains("..")
            {
                let entry = (idx + 1, candidate.to_string());
                if !refs.contains(&entry) {
                    refs.push(entry);
                }
            }
            cursor = start + end_rel.max(5);
        }
    }
    refs
}

pub(super) fn check_markdown_doc_links(repo_root: &Path) -> Vec<String> {
    let files = collect_markdown_files(repo_root);
    if files.is_empty() {
        return vec!["未在仓库中发现任何 Markdown 文档（fail closed）".to_string()];
    }
    let mut violations = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(repo_root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        for (line_no, target) in extract_docs_md_refs(&text) {
            if !repo_root.join(&target).is_file() {
                violations.push(format!(
                    "{rel}:{line_no}: 引用了不存在的文档路径 `{target}`"
                ));
            }
        }
    }
    violations
}
