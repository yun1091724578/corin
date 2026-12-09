use serde_json::Value as JsonValue;
use serde_yaml::Value as YamlValue;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;

const WORKFLOW_WRITE_GRANTS: &[(&str, &str)] = &[("nightly-soak.yml", "contents")];

const JOB_WRITE_GRANTS: &[(&str, &str, &str)] = &[];

const UNSAFE_ALLOWED_CRATE_SRC_FILES: &[&str] = &[
    "crates/process/src/os_job.rs",
    "crates/process/src/sandbox.rs",
];

const ASYNC_WORKER_MAX_PROD_LINES: usize = 1850;

const RUSTDOC_COMMENT_KIND: &str = "文档注释";

const SYNC_DISCIPLINE_SRC_DIRS: &[&str] = &[
    "crates/core/src",
    "crates/components/src",
    "crates/process/src",
    "crates/sdk/src",
];

const SYNC_DISCIPLINE_FORBIDDEN: &[&str] = &["Mutex", "RwLock", "Condvar", "PoisonError"];

const SYNC_DISCIPLINE_EXEMPT_FILES: &[(&str, &str)] = &[
    ("crates/core/src/sync.rs", "同步原语纪律自身的实现"),
    (
        "crates/core/src/trace_tests.rs",
        "仅经 `#[cfg(test)]` 挂载的测试模块",
    ),
    (
        "crates/process/src/async_worker.rs",
        "T3 worker 侧可脱离 corin-core 编译；毒化即进程级故障，由 WorkerSupervisor 回收重建（ADR 0016）",
    ),
];

#[derive(Debug, Clone, Copy)]
struct CrateRule {
    name: &'static str,
    tier: u8,
    forbidden_deps: &'static [&'static str],
    forbidden_tokio_features: &'static [&'static str],
}

const CRATE_RULES: &[CrateRule] = &[
    CrateRule {
        name: "corin-macros",
        tier: 0,
        forbidden_deps: &[
            "tokio",
            "reqwest",
            "corin-core",
            "corin-process",
            "corin",
            "corin-components",
        ],
        forbidden_tokio_features: &["full"],
    },
    CrateRule {
        name: "corin-core",
        tier: 1,
        forbidden_deps: &[
            "reqwest",
            "corin-process",
            "corin",
            "corin-macros",
            "corin-components",
        ],
        forbidden_tokio_features: &["full"],
    },
    CrateRule {
        name: "corin",
        tier: 2,
        forbidden_deps: &["tokio", "reqwest", "corin-process", "corin-components"],
        forbidden_tokio_features: &["full"],
    },
    CrateRule {
        name: "corin-process",
        tier: 2,
        forbidden_deps: &["reqwest", "corin", "corin-macros", "corin-components"],
        forbidden_tokio_features: &["full"],
    },
    CrateRule {
        name: "corin-components",
        tier: 3,
        forbidden_deps: &["reqwest"],
        forbidden_tokio_features: &["full"],
    },
];

pub fn check_repo(repo_root: &Path) -> Vec<String> {
    let mut violations = Vec::new();
    let workflows_dir = repo_root.join(".github").join("workflows");
    let workflow_allow: BTreeSet<(String, String)> = WORKFLOW_WRITE_GRANTS
        .iter()
        .map(|(f, s)| ((*f).to_string(), (*s).to_string()))
        .collect();
    let job_allow: BTreeSet<(String, String, String)> = JOB_WRITE_GRANTS
        .iter()
        .map(|(f, j, s)| ((*f).to_string(), (*j).to_string(), (*s).to_string()))
        .collect();

    violations.extend(check_workflow_action_pins(&workflows_dir));
    violations.extend(check_workflow_permissions(
        &workflows_dir,
        &workflow_allow,
        &job_allow,
    ));
    violations.extend(check_toolchain_pin_and_ci_sync(repo_root, &workflows_dir));
    violations.extend(check_workspace_crate_dag(repo_root));
    violations.extend(check_consumer_lockfile_sync(repo_root));
    violations.extend(check_markdown_doc_links(repo_root));
    violations.extend(check_workspace_module_boundaries(repo_root));
    violations.extend(check_unsafe_boundaries(repo_root));
    violations.extend(check_async_worker_complexity_ceiling(repo_root));
    violations.extend(check_no_code_comments(repo_root));
    violations.extend(check_sync_discipline(repo_root));
    violations.extend(check_test_handshakes(repo_root));
    violations
}

fn check_async_worker_complexity_ceiling(repo_root: &Path) -> Vec<String> {
    let rel = "crates/process/src/async_worker.rs";
    let path = repo_root.join(rel);
    let Ok(text) = std::fs::read_to_string(&path) else {
        return vec![format!(
            "缺少 `{rel}`，无法校验 T3 async_worker 复杂度红线（fail closed）"
        )];
    };
    let prod_lines = text
        .lines()
        .take_while(|line| !line.trim_start().starts_with("#[cfg(test)]"))
        .count();
    if prod_lines > ASYNC_WORKER_MAX_PROD_LINES {
        vec![format!(
            "`{rel}` 生产代码已达 {prod_lines} 行，超过复杂度红线上限 {ASYNC_WORKER_MAX_PROD_LINES} 行（ADR 0001 §3.5：禁止继续在 T3 worker 内部堆叠进程内防御状态机，非协作/写死故障应交由 OS 进程边界强杀与重建）"
        )]
    } else {
        Vec::new()
    }
}

fn workflow_files(directory: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| {
            path.is_file()
                && matches!(
                    path.extension().and_then(|ext| ext.to_str()),
                    Some("yml" | "yaml")
                )
        })
        .collect();
    files.sort();
    files
}

fn parsed_uses(doc: &YamlValue) -> Vec<String> {
    let mut found = Vec::new();
    let mut stack = vec![doc];
    while let Some(node) = stack.pop() {
        match node {
            YamlValue::Mapping(map) => {
                for (key, value) in map {
                    if key.as_str() == Some("uses") {
                        if let Some(s) = value.as_str() {
                            found.push(s.to_string());
                        }
                    }
                    stack.push(value);
                }
            }
            YamlValue::Sequence(seq) => {
                for item in seq {
                    stack.push(item);
                }
            }
            _ => {}
        }
    }
    found
}

fn scanned_uses(text: &str) -> Vec<(usize, String, String)> {
    let mut out = Vec::new();
    for (idx, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with('#') {
            continue;
        }
        let after_dash = if let Some(rest) = trimmed.strip_prefix('-') {
            if rest.is_empty() || rest.starts_with(char::is_whitespace) {
                rest.trim_start()
            } else {
                continue;
            }
        } else {
            trimmed
        };
        let Some(rest) = after_dash.strip_prefix("uses") else {
            continue;
        };
        let rest = rest.trim_start();
        let Some(rhs) = rest.strip_prefix(':') else {
            continue;
        };
        let rhs = rhs.trim();
        if rhs.is_empty() {
            continue;
        }
        let (raw_ref, comment) = match rhs.split_once('#') {
            Some((r, c)) => (r.trim(), c.trim()),
            None => (rhs, ""),
        };
        let cleaned_ref = raw_ref
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .or_else(|| {
                raw_ref
                    .strip_prefix('\'')
                    .and_then(|s| s.strip_suffix('\''))
            })
            .unwrap_or(raw_ref);
        out.push((idx + 1, cleaned_ref.to_string(), comment.to_string()));
    }
    out
}

fn is_lower_hex(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_sha_pinned(action_ref: &str) -> bool {
    let Some((repo, sha)) = action_ref.split_once('@') else {
        return false;
    };
    !repo.is_empty()
        && !repo.contains(char::is_whitespace)
        && !repo.contains('@')
        && is_lower_hex(sha, 40)
}

fn is_digest_pinned(action_ref: &str) -> bool {
    let Some(rest) = action_ref.strip_prefix("docker://") else {
        return false;
    };
    let Some((image, digest)) = rest.split_once("@sha256:") else {
        return false;
    };
    !image.is_empty() && !image.contains(char::is_whitespace) && is_lower_hex(digest, 64)
}

fn is_version_comment(comment: &str) -> bool {
    let s = comment.strip_prefix('v').unwrap_or(comment);
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_digit() {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '+' | '-'))
}

pub(crate) fn check_workflow_file_pins(path: &Path) -> Vec<String> {
    let name = path
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.display().to_string());
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(err) => return vec![format!("{name}: 无法读取 workflow 文件: {err}")],
    };
    let doc: YamlValue = match serde_yaml::from_str(&text) {
        Ok(d) => d,
        Err(err) => return vec![format!("{name}: YAML 解析失败: {err}")],
    };

    let scanned = scanned_uses(&text);
    let mut parsed = parsed_uses(&doc);
    parsed.sort();
    let mut scanned_refs: Vec<String> = scanned.iter().map(|(_, r, _)| r.clone()).collect();
    scanned_refs.sort();

    let mut problems = Vec::new();
    if scanned_refs != parsed {
        problems.push(format!(
            "{name}: 行扫描无法覆盖解析器看到的全部 `uses:` 键（scanned={scanned_refs:?}, parsed={parsed:?}）— fail closed"
        ));
    }

    for (line_no, action_ref, comment) in scanned {
        if action_ref.starts_with("./") {
            continue;
        }
        let where_ref = format!("{name}:{line_no}");
        if action_ref.starts_with("docker://") {
            if !is_digest_pinned(&action_ref) {
                problems.push(format!(
                    "{where_ref}: {action_ref} 未钉死到镜像摘要（`@sha256:<64 hex>`）"
                ));
                continue;
            }
        } else if !is_sha_pinned(&action_ref) {
            problems.push(format!(
                "{where_ref}: {action_ref} 未钉死到完整 40 位 commit SHA"
            ));
            continue;
        }
        if !is_version_comment(&comment) {
            let shown = if comment.is_empty() {
                "(none)"
            } else {
                &comment
            };
            problems.push(format!(
                "{where_ref}: {action_ref} 缺少规范的尾注 `# <version>`（实际: {shown}）"
            ));
        }
    }
    problems
}

pub(crate) fn check_workflow_action_pins(directory: &Path) -> Vec<String> {
    let workflows = workflow_files(directory);
    if workflows.is_empty() {
        return vec![format!(
            "未在 {} 下发现任何 workflow 文件",
            directory.display()
        )];
    }
    let mut total_uses = 0usize;
    let mut problems = Vec::new();
    for path in &workflows {
        if let Ok(text) = std::fs::read_to_string(path) {
            total_uses += scanned_uses(&text).len();
        }
        problems.extend(check_workflow_file_pins(path));
    }
    if total_uses == 0 && problems.is_empty() {
        problems.push(format!(
            "{} 下的 workflow 未匹配到任何 `uses:` 步骤（扫描器可能失效）",
            directory.display()
        ));
    }
    problems
}

fn permission_write_scopes(
    value: &YamlValue,
    where_label: &str,
) -> (BTreeSet<String>, Vec<String>) {
    let mut writes = BTreeSet::new();
    let mut problems = Vec::new();
    let Some(map) = value.as_mapping() else {
        problems.push(format!(
            "{where_label}: permissions 必须是显式 scope 映射（禁止 read-all / write-all 简写）"
        ));
        return (writes, problems);
    };
    for (k, v) in map {
        let Some(scope) = k.as_str() else {
            problems.push(format!("{where_label}: permission scope 键必须是字符串"));
            continue;
        };
        let Some(level) = v.as_str() else {
            problems.push(format!(
                "{where_label}: permission `{scope}` 的值必须是 none/read/write"
            ));
            continue;
        };
        match level {
            "none" | "read" => {}
            "write" => {
                writes.insert(scope.to_string());
            }
            other => {
                problems.push(format!(
                    "{where_label}: permission `{scope}` 的值必须为 none/read/write，实际 `{other}`"
                ));
            }
        }
    }
    (writes, problems)
}

pub(crate) fn check_workflow_permissions(
    directory: &Path,
    allowed_workflow_writes: &BTreeSet<(String, String)>,
    allowed_job_writes: &BTreeSet<(String, String, String)>,
) -> Vec<String> {
    let workflows = workflow_files(directory);
    if workflows.is_empty() {
        return vec![format!(
            "未在 {} 下发现任何 workflow 文件",
            directory.display()
        )];
    }

    let mut problems = Vec::new();
    let mut workflow_grants: BTreeSet<(String, String)> = BTreeSet::new();
    let mut job_grants: BTreeSet<(String, String, String)> = BTreeSet::new();

    for path in workflows {
        let name = path
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| path.display().to_string());
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(err) => {
                problems.push(format!("{name}: 读取失败: {err}"));
                continue;
            }
        };
        let doc: YamlValue = match serde_yaml::from_str(&text) {
            Ok(d) => d,
            Err(err) => {
                problems.push(format!("{name}: YAML 解析失败: {err}"));
                continue;
            }
        };
        let Some(root) = doc.as_mapping() else {
            problems.push(format!("{name}: workflow 顶层必须是 YAML 映射"));
            continue;
        };
        match root.get(YamlValue::String("permissions".to_string())) {
            None => problems.push(format!("{name}: 必须在 workflow 顶层显式声明 permissions")),
            Some(perms) => {
                let (writes, p) = permission_write_scopes(perms, &name);
                problems.extend(p);
                for scope in writes {
                    workflow_grants.insert((name.clone(), scope));
                }
            }
        }
        let Some(jobs_val) = root.get(YamlValue::String("jobs".to_string())) else {
            problems.push(format!("{name}: 缺少 jobs 映射"));
            continue;
        };
        let Some(jobs) = jobs_val.as_mapping() else {
            problems.push(format!("{name}: jobs 必须是映射"));
            continue;
        };
        for (job_key, job_val) in jobs {
            let (Some(job_name), Some(job_map)) = (job_key.as_str(), job_val.as_mapping()) else {
                problems.push(format!("{name}: 非法 job 定义"));
                continue;
            };
            if let Some(job_perms) = job_map.get(YamlValue::String("permissions".to_string())) {
                let (writes, p) = permission_write_scopes(job_perms, &format!("{name}:{job_name}"));
                problems.extend(p);
                for scope in writes {
                    job_grants.insert((name.clone(), job_name.to_string(), scope));
                }
            }
        }
    }

    for (wf, scope) in workflow_grants.difference(allowed_workflow_writes) {
        problems.push(format!("未入白名单的 workflow 写权限: {wf}:{scope}"));
    }
    for (wf, scope) in allowed_workflow_writes.difference(&workflow_grants) {
        problems.push(format!(
            "白名单中的 workflow 写权限已过期（workflow 中已不存在）: {wf}:{scope}"
        ));
    }
    for (wf, job, scope) in job_grants.difference(allowed_job_writes) {
        problems.push(format!("未入白名单的 job 写权限: {wf}:{job}:{scope}"));
    }
    for (wf, job, scope) in allowed_job_writes.difference(&job_grants) {
        problems.push(format!(
            "白名单中的 job 写权限已过期（workflow 中已不存在）: {wf}:{job}:{scope}"
        ));
    }
    problems
}

fn is_exact_semver_patch(version: &str) -> bool {
    let parts: Vec<&str> = version.split('.').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
}

fn parse_toml_string_field(text: &str, section: &str, key: &str) -> Result<Option<String>, String> {
    let mut in_section = false;
    let mut found: Option<String> = None;
    for (idx, raw_line) in text.lines().enumerate() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let name = line[1..line.len() - 1].trim();
            in_section = name == section;
            continue;
        }
        if !in_section {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            if k.trim() == key {
                let v = v.trim();
                let unquoted = v
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .or_else(|| v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
                    .ok_or_else(|| {
                        format!("第 {} 行 `{key}` 必须是引号字符串，实际 `{v}`", idx + 1)
                    })?;
                if found.replace(unquoted.to_string()).is_some() {
                    return Err(format!("`[{section}].{key}` 重复声明"));
                }
            }
        }
    }
    Ok(found)
}

fn normalize_msrv(raw: &str) -> String {
    let parts: Vec<&str> = raw.split('.').collect();
    if parts.len() == 2 {
        format!("{raw}.0")
    } else {
        raw.to_string()
    }
}

enum YamlScalarLookup<'a> {
    Missing,
    Str(&'a str),
    NonString(&'a YamlValue),
    DuplicateCaseKeys,
}

fn yaml_str<'a>(map: &'a serde_yaml::Mapping, key: &str) -> Option<&'a str> {
    map.get(YamlValue::String(key.to_string()))
        .and_then(YamlValue::as_str)
}

fn yaml_lookup_str<'a>(map: &'a serde_yaml::Mapping, key: &str) -> YamlScalarLookup<'a> {
    match map.get(YamlValue::String(key.to_string())) {
        None => YamlScalarLookup::Missing,
        Some(YamlValue::String(s)) => YamlScalarLookup::Str(s.as_str()),
        Some(other) => YamlScalarLookup::NonString(other),
    }
}

fn yaml_lookup_env_var<'a>(map: &'a serde_yaml::Mapping, var: &str) -> YamlScalarLookup<'a> {
    let Some(env_val) = map.get(YamlValue::String("env".to_string())) else {
        return YamlScalarLookup::Missing;
    };
    let Some(env_map) = env_val.as_mapping() else {
        return YamlScalarLookup::NonString(env_val);
    };
    let mut matched: Option<&'a YamlValue> = None;
    for (k, v) in env_map {
        if k.as_str().is_some_and(|s| s.eq_ignore_ascii_case(var)) && matched.replace(v).is_some() {
            return YamlScalarLookup::DuplicateCaseKeys;
        }
    }
    match matched {
        None => YamlScalarLookup::Missing,
        Some(YamlValue::String(s)) => YamlScalarLookup::Str(s.as_str()),
        Some(other) => YamlScalarLookup::NonString(other),
    }
}

fn workflow_triggers_on_push_or_pr(root_map: &serde_yaml::Mapping) -> bool {
    let on_val = root_map
        .get(YamlValue::String("on".to_string()))
        .or_else(|| root_map.get(YamlValue::Bool(true)));
    let is_ci_event = |s: &str| {
        matches!(
            s,
            "push" | "pull_request" | "pull_request_target" | "merge_group" | "workflow_call"
        )
    };
    match on_val {
        Some(YamlValue::String(s)) => is_ci_event(s.trim()),
        Some(YamlValue::Sequence(seq)) => seq
            .iter()
            .filter_map(YamlValue::as_str)
            .any(|s| is_ci_event(s.trim())),
        Some(YamlValue::Mapping(map)) => map
            .keys()
            .filter_map(YamlValue::as_str)
            .any(|s| is_ci_event(s.trim())),
        _ => false,
    }
}

fn is_standard_ci_shell(shell: &str) -> bool {
    matches!(shell.trim(), "bash" | "sh" | "pwsh" | "cmd")
}

fn defaults_shell_is_safe(map: &serde_yaml::Mapping) -> bool {
    let Some(defaults) = map.get(YamlValue::String("defaults".to_string())) else {
        return true;
    };
    let Some(defaults_map) = defaults.as_mapping() else {
        return false;
    };
    let Some(run_val) = defaults_map.get(YamlValue::String("run".to_string())) else {
        return true;
    };
    let Some(run_map) = run_val.as_mapping() else {
        return false;
    };
    match run_map.get(YamlValue::String("shell".to_string())) {
        None => true,
        Some(YamlValue::String(s)) => is_standard_ci_shell(s),
        Some(_) => false,
    }
}

fn step_shell_is_safe(step_map: &serde_yaml::Mapping) -> bool {
    match step_map.get(YamlValue::String("shell".to_string())) {
        None => true,
        Some(YamlValue::String(s)) => is_standard_ci_shell(s),
        Some(_) => false,
    }
}

fn step_is_canonical_toolchain_verify(
    step_map: &serde_yaml::Mapping,
    expected_version: &str,
) -> bool {
    if !step_is_unconditional_and_blocking(step_map) || !step_shell_is_safe(step_map) {
        return false;
    }
    let Some(run_script) = yaml_str(step_map, "run") else {
        return false;
    };
    let trimmed = run_script.trim();
    if trimmed.contains('\n') || trimmed.contains('\r') {
        return false;
    }
    trimmed == format!("cargo xtask verify-toolchain {expected_version}")
        || trimmed == format!("cargo xtask verify-toolchain --expected {expected_version}")
}

fn yaml_is_explicit_false(val: &YamlValue) -> bool {
    matches!(val, YamlValue::Bool(false))
}

fn yaml_is_const_false_condition(val: &YamlValue) -> bool {
    match val {
        YamlValue::Bool(false) => true,
        YamlValue::String(s) => {
            let trimmed = s.trim();
            let inner = trimmed
                .strip_prefix("${{")
                .and_then(|rest| rest.strip_suffix("}}"))
                .map(str::trim)
                .unwrap_or(trimmed);
            inner.eq_ignore_ascii_case("false")
        }
        _ => false,
    }
}

fn job_is_blocking_ci(job_map: &serde_yaml::Mapping) -> bool {
    if let Some(cond) = job_map.get(YamlValue::String("if".to_string())) {
        if yaml_is_const_false_condition(cond) {
            return false;
        }
    }
    job_map
        .get(YamlValue::String("continue-on-error".to_string()))
        .map(yaml_is_explicit_false)
        .unwrap_or(true)
}

fn step_is_unconditional_and_blocking(step_map: &serde_yaml::Mapping) -> bool {
    if step_map.contains_key(YamlValue::String("if".to_string())) {
        return false;
    }
    if let Some(coe) = step_map.get(YamlValue::String("continue-on-error".to_string())) {
        if !yaml_is_explicit_false(coe) {
            return false;
        }
    }
    true
}

pub(crate) fn check_toolchain_pin_and_ci_sync(
    repo_root: &Path,
    workflows_dir: &Path,
) -> Vec<String> {
    let mut problems = Vec::new();
    let toolchain_path = repo_root.join("rust-toolchain.toml");
    let toolchain_text = match std::fs::read_to_string(&toolchain_path) {
        Ok(t) => t,
        Err(err) => {
            return vec![format!(
                "缺少或无法读取 rust-toolchain.toml（{}）: {err}",
                toolchain_path.display()
            )];
        }
    };
    let pinned_channel = match parse_toml_string_field(&toolchain_text, "toolchain", "channel") {
        Ok(Some(ch)) if is_exact_semver_patch(&ch) => ch,
        Ok(Some(ch)) => {
            return vec![format!(
                "rust-toolchain.toml 的 channel 必须精确到三段补丁号（如 1.98.1），实际 `{ch}`"
            )];
        }
        Ok(None) => {
            return vec!["rust-toolchain.toml 缺少 [toolchain].channel 字段".to_string()];
        }
        Err(err) => return vec![format!("rust-toolchain.toml 解析失败: {err}")],
    };

    let msrv_version = std::fs::read_to_string(repo_root.join("Cargo.toml"))
        .ok()
        .and_then(|t| {
            parse_toml_string_field(&t, "workspace.package", "rust-version")
                .ok()
                .flatten()
        })
        .map(|v| normalize_msrv(&v));

    let mut allowed_ci_toolchains = BTreeSet::new();
    allowed_ci_toolchains.insert(pinned_channel.clone());
    if let Some(ref msrv) = msrv_version {
        allowed_ci_toolchains.insert(msrv.clone());
    }

    for path in workflow_files(workflows_dir) {
        let name = path
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| path.display().to_string());
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let doc = match serde_yaml::from_str::<YamlValue>(&text) {
            Ok(doc) => doc,
            Err(err) => {
                problems.push(format!("{name}: YAML 解析失败（fail closed）: {err}"));
                continue;
            }
        };
        let scanned = scanned_uses(&text);
        let mut scanned_comments: BTreeMap<String, VecDeque<String>> = BTreeMap::new();
        for (line_no, action_ref, comment) in &scanned {
            if !action_ref.starts_with("dtolnay/rust-toolchain@") {
                continue;
            }
            scanned_comments
                .entry(action_ref.clone())
                .or_default()
                .push_back(comment.clone());
            if !allowed_ci_toolchains.contains(comment) {
                problems.push(format!(
                    "{name}:{line_no}: dtolnay/rust-toolchain 尾注 `{comment}` 必须与 rust-toolchain.toml (`{pinned_channel}`) 或 workspace rust-version ({msrv_version:?}) 一致"
                ));
            }
        }

        let Some(root_map) = doc.as_mapping() else {
            continue;
        };
        let root_shell_safe = defaults_shell_is_safe(root_map);
        match yaml_lookup_env_var(root_map, "RUSTUP_TOOLCHAIN") {
            YamlScalarLookup::Missing => {}
            YamlScalarLookup::Str(top_tc) => {
                if top_tc != pinned_channel {
                    problems.push(format!(
                        "{name}: workflow 顶层 `env.RUSTUP_TOOLCHAIN` 为 `{top_tc}`，会覆盖精确锁版 `{pinned_channel}`"
                    ));
                }
            }
            YamlScalarLookup::NonString(val) => {
                problems.push(format!(
                    "{name}: workflow 顶层 `env.RUSTUP_TOOLCHAIN` 必须是字符串，实际为非字符串 YAML 值 `{val:?}`（fail closed）"
                ));
            }
            YamlScalarLookup::DuplicateCaseKeys => {
                problems.push(format!(
                    "{name}: workflow 顶层 `env` 中存在多个大小写不同的 `RUSTUP_TOOLCHAIN` 键（fail closed）"
                ));
            }
        }

        let Some(jobs) = root_map
            .get(YamlValue::String("jobs".to_string()))
            .and_then(YamlValue::as_mapping)
        else {
            continue;
        };

        for (job_key, job_val) in jobs {
            let (Some(job_name), Some(job_map)) = (job_key.as_str(), job_val.as_mapping()) else {
                continue;
            };
            let steps = job_map
                .get(YamlValue::String("steps".to_string()))
                .and_then(YamlValue::as_sequence);

            let mut job_toolchain_from_action: Option<String> = None;
            let mut has_rustc_version_check = false;

            if let Some(steps) = steps {
                for step in steps {
                    let Some(step_map) = step.as_mapping() else {
                        continue;
                    };
                    if let Some(uses_val) = yaml_str(step_map, "uses") {
                        if uses_val.starts_with("dtolnay/rust-toolchain@") {
                            let comment = scanned_comments
                                .get_mut(uses_val)
                                .and_then(VecDeque::pop_front)
                                .unwrap_or_default();
                            if !comment.is_empty() {
                                job_toolchain_from_action = Some(comment.clone());
                            }
                            if let Some(with_val) =
                                step_map.get(YamlValue::String("with".to_string()))
                            {
                                let Some(with_map) = with_val.as_mapping() else {
                                    problems.push(format!(
                                        "{name}:{job_name}: dtolnay/rust-toolchain 的 `with` 必须是映射，实际为 `{with_val:?}`（fail closed）"
                                    ));
                                    continue;
                                };
                                match yaml_lookup_str(with_map, "toolchain") {
                                    YamlScalarLookup::Missing => {}
                                    YamlScalarLookup::Str(with_tc) => {
                                        let expected = if comment.is_empty() {
                                            pinned_channel.as_str()
                                        } else {
                                            comment.as_str()
                                        };
                                        if with_tc != expected {
                                            problems.push(format!(
                                                "{name}:{job_name}: dtolnay/rust-toolchain 的 `with.toolchain` 为 `{with_tc}`，与预期锁版 `{expected}` 不一致"
                                            ));
                                        }
                                    }
                                    YamlScalarLookup::NonString(val) => {
                                        problems.push(format!(
                                            "{name}:{job_name}: dtolnay/rust-toolchain 的 `with.toolchain` 必须是字符串，实际为非字符串 YAML 值 `{val:?}`（fail closed）"
                                        ));
                                    }
                                    YamlScalarLookup::DuplicateCaseKeys => {}
                                }
                            }
                        }
                    }
                }

                let expected_job_tc = job_toolchain_from_action
                    .as_deref()
                    .unwrap_or(pinned_channel.as_str());

                match yaml_lookup_env_var(job_map, "RUSTUP_TOOLCHAIN") {
                    YamlScalarLookup::Str(job_env_tc) => {
                        if job_env_tc != expected_job_tc {
                            problems.push(format!(
                                "{name}:{job_name}: job 级 `env.RUSTUP_TOOLCHAIN` 为 `{job_env_tc}`，与预期工具链 `{expected_job_tc}` 不一致"
                            ));
                        }
                    }
                    YamlScalarLookup::NonString(val) => {
                        problems.push(format!(
                            "{name}:{job_name}: job 级 `env.RUSTUP_TOOLCHAIN` 必须是字符串，实际为非字符串 YAML 值 `{val:?}`（fail closed）"
                        ));
                    }
                    YamlScalarLookup::DuplicateCaseKeys => {
                        problems.push(format!(
                            "{name}:{job_name}: job 级 `env` 中存在多个大小写不同的 `RUSTUP_TOOLCHAIN` 键（fail closed）"
                        ));
                    }
                    YamlScalarLookup::Missing => {
                        if expected_job_tc != pinned_channel {
                            problems.push(format!(
                                "{name}:{job_name}: 使用非默认工具链 `{expected_job_tc}` 的 job 必须设置 `env.RUSTUP_TOOLCHAIN: {expected_job_tc}`，防止被根目录 rust-toolchain.toml (`{pinned_channel}`) 静默覆盖"
                            ));
                        }
                    }
                }

                let job_shell_safe = root_shell_safe && defaults_shell_is_safe(job_map);

                for step in steps {
                    let Some(step_map) = step.as_mapping() else {
                        continue;
                    };
                    match yaml_lookup_env_var(step_map, "RUSTUP_TOOLCHAIN") {
                        YamlScalarLookup::Missing => {}
                        YamlScalarLookup::Str(step_env_tc) => {
                            if step_env_tc != expected_job_tc {
                                problems.push(format!(
                                    "{name}:{job_name}: step 级 `env.RUSTUP_TOOLCHAIN` 为 `{step_env_tc}`，会覆盖预期工具链 `{expected_job_tc}`"
                                ));
                            }
                        }
                        YamlScalarLookup::NonString(val) => {
                            problems.push(format!(
                                "{name}:{job_name}: step 级 `env.RUSTUP_TOOLCHAIN` 必须是字符串，实际为非字符串 YAML 值 `{val:?}`（fail closed）"
                            ));
                        }
                        YamlScalarLookup::DuplicateCaseKeys => {
                            problems.push(format!(
                                "{name}:{job_name}: step 级 `env` 中存在多个大小写不同的 `RUSTUP_TOOLCHAIN` 键（fail closed）"
                            ));
                        }
                    }
                    if job_shell_safe
                        && job_is_blocking_ci(job_map)
                        && step_is_canonical_toolchain_verify(step_map, expected_job_tc)
                    {
                        has_rustc_version_check = true;
                    }
                }

                let requires_rustc_check =
                    name == "ci.yml" || workflow_triggers_on_push_or_pr(root_map);
                if requires_rustc_check
                    && job_toolchain_from_action.is_some()
                    && !has_rustc_version_check
                {
                    problems.push(format!(
                        "{name}:{job_name}: CI workflow 中安装 Rust 工具链的 job 必须包含无条件阻断的规范校验步骤 `cargo xtask verify-toolchain {expected_job_tc}`"
                    ));
                }
            }
        }
    }
    problems
}

fn check_workspace_crate_dag(repo_root: &Path) -> Vec<String> {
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

fn is_under_crates_dir(manifest_path: &str, repo_root: &Path) -> bool {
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

fn check_metadata_dag(metadata: &JsonValue, repo_root: &Path, rules: &[CrateRule]) -> Vec<String> {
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
        if let Some(deps) = pkg.get("dependencies").and_then(JsonValue::as_array) {
            for dep in deps {
                let kind = dep.get("kind").and_then(JsonValue::as_str);
                if kind == Some("dev") {
                    continue;
                }
                let Some(dep_name) = dep.get("name").and_then(JsonValue::as_str) else {
                    continue;
                };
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
                    adj.entry(name.to_string())
                        .or_default()
                        .push(dep_name.to_string());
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

fn detect_cycle(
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

fn check_consumer_lockfile_sync(repo_root: &Path) -> Vec<String> {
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

fn check_consumer_lockfile_str(lock_text: &str, expected_version: &str) -> Vec<String> {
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

fn collect_markdown_files(repo_root: &Path) -> Vec<PathBuf> {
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

fn extract_docs_md_refs(text: &str) -> Vec<(usize, String)> {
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

fn check_markdown_doc_links(repo_root: &Path) -> Vec<String> {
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

fn collect_rs_files(dir: &Path) -> (Vec<PathBuf>, Vec<String>) {
    let mut files = Vec::new();
    let mut errors = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let entries = match std::fs::read_dir(&cur) {
            Ok(entries) => entries,
            Err(err) => {
                errors.push(format!(
                    "无法读取目录 `{}`（fail closed）: {err}",
                    cur.display()
                ));
                continue;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) => {
                    errors.push(format!(
                        "读取目录 `{}` 项失败（fail closed）: {err}",
                        cur.display()
                    ));
                    continue;
                }
            };
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("rs") {
                files.push(path);
            }
        }
    }
    files.sort();
    (files, errors)
}

fn skip_line_comment(bytes: &[u8], mut i: usize) -> usize {
    i += 2;
    while i < bytes.len() && bytes[i] != b'\n' {
        i += 1;
    }
    i
}

fn skip_block_comment(bytes: &[u8], mut i: usize, line: &mut usize) -> usize {
    i += 2;
    let mut comment_depth = 1usize;
    while i < bytes.len() && comment_depth > 0 {
        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            comment_depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            comment_depth -= 1;
            i += 2;
        } else {
            if bytes[i] == b'\n' {
                *line += 1;
            }
            i += 1;
        }
    }
    i
}

fn try_skip_raw_string(bytes: &[u8], i: usize, line: &mut usize) -> Option<usize> {
    let len = bytes.len();
    let b = bytes[i];
    let mut j = if b == b'r' {
        i + 1
    } else if b == b'b' && i + 1 < len && bytes[i + 1] == b'r' {
        i + 2
    } else {
        return None;
    };
    let mut hashes = 0usize;
    while j < len && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= len || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    while j < len {
        if bytes[j] == b'\n' {
            *line += 1;
        }
        if bytes[j] == b'"' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < len && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes {
                return Some(j + 1 + hashes);
            }
        }
        j += 1;
    }
    Some(j)
}

fn skip_quoted_string(bytes: &[u8], mut i: usize, line: &mut usize) -> usize {
    let len = bytes.len();
    i += if bytes[i] == b'b' { 2 } else { 1 };
    while i < len {
        if bytes[i] == b'\\' {
            if i + 1 < len && bytes[i + 1] == b'\n' {
                *line += 1;
            }
            i += 2;
            continue;
        }
        if bytes[i] == b'\n' {
            *line += 1;
        }
        if bytes[i] == b'"' {
            i += 1;
            break;
        }
        i += 1;
    }
    i
}

fn try_skip_char_literal(src: &str, bytes: &[u8], i: usize) -> Option<usize> {
    let len = bytes.len();
    if i + 2 < len && bytes[i + 1] == b'\\' {
        let mut j = i + 3;
        while j < len && j <= i + 11 {
            if bytes[j] == b'\'' {
                return Some(j + 1);
            }
            j += 1;
        }
        return None;
    }
    if i + 1 < len && bytes[i + 1] != b'\'' && bytes[i + 1] != b'\n' {
        let slice = &src[i + 1..];
        if let Some(ch) = slice.chars().next() {
            let after = i + 1 + ch.len_utf8();
            if after < len && bytes[after] == b'\'' {
                return Some(after + 1);
            }
        }
    }
    None
}

fn skip_ws_and_comments(bytes: &[u8], mut i: usize, line: &mut usize) -> usize {
    let len = bytes.len();
    while i < len {
        if bytes[i].is_ascii_whitespace() {
            if bytes[i] == b'\n' {
                *line += 1;
            }
            i += 1;
        } else if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i = skip_line_comment(bytes, i);
        } else if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i, line);
        } else {
            break;
        }
    }
    i
}

fn is_use_boundary(tail: &[u8]) -> bool {
    tail.first()
        .is_some_and(|c| c.is_ascii_whitespace() || *c == b':')
        || tail.starts_with(b"/*")
        || tail.starts_with(b"//")
}

fn is_pub_boundary(tail: &[u8]) -> bool {
    tail.first()
        .is_some_and(|c| c.is_ascii_whitespace() || *c == b'(')
        || tail.starts_with(b"/*")
        || tail.starts_with(b"//")
}

fn extract_top_level_use_statements(src: &str) -> Vec<(usize, String)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut depth = 0usize;
    let mut stmt_start = true;
    let mut collecting: Option<(usize, String)> = None;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        let mut s = 2usize;
        while s < len && matches!(bytes[s], b' ' | b'\t') {
            s += 1;
        }
        if s < len && bytes[s] != b'[' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        }
    }

    let push_char = |collecting: &mut Option<(usize, String)>, ch: char| {
        if let Some((_, buf)) = collecting {
            buf.push(ch);
        }
    };

    while i < len {
        let b = bytes[i];

        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i = skip_line_comment(bytes, i);
            push_char(&mut collecting, ' ');
            continue;
        }

        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i, &mut line);
            push_char(&mut collecting, ' ');
            continue;
        }

        if let Some(next_i) = try_skip_raw_string(bytes, i, &mut line) {
            i = next_i;
            stmt_start = false;
            continue;
        }

        if b == b'"' || (b == b'b' && i + 1 < len && bytes[i + 1] == b'"') {
            i = skip_quoted_string(bytes, i, &mut line);
            stmt_start = false;
            continue;
        }

        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                i = next_i;
                stmt_start = false;
                continue;
            }
            i += 1;
            stmt_start = false;
            continue;
        }

        if depth == 0 && stmt_start && collecting.is_none() && b == b'#' {
            let mut attr_start = i + 1;
            if attr_start < len && bytes[attr_start] == b'!' {
                attr_start += 1;
            }
            while attr_start < len && matches!(bytes[attr_start], b' ' | b'\t') {
                attr_start += 1;
            }
            if attr_start < len && bytes[attr_start] == b'[' {
                let mut attr_depth = 1usize;
                i = attr_start + 1;
                while i < len && attr_depth > 0 {
                    if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
                        i = skip_line_comment(bytes, i);
                        continue;
                    }
                    if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                        i = skip_block_comment(bytes, i, &mut line);
                        continue;
                    }
                    if let Some(next_i) = try_skip_raw_string(bytes, i, &mut line) {
                        i = next_i;
                        continue;
                    }
                    if bytes[i] == b'"' || (bytes[i] == b'b' && i + 1 < len && bytes[i + 1] == b'"')
                    {
                        i = skip_quoted_string(bytes, i, &mut line);
                        continue;
                    }
                    if bytes[i] == b'\'' {
                        if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                            i = next_i;
                            continue;
                        }
                    }
                    match bytes[i] {
                        b'[' => attr_depth += 1,
                        b']' => attr_depth -= 1,
                        b'\n' => line += 1,
                        _ => {}
                    }
                    i += 1;
                }
                continue;
            }
        }

        if depth == 0 && stmt_start && collecting.is_none() {
            if b.is_ascii_whitespace() {
                if b == b'\n' {
                    line += 1;
                }
                i += 1;
                continue;
            }
            let rest = &bytes[i..];
            if rest.starts_with(b"use") && is_use_boundary(&rest[3..]) {
                collecting = Some((line, String::from("use")));
                i += 3;
                stmt_start = false;
                continue;
            }
            if rest.starts_with(b"pub") && is_pub_boundary(&rest[3..]) {
                let mut l = line;
                let mut j = skip_ws_and_comments(bytes, i + 3, &mut l);
                if j < len && bytes[j] == b'(' {
                    let mut pdepth = 1usize;
                    j += 1;
                    while j < len && pdepth > 0 {
                        match bytes[j] {
                            b'(' => pdepth += 1,
                            b')' => pdepth -= 1,
                            b'\n' => l += 1,
                            _ => {}
                        }
                        j += 1;
                    }
                    j = skip_ws_and_comments(bytes, j, &mut l);
                }
                let tail = &bytes[j..];
                if tail.starts_with(b"use") && is_use_boundary(&tail[3..]) {
                    collecting = Some((line, String::from("use")));
                    line = l;
                    i = j + 3;
                    stmt_start = false;
                    continue;
                }
            }
        }

        let ch = src[i..].chars().next().unwrap();
        if ch == '\n' {
            line += 1;
        }
        match ch {
            '{' => {
                depth += 1;
                push_char(&mut collecting, ch);
                stmt_start = false;
            }
            '}' => {
                depth = depth.saturating_sub(1);
                push_char(&mut collecting, ch);
                if depth == 0 && collecting.is_none() {
                    stmt_start = true;
                }
            }
            ';' => {
                if depth == 0 {
                    if let Some((start_line, mut buf)) = collecting.take() {
                        buf.push(';');
                        let normalized = buf.split_whitespace().collect::<Vec<_>>().join(" ");
                        out.push((start_line, normalized));
                    }
                    stmt_start = true;
                } else {
                    push_char(&mut collecting, ch);
                }
            }
            _ => {
                if let Some((_, buf)) = collecting.as_mut() {
                    if ch.is_ascii_whitespace() {
                        if !buf.ends_with(' ') {
                            buf.push(' ');
                        }
                    } else {
                        buf.push(ch);
                    }
                } else if !ch.is_ascii_whitespace() {
                    stmt_start = false;
                }
            }
        }
        i += ch.len_utf8();
    }

    out
}

fn check_workspace_module_boundaries(repo_root: &Path) -> Vec<String> {
    let crates_dir = repo_root.join("crates");
    let entries = match std::fs::read_dir(&crates_dir) {
        Ok(entries) => entries,
        Err(err) => {
            return vec![format!(
                "未在 `{}` 中发现 `crates/` 目录（fail closed）: {err}",
                repo_root.display()
            )];
        }
    };

    let mut violations = Vec::new();
    let mut crate_src_dirs = Vec::new();
    for entry in entries {
        match entry {
            Ok(e) => {
                let src = e.path().join("src");
                if src.is_dir() {
                    crate_src_dirs.push(src);
                }
            }
            Err(err) => {
                violations.push(format!(
                    "读取 `{}` 目录项失败（fail closed）: {err}",
                    crates_dir.display()
                ));
            }
        }
    }
    crate_src_dirs.sort();

    if crate_src_dirs.is_empty() {
        violations.push(format!(
            "未在 `{}` 下发现任何 `<crate>/src` 目录（fail closed）",
            crates_dir.display()
        ));
        return violations;
    }

    for src_dir in crate_src_dirs {
        let (files, dir_errors) = collect_rs_files(&src_dir);
        violations.extend(dir_errors);
        if files.is_empty() {
            let rel_dir = src_dir
                .strip_prefix(repo_root)
                .unwrap_or(&src_dir)
                .to_string_lossy()
                .replace('\\', "/");
            violations.push(format!(
                "未在 `{rel_dir}` 中发现任何 `.rs` 源文件（fail closed）"
            ));
            continue;
        }

        for path in files {
            let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if file_name == "tests.rs" || file_name.ends_with("_tests.rs") {
                continue;
            }
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let Ok(src) = std::fs::read_to_string(&path) else {
                violations.push(format!("{rel}: 无法读取源文件（fail closed）"));
                continue;
            };
            for (line_no, stmt) in extract_top_level_use_statements(&src) {
                if stmt.contains('*') {
                    violations.push(format!(
                        "{rel}:{line_no}: 模块边界规则禁止非测试模块顶层通配符导入 `{stmt}`"
                    ));
                }
            }
        }
    }
    violations
}

fn is_rust_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn try_skip_rust_raw_string(bytes: &[u8], i: usize, line: &mut usize) -> Option<usize> {
    if i > 0 && is_rust_ident_continue(bytes[i - 1]) {
        return None;
    }
    let len = bytes.len();
    let b = bytes[i];
    let mut j = if b == b'r' {
        i + 1
    } else if matches!(b, b'b' | b'c') && i + 1 < len && bytes[i + 1] == b'r' {
        i + 2
    } else {
        return None;
    };
    let mut hashes = 0usize;
    while j < len && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= len || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    while j < len {
        if bytes[j] == b'\n' {
            *line += 1;
        }
        if bytes[j] == b'"' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < len && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes {
                return Some(j + 1 + hashes);
            }
        }
        j += 1;
    }
    Some(j)
}

fn try_skip_rust_quoted_string(bytes: &[u8], i: usize, line: &mut usize) -> Option<usize> {
    let len = bytes.len();
    let mut idx = if bytes[i] == b'"' {
        i + 1
    } else if matches!(bytes[i], b'b' | b'c')
        && (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
        && i + 1 < len
        && bytes[i + 1] == b'"'
    {
        i + 2
    } else {
        return None;
    };
    while idx < len {
        if bytes[idx] == b'\\' {
            if idx + 1 < len && bytes[idx + 1] == b'\n' {
                *line += 1;
            }
            idx += 2;
            continue;
        }
        if bytes[idx] == b'\n' {
            *line += 1;
        }
        if bytes[idx] == b'"' {
            return Some(idx + 1);
        }
        idx += 1;
    }
    Some(idx)
}

pub(crate) fn find_rust_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        let mut s = 2usize;
        while s < len && matches!(bytes[s], b' ' | b'\t') {
            s += 1;
        }
        if s < len && bytes[s] != b'[' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        }
    }

    while i < len {
        let b = bytes[i];
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            let is_rustdoc = i + 2 < len
                && (bytes[i + 2] == b'!'
                    || (bytes[i + 2] == b'/' && !(i + 3 < len && bytes[i + 3] == b'/')));
            let kind = if is_rustdoc {
                RUSTDOC_COMMENT_KIND
            } else {
                "行注释"
            };
            out.push((line, kind));
            i = skip_line_comment(bytes, i);
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let kind = if i + 2 < len && matches!(bytes[i + 2], b'*' | b'!') {
                "块文档注释"
            } else {
                "块注释"
            };
            out.push((line, kind));
            i = skip_block_comment(bytes, i, &mut line);
            continue;
        }
        if let Some(next_i) = try_skip_rust_raw_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if let Some(next_i) = try_skip_rust_quoted_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if b == b'b'
            && (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
            && i + 1 < len
            && bytes[i + 1] == b'\''
        {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i + 1) {
                i = next_i;
                continue;
            }
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                i = next_i;
                continue;
            }
        }
        if b == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out
}

fn try_python_string_start(bytes: &[u8], i: usize) -> Option<(usize, u8, bool)> {
    let len = bytes.len();
    let quote_pos = if matches!(bytes[i], b'\'' | b'"') {
        i
    } else if (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
        && matches!(bytes[i].to_ascii_lowercase(), b'r' | b'u' | b'b' | b'f')
    {
        if i + 1 < len && matches!(bytes[i + 1], b'\'' | b'"') {
            i + 1
        } else if i + 2 < len
            && matches!(bytes[i + 1].to_ascii_lowercase(), b'r' | b'b' | b'f')
            && bytes[i].to_ascii_lowercase() != bytes[i + 1].to_ascii_lowercase()
            && matches!(bytes[i + 2], b'\'' | b'"')
        {
            i + 2
        } else {
            return None;
        }
    } else {
        return None;
    };
    let q = bytes[quote_pos];
    let triple = quote_pos + 2 < len && bytes[quote_pos + 1] == q && bytes[quote_pos + 2] == q;
    let body_start = quote_pos + if triple { 3 } else { 1 };
    Some((body_start, q, triple))
}

pub(crate) fn find_python_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut at_line_start = true;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        while i < len && bytes[i] != b'\n' {
            i += 1;
        }
    }

    while i < len {
        let b = bytes[i];
        if b == b'#' {
            out.push((line, "Python 行注释"));
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if let Some((mut j, q, triple)) = try_python_string_start(bytes, i) {
            let start_line = line;
            let was_line_start = at_line_start;
            while j < len {
                if bytes[j] == b'\\' {
                    if j + 1 < len && bytes[j + 1] == b'\n' {
                        line += 1;
                    }
                    j += 2;
                    continue;
                }
                if triple {
                    if j + 2 < len && bytes[j] == q && bytes[j + 1] == q && bytes[j + 2] == q {
                        j += 3;
                        break;
                    }
                } else if bytes[j] == q {
                    j += 1;
                    break;
                }
                if bytes[j] == b'\n' {
                    line += 1;
                }
                j += 1;
            }
            if was_line_start && triple {
                let mut tail = j;
                while tail < len && matches!(bytes[tail], b' ' | b'\t' | b'\r' | b';') {
                    tail += 1;
                }
                if tail >= len || bytes[tail] == b'\n' {
                    out.push((start_line, "Python 文档字符串注释"));
                }
            }
            at_line_start = false;
            i = j;
            continue;
        }
        if b == b'\n' {
            line += 1;
            at_line_start = true;
        } else if !matches!(b, b' ' | b'\t' | b'\r') {
            at_line_start = false;
        }
        i += 1;
    }
    out
}

pub(crate) fn find_cmd_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let mut out = Vec::new();
    for (idx, raw_line) in src.lines().enumerate() {
        let trimmed = raw_line.trim_start();
        if trimmed.starts_with("::") {
            out.push((idx + 1, "批处理注释 (::)"));
        } else if trimmed.len() >= 3
            && trimmed[..3].eq_ignore_ascii_case("rem")
            && (trimmed.len() == 3 || trimmed.as_bytes()[3].is_ascii_whitespace())
        {
            out.push((idx + 1, "批处理注释 (rem)"));
        }
    }
    out
}

pub(crate) fn find_toml_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut out = Vec::new();

    while i < len {
        let b = bytes[i];
        if b == b'#' {
            out.push((line, "TOML 注释"));
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'"' {
            let triple = i + 2 < len && bytes[i + 1] == b'"' && bytes[i + 2] == b'"';
            i += if triple { 3 } else { 1 };
            while i < len {
                if bytes[i] == b'\\' {
                    if i + 1 < len && bytes[i + 1] == b'\n' {
                        line += 1;
                    }
                    i += 2;
                    continue;
                }
                if triple {
                    if i + 2 < len
                        && bytes[i] == b'"'
                        && bytes[i + 1] == b'"'
                        && bytes[i + 2] == b'"'
                    {
                        i += 3;
                        break;
                    }
                } else if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                if bytes[i] == b'\n' {
                    line += 1;
                }
                i += 1;
            }
            continue;
        }
        if b == b'\'' {
            let triple = i + 2 < len && bytes[i + 1] == b'\'' && bytes[i + 2] == b'\'';
            i += if triple { 3 } else { 1 };
            while i < len {
                if triple {
                    if i + 2 < len
                        && bytes[i] == b'\''
                        && bytes[i + 1] == b'\''
                        && bytes[i + 2] == b'\''
                    {
                        i += 3;
                        break;
                    }
                } else if bytes[i] == b'\'' {
                    i += 1;
                    break;
                }
                if bytes[i] == b'\n' {
                    line += 1;
                }
                i += 1;
            }
            continue;
        }
        if b == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out
}

#[derive(Clone, Copy)]
enum CodeFileKind {
    Rust,
    Python,
    Cmd,
    Toml,
}

fn classify_code_file(path: &Path) -> Option<CodeFileKind> {
    let name = path.file_name()?.to_str()?;
    if name.ends_with(".rs") || name.ends_with(".rs.in") {
        Some(CodeFileKind::Rust)
    } else if name.ends_with(".py") {
        Some(CodeFileKind::Python)
    } else if name.ends_with(".cmd") || name.ends_with(".bat") {
        Some(CodeFileKind::Cmd)
    } else if name.ends_with(".toml") || name.ends_with(".toml.in") {
        Some(CodeFileKind::Toml)
    } else {
        None
    }
}

fn collect_code_files(root: &Path) -> (Vec<(PathBuf, CodeFileKind)>, Vec<String>) {
    let mut out = Vec::new();
    let mut errors = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) => {
                errors.push(format!(
                    "读取目录 `{}` 失败（fail closed）: {err}",
                    dir.display()
                ));
                continue;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) => {
                    errors.push(format!(
                        "读取 `{}` 目录项失败（fail closed）: {err}",
                        dir.display()
                    ));
                    continue;
                }
            };
            let path = entry.path();
            let file_type = match entry.file_type() {
                Ok(ft) => ft,
                Err(err) => {
                    errors.push(format!(
                        "读取 `{}` 文件类型失败（fail closed）: {err}",
                        path.display()
                    ));
                    continue;
                }
            };
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if matches!(
                    name,
                    ".git" | "target" | ".cargo-home" | ".idea" | "node_modules"
                ) {
                    continue;
                }
                stack.push(path);
            } else if file_type.is_file() {
                if let Some(kind) = classify_code_file(&path) {
                    out.push((path, kind));
                }
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    (out, errors)
}

pub(crate) fn find_rust_unsafe_keyword_lines(src: &str) -> Vec<usize> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        let mut s = 2usize;
        while s < len && matches!(bytes[s], b' ' | b'\t') {
            s += 1;
        }
        if s < len && bytes[s] != b'[' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        }
    }

    while i < len {
        let b = bytes[i];
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i = skip_line_comment(bytes, i);
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i, &mut line);
            continue;
        }
        if let Some(next_i) = try_skip_rust_raw_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if let Some(next_i) = try_skip_rust_quoted_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if b == b'b'
            && (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
            && i + 1 < len
            && bytes[i + 1] == b'\''
        {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i + 1) {
                i = next_i;
                continue;
            }
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                i = next_i;
                continue;
            }
        }
        if b == b'u'
            && (i == 0 || (!is_rust_ident_continue(bytes[i - 1]) && bytes[i - 1] != b'#'))
            && bytes[i..].starts_with(b"unsafe")
            && (i + 6 >= len || !is_rust_ident_continue(bytes[i + 6]))
        {
            out.push(line);
            i += 6;
            continue;
        }
        if b == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out
}

pub(crate) fn check_unsafe_boundaries_with_allowlist(
    repo_root: &Path,
    allowed_files: &BTreeSet<String>,
) -> Vec<String> {
    let crates_dir = repo_root.join("crates");
    let entries = match std::fs::read_dir(&crates_dir) {
        Ok(entries) => entries,
        Err(err) => {
            return vec![format!(
                "未在 `{}` 中发现 `crates/` 目录（fail closed）: {err}",
                repo_root.display()
            )];
        }
    };

    let mut violations = Vec::new();
    let mut crate_dirs = Vec::new();
    for entry in entries {
        match entry {
            Ok(e) if e.path().join("src").is_dir() => crate_dirs.push(e.path()),
            Ok(_) => {}
            Err(err) => violations.push(format!(
                "读取 `{}` 目录项失败（fail closed）: {err}",
                crates_dir.display()
            )),
        }
    }
    crate_dirs.sort();
    if crate_dirs.is_empty() {
        violations.push(format!(
            "未在 `{}` 下发现任何 `<crate>/src` 目录（fail closed）",
            crates_dir.display()
        ));
        return violations;
    }

    let mut seen_allowed = BTreeSet::new();
    for crate_dir in crate_dirs {
        let crate_dir_name = crate_dir.file_name().and_then(|s| s.to_str()).unwrap_or("");
        let src_dir = crate_dir.join("src");
        let (files, dir_errors) = collect_rs_files(&src_dir);
        violations.extend(dir_errors);
        if files.is_empty() {
            violations.push(format!(
                "未在 `crates/{crate_dir_name}/src` 中发现任何 `.rs` 源文件（fail closed）"
            ));
            continue;
        }

        let crate_has_allowlisted = files.iter().any(|p| {
            let rel = p
                .strip_prefix(repo_root)
                .unwrap_or(p)
                .to_string_lossy()
                .replace('\\', "/");
            allowed_files.contains(&rel)
        });
        if !crate_has_allowlisted {
            let lib_rs = src_dir.join("lib.rs");
            match std::fs::read_to_string(&lib_rs) {
                Ok(text) => {
                    let has_forbid = text
                        .lines()
                        .any(|line| line.trim() == "#![forbid(unsafe_code)]");
                    if !has_forbid {
                        violations.push(format!(
                            "crates/{crate_dir_name}/src/lib.rs: 零 unsafe crate 必须在 crate 根显式声明 `#![forbid(unsafe_code)]`"
                        ));
                    }
                }
                Err(err) => violations.push(format!(
                    "crates/{crate_dir_name}/src/lib.rs: 无法读取 crate 根以校验 `#![forbid(unsafe_code)]`（fail closed）: {err}"
                )),
            }
        }

        for path in files {
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let src = match std::fs::read_to_string(&path) {
                Ok(src) => src,
                Err(err) => {
                    violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                    continue;
                }
            };
            let unsafe_lines = find_rust_unsafe_keyword_lines(&src);
            if !unsafe_lines.is_empty() {
                if allowed_files.contains(&rel) {
                    seen_allowed.insert(rel);
                } else {
                    for line_no in unsafe_lines {
                        violations.push(format!(
                            "{rel}:{line_no}: 未入白名单的 crate 生产源码禁止使用 `unsafe`"
                        ));
                    }
                }
            }
        }
    }

    for stale in allowed_files.difference(&seen_allowed) {
        violations.push(format!(
            "unsafe 白名单项已过期（文件缺失或不再包含 unsafe）: {stale}"
        ));
    }
    violations
}

fn check_unsafe_boundaries(repo_root: &Path) -> Vec<String> {
    let allowed: BTreeSet<String> = UNSAFE_ALLOWED_CRATE_SRC_FILES
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    check_unsafe_boundaries_with_allowlist(repo_root, &allowed)
}

pub(crate) fn check_no_code_comments(repo_root: &Path) -> Vec<String> {
    let (files, mut violations) = collect_code_files(repo_root);
    if files.is_empty() {
        violations.push(format!(
            "未在 `{}` 下发现任何代码文件，无法执行无注释硬门禁（fail closed）",
            repo_root.display()
        ));
        return violations;
    }
    for (path, kind) in files {
        let rel = path
            .strip_prefix(repo_root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        let src = match std::fs::read_to_string(&path) {
            Ok(src) => src,
            Err(err) => {
                violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                continue;
            }
        };
        let found = match kind {
            CodeFileKind::Rust => find_rust_comments(&src),
            CodeFileKind::Python => find_python_comments(&src),
            CodeFileKind::Cmd => find_cmd_comments(&src),
            CodeFileKind::Toml => find_toml_comments(&src),
        };
        for (line_no, comment_kind) in found {
            if matches!(kind, CodeFileKind::Rust) && comment_kind == RUSTDOC_COMMENT_KIND {
                continue;
            }
            violations.push(format!(
                "{rel}:{line_no}: 代码硬门禁禁止代码注释（发现{comment_kind}；契约说明请写成 `///` / `//!` rustdoc）"
            ));
        }
    }
    violations
}

fn mask_rust_non_code(src: &str) -> String {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut out = bytes.to_vec();
    let mut i = 0usize;
    let mut line = 1usize;
    while i < len {
        let b = bytes[i];
        let next = if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            Some(skip_line_comment(bytes, i))
        } else if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            Some(skip_block_comment(bytes, i, &mut line))
        } else if let Some(n) = try_skip_rust_raw_string(bytes, i, &mut line) {
            Some(n)
        } else if let Some(n) = try_skip_rust_quoted_string(bytes, i, &mut line) {
            Some(n)
        } else if b == b'\'' {
            try_skip_char_literal(src, bytes, i)
        } else {
            None
        };
        match next {
            Some(end) => {
                for slot in out.iter_mut().take(end.min(len)).skip(i) {
                    if *slot != b'\n' {
                        *slot = b' ';
                    }
                }
                i = end.max(i + 1);
            }
            None => i += 1,
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn production_region(masked: &str) -> &str {
    let mut offset = 0usize;
    for line in masked.split_inclusive('\n') {
        if line.trim_start().starts_with("#[cfg(test)]") {
            return &masked[..offset];
        }
        offset += line.len();
    }
    masked
}

fn test_region(masked: &str) -> &str {
    let prod = production_region(masked);
    &masked[prod.len()..]
}

fn line_of(text: &str, offset: usize) -> usize {
    text[..offset].bytes().filter(|b| *b == b'\n').count() + 1
}

fn is_word_at(text: &str, start: usize, word: &str) -> bool {
    let bytes = text.as_bytes();
    let end = start + word.len();
    text.get(start..end) == Some(word)
        && (start == 0 || !is_rust_ident_continue(bytes[start - 1]))
        && (end >= bytes.len() || !is_rust_ident_continue(bytes[end]))
}

pub(crate) fn find_std_sync_primitives(src: &str) -> Vec<(usize, String)> {
    let masked = mask_rust_non_code(src);
    let prod = production_region(&masked);
    let mut out = Vec::new();
    let prefix = "std::sync::";
    let mut search = 0usize;
    while let Some(pos) = prod[search..].find(prefix) {
        let at = search + pos;
        let after = at + prefix.len();
        search = after;
        if at > 0 && is_rust_ident_continue(prod.as_bytes()[at - 1]) {
            continue;
        }
        if prod[after..].starts_with('{') {
            let mut depth = 0usize;
            let mut top = String::new();
            for ch in prod[after..].chars() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ if depth == 1 => top.push(ch),
                    _ => {}
                }
            }
            for item in top.split(',') {
                let name = item.split_whitespace().next().unwrap_or("");
                if SYNC_DISCIPLINE_FORBIDDEN.contains(&name) {
                    out.push((line_of(prod, at), name.to_string()));
                }
            }
        } else {
            for name in SYNC_DISCIPLINE_FORBIDDEN {
                if is_word_at(prod, after, name) {
                    out.push((line_of(prod, at), (*name).to_string()));
                }
            }
        }
    }
    out
}

pub(crate) fn check_sync_discipline_with(
    repo_root: &Path,
    src_dirs: &[&str],
    exempt: &[(&str, &str)],
) -> Vec<String> {
    let mut violations = Vec::new();
    let exempt_files: BTreeSet<&str> = exempt.iter().map(|(f, _)| *f).collect();
    let mut seen_exempt = BTreeSet::new();
    for dir in src_dirs {
        let src_dir = repo_root.join(dir);
        if !src_dir.is_dir() {
            violations.push(format!(
                "同步原语纪律：缺少受管源码目录 `{dir}`（fail closed）"
            ));
            continue;
        }
        let (files, errors) = collect_rs_files(&src_dir);
        violations.extend(errors);
        for path in files {
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let src = match std::fs::read_to_string(&path) {
                Ok(src) => src,
                Err(err) => {
                    violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                    continue;
                }
            };
            let found = find_std_sync_primitives(&src);
            if exempt_files.contains(rel.as_str()) {
                if !found.is_empty() {
                    seen_exempt.insert(rel);
                }
                continue;
            }
            for (line_no, name) in found {
                violations.push(format!(
                    "{rel}:{line_no}: 内核与 T1 宿主代码禁止直接使用 `std::sync::{name}`，必须改用 `corin_core::sync`（毒化不传播 + 锁序检测，ADR 0016）"
                ));
            }
        }
    }
    for stale in exempt_files.iter().filter(|f| !seen_exempt.contains(**f)) {
        violations.push(format!(
            "同步原语纪律豁免项已过期（文件缺失或不再直接使用 std::sync 锁）: {stale}"
        ));
    }
    violations
}

fn check_sync_discipline(repo_root: &Path) -> Vec<String> {
    check_sync_discipline_with(
        repo_root,
        SYNC_DISCIPLINE_SRC_DIRS,
        SYNC_DISCIPLINE_EXEMPT_FILES,
    )
}

pub(crate) fn find_edge_triggered_test_signals(rel: &str, src: &str) -> Vec<usize> {
    let masked = mask_rust_non_code(src);
    let whole_file_is_test = rel.split('/').any(|seg| seg == "tests");
    let region_start = if whole_file_is_test {
        0
    } else {
        production_region(&masked).len()
    };
    let region = if whole_file_is_test {
        masked.as_str()
    } else {
        test_region(&masked)
    };
    let needle = "notify_waiters";
    let mut out = Vec::new();
    let mut search = 0usize;
    while let Some(pos) = region[search..].find(needle) {
        let at = search + pos;
        search = at + needle.len();
        if is_word_at(region, at, needle) {
            out.push(line_of(&masked, region_start + at));
        }
    }
    out
}

pub(crate) fn check_test_handshakes(repo_root: &Path) -> Vec<String> {
    let (files, mut violations) = collect_code_files(repo_root);
    for (path, kind) in files {
        if !matches!(kind, CodeFileKind::Rust) {
            continue;
        }
        let rel = path
            .strip_prefix(repo_root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if rel.starts_with("xtask/") {
            continue;
        }
        let src = match std::fs::read_to_string(&path) {
            Ok(src) => src,
            Err(err) => {
                violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                continue;
            }
        };
        for line_no in find_edge_triggered_test_signals(&rel, &src) {
            violations.push(format!(
                "{rel}:{line_no}: 测试握手禁止使用边沿触发的 `notify_waiters`（等待者尚未登记时信号丢失）；单等待者用 `notify_one`，闸门/广播用电平触发的 Latch（ADR 0016）"
            ));
        }
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "corin-arch-test-{label}-{}-{n}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    const PINNED: &str = "actions/checkout@11d5960a326750d5838078e36cf38b85af677262";

    #[test]
    fn real_repo_passes_all_arch_guards() {
        let root = crate::workspace_root();
        let violations = check_repo(&root);
        assert!(
            violations.is_empty(),
            "真实仓库 arch 守卫失败:\n{}",
            violations.join("\n")
        );
    }

    #[test]
    fn workflow_uses_guard_catches_mutable_and_malformed_refs() {
        let tmp = TempDir::new("uses");
        let sha64 = "a".repeat(64);
        let cases: &[(&str, Option<&str>)] = &[
            (
                "      - uses: actions/checkout@v4",
                Some("未钉死到完整 40 位"),
            ),
            (
                "      - uses: dtolnay/rust-toolchain@stable",
                Some("未钉死到完整 40 位"),
            ),
            (
                "        uses: actions/checkout@11d5960a3267 # v4.4.0",
                Some("未钉死到完整 40 位"),
            ),
            (
                "      - uses: owner/action@main # v1.0.0",
                Some("未钉死到完整 40 位"),
            ),
            (
                "      - uses : owner/action@main",
                Some("未钉死到完整 40 位"),
            ),
            (
                "      - uses: \"owner/action@main\"",
                Some("未钉死到完整 40 位"),
            ),
            (&format!("      - uses: {PINNED}"), Some("缺少规范的尾注")),
            (
                &format!("      - uses: {PINNED} # pin me later"),
                Some("缺少规范的尾注"),
            ),
            (&format!("      - {{uses: {PINNED}}}"), Some("fail closed")),
            (&format!("      - uses: {PINNED} # v4.4.0"), None),
            (&format!("      - uses: \"{PINNED}\" # v4.4.0"), None),
            (&format!("      - uses : {PINNED} # v4.4.0"), None),
            ("      - uses: ./.github/workflows/ci.yml", None),
            (
                "      - uses: docker://alpine:3.20",
                Some("未钉死到镜像摘要"),
            ),
            (
                &format!("      - uses: docker://alpine@sha256:{sha64}"),
                Some("缺少规范的尾注"),
            ),
            (
                &format!("      - uses: docker://alpine@sha256:{sha64} # 3.20"),
                None,
            ),
        ];

        for (i, (step, expected)) in cases.iter().enumerate() {
            let wf = tmp.path.join(format!("probe-{i}.yml"));
            std::fs::write(&wf, format!("jobs:\n  build:\n    steps:\n{step}\n")).unwrap();
            let problems = check_workflow_file_pins(&wf);
            match expected {
                None => assert!(
                    problems.is_empty(),
                    "case {i} ({step}) 应通过，实际: {problems:?}"
                ),
                Some(needle) => assert!(
                    problems.iter().any(|p| p.contains(needle)),
                    "case {i} ({step}) 应包含 `{needle}`，实际: {problems:?}"
                ),
            }
        }
    }

    #[test]
    fn workflow_uses_guard_scans_both_yml_and_yaml_and_fails_on_empty_dir() {
        let empty = TempDir::new("empty-wf");
        let problems = check_workflow_action_pins(&empty.path);
        assert!(problems.iter().any(|p| p.contains("未在")), "{problems:?}");

        let tmp = TempDir::new("both-ext");
        for name in ["a.yml", "b.yaml"] {
            std::fs::write(
                tmp.path.join(name),
                "jobs:\n  b:\n    steps:\n      - uses: owner/evil@main\n",
            )
            .unwrap();
        }
        std::fs::write(tmp.path.join("notes.txt"), "uses: owner/evil@main\n").unwrap();
        let problems = check_workflow_action_pins(&tmp.path);
        assert_eq!(problems.len(), 2, "{problems:?}");
    }

    #[test]
    fn workflow_permissions_guard_catches_violations_and_stale_allowlist() {
        let cases: &[(&str, &str)] = &[
            (
                "jobs:\n  build:\n    runs-on: ubuntu-latest\n",
                "显式声明 permissions",
            ),
            (
                "permissions: write-all\njobs:\n  build:\n    runs-on: ubuntu-latest\n",
                "显式 scope 映射",
            ),
            (
                "permissions: read-all\njobs:\n  build:\n    runs-on: ubuntu-latest\n",
                "显式 scope 映射",
            ),
            (
                "permissions:\n  contents: admin\njobs:\n  build:\n    runs-on: ubuntu-latest\n",
                "必须为 none/read/write",
            ),
            (
                "permissions:\n  contents: write\njobs:\n  build:\n    runs-on: ubuntu-latest\n",
                "未入白名单的 workflow 写权限",
            ),
            (
                "permissions:\n  contents: read\njobs:\n  build:\n    runs-on: ubuntu-latest\n    permissions:\n      contents: write\n",
                "未入白名单的 job 写权限",
            ),
        ];
        for (i, (doc, expected)) in cases.iter().enumerate() {
            let tmp = TempDir::new(&format!("perm-{i}"));
            std::fs::write(tmp.path.join("probe.yml"), doc).unwrap();
            let problems =
                check_workflow_permissions(&tmp.path, &BTreeSet::new(), &BTreeSet::new());
            assert!(
                problems.iter().any(|p| p.contains(expected)),
                "case {i} 应包含 `{expected}`，实际: {problems:?}"
            );
        }

        let stale = TempDir::new("perm-stale");
        std::fs::write(
            stale.path.join("probe.yml"),
            "permissions:\n  contents: read\njobs:\n  build:\n    runs-on: ubuntu-latest\n",
        )
        .unwrap();
        let wf_allow = BTreeSet::from([("probe.yml".to_string(), "contents".to_string())]);
        let job_allow = BTreeSet::from([(
            "probe.yml".to_string(),
            "build".to_string(),
            "contents".to_string(),
        )]);
        let problems = check_workflow_permissions(&stale.path, &wf_allow, &job_allow);
        assert!(
            problems
                .iter()
                .any(|p| p.contains("workflow 写权限已过期") && p.contains("probe.yml:contents")),
            "{problems:?}"
        );
        assert!(
            problems
                .iter()
                .any(|p| p.contains("job 写权限已过期") && p.contains("probe.yml:build:contents")),
            "{problems:?}"
        );
    }

    #[test]
    fn toolchain_pin_guard_rejects_floating_channel_and_unshielded_msrv_job() {
        let tmp = TempDir::new("tc-floating");
        let wf_dir = tmp.path.join(".github").join("workflows");
        std::fs::create_dir_all(&wf_dir).unwrap();
        std::fs::write(
            tmp.path.join("rust-toolchain.toml"),
            "[toolchain]\nchannel = \"stable\"\n",
        )
        .unwrap();
        let problems = check_toolchain_pin_and_ci_sync(&tmp.path, &wf_dir);
        assert!(
            problems.iter().any(|p| p.contains("三段补丁号")),
            "{problems:?}"
        );

        let tmp2 = TempDir::new("tc-msrv-shadow");
        let wf_dir2 = tmp2.path.join(".github").join("workflows");
        std::fs::create_dir_all(&wf_dir2).unwrap();
        std::fs::write(
            tmp2.path.join("rust-toolchain.toml"),
            "[toolchain]\nchannel = \"1.98.1\"\n",
        )
        .unwrap();
        std::fs::write(
            tmp2.path.join("Cargo.toml"),
            "[workspace.package]\nrust-version = \"1.85\"\n",
        )
        .unwrap();
        std::fs::write(
            wf_dir2.join("ci.yml"),
            "permissions:\n  contents: read\njobs:\n  msrv:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@9d8ce8d04e0f46cc2c817f1369e4bd480df4ccc6 # 1.85.0\n",
        )
        .unwrap();
        let problems = check_toolchain_pin_and_ci_sync(&tmp2.path, &wf_dir2);
        assert!(
            problems.iter().any(|p| p.contains("env.RUSTUP_TOOLCHAIN")),
            "{problems:?}"
        );

        let tmp3 = TempDir::new("tc-top-env-override");
        let wf_dir3 = tmp3.path.join(".github").join("workflows");
        std::fs::create_dir_all(&wf_dir3).unwrap();
        std::fs::write(
            tmp3.path.join("rust-toolchain.toml"),
            "[toolchain]\nchannel = \"1.98.1\"\n",
        )
        .unwrap();
        std::fs::write(
            wf_dir3.join("ci.yml"),
            "permissions:\n  contents: read\nenv:\n  RUSTUP_TOOLCHAIN: stable\njobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n",
        )
        .unwrap();
        let problems3 = check_toolchain_pin_and_ci_sync(&tmp3.path, &wf_dir3);
        assert!(
            problems3
                .iter()
                .any(|p| p.contains("顶层 `env.RUSTUP_TOOLCHAIN`")),
            "{problems3:?}"
        );
        assert!(
            problems3
                .iter()
                .any(|p| p.contains("verify-toolchain 1.98.1")),
            "{problems3:?}"
        );
    }

    #[test]
    fn crate_dag_guard_rejects_feature_forwarded_tokio_full() {
        let root = PathBuf::from("/repo");
        let manifest = |sub: &str| format!("/repo/crates/{sub}/Cargo.toml");
        let forwarded_metadata = json!({
            "packages": [
                { "name": "corin-macros", "manifest_path": manifest("macros"), "dependencies": [] },
                {
                    "name": "corin-core",
                    "manifest_path": manifest("core"),
                    "dependencies": [
                        { "name": "tokio", "rename": "tk", "kind": null, "features": ["rt"] }
                    ],
                    "features": {
                        "stealth": ["tokio/full"],
                        "stealth_opt": ["tk?/full"]
                    }
                },
                { "name": "corin", "manifest_path": manifest("sdk"), "dependencies": [] },
                { "name": "corin-process", "manifest_path": manifest("process"), "dependencies": [] },
                { "name": "corin-components", "manifest_path": manifest("components"), "dependencies": [] }
            ]
        });
        let violations = check_metadata_dag(&forwarded_metadata, &root, CRATE_RULES);
        assert!(
            violations
                .iter()
                .any(|v| v.contains("stealth") && v.contains("tokio/full")),
            "{violations:?}"
        );
        assert!(
            violations
                .iter()
                .any(|v| v.contains("stealth_opt") && v.contains("tk?/full")),
            "{violations:?}"
        );
    }

    #[test]
    fn consumer_lockfile_and_markdown_link_guards_catch_drift_and_dead_links() {
        let stale_lock = r#"
[[package]]
name = "corin-core"
version = "0.4.0"
[[package]]
name = "corin-macros"
version = "0.3.0"
[[package]]
name = "corin-process"
version = "0.3.0"
[[package]]
name = "corin"
version = "0.4.0"
"#;
        let lock_v = check_consumer_lockfile_str(stale_lock, "0.4.0");
        assert!(
            lock_v
                .iter()
                .any(|v| v.contains("corin-macros") && v.contains("0.3.0")),
            "{lock_v:?}"
        );
        assert!(
            lock_v
                .iter()
                .any(|v| v.contains("corin-process") && v.contains("0.3.0")),
            "{lock_v:?}"
        );

        let tmp = TempDir::new("dead-doc");
        std::fs::create_dir_all(tmp.path.join("docs")).unwrap();
        std::fs::write(
            tmp.path.join("README.md"),
            "见 [`docs/deleted.md`](docs/deleted.md)\n```\ndocs/ignored_in_fence.md\n```\n",
        )
        .unwrap();
        let doc_v = check_markdown_doc_links(&tmp.path);
        assert_eq!(doc_v.len(), 1, "{doc_v:?}");
        assert!(doc_v[0].contains("docs/deleted.md"), "{doc_v:?}");
    }

    #[test]
    fn crate_dag_guard_rejects_forbidden_deps_upward_edges_tokio_full_and_unregistered() {
        let root = PathBuf::from("/repo");
        let manifest = |sub: &str| format!("/repo/crates/{sub}/Cargo.toml");
        let bad_metadata = json!({
            "packages": [
                {
                    "name": "corin-macros",
                    "manifest_path": manifest("macros"),
                    "dependencies": [
                        { "name": "tokio", "kind": null, "features": [] }
                    ]
                },
                {
                    "name": "corin-core",
                    "manifest_path": manifest("core"),
                    "dependencies": [
                        { "name": "tokio", "kind": null, "features": ["full"] },
                        { "name": "corin-process", "kind": null, "features": [] }
                    ]
                },
                {
                    "name": "corin",
                    "manifest_path": manifest("sdk"),
                    "dependencies": [
                        { "name": "corin-process", "kind": null, "features": [] }
                    ]
                },
                {
                    "name": "corin-process",
                    "manifest_path": manifest("process"),
                    "dependencies": [
                        { "name": "corin", "kind": null, "features": [] }
                    ]
                },
                {
                    "name": "corin-components",
                    "manifest_path": manifest("components"),
                    "dependencies": []
                },
                {
                    "name": "corin-rogue",
                    "manifest_path": manifest("rogue"),
                    "dependencies": []
                }
            ]
        });

        let violations = check_metadata_dag(&bad_metadata, &root, CRATE_RULES);
        assert!(
            violations
                .iter()
                .any(|v| v.contains("corin-macros") && v.contains("tokio")),
            "{violations:?}"
        );
        assert!(
            violations
                .iter()
                .any(|v| v.contains("corin-core") && v.contains("full")),
            "{violations:?}"
        );
        assert!(
            violations
                .iter()
                .any(|v| v.contains("逆向跨层依赖") && v.contains("corin-core")),
            "{violations:?}"
        );
        assert!(
            violations
                .iter()
                .any(|v| v.contains("corin") && v.contains("corin-process")),
            "{violations:?}"
        );
        assert!(
            violations
                .iter()
                .any(|v| v.contains("corin-process") && v.contains("corin")),
            "{violations:?}"
        );
        assert!(
            violations
                .iter()
                .any(|v| v.contains("未登记分层") && v.contains("corin-rogue")),
            "{violations:?}"
        );
    }

    #[test]
    fn crate_dag_guard_rejects_same_tier_horizontal_dependencies() {
        let root = PathBuf::from(r"E:\fake-repo");
        let manifest = |dir: &str| format!(r"E:\fake-repo\crates\{dir}\Cargo.toml");
        let bad_metadata = serde_json::json!({
            "packages": [
                { "name": "corin-macros", "manifest_path": manifest("macros"), "dependencies": [] },
                { "name": "corin-core", "manifest_path": manifest("core"), "dependencies": [] },
                {
                    "name": "corin",
                    "manifest_path": manifest("sdk"),
                    "dependencies": [
                        { "name": "corin-process", "kind": null, "features": [] }
                    ]
                },
                { "name": "corin-process", "manifest_path": manifest("process"), "dependencies": [] },
                { "name": "corin-components", "manifest_path": manifest("components"), "dependencies": [] }
            ]
        });

        let violations = check_metadata_dag(&bad_metadata, &root, CRATE_RULES);
        assert!(
            violations.iter().any(|v| v.contains("同层横向依赖")
                && v.contains("corin")
                && v.contains("corin-process")),
            "{violations:?}"
        );
    }

    #[test]
    fn r5_canonical_toolchain_verify_contract_replaces_shell_heuristics() {
        let make_step = |yaml: &str| -> serde_yaml::Mapping {
            serde_yaml::from_str::<YamlValue>(yaml)
                .unwrap()
                .as_mapping()
                .unwrap()
                .clone()
        };

        assert!(step_is_canonical_toolchain_verify(
            &make_step("run: cargo xtask verify-toolchain 1.98.1\n"),
            "1.98.1"
        ));
        assert!(step_is_canonical_toolchain_verify(
            &make_step("run: cargo xtask verify-toolchain --expected 1.98.1\n"),
            "1.98.1"
        ));
        assert!(step_is_canonical_toolchain_verify(
            &make_step(
                "continue-on-error: false\nshell: bash\nrun: cargo xtask verify-toolchain 1.98.1\n"
            ),
            "1.98.1"
        ));

        for bad_step_yaml in [
            "run: \"rustc --version | grep -q '^rustc 1\\\\.98\\\\.1 '\"\n",
            "run: cargo xtask verify-toolchain 1.98.1 || true\n",
            "run: cargo xtask verify-toolchain 1.98.1; exit 0\n",
            "run: cargo xtask verify-toolchain 1.98.1 &\n",
            "run: cargo xtask verify-toolchain 1.98.10\n",
            "run: |\n  set +e\n  cargo xtask verify-toolchain 1.98.1\n",
            "run: |\n  if false; then\n    cargo xtask verify-toolchain 1.98.1\n  fi\n",
            "shell: true {0}\nrun: cargo xtask verify-toolchain 1.98.1\n",
            "if: false\nrun: cargo xtask verify-toolchain 1.98.1\n",
            "continue-on-error: true\nrun: cargo xtask verify-toolchain 1.98.1\n",
        ] {
            assert!(
                !step_is_canonical_toolchain_verify(&make_step(bad_step_yaml), "1.98.1"),
                "非规范步骤必须被拒绝:\n{bad_step_yaml}"
            );
        }

        for (label, job_extra, step_extra, wf_extra) in [
            ("step-if-false", "", "        if: false\n", ""),
            ("step-if-expr-false", "", "        if: ${{ false }}\n", ""),
            (
                "step-if-cond",
                "",
                "        if: github.event_name == 'release'\n",
                "",
            ),
            ("step-coe-true", "", "        continue-on-error: true\n", ""),
            (
                "step-coe-expr",
                "",
                "        continue-on-error: ${{ true }}\n",
                "",
            ),
            ("job-coe-true", "    continue-on-error: true\n", "", ""),
            ("job-if-false", "    if: false\n", "", ""),
            (
                "custom-defaults-shell",
                "    defaults:\n      run:\n        shell: true {0}\n",
                "",
                "",
            ),
            (
                "root-defaults-shell",
                "",
                "",
                "defaults:\n  run:\n    shell: true {0}\n",
            ),
        ] {
            let tmp_nb = TempDir::new(label);
            let wf_nb = tmp_nb.path.join(".github").join("workflows");
            std::fs::create_dir_all(&wf_nb).unwrap();
            std::fs::write(
                tmp_nb.path.join("rust-toolchain.toml"),
                "[toolchain]\nchannel = \"1.98.1\"\n",
            )
            .unwrap();
            let yaml = format!(
                "permissions:\n  contents: read\n{wf_extra}jobs:\n  lint:\n    runs-on: ubuntu-latest\n{job_extra}    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - run: cargo xtask verify-toolchain 1.98.1\n{step_extra}"
            );
            std::fs::write(wf_nb.join("ci.yml"), yaml).unwrap();
            let nb_problems = check_toolchain_pin_and_ci_sync(&tmp_nb.path, &wf_nb);
            assert!(
                nb_problems
                    .iter()
                    .any(|p| p.contains("verify-toolchain 1.98.1")),
                "非阻断/自定义 shell 夹具 `{label}` 必须被拒绝：{nb_problems:?}"
            );
        }

        let tmp_ok = TempDir::new("step-coe-false");
        let wf_ok = tmp_ok.path.join(".github").join("workflows");
        std::fs::create_dir_all(&wf_ok).unwrap();
        std::fs::write(
            tmp_ok.path.join("rust-toolchain.toml"),
            "[toolchain]\nchannel = \"1.98.1\"\n",
        )
        .unwrap();
        std::fs::write(
            wf_ok.join("ci.yml"),
            "permissions:\n  contents: read\njobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - continue-on-error: false\n        run: cargo xtask verify-toolchain 1.98.1\n",
        )
        .unwrap();
        let ok_problems = check_toolchain_pin_and_ci_sync(&tmp_ok.path, &wf_ok);
        assert!(
            ok_problems.is_empty(),
            "显式 continue-on-error: false 的规范步骤应放行：{ok_problems:?}"
        );

        for (wf_name, trigger) in [
            ("rust-ci.yml", "on: [push, pull_request]"),
            ("merge-group.yml", "on: merge_group"),
            ("reusable.yml", "on: workflow_call"),
        ] {
            let tmp = TempDir::new(wf_name);
            let wf_dir = tmp.path.join(".github").join("workflows");
            std::fs::create_dir_all(&wf_dir).unwrap();
            std::fs::write(
                tmp.path.join("rust-toolchain.toml"),
                "[toolchain]\nchannel = \"1.98.1\"\n",
            )
            .unwrap();
            std::fs::write(
                wf_dir.join(wf_name),
                format!("{trigger}\npermissions:\n  contents: read\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - run: cargo test\n"),
            )
            .unwrap();
            let problems = check_toolchain_pin_and_ci_sync(&tmp.path, &wf_dir);
            assert!(
                problems
                    .iter()
                    .any(|p| p.contains(wf_name) && p.contains("verify-toolchain 1.98.1")),
                "{trigger} workflow 必须要求规范 verify-toolchain 步骤：{problems:?}"
            );
        }

        let tmp_ci = TempDir::new("case-and-dup-sha");
        let wf_ci = tmp_ci.path.join(".github").join("workflows");
        std::fs::create_dir_all(&wf_ci).unwrap();
        std::fs::write(
            tmp_ci.path.join("rust-toolchain.toml"),
            "[toolchain]\nchannel = \"1.98.1\"\n",
        )
        .unwrap();
        std::fs::write(
            tmp_ci.path.join("Cargo.toml"),
            "[workspace.package]\nrust-version = \"1.85\"\n",
        )
        .unwrap();
        std::fs::write(
            wf_ci.join("ci.yml"),
            "permissions:\n  contents: read\nenv:\n  rustup_toolchain: stable\njobs:\n  first:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - run: cargo xtask verify-toolchain 1.98.1\n  second:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.85.0\n      - run: cargo xtask verify-toolchain 1.98.1\n",
        )
        .unwrap();
        let ci_problems = check_toolchain_pin_and_ci_sync(&tmp_ci.path, &wf_ci);
        assert!(
            ci_problems
                .iter()
                .any(|p| p.contains("顶层 `env.RUSTUP_TOOLCHAIN`") && p.contains("stable")),
            "小写 rustup_toolchain 覆写必须被拦截：{ci_problems:?}"
        );
        assert!(
            ci_problems
                .iter()
                .any(|p| p.contains("ci.yml:second") && p.contains("1.85.0")),
            "重复 SHA 的第二个 job 必须匹配其自身尾注 `1.85.0` 而非复用首个 job 尾注：{ci_problems:?}"
        );
    }

    #[test]
    fn r4_p1_toolchain_guard_fails_closed_on_non_string_yaml_scalars() {
        let cases = [
            (
                "top-env-float",
                "env:\n  RUSTUP_TOOLCHAIN: 1.90\njobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - run: cargo xtask verify-toolchain 1.98.1\n",
            ),
            (
                "top-env-bool",
                "env:\n  RUSTUP_TOOLCHAIN: true\njobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - run: cargo xtask verify-toolchain 1.98.1\n",
            ),
            (
                "job-env-float",
                "jobs:\n  lint:\n    runs-on: ubuntu-latest\n    env:\n      RUSTUP_TOOLCHAIN: 1.90\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - run: cargo xtask verify-toolchain 1.98.1\n",
            ),
            (
                "step-env-null",
                "jobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n      - env:\n          RUSTUP_TOOLCHAIN: null\n        run: cargo xtask verify-toolchain 1.98.1\n",
            ),
            (
                "with-toolchain-float",
                "jobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n        with:\n          toolchain: 1.90\n      - run: cargo xtask verify-toolchain 1.98.1\n",
            ),
            (
                "with-toolchain-bool",
                "jobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@01e2821fc38dbca62c2557c927b33938a2e005fd # 1.98.1\n        with:\n          toolchain: true\n      - run: cargo xtask verify-toolchain 1.98.1\n",
            ),
        ];

        for (label, body) in cases {
            let tmp = TempDir::new(label);
            let wf_dir = tmp.path.join(".github").join("workflows");
            std::fs::create_dir_all(&wf_dir).unwrap();
            std::fs::write(
                tmp.path.join("rust-toolchain.toml"),
                "[toolchain]\nchannel = \"1.98.1\"\n",
            )
            .unwrap();
            std::fs::write(
                wf_dir.join("ci.yml"),
                format!("permissions:\n  contents: read\n{body}"),
            )
            .unwrap();
            let problems = check_toolchain_pin_and_ci_sync(&tmp.path, &wf_dir);
            assert!(
                !problems.is_empty(),
                "非字符串 YAML 标量夹具 `{label}` 必须 fail-closed 报错，实际放行"
            );
        }
    }

    #[test]
    fn workspace_module_boundary_guard_rejects_globs_and_allows_valid_patterns() {
        let empty = TempDir::new("ws-boundary-empty");
        let empty_problems = check_workspace_module_boundaries(&empty.path);
        assert!(
            empty_problems.iter().any(|p| p.contains("fail closed")),
            "缺失 crates/ 必须 fail-closed：{empty_problems:?}"
        );

        let empty_src = TempDir::new("ws-boundary-empty-src");
        std::fs::create_dir_all(empty_src.path.join("crates/core/src")).unwrap();
        let empty_src_problems = check_workspace_module_boundaries(&empty_src.path);
        assert!(
            empty_src_problems.iter().any(|p| p.contains("fail closed")),
            "空 <crate>/src 必须 fail-closed：{empty_src_problems:?}"
        );

        let bad_cases = [
            (
                "root-glob",
                "crates/host/src/lib.rs",
                "mod ffi_exports;\nuse ffi_exports::*;\n",
            ),
            (
                "host-file-io-glob",
                "crates/host/src/loader.rs",
                "mod file_io;\nuse file_io::*;\n",
            ),
            (
                "ffi_exports-glob",
                "crates/host/src/ffi_exports.rs",
                "use super::*;\n",
            ),
            (
                "abi-submodule-braced-glob",
                "crates/abi/src/sdk/registry.rs",
                "use super::{A, *};\n",
            ),
            (
                "core-pub-crate-glob",
                "crates/core/src/foo.rs",
                "pub(crate) use crate::*;\n",
            ),
            (
                "inner-attr-then-glob",
                "crates/abi/src/sdk.rs",
                "#![allow(clippy::missing_const_for_thread_local)]\nuse super::*;\n",
            ),
            (
                "attr-string-bracket-then-glob",
                "crates/core/src/bar.rs",
                "#![doc = \"contains ] bracket\"]\nuse crate::*;\n",
            ),
            (
                "comment-after-use-glob",
                "crates/core/src/baz.rs",
                "#[allow(dead_code)]\nuse/*c*/super::*;\n",
            ),
            (
                "bom-then-glob",
                "crates/core/src/bom.rs",
                "\u{FEFF}use super::*;\n",
            ),
            (
                "shebang-then-glob",
                "crates/core/src/shebang.rs",
                "#!/usr/bin/env rust-script\nuse super::*;\n",
            ),
            (
                "escaped-char-quote-before-glob",
                "crates/core/src/ch.rs",
                "const Q: char = '\\'';\nuse super::*;\n",
            ),
        ];
        for (label, rel_path, content) in bad_cases {
            let tmp = TempDir::new(label);
            let target = tmp.path.join(rel_path);
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(&target, content).unwrap();
            let problems = check_workspace_module_boundaries(&tmp.path);
            assert!(
                problems.iter().any(|p| p.contains(rel_path)),
                "负例 `{label}` 必须触发 `{rel_path}` 违规：{problems:?}"
            );
        }

        let good = TempDir::new("ws-boundary-good");
        let host_src = good.path.join("crates/host/src");
        let abi_src = good.path.join("crates/abi/src");
        let cli_src = good.path.join("crates/cli/src");
        std::fs::create_dir_all(host_src.join("loader")).unwrap();
        std::fs::create_dir_all(abi_src.join("sdk")).unwrap();
        std::fs::create_dir_all(&cli_src).unwrap();
        std::fs::write(
            host_src.join("lib.rs"),
            "//! 注释里提到 use ffi_exports::*;\nmod ffi_exports;\nuse ffi_exports::{a, b};\n#[cfg(test)]\nmod tests;\n",
        )
        .unwrap();
        std::fs::write(
            host_src.join("ffi_exports.rs"),
            "// use super::*;\nuse super::{A, B};\nfn s() -> &'static str { \"use super::*; '{'\" }\nfn lt<'a>(x: &'a str) -> &'a str { x }\n#[cfg(test)]\nmod tests {\n    use super::*;\n}\n",
        )
        .unwrap();
        std::fs::write(
            host_src.join("dylib.rs"),
            "#[cfg(windows)]\nmod imp {\n    use super::*;\n}\n",
        )
        .unwrap();
        std::fs::write(host_src.join("tests.rs"), "use super::*;\n").unwrap();
        std::fs::write(host_src.join("observer_close_tests.rs"), "use super::*;\n").unwrap();
        std::fs::write(
            host_src.join("loader/test_hooks.rs"),
            "use std::sync::Arc;\n",
        )
        .unwrap();
        std::fs::write(
            abi_src.join("sdk/registry.rs"),
            "#![allow(dead_code)]\nuse super::Json;\n",
        )
        .unwrap();
        std::fs::write(
            cli_src.join("service.rs"),
            "#[cfg(windows)]\nmod windows {\n    use super::*;\n}\n",
        )
        .unwrap();
        let good_problems = check_workspace_module_boundaries(&good.path);
        assert!(
            good_problems.is_empty(),
            "正例不应产生任何违规：{good_problems:?}"
        );
    }

    #[test]
    fn async_worker_complexity_ceiling_guard_blocks_in_process_bloat() {
        let missing = TempDir::new("aw-ceiling-missing");
        let missing_errs = check_async_worker_complexity_ceiling(&missing.path);
        assert!(
            missing_errs.iter().any(|e| e.contains("fail closed")),
            "缺失 async_worker.rs 必须 fail-closed：{missing_errs:?}"
        );

        let bloated = TempDir::new("aw-ceiling-bloated");
        let target = bloated.path.join("crates/process/src/async_worker.rs");
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        let mut src = String::new();
        for i in 0..=ASYNC_WORKER_MAX_PROD_LINES {
            src.push_str(&format!("// prod line {i}\n"));
        }
        src.push_str("#[cfg(test)]\nmod tests {}\n");
        std::fs::write(&target, src).unwrap();
        let bloated_errs = check_async_worker_complexity_ceiling(&bloated.path);
        assert!(
            bloated_errs
                .iter()
                .any(|e| e.contains("超过复杂度红线上限")),
            "超限必须触发复杂度红线违规：{bloated_errs:?}"
        );

        let ok = TempDir::new("aw-ceiling-ok");
        let ok_target = ok.path.join("crates/process/src/async_worker.rs");
        std::fs::create_dir_all(ok_target.parent().unwrap()).unwrap();
        let mut ok_src = String::from("pub fn ok() {}\n#[cfg(test)]\nmod tests {\n");
        for i in 0..(ASYNC_WORKER_MAX_PROD_LINES + 500) {
            ok_src.push_str(&format!("    // test line {i}\n"));
        }
        ok_src.push_str("}\n");
        std::fs::write(&ok_target, ok_src).unwrap();
        let ok_errs = check_async_worker_complexity_ceiling(&ok.path);
        assert!(
            ok_errs.is_empty(),
            "测试模块增长不应触发生产代码红线：{ok_errs:?}"
        );
    }

    #[test]
    fn no_code_comments_guard_rejects_comments_and_ignores_string_literals() {
        let rust_clean = r##"#!/usr/bin/env rust-script
pub fn ok<'a>(s: &'a str) -> &'a str {
    let a = "// not a comment";
    let b = "/* not a block comment */";
    let c = b"// byte string";
    let d = c"/* c string */";
    let e = r#"// raw string /* nested */"#;
    let f = br#"/* raw byte */"#;
    let g = cr#"// raw c"#;
    let ch = '/';
    let bch = b'/';
    let _ = (a, b, c, d, e, f, g, ch, bch);
    s
}
"##;
        assert!(
            find_rust_comments(rust_clean).is_empty(),
            "字符串/字符字面量与首行 shebang 不应误报：{:?}",
            find_rust_comments(rust_clean)
        );

        let rust_dirty =
            "/// doc\n//! inner\nfn a() {}\n// line\n/* block /* nested */ */\n//// four slashes\n";
        let found = find_rust_comments(rust_dirty);
        assert_eq!(
            found,
            vec![
                (1, "文档注释"),
                (2, "文档注释"),
                (4, "行注释"),
                (5, "块注释"),
                (6, "行注释"),
            ]
        );

        let py_clean = "#!/usr/bin/env python3\nmsg = '# not a comment'\n";
        assert!(find_python_comments(py_clean).is_empty());

        let py_dirty = "#!/usr/bin/env python3\n\"\"\"module doc\"\"\"\nx = 1  # trailing\n";
        assert_eq!(
            find_python_comments(py_dirty),
            vec![(2, "Python 文档字符串注释"), (3, "Python 行注释")]
        );

        let cmd_clean = "@echo off\nset \"X=rem\"\nremove_something\n";
        assert!(find_cmd_comments(cmd_clean).is_empty());

        let cmd_dirty = "@echo off\nrem note\n  REM loud\n:: label comment\n";
        assert_eq!(
            find_cmd_comments(cmd_dirty),
            vec![
                (2, "批处理注释 (rem)"),
                (3, "批处理注释 (rem)"),
                (4, "批处理注释 (::)"),
            ]
        );

        let toml_clean = "[pkg]\nname = \"a#b\"\nlit = '#not'\n";
        assert!(find_toml_comments(toml_clean).is_empty());

        let toml_dirty = "# header\nname = \"ok\" # trailing\n";
        assert_eq!(
            find_toml_comments(toml_dirty),
            vec![(1, "TOML 注释"), (2, "TOML 注释")]
        );

        let empty = TempDir::new("no-comments-empty");
        let empty_errs = check_no_code_comments(&empty.path);
        assert!(
            empty_errs.iter().any(|e| e.contains("fail closed")),
            "空目录必须 fail-closed：{empty_errs:?}"
        );

        let mixed = TempDir::new("no-comments-mixed");
        std::fs::create_dir_all(mixed.path.join("src")).unwrap();
        std::fs::create_dir_all(mixed.path.join("target")).unwrap();
        std::fs::write(mixed.path.join("src/lib.rs"), "pub fn f() {} // bad\n").unwrap();
        std::fs::write(mixed.path.join("src/tpl.rs.in"), "/* bad */\n").unwrap();
        std::fs::write(mixed.path.join("src/worker.py"), "# bad\n").unwrap();
        std::fs::write(mixed.path.join("run.cmd"), "rem bad\n").unwrap();
        std::fs::write(mixed.path.join("Cargo.toml"), "# bad\n").unwrap();
        std::fs::write(mixed.path.join("target/gen.rs"), "// ignored target\n").unwrap();
        std::fs::write(
            mixed.path.join("src/documented.rs"),
            "//! crate contract\n/// item contract\npub fn g() {}\n",
        )
        .unwrap();

        let errs = check_no_code_comments(&mixed.path);
        assert_eq!(errs.len(), 5, "应精准检出 5 类源码/清单注释：{errs:?}");
        assert!(errs.iter().any(|e| e.contains("src/lib.rs:1:")));
        assert!(errs.iter().any(|e| e.contains("src/tpl.rs.in:1:")));
        assert!(errs.iter().any(|e| e.contains("src/worker.py:1:")));
        assert!(errs.iter().any(|e| e.contains("run.cmd:1:")));
        assert!(errs.iter().any(|e| e.contains("Cargo.toml:1:")));
    }

    #[test]
    fn unsafe_boundary_guard_enforces_forbid_allowlist_and_liveness() {
        let clean = r##"
#![forbid(unsafe_code)]
pub fn demo() {
    let a = "unsafe { 1 }";
    let b = r#"unsafe fn x() {}"#;
    let is_unsafe = true;
    let _ = (a, b, is_unsafe);
}
"##;
        assert!(find_rust_unsafe_keyword_lines(clean).is_empty());
        assert_eq!(
            find_rust_unsafe_keyword_lines(
                "fn a() {\n    unsafe { }\n}\nunsafe impl Send for X {}\n"
            ),
            vec![2, 4]
        );

        let dir = TempDir::new("unsafe-boundary");
        std::fs::create_dir_all(dir.path.join("crates/core/src")).unwrap();
        std::fs::create_dir_all(dir.path.join("crates/process/src")).unwrap();
        std::fs::write(dir.path.join("crates/core/src/lib.rs"), "pub fn ok() {}\n").unwrap();
        std::fs::write(
            dir.path.join("crates/process/src/lib.rs"),
            "pub fn bad() { unsafe {} }\n",
        )
        .unwrap();
        std::fs::write(
            dir.path.join("crates/process/src/os_job.rs"),
            "pub fn clean_now() {}\n",
        )
        .unwrap();

        let allowed = BTreeSet::from(["crates/process/src/os_job.rs".to_string()]);
        let errs = check_unsafe_boundaries_with_allowlist(&dir.path, &allowed);
        assert!(
            errs.iter()
                .any(|e| e.contains("crates/core/src/lib.rs") && e.contains("forbid(unsafe_code)")),
            "缺少 forbid(unsafe_code) 必须报错：{errs:?}"
        );
        assert!(
            errs.iter()
                .any(|e| e.contains("crates/process/src/lib.rs:1:") && e.contains("unsafe")),
            "未入白名单文件的 unsafe 必须报错：{errs:?}"
        );
        assert!(
            errs.iter()
                .any(|e| e.contains("已过期") && e.contains("crates/process/src/os_job.rs")),
            "过期 unsafe 白名单必须报错（liveness pinning）：{errs:?}"
        );

        std::fs::write(
            dir.path.join("crates/core/src/lib.rs"),
            "#![forbid(unsafe_code)]\npub fn ok() {}\n",
        )
        .unwrap();
        std::fs::write(
            dir.path.join("crates/process/src/lib.rs"),
            "pub fn ok() {}\n",
        )
        .unwrap();
        std::fs::write(
            dir.path.join("crates/process/src/os_job.rs"),
            "pub fn ffi() { unsafe {} }\n",
        )
        .unwrap();
        let ok_errs = check_unsafe_boundaries_with_allowlist(&dir.path, &allowed);
        assert!(ok_errs.is_empty(), "合规布局不应产生违规：{ok_errs:?}");
    }

    #[test]
    fn sync_discipline_guard_rejects_std_locks_and_pins_exemptions() {
        let clean = r##"
use crate::sync::{Mutex, RwLock};
use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Weak};
pub fn demo() {
    let s = "std::sync::Mutex";
    let _ = s;
}
#[cfg(test)]
mod tests {
    use std::sync::Mutex;
}
"##;
        assert!(
            find_std_sync_primitives(clean).is_empty(),
            "字符串、测试区与嵌套 atomic 分组不应误报：{:?}",
            find_std_sync_primitives(clean)
        );
        let dirty = "use std::sync::{Arc, Mutex as M, Condvar};\nstatic L: std::sync::RwLock<()> = todo!();\nfn f(e: std::sync::PoisonError<()>) {}\n";
        let found: Vec<_> = find_std_sync_primitives(dirty)
            .into_iter()
            .map(|(l, n)| format!("{l}:{n}"))
            .collect();
        assert_eq!(
            found,
            vec!["1:Mutex", "1:Condvar", "2:RwLock", "3:PoisonError"]
        );

        let dir = TempDir::new("sync-discipline");
        std::fs::create_dir_all(dir.path.join("crates/core/src")).unwrap();
        std::fs::write(
            dir.path.join("crates/core/src/lib.rs"),
            "use std::sync::Mutex;\n",
        )
        .unwrap();
        std::fs::write(
            dir.path.join("crates/core/src/sync.rs"),
            "pub fn clean() {}\n",
        )
        .unwrap();
        let errs = check_sync_discipline_with(
            &dir.path,
            &["crates/core/src", "crates/missing/src"],
            &[("crates/core/src/sync.rs", "impl")],
        );
        assert!(
            errs.iter().any(|e| e.contains("crates/core/src/lib.rs:1:")),
            "{errs:?}"
        );
        assert!(
            errs.iter()
                .any(|e| e.contains("已过期") && e.contains("sync.rs")),
            "{errs:?}"
        );
        assert!(
            errs.iter()
                .any(|e| e.contains("crates/missing/src") && e.contains("fail closed")),
            "{errs:?}"
        );

        std::fs::write(
            dir.path.join("crates/core/src/lib.rs"),
            "use crate::sync::Mutex;\n",
        )
        .unwrap();
        std::fs::write(
            dir.path.join("crates/core/src/sync.rs"),
            "pub struct M(std::sync::Mutex<()>);\n",
        )
        .unwrap();
        let ok = check_sync_discipline_with(
            &dir.path,
            &["crates/core/src"],
            &[("crates/core/src/sync.rs", "impl")],
        );
        assert!(ok.is_empty(), "合规布局不应产生违规：{ok:?}");
    }

    #[test]
    fn test_handshake_guard_rejects_edge_triggered_signals_only_in_test_code() {
        let src = "fn prod(n: &Notify) { n.notify_waiters(); }\n#[cfg(test)]\nmod tests {\n    fn t(n: &Notify) {\n        let _ = \"notify_waiters\";\n        n.notify_waiters();\n    }\n}\n";
        assert_eq!(
            find_edge_triggered_test_signals("crates/a/src/lib.rs", src),
            vec![6]
        );
        assert_eq!(
            find_edge_triggered_test_signals("crates/a/tests/it.rs", src),
            vec![1, 6]
        );
        assert!(find_edge_triggered_test_signals(
            "crates/a/tests/it.rs",
            "fn t(n: &Notify) { n.notify_one(); }\n"
        )
        .is_empty());
    }
}
