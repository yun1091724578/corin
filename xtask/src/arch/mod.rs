mod dag;
mod guards;
mod lex;
#[cfg(test)]
mod tests;
mod workflows;

use dag::{check_consumer_lockfile_sync, check_markdown_doc_links, check_workspace_crate_dag};
use guards::{
    check_crate_root_rustdoc, check_foreign_boundary, check_no_code_comments,
    check_sync_discipline, check_test_handshakes, check_unsafe_boundaries,
    check_workspace_module_boundaries,
};
use lex::collect_rs_files;
use workflows::{
    check_toolchain_pin_and_ci_sync, check_workflow_action_pins, check_workflow_permissions,
};

use std::collections::BTreeSet;
use std::path::Path;

pub(super) const WORKFLOW_WRITE_GRANTS: &[(&str, &str)] = &[("nightly-soak.yml", "contents")];

pub(super) const JOB_WRITE_GRANTS: &[(&str, &str, &str)] = &[];

pub(super) const UNSAFE_ALLOWED_CRATE_SRC_FILES: &[&str] = &[
    "crates/process/src/os_job.rs",
    "crates/process/src/sandbox.rs",
    "crates/sandbox/src/windows.rs",
    "crates/sandbox/src/linux.rs",
];

pub(super) const ASYNC_WORKER_MAX_PROD_LINES: usize = 1850;

pub(super) const FILE_MAX_PROD_LINES: usize = 1200;

pub(super) const FILE_MAX_TOTAL_LINES: usize = 2500;

pub(super) const FILE_SIZE_SCOPES: &[&str] = &["crates", "xtask/src", "examples"];

pub(super) const RUSTDOC_COMMENT_KIND: &str = "文档注释";

pub(super) const SYNC_DISCIPLINE_SRC_DIRS: &[&str] = &[
    "crates/core/src",
    "crates/components/src",
    "crates/process/src",
    "crates/sandbox/src",
    "crates/rsi/src",
    "crates/sdk/src",
];

pub(super) const SYNC_DISCIPLINE_FORBIDDEN: &[&str] =
    &["Mutex", "RwLock", "Condvar", "PoisonError"];

pub(super) const SYNC_DISCIPLINE_EXEMPT_FILES: &[(&str, &str)] = &[
    ("crates/core/src/sync.rs", "同步原语纪律自身的实现"),
    (
        "crates/core/src/trace_tests.rs",
        "仅经 `#[cfg(test)]` 挂载的测试模块",
    ),
    (
        "crates/process/src/async_worker/mod.rs",
        "T3 worker 侧可脱离 corin-core 编译；毒化即进程级故障，由 WorkerSupervisor 回收重建（ADR 0016）",
    ),
    (
        "crates/process/src/async_worker/runtime.rs",
        "T3 worker 侧可脱离 corin-core 编译；毒化即进程级故障，由 WorkerSupervisor 回收重建（ADR 0016）",
    ),
];

#[derive(Debug, Clone, Copy)]
pub(super) struct CrateRule {
    name: &'static str,
    tier: u8,
    forbidden_deps: &'static [&'static str],
    forbidden_tokio_features: &'static [&'static str],
}

pub(super) const CRATE_RULES: &[CrateRule] = &[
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
        name: "corin-sandbox",
        tier: 3,
        forbidden_deps: &["corin", "corin-core", "corin-macros", "tokio", "reqwest"],
        forbidden_tokio_features: &["full"],
    },
    CrateRule {
        name: "corin-components",
        tier: 3,
        forbidden_deps: &["reqwest", "corin-rsi"],
        forbidden_tokio_features: &["full"],
    },
    CrateRule {
        name: "corin-rsi",
        tier: 3,
        forbidden_deps: &["reqwest", "corin-components", "corin", "corin-macros"],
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
    violations.extend(check_file_size_ceiling(repo_root));
    violations.extend(check_no_code_comments(repo_root));
    violations.extend(check_crate_root_rustdoc(repo_root));
    violations.extend(check_sync_discipline(repo_root));
    violations.extend(check_foreign_boundary(repo_root));
    violations.extend(check_test_handshakes(repo_root));
    violations
}

pub(super) fn prod_line_count(text: &str) -> usize {
    let lines: Vec<&str> = text.lines().collect();
    let mut count = 0usize;
    for (idx, line) in lines.iter().enumerate() {
        if line.trim_start().starts_with("#[cfg(test)]") {
            let next = lines.get(idx + 1).map(|l| l.trim()).unwrap_or("");
            if !next.ends_with(';') {
                break;
            }
        }
        count += 1;
    }
    count
}

pub(super) fn check_async_worker_complexity_ceiling(repo_root: &Path) -> Vec<String> {
    let rel = "crates/process/src/async_worker";
    let file = repo_root.join(format!("{rel}.rs"));
    let dir = repo_root.join(rel);
    let mut sources = Vec::new();
    if let Ok(text) = std::fs::read_to_string(&file) {
        sources.push((format!("{rel}.rs"), text));
    }
    if dir.is_dir() {
        let (files, errors) = collect_rs_files(&dir);
        if !errors.is_empty() {
            return errors;
        }
        for path in files {
            let rel_path = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            if rel_path.ends_with("/tests.rs") || rel_path.contains("/tests/") {
                continue;
            }
            match std::fs::read_to_string(&path) {
                Ok(text) => sources.push((path.display().to_string(), text)),
                Err(err) => {
                    return vec![format!(
                        "无法读取 `{}`（fail closed）: {err}",
                        path.display()
                    )]
                }
            }
        }
    }
    if sources.is_empty() {
        return vec![format!(
            "缺少 `{rel}.rs` 或 `{rel}/`，无法校验 T3 async_worker 复杂度红线（fail closed）"
        )];
    }
    let prod_lines: usize = sources.iter().map(|(_, text)| prod_line_count(text)).sum();
    if prod_lines > ASYNC_WORKER_MAX_PROD_LINES {
        vec![format!(
            "`{rel}` 模块生产代码合计 {prod_lines} 行，超过复杂度红线上限 {ASYNC_WORKER_MAX_PROD_LINES} 行（ADR 0001 §3.5：禁止继续在 T3 worker 内部堆叠进程内防御状态机，非协作/写死故障应交由 OS 进程边界强杀与重建；拆文件不改变合计）"
        )]
    } else {
        Vec::new()
    }
}

pub(crate) fn check_file_size_ceiling_with(
    repo_root: &Path,
    scopes: &[&str],
    max_prod: usize,
    max_total: usize,
) -> Vec<String> {
    let mut violations = Vec::new();
    for scope in scopes {
        let dir = repo_root.join(scope);
        if !dir.is_dir() {
            violations.push(format!(
                "文件体量红线：缺少受管目录 `{scope}`（fail closed）"
            ));
            continue;
        }
        let (files, errors) = collect_rs_files(&dir);
        violations.extend(errors);
        for path in files {
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            if !rel.split('/').any(|seg| seg == "src") {
                continue;
            }
            let text = match std::fs::read_to_string(&path) {
                Ok(text) => text,
                Err(err) => {
                    violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                    continue;
                }
            };
            let is_test_file =
                rel.ends_with("/tests.rs") || rel.ends_with("_tests.rs") || rel.contains("/tests/");
            let prod = if is_test_file {
                0
            } else {
                prod_line_count(&text)
            };
            let total = text.lines().count();
            if prod > max_prod {
                violations.push(format!(
                    "{rel}: 生产代码 {prod} 行，超过单文件红线 {max_prod} 行；按职责拆分为子模块"
                ));
            }
            if total > max_total {
                violations.push(format!(
                    "{rel}: 文件共 {total} 行，超过单文件总量红线 {max_total} 行；内联测试模块应移至独立文件"
                ));
            }
        }
    }
    violations
}

pub(super) fn check_file_size_ceiling(repo_root: &Path) -> Vec<String> {
    check_file_size_ceiling_with(
        repo_root,
        FILE_SIZE_SCOPES,
        FILE_MAX_PROD_LINES,
        FILE_MAX_TOTAL_LINES,
    )
}
