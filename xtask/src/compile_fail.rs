use std::path::{Path, PathBuf};
use std::process::Command;

struct CompileFailCase {
    name: &'static str,
    source: &'static str,
    expected_diagnostic_fragments: &'static [&'static str],
}

const POSITIVE_CONTROL_NAME: &str = "ok_control";

const POSITIVE_CONTROL_SOURCE: &str = r#"
#[corin::service(name = "probe_ok", version = 1, envelope = "object")]
pub trait ProbeOk {
    async fn ping(&self, who: String) -> Result<String, String>;
}

#[derive(Clone)]
struct ProbeOkImpl;

#[corin::service_impl]
impl ProbeOk for ProbeOkImpl {
    async fn ping(&self, who: String) -> Result<String, String> {
        Ok(who)
    }
}

#[corin::plugin]
#[derive(Clone)]
struct ProbePlugin;

impl ProbePlugin {
    async fn apply(
        &self,
        _ctx: ::corin::core::Ctx,
        _config: ::corin::core::Config,
    ) -> ::corin::core::Result<()> {
        Ok(())
    }
}

fn main() {
    let _app = corin_core::App::new();
    let _guard = corin_core::enter_call_span(1);
    let _ = ProbePlugin;
}
"#;

const COMPILE_FAIL_CASES: &[CompileFailCase] = &[
    CompileFailCase {
        name: "store_set_call_auth_hook_is_private",
        source: r#"
use corin_core::App;

fn main() {
    let app = App::new();
    app.root.store.set_call_auth_hook(None);
}
"#,
        expected_diagnostic_fragments: &["private"],
    },
    CompileFailCase {
        name: "store_add_call_auth_hook_is_private",
        source: r#"
use corin_core::App;
use std::sync::Arc;

fn main() {
    let app = App::new();
    let _ = app.root.store.add_call_auth_hook(Arc::new(|_, _, _| Ok(())));
}
"#,
        expected_diagnostic_fragments: &["private"],
    },
    CompileFailCase {
        name: "call_span_guard_is_not_send_across_await",
        source: r#"
fn assert_send<T: Send>(_: T) {}

fn main() {
    assert_send(async {
        let _guard = corin_core::enter_call_span(1);
        std::future::ready(()).await;
    });
}
"#,
        expected_diagnostic_fragments: &["Send"],
    },
    CompileFailCase {
        name: "plugin_macro_requires_inherent_apply",
        source: r#"
#[corin::plugin]
#[derive(Clone)]
struct MissingApply;

fn main() {}
"#,
        expected_diagnostic_fragments: &["apply"],
    },
    CompileFailCase {
        name: "service_macro_rejects_invalid_envelope",
        source: r#"
#[corin::service(envelope = "yaml")]
pub trait BadEnvelope {
    async fn ping(&self) -> Result<(), String>;
}

fn main() {}
"#,
        expected_diagnostic_fragments: &["envelope"],
    },
    CompileFailCase {
        name: "service_macro_rejects_multi_arg_flatten",
        source: r#"
#[corin::service(envelope = "object")]
pub trait BadFlatten {
    async fn run(&self, #[flatten] a: u32, b: u32) -> Result<(), String>;
}

fn main() {}
"#,
        expected_diagnostic_fragments: &["flatten"],
    },
    CompileFailCase {
        name: "service_macro_rejects_unannotated_stream_sink",
        source: r#"
#[corin::service(envelope = "object")]
pub trait BadStream {
    async fn events(&self, sink: ::corin::core::StreamSink) -> Result<(), String>;
}

fn main() {}
"#,
        expected_diagnostic_fragments: &["stream"],
    },
];

struct TempProbeDir {
    path: PathBuf,
}

impl TempProbeDir {
    fn create(label: &str) -> Result<Self, String> {
        let path =
            std::env::temp_dir().join(format!("corin-compile-fail-{label}-{}", std::process::id()));
        if path.exists() {
            std::fs::remove_dir_all(&path)
                .map_err(|err| format!("清理旧临时目录 {} 失败: {err}", path.display()))?;
        }
        std::fs::create_dir_all(path.join("src/bin"))
            .map_err(|err| format!("创建临时目录 {} 失败: {err}", path.display()))?;
        Ok(Self { path })
    }
}

impl Drop for TempProbeDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn toml_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn render_manifest(repo_root: &Path) -> String {
    let core_path = toml_path(&repo_root.join("crates/core"));
    let sdk_path = toml_path(&repo_root.join("crates/sdk"));
    format!(
        "[package]\n\
         name = \"corin-compile-fail-probe\"\n\
         version = \"0.0.0\"\n\
         edition = \"2021\"\n\
         publish = false\n\n\
         [workspace]\n\n\
         [dependencies]\n\
         corin-core = {{ path = \"{core_path}\" }}\n\
         corin = {{ path = \"{sdk_path}\" }}\n"
    )
}

fn run_check_bin(
    repo_root: &Path,
    manifest_path: &Path,
    bin_name: &str,
) -> Result<(bool, String), String> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut cmd = Command::new(&cargo);
    cmd.args([
        "check",
        "--manifest-path",
        &manifest_path.to_string_lossy(),
        "--bin",
        bin_name,
        "--offline",
        "--color",
        "never",
    ]);
    if std::env::var_os("CARGO_TARGET_DIR").is_none() {
        cmd.env("CARGO_TARGET_DIR", repo_root.join("target"));
    }
    let output = cmd
        .output()
        .map_err(|err| format!("执行 `{cargo} check --bin {bin_name}` 失败: {err}"))?;
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    Ok((output.status.success(), stderr))
}

pub fn check_repo(repo_root: &Path) -> Result<usize, Vec<String>> {
    if COMPILE_FAIL_CASES.is_empty() {
        return Err(vec![
            "未注册任何 compile-fail 负例（fail closed）".to_string()
        ]);
    }

    let probe = TempProbeDir::create("suite").map_err(|e| vec![e])?;
    let manifest_path = probe.path.join("Cargo.toml");
    std::fs::write(&manifest_path, render_manifest(repo_root))
        .map_err(|err| vec![format!("写入临时 Cargo.toml 失败: {err}")])?;

    let workspace_lock = repo_root.join("Cargo.lock");
    if workspace_lock.is_file() {
        std::fs::copy(&workspace_lock, probe.path.join("Cargo.lock"))
            .map_err(|err| vec![format!("复制 Cargo.lock 失败: {err}")])?;
    }

    let bin_dir = probe.path.join("src/bin");
    std::fs::write(
        bin_dir.join(format!("{POSITIVE_CONTROL_NAME}.rs")),
        POSITIVE_CONTROL_SOURCE,
    )
    .map_err(|err| vec![format!("写入正例探针失败: {err}")])?;

    for case in COMPILE_FAIL_CASES {
        std::fs::write(bin_dir.join(format!("{}.rs", case.name)), case.source)
            .map_err(|err| vec![format!("写入负例 `{}` 失败: {err}", case.name)])?;
    }

    let (ok_passed, ok_stderr) =
        run_check_bin(repo_root, &manifest_path, POSITIVE_CONTROL_NAME).map_err(|e| vec![e])?;
    if !ok_passed {
        return Err(vec![format!(
            "正例基线 `{POSITIVE_CONTROL_NAME}` 编译失败，拒绝采信任何负例结果（fail closed）：\n{ok_stderr}"
        )]);
    }

    let mut failures = Vec::new();
    for case in COMPILE_FAIL_CASES {
        match run_check_bin(repo_root, &manifest_path, case.name) {
            Err(err) => failures.push(err),
            Ok((true, _)) => failures.push(format!(
                "负例 `{}` 意外编译通过（应被编译器拒绝）",
                case.name
            )),
            Ok((false, stderr)) => {
                let lower = stderr.to_ascii_lowercase();
                let missing: Vec<&str> = case
                    .expected_diagnostic_fragments
                    .iter()
                    .copied()
                    .filter(|frag| !lower.contains(&frag.to_ascii_lowercase()))
                    .collect();
                if !missing.is_empty() {
                    failures.push(format!(
                        "负例 `{}` 虽编译失败但诊断不含预期关键词 {missing:?}，可能因无关语法/依赖错误失败：\n{stderr}",
                        case.name
                    ));
                }
            }
        }
    }

    if failures.is_empty() {
        Ok(COMPILE_FAIL_CASES.len())
    } else {
        Err(failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compile_fail_registry_has_unique_names_and_non_empty_diagnostics() {
        assert!(!COMPILE_FAIL_CASES.is_empty());
        let mut names = std::collections::BTreeSet::new();
        for case in COMPILE_FAIL_CASES {
            assert!(
                names.insert(case.name),
                "重复的 compile-fail 用例名：{}",
                case.name
            );
            assert!(
                !case.expected_diagnostic_fragments.is_empty(),
                "用例 `{}` 必须声明预期诊断关键词（fail closed）",
                case.name
            );
        }
    }
}
