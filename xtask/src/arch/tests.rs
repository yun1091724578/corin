use super::dag::*;
use super::guards::*;
use super::lex::*;
use super::workflows::*;
use super::*;
use serde_json::json;
use serde_yaml::Value as YamlValue;
use std::path::PathBuf;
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
        let problems = check_workflow_permissions(&tmp.path, &BTreeSet::new(), &BTreeSet::new());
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
fn file_size_ceiling_guard_limits_production_and_total_lines() {
    let dir = TempDir::new("file-size");
    std::fs::create_dir_all(dir.path.join("crates/a/src")).unwrap();
    std::fs::create_dir_all(dir.path.join("crates/a/tests")).unwrap();
    let prod: String = (0..11).map(|i| format!("fn f{i}() {{}}\n")).collect();
    std::fs::write(dir.path.join("crates/a/src/big.rs"), &prod).unwrap();
    let mut with_tests = String::from("fn ok() {}\n#[cfg(test)]\nmod tests {\n");
    with_tests.push_str(&"    fn t() {}\n".repeat(30));
    with_tests.push_str("}\n");
    std::fs::write(dir.path.join("crates/a/src/inline.rs"), &with_tests).unwrap();
    std::fs::write(dir.path.join("crates/a/tests/it.rs"), prod.repeat(10)).unwrap();
    let errs = check_file_size_ceiling_with(&dir.path, &["crates", "missing"], 10, 20);
    assert!(
        errs.iter()
            .any(|e| e.contains("crates/a/src/big.rs") && e.contains("生产代码 11 行")),
        "{errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.contains("crates/a/src/inline.rs") && e.contains("总量")),
        "{errs:?}"
    );
    assert!(
        !errs
            .iter()
            .any(|e| e.contains("inline.rs") && e.contains("生产代码")),
        "{errs:?}"
    );
    assert!(!errs.iter().any(|e| e.contains("tests/it.rs")), "{errs:?}");
    assert!(
        errs.iter()
            .any(|e| e.contains("missing") && e.contains("fail closed")),
        "{errs:?}"
    );
}

#[test]
fn async_worker_complexity_ceiling_counts_split_modules_together() {
    let dir = TempDir::new("aw-ceiling-split");
    let module = dir.path.join("crates/process/src/async_worker");
    std::fs::create_dir_all(&module).unwrap();
    let half = "fn x() {}\n".repeat(ASYNC_WORKER_MAX_PROD_LINES / 2 + 1);
    std::fs::write(module.join("mod.rs"), &half).unwrap();
    std::fs::write(module.join("io.rs"), &half).unwrap();
    std::fs::write(module.join("tests.rs"), "fn t() {}\n".repeat(5000)).unwrap();
    let errs = check_async_worker_complexity_ceiling(&dir.path);
    assert!(errs.iter().any(|e| e.contains("合计")), "{errs:?}");
    std::fs::write(module.join("io.rs"), "fn y() {}\n").unwrap();
    assert!(check_async_worker_complexity_ceiling(&dir.path).is_empty());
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
        find_rust_unsafe_keyword_lines("fn a() {\n    unsafe { }\n}\nunsafe impl Send for X {}\n"),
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
fn crate_root_rustdoc_guard_requires_inner_doc_on_every_library_crate() {
    let dir = TempDir::new("crate-rustdoc");
    std::fs::create_dir_all(dir.path.join("crates/a/src")).unwrap();
    std::fs::write(dir.path.join("crates/a/src/lib.rs"), "pub fn ok() {}\n").unwrap();
    let errs = check_crate_root_rustdoc(&dir.path);
    assert!(
        errs.iter()
            .any(|e| e.contains("crates/a/src/lib.rs") && e.contains("//!")),
        "{errs:?}"
    );
    std::fs::write(
        dir.path.join("crates/a/src/lib.rs"),
        "//! contract\npub fn ok() {}\n",
    )
    .unwrap();
    assert!(check_crate_root_rustdoc(&dir.path).is_empty());
}

#[test]
fn foreign_boundary_guard_rejects_raw_catch_unwind_in_kernel_production_code() {
    let src = "fn f() { let _ = crate::sync::catch_foreign(|| 1); }\nfn g() { let _ = std::panic::catch_unwind(|| 1); }\n#[cfg(test)]\nmod tests { fn t() { let _ = std::panic::catch_unwind(|| 1); } }\n";
    assert_eq!(find_raw_catch_unwind(src), vec![2]);
    assert!(find_raw_catch_unwind("fn f() { let s = \"catch_unwind\"; }\n").is_empty());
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

#[test]
fn crate_dag_includes_development_and_example_edges() {
    let root = PathBuf::from("/repo");
    let graph = serde_json::json!({"packages":[
        {"name":"corin-core","manifest_path":"/repo/crates/core/Cargo.toml","dependencies":[
            {"name":"corin","kind":"dev"},{"name":"demo","kind":"dev"}]},
        {"name":"corin","manifest_path":"/repo/crates/sdk/Cargo.toml","dependencies":[]},
        {"name":"demo","manifest_path":"/repo/examples/demo/Cargo.toml","dependencies":[
            {"name":"corin-core","kind":null}]}
    ]});
    let problems = check_metadata_dag(&graph, &root, CRATE_RULES);
    assert!(
        problems
            .iter()
            .any(|v| v.contains("逆向跨层依赖") && v.contains("corin-core")),
        "{problems:?}"
    );
    assert!(
        problems
            .iter()
            .any(|v| v.contains("依赖环") && v.contains("demo")),
        "{problems:?}"
    );
}
