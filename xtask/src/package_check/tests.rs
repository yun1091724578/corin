use super::helpers::*;
use super::*;

struct Tree {
    root: PathBuf,
    repo: PathBuf,
    unpacked: PathBuf,
    consumer: PathBuf,
}

impl Tree {
    fn new(label: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "corin-package-check-{label}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let repo = root.join("repo");
        let unpacked = root.join("unpacked");
        let consumer = root.join("consumer");
        fs::create_dir_all(repo.join("crates").join("core")).unwrap();
        fs::create_dir_all(unpacked.join("host")).unwrap();
        fs::create_dir_all(consumer.join("src")).unwrap();
        fs::write(consumer.join("src").join("main.rs"), b"fn main() {}\n").unwrap();
        Self {
            root,
            repo,
            unpacked,
            consumer,
        }
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn path_values_reads_every_path_key() {
    let values = path_values(
        "name = \"x\"\n[lib]\npath = \"src/lib.rs\"\n[dependencies.a]\npath = \"C:/x/y\"\n",
    );
    assert_eq!(values, vec!["src/lib.rs".to_string(), "C:/x/y".to_string()]);
}

#[test]
fn a_manifest_pointing_at_the_unpacked_artifacts_passes() {
    let tree = Tree::new("ok");
    let text = format!(
        "[dependencies]\nhost = {{ path = \"{}\" }}\n[lib]\npath = \"src/main.rs\"\n",
        toml_path(&tree.unpacked.join("host"))
    );
    assert!(
        assert_artifact_only("消费者", &text, &tree.consumer, &tree.unpacked, &tree.repo).is_ok()
    );
}

#[test]
fn a_manifest_pointing_at_the_repo_root_fails() {
    let tree = Tree::new("repo-path");
    let text = format!(
        "[dependencies]\nhost = {{ path = \"{}\" }}\n",
        toml_path(&tree.repo.join("crates").join("core"))
    );
    let error = assert_artifact_only("消费者", &text, &tree.consumer, &tree.unpacked, &tree.repo)
        .expect_err("指向仓库根的 path 必须判红");
    assert!(error.contains("仓库根路径"), "{error}");
}

#[test]
fn a_manifest_pointing_outside_the_unpacked_root_fails() {
    let tree = Tree::new("outside");
    let text = format!(
        "[dependencies]\nhost = {{ path = \"{}\" }}\n",
        toml_path(&tree.consumer.join("src"))
    );
    let error = assert_artifact_only("消费者", &text, &tree.consumer, &tree.unpacked, &tree.repo)
        .expect_err("解包目录之外的绝对 path 必须判红");
    assert!(error.contains("解包目录之外"), "{error}");
}

#[test]
fn a_relative_path_escaping_the_package_fails() {
    let tree = Tree::new("escape");
    let error = assert_artifact_only(
        "消费者",
        "[dependencies]\nhost = { path = \"../host\" }\n",
        &tree.consumer,
        &tree.unpacked,
        &tree.repo,
    )
    .expect_err("`..` 必须判红");
    assert!(error.contains("越出包目录"), "{error}");
}

#[test]
fn a_missing_relative_path_fails() {
    let tree = Tree::new("missing");
    let error = assert_artifact_only(
        "消费者",
        "[[test]]\nname = \"x\"\npath = \"tests/nope.rs\"\n",
        &tree.consumer,
        &tree.unpacked,
        &tree.repo,
    )
    .expect_err("不存在的相对 path 必须判红");
    assert!(error.contains("不存在"), "{error}");
}

#[test]
fn a_relative_source_path_fails_because_it_does_not_exist() {
    let tree = Tree::new("source-relative");
    let error = assert_artifact_only(
        "消费者",
        "[dependencies]\nhost = { path = \"crates/host\" }\n",
        &tree.consumer,
        &tree.unpacked,
        &tree.repo,
    )
    .expect_err("源码相对写法必须判红");
    assert!(error.contains("不存在"), "{error}");
}

#[test]
fn unpacked_version_reads_the_packaged_manifest() {
    let tree = Tree::new("version");
    let host = tree.unpacked.join("host");
    fs::write(
        host.join("Cargo.toml"),
        b"[package]\nname = \"corin-host\"\nversion = \"9.8.7\"\n",
    )
    .unwrap();
    assert_eq!(unpacked_version(&host).unwrap(), "9.8.7");
}

#[test]
fn a_root_inside_the_repo_is_rejected() {
    let tree = Tree::new("inside");
    let inside = tree.repo.join("target").join("package-check");
    let error = assert_outside_repo(&inside, &tree.repo).expect_err("仓库内的目录必须判红");
    assert!(error.contains("不能位于仓库内"), "{error}");
}

#[test]
fn a_root_below_a_dot_dot_component_is_rejected_before_any_io() {
    let tree = Tree::new("dotdot");
    let sneaky = tree.repo.join("..").join("package-check");
    let error = assert_outside_repo(&sneaky, &tree.repo).expect_err("`..` 必须直接判红");
    assert!(error.contains("不能含 `..`"), "{error}");
}

#[test]
fn a_sibling_root_is_accepted() {
    let tree = Tree::new("sibling");
    assert!(assert_outside_repo(&tree.consumer, &tree.repo).is_ok());
}

#[test]
#[cfg(windows)]
fn a_case_variant_of_a_repo_path_is_rejected() {
    let tree = Tree::new("case");
    let shout = PathBuf::from(tree.repo.to_string_lossy().to_uppercase())
        .join("target")
        .join("package-check");
    let error = assert_outside_repo(&shout, &tree.repo).expect_err("大小写变体必须判红");
    assert!(error.contains("不能位于仓库内"), "{error}");
}

#[test]
fn deepest_existing_ancestor_walks_up_to_the_nearest_directory() {
    let tree = Tree::new("ancestor");
    let target = tree.repo.join("a").join("b");
    fs::create_dir_all(&target).unwrap();
    let deep = target.join("c").join("d");
    assert_eq!(deepest_existing_ancestor(&deep), target);
    assert_eq!(deepest_existing_ancestor(&tree.repo), tree.repo);
}

#[test]
fn remove_owned_dir_refuses_a_foreign_directory() {
    let tree = Tree::new("foreign");
    fs::write(tree.root.join("keep.txt"), b"keep").unwrap();
    let error = remove_owned_dir(&tree.root).expect_err("外来目录必须拒绝");
    assert!(error.contains("拒绝清空"), "{error}");
    assert!(
        tree.root.join("keep.txt").exists(),
        "拒绝的目录必须原样保留"
    );
}

#[test]
fn remove_owned_dir_deletes_a_marked_directory() {
    let tree = Tree::new("marked");
    write_marker(&tree.root).unwrap();
    assert!(matches!(
        remove_owned_dir(&tree.root),
        Ok(RemoveOutcome::Removed)
    ));
    assert!(!tree.root.exists(), "带标记的目录必须被删掉");
}

#[test]
fn remove_owned_dir_deletes_an_empty_directory_and_tolerates_a_missing_one() {
    let tree = Tree::new("empty");
    let empty = tree.root.join("empty");
    fs::create_dir_all(&empty).unwrap();
    assert!(matches!(
        remove_owned_dir(&empty),
        Ok(RemoveOutcome::Removed)
    ));
    assert!(!empty.exists());
    assert!(matches!(
        remove_owned_dir(&empty),
        Ok(RemoveOutcome::Absent)
    ));
}

#[test]
fn fresh_crates_have_a_two_second_slack() {
    assert_eq!(FRESHNESS_SLACK, Duration::from_secs(2));
}

#[test]
fn a_crate_from_before_the_packaging_start_is_stale() {
    let now = SystemTime::now();
    assert!(
        !is_fresh(now - Duration::from_secs(60), now),
        "旧产物必须判旧"
    );
    assert!(is_fresh(now, now), "刚写的产物必须判新");
    assert!(is_fresh(now - Duration::from_millis(500), now));
}

#[test]
fn package_lists_are_derived_from_one_table() {
    assert_eq!(ALL_PACKAGES.len(), 4);
    assert_eq!(
        HEAD_PACKAGES.len() + TAIL_PACKAGES.len(),
        ALL_PACKAGES.len()
    );
    for package in TAIL_PACKAGES {
        assert!(!HEAD_PACKAGES.contains(package));
    }
    for package in CONSUMER_PACKAGES {
        assert!(
            ALL_PACKAGES.contains(package),
            "{package} 不在 ALL_PACKAGES 里"
        );
    }
    assert_eq!(
        CONSUMER_PACKAGES,
        &[CORE_PACKAGE, MACROS_PACKAGE, PROCESS_PACKAGE, SDK_PACKAGE][..]
    );
}

#[test]
fn consumer_exe_lives_under_the_root_target_dir() {
    let tree = Tree::new("exe");
    let exe = consumer_exe(&tree.root);
    assert!(
        exe.starts_with(tree.root.join("target")),
        "{}",
        exe.display()
    );
    assert!(
        exe.file_name()
            .map(|name| name.to_string_lossy().starts_with("corin-package-consumer"))
            .unwrap_or(false),
        "{}",
        exe.display()
    );
}

#[test]
fn the_reuse_dir_summary_is_not_worded_as_a_pass() {
    let reused = headline(true, 0);
    assert!(!reused.contains("通过"), "{reused}");
    assert!(reused.contains("--reuse-dir"), "{reused}");
    assert!(reused.contains("不作为发布证据"), "{reused}");
    let full = headline(false, 4);
    assert!(full.contains("package-check 通过：4 个 crate"), "{full}");
}

#[test]
fn failure_reporting_uses_state_flags_not_the_marker_file() {
    let tree = Tree::new("retention");
    let options = |root: PathBuf, reuse_dir: bool| Options {
        root,
        keep: None,
        offline: true,
        reuse_dir,
    };
    let root = tree.root.clone();
    let untouched = PrepareState::default();
    assert_eq!(
        retention(
            &options(root.clone(), false),
            PrepareState {
                created: true,
                marked: true
            }
        ),
        Retention::OwnedMarked
    );
    assert_eq!(
        retention(
            &options(root.clone(), false),
            PrepareState {
                created: true,
                marked: false
            }
        ),
        Retention::OwnedUnmarked
    );
    assert_eq!(
        retention(&options(root.clone(), false), untouched),
        Retention::Foreign
    );
    assert_eq!(
        retention(&options(root.join("missing"), false), untouched),
        Retention::Absent
    );
    assert_eq!(
        retention(&options(root, true), untouched),
        Retention::Reused
    );
}

#[test]
fn parse_rejects_a_dir_with_a_parent_component() {
    let sneaky = std::env::temp_dir()
        .join("corin-package-check-sneaky")
        .join("..")
        .join("elsewhere");
    let args = vec!["--dir".to_string(), sneaky.to_string_lossy().into_owned()];
    let error = match parse(&args) {
        Err(message) => message,
        Ok(_) => panic!("含 `..` 的 --dir 必须在解析阶段被拒"),
    };
    assert!(error.contains("不能含 `..`"), "{error}");
}

#[test]
fn parse_rejects_a_drive_root() {
    let drive_root = if cfg!(windows) { "C:\\" } else { "/" };
    let error = match parse(&["--dir".to_string(), drive_root.to_string()]) {
        Err(message) => message,
        Ok(_) => panic!("驱动器根必须被拒"),
    };
    assert!(error.contains("驱动器根"), "{error}");
}

#[test]
fn parse_records_where_keep_came_from() {
    let parsed = parse(&["--keep".to_string(), "--reuse-dir".to_string()]);
    let Ok(Parsed::Run(options)) = parsed else {
        panic!("--keep/--reuse-dir 必须解析成运行参数");
    };
    assert!(matches!(options.keep, Some(KeepSource::Flag)));
    assert!(options.reuse_dir);
    assert_eq!(KeepSource::Flag.describe(), "--keep");
    assert_eq!(KeepSource::Env.describe(), "CORIN_PACKAGE_KEEP");
}
