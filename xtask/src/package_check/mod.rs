use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant, SystemTime};

use serde_json::Value;

mod helpers;
#[cfg(test)]
mod tests;

use helpers::{
    assert_artifact_only, assert_outside_repo, canonical, cargo_home_note, consumer_exe, headline,
    is_fresh, remove_owned_dir, tail_lines, toml_path, unpacked_version, workspace_version,
    write_marker, Captured, RemoveOutcome,
};

const CORE_PACKAGE: &str = "corin-core";
const MACROS_PACKAGE: &str = "corin-macros";
const PROCESS_PACKAGE: &str = "corin-process";
const SANDBOX_PACKAGE: &str = "corin-sandbox";
const SDK_PACKAGE: &str = "corin";
const HEAD_PACKAGES: &[&str] = &[CORE_PACKAGE, MACROS_PACKAGE];
const TAIL_PACKAGES: &[&str] = &[PROCESS_PACKAGE, SANDBOX_PACKAGE, SDK_PACKAGE];
const ALL_PACKAGES: [&str; 5] = [
    CORE_PACKAGE,
    MACROS_PACKAGE,
    PROCESS_PACKAGE,
    SANDBOX_PACKAGE,
    SDK_PACKAGE,
];

const CONSUMER_MANIFEST: &str = include_str!("../package_check_assets/consumer_cargo.toml.in");
const CONSUMER_MAIN: &str = include_str!("../package_check_assets/consumer_main.rs.in");

const REQUIRED_MARKERS: [&str; 3] = [
    "service call ok",
    "t3 service call ok",
    "close status: completed",
];

const ROOT_MARKER: &str = "package-check-root.marker";

const FRESHNESS_SLACK: Duration = Duration::from_secs(2);

pub fn command(args: Vec<String>) -> i32 {
    let options = match parse(&args) {
        Ok(Parsed::Help) => {
            print!("{}", crate::USAGE);
            return 0;
        }
        Ok(Parsed::Run(options)) => options,
        Err(message) => {
            eprintln!("{message}\n\n{}", crate::USAGE);
            return 2;
        }
    };
    let mut check = Check::new(options);
    match check.execute() {
        Ok(summary) => {
            check.print_summary(&summary);
            if check.options.reuse_dir {
                println!(
                    "[package-check] --reuse-dir：复用目录原样保留（不清理）：{}",
                    summary.root.display()
                );
            } else if let Some(source) = check.options.keep {
                println!(
                    "[package-check] 保留临时目录（{}）：{}",
                    source.describe(),
                    summary.root.display()
                );
            } else {
                check.cleanup();
            }
            0
        }
        Err(failure) => {
            eprintln!(
                "[package-check] 失败于阶段 \"{}\"：{}",
                failure.stage, failure.message
            );
            let root = &check.options.root;
            match retention(&check.options, check.prepare_state) {
                Retention::Reused => eprintln!(
                    "[package-check] --reuse-dir：复用目录保持原样（本命令不清理它）：{}",
                    root.display()
                ),
                Retention::OwnedMarked => eprintln!(
                    "[package-check] 临时目录已保留（产物、解包目录与消费者工程都在里面）：{}",
                    root.display()
                ),
                Retention::OwnedUnmarked => eprintln!(
                    "[package-check] 本命令已建目录、但写标记 {ROOT_MARKER} 失败；目录仍是本次\
                     运行的，原样保留：{}（空目录下次执行会自行清掉；有残留内容需手工删除）",
                    root.display()
                ),
                Retention::Foreign => eprintln!(
                    "[package-check] 失败发生在本命令建目录之前；该目录不是本次运行的：\
                     原样保留 {}（缺 {ROOT_MARKER}）",
                    root.display()
                ),
                Retention::Absent => eprintln!(
                    "[package-check] 失败发生在本命令建目录之前，没有需要保留的目录：{}",
                    root.display()
                ),
            }
            1
        }
    }
}

#[derive(Debug)]
struct Options {
    root: PathBuf,
    keep: Option<KeepSource>,
    offline: bool,
    reuse_dir: bool,
}

#[derive(Clone, Copy, Debug)]
enum KeepSource {
    Flag,
    Env,
}

impl KeepSource {
    fn describe(self) -> &'static str {
        match self {
            Self::Flag => "--keep",
            Self::Env => "CORIN_PACKAGE_KEEP",
        }
    }
}

enum Parsed {
    Help,
    Run(Options),
}

fn parse(args: &[String]) -> Result<Parsed, String> {
    let mut root: Option<PathBuf> = None;
    let mut keep = keep_from_env().then_some(KeepSource::Env);
    let mut offline = true;
    let mut reuse_dir = false;
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        index += 1;
        match arg {
            "-h" | "--help" => return Ok(Parsed::Help),
            "--keep" => keep = Some(KeepSource::Flag),
            "--reuse-dir" => reuse_dir = true,
            "--offline" => offline = true,
            "--online" => offline = false,
            "--dir" => {
                let value = args
                    .get(index)
                    .ok_or_else(|| "--dir 需要一个绝对路径".to_string())?;
                index += 1;
                if root.replace(PathBuf::from(value)).is_some() {
                    return Err("--dir 只能给一次".to_string());
                }
            }
            unknown if unknown.starts_with('-') => {
                return Err(format!("package-check 未知参数 {unknown:?}"));
            }
            positional => {
                return Err(format!(
                    "package-check 不接受位置参数，实际 {positional:?}（目录用 --dir）"
                ));
            }
        }
    }
    let root = match root {
        Some(path) => path,
        None => default_root(),
    };
    if !root.is_absolute() {
        return Err(format!(
            "临时目录必须是绝对路径（实际 {}）：ASCII 目录语义依赖盘符，不跟随当前目录",
            root.display()
        ));
    }
    if root.parent().is_none() {
        return Err(format!(
            "临时目录不能是驱动器根（{}）：本命令会递归清空自己的临时目录，盘符根一旦被当成\
             无主目录就会删掉整盘；请给一个子目录，例如 {}",
            root.display(),
            root.join("corin-package-consumer").display()
        ));
    }
    if root
        .components()
        .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return Err(format!(
            "临时目录不能含 `..`（无法静态判断它是否落在仓库内）：{}",
            root.display()
        ));
    }
    Ok(Parsed::Run(Options {
        root,
        keep,
        offline,
        reuse_dir,
    }))
}

fn default_root() -> PathBuf {
    if let Some(value) = std::env::var_os("CORIN_PACKAGE_CONSUMER_DIR") {
        return PathBuf::from(value);
    }
    if cfg!(windows) {
        PathBuf::from(r"C:\corin-package-consumer")
    } else {
        std::env::temp_dir().join("corin-package-consumer")
    }
}

fn keep_from_env() -> bool {
    match std::env::var("CORIN_PACKAGE_KEEP") {
        Ok(raw) => {
            let raw = raw.trim();
            !raw.is_empty() && raw != "0" && !raw.eq_ignore_ascii_case("false")
        }
        Err(_) => false,
    }
}

struct Check {
    options: Options,
    repo: PathBuf,
    timings: Vec<(&'static str, Duration)>,
    prepare_state: PrepareState,
}

#[derive(Clone, Copy, Debug, Default)]
struct PrepareState {
    created: bool,
    marked: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Retention {
    Reused,
    OwnedMarked,
    OwnedUnmarked,
    Foreign,
    Absent,
}

fn retention(options: &Options, state: PrepareState) -> Retention {
    if options.reuse_dir {
        Retention::Reused
    } else if state.created {
        if state.marked {
            Retention::OwnedMarked
        } else {
            Retention::OwnedUnmarked
        }
    } else if options.root.exists() {
        Retention::Foreign
    } else {
        Retention::Absent
    }
}

struct Failure {
    stage: &'static str,
    message: String,
}

struct Packaged {
    package: &'static str,
    file: PathBuf,
    bytes: u64,
}

struct Unpacked {
    package: &'static str,
    dir: PathBuf,
}

struct Consumer {
    dir: PathBuf,
    manifest: PathBuf,
    exe: PathBuf,
}

struct Prepared {
    version: String,
    started: SystemTime,
}

struct Reused {
    unpacked: Vec<Unpacked>,
    consumer: Consumer,
}

struct Summary {
    root: PathBuf,
    packaged: Vec<Packaged>,
    unpacked: Vec<Unpacked>,
    probe: String,
    total: Duration,
    reused: bool,
}

impl Check {
    fn new(options: Options) -> Self {
        Self {
            options,
            repo: crate::workspace_root(),
            timings: Vec::new(),
            prepare_state: PrepareState::default(),
        }
    }

    fn root(&self) -> PathBuf {
        self.options.root.clone()
    }

    fn cargo(&self) -> String {
        std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string())
    }

    fn execute(&mut self) -> Result<Summary, Failure> {
        let started = Instant::now();
        if self.options.reuse_dir {
            let reused = self.stage("reuse", |check| check.reuse())?;
            self.stage("resolve", |check| check.resolve(&reused.consumer))?;
            self.stage("build", |check| check.build(&reused.consumer))?;
            let probe = self.stage("run", |check| check.probe(&reused.consumer))?;
            return Ok(Summary {
                root: self.root(),
                packaged: Vec::new(),
                unpacked: reused.unpacked,
                probe,
                total: started.elapsed(),
                reused: true,
            });
        }
        let prepared = self.stage("prepare", |check| check.prepare())?;
        let packaged = self.stage("package", |check| check.package(&prepared))?;
        let unpacked = self.stage("unpack", |check| check.unpack(&packaged))?;
        let consumer = self.stage("consumer", |check| check.write_consumer(&unpacked))?;
        self.stage("resolve", |check| check.resolve(&consumer))?;
        self.stage("build", |check| check.build(&consumer))?;
        let probe = self.stage("run", |check| check.probe(&consumer))?;
        Ok(Summary {
            root: self.root(),
            packaged,
            unpacked,
            probe,
            total: started.elapsed(),
            reused: false,
        })
    }

    fn stage<T>(
        &mut self,
        name: &'static str,
        run: impl FnOnce(&mut Self) -> Result<T, String>,
    ) -> Result<T, Failure> {
        println!("[package-check] --- {name}");
        let started = Instant::now();
        let result = run(&mut *self);
        let elapsed = started.elapsed();
        self.timings.push((name, elapsed));
        match result {
            Ok(value) => {
                println!(
                    "[package-check] --- {name} ok（{:.1}s）",
                    elapsed.as_secs_f64()
                );
                Ok(value)
            }
            Err(message) => Err(Failure {
                stage: name,
                message,
            }),
        }
    }

    fn prepare(&mut self) -> Result<Prepared, String> {
        let started = SystemTime::now();
        let root = self.options.root.clone();
        let text = root.to_string_lossy().into_owned();
        assert_outside_repo(&root, &self.repo)?;
        if !text.is_ascii() {
            return Err(format!(
                "临时目录必须是纯 ASCII 路径（GNU ld 处理不了非 ASCII 路径）：{text}；\
                 用 --dir 或 CORIN_PACKAGE_CONSUMER_DIR 指向例如 C:\\corin-package-consumer"
            ));
        }
        match remove_owned_dir(&root)? {
            RemoveOutcome::Removed => {
                println!("[package-check] 清理上次的临时目录 {}", root.display());
            }
            RemoveOutcome::Absent => {}
        }
        fs::create_dir_all(&root)
            .map_err(|err| format!("创建目录 {} 失败：{err}", root.display()))?;
        self.prepare_state.created = true;
        write_marker(&root)?;
        self.prepare_state.marked = true;
        for dir in [
            root.join("packaged"),
            root.join("unpacked"),
            root.join("consumer"),
        ] {
            fs::create_dir_all(&dir)
                .map_err(|err| format!("创建目录 {} 失败：{err}", dir.display()))?;
        }
        let version = workspace_version(&self.repo)?;
        println!(
            "[package-check] 版本 {version}；仓库 {}；临时目录 {}；offline={}",
            self.repo.display(),
            root.display(),
            self.options.offline
        );
        Ok(Prepared { version, started })
    }

    fn reuse(&self) -> Result<Reused, String> {
        let root = self.root();
        if !root.exists() {
            return Err(format!(
                "--reuse-dir 要求目录已存在（先用 `package-check --keep` 生成一次）：{}",
                root.display()
            ));
        }
        if !root.join(ROOT_MARKER).exists() {
            return Err(format!(
                "--reuse-dir 只复用 package-check 自己的目录（缺 {ROOT_MARKER}）：{}；\
                 换一个 --dir，或先跑一次 `package-check --keep --dir {}`",
                root.display(),
                root.display()
            ));
        }
        assert_outside_repo(&root, &self.repo)?;
        let dir = root.join("consumer");
        let manifest = dir.join("Cargo.toml");
        if !manifest.exists() {
            return Err(format!(
                "--reuse-dir 没有找到上一次生成的消费者清单：{}（先跑一次 `package-check --keep`）",
                manifest.display()
            ));
        }
        let unpacked = self.scan_unpacked()?;
        println!(
            "[package-check] 复用目录 {}（跳过打包/解包/生成消费者；只做 resolve/build/run）",
            root.display()
        );
        Ok(Reused {
            unpacked,
            consumer: Consumer {
                exe: consumer_exe(&root),
                dir,
                manifest,
            },
        })
    }

    fn scan_unpacked(&self) -> Result<Vec<Unpacked>, String> {
        let base = self.root().join("unpacked");
        let entries = fs::read_dir(&base)
            .map_err(|err| format!("读取解包目录 {} 失败：{err}", base.display()))?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect::<Vec<_>>();
        let mut found = Vec::new();
        let version = workspace_version(&self.repo)?;
        for package in ALL_PACKAGES {
            let expected = format!("{package}-{version}");
            let dir = entries.iter().find(|path| {
                path.file_name()
                    .map(|name| name == expected.as_str())
                    .unwrap_or(false)
            });
            match dir {
                Some(dir) => found.push(Unpacked {
                    package,
                    dir: dir.clone(),
                }),
                None => {
                    return Err(format!(
                        "--reuse-dir 在 {} 里找不到 {package} 的解包目录",
                        base.display()
                    ))
                }
            }
        }
        Ok(found)
    }

    fn package(&self, prepared: &Prepared) -> Result<Vec<Packaged>, String> {
        let version = prepared.version.as_str();
        for package in ALL_PACKAGES {
            self.drop_stale_crate(package, version)?;
        }
        let mut args = vec!["package".to_string()];
        for package in HEAD_PACKAGES {
            args.push("-p".to_string());
            args.push((*package).to_string());
        }
        args.push("--allow-dirty".to_string());
        args.push("--locked".to_string());
        self.with_network(&mut args);
        self.step_status(&self.cargo(), &args, &self.repo, &[])?;
        let mut packaged = Vec::with_capacity(ALL_PACKAGES.len());
        for package in HEAD_PACKAGES {
            packaged.push(self.collect(package, version, prepared.started)?);
        }
        packaged.extend(self.package_tail(prepared)?);
        Ok(packaged)
    }

    fn drop_stale_crate(&self, package: &str, version: &str) -> Result<(), String> {
        let path = self.crate_path(package, version);
        match fs::remove_file(&path) {
            Ok(()) => {
                println!(
                    "[package-check] 删除上次残留的 .crate {}（保证本次产物是新的）",
                    path.display()
                );
                Ok(())
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(format!(
                "删除残留的 {} 失败（旧产物会让检查失去意义）：{err}",
                path.display()
            )),
        }
    }

    fn crate_path(&self, package: &str, version: &str) -> PathBuf {
        self.cargo_target_dir()
            .join("package")
            .join(format!("{package}-{version}.crate"))
    }

    fn collect(
        &self,
        package: &'static str,
        version: &str,
        not_before: SystemTime,
    ) -> Result<Packaged, String> {
        let source = self.crate_path(package, version);
        if !source.exists() {
            return Err(format!(
                "打包成功后找不到 {}（预期 cargo package 写到目标目录的 package/ 下）",
                source.display()
            ));
        }
        let modified = fs::metadata(&source)
            .and_then(|metadata| metadata.modified())
            .map_err(|err| {
                format!(
                    "读取 {} 的修改时间失败：{err}（无法确认它是本次打包的产物）",
                    source.display()
                )
            })?;
        if !is_fresh(modified, not_before) {
            return Err(format!(
                "{} 是上一次留下的产物（mtime 早于本次打包开始时间），拒绝使用：\
                 否则仓库源码怎么改都可能对着旧产物判绿",
                source.display()
            ));
        }
        let file = self
            .root()
            .join("packaged")
            .join(source.file_name().unwrap_or_default());
        fs::copy(&source, &file)
            .map_err(|err| format!("复制 {} → {} 失败：{err}", source.display(), file.display()))?;
        let bytes = fs::metadata(&file)
            .map_err(|err| format!("读取 {} 元数据失败：{err}", file.display()))?
            .len();
        println!(
            "[package-check] 打包产物 {}（{bytes} 字节，本次新写）",
            file.display()
        );
        Ok(Packaged {
            package,
            file,
            bytes,
        })
    }

    fn package_tail(&self, prepared: &Prepared) -> Result<Vec<Packaged>, String> {
        let version = prepared.version.as_str();
        let patch = self.root().join("package-patch.toml");
        let mut text = format!(
            "# 只在这一次 `cargo package` 里生效：让 process/sandbox/sdk 被打包时改写出来的 registry\n\
             # 依赖（^{version}）能被解析。它不进产物、不影响消费者。\n\
             #\n\
             # 为什么指 workspace 里的 path 包而不是解包副本：解包副本是一个新的\n\
             # package id，会要求改写仓库 Cargo.lock，而这一步必须带 --locked。\n\
             [patch.crates-io]\n"
        );
        for (package, relative) in [
            (CORE_PACKAGE, "crates/core"),
            (MACROS_PACKAGE, "crates/macros"),
            (PROCESS_PACKAGE, "crates/process"),
        ] {
            let dir = self.repo.join(relative);
            if !dir.join("Cargo.toml").exists() {
                return Err(format!("{package} 的源码目录不存在：{}", dir.display()));
            }
            text.push_str(&format!(
                "{package} = {{ path = \"{}\" }}\n",
                toml_path(&dir)
            ));
        }
        fs::write(&patch, text).map_err(|err| format!("写 {} 失败：{err}", patch.display()))?;

        let mut args = vec!["package".to_string()];
        for package in TAIL_PACKAGES {
            args.push("-p".to_string());
            args.push((*package).to_string());
        }
        args.extend([
            "--no-verify".to_string(),
            "--allow-dirty".to_string(),
            "--locked".to_string(),
            "--config".to_string(),
            patch.to_string_lossy().into_owned(),
        ]);
        self.with_network(&mut args);
        self.step_status(&self.cargo(), &args, &self.repo, &[])?;
        let mut out = Vec::with_capacity(TAIL_PACKAGES.len());
        for package in TAIL_PACKAGES {
            out.push(self.collect(package, version, prepared.started)?);
        }
        Ok(out)
    }

    fn unpack(&self, crates: &[Packaged]) -> Result<Vec<Unpacked>, String> {
        crates.iter().map(|entry| self.unpack_into(entry)).collect()
    }

    fn unpack_into(&self, entry: &Packaged) -> Result<Unpacked, String> {
        let unpacked_root = self.root().join("unpacked");
        let folder = entry
            .file
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .ok_or_else(|| format!("无法从 {} 取出目录名", entry.file.display()))?;
        let dir = unpacked_root.join(&folder);
        let args = vec![
            "-xzf".to_string(),
            entry.file.to_string_lossy().into_owned(),
            "-C".to_string(),
            unpacked_root.to_string_lossy().into_owned(),
        ];
        self.step_status("tar", &args, &self.root(), &[])?;
        let manifest = dir.join("Cargo.toml");
        if !manifest.exists() {
            return Err(format!(
                "解包后缺少 {}（tar 把内容解到别处了？）",
                manifest.display()
            ));
        }
        let text = fs::read_to_string(&manifest)
            .map_err(|err| format!("读取 {} 失败：{err}", manifest.display()))?;
        assert_artifact_only(
            &format!("{} 的打包清单", entry.package),
            &text,
            &dir,
            &unpacked_root,
            &self.repo,
        )?;
        println!("[package-check] 解包 {} → {}", entry.package, dir.display());
        Ok(Unpacked {
            package: entry.package,
            dir,
        })
    }

    fn write_consumer(&self, unpacked: &[Unpacked]) -> Result<Consumer, String> {
        let root = self.root();
        let unpacked_root = root.join("unpacked");
        let core = self.directory_of(unpacked, CORE_PACKAGE)?;
        let macros = self.directory_of(unpacked, MACROS_PACKAGE)?;
        let process = self.directory_of(unpacked, PROCESS_PACKAGE)?;
        let sandbox = self.directory_of(unpacked, SANDBOX_PACKAGE)?;
        let sdk = self.directory_of(unpacked, SDK_PACKAGE)?;
        let version = unpacked_version(&core)?;

        let manifest_text = CONSUMER_MANIFEST
            .replace("{{VERSION}}", &version)
            .replace("{{CORE}}", &toml_path(&core))
            .replace("{{MACROS}}", &toml_path(&macros))
            .replace("{{PROCESS}}", &toml_path(&process))
            .replace("{{SANDBOX}}", &toml_path(&sandbox))
            .replace("{{SDK}}", &toml_path(&sdk));
        let dir = root.join("consumer");
        let manifest = dir.join("Cargo.toml");
        fs::write(&manifest, &manifest_text)
            .map_err(|err| format!("写 {} 失败：{err}", manifest.display()))?;
        fs::create_dir_all(dir.join("src"))
            .map_err(|err| format!("创建 {} 失败：{err}", dir.join("src").display()))?;
        fs::write(dir.join("src").join("main.rs"), CONSUMER_MAIN)
            .map_err(|err| format!("写消费者 main.rs 失败：{err}"))?;

        assert_artifact_only(
            "消费者 Cargo.toml",
            &manifest_text,
            &dir,
            &unpacked_root,
            &self.repo,
        )?;
        for package in &ALL_PACKAGES {
            let dir = self.directory_of(unpacked, package)?;
            if !manifest_text.contains(&toml_path(&dir)) {
                return Err(format!(
                    "消费者 Cargo.toml 没有引用 {package} 的解包目录 {}",
                    dir.display()
                ));
            }
        }
        println!(
            "[package-check] 生成隔离消费者 {}（反后门判据：无仓库源码 path）",
            manifest.display()
        );

        Ok(Consumer {
            exe: consumer_exe(&root),
            dir,
            manifest,
        })
    }

    fn resolve(&self, consumer: &Consumer) -> Result<(), String> {
        let mut args = vec![
            "generate-lockfile".to_string(),
            "--manifest-path".to_string(),
            consumer.manifest.to_string_lossy().into_owned(),
        ];
        self.with_network(&mut args);
        let captured = self.step_capture(&self.cargo(), &args, &consumer.dir, &[])?;
        if !captured.success {
            return Err(self.explain(
                "生成消费者 Cargo.lock",
                &captured,
                "离线缓存缺依赖：先联网执行 `cargo fetch` 补齐缓存，或给本命令加 --online",
            ));
        }

        let mut args = vec![
            "metadata".to_string(),
            "--format-version".to_string(),
            "1".to_string(),
            "--locked".to_string(),
            "--manifest-path".to_string(),
            consumer.manifest.to_string_lossy().into_owned(),
        ];
        self.with_network(&mut args);
        let captured = self.step_capture(&self.cargo(), &args, &consumer.dir, &[])?;
        if !captured.success {
            return Err(self.explain("读取消费者依赖图", &captured, ""));
        }
        let metadata: Value = serde_json::from_str(&captured.stdout)
            .map_err(|err| format!("cargo metadata 输出不是合法 JSON：{err}"))?;
        let packages = metadata
            .get("packages")
            .and_then(Value::as_array)
            .ok_or_else(|| "cargo metadata 缺少 packages 字段".to_string())?;

        let repo = canonical(&self.repo);
        let unpacked_root = canonical(&self.root().join("unpacked"));
        let mut seen: Vec<&str> = Vec::new();
        for package in packages {
            let name = package.get("name").and_then(Value::as_str).unwrap_or("");
            let manifest = package
                .get("manifest_path")
                .and_then(Value::as_str)
                .unwrap_or("");
            if manifest.is_empty() {
                return Err(format!("cargo metadata 里 {name} 缺少 manifest_path"));
            }
            let manifest_path = canonical(Path::new(manifest));
            if manifest_path.starts_with(&repo) {
                return Err(format!(
                    "依赖 {name} 解析到了仓库源码：{manifest}（消费者必须只用打包产物）"
                ));
            }
            if ALL_PACKAGES.contains(&name) {
                if !manifest_path.starts_with(&unpacked_root) {
                    return Err(format!(
                        "依赖 {name} 不在解包目录内：{manifest}（registry 版本没被 patch 掉？）"
                    ));
                }
                seen.push(name);
            }
        }
        for package in &ALL_PACKAGES {
            if !seen.contains(package) {
                return Err(format!(
                    "消费者依赖图里缺少 {package}（cargo metadata 没解析到它，检查可能无从谈起）"
                ));
            }
        }
        println!("[package-check] 溯源通过：core/macros/process/sandbox/sdk 全部来自解包目录");
        Ok(())
    }

    fn build(&self, consumer: &Consumer) -> Result<(), String> {
        let mut args = vec![
            "build".to_string(),
            "--manifest-path".to_string(),
            consumer.manifest.to_string_lossy().into_owned(),
            "--locked".to_string(),
        ];
        self.with_network(&mut args);
        let target = self.root().join("target").to_string_lossy().into_owned();
        self.step_status(
            &self.cargo(),
            &args,
            &consumer.dir,
            &[("CARGO_TARGET_DIR", target)],
        )
    }

    fn probe(&self, consumer: &Consumer) -> Result<String, String> {
        if !consumer.exe.exists() {
            return Err(format!(
                "构建产物不存在：{}（build 阶段没有产出可执行文件？）",
                consumer.exe.display()
            ));
        }
        let path = consumer.exe.to_string_lossy().into_owned();
        let captured = self.step_capture(&path, &[], &consumer.dir, &[])?;
        if !captured.success {
            return Err(format!(
                "消费者退出码 {:?}（服务调用或关闭后归零的断言失败，细节见上方输出）",
                captured.code
            ));
        }
        for marker in REQUIRED_MARKERS {
            if !captured.stdout.contains(marker) {
                return Err(format!(
                    "消费者输出缺少判据行 {marker:?}（退出码 0 但没跑到断言，不能算通过）"
                ));
            }
        }
        Ok(captured.stdout)
    }

    fn with_network(&self, args: &mut Vec<String>) {
        if self.options.offline {
            args.push("--offline".to_string());
        }
    }

    fn directory_of(&self, unpacked: &[Unpacked], package: &str) -> Result<PathBuf, String> {
        unpacked
            .iter()
            .find(|entry| entry.package == package)
            .map(|entry| entry.dir.clone())
            .ok_or_else(|| format!("{package} 还没有解包目录"))
    }

    fn cargo_target_dir(&self) -> PathBuf {
        match std::env::var_os("CARGO_TARGET_DIR") {
            Some(value) => {
                let path = PathBuf::from(value);
                if path.is_absolute() {
                    path
                } else {
                    self.repo.join(path)
                }
            }
            None => self.repo.join("target"),
        }
    }

    fn command_line(&self, program: &str, args: &[String]) -> String {
        if args.is_empty() {
            program.to_string()
        } else {
            format!("{program} {}", args.join(" "))
        }
    }

    fn step_status(
        &self,
        program: &str,
        args: &[String],
        dir: &Path,
        env: &[(&str, String)],
    ) -> Result<(), String> {
        println!("+ {}", self.command_line(program, args));
        let mut command = Command::new(program);
        command.args(args).current_dir(dir);
        for (key, value) in env {
            command.env(key, value);
        }
        match command.status() {
            Ok(status) if status.success() => Ok(()),
            Ok(status) => Err(format!(
                "{} 退出码 {:?}",
                self.command_line(program, args),
                status.code()
            )),
            Err(err) => Err(format!("启动 {program} 失败：{err}")),
        }
    }

    fn step_capture(
        &self,
        program: &str,
        args: &[String],
        dir: &Path,
        env: &[(&str, String)],
    ) -> Result<Captured, String> {
        println!("+ {}", self.command_line(program, args));
        let mut command = Command::new(program);
        command.args(args).current_dir(dir);
        for (key, value) in env {
            command.env(key, value);
        }
        let output = command
            .output()
            .map_err(|err| format!("启动 {program} 失败：{err}"))?;
        let captured = Captured {
            success: output.status.success(),
            code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        };
        print!("{}", captured.stdout);
        eprint!("{}", captured.stderr);
        Ok(captured)
    }

    fn explain(&self, what: &str, captured: &Captured, hint: &str) -> String {
        let tail = tail_lines(&captured.stderr, 20);
        let mut message = format!("{what} 失败（exit {:?}）", captured.code);
        if !tail.trim().is_empty() {
            message.push('\n');
            message.push_str(&tail);
        }
        if !hint.is_empty() {
            message.push('\n');
            message.push_str(hint);
        }
        message
    }

    fn cleanup(&self) {
        let root = &self.options.root;
        for attempt in 0..3 {
            match remove_owned_dir(root) {
                Ok(_) => {
                    println!("[package-check] 临时目录已清理：{}", root.display());
                    return;
                }
                Err(message) => {
                    if attempt < 2 {
                        std::thread::sleep(Duration::from_millis(200));
                    } else {
                        println!(
                            "[package-check] 警告：临时目录未能删除（下次执行会先识别归属再清空）：{message}"
                        );
                    }
                }
            }
        }
    }

    fn print_summary(&self, summary: &Summary) {
        println!();
        println!("{}", headline(summary.reused, summary.packaged.len()));
        println!("  临时目录：{}", summary.root.display());
        for entry in &summary.packaged {
            println!("  .crate：{}（{} 字节）", entry.file.display(), entry.bytes);
        }
        for entry in &summary.unpacked {
            println!("  解包：{}", entry.dir.display());
        }
        let timings = self
            .timings
            .iter()
            .map(|(name, elapsed)| format!("{name} {:.1}s", elapsed.as_secs_f64()))
            .collect::<Vec<_>>()
            .join(" / ");
        println!("  阶段耗时：{timings}");
        println!("  总耗时：{:.1}s", summary.total.as_secs_f64());
        for line in summary.probe.trim().lines() {
            println!("  服务调用：{line}");
        }
        println!("  判据①：消费者 Cargo.toml 的 path 全部落在解包目录内（无仓库源码 path）");
        println!(
            "  判据②：cargo metadata 里 core/macros/process/sandbox/sdk 全部来自解包目录，依赖图无仓库源码"
        );
        println!(
            "  未上传 registry：只执行 cargo package（不执行 publish）；CARGO_HOME = {}",
            cargo_home_note()
        );
    }
}
