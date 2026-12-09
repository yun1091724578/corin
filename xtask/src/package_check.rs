use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant, SystemTime};

use serde_json::Value;

const ALL_PACKAGES: [&str; 4] = ["corin-core", "corin-macros", "corin-process", "corin"];
const HEAD_PACKAGES: &[&str] = &[ALL_PACKAGES[0], ALL_PACKAGES[1]];
const TAIL_PACKAGES: &[&str] = &[ALL_PACKAGES[2], ALL_PACKAGES[3]];
const CORE_PACKAGE: &str = ALL_PACKAGES[0];
const MACROS_PACKAGE: &str = ALL_PACKAGES[1];
const PROCESS_PACKAGE: &str = ALL_PACKAGES[2];
const SDK_PACKAGE: &str = ALL_PACKAGES[3];
const CONSUMER_PACKAGES: &[&str] = &[CORE_PACKAGE, MACROS_PACKAGE, PROCESS_PACKAGE, SDK_PACKAGE];

const CONSUMER_MANIFEST: &str = include_str!("package_check_assets/consumer_cargo.toml.in");
const CONSUMER_MAIN: &str = include_str!("package_check_assets/consumer_main.rs.in");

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
        for package in ALL_PACKAGES {
            let prefix = format!("{package}-");
            let dir = entries.iter().find(|path| {
                path.file_name()
                    .map(|name| name.to_string_lossy().starts_with(&prefix))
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
            "# 只在这一次 `cargo package` 里生效：让 process/sdk 被打包时改写出来的 registry\n\
             # 依赖（^{version}）能被解析。它不进产物、不影响消费者。\n\
             #\n\
             # 为什么指 workspace 里的 path 包而不是解包副本：解包副本是一个新的\n\
             # package id，会要求改写仓库 Cargo.lock，而这一步必须带 --locked。\n\
             [patch.crates-io]\n"
        );
        for (package, relative) in [
            (CORE_PACKAGE, "crates/core"),
            (MACROS_PACKAGE, "crates/macros"),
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
        let sdk = self.directory_of(unpacked, SDK_PACKAGE)?;
        let version = unpacked_version(&core)?;

        let manifest_text = CONSUMER_MANIFEST
            .replace("{{VERSION}}", &version)
            .replace("{{CORE}}", &toml_path(&core))
            .replace("{{MACROS}}", &toml_path(&macros))
            .replace("{{PROCESS}}", &toml_path(&process))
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
        for package in CONSUMER_PACKAGES {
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
            if CONSUMER_PACKAGES.contains(&name) {
                if !manifest_path.starts_with(&unpacked_root) {
                    return Err(format!(
                        "依赖 {name} 不在解包目录内：{manifest}（registry 版本没被 patch 掉？）"
                    ));
                }
                seen.push(name);
            }
        }
        for package in CONSUMER_PACKAGES {
            if !seen.contains(package) {
                return Err(format!(
                    "消费者依赖图里缺少 {package}（cargo metadata 没解析到它，检查可能无从谈起）"
                ));
            }
        }
        println!("[package-check] 溯源通过：core/macros/process/sdk 全部来自解包目录");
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
            "  判据②：cargo metadata 里 core/macros/process/sdk 全部来自解包目录，依赖图无仓库源码"
        );
        println!(
            "  未上传 registry：只执行 cargo package（不执行 publish）；CARGO_HOME = {}",
            cargo_home_note()
        );
    }
}

struct Captured {
    success: bool,
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

fn headline(reused: bool, packaged: usize) -> String {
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

fn consumer_exe(root: &Path) -> PathBuf {
    root.join("target").join("debug").join(format!(
        "corin-package-consumer{}",
        std::env::consts::EXE_SUFFIX
    ))
}

fn cargo_home_note() -> String {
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

fn tail_lines(text: &str, count: usize) -> String {
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let start = lines.len().saturating_sub(count);
    lines[start..].join("\n")
}

fn toml_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn workspace_version(repo: &Path) -> Result<String, String> {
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

fn unpacked_version(dir: &Path) -> Result<String, String> {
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

fn canonical(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn deepest_existing_ancestor(path: &Path) -> PathBuf {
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

fn assert_outside_repo(root: &Path, repo: &Path) -> Result<(), String> {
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
enum RemoveOutcome {
    Absent,
    Removed,
}

fn remove_owned_dir(root: &Path) -> Result<RemoveOutcome, String> {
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

fn write_marker(root: &Path) -> Result<(), String> {
    fs::write(
        root.join(ROOT_MARKER),
        b"cargo xtask package-check temp root\n",
    )
    .map_err(|err| format!("写标记文件 {ROOT_MARKER} 失败（{}）：{err}", root.display()))
}

fn is_fresh(modified: SystemTime, started: SystemTime) -> bool {
    match modified.checked_add(FRESHNESS_SLACK) {
        Some(deadline) => deadline >= started,
        None => true,
    }
}

fn assert_artifact_only(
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

fn path_values(text: &str) -> Vec<String> {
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

#[cfg(test)]
mod tests {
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
            assert_artifact_only("消费者", &text, &tree.consumer, &tree.unpacked, &tree.repo)
                .is_ok()
        );
    }

    #[test]
    fn a_manifest_pointing_at_the_repo_root_fails() {
        let tree = Tree::new("repo-path");
        let text = format!(
            "[dependencies]\nhost = {{ path = \"{}\" }}\n",
            toml_path(&tree.repo.join("crates").join("core"))
        );
        let error =
            assert_artifact_only("消费者", &text, &tree.consumer, &tree.unpacked, &tree.repo)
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
        let error =
            assert_artifact_only("消费者", &text, &tree.consumer, &tree.unpacked, &tree.repo)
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
}
