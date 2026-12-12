use std::path::PathBuf;
use std::process::{Command, ExitCode};

mod arch;
mod compile_fail;
mod contract;
mod inventory;
mod matrix;
mod package_check;

const USAGE: &str = "\
cargo xtask <命令>

命令:
  fmt              cargo fmt --all -- --check + tests/consumer-service
  clippy           cargo clippy --workspace --all-targets --all-features --locked
                   -- -D warnings
  test             cargo test --workspace --all-targets --locked
  consumer         测试独立服务消费者（只使用公开 path 依赖）
  ci               fmt + inventory + docs + matrix + arch + clippy(--all-features)
                   + check(--all-features) + test + rustdoc + compile-fail + consumer
  rustdoc          RUSTDOCFLAGS=\"-D warnings\" cargo doc --workspace --no-deps --locked
                   + cargo test --doc --workspace --locked
  arch             检查架构分层 DAG、工具链锁版、GitHub Actions SHA/权限、unsafe 边界与无代码注释硬门禁
  compile-fail     以正例基线 + 7 个编译期负例校验可见性、!Send 与过程宏硬约束
  verify-toolchain <ver>
                   运行期校验当前生效的 `rustc --version` 前缀是否精确匹配 `<ver>`
  docs [path]      检查支持契约的保证索引（默认 docs/support-contract.md）
  inventory [--write|--check] [path]
                   检查/写入公开 API 清单（默认 docs/api-inventory.md）
  matrix [support] [platform]
                   检查保证 × 平台矩阵结构（默认 docs/support-contract.md +
                   docs/platform-matrix.md；不验证真实平台结果）
  package-check [--keep] [--offline|--online] [--reuse-dir] [--dir <绝对路径>]
                   打包 core/macros/process/sandbox/sdk 五个 .crate → 解包到 ASCII 临时目录
                   → 用**产物**（不是仓库源码 path）构建一个隔离消费者 → 跑通 T1/T3
                   公开服务契约与关闭断言；失败保留目录并打印路径。反后门判据：消费者清单
                   里不得出现仓库源码 path（文本 + cargo metadata 双向核对）。默认 --locked
                   --offline，--online 才联网；--keep 或 CORIN_PACKAGE_KEEP=1 保留目录；
                   CORIN_PACKAGE_CONSUMER_DIR 指定临时根目录（不进入 ci）
  soak [cycles]    运行被忽略的内核与 T3 跨进程 soak（默认核心 1000 轮、T3 上限 500 轮；不进入 ci）
                   位置参数或 CORIN_SOAK_CYCLES 指定轮次（CORIN_T3_SOAK_CYCLES 可单独覆写 T3 轮次）；
                   运行前对两个目标做 `--ignored --list` 注册检查
  doctor           打印本机构建环境诊断
";

fn main() -> ExitCode {
    let command = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "help".to_string());
    let code = match command.as_str() {
        "fmt" => fmt_check(),
        "clippy" => run(&[
            "clippy",
            "--workspace",
            "--all-targets",
            "--all-features",
            "--locked",
            "--",
            "-D",
            "warnings",
        ]),
        "test" => run(&["test", "--workspace", "--all-targets", "--locked"]),
        "consumer" => consumer_check(),
        "ci" => ci(),
        "rustdoc" => rustdoc_check(),
        "arch" => arch_check(),
        "compile-fail" => compile_fail_check(),
        "verify-toolchain" => verify_toolchain_command(std::env::args().skip(2).collect()),
        "docs" => docs_check(std::env::args().nth(2)),
        "inventory" => inventory_command(std::env::args().skip(2).collect()),
        "matrix" => matrix_command(std::env::args().skip(2).collect()),
        "package-check" => package_check::command(std::env::args().skip(2).collect()),
        "soak" => soak_command(std::env::args().skip(2).collect()),
        "doctor" => {
            doctor();
            0
        }
        "help" | "--help" | "-h" => {
            print!("{USAGE}");
            0
        }
        other => {
            eprintln!("未知命令 \"{other}\"\n\n{USAGE}");
            2
        }
    };
    ExitCode::from(code.clamp(0, 255) as u8)
}

fn fmt_check() -> i32 {
    let code = run(&["fmt", "--all", "--", "--check"]);
    if code != 0 {
        return code;
    }
    run(&[
        "fmt",
        "--manifest-path",
        "tests/consumer-service/Cargo.toml",
        "--",
        "--check",
    ])
}

fn ci() -> i32 {
    let code = fmt_check();
    if code != 0 {
        return code;
    }
    let code = inventory_check(None);
    if code != 0 {
        return code;
    }
    let code = docs_check(None);
    if code != 0 {
        return code;
    }
    let code = matrix_check(None, None);
    if code != 0 {
        return code;
    }
    let code = arch_check();
    if code != 0 {
        return code;
    }
    for args in [
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--all-features",
            "--locked",
            "--",
            "-D",
            "warnings",
        ][..],
        &[
            "check",
            "--workspace",
            "--all-targets",
            "--all-features",
            "--locked",
        ][..],
        &["test", "--workspace", "--all-targets", "--locked"][..],
    ] {
        let code = run(args);
        if code != 0 {
            return code;
        }
    }
    let code = rustdoc_check();
    if code != 0 {
        return code;
    }
    let code = compile_fail_check();
    if code != 0 {
        return code;
    }
    consumer_check()
}

fn resolve_repo_path(path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        inventory::repo_root().join(path)
    }
}

fn arch_check() -> i32 {
    let root = workspace_root();
    let violations = arch::check_repo(&root);
    if violations.is_empty() {
        println!("架构与供应链守卫通过：{}", root.display());
        0
    } else {
        eprintln!("架构与供应链守卫失败（{} 条）：", violations.len());
        for violation in &violations {
            eprintln!("  - {violation}");
        }
        1
    }
}

fn rustdoc_check() -> i32 {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let doc_args = ["doc", "--workspace", "--no-deps", "--locked"];
    println!("+ RUSTDOCFLAGS=-D warnings {cargo} {}", doc_args.join(" "));
    let doc_code = match Command::new(&cargo)
        .args(doc_args)
        .env("RUSTDOCFLAGS", "-D warnings")
        .current_dir(workspace_root())
        .status()
    {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            eprintln!("执行 {cargo} doc 失败: {err}");
            1
        }
    };
    if doc_code != 0 {
        return doc_code;
    }
    let test_args = ["test", "--doc", "--workspace", "--locked"];
    println!("+ {cargo} {}", test_args.join(" "));
    let mut cmd = Command::new(&cargo);
    cmd.args(test_args).current_dir(workspace_root());
    #[cfg(all(windows, target_env = "gnu"))]
    {
        let existing = std::env::var("RUSTDOCFLAGS").unwrap_or_default();
        if !existing.contains("link-self-contained") {
            let flags = if existing.trim().is_empty() {
                "-C link-self-contained=yes".to_string()
            } else {
                format!("{existing} -C link-self-contained=yes")
            };
            cmd.env("RUSTDOCFLAGS", flags);
        }
    }
    match cmd.status() {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            eprintln!("执行 {cargo} test --doc 失败: {err}");
            1
        }
    }
}

fn compile_fail_check() -> i32 {
    let root = workspace_root();
    match compile_fail::check_repo(&root) {
        Ok(count) => {
            println!(
                "编译期负例门禁通过（1 正例 + {count} 负例）：{}",
                root.display()
            );
            0
        }
        Err(failures) => {
            eprintln!("编译期负例门禁失败（{} 条）：", failures.len());
            for failure in &failures {
                eprintln!("  - {failure}");
            }
            1
        }
    }
}

fn verify_toolchain_command(args: Vec<String>) -> i32 {
    let expected = match args.as_slice() {
        [ver] => ver.as_str(),
        [flag, ver] if flag == "--expected" => ver.as_str(),
        _ => {
            eprintln!("用法: cargo xtask verify-toolchain <version>（例如 1.98.1）");
            return 2;
        }
    };
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let output = match Command::new(&rustc).arg("--version").output() {
        Ok(o) => o,
        Err(err) => {
            eprintln!("执行 `{rustc} --version` 失败: {err}");
            return 1;
        }
    };
    if !output.status.success() {
        eprintln!(
            "`{rustc} --version` 退出失败 ({:?}): {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr).trim()
        );
        return 1;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let actual = stdout.trim();
    let required_prefix = format!("rustc {expected} ");
    if actual.starts_with(&required_prefix) {
        println!("工具链校验通过：{actual}");
        0
    } else {
        eprintln!("工具链版本不匹配：期望前缀 `{required_prefix}`，实际 `{actual}`");
        1
    }
}

fn docs_check(path: Option<String>) -> i32 {
    let path = path
        .map(PathBuf::from)
        .map(resolve_repo_path)
        .unwrap_or_else(contract::default_contract_path);
    let violations = contract::check_path(&path);
    if violations.is_empty() {
        println!("支持契约检查通过：{}", path.display());
        0
    } else {
        eprintln!(
            "支持契约检查失败（{} 条，{}）：",
            violations.len(),
            path.display()
        );
        for violation in &violations {
            eprintln!("  - {violation}");
        }
        1
    }
}

fn inventory_command(args: Vec<String>) -> i32 {
    let mut mode: Option<bool> = None;
    let mut path = None;
    for arg in args {
        match arg.as_str() {
            "--write" => {
                if mode.replace(true).is_some() {
                    eprintln!("--write 与 --check 只能选一个\n\n{USAGE}");
                    return 2;
                }
            }
            "--check" => {
                if mode.replace(false).is_some() {
                    eprintln!("--write 与 --check 只能选一个\n\n{USAGE}");
                    return 2;
                }
            }
            other if other.starts_with('-') => {
                eprintln!("未知参数 \"{other}\"\n\n{USAGE}");
                return 2;
            }
            other => path = Some(PathBuf::from(other)),
        }
    }
    let write = mode.unwrap_or(false);
    let path = path
        .map(resolve_repo_path)
        .unwrap_or_else(inventory::default_path);
    if write {
        match inventory::write_path(&path) {
            Ok(()) => {
                println!("API 清单已写入：{}", path.display());
                0
            }
            Err(err) => {
                eprintln!("API 清单写入失败：{err}");
                1
            }
        }
    } else {
        inventory_check(Some(path))
    }
}

fn inventory_check(path: Option<PathBuf>) -> i32 {
    let path = path.unwrap_or_else(inventory::default_path);
    let violations = inventory::check_path(&path);
    if violations.is_empty() {
        println!("API 清单检查通过：{}", path.display());
        0
    } else {
        eprintln!(
            "API 清单检查失败（{} 条，{}）：",
            violations.len(),
            path.display()
        );
        for violation in &violations {
            eprintln!("  - {violation}");
        }
        1
    }
}

fn matrix_command(args: Vec<String>) -> i32 {
    let mut paths = Vec::new();
    for arg in args {
        if arg.starts_with('-') {
            eprintln!("未知参数 \"{arg}\"\n\n{USAGE}");
            return 2;
        }
        paths.push(PathBuf::from(arg));
        if paths.len() > 2 {
            eprintln!("matrix 最多接受 support 与 platform 两个路径\n\n{USAGE}");
            return 2;
        }
    }
    let support = paths.first().cloned();
    let platform = paths.get(1).cloned();
    matrix_check(support, platform)
}

fn matrix_check(support: Option<PathBuf>, platform: Option<PathBuf>) -> i32 {
    let support = support
        .map(resolve_repo_path)
        .unwrap_or_else(matrix::default_support_path);
    let platform = platform
        .map(resolve_repo_path)
        .unwrap_or_else(matrix::default_matrix_path);
    let errors = matrix::check_paths(&support, &platform);
    if errors.is_empty() {
        println!(
            "平台矩阵结构检查通过（不验证真实平台结果）：{} + {}",
            support.display(),
            platform.display()
        );
        0
    } else {
        eprintln!(
            "平台矩阵检查失败（{} 条，{} + {}）：",
            errors.len(),
            support.display(),
            platform.display()
        );
        for error in errors {
            eprintln!("  - {error}");
        }
        1
    }
}

struct IgnoredTarget {
    package: &'static str,
    target: &'static str,
    test: &'static str,
}

const CORE_SOAK_TARGET: IgnoredTarget = IgnoredTarget {
    package: "corin-core",
    target: "weak_audit",
    test: "repeated_core_soak_cycles_leave_no_residue",
};

const T3_SOAK_TARGET: IgnoredTarget = IgnoredTarget {
    package: "corin-process",
    target: "t3_carrier_contract",
    test: "repeated_t3_soak_cycles_leave_no_residue",
};

fn require_ignored_test(spec: &IgnoredTarget) -> Result<(), i32> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let args = [
        "test",
        "-p",
        spec.package,
        "--test",
        spec.target,
        "--locked",
        "--",
        "--ignored",
        "--list",
    ];
    match Command::new(&cargo)
        .args(args)
        .current_dir(workspace_root())
        .output()
    {
        Ok(output) if output.status.success() => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let expected = format!("{}: test", spec.test);
            if stdout.lines().any(|line| line.trim_end() == expected) {
                Ok(())
            } else {
                eprintln!(
                    "{} 目标里的 {} 未注册为 #[ignore] 测试；拒绝运行空的 {} 测试\n{}",
                    spec.target,
                    spec.test,
                    spec.target,
                    stdout.trim_end()
                );
                Err(1)
            }
        }
        Ok(output) => {
            eprintln!(
                "列出 {} 目标测试失败（exit {:?}）\n{}",
                spec.target,
                output.status.code().unwrap_or(1),
                String::from_utf8_lossy(&output.stderr).trim_end()
            );
            Err(output.status.code().unwrap_or(1))
        }
        Err(err) => {
            eprintln!("执行 {cargo} 失败: {err}");
            Err(1)
        }
    }
}

fn positive_cycles(var: &str, default: u64) -> Result<u64, String> {
    match std::env::var(var) {
        Ok(raw) => raw
            .parse::<u64>()
            .ok()
            .filter(|cycles| *cycles > 0)
            .ok_or_else(|| format!("{var} 必须是正整数，实际 \"{raw}\"")),
        Err(_) => Ok(default),
    }
}

fn soak_command(args: Vec<String>) -> i32 {
    if matches!(args.as_slice(), [flag] if flag == "-h" || flag == "--help") {
        print!("{USAGE}");
        return 0;
    }
    if args.len() > 1 {
        eprintln!("soak 最多接受一个 cycles 参数\n\n{USAGE}");
        return 2;
    }
    let cycles = match args.first() {
        Some(raw) if raw.starts_with('-') => {
            eprintln!("soak 未知参数 \"{raw}\"\n\n{USAGE}");
            return 2;
        }
        Some(raw) => match raw.parse::<u64>() {
            Ok(cycles) if cycles > 0 => cycles,
            _ => {
                eprintln!("soak cycles 必须是正整数，实际 \"{raw}\"\n\n{USAGE}");
                return 2;
            }
        },
        None => match positive_cycles("CORIN_SOAK_CYCLES", 1000) {
            Ok(cycles) => cycles,
            Err(message) => {
                eprintln!("{message}\n\n{USAGE}");
                return 2;
            }
        },
    };
    let t3_cycles = match positive_cycles("CORIN_T3_SOAK_CYCLES", cycles.min(500)) {
        Ok(cycles) => cycles,
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            return 2;
        }
    };
    if let Err(code) = require_ignored_test(&CORE_SOAK_TARGET) {
        return code;
    }
    if let Err(code) = require_ignored_test(&T3_SOAK_TARGET) {
        return code;
    }
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    println!(
        "+ {cargo} test -p corin-core --test weak_audit --locked -- --ignored --nocapture (CORIN_SOAK_CYCLES={cycles})"
    );
    let core_code = match Command::new(&cargo)
        .args([
            "test",
            "-p",
            "corin-core",
            "--test",
            "weak_audit",
            "--locked",
            "--",
            "--ignored",
            "--nocapture",
        ])
        .env("CORIN_SOAK_CYCLES", cycles.to_string())
        .current_dir(workspace_root())
        .status()
    {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            eprintln!("执行 {cargo} 失败: {err}");
            1
        }
    };
    if core_code != 0 {
        return core_code;
    }
    println!(
        "+ {cargo} test -p corin-process --test t3_carrier_contract --locked -- --ignored --nocapture (CORIN_T3_SOAK_CYCLES={t3_cycles})"
    );
    match Command::new(&cargo)
        .args([
            "test",
            "-p",
            "corin-process",
            "--test",
            "t3_carrier_contract",
            "--locked",
            "--",
            "--ignored",
            "--nocapture",
        ])
        .env("CORIN_T3_SOAK_CYCLES", t3_cycles.to_string())
        .current_dir(workspace_root())
        .status()
    {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            eprintln!("执行 {cargo} 失败: {err}");
            1
        }
    }
}

fn consumer_check() -> i32 {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let status = Command::new(&cargo)
        .args([
            "test",
            "--manifest-path",
            "tests/consumer-service/Cargo.toml",
            "--locked",
        ])
        .current_dir(workspace_root())
        .status();
    match status {
        Ok(status) if status.success() => 0,
        Ok(status) => {
            eprintln!("独立消费者测试失败：{status}");
            1
        }
        Err(err) => {
            eprintln!("运行独立消费者测试失败：{err}");
            1
        }
    }
}

fn run(args: &[&str]) -> i32 {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    println!("+ {cargo} {}", args.join(" "));
    match Command::new(&cargo)
        .args(args)
        .current_dir(workspace_root())
        .status()
    {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            eprintln!("执行 {cargo} 失败: {err}");
            1
        }
    }
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask 必须位于 workspace 根目录下")
        .to_path_buf()
}

fn doctor() {
    let root = workspace_root();
    println!("workspace = {}", root.display());
    println!("path is ASCII = {}", root.to_string_lossy().is_ascii());
    println!("rustc = {}", rustc_version());
    for key in [
        "CARGO_TARGET_DIR",
        "CARGO_HOME",
        "CARGO_HTTP_PROXY",
        "HTTP_PROXY",
        "HTTPS_PROXY",
    ] {
        println!(
            "{key} = {}",
            std::env::var(key).unwrap_or_else(|_| "(unset)".to_string())
        );
    }
    if !root.to_string_lossy().is_ascii() {
        println!();
        println!("提示: 当前 workspace 路径含非 ASCII 字符。Windows GNU 链接器可能无法处理；");
        println!("      请设置 CARGO_TARGET_DIR 到纯 ASCII 路径，例如 C:\\corin-target。");
    }
}

fn rustc_version() -> String {
    Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|text| text.trim().to_string())
        .unwrap_or_else(|| "(rustc 不可用)".to_string())
}
