//! Rootless Bubblewrap. Only the trusted launcher runs before namespace setup.
use super::{unsupported, OfflineSandbox};
use corin_process::{
    DefaultProcessLauncher, JobLimits, ManagedChild, ProcessLauncher, SandboxCapabilities,
};
use std::{
    fs, io,
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    },
    path::Path,
    process::{Command, Stdio},
};

pub(super) fn provision(root: &Path) -> io::Result<()> {
    let id = fs::read_to_string("/proc/sys/kernel/random/uuid")?
        .trim()
        .replace('-', "");
    fs::DirBuilder::new().mode(0o700).create(root)?;
    for name in ["bin", "work"] {
        fs::DirBuilder::new().mode(0o700).create(root.join(name))?;
    }
    fs::write(root.join("identity"), id)
}

/// Lock the private inode directly. The descriptor stays owned for the lease lifetime.
pub(super) fn acquire(root: &Path) -> io::Result<fs::File> {
    let dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)?;
    let meta = dir.metadata()?;
    if meta.uid() != unsafe { libc::geteuid() }
        || meta.mode() & 0o077 != 0
        || ["/usr", "/lib", "/lib64", "/bin", "/dev", "/proc", "/sys"]
            .iter()
            .any(|p| root.starts_with(p))
    {
        return Err(unsupported(
            "use a private sandbox outside system directories",
        ));
    }
    if unsafe { libc::flock(dir.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(dir)
}

/// Bubblewrap exits without executing the payload on a namespace or bind failure.
pub(super) fn launch(
    home: &OfflineSandbox,
    cmd: &Command,
    exe: &Path,
    limits: JobLimits,
) -> io::Result<(ManagedChild, SandboxCapabilities)> {
    if limits.has_explicit_limits() {
        return Err(unsupported("Windows job limits are unavailable on Linux"));
    }
    let mut wrapper = Command::new(&home.launcher);
    wrapper
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .args([
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--new-session",
            "--die-with-parent",
            "--clearenv",
            "--setenv",
            "PATH",
            "/usr/bin:/bin",
            "--setenv",
            "HOME",
        ])
        .arg(&home.work)
        .args([
            "--setenv", "TMPDIR", "/tmp", "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
        ]);
    for path in [
        "/usr/bin",
        "/usr/lib",
        "/usr/lib64",
        "/bin",
        "/lib",
        "/lib64",
    ] {
        if Path::new(path).is_dir() {
            wrapper.args(["--ro-bind", path, path]);
        }
    }
    wrapper
        .arg("--ro-bind")
        .arg(&home.bin)
        .arg(&home.bin)
        .arg("--bind")
        .arg(&home.work)
        .arg(&home.work)
        .arg("--chdir")
        .arg(&home.work)
        .arg("--")
        .arg(exe)
        .args(cmd.get_args());
    let (child, mut caps) =
        DefaultProcessLauncher.spawn_managed(&mut wrapper, &home.policy(), limits)?;
    caps.fs_isolated = true;
    caps.network_isolated = true;
    caps.env_filtered = true;
    Ok((child.with_lease(home.lease.clone()), caps))
}

#[cfg(test)]
mod tests {
    use super::*;
    use corin_process::sandbox::launch_managed;
    use std::{
        io::Read,
        net::TcpListener,
        time::{Duration, Instant},
    };

    #[test]
    fn private_directory_lease_and_snapshot_links() {
        let root = std::env::temp_dir().join(format!("corin-lock-{}", std::process::id()));
        provision(&root).unwrap();
        let lease = acquire(&root).unwrap();
        assert!(acquire(&root).is_err());
        let alias = root.join("alias");
        let id = root.join("identity");
        std::os::unix::fs::symlink(&id, &alias).unwrap();
        assert!(crate::open_single_link(&alias).is_err());
        fs::remove_file(&alias).unwrap();
        fs::hard_link(&id, &alias).unwrap();
        assert!(crate::open_single_link(&id).is_err());
        drop(lease);
        drop(acquire(&root).unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    #[ignore = "requires rootless bubblewrap, Python and user namespaces"]
    fn namespaces_and_child_lease() {
        let dir = std::env::temp_dir().join(format!(
            "corin-linux-{}",
            fs::read_to_string("/proc/sys/kernel/random/uuid")
                .unwrap()
                .trim()
        ));
        let mut home = OfflineSandbox::initialize(&dir).unwrap();
        assert!(OfflineSandbox::open(&dir).is_err());
        if let Some(tool) = std::env::var_os("CORIN_TEST_BWRAP") {
            home.launcher = tool.into();
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let exe = home.bin.join("python3");
        fs::copy("/usr/bin/python3", &exe).unwrap();
        let mut cmd = Command::new(&exe);
        cmd.current_dir(home.workspace())
            .env("SECRET", "bad")
            .args([
                "-c",
                r#"
import os,sys,socket,subprocess
assert not os.path.exists('../identity')
assert 'SECRET' not in os.environ
assert 'NoNewPrivs:\t1' in open('/proc/self/status').read()
assert socket.socket().connect_ex(('127.0.0.1',int(sys.argv[1]))) != 0
try: open('../bin/bad','w')
except OSError: pass
else: sys.exit(2)
subprocess.run(['/bin/sh','-c','echo ok > child'],check=True)
"#,
            ])
            .arg(listener.local_addr().unwrap().port().to_string());
        let (child, _) =
            launch_managed(&mut cmd, &home, &home.policy(), JobLimits::default()).unwrap();
        let mut child = child.with_lease(std::sync::Arc::new(()));
        drop(home);
        assert!(OfflineSandbox::open(&dir).is_err());
        let (_, _, err) = child.take_stdio();
        let until = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(s) = child.try_wait().unwrap() {
                break s;
            }
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut log = String::new();
        err.unwrap().read_to_string(&mut log).unwrap();
        assert!(status.success(), "{log}");
        let home = OfflineSandbox::open(&dir).unwrap();
        assert_eq!(
            fs::read_to_string(home.workspace().join("child")).unwrap(),
            "ok\n"
        );
        drop(home);
        fs::remove_dir_all(dir).unwrap();
    }
}
