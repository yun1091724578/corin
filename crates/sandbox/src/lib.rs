//! Offline process isolation for a dedicated, host-provisioned directory.
use corin_process::{
    strip_windows_verbatim_prefix, JobLimits, LaunchedProcess, ManagedChild, ProcessLauncher,
    SandboxCapabilities, SandboxPolicy,
};
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(windows)]
mod windows;

fn unsupported(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, reason)
}

/// A persistent trust boundary for a single workspace, independent of the wire protocol.
/// The parent and bin directory must be trusted by the host.
#[derive(Debug, Clone)]
pub struct OfflineSandbox {
    work: PathBuf,
    bin: PathBuf,
    #[cfg(windows)]
    identity: String,
    #[cfg(windows)]
    profile: std::sync::Arc<windows::Profile>,
    #[cfg(target_os = "linux")]
    lease: std::sync::Arc<std::fs::File>,
    #[cfg(target_os = "linux")]
    launcher: PathBuf,
}

/// Exclusive access to the host-managed layout. This type cannot launch processes.
/// Administrative operations do not create, reset, or delete an execution profile.
#[derive(Debug)]
pub struct WorkspaceLease {
    root: PathBuf,
    work: PathBuf,
    bin: PathBuf,
    #[cfg(windows)]
    identity: String,
    #[cfg(windows)]
    guard: std::fs::File,
    #[cfg(target_os = "linux")]
    guard: std::fs::File,
}

impl WorkspaceLease {
    /// Provision a new directory. Never grant rights on a pre-existing project.
    pub fn provision(root: &Path) -> io::Result<Self> {
        #[cfg(any(windows, target_os = "linux"))]
        {
            #[cfg(windows)]
            windows::provision(root)?;
            #[cfg(target_os = "linux")]
            linux::provision(root)?;
            Self::acquire(root)
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = root;
            Err(unsupported("offline sandbox requires Windows or Linux"))
        }
    }

    pub fn acquire(root: &Path) -> io::Result<Self> {
        #[cfg(any(windows, target_os = "linux"))]
        {
            let root = strip_windows_verbatim_prefix(&root.canonicalize()?);
            if !root.has_root() || root.to_string_lossy().starts_with(r"\\") {
                return Err(unsupported("sandbox requires a local volume"));
            }
            #[cfg(windows)]
            windows::validate_volume(&root)?;
            #[cfg(windows)]
            let guard = windows::lock(&root)?;
            #[cfg(target_os = "linux")]
            let guard = linux::acquire(&root)?;
            use std::io::Read;
            let mut identity = String::new();
            open_single_link(&root.join("identity"))?
                .take(33)
                .read_to_string(&mut identity)?;
            if identity.len() != 32 || !identity.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(unsupported("invalid sandbox identity"));
            }
            let dir = |name: &str| -> io::Result<PathBuf> {
                let path = root.join(name);
                if !path.is_dir() || strip_windows_verbatim_prefix(&path.canonicalize()?) != path {
                    return Err(unsupported("invalid sandbox directory"));
                }
                Ok(path)
            };
            Ok(Self {
                work: dir("work")?,
                bin: dir("bin")?,
                #[cfg(windows)]
                identity,
                guard,
                root,
            })
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = root;
            Err(unsupported("offline sandbox requires Windows or Linux"))
        }
    }
    pub fn workspace(&self) -> &Path {
        &self.work
    }
    pub fn bin(&self) -> &Path {
        &self.bin
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Consume the lease without releasing the lock between validation and activation.
    pub fn into_sandbox(self) -> io::Result<OfflineSandbox> {
        Ok(OfflineSandbox {
            work: self.work,
            bin: self.bin,
            #[cfg(windows)]
            profile: std::sync::Arc::new(windows::Profile::acquire(
                &self.root,
                &self.identity,
                self.guard,
            )?),
            #[cfg(windows)]
            identity: self.identity,
            #[cfg(target_os = "linux")]
            lease: std::sync::Arc::new(self.guard),
            #[cfg(target_os = "linux")]
            launcher: PathBuf::from("/usr/bin/bwrap"),
        })
    }
}

impl OfflineSandbox {
    pub fn initialize(root: &Path) -> io::Result<Self> {
        WorkspaceLease::provision(root)?.into_sandbox()
    }
    pub fn open(root: &Path) -> io::Result<Self> {
        WorkspaceLease::acquire(root)?.into_sandbox()
    }
    pub fn workspace(&self) -> &Path {
        &self.work
    }
    pub fn bin(&self) -> &Path {
        &self.bin
    }
    pub fn policy(&self) -> SandboxPolicy {
        SandboxPolicy::strict()
            .with_deny_network(true)
            .with_deny_ui_access(cfg!(windows))
            .with_deny_privilege_escalation(cfg!(target_os = "linux"))
            .with_writable_paths([self.work.clone()])
    }

    fn validate(&self, cmd: &Command, policy: &SandboxPolicy) -> io::Result<PathBuf> {
        if *policy != self.policy() {
            return Err(unsupported(
                "offline sandbox requires its exact provisioned policy",
            ));
        }
        let cwd = cmd
            .get_current_dir()
            .ok_or_else(|| unsupported("sandbox requires an explicit working directory"))?;
        let target = Path::new(cmd.get_program());
        if !target.is_absolute()
            || (cfg!(windows)
                && !target
                    .extension()
                    .is_some_and(|x| x.eq_ignore_ascii_case("exe")))
        {
            return Err(unsupported("sandbox requires an absolute executable path"));
        }
        let exe = strip_windows_verbatim_prefix(&target.canonicalize()?);
        if exe.parent() != Some(&self.bin)
            || strip_windows_verbatim_prefix(&cwd.canonicalize()?) != self.work
        {
            return Err(unsupported(
                "sandbox requires an installed binary and its own workspace",
            ));
        }
        Ok(exe)
    }
}

impl ProcessLauncher for OfflineSandbox {
    fn name(&self) -> &str {
        if cfg!(windows) {
            "offline-appcontainer"
        } else {
            "offline-bubblewrap"
        }
    }
    fn supported_capabilities(&self, policy: &SandboxPolicy) -> SandboxCapabilities {
        let supported = cfg!(any(windows, target_os = "linux")) && *policy == self.policy();
        #[cfg(target_os = "linux")]
        let supported = supported && self.launcher.is_file();
        SandboxCapabilities {
            no_new_privs: supported && cfg!(target_os = "linux"),
            network_isolated: supported,
            fs_isolated: supported,
            env_filtered: supported,
            ..Default::default()
        }
    }
    fn spawn(&self, _: &mut Command, _: &SandboxPolicy) -> io::Result<LaunchedProcess> {
        Err(unsupported("use launch_managed for suspended activation"))
    }
    fn spawn_managed(
        &self,
        cmd: &mut Command,
        policy: &SandboxPolicy,
        limits: JobLimits,
    ) -> io::Result<(ManagedChild, SandboxCapabilities)> {
        let exe = self.validate(cmd, policy)?;
        #[cfg(windows)]
        {
            let suspended =
                windows::spawn(self.profile.clone(), &self.identity, &exe, cmd, &self.work)?;
            let managed = ManagedChild::attach_suspended(suspended, limits, true)?;
            let mut caps = self.supported_capabilities(policy);
            caps.ui_isolated = true;
            Ok((managed, caps))
        }
        #[cfg(target_os = "linux")]
        {
            linux::launch(self, cmd, &exe, limits)
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = (exe, limits);
            Err(unsupported("offline sandbox unavailable"))
        }
    }
}

/// Open a regular file without hard-link aliases for host-side snapshotting.
/// Callers must own the tree lease and reject links in ancestor directories.
pub fn open_single_link(path: &Path) -> io::Result<std::fs::File> {
    if !path.symlink_metadata()?.is_file() {
        return Err(unsupported("expected a regular file"));
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    #[cfg(windows)]
    let single = windows::single_link(&file)?;
    #[cfg(unix)]
    let single = {
        use std::os::unix::fs::MetadataExt;
        meta.nlink() == 1
    };
    #[cfg(not(any(windows, unix)))]
    let single = false;
    if !meta.is_file() || !single {
        return Err(unsupported("linked files are not allowed"));
    }
    Ok(file)
}
