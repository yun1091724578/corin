//! Shared zero-dependency OS process-tree, environment-filtering, and resource-limit primitives
//! reused by both the `shell` tool and the generic T3 out-of-process worker supervisor.
//!
//! Intentionally free of any `tools@1` domain coupling so this module can move verbatim into a
//! standalone `rust-cordis-process` crate alongside `remote/{wire,transport,supervisor}.rs`.

use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::process::Stdio;
use std::process::{Child, Command, ExitStatus};
#[cfg(unix)]
use std::time::Duration;

/// Default cross-platform environment variable allowlist excluding credentials/secrets.
pub fn default_safe_env_allowlist() -> Vec<String> {
    #[cfg(windows)]
    let vars = [
        "PATH",
        "PATHEXT",
        "SYSTEMROOT",
        "WINDIR",
        "COMSPEC",
        "TEMP",
        "TMP",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "LANG",
        "TZ",
    ];
    #[cfg(not(windows))]
    let vars = ["PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "TZ"];
    vars.iter().map(|s| (*s).to_string()).collect()
}

/// Optional OS-enforced resource caps applied to a Windows Job Object (best-effort on Unix).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobLimits {
    /// Combined virtual/committed memory cap in bytes across all processes in the job.
    pub job_memory_limit_bytes: Option<usize>,
    /// Maximum number of simultaneously active processes in the job (worker + descendants).
    pub active_process_limit: Option<u32>,
}

impl JobLimits {
    pub fn has_explicit_limits(&self) -> bool {
        self.job_memory_limit_bytes.is_some() || self.active_process_limit.is_some()
    }
}

#[cfg(windows)]
mod win_job {
    use super::JobLimits;
    use std::ffi::c_void;
    use std::io;
    use std::os::windows::io::AsRawHandle;
    use std::process::Child;

    pub(crate) const JOB_OBJECT_BASIC_UI_RESTRICTIONS: u32 = 4;
    pub(crate) const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: u32 = 9;
    pub(crate) const JOB_OBJECT_LIMIT_ACTIVE_PROCESS: u32 = 0x0000_0008;
    pub(crate) const JOB_OBJECT_LIMIT_JOB_MEMORY: u32 = 0x0000_0200;
    pub(crate) const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
    pub(crate) const JOB_OBJECT_UILIMIT_ALL: u32 = 0x0000_00FF;

    #[repr(C)]
    #[derive(Default)]
    pub(crate) struct JobObjectBasicUiRestrictions {
        pub ui_restrictions_class: u32,
    }

    #[repr(C)]
    #[derive(Default)]
    pub(crate) struct JobObjectBasicLimitInformation {
        pub per_process_user_time_limit: i64,
        pub per_job_user_time_limit: i64,
        pub limit_flags: u32,
        pub minimum_working_set_size: usize,
        pub maximum_working_set_size: usize,
        pub active_process_limit: u32,
        pub affinity: usize,
        pub priority_class: u32,
        pub scheduling_class: u32,
    }

    #[repr(C)]
    #[derive(Default)]
    pub(crate) struct IoCounters {
        pub read_operation_count: u64,
        pub write_operation_count: u64,
        pub other_operation_count: u64,
        pub read_transfer_count: u64,
        pub write_transfer_count: u64,
        pub other_transfer_count: u64,
    }

    #[repr(C)]
    #[derive(Default)]
    pub(crate) struct JobObjectExtendedLimitInformation {
        pub basic_limit_information: JobObjectBasicLimitInformation,
        pub io_info: IoCounters,
        pub process_memory_limit: usize,
        pub job_memory_limit: usize,
        pub peak_process_memory_used: usize,
        pub peak_job_memory_used: usize,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn CreateJobObjectW(lp_job_attributes: *mut c_void, lp_name: *const u16) -> *mut c_void;
        fn SetInformationJobObject(
            h_job: *mut c_void,
            job_object_information_class: u32,
            lp_job_object_information: *const c_void,
            cb_job_object_information_length: u32,
        ) -> i32;
        fn AssignProcessToJobObject(h_job: *mut c_void, h_process: *mut c_void) -> i32;
        fn TerminateJobObject(h_job: *mut c_void, u_exit_code: u32) -> i32;
        fn CloseHandle(h_object: *mut c_void) -> i32;
    }

    /// RAII wrapper around a Win32 Job Object configured with `KILL_ON_JOB_CLOSE` plus optional
    /// memory and active-process caps.
    pub(crate) struct WinJobHandle(*mut c_void);

    // SAFETY: Win32 kernel HANDLEs are process-global opaque handles safe to transfer across
    // threads; exclusive ownership is enforced by the containing RAII guard.
    unsafe impl Send for WinJobHandle {}

    impl WinJobHandle {
        pub(crate) fn create(limits: JobLimits) -> io::Result<Self> {
            // SAFETY: NULL attributes and NULL name create an unnamed private Job Object.
            let handle = unsafe { CreateJobObjectW(std::ptr::null_mut(), std::ptr::null()) };
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }
            let job = Self(handle);
            let mut info = JobObjectExtendedLimitInformation::default();
            let mut flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if let Some(mem) = limits.job_memory_limit_bytes {
                if mem > 0 {
                    flags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
                    info.job_memory_limit = mem;
                }
            }
            if let Some(procs) = limits.active_process_limit {
                if procs > 0 {
                    flags |= JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
                    info.basic_limit_information.active_process_limit = procs;
                }
            }
            info.basic_limit_information.limit_flags = flags;
            // SAFETY: `info` matches Win32 `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` layout exactly.
            let ok = unsafe {
                SetInformationJobObject(
                    job.0,
                    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                    (&info as *const JobObjectExtendedLimitInformation).cast::<c_void>(),
                    std::mem::size_of::<JobObjectExtendedLimitInformation>() as u32,
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(job)
        }

        pub(crate) fn assign(&self, child: &Child) -> io::Result<()> {
            let proc_handle = child.as_raw_handle();
            // SAFETY: Both handles are valid live kernel handles.
            let ok = unsafe { AssignProcessToJobObject(self.0, proc_handle) };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        pub(crate) fn terminate(&self) {
            // SAFETY: Terminates every process (including detached descendants) assigned to the job.
            unsafe {
                let _ = TerminateJobObject(self.0, 1);
            }
        }

        pub(crate) fn apply_ui_restrictions(&self) -> io::Result<()> {
            let ui = JobObjectBasicUiRestrictions {
                ui_restrictions_class: JOB_OBJECT_UILIMIT_ALL,
            };
            // SAFETY: `ui` matches Win32 `JOBOBJECT_BASIC_UI_RESTRICTIONS` layout exactly.
            let ok = unsafe {
                SetInformationJobObject(
                    self.0,
                    JOB_OBJECT_BASIC_UI_RESTRICTIONS,
                    (&ui as *const JobObjectBasicUiRestrictions).cast::<c_void>(),
                    std::mem::size_of::<JobObjectBasicUiRestrictions>() as u32,
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
    }

    impl Drop for WinJobHandle {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: Releases owned Job Object handle; `KILL_ON_JOB_CLOSE` kills remaining members.
                unsafe {
                    let _ = CloseHandle(self.0);
                }
                self.0 = std::ptr::null_mut();
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn job_extended_info_size() -> usize {
        std::mem::size_of::<JobObjectExtendedLimitInformation>()
    }
}

#[cfg(windows)]
pub(crate) use win_job::WinJobHandle;

/// Unified RAII child-process guard shared by `shell` and `WorkerSupervisor`:
/// - Binds child + all detached descendants to a Windows Job Object (`KILL_ON_JOB_CLOSE` +
///   optional [`JobLimits`]) or a Unix process group;
/// - Fails closed on Windows when explicit [`JobLimits`] were requested but the OS rejected
///   Job Object creation or assignment;
/// - Supports both non-blocking `terminate_fast()` (safe to invoke without waiting on `child.wait`)
///   and full `terminate_and_reap()` (invoked on OS/blocking threads or on `Drop`).
pub struct ManagedChild {
    child: Option<Child>,
    #[cfg(windows)]
    job: Option<WinJobHandle>,
}

impl ManagedChild {
    /// Wrap a freshly spawned `Child` with a Windows Job Object enforcing `limits`.
    /// If `limits.has_explicit_limits()` is `true` and Windows rejects Job Object creation or
    /// assignment, terminates the child and fails closed with an I/O error.
    pub fn attach(child: Child, limits: JobLimits) -> io::Result<Self> {
        let (managed, _) = Self::attach_with_ui_restrictions(child, limits, false)?;
        Ok(managed)
    }

    /// Wrap a freshly spawned `Child` with a Windows Job Object enforcing `limits` and optional
    /// Win32 `JOB_OBJECT_UILIMIT_ALL` UI isolation. Returns `(managed, ui_applied)`.
    pub fn attach_with_ui_restrictions(
        child: Child,
        limits: JobLimits,
        deny_ui_access: bool,
    ) -> io::Result<(Self, bool)> {
        #[cfg(windows)]
        let mut child = child;
        #[cfg(windows)]
        let (job, ui_applied) = match WinJobHandle::create(limits) {
            Ok(j) => {
                // Configure UI restrictions on the Job Object before assigning the child handle.
                // Note: `std::process::Command::spawn()` starts the child running immediately, so a
                // brief post-spawn attach window exists; zero-window confinement requires a custom
                // `ProcessLauncher` (`CREATE_SUSPENDED` / AppContainer).
                // Whether UI failure is fatal is decided solely by `SandboxPolicy::validate_against`.
                let ui_ok = if deny_ui_access {
                    j.apply_ui_restrictions().is_ok()
                } else {
                    false
                };
                match j.assign(&child) {
                    Ok(()) => (Some(j), ui_ok),
                    Err(e) if limits.has_explicit_limits() => {
                        kill_process_tree(&mut child);
                        return Err(io::Error::new(
                            e.kind(),
                            format!("failed to assign process to Win32 Job Object with explicit limits: {e}"),
                        ));
                    }
                    Err(_) => (None, false),
                }
            }
            Err(e) if limits.has_explicit_limits() => {
                kill_process_tree(&mut child);
                return Err(io::Error::new(
                    e.kind(),
                    format!("failed to create Win32 Job Object with explicit limits: {e}"),
                ));
            }
            Err(_) => (None, false),
        };
        #[cfg(not(windows))]
        let ui_applied = {
            let _ = (limits, deny_ui_access);
            false
        };

        Ok((
            Self {
                child: Some(child),
                #[cfg(windows)]
                job,
            },
            ui_applied,
        ))
    }

    pub fn is_tree_isolated(&self) -> bool {
        #[cfg(windows)]
        {
            self.job.is_some()
        }
        #[cfg(unix)]
        {
            extern "C" {
                fn getpgid(pid: i32) -> i32;
            }
            let Some(child) = self.child.as_ref() else {
                return false;
            };
            let Ok(pid) = i32::try_from(child.id()) else {
                return false;
            };
            // SAFETY: POSIX `getpgid(pid)` is read-only and returns `-1` on error.
            unsafe { getpgid(pid) == pid }
        }
        #[cfg(not(any(windows, unix)))]
        {
            false
        }
    }

    pub fn has_job_limits(&self) -> bool {
        #[cfg(windows)]
        {
            self.job.is_some()
        }
        #[cfg(not(windows))]
        {
            false
        }
    }

    pub fn child_mut(&mut self) -> Option<&mut Child> {
        self.child.as_mut()
    }

    /// Returns `true` once the child process has exited and been reaped (`self.child` cleared).
    pub fn is_reaped(&self) -> bool {
        self.child.is_none()
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        match self.child.as_mut() {
            Some(child) => {
                #[cfg(unix)]
                let pid = child.id();
                match child.try_wait()? {
                    Some(status) => {
                        #[cfg(unix)]
                        {
                            // Note: wait has reaped `pid`, only signal if group was isolated.
                            let _ = pid;
                        }
                        self.child = None;
                        // Drop the Windows Job Object right away so any lingering background descendant
                        // holding redirected stdout/stderr handles is terminated immediately.
                        #[cfg(windows)]
                        {
                            self.job.take();
                        }
                        Ok(Some(status))
                    }
                    None => Ok(None),
                }
            }
            None => Ok(None),
        }
    }

    /// Non-blocking emergency termination of the process tree (safe to invoke from async/sync paths
    /// without waiting for `child.wait()`). Leaves `child` in place so a subsequent
    /// `terminate_and_reap()` (or `Drop`) can reap the OS process entry cleanly.
    pub fn terminate_fast(&mut self) {
        #[cfg(windows)]
        {
            if let Some(job) = self.job.as_ref() {
                job.terminate();
                return;
            }
        }
        if let Some(child) = self.child.as_mut() {
            #[cfg(unix)]
            signal_process_group(child.id(), 9);
            let _ = child.kill();
        }
    }

    /// Terminate the entire process tree and synchronously reap the OS child handle.
    /// Must only be invoked on a dedicated OS/blocking thread or inside `Drop`.
    pub fn terminate_and_reap(&mut self) {
        #[cfg(windows)]
        {
            if let Some(job) = self.job.take() {
                job.terminate();
                drop(job);
                if let Some(mut child) = self.child.take() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                return;
            }
        }
        if let Some(mut child) = self.child.take() {
            kill_process_tree(&mut child);
        }
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        self.terminate_and_reap();
    }
}

#[cfg(unix)]
fn signal_process_group(pid: u32, sig: i32) {
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    if let Ok(pgid) = i32::try_from(pid) {
        if pgid > 0 {
            // SAFETY: Standard POSIX `kill(-pgid, sig)` targeting the dedicated child process group.
            unsafe {
                let _ = kill(-pgid, sig);
            }
        }
    }
}

#[cfg(windows)]
pub fn kill_process_tree(child: &mut Child) {
    let pid = child.id().to_string();
    let taskkill = std::env::var_os("SystemRoot")
        .filter(|s| !s.is_empty())
        .map(|root| {
            std::path::PathBuf::from(root)
                .join("System32")
                .join("taskkill.exe")
        })
        .unwrap_or_else(|| std::path::PathBuf::from("taskkill"));
    let _ = Command::new(taskkill)
        .args(["/PID", &pid, "/T", "/F"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(unix)]
const POSIX_SIGTERM: i32 = 15;
#[cfg(unix)]
const POSIX_SIGKILL: i32 = 9;

#[cfg(unix)]
pub fn kill_process_tree(child: &mut Child) {
    let pid = child.id();
    signal_process_group(pid, POSIX_SIGTERM);
    for _ in 0..10 {
        // Send SIGKILL to the process group BEFORE `try_wait()` reaps the leader PID (avoids PGID reuse).
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    signal_process_group(pid, POSIX_SIGKILL);
    let _ = child.kill();
    let _ = child.wait();
}

fn is_hard_secret_env_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    [
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "PASSPHRASE",
        "CREDENTIAL",
        "PRIVATE_KEY",
        "ACCESS_TOKEN",
        "AUTH_TOKEN",
        "DATABASE_URL",
        "CONNECTION_STRING",
        "BEARER",
        "COOKIE",
        "APIKEY",
        "API_KEY",
    ]
    .iter()
    .any(|kw| upper.contains(kw))
}

const SAFE_LOCALE_ENV_VARS: &[&str] = &[
    "LC_ALL",
    "LC_CTYPE",
    "LC_COLLATE",
    "LC_MESSAGES",
    "LC_MONETARY",
    "LC_NUMERIC",
    "LC_TIME",
    "LC_ADDRESS",
    "LC_IDENTIFICATION",
    "LC_MEASUREMENT",
    "LC_NAME",
    "LC_PAPER",
    "LC_TELEPHONE",
];

/// Returns `true` for environment variable names likely to hold credentials or secrets.
pub fn is_sensitive_env_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    [
        "KEY",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "PASSPHRASE",
        "CREDENTIAL",
        "AUTH",
        "PRIVATE",
        "DATABASE_URL",
        "DSN",
        "CONNECTION_STRING",
        "COOKIE",
        "BEARER",
        "APIKEY",
    ]
    .iter()
    .any(|kw| upper.contains(kw))
}

/// Returns `true` when an env var is safe to forward to a child worker.
/// Always rejects sensitive names (including `LC_SECRET_TOKEN`) before checking `LC_*` or `allowlist`.
/// Explicitly allowlisted benign variables (e.g. `TOKENIZERS_PARALLELISM`, `XAUTHORITY`,
/// `TIKTOKEN_CACHE_DIR`) are permitted unless they match a hard secret pattern.
pub fn is_allowed_env_name(name: &OsStr, allowlist: &[String]) -> bool {
    let Some(s) = name.to_str() else {
        return false;
    };
    if SAFE_LOCALE_ENV_VARS.contains(&s) {
        return true;
    }
    let explicitly_allowed = allowlist.iter().any(|allowed| {
        if cfg!(windows) {
            allowed.eq_ignore_ascii_case(s)
        } else {
            allowed == s
        }
    });
    if explicitly_allowed {
        return !is_hard_secret_env_name(s);
    }
    false
}

/// Clear inherited parent environment by default and forward only safe allowlisted variables.
///
/// Setting `inherit_all = true` is an explicit opt-in bypass that forwards the entire host
/// environment without secret filtering; leave `false` for untrusted or RSI worker processes.
pub fn apply_filtered_env(cmd: &mut Command, inherit_all: bool, allowlist: &[String]) {
    if inherit_all {
        return;
    }
    cmd.env_clear();
    for (k, v) in std::env::vars_os() {
        if is_allowed_env_name(&k, allowlist) {
            cmd.env(k, v);
        }
    }
}

/// Strip Windows extended-length verbatim path prefixes (`\\?\` / `\\?\UNC\`) for compatibility
/// with subprocesses and shells that reject verbatim current directories.
#[cfg(windows)]
pub fn strip_windows_verbatim_prefix(path: &Path) -> PathBuf {
    use std::ffi::OsString;
    use std::os::windows::ffi::{OsStrExt, OsStringExt};

    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    // `\\?\` = [92, 92, 63, 92]
    if wide.len() >= 4 && wide[0] == 92 && wide[1] == 92 && wide[2] == 63 && wide[3] == 92 {
        let rest = &wide[4..];
        // Case-insensitive `UNC\` = [85/117, 78/110, 67/99, 92]
        if rest.len() >= 4
            && (rest[0] == b'U' as u16 || rest[0] == b'u' as u16)
            && (rest[1] == b'N' as u16 || rest[1] == b'n' as u16)
            && (rest[2] == b'C' as u16 || rest[2] == b'c' as u16)
            && rest[3] == 92
        {
            let candidate_len = 2 + (rest.len() - 4);
            if candidate_len <= 259 {
                let mut out = Vec::with_capacity(candidate_len);
                out.push(92);
                out.push(92);
                out.extend_from_slice(&rest[4..]);
                return PathBuf::from(OsString::from_wide(&out));
            }
        } else if rest.len() >= 3
            && rest[0] <= 127
            && (rest[0] as u8).is_ascii_alphabetic()
            && rest[1] == b':' as u16
            && (rest[2] == 92 || rest[2] == b'/' as u16)
            && rest.len() <= 259
        {
            return PathBuf::from(OsString::from_wide(rest));
        }
    }
    path.to_path_buf()
}

#[cfg(not(windows))]
#[allow(dead_code)]
pub fn strip_windows_verbatim_prefix(path: &Path) -> PathBuf {
    path.to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;

    #[cfg(windows)]
    #[test]
    fn win32_job_object_struct_size_matches_abi() {
        let expected_size = if cfg!(target_pointer_width = "64") {
            144
        } else {
            112
        };
        assert_eq!(win_job::job_extended_info_size(), expected_size);
    }

    #[test]
    fn sensitive_env_filter_blocks_secrets_and_allows_safe_vars() {
        let allow = vec!["PATH".to_string(), "DEEPSEEK_API_KEY".to_string()];
        assert!(is_allowed_env_name(OsStr::new("PATH"), &allow));
        assert!(is_allowed_env_name(OsStr::new("LC_MESSAGES"), &allow));
        assert!(!is_allowed_env_name(OsStr::new("DEEPSEEK_API_KEY"), &allow));
        assert!(!is_allowed_env_name(OsStr::new("GITHUB_TOKEN"), &allow));
        assert!(!is_allowed_env_name(
            OsStr::new("AWS_SECRET_ACCESS_KEY"),
            &allow
        ));
        assert!(!is_allowed_env_name(OsStr::new("DB_PASSWORD"), &allow));
        assert!(!is_allowed_env_name(OsStr::new("DATABASE_URL"), &allow));
        assert!(!is_allowed_env_name(OsStr::new("REDIS_DSN"), &allow));
        assert!(!is_allowed_env_name(OsStr::new("SESSION_COOKIE"), &allow));
        assert!(!is_allowed_env_name(OsStr::new("MY_APIKEY"), &allow));
        assert!(!is_allowed_env_name(OsStr::new("LC_SECRET_TOKEN"), &allow));
    }

    #[test]
    fn managed_child_is_reaped_transitions_after_terminate() {
        let mut cmd = if cfg!(windows) {
            let mut c = Command::new("cmd");
            c.args(["/C", "exit 0"]);
            c
        } else {
            let mut c = Command::new("sh");
            c.args(["-c", "exit 0"]);
            c
        };
        let child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn short-lived child");
        let mut managed = ManagedChild::attach(child, JobLimits::default()).expect("attach");
        assert!(!managed.is_reaped());
        managed.terminate_and_reap();
        assert!(managed.is_reaped());
    }
}

#[cfg(test)]
mod c_proc_4_env_tests {
    use super::is_allowed_env_name;
    use std::ffi::OsStr;

    #[test]
    fn allowlist_permits_benign_ai_and_x11_vars_while_blocking_non_posix_lc_and_hard_secrets() {
        let allowlist = vec![
            "TOKENIZERS_PARALLELISM".to_string(),
            "TIKTOKEN_CACHE_DIR".to_string(),
            "XAUTHORITY".to_string(),
            "SSH_AUTH_SOCK".to_string(),
            "MY_API_KEY".to_string(),
        ];
        assert!(is_allowed_env_name(
            OsStr::new("TOKENIZERS_PARALLELISM"),
            &allowlist
        ));
        assert!(is_allowed_env_name(
            OsStr::new("TIKTOKEN_CACHE_DIR"),
            &allowlist
        ));
        assert!(is_allowed_env_name(OsStr::new("XAUTHORITY"), &allowlist));
        assert!(is_allowed_env_name(OsStr::new("SSH_AUTH_SOCK"), &allowlist));
        assert!(!is_allowed_env_name(OsStr::new("MY_API_KEY"), &allowlist));
        assert!(is_allowed_env_name(OsStr::new("LC_MESSAGES"), &[]));
        assert!(!is_allowed_env_name(OsStr::new("LC_CUSTOM_SECRET"), &[]));
    }
}
