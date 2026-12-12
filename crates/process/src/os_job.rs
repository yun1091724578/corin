use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::process::Stdio;
use std::process::{Child, Command, ExitStatus};
#[cfg(unix)]
use std::time::Duration;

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobLimits {
    pub job_memory_limit_bytes: Option<usize>,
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

    pub(crate) struct WinJobHandle(*mut c_void);

    unsafe impl Send for WinJobHandle {}

    impl WinJobHandle {
        pub(crate) fn create(limits: JobLimits) -> io::Result<Self> {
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

        pub(crate) fn assign(&self, child: &impl AsRawHandle) -> io::Result<()> {
            let proc_handle = child.as_raw_handle();
            let ok = unsafe { AssignProcessToJobObject(self.0, proc_handle) };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        pub(crate) fn terminate(&self) {
            unsafe {
                let _ = TerminateJobObject(self.0, 1);
            }
        }

        pub(crate) fn apply_ui_restrictions(&self) -> io::Result<()> {
            let ui = JobObjectBasicUiRestrictions {
                ui_restrictions_class: JOB_OBJECT_UILIMIT_ALL,
            };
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

#[cfg(windows)]
mod suspended {
    use std::io;
    use std::os::windows::{
        io::{AsRawHandle, OwnedHandle, RawHandle},
        process::ExitStatusExt,
    };
    use std::process::ExitStatus;

    #[link(name = "kernel32")]
    extern "system" {
        fn TerminateProcess(handle: RawHandle, code: u32) -> i32;
        fn WaitForSingleObject(handle: RawHandle, ms: u32) -> u32;
        fn GetExitCodeProcess(handle: RawHandle, code: *mut u32) -> i32;
        fn ResumeThread(handle: RawHandle) -> u32;
    }

    /// A newly created Windows process with its primary thread still suspended.
    /// Dropping the owner before activation also reaps the process.
    pub struct SuspendedChild {
        pub process: OwnedHandle,
        pub thread: OwnedHandle,
        pub pid: u32,
        pub stdin: Option<std::fs::File>,
        pub stdout: Option<std::fs::File>,
        pub stderr: Option<std::fs::File>,
        /// Keep native backend resources alive until process termination.
        pub lease: Option<std::sync::Arc<dyn Send + Sync>>,
    }
    impl SuspendedChild {
        pub(super) fn resume(&self) -> io::Result<()> {
            if unsafe { ResumeThread(self.thread.as_raw_handle()) } != 1 {
                return Err(io::Error::other(
                    "primary thread was not suspended exactly once",
                ));
            }
            Ok(())
        }
        pub(super) fn try_wait(&self) -> io::Result<Option<ExitStatus>> {
            let h = self.process.as_raw_handle();
            let mut code = 0;
            match unsafe { WaitForSingleObject(h, 0) } {
                258 => Ok(None),
                0 if unsafe { GetExitCodeProcess(h, &mut code) } != 0 => {
                    Ok(Some(ExitStatus::from_raw(code)))
                }
                _ => Err(io::Error::last_os_error()),
            }
        }
    }
    impl Drop for SuspendedChild {
        fn drop(&mut self) {
            let h = self.process.as_raw_handle();
            unsafe {
                if WaitForSingleObject(h, 0) == 258 {
                    TerminateProcess(h, 1);
                    WaitForSingleObject(h, 5000);
                }
            }
        }
    }
}
#[cfg(windows)]
pub use suspended::SuspendedChild;

pub type ProcessInput = Box<dyn std::io::Write + Send>;
pub type ProcessOutput = Box<dyn std::io::Read + Send>;
pub type ProcessStdio = (
    Option<ProcessInput>,
    Option<ProcessOutput>,
    Option<ProcessOutput>,
);

enum ChildOwner {
    Standard(Child),
    #[cfg(windows)]
    Native(Box<SuspendedChild>),
}

pub struct ManagedChild {
    child: Option<ChildOwner>,
    leases: Vec<std::sync::Arc<dyn Send + Sync>>,
    #[cfg(windows)]
    job: Option<WinJobHandle>,
}

impl ManagedChild {
    /// Hold a host resource for the lifetime of the supervised process.
    pub fn with_lease(mut self, lease: std::sync::Arc<dyn Send + Sync>) -> Self {
        self.leases.push(lease);
        self
    }

    pub fn attach(child: Child, limits: JobLimits) -> io::Result<Self> {
        let (managed, _) = Self::attach_with_ui_restrictions(child, limits, false)?;
        Ok(managed)
    }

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
                child: Some(ChildOwner::Standard(child)),
                leases: Vec::new(),
                #[cfg(windows)]
                job,
            },
            ui_applied,
        ))
    }

    /// Attach before running the first instruction. Activation belongs to launch_managed.
    #[cfg(windows)]
    pub fn attach_suspended(
        child: SuspendedChild,
        limits: JobLimits,
        deny_ui: bool,
    ) -> io::Result<Self> {
        let job = WinJobHandle::create(limits)?;
        if deny_ui {
            job.apply_ui_restrictions()?;
        }
        job.assign(&child.process)?;
        Ok(Self {
            child: Some(ChildOwner::Native(Box::new(child))),
            leases: Vec::new(),
            job: Some(job),
        })
    }

    pub(crate) fn activate(&mut self) -> io::Result<()> {
        #[cfg(windows)]
        if let Some(ChildOwner::Native(native)) = &self.child {
            native.resume()?;
        }
        Ok(())
    }

    pub fn id(&self) -> Option<u32> {
        self.child.as_ref().map(|owner| match owner {
            ChildOwner::Standard(child) => child.id(),
            #[cfg(windows)]
            ChildOwner::Native(child) => child.pid,
        })
    }

    pub fn take_stdio(&mut self) -> ProcessStdio {
        fn boxed(
            input: Option<impl std::io::Write + Send + 'static>,
            out: Option<impl std::io::Read + Send + 'static>,
            err: Option<impl std::io::Read + Send + 'static>,
        ) -> ProcessStdio {
            (
                input.map(|x| Box::new(x) as ProcessInput),
                out.map(|x| Box::new(x) as ProcessOutput),
                err.map(|x| Box::new(x) as ProcessOutput),
            )
        }
        #[cfg(windows)]
        if let Some(ChildOwner::Native(native)) = &mut self.child {
            return boxed(
                native.stdin.take(),
                native.stdout.take(),
                native.stderr.take(),
            );
        }
        match self.child_mut() {
            Some(child) => boxed(child.stdin.take(), child.stdout.take(), child.stderr.take()),
            None => (None, None, None),
        }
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
            let Some(id) = self.id() else {
                return false;
            };
            let Ok(pid) = i32::try_from(id) else {
                return false;
            };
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

    /// Only standard library children expose a Child. Use take_stdio and id for either carrier.
    pub fn child_mut(&mut self) -> Option<&mut Child> {
        match self.child.as_mut()? {
            ChildOwner::Standard(child) => Some(child),
            #[cfg(windows)]
            ChildOwner::Native(_) => None,
        }
    }

    pub fn is_reaped(&self) -> bool {
        self.child.is_none()
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = match self.child.as_mut() {
            Some(ChildOwner::Standard(child)) => child.try_wait()?,
            #[cfg(windows)]
            Some(ChildOwner::Native(child)) => child.try_wait()?,
            None => None,
        };
        if status.is_some() {
            #[cfg(windows)]
            self.job.take();
            self.child.take();
            self.leases.clear();
        }
        Ok(status)
    }

    pub fn terminate_fast(&mut self) {
        #[cfg(windows)]
        {
            if let Some(job) = self.job.as_ref() {
                job.terminate();
                return;
            }
        }
        if let Some(child) = self.child_mut() {
            #[cfg(unix)]
            let _ = signal_process_group(child.id(), POSIX_SIGKILL);
            let _ = child.kill();
        }
    }

    pub fn terminate_and_reap(&mut self) {
        let _leases = std::mem::take(&mut self.leases);
        #[cfg(windows)]
        {
            if let Some(job) = self.job.take() {
                job.terminate();
                drop(job);
                if let Some(ChildOwner::Standard(mut child)) = self.child.take() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                return;
            }
        }
        if let Some(ChildOwner::Standard(mut child)) = self.child.take() {
            kill_process_tree(&mut child);
        }
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        self.terminate_and_reap();
    }
}

/// Send `sig` to the whole process group led by `pid`. Returns `true` when at least one process in
/// the group still exists to receive it (`kill(-pgid, sig) == 0`); `sig == 0` is a pure liveness probe.
#[cfg(unix)]
fn signal_process_group(pid: u32, sig: i32) -> bool {
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    if let Ok(pgid) = i32::try_from(pid) {
        if pgid > 0 {
            return unsafe { kill(-pgid, sig) } == 0;
        }
    }
    false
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
const POSIX_SIGNAL_PROBE: i32 = 0;

/// Terminate the managed process group: SIGTERM, then wait until **every** process in the group is
/// gone (not just the leader) before declaring success; escalate to SIGKILL for any survivors.
#[cfg(unix)]
pub fn kill_process_tree(child: &mut Child) {
    let pid = child.id();
    signal_process_group(pid, POSIX_SIGTERM);
    for _ in 0..10 {
        let _ = child.try_wait();
        if !signal_process_group(pid, POSIX_SIGNAL_PROBE) {
            let _ = child.wait();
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

#[cfg(windows)]
pub fn strip_windows_verbatim_prefix(path: &Path) -> PathBuf {
    use std::ffi::OsString;
    use std::os::windows::ffi::{OsStrExt, OsStringExt};

    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.len() >= 4 && wide[0] == 92 && wide[1] == 92 && wide[2] == 63 && wide[3] == 92 {
        let rest = &wide[4..];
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
