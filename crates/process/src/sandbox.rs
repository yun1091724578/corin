//! T3 子进程隔离边界与 fail-closed 沙箱能力协商（ADR 0005 / ADR 0015）。
//!
//! 默认 T3 载体提供独立地址空间、环境变量白名单清洗与 OS 进程树回收，**不等于** OS/Wasm 多租户安全沙箱；
//! 如需强制某项内核隔离能力，请使用 [`SandboxPolicy::strict`] 并搭配自定义 [`ProcessLauncher`]，
//! 平台或启动器未满足要求时在启动前即 fail-closed 拒绝。

use crate::os_job::{JobLimits, ManagedChild};
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::process::{Child, Command};

/// 沙箱策略执行模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SandboxEnforcement {
    /// 尽力应用宿主能力，未支持项不阻断启动（默认）。
    #[default]
    Advisory,
    /// Fail-closed：若启动器上报的 [`SandboxCapabilities`] 未覆盖策略要求的任一能力，则拒绝启动子进程。
    Strict,
}

/// 声明式 T3 子进程隔离策略。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SandboxPolicy {
    pub enforcement: SandboxEnforcement,
    pub deny_privilege_escalation: bool,
    pub deny_ui_access: bool,
    pub deny_network: bool,
    pub writable_paths: Vec<PathBuf>,
}

impl SandboxPolicy {
    pub fn strict() -> Self {
        Self {
            enforcement: SandboxEnforcement::Strict,
            ..Self::default()
        }
    }

    pub fn with_enforcement(mut self, enforcement: SandboxEnforcement) -> Self {
        self.enforcement = enforcement;
        self
    }

    pub fn with_deny_privilege_escalation(mut self, deny: bool) -> Self {
        self.deny_privilege_escalation = deny;
        self
    }

    pub fn with_deny_ui_access(mut self, deny: bool) -> Self {
        self.deny_ui_access = deny;
        self
    }

    pub fn with_deny_network(mut self, deny: bool) -> Self {
        self.deny_network = deny;
        self
    }

    pub fn with_writable_paths<I, P>(mut self, paths: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        self.writable_paths = paths.into_iter().map(Into::into).collect();
        self
    }

    pub fn validate_against(&self, caps: SandboxCapabilities) -> Result<(), String> {
        if self.enforcement == SandboxEnforcement::Advisory {
            return Ok(());
        }
        let mut missing = Vec::new();
        if !caps.process_tree_isolated {
            missing.push("process_tree_isolated");
        }
        if self.deny_privilege_escalation && !caps.no_new_privs {
            missing.push("deny_privilege_escalation (no_new_privs)");
        }
        if self.deny_ui_access && !caps.ui_isolated {
            missing.push("deny_ui_access (ui_isolated)");
        }
        if self.deny_network && !caps.network_isolated {
            missing.push("deny_network (network_isolated)");
        }
        if !self.writable_paths.is_empty() && !caps.fs_isolated {
            missing.push("writable_paths (fs_isolated)");
        }
        if missing.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "strict sandbox policy rejected launch: unsupported capabilities [{}]",
                missing.join(", ")
            ))
        }
    }
}

/// 启动器实际能够提供的隔离能力集合，供 [`SandboxPolicy::validate_against`] 校验。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SandboxCapabilities {
    pub env_filtered: bool,
    pub process_tree_isolated: bool,
    pub resource_limits_applied: bool,
    pub no_new_privs: bool,
    pub ui_isolated: bool,
    pub network_isolated: bool,
    pub fs_isolated: bool,
}

pub struct LaunchedProcess {
    pub child: Child,
    pub capabilities: SandboxCapabilities,
}

pub trait ProcessLauncher: Send + Sync + fmt::Debug {
    fn name(&self) -> &str;

    fn supported_capabilities(&self, policy: &SandboxPolicy) -> SandboxCapabilities;

    fn spawn(&self, cmd: &mut Command, policy: &SandboxPolicy) -> io::Result<LaunchedProcess>;

    /// Native backends may return a suspended child. Callers use launch_managed.
    fn spawn_managed(
        &self,
        cmd: &mut Command,
        policy: &SandboxPolicy,
        limits: JobLimits,
    ) -> io::Result<(ManagedChild, SandboxCapabilities)> {
        let launched = self.spawn(cmd, policy)?;
        let (child, ui) = ManagedChild::attach_with_ui_restrictions(
            launched.child,
            limits,
            policy.deny_ui_access,
        )?;
        let mut caps = launched.capabilities;
        caps.ui_isolated |= ui;
        Ok((child, caps))
    }
}

fn merge_host_capabilities(
    mut caps: SandboxCapabilities,
    limits: JobLimits,
    policy: &SandboxPolicy,
    post_managed: Option<&ManagedChild>,
) -> SandboxCapabilities {
    match post_managed {
        None => {
            caps.process_tree_isolated = caps.process_tree_isolated || cfg!(unix) || cfg!(windows);
            caps.resource_limits_applied =
                caps.resource_limits_applied || (cfg!(windows) && limits.has_explicit_limits());
            caps.ui_isolated = caps.ui_isolated || (cfg!(windows) && policy.deny_ui_access);
        }
        Some(managed) => {
            caps.process_tree_isolated = caps.process_tree_isolated || managed.is_tree_isolated();
            caps.resource_limits_applied = caps.resource_limits_applied
                || (limits.has_explicit_limits() && managed.has_job_limits());
        }
    }
    caps
}

/// Common admission for T3 and other protocols. Failed postchecks drop the managed tree.
pub fn launch_managed(
    cmd: &mut Command,
    launcher: &dyn ProcessLauncher,
    policy: &SandboxPolicy,
    limits: JobLimits,
) -> io::Result<(ManagedChild, SandboxCapabilities)> {
    let validate = |caps| {
        policy
            .validate_against(caps)
            .map_err(|e| io::Error::new(io::ErrorKind::Unsupported, e))
    };
    validate(merge_host_capabilities(
        launcher.supported_capabilities(policy),
        limits,
        policy,
        None,
    ))?;
    let (mut child, caps) = launcher.spawn_managed(cmd, policy, limits)?;
    let actual = merge_host_capabilities(caps, limits, policy, Some(&child));
    validate(actual)?;
    child.activate()?;
    Ok((child, actual))
}

#[derive(Debug, Default)]
pub struct DefaultProcessLauncher;

impl ProcessLauncher for DefaultProcessLauncher {
    fn name(&self) -> &str {
        "default"
    }

    fn supported_capabilities(&self, policy: &SandboxPolicy) -> SandboxCapabilities {
        SandboxCapabilities {
            env_filtered: false,
            process_tree_isolated: cfg!(unix),
            resource_limits_applied: false,
            no_new_privs: cfg!(target_os = "linux") && policy.deny_privilege_escalation,
            ui_isolated: false,
            network_isolated: false,
            fs_isolated: false,
        }
    }

    fn spawn(&self, cmd: &mut Command, policy: &SandboxPolicy) -> io::Result<LaunchedProcess> {
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        #[cfg(target_os = "linux")]
        if policy.deny_privilege_escalation {
            use std::os::unix::process::CommandExt;
            const PR_SET_NO_NEW_PRIVS: i32 = 38;
            extern "C" {
                fn prctl(option: i32, arg2: usize, arg3: usize, arg4: usize, arg5: usize) -> i32;
            }
            unsafe {
                cmd.pre_exec(|| {
                    if prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        let child = cmd.spawn()?;
        let capabilities = SandboxCapabilities {
            env_filtered: false,
            process_tree_isolated: cfg!(unix),
            resource_limits_applied: false,
            no_new_privs: cfg!(target_os = "linux") && policy.deny_privilege_escalation,
            ui_isolated: false,
            network_isolated: false,
            fs_isolated: false,
        };
        Ok(LaunchedProcess {
            child,
            capabilities,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DefaultProcessLauncher, ProcessLauncher, SandboxCapabilities, SandboxEnforcement,
        SandboxPolicy,
    };
    use std::path::PathBuf;

    #[test]
    fn managed_preflight_only_claims_host_supported_controls() {
        let policy = SandboxPolicy::strict().with_deny_ui_access(true);
        let pre = super::merge_host_capabilities(
            DefaultProcessLauncher.supported_capabilities(&policy),
            crate::JobLimits::default(),
            &policy,
            None,
        );
        assert!(!pre.env_filtered);
        assert!(pre.process_tree_isolated);
        assert_eq!(pre.ui_isolated, cfg!(windows));
        assert!(!pre.resource_limits_applied);
    }

    #[test]
    fn strict_sandbox_rejects_unsupported_capabilities_before_spawn() {
        let launcher = DefaultProcessLauncher;
        let policy = SandboxPolicy::strict().with_deny_network(true);
        let caps = launcher.supported_capabilities(&policy);
        let err = policy
            .validate_against(caps)
            .expect_err("strict network deny must fail closed on DefaultProcessLauncher");
        assert!(err.contains("network_isolated"));

        let fs_policy = SandboxPolicy::strict().with_writable_paths([PathBuf::from("/tmp")]);
        let fs_err = fs_policy
            .validate_against(launcher.supported_capabilities(&fs_policy))
            .expect_err("strict writable_paths must fail closed on DefaultProcessLauncher");
        assert!(fs_err.contains("fs_isolated"));

        let advisory = SandboxPolicy::default()
            .with_enforcement(SandboxEnforcement::Advisory)
            .with_deny_network(true);
        assert!(advisory
            .validate_against(SandboxCapabilities::default())
            .is_ok());
    }

    #[test]
    fn default_launcher_spawn_never_claims_unverified_os_capabilities() {
        let launcher = DefaultProcessLauncher;
        let policy = SandboxPolicy::default()
            .with_deny_ui_access(true)
            .with_deny_privilege_escalation(true);
        let mut cmd = if cfg!(windows) {
            let mut c = std::process::Command::new("cmd");
            c.args(["/C", "exit 0"]);
            c
        } else {
            std::process::Command::new("true")
        };
        let mut launched = launcher.spawn(&mut cmd, &policy).expect("spawn");
        let _ = launched.child.wait();
        assert!(!launched.capabilities.ui_isolated);
        assert!(!launched.capabilities.env_filtered);
        assert!(!launched.capabilities.resource_limits_applied);
        assert_eq!(launched.capabilities.process_tree_isolated, cfg!(unix));
        assert_eq!(
            launched.capabilities.no_new_privs,
            cfg!(target_os = "linux")
        );
    }
}
