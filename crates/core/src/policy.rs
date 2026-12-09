use crate::{App, CallerIdentity, Ctx, LifecyclePolicy, Plugin, UID_DISPOSED};
use std::collections::BTreeSet;
use std::sync::Arc;

pub fn set_lifecycle_policy_for(
    ctx: &Ctx,
    policy: LifecyclePolicy,
) -> std::result::Result<(), String> {
    ctx.store.set_lifecycle_policy(policy)
}

pub fn lifecycle_policy_for(ctx: &Ctx) -> LifecyclePolicy {
    ctx.store.lifecycle_policy()
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CallerRule {
    Row(String),
    Plugin(String),
    Uid(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum MethodRule {
    Exact(String),
    AllMethods,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AllowRule {
    caller: CallerRule,
    service: String,
    method: MethodRule,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MethodAllowList {
    allow_root: bool,
    rules: Vec<AllowRule>,
}

impl Default for MethodAllowList {
    fn default() -> Self {
        Self::new()
    }
}

impl MethodAllowList {
    pub fn new() -> Self {
        Self {
            allow_root: true,
            rules: Vec::new(),
        }
    }

    pub fn deny_all() -> Self {
        Self {
            allow_root: false,
            rules: Vec::new(),
        }
    }

    pub fn with_allow_root(mut self, allow: bool) -> Self {
        self.allow_root = allow;
        self
    }

    pub fn allow_row_method(
        mut self,
        row_label: impl Into<String>,
        service: impl Into<String>,
        method: impl Into<String>,
    ) -> Self {
        self.rules.push(AllowRule {
            caller: CallerRule::Row(row_label.into()),
            service: service.into(),
            method: MethodRule::Exact(method.into()),
        });
        self
    }

    pub fn allow_row_methods<I, S>(
        mut self,
        row_label: impl Into<String>,
        service: impl Into<String>,
        methods: I,
    ) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let row_label = row_label.into();
        let service = service.into();
        for method in methods {
            self.rules.push(AllowRule {
                caller: CallerRule::Row(row_label.clone()),
                service: service.clone(),
                method: MethodRule::Exact(method.into()),
            });
        }
        self
    }

    pub fn allow_row_service(
        mut self,
        row_label: impl Into<String>,
        service: impl Into<String>,
    ) -> Self {
        self.rules.push(AllowRule {
            caller: CallerRule::Row(row_label.into()),
            service: service.into(),
            method: MethodRule::AllMethods,
        });
        self
    }

    pub fn allow_plugin_method(
        mut self,
        plugin: impl Into<String>,
        service: impl Into<String>,
        method: impl Into<String>,
    ) -> Self {
        self.rules.push(AllowRule {
            caller: CallerRule::Plugin(plugin.into()),
            service: service.into(),
            method: MethodRule::Exact(method.into()),
        });
        self
    }

    pub fn allow_plugin_methods<I, S>(
        mut self,
        plugin: impl Into<String>,
        service: impl Into<String>,
        methods: I,
    ) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let plugin = plugin.into();
        let service = service.into();
        for method in methods {
            self.rules.push(AllowRule {
                caller: CallerRule::Plugin(plugin.clone()),
                service: service.clone(),
                method: MethodRule::Exact(method.into()),
            });
        }
        self
    }

    pub fn allow_plugin_service(
        mut self,
        plugin: impl Into<String>,
        service: impl Into<String>,
    ) -> Self {
        self.rules.push(AllowRule {
            caller: CallerRule::Plugin(plugin.into()),
            service: service.into(),
            method: MethodRule::AllMethods,
        });
        self
    }

    pub fn allow_uid_method(
        mut self,
        fiber_uid: u64,
        service: impl Into<String>,
        method: impl Into<String>,
    ) -> Self {
        self.rules.push(AllowRule {
            caller: CallerRule::Uid(fiber_uid),
            service: service.into(),
            method: MethodRule::Exact(method.into()),
        });
        self
    }

    pub fn allow_uid_service(mut self, fiber_uid: u64, service: impl Into<String>) -> Self {
        self.rules.push(AllowRule {
            caller: CallerRule::Uid(fiber_uid),
            service: service.into(),
            method: MethodRule::AllMethods,
        });
        self
    }

    pub fn allow_plugin_declared_injects(mut self, plugin: &dyn Plugin) -> Self {
        let services: BTreeSet<String> = plugin
            .inject()
            .0
            .iter()
            .map(|(name, _)| name.to_string())
            .chain(plugin.optional_inject())
            .collect();
        let name = plugin.name().to_string();
        for service in services {
            self = self.allow_plugin_service(name.clone(), service);
        }
        self
    }

    pub fn allow_row_declared_injects(
        mut self,
        row_label: impl Into<String>,
        plugin: &dyn Plugin,
    ) -> Self {
        let services: BTreeSet<String> = plugin
            .inject()
            .0
            .iter()
            .map(|(name, _)| name.to_string())
            .chain(plugin.optional_inject())
            .collect();
        let row_label = row_label.into();
        for service in services {
            self = self.allow_row_service(row_label.clone(), service);
        }
        self
    }

    pub fn check(
        &self,
        caller: &CallerIdentity,
        service: &str,
        method: &str,
    ) -> std::result::Result<(), String> {
        if caller.fiber_uid == UID_DISPOSED {
            return Err("调用方上下文已处置（UID_DISPOSED），拒绝调用".to_string());
        }
        if caller.is_root && self.allow_root {
            return Ok(());
        }
        let allowed = self.rules.iter().any(|rule| {
            if rule.service != service {
                return false;
            }
            let method_ok = match &rule.method {
                MethodRule::AllMethods => true,
                MethodRule::Exact(allowed_method) => allowed_method == method,
            };
            if !method_ok {
                return false;
            }
            match &rule.caller {
                CallerRule::Row(label) => caller.row_label.as_deref() == Some(label.as_str()),
                CallerRule::Plugin(name) => caller.plugin == *name,
                CallerRule::Uid(uid) => caller.fiber_uid == *uid,
            }
        });
        if allowed {
            Ok(())
        } else {
            Err(format!("白名单未授权 {caller} 调用 {service}.{method}"))
        }
    }
}

#[derive(Clone)]
struct InstalledMethodAllowList(MethodAllowList);

pub fn set_method_allow_list_for(app: &App, policy: Option<MethodAllowList>) {
    match policy {
        Some(policy) => {
            let shared = Arc::new(policy.clone());
            app.set_call_auth_hook(Some(Arc::new(
                move |caller: &CallerIdentity, service: &str, method: &str| {
                    shared.check(caller, service, method)
                },
            )));
            app.store.set_extension(InstalledMethodAllowList(policy));
        }
        None => {
            app.set_call_auth_hook(None);
            app.store.remove_extension::<InstalledMethodAllowList>();
        }
    }
}

pub fn method_allow_list_for(ctx: &Ctx) -> Option<MethodAllowList> {
    ctx.store
        .extension::<InstalledMethodAllowList>()
        .map(|installed| installed.0)
}
