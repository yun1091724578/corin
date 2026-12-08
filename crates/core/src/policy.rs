//! 通用宿主治理策略：方法白名单（[`MethodAllowList`]）与生命周期预算入口。
//!
//! 策略直接存放在 `ctx.store` 扩展槽中（per-App 隔离，随 `App`/`Store` 自动释放），
//! 零 `unsafe`、与载体无关，统一覆盖 T1 与 T3 经由受管调用管线发起的方法调用。

use crate::{App, CallerIdentity, Ctx, LifecyclePolicy, Plugin, UID_DISPOSED};
use std::collections::BTreeSet;
use std::sync::Arc;

/// 设置**单个 App** 的生命周期三段等待预算（apply / drain / dispose）。
///
/// 底层直接写入 `ctx.store`，不同 `App` 互不影响。
/// 任一项传入 `Some(0)` 会返回 `Err` 且不改动当前生效配置。
pub fn set_lifecycle_policy_for(
    ctx: &Ctx,
    policy: LifecyclePolicy,
) -> std::result::Result<(), String> {
    ctx.store.set_lifecycle_policy(policy)
}

/// 读取**单个 App** 当前的生命周期等待预算。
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

/// 宿主管理调用入口的方法白名单策略（默认拒绝）。
///
/// 生效范围（见 `docs/support-contract.md`）：
/// - **覆盖**：宿主管理的 `Context::call_iface`、`Context::call_iface_stream`
///   （以及基于它们构建的强类型 `<Trait>Client`、T1/T3 跨载体调用）；
/// - **身份来源**：直接取自内核绑定到调用点 `Context` 所属 `Fiber` 的 [`CallerIdentity`]
///   （`fiber_uid` / `plugin` / 不可变 `row_label` / `is_root`），与 `TraceSink` 完全解耦；
/// - **不覆盖**：同进程原生 `Ctx::get` / `Ctx::require` / `Ctx::require_as` / `Ctx::iface`
///   （含 `#[cordis::service]` 生成的 `<Trait>Service::local_direct` 显式旁路）、以及弱类型事件派发
///   （`emit` / `parallel` / `serial` / `bail` / `waterfall`）。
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
    /// 构造默认拒绝的白名单（默认放行存活的宿主根上下文 `is_root = true`）。
    pub fn new() -> Self {
        Self {
            allow_root: true,
            rules: Vec::new(),
        }
    }

    /// 构造严格全拒绝白名单（连同宿主根上下文也必须显式放行）。
    pub fn deny_all() -> Self {
        Self {
            allow_root: false,
            rules: Vec::new(),
        }
    }

    /// 设置是否默认放行存活的宿主根上下文（`CallerIdentity::is_root == true`）。
    pub fn with_allow_root(mut self, allow: bool) -> Self {
        self.allow_root = allow;
        self
    }

    /// 放行指定宿主绑定标签（`row_label`）调用 `service.method`。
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

    /// 放行指定宿主绑定标签调用 `service` 的一组方法。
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

    /// 放行指定宿主绑定标签调用 `service` 的全部方法。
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

    /// 放行指定插件名调用 `service.method`。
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

    /// 放行指定插件名调用 `service` 的一组方法。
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

    /// 放行指定插件名调用 `service` 的全部方法。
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

    /// 放行指定 fiber uid 调用 `service.method`。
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

    /// 放行指定 fiber uid 调用 `service` 的全部方法。
    pub fn allow_uid_service(mut self, fiber_uid: u64, service: impl Into<String>) -> Self {
        self.rules.push(AllowRule {
            caller: CallerRule::Uid(fiber_uid),
            service: service.into(),
            method: MethodRule::AllMethods,
        });
        self
    }

    /// 桥接插件静态声明与方法白名单：按插件名放行其声明的 `inject ∪ optional_inject` 全部服务。
    ///
    /// 这只是显式授权辅助，宿主仍需自己决定是否调用——未调用时白名单保持默认拒绝。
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

    /// 桥接插件静态声明与宿主绑定标签：按 `row_label` 放行插件声明的 `inject ∪ optional_inject` 全部服务。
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

    /// 判定由宿主绑定的 `caller` 是否允许调用 `service.method`。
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

/// 私有扩展槽包装：防止进程内插件通过公开 `Store::set_extension::<MethodAllowList>` 伪造回读值。
#[derive(Clone)]
struct InstalledMethodAllowList(MethodAllowList);

/// 为单个 App 安装或清除宿主方法白名单策略。
///
/// 传 `Some(policy)` 后，本 `App` 上所有经由 `Context::call_iface` 与 `Context::call_iface_stream`
/// 发起的方法调用都会在执行前按宿主绑定的 [`CallerIdentity`] 校验白名单（默认拒绝）；
/// 传 `None` 清除白名单限制。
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

/// 读取单个 App 当前安装的方法白名单策略（未安装时为 `None`）。
pub fn method_allow_list_for(ctx: &Ctx) -> Option<MethodAllowList> {
    ctx.store
        .extension::<InstalledMethodAllowList>()
        .map(|installed| installed.0)
}
