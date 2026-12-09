use std::cell::RefCell;
use std::sync::{Arc, Condvar, Mutex, Weak};

use corin_core::{
    plugin_fn, with_provision, Config, Context, Ctx, Disposable, Dyn, Error, ExternValue, Inject,
    Plugin,
};

thread_local! {
    static ACTIVE_REGISTRY_GATES: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

struct GenGate {
    state: Mutex<(bool, usize)>,
    cv: Condvar,
}

struct GenGateGuard<'a> {
    gate: &'a GenGate,
    reentrant: bool,
}

impl Drop for GenGateGuard<'_> {
    fn drop(&mut self) {
        let addr = self.gate as *const GenGate as usize;
        ACTIVE_REGISTRY_GATES.with(|stack| {
            let mut stack = stack.borrow_mut();
            if let Some(pos) = stack.iter().rposition(|&x| x == addr) {
                stack.remove(pos);
            }
        });
        if !self.reentrant {
            let mut st = self.gate.state.lock().unwrap_or_else(|e| e.into_inner());
            st.1 = st.1.saturating_sub(1);
            if st.1 == 0 {
                self.gate.cv.notify_all();
            }
        }
    }
}

impl GenGate {
    fn new() -> Self {
        Self {
            state: Mutex::new((true, 0)),
            cv: Condvar::new(),
        }
    }

    fn try_enter(&self) -> Option<GenGateGuard<'_>> {
        let addr = self as *const GenGate as usize;
        let reentrant = ACTIVE_REGISTRY_GATES.with(|stack| stack.borrow().contains(&addr));
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !st.0 {
            return None;
        }
        if !reentrant {
            st.1 += 1;
        }
        drop(st);
        ACTIVE_REGISTRY_GATES.with(|stack| stack.borrow_mut().push(addr));
        Some(GenGateGuard {
            gate: self,
            reentrant,
        })
    }

    fn retire(&self) {
        let addr = self as *const GenGate as usize;
        let same_thread = ACTIVE_REGISTRY_GATES.with(|stack| stack.borrow().contains(&addr));
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.0 = false;
        if same_thread {
            return;
        }
        while st.1 > 0 {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }
}

pub const HANDLE_KEY: &str = "registry.local";

#[corin::service(name = "registry", version = 1)]
pub trait Registry {
    async fn put(&self, name: String, value: Config) -> Result<(), String>;

    async fn replace(&self, name: String, value: Config) -> Result<(), String>;

    async fn get(&self, name: String) -> Result<Option<Config>, String>;

    async fn names(&self) -> Result<Vec<String>, String>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotState {
    Pending,
    Active,
    Removing,
}

pub struct RegistryHandle {
    ctx: Weak<Context>,
    gate: Arc<GenGate>,
    names: Mutex<Vec<(String, SlotState)>>,
}

impl RegistryHandle {
    pub fn put(self: &Arc<Self>, name: &str, value: Dyn) -> Result<Disposable, Error> {
        if name == HANDLE_KEY || name == RegistryService::KEY {
            return Err(format!("槽位 \"{name}\" 为注册表保留键，不能覆写").into());
        }
        let _gate = self.gate.try_enter().ok_or_else(|| -> Error {
            "注册表已卸载或重启：请重新获取 corin_components::registry::handle()".into()
        })?;
        let ctx = self.live_ctx()?;
        {
            let mut names = self.names.lock().unwrap();
            if let Some((_, state)) = names.iter().find(|(existing, _)| existing == name) {
                return match state {
                    SlotState::Removing => Err(format!(
                        "槽位 \"{name}\" 正在卸载清理中：请等待卸载完成后再注册"
                    )
                    .into()),
                    SlotState::Pending | SlotState::Active => {
                        Err(format!("槽位 \"{name}\" 已经注册过：原地换值请用 replace").into())
                    }
                };
            }
            names.push((name.to_string(), SlotState::Pending));
        }
        let provided = match ctx.provide(name, value) {
            Ok(provided) => provided,
            Err(err) => {
                self.names
                    .lock()
                    .unwrap()
                    .retain(|(existing, _)| existing != name);
                return Err(err);
            }
        };
        {
            let mut names = self.names.lock().unwrap();
            if let Some((_, state)) = names.iter_mut().find(|(existing, _)| existing == name) {
                *state = SlotState::Active;
            }
        }
        drop(_gate);
        let table = Arc::downgrade(self);
        let name_owned = name.to_string();
        Ok(Disposable::new(move || {
            Box::pin(async move {
                if let Some(table) = table.upgrade() {
                    let mut names = table.names.lock().unwrap();
                    if let Some((_, state)) = names
                        .iter_mut()
                        .find(|(existing, _)| existing == &name_owned)
                    {
                        *state = SlotState::Removing;
                    }
                }
                struct SlotCleanup {
                    table: Weak<RegistryHandle>,
                    name: String,
                }
                impl Drop for SlotCleanup {
                    fn drop(&mut self) {
                        if let Some(table) = self.table.upgrade() {
                            table
                                .names
                                .lock()
                                .unwrap()
                                .retain(|(existing, _)| existing != &self.name);
                        }
                    }
                }
                let _cleanup = SlotCleanup {
                    table,
                    name: name_owned,
                };
                provided.run().await;
            })
        }))
    }

    pub fn replace(&self, name: &str, value: Dyn) -> Result<(), Error> {
        let _gate = self.gate.try_enter().ok_or_else(|| -> Error {
            "注册表已卸载或重启：请重新获取 corin_components::registry::handle()".into()
        })?;
        let ctx = self.live_ctx()?;
        if !self
            .names
            .lock()
            .unwrap()
            .iter()
            .any(|(existing, state)| existing == name && *state == SlotState::Active)
        {
            return Err(format!("槽位 \"{name}\" 还没注册过：先 put 再 replace").into());
        }
        ctx.set(name, value)
    }

    pub fn get(&self, name: &str) -> Option<Dyn> {
        let _gate = self.gate.try_enter()?;
        let ctx = self.ctx.upgrade()?;
        if !ctx.is_active() {
            return None;
        }
        if !self
            .names
            .lock()
            .unwrap()
            .iter()
            .any(|(existing, state)| existing == name && *state == SlotState::Active)
        {
            return None;
        }
        ctx.get(name)
    }

    pub fn names(&self) -> Vec<String> {
        let Some(_gate) = self.gate.try_enter() else {
            return Vec::new();
        };
        let Some(ctx) = self.ctx.upgrade() else {
            return Vec::new();
        };
        if !ctx.is_active() {
            return Vec::new();
        }
        self.names
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, state)| *state == SlotState::Active)
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn live_ctx(&self) -> Result<Ctx, Error> {
        let ctx = self.ctx.upgrade().ok_or_else(|| -> Error {
            "注册表已卸载：请重新挂载 corin_components::registry::plugin()".into()
        })?;
        if !ctx.is_active() {
            return Err(
                "注册表不在运行（未激活或正在卸载）：槽位只能在它 ACTIVE 时注册或换值".into(),
            );
        }
        Ok(ctx)
    }
}

pub fn handle(ctx: &Ctx) -> Option<Arc<RegistryHandle>> {
    ctx.get(HANDLE_KEY)
        .and_then(|value| value.downcast::<RegistryHandle>())
}

pub fn plugin() -> Arc<dyn Plugin> {
    with_provision(
        plugin_fn(
            "registry",
            Inject::default(),
            |ctx: Ctx, _config: Config| {
                Box::pin(async move {
                    let gate = Arc::new(GenGate::new());
                    let handle = Arc::new(RegistryHandle {
                        ctx: ctx.downgrade(),
                        gate: gate.clone(),
                        names: Mutex::new(Vec::new()),
                    });
                    ctx.provide(HANDLE_KEY, Dyn::shared(handle.clone()))?;
                    RegistryService::provide(&ctx, Arc::new(TypedFace { handle }))?;
                    let _retire = ctx.effect(move |_| {
                        Disposable::sync(move || {
                            gate.retire();
                        })
                    });
                    Ok(())
                })
            },
        ),
        vec![RegistryService::KEY.to_string(), HANDLE_KEY.to_string()],
    )
}

struct TypedFace {
    handle: Arc<RegistryHandle>,
}

#[corin::service_impl]
impl Registry for TypedFace {
    async fn put(&self, name: String, value: Config) -> Result<(), String> {
        self.handle
            .put(&name, Dyn::new(ExternValue(value)))
            .map(|_| ())
            .map_err(|err| err.to_string())
    }

    async fn replace(&self, name: String, value: Config) -> Result<(), String> {
        self.handle
            .replace(&name, Dyn::new(ExternValue(value)))
            .map_err(|err| err.to_string())
    }

    async fn get(&self, name: String) -> Result<Option<Config>, String> {
        Ok(self.handle.get(&name).and_then(|value| {
            value
                .downcast::<ExternValue>()
                .map(|exposed| exposed.0.clone())
        }))
    }

    async fn names(&self) -> Result<Vec<String>, String> {
        Ok(self.handle.names())
    }
}
