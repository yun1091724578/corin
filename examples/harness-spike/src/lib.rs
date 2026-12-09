use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use corin::core::{
    plugin_fn, with_provision, App, BoxFuture, Config, Context, Ctx, Dyn, Error, ExternValue,
    Fiber, FiberState, Iface, IfaceRef, Inject, Plugin, Ret, ScopeAnchor,
};
use corin::typed::events::decode_ret;
use corin::{config, events, plugin, service, service_impl};
use corin_components::registry::{self, RegistryHandle};
use serde_json::{json, Value};

#[derive(Clone, Debug, PartialEq, ::corin::serde::Serialize, ::corin::serde::Deserialize)]
#[serde(crate = "::corin::serde")]
pub struct Invoke {
    pub agent: String,
    pub tool: String,
    pub input: Value,
    pub output: Value,
    pub stages: Vec<String>,
}

impl Invoke {
    pub fn plan(agent: &str, tool: &str, input: Value) -> Self {
        Self {
            agent: agent.to_string(),
            tool: tool.to_string(),
            input,
            output: Value::Null,
            stages: Vec::new(),
        }
    }

    pub fn json(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

#[derive(Clone, Debug, PartialEq, ::corin::serde::Serialize, ::corin::serde::Deserialize)]
#[serde(crate = "::corin::serde")]
pub struct Step {
    pub agent: String,
    pub round: u32,
}

#[derive(Clone, Debug, PartialEq, ::corin::serde::Serialize, ::corin::serde::Deserialize)]
#[serde(crate = "::corin::serde")]
pub struct Plan {
    pub tool: String,
    pub input: Value,
}

#[events]
#[derive(Clone, Debug)]
pub enum HarnessEvents {
    #[event("agent/pre-step")]
    PreStep(Step),
    #[event("tools/before-invoke", mode = "waterfall")]
    BeforeInvoke(Invoke),
    #[event("tools/invoke", mode = "bail")]
    RunTool(Invoke),
}

#[derive(Clone, Debug, PartialEq, ::corin::serde::Serialize, ::corin::serde::Deserialize)]
#[serde(crate = "::corin::serde")]
pub struct Report {
    pub agent: String,
    pub adapter: String,
    pub rounds: u32,
    pub tools: Vec<String>,
    pub unanswered: Vec<String>,
    pub seqs: Vec<u64>,
    pub stages: Vec<String>,
}

#[service(name = "tools", version = 1)]
pub trait Tools {
    async fn register(
        &self,
        owner: u64,
        name: String,
        desc: String,
        iface: Option<String>,
    ) -> Result<(), String>;

    async fn unregister(&self, owner: u64, name: String) -> Result<(), String>;

    async fn names(&self, owners: Vec<u64>) -> Result<Vec<String>, String>;

    async fn call(&self, owners: Vec<u64>, name: String, input: Config) -> Result<Config, String>;
}

#[service(name = "llm", version = 1)]
pub trait Llm {
    async fn adapter(&self) -> Result<String, String>;

    async fn plan(&self, prompt: String) -> Result<Vec<Plan>, String>;
}

#[service(name = "sessions", version = 1)]
pub trait Sessions {
    async fn append(&self, record: Config) -> Result<u64, String>;
    async fn tail(&self, count: u32) -> Result<Vec<Config>, String>;
    async fn next_seq(&self) -> Result<u64, String>;
}

#[service(name = "agent", version = 1)]
pub trait Agent {
    async fn run(&self, prompt: String) -> Result<Report, String>;
    async fn adapter(&self) -> Result<String, String>;
    async fn tools(&self) -> Result<Vec<String>, String>;
}

pub fn agent_scope(base: &Ctx) -> Ctx {
    let slot: Arc<Mutex<Option<Weak<ScopeAnchor>>>> = Arc::new(Mutex::new(None));
    let slot_in = slot.clone();
    let scoped = base.filter(Arc::new(move |hook_ctx: &Ctx| {
        let Some(mine) = slot_in.lock().unwrap().as_ref().and_then(Weak::upgrade) else {
            return false;
        };
        match hook_ctx.scope() {
            Some(hook_scope) => {
                hook_scope.uid() == mine.uid() || hook_scope.is_ancestor_or_self_of(&mine)
            }
            None => false,
        }
    }));
    *slot.lock().unwrap() = scoped.scope().map(|anchor| Arc::downgrade(&anchor));
    scoped
}

pub fn owner_chain(ctx: &Ctx) -> Vec<u64> {
    let mut chain = vec![0u64];
    let mut cursor = ctx.scope();
    while let Some(anchor) = cursor {
        chain.push(anchor.uid());
        cursor = anchor.parent();
    }
    chain
}

#[derive(Clone)]
struct ToolEntry {
    desc: String,
    iface: Option<String>,
    target: Option<IfaceRef>,
}

struct ToolsImpl {
    ctx: Weak<Context>,
    entries: Mutex<BTreeMap<(u64, String), ToolEntry>>,
}

impl ToolsImpl {
    fn live_ctx(&self) -> Result<Ctx, String> {
        let ctx = self
            .ctx
            .upgrade()
            .ok_or_else(|| "tools@1 的提供者已卸载".to_string())?;
        if !ctx.is_active() {
            return Err("tools@1 不在运行（未激活或正在卸载）".to_string());
        }
        Ok(ctx)
    }
}

#[service_impl]
impl Tools for ToolsImpl {
    async fn register(
        &self,
        owner: u64,
        name: String,
        desc: String,
        iface: Option<String>,
    ) -> Result<(), String> {
        let target = match &iface {
            Some(key) => {
                let ctx = self.live_ctx()?;
                let adapter = ctx
                    .store
                    .try_get(&ctx, key, false)
                    .and_then(|value| value.adapter())
                    .ok_or_else(|| {
                        format!("工具 \"{name}\" 的 iface {key:?} 还没有提供者（或它不是可调用的接口）：先 provide_iface 再登记")
                    })?;
                Some(IfaceRef(adapter))
            }
            None => None,
        };
        let mut entries = self.entries.lock().unwrap();
        if entries.contains_key(&(owner, name.clone())) {
            return Err(format!(
                "工具 \"{name}\" 在 owner {owner} 下已经登记过：目录不允许重名"
            ));
        }
        entries.insert(
            (owner, name),
            ToolEntry {
                desc,
                iface,
                target,
            },
        );
        Ok(())
    }

    async fn unregister(&self, owner: u64, name: String) -> Result<(), String> {
        let removed = self.entries.lock().unwrap().remove(&(owner, name.clone()));
        match removed {
            Some(_) => Ok(()),
            None => Err(format!("目录里没有 (owner {owner}, \"{name}\") 这条登记")),
        }
    }

    async fn names(&self, owners: Vec<u64>) -> Result<Vec<String>, String> {
        let entries = self.entries.lock().unwrap();
        let mut names: Vec<String> = entries
            .keys()
            .filter(|(owner, _)| owners.contains(owner))
            .map(|(_, name)| name.clone())
            .collect();
        names.sort();
        names.dedup();
        Ok(names)
    }

    async fn call(&self, owners: Vec<u64>, name: String, input: Config) -> Result<Config, String> {
        let found: Option<ToolEntry> = {
            let entries = self.entries.lock().unwrap();
            owners
                .iter()
                .copied()
                .filter(|&owner| owner != 0)
                .chain(owners.contains(&0).then_some(0))
                .find_map(|owner| entries.get(&(owner, name.clone())).cloned())
        };
        let Some(entry) = found else {
            let visible = self.names(owners).await?;
            return Err(format!(
                "这个作用域链上找不到工具 \"{name}\"；可见的是 {visible:?}"
            ));
        };
        let Some(target) = entry.target else {
            return Err(format!(
                "工具 \"{name}\"（{}）没有 iface 转发面（登记时 iface = {:?}）：它的实现是 `tools/invoke` 上的钩子，请走事件派发",
                entry.desc, entry.iface
            ));
        };
        target
            .0
            .call(
                corin_core::CallContext::detached(None),
                "call".to_string(),
                input,
            )
            .await
            .map_err(|err| err.to_string())
    }
}

pub fn tools_plugin() -> Arc<dyn Plugin> {
    with_provision(
        plugin_fn("tools", Inject::default(), |ctx: Ctx, _config: Config| {
            Box::pin(async move {
                let table = Arc::new(ToolsImpl {
                    ctx: ctx.downgrade(),
                    entries: Mutex::new(BTreeMap::new()),
                });
                ToolsService::provide(&ctx, table)?;
                Ok(())
            })
        }),
        vec![ToolsService::KEY.to_string()],
    )
}

#[derive(Default)]
struct MemoryState {
    log: Vec<Config>,
    next: u64,
}

#[derive(Default)]
pub struct MemorySessions {
    state: Mutex<MemoryState>,
}

impl MemorySessions {
    pub fn records(&self) -> Vec<Config> {
        self.state.lock().unwrap().log.clone()
    }
}

#[service_impl]
impl Sessions for MemorySessions {
    async fn append(&self, record: Config) -> Result<u64, String> {
        let mut state = self.state.lock().unwrap();
        let seq = state.next + 1;
        state.next = seq;
        let mut record = record;
        if let Value::Object(map) = &mut record {
            map.insert("seq".to_string(), json!(seq));
        }
        state.log.push(record);
        Ok(seq)
    }

    async fn tail(&self, count: u32) -> Result<Vec<Config>, String> {
        let state = self.state.lock().unwrap();
        let take = (count as usize).min(state.log.len());
        Ok(state.log[state.log.len() - take..].to_vec())
    }

    async fn next_seq(&self) -> Result<u64, String> {
        Ok(self.state.lock().unwrap().next + 1)
    }
}

pub fn memory_sessions_plugin() -> (Arc<dyn Plugin>, Arc<MemorySessions>) {
    let sessions = Arc::new(MemorySessions::default());
    let for_plugin = sessions.clone();
    let plugin = with_provision(
        plugin_fn(
            "memory-sessions",
            Inject::default(),
            move |ctx: Ctx, _config: Config| {
                let sessions = for_plugin.clone();
                Box::pin(async move {
                    SessionsService::provide(&ctx, sessions)?;
                    Ok(())
                })
            },
        ),
        vec![SessionsService::KEY.to_string()],
    );
    (plugin, sessions)
}

#[derive(Clone)]
pub struct ScriptedLlm {
    name: String,
    plans: Vec<Plan>,
}

#[service_impl]
impl Llm for ScriptedLlm {
    async fn adapter(&self) -> Result<String, String> {
        Ok(self.name.clone())
    }

    async fn plan(&self, _prompt: String) -> Result<Vec<Plan>, String> {
        Ok(self.plans.clone())
    }
}

#[derive(Clone)]
pub struct ReplayLlm {
    name: String,
    chunks: Vec<Value>,
}

impl ReplayLlm {
    pub fn new(name: &str, chunks: Vec<Value>) -> Self {
        Self {
            name: name.to_string(),
            chunks,
        }
    }
}

#[service_impl]
impl Llm for ReplayLlm {
    async fn adapter(&self) -> Result<String, String> {
        Ok(self.name.clone())
    }

    async fn plan(&self, _prompt: String) -> Result<Vec<Plan>, String> {
        let mut plans = Vec::new();
        for (index, chunk) in self.chunks.iter().enumerate() {
            let plan: Plan = serde_json::from_value(chunk.clone()).map_err(|err| {
                format!(
                    "录制的 chunk #{index} 解不出计划步（要 {{\"tool\": …, \"input\": …}}）: {err}"
                )
            })?;
            plans.push(plan);
        }
        Ok(plans)
    }
}

pub fn llm_slot<T: Llm + 'static>(adapter: Arc<T>) -> Dyn {
    let typed: Arc<dyn Llm> = adapter.clone();
    let json_face = LlmService::adapter(typed.clone());
    Dyn::new(Iface::<dyn Llm>(typed)).with_adapter(json_face)
}

pub fn scripted_llm(name: &str, plans: Vec<Plan>) -> Dyn {
    llm_slot(Arc::new(ScriptedLlm {
        name: name.to_string(),
        plans,
    }))
}

pub fn replay_llm(name: &str, chunks: Vec<Value>) -> Dyn {
    llm_slot(Arc::new(ReplayLlm::new(name, chunks)))
}

pub fn tool_plugin(agent: &str, tool: &str) -> Arc<dyn Plugin> {
    let owner_label = agent.to_string();
    let tool = tool.to_string();
    plugin_fn(
        "tool",
        Inject::of(&[ToolsService::KEY]),
        move |ctx: Ctx, _config: Config| {
            let owner_label = owner_label.clone();
            let tool = tool.clone();
            Box::pin(async move {
                let owner = ctx.scope().map(|anchor| anchor.uid()).unwrap_or(0);
                let tools = ToolsService::local_direct(&ctx).map_err(|err| err.to_string())?;
                tools
                    .register(
                        owner,
                        tool.clone(),
                        format!("{owner_label} 的 {tool}（tools/invoke 上的钩子）"),
                        None,
                    )
                    .await?;

                let effect_res = ctx
                    .fiber_opt()
                    .ok_or_else(|| -> corin::core::Error { "tool fiber is disposed".into() })
                    .and_then(|fiber| {
                        let unregister_tools = tools.clone();
                        let unregister_name = tool.clone();
                        fiber.try_effect(move |_| {
                            let unregister_tools = unregister_tools.clone();
                            let unregister_name = unregister_name.clone();
                            corin::core::Disposable::new(move || {
                                Box::pin(async move {
                                    let _ =
                                        unregister_tools.unregister(owner, unregister_name).await;
                                })
                            })
                        })
                    });
                if let Err(err) = effect_res {
                    let _ = tools.unregister(owner, tool).await;
                    return Err(err);
                }

                let mine = tool.clone();
                let check_tools = tools.clone();
                ctx.on(HarnessEvents::RUN_TOOL, move |call| {
                    let mine = mine.clone();
                    let owner_label = owner_label.clone();
                    let check_tools = check_tools.clone();
                    Box::pin(async move {
                        let raw = call
                            .args
                            .first()
                            .and_then(|arg| arg.downcast::<ExternValue>())
                            .map(|v| v.0.clone())?;
                        let payload: Invoke = serde_json::from_value(raw).ok()?;
                        if payload.tool != mine {
                            return None;
                        }
                        let chain = owner_chain(&call.ctx);
                        let closer: Vec<u64> = if owner == 0 {
                            chain.into_iter().filter(|&uid| uid != 0).collect()
                        } else {
                            chain
                                .into_iter()
                                .filter(|&uid| uid != 0)
                                .take_while(|&uid| uid != owner)
                                .collect()
                        };
                        if !closer.is_empty()
                            && check_tools
                                .names(closer)
                                .await
                                .is_ok_and(|names| names.iter().any(|n| n == &mine))
                        {
                            return None;
                        }
                        let input = payload.input.clone();
                        let mut done = payload;
                        done.output = json!({ "tool": done.tool.clone(), "owner": owner_label, "input": input });
                        Some(Dyn::new(ExternValue(done.json())))
                    })
                });
                Ok(())
            })
        },
    )
}

pub async fn mount_tool(agent_ctx: &Ctx, agent: &str, tool: &str) -> Arc<Fiber> {
    let fiber = agent_ctx.plugin(tool_plugin(agent, tool), Config::Null);
    fiber.settle().await;
    fiber
}

pub async fn call_tool(ctx: &Ctx, tool: &str) -> Option<Invoke> {
    call_tool_with(ctx, tool, json!({})).await
}

pub async fn call_tool_with(ctx: &Ctx, tool: &str, input: Value) -> Option<Invoke> {
    let ret = HarnessEvents::run_tool(ctx, Invoke::plan("caller", tool, input)).await;
    decode_ret::<Invoke>(ret).ok().flatten()
}

#[config]
#[derive(Clone, Debug, PartialEq)]
pub struct AgentConfig {
    pub agent: String,
}

#[plugin(
    name = "agent-loop",
    inject("llm@1", "sessions@1", "tools@1", "registry.local"),
    provision("agent@1"),
    config(AgentConfig)
)]
#[derive(Clone)]
pub struct AgentLoop;

impl AgentLoop {
    async fn apply(&self, ctx: Ctx, config: Config) -> corin::core::Result<()> {
        let cfg = AgentConfig::parse(config)?;
        let driver = Arc::new(AgentDriver {
            agent: cfg.agent,
            ctx: ctx.downgrade(),
        });
        AgentService::provide(&ctx, driver)?;
        Ok(())
    }
}

struct AgentDriver {
    agent: String,
    ctx: Weak<Context>,
}

impl AgentDriver {
    fn live(&self) -> Result<Ctx, String> {
        self.ctx
            .upgrade()
            .ok_or_else(|| format!("agent \"{}\" 的 agent-loop 已卸载", self.agent))
    }

    fn llm(&self) -> Result<Arc<dyn Llm>, String> {
        let ctx = self.live()?;
        LlmService::local_direct(&ctx).map_err(|err| err.to_string())
    }

    async fn append(&self, ctx: &Ctx, record: Value) -> Result<u64, String> {
        let out = ctx
            .call_iface(SessionsService::KEY, 1, "append", json!([record]))
            .await
            .map_err(|err| format!("sessions.append 失败: {err}"))?;
        out.as_u64()
            .ok_or_else(|| format!("sessions.append 的应答不是 seq：{out}"))
    }

    async fn call_catalog(&self, ctx: &Ctx, tool: &str, input: Value) -> Result<Value, String> {
        let tools = ToolsService::local_direct(ctx).map_err(|err| err.to_string())?;
        tools.call(owner_chain(ctx), tool.to_string(), input).await
    }
}

#[service_impl]
impl Agent for AgentDriver {
    async fn adapter(&self) -> Result<String, String> {
        self.llm()?.adapter().await
    }

    async fn tools(&self) -> Result<Vec<String>, String> {
        let ctx = self.live()?;
        let tools = ToolsService::local_direct(&ctx).map_err(|err| err.to_string())?;
        tools.names(owner_chain(&ctx)).await
    }

    async fn run(&self, prompt: String) -> Result<Report, String> {
        let ctx = self.live()?;
        let llm = LlmService::local_direct(&ctx).map_err(|err| err.to_string())?;
        let adapter = llm.adapter().await?;
        let plans = llm.plan(prompt.clone()).await?;

        let mut seqs: Vec<u64> = Vec::new();
        let mut tools: Vec<String> = Vec::new();
        let mut unanswered: Vec<String> = Vec::new();
        let mut stages: Vec<String> = Vec::new();

        seqs.push(
            self.append(
                &ctx,
                json!({ "kind": "session-start", "agent": self.agent, "adapter": adapter, "prompt": prompt }),
            )
            .await?,
        );

        for (index, plan) in plans.iter().enumerate() {
            let round = index as u32 + 1;
            HarnessEvents::pre_step(
                &ctx,
                Step {
                    agent: self.agent.clone(),
                    round,
                },
            )
            .await;

            let mut invoke = Invoke::plan(&self.agent, &plan.tool, plan.input.clone());
            let tail_value = invoke.json();
            let tail: Option<BoxFuture<Ret>> =
                Some(Box::pin(
                    async move { Some(Dyn::new(ExternValue(tail_value))) },
                ));
            let ret = HarnessEvents::before_invoke(&ctx, invoke.clone(), tail).await;
            match decode_ret::<Invoke>(ret).map_err(|err| err.to_string())? {
                Some(rewritten) => invoke = rewritten,
                None => {
                    seqs.push(
                        self.append(
                            &ctx,
                            json!({ "kind": "blocked", "agent": self.agent, "round": round, "tool": invoke.tool }),
                        )
                        .await?,
                    );
                    continue;
                }
            }
            collect(&mut stages, &invoke.stages);

            match self
                .call_catalog(&ctx, &invoke.tool, invoke.input.clone())
                .await
            {
                Ok(output) => {
                    tools.push(invoke.tool.clone());
                    let seq = self
                        .append(
                            &ctx,
                            json!({
                                "kind": "tool",
                                "agent": self.agent,
                                "round": round,
                                "tool": invoke.tool,
                                "input": invoke.input,
                                "output": output,
                                "stages": invoke.stages,
                                "via": "catalog",
                            }),
                        )
                        .await?;
                    seqs.push(seq);
                }
                Err(catalog_err)
                    if catalog_err.contains("找不到工具")
                        || catalog_err.contains("没有 iface 转发面") =>
                {
                    let ret = HarnessEvents::run_tool(&ctx, invoke.clone()).await;
                    match decode_ret::<Invoke>(ret).map_err(|err| err.to_string())? {
                        Some(done) => {
                            collect(&mut stages, &done.stages);
                            tools.push(invoke.tool.clone());
                            let seq = self
                                .append(
                                    &ctx,
                                    json!({
                                        "kind": "tool",
                                        "agent": self.agent,
                                        "round": round,
                                        "tool": invoke.tool,
                                        "input": invoke.input,
                                        "output": done.output,
                                        "stages": done.stages,
                                    }),
                                )
                                .await?;
                            seqs.push(seq);
                        }
                        None => {
                            unanswered.push(invoke.tool.clone());
                            let seq = self
                                .append(
                                    &ctx,
                                    json!({ "kind": "tool", "agent": self.agent, "round": round, "tool": invoke.tool, "unanswered": true, "catalog": catalog_err }),
                                )
                                .await?;
                            seqs.push(seq);
                        }
                    }
                }
                Err(err) => {
                    unanswered.push(invoke.tool.clone());
                    let seq = self
                        .append(
                            &ctx,
                            json!({ "kind": "tool", "agent": self.agent, "round": round, "tool": invoke.tool, "unanswered": true, "catalog": err }),
                        )
                        .await?;
                    seqs.push(seq);
                }
            }
        }

        seqs.push(
            self.append(
                &ctx,
                json!({ "kind": "session-end", "agent": self.agent, "rounds": plans.len() }),
            )
            .await?,
        );

        Ok(Report {
            agent: self.agent.clone(),
            adapter,
            rounds: plans.len() as u32,
            tools,
            unanswered,
            seqs,
            stages,
        })
    }
}

fn collect(stages: &mut Vec<String>, fresh: &[String]) {
    for stage in fresh {
        if !stages.contains(stage) {
            stages.push(stage.clone());
        }
    }
}

pub struct Core {
    pub app: App,
    pub registry: Arc<RegistryHandle>,
}

pub struct AgentHandle {
    pub name: String,
    pub ctx: Ctx,
    pub fiber: Arc<Fiber>,
}

pub async fn boot_core_in(app: App, llm: Dyn) -> Result<Core, Error> {
    app.plugin(registry::plugin(), Config::Null).await?;
    let registry = registry::handle(&app.root)
        .ok_or_else(|| -> Error { "registry.local 没挂上".into() })?;
    app.plugin(tools_plugin(), Config::Null).await?;
    registry.put(LlmService::KEY, llm)?;
    Ok(Core { app, registry })
}

pub async fn boot_core(llm: Dyn) -> Result<Core, Error> {
    boot_core_in(App::new(), llm).await
}

pub async fn mount_agent(parent: &Ctx, name: &str) -> Result<AgentHandle, Error> {
    let scoped = agent_scope(parent);
    if parent.scope().is_some() {
        scoped
            .bind_scope_parent(parent)
            .map_err(|err| -> Error { err.into() })?;
    }
    let ctx = scoped.isolate(AgentService::KEY, None);
    let fiber = ctx.plugin(Arc::new(AgentLoop), json!({ "agent": name }));
    fiber.settle().await;
    if fiber.state() != FiberState::Active {
        return Err(format!(
            "agent-loop \"{name}\" 没有激活（{:?}）：llm@1 / sessions@1 / tools@1 / registry.local 都齐了吗？",
            fiber.state()
        )
        .into());
    }
    Ok(AgentHandle {
        name: name.to_string(),
        ctx,
        fiber,
    })
}

pub async fn boot_agents(
    parent: &Ctx,
    agents: &[&str],
) -> Result<BTreeMap<String, AgentHandle>, Error> {
    let mut handles = BTreeMap::new();
    for name in agents {
        handles.insert(name.to_string(), mount_agent(parent, name).await?);
    }
    Ok(handles)
}

pub struct Harness {
    pub app: App,
    pub registry: Arc<RegistryHandle>,
    pub sessions: Arc<MemorySessions>,
    pub agents: BTreeMap<String, AgentHandle>,
}

impl Harness {
    pub fn agent(&self, name: &str) -> &AgentHandle {
        self.agents
            .get(name)
            .unwrap_or_else(|| panic!("没有名为 \"{name}\" 的 agent"))
    }

    pub fn agent_ctx(&self, name: &str) -> Ctx {
        self.agent(name).ctx.clone()
    }

    pub fn session_records(&self) -> Vec<Config> {
        self.sessions.records()
    }

    pub fn put_llm(&self, adapter: Dyn) -> Result<(), Error> {
        self.registry.put(LlmService::KEY, adapter).map(|_| ())
    }

    pub fn swap_llm(&self, adapter: Dyn) -> Result<(), Error> {
        self.registry.replace(LlmService::KEY, adapter)
    }
}

pub async fn boot(agents: &[&str], llm: Dyn) -> Result<Harness, Error> {
    let Core { app, registry } = boot_core(llm).await?;
    let (sessions_plugin, sessions) = memory_sessions_plugin();
    app.plugin(sessions_plugin, Config::Null).await?;
    let agents = boot_agents(&app.root, agents).await?;
    Ok(Harness {
        app,
        registry,
        sessions,
        agents,
    })
}
