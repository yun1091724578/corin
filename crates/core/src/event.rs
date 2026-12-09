use crate::dyn_value::{BoxFuture, Dyn};
use crate::Ctx;
use std::sync::{Arc, Weak};

pub type Args = Vec<Dyn>;
pub type Ret = Option<Dyn>;

pub const INTERNAL_UPDATE: &str = "internal/update";

pub struct Next(Option<Box<dyn FnOnce(Args) -> BoxFuture<Ret> + Send>>);

impl Next {
    pub fn none() -> Self {
        Self(None)
    }

    pub fn some(f: impl FnOnce(Args) -> BoxFuture<Ret> + Send + 'static) -> Self {
        Self(Some(Box::new(f)))
    }

    pub fn is_linked(&self) -> bool {
        self.0.is_some()
    }

    pub async fn call(self, args: Args) -> Ret {
        match self.0 {
            Some(f) => f(args).await,
            None => None,
        }
    }
}

pub struct Call {
    pub ctx: Ctx,
    pub args: Args,
    pub next: Next,
    pub cancel: Option<crate::CancelToken>,
}

pub type Handler = Arc<dyn Fn(Call) -> BoxFuture<Ret> + Send + Sync>;

#[derive(Clone)]
pub enum HookCtx {
    Strong(Ctx),
    Weak(Weak<crate::Context>),
    DerivedRoot {
        ctx: Ctx,
        root: Weak<crate::Context>,
    },
}

impl HookCtx {
    pub(crate) fn from_ctx(ctx: &Ctx) -> Self {
        let is_root_fiber = ctx
            .fiber_opt()
            .is_some_and(|fiber| fiber.uid() == crate::fiber::UID_ROOT);
        if is_root_fiber && ctx.parent.is_none() {
            Self::Weak(Arc::downgrade(ctx))
        } else if is_root_fiber {
            let (detached, root) = ctx.detach_root_for_hook();
            Self::DerivedRoot {
                ctx: detached,
                root,
            }
        } else {
            Self::Strong(ctx.clone())
        }
    }

    pub(crate) fn upgrade(&self) -> Option<Ctx> {
        match self {
            Self::Strong(ctx) => Some(ctx.clone()),
            Self::Weak(ctx) => ctx.upgrade(),
            Self::DerivedRoot { ctx, root } => root.upgrade().map(|_| ctx.clone()),
        }
    }
}

#[derive(Clone)]
pub struct Hook {
    pub ctx: HookCtx,
    pub handler: Handler,
    pub global: bool,
    pub sn: u64,
    pub scope: Option<Arc<crate::ScopeAnchor>>,
}

pub type Filter = Arc<dyn Fn(&Ctx) -> bool + Send + Sync>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    Emit,
    Parallel,
    Serial,
    Bail,
    Waterfall,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Emit => "emit",
            Mode::Parallel => "parallel",
            Mode::Serial => "serial",
            Mode::Bail => "bail",
            Mode::Waterfall => "waterfall",
        }
    }
}

pub fn is_bailed(ret: &Ret) -> bool {
    let Some(value) = ret else {
        return false;
    };
    if let Some(flag) = value.downcast::<bool>() {
        return *flag;
    }
    if let Some(extern_value) = value.downcast::<crate::ExternValue>() {
        return match &extern_value.0 {
            serde_json::Value::Bool(flag) => *flag,
            serde_json::Value::Null => false,
            _ => true,
        };
    }
    true
}

pub async fn dispatch(
    mode: Mode,
    handlers: Vec<Handler>,
    ctx: Ctx,
    args: Args,
    tail: Option<BoxFuture<Ret>>,
    cancel: Option<crate::CancelToken>,
) -> Ret {
    match mode {
        Mode::Emit => {
            for handler in handlers {
                let call = Call {
                    ctx: ctx.clone(),
                    args: args.clone(),
                    next: Next::none(),
                    cancel: cancel.clone(),
                };
                crate::sync::enter_foreign();
                let _ = handler(call).await;
            }
            None
        }
        Mode::Parallel => {
            let inherited_fibers = crate::fiber::snapshot_execution_fibers();
            let inherited_uid = crate::trace::current_caller_uid();
            let inherited_cid =
                crate::trace::current_correlation_id().or_else(|| ctx.correlation_id_arc());
            let inherited_span = crate::trace::current_call_id();
            let mut tasks = tokio::task::JoinSet::new();
            for handler in handlers {
                let ctx = ctx.clone();
                let args = args.clone();
                let cancel = cancel.clone();
                let fibers = inherited_fibers.clone();
                let cid = inherited_cid.clone();
                tasks.spawn(crate::fiber::ExecutionFrameFuture::inherited_with_span(
                    fibers,
                    inherited_uid,
                    cid,
                    inherited_span,
                    Box::pin(async move {
                        let call = Call {
                            ctx,
                            args,
                            next: Next::none(),
                            cancel,
                        };
                        crate::sync::enter_foreign();
                        let _ = handler(call).await;
                    }),
                ));
            }
            while let Some(res) = tasks.join_next().await {
                if let Err(err) = res {
                    if err.is_panic() {
                        let msg = crate::panic_message(&*err.into_panic());
                        ctx.store.log(
                            crate::Level::Error,
                            "event::parallel",
                            &format!("parallel handler panicked: {msg}"),
                        );
                    }
                }
            }
            None
        }
        Mode::Serial | Mode::Bail => {
            for handler in handlers {
                let call = Call {
                    ctx: ctx.clone(),
                    args: args.clone(),
                    next: Next::none(),
                    cancel: cancel.clone(),
                };
                crate::sync::enter_foreign();
                let ret = handler(call).await;
                if is_bailed(&ret) {
                    return ret;
                }
            }
            None
        }
        Mode::Waterfall => {
            let tail = tail.unwrap_or_else(|| Box::pin(async { None }));
            run_waterfall(handlers, ctx, args, tail, cancel).await
        }
    }
}

pub(crate) fn run_waterfall(
    mut handlers: Vec<Handler>,
    ctx: Ctx,
    args: Args,
    tail: BoxFuture<Ret>,
    cancel: Option<crate::CancelToken>,
) -> BoxFuture<Ret> {
    handlers.reverse();
    run_waterfall_rev(handlers, ctx, args, tail, cancel)
}

fn run_waterfall_rev(
    mut reversed_handlers: Vec<Handler>,
    ctx: Ctx,
    args: Args,
    tail: BoxFuture<Ret>,
    cancel: Option<crate::CancelToken>,
) -> BoxFuture<Ret> {
    let Some(head) = reversed_handlers.pop() else {
        return tail;
    };
    let rest_ctx = ctx.clone();
    let rest_cancel = cancel.clone();
    Box::pin(async move {
        let next = Next::some(move |new_args: Args| {
            run_waterfall_rev(
                reversed_handlers,
                rest_ctx.clone(),
                new_args,
                tail,
                rest_cancel,
            )
        });
        let call = Call {
            ctx,
            args,
            next,
            cancel,
        };
        head(call).await
    })
}

pub fn owned(ctx: &Ctx, handler: Handler, global: bool, sn: u64) -> Hook {
    Hook {
        ctx: HookCtx::from_ctx(ctx),
        handler,
        global,
        sn,
        scope: ctx.scope(),
    }
}

pub(crate) fn owned_weak(ctx: &Ctx, handler: Handler, global: bool, sn: u64) -> Hook {
    Hook {
        ctx: HookCtx::Weak(Arc::downgrade(ctx)),
        handler,
        global,
        sn,
        scope: ctx.scope(),
    }
}
