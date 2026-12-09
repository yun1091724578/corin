//! Fail-closed 调用拦截器链（ADR 0014）。
//!
//! 拦截器按安装顺序执行 `before_call`，并在调用结算时按逆序回退执行已进入层的
//! `after_call_detail` / `after_call`；拦截器内部 panic 一律按 fail-closed 拦截为
//! `interceptor_panic` 结构化错误。

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::{panic_message, BoxFuture, CallerIdentity, CancelToken, Config, ErrorPayload, Outcome};

/// 一次受管服务调用的不可变元数据快照，传递给 [`CallInterceptor`]。
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct CallInvocation {
    pub service: Arc<str>,
    pub version: u32,
    pub method: Arc<str>,
    pub is_stream: bool,
    pub call_id: u64,
    pub parent_call_id: u64,
    pub caller: CallerIdentity,
    pub callee_uid: u64,
    pub callee_plugin: Arc<str>,
    pub correlation_id: Option<Arc<str>>,
    pub caller_meta: Option<Config>,
}

/// [`CallInterceptor::before_call`] 的裁决结果。
#[derive(Debug)]
pub enum InterceptDecision {
    /// 原样放行本次调用。
    Allow,
    /// 用改写后的参数放行本次调用。
    AllowWithArgs(Config),
    /// 拒绝本次调用，直接向调用方返回结构化 [`ErrorPayload`]。
    Deny(ErrorPayload),
}

/// 调用结算后的结构化结果详情，传递给 [`CallInterceptor::after_call_detail`]。
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct CallOutcomeDetail<'a> {
    pub outcome: &'a Outcome,
    pub elapsed: Duration,
    pub error_code: Option<&'a str>,
    pub error_category: Option<&'a str>,
    pub error_certainty: Option<&'a str>,
    pub error_retry: Option<&'a str>,
    pub entered_provider: bool,
}

/// 宿主级调用拦截器：覆盖经由受管调用管线发起的所有 T1 / T3 值调用与流调用。
pub trait CallInterceptor: Send + Sync + 'static {
    /// 拦截器名称（用于诊断与 panic 归因）。
    fn name(&self) -> &str;

    /// 调用进入提供者之前执行；可放行、改写参数或 fail-closed 拒绝。
    fn before_call(
        &self,
        _call: CallInvocation,
        _args: Config,
        _cancel: CancelToken,
    ) -> BoxFuture<std::result::Result<InterceptDecision, ErrorPayload>> {
        Box::pin(async { Ok(InterceptDecision::Allow) })
    }

    /// 调用结算后执行的简化回调（默认被 [`Self::after_call_detail`] 委托调用）。
    fn after_call(&self, _call: &CallInvocation, _outcome: &Outcome, _elapsed: Duration) {}

    /// 调用结算后执行的结构化回调，携带错误分类五元组与是否已进入提供者的事实。
    fn after_call_detail(&self, call: &CallInvocation, detail: &CallOutcomeDetail<'_>) {
        self.after_call(call, detail.outcome, detail.elapsed);
    }
}

struct CatchUnwindFuture<F> {
    inner: F,
}

impl<F: Future + Unpin> Future for CatchUnwindFuture<F> {
    type Output = std::result::Result<F::Output, Box<dyn std::any::Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match crate::sync::catch_foreign(|| Pin::new(&mut this.inner).poll(cx)) {
            Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

fn interceptor_panic_error(name: &str, payload: &(dyn std::any::Any + Send)) -> ErrorPayload {
    ErrorPayload::new(format!(
        "call interceptor `{name}` panicked (fail-closed): {}",
        panic_message(payload)
    ))
    .with_code("interceptor_panic")
    .with_category("internal")
    .with_certainty("not_executed")
    .with_retry("never")
}

pub(crate) async fn run_before_interceptors(
    interceptors: &[Arc<dyn CallInterceptor>],
    call: &CallInvocation,
    mut args: Config,
    cancel: &CancelToken,
    entered_count: &std::sync::atomic::AtomicUsize,
) -> std::result::Result<Config, Box<ErrorPayload>> {
    for (idx, interceptor) in interceptors.iter().enumerate() {
        if cancel.is_cancelled() {
            return Err(Box::new(
                ErrorPayload::new("call cancelled during interceptor chain")
                    .with_code("host_cancel")
                    .with_category("cancel")
                    .with_certainty("not_executed")
                    .with_retry("unknown"),
            ));
        }
        entered_count.store(idx + 1, std::sync::atomic::Ordering::Release);
        let fut = match crate::sync::catch_foreign(|| {
            interceptor.before_call(call.clone(), args.clone(), cancel.clone())
        }) {
            Ok(f) => f,
            Err(payload) => {
                return Err(Box::new(interceptor_panic_error(
                    interceptor.name(),
                    &*payload,
                )));
            }
        };
        let decision = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Box::new(
                    ErrorPayload::new("call cancelled during interceptor chain")
                        .with_code("host_cancel")
                        .with_category("cancel")
                        .with_certainty("not_executed")
                        .with_retry("unknown"),
                ));
            }
            res = CatchUnwindFuture { inner: fut } => match res {
                Ok(Ok(d)) => d,
                Ok(Err(err)) => return Err(Box::new(err)),
                Err(payload) => {
                    return Err(Box::new(interceptor_panic_error(
                        interceptor.name(),
                        &*payload,
                    )));
                }
            },
        };
        match decision {
            InterceptDecision::Allow => {}
            InterceptDecision::AllowWithArgs(next_args) => {
                args = next_args;
            }
            InterceptDecision::Deny(err) => return Err(Box::new(err)),
        }
    }
    Ok(args)
}

pub(crate) fn run_after_interceptors(
    interceptors: &[Arc<dyn CallInterceptor>],
    entered_count: usize,
    call: &CallInvocation,
    detail: &CallOutcomeDetail<'_>,
) {
    let limit = entered_count.min(interceptors.len());
    for interceptor in interceptors[..limit].iter().rev() {
        let _ = crate::sync::catch_foreign(|| {
            interceptor.after_call_detail(call, detail);
        });
    }
}
