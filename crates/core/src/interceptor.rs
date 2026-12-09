use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::{panic_message, BoxFuture, CallerIdentity, CancelToken, Config, ErrorPayload, Outcome};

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

#[derive(Debug)]
pub enum InterceptDecision {
    Allow,
    AllowWithArgs(Config),
    Deny(ErrorPayload),
}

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

pub trait CallInterceptor: Send + Sync + 'static {
    fn name(&self) -> &str;

    fn before_call(
        &self,
        _call: CallInvocation,
        _args: Config,
        _cancel: CancelToken,
    ) -> BoxFuture<std::result::Result<InterceptDecision, ErrorPayload>> {
        Box::pin(async { Ok(InterceptDecision::Allow) })
    }

    fn after_call(&self, _call: &CallInvocation, _outcome: &Outcome, _elapsed: Duration) {}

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
        match std::panic::catch_unwind(AssertUnwindSafe(|| Pin::new(&mut this.inner).poll(cx))) {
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
        let fut = match std::panic::catch_unwind(AssertUnwindSafe(|| {
            interceptor.before_call(call.clone(), args.clone(), cancel.clone())
        })) {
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
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            interceptor.after_call_detail(call, detail);
        }));
    }
}
