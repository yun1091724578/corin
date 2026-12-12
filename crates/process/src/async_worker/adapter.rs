use super::{
    checked_deadline_after, run_async_stdio_worker_with_config, AsyncStreamSender,
    AsyncWorkerConfig, AsyncWorkerHandler, CoreCancelBridge, WorkerCancelToken,
};
use crate::wire::WireErrorPayload;
use crate::worker::WorkerRequest;
use serde_json::Value;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

type OnConfigureCallback = Arc<
    dyn Fn(Value) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send>>
        + Send
        + Sync,
>;

pub struct ExternServiceWorkerAdapter {
    extra_capabilities: Vec<String>,
    service: Arc<dyn corin_core::ExternService>,
    on_configure: Option<OnConfigureCallback>,
    cancel_grace: Duration,
}

impl ExternServiceWorkerAdapter {
    pub fn new(service: Arc<dyn corin_core::ExternService>) -> Self {
        Self {
            service,
            extra_capabilities: Vec::new(),
            on_configure: None,
            cancel_grace: Duration::from_secs(2),
        }
    }

    /// Advertise a versioned semantic capability in addition to service methods.
    pub fn with_capability(mut self, capability: impl Into<String>) -> Self {
        self.extra_capabilities.push(capability.into());
        self
    }

    pub fn with_on_configure<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), WireErrorPayload>> + Send + 'static,
    {
        self.on_configure = Some(Arc::new(move |cfg| Box::pin(callback(cfg))));
        self
    }

    pub fn with_cancel_grace(mut self, grace: Duration) -> Self {
        self.cancel_grace = grace;
        self
    }

    fn build_call_context(
        &self,
        req: &WorkerRequest,
        cancel: &WorkerCancelToken,
    ) -> (corin_core::CallContext, CoreCancelBridge) {
        let bridge = cancel.bridge_core_cancel();
        let mut ctx = corin_core::CallContext::detached(None)
            .with_cancel(bridge.token().clone())
            .with_span_ids(req.call_id.unwrap_or(0), req.parent_call_id.unwrap_or(0));
        if let Some(cid) = req.correlation_id.as_deref() {
            ctx = ctx.with_correlation_id(cid);
        }
        if let Some(ms) = req.deadline_ms {
            ctx = ctx.with_deadline_ms(ms);
        }
        if let Some(caller) = req.caller.as_ref() {
            ctx = ctx.with_caller(corin_core::CallerIdentity {
                fiber_uid: caller.fiber_uid,
                plugin: caller.plugin.clone(),
                row_label: caller.row_label.clone(),
                is_root: caller.is_root,
            });
        }
        (ctx, bridge)
    }

    fn map_core_error(
        err: &(dyn std::error::Error + 'static),
        cancel: &WorkerCancelToken,
    ) -> WireErrorPayload {
        let payload = corin_core::to_error_payload(err);
        if cancel.is_cancelled() && payload.category == "unknown" {
            return WireErrorPayload::host_cancel("unknown", payload.error);
        }
        WireErrorPayload::from(payload)
    }
}

impl AsyncWorkerHandler for ExternServiceWorkerAdapter {
    fn capabilities(&self) -> Vec<String> {
        let mut methods = self.service.methods();
        methods.extend(self.extra_capabilities.iter().cloned());
        methods
    }

    fn on_configure(
        &self,
        config: Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
        match &self.on_configure {
            Some(cb) => cb(config),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn handle(
        &self,
        req: WorkerRequest,
        cancel: WorkerCancelToken,
    ) -> Pin<Box<dyn Future<Output = Result<Value, WireErrorPayload>> + Send + '_>> {
        Box::pin(async move {
            let (call_ctx, _cancel_bridge) = self.build_call_context(&req, &cancel);
            self.service
                .call(call_ctx, req.method, req.args)
                .await
                .map_err(|err| Self::map_core_error(err.as_ref(), &cancel))
        })
    }

    fn handle_stream(
        &self,
        req: WorkerRequest,
        cancel: WorkerCancelToken,
        sender: AsyncStreamSender,
    ) -> Pin<Box<dyn Future<Output = Result<(), WireErrorPayload>> + Send + '_>> {
        Box::pin(async move {
            struct ProdTaskGuard {
                handle: Option<tokio::task::JoinHandle<()>>,
                core_cancel: corin_core::CancelToken,
            }

            impl ProdTaskGuard {
                fn new(
                    handle: tokio::task::JoinHandle<()>,
                    core_cancel: corin_core::CancelToken,
                ) -> Self {
                    Self {
                        handle: Some(handle),
                        core_cancel,
                    }
                }

                async fn abort_and_reap_bounded(
                    &mut self,
                    deadline: Option<tokio::time::Instant>,
                    deadline_watch: &mut watch::Receiver<Option<tokio::time::Instant>>,
                ) {
                    const MAX_COOP_REAP: Duration = Duration::from_millis(50);
                    const MIN_ABORT_REAP: Duration = Duration::from_millis(15);
                    self.core_cancel.cancel();
                    if let Some(mut handle) = self.handle.take() {
                        handle.abort();
                        if handle.is_finished() {
                            let _ = handle.await;
                            return;
                        }
                        let cap = checked_deadline_after(MAX_COOP_REAP);
                        let min_floor = checked_deadline_after(MIN_ABORT_REAP);
                        let bounded = [cap, deadline, *deadline_watch.borrow_and_update()]
                            .into_iter()
                            .flatten()
                            .min()
                            .map(|d| match min_floor {
                                Some(floor) if d < floor => floor,
                                _ => d,
                            });
                        let reaped = match bounded {
                            Some(d) => tokio::time::timeout_at(d, &mut handle).await.is_ok(),
                            None => {
                                let _ = (&mut handle).await;
                                true
                            }
                        };
                        if !reaped {
                            tokio::spawn(async move {
                                let _ = handle.await;
                            });
                        }
                    }
                }

                async fn join(&mut self) -> Result<(), tokio::task::JoinError> {
                    match self.handle.as_mut() {
                        Some(handle) => {
                            let res = handle.await;
                            self.handle = None;
                            res
                        }
                        None => Ok(()),
                    }
                }
            }

            impl Drop for ProdTaskGuard {
                fn drop(&mut self) {
                    if let Some(handle) = self.handle.take() {
                        self.core_cancel.cancel();
                        handle.abort();
                    }
                }
            }

            async fn poll_before_deadline<F: Future>(
                deadline: Option<tokio::time::Instant>,
                deadline_watch: &mut watch::Receiver<Option<tokio::time::Instant>>,
                fut: F,
            ) -> Result<F::Output, ()> {
                tokio::pin!(fut);
                loop {
                    let effective = match (deadline, *deadline_watch.borrow_and_update()) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (Some(a), None) => Some(a),
                        (None, Some(b)) => Some(b),
                        (None, None) => None,
                    };
                    if let Some(eff) = effective {
                        if tokio::time::Instant::now() >= eff {
                            return Err(());
                        }
                        tokio::select! {
                            biased;
                            _ = tokio::time::sleep_until(eff) => return Err(()),
                            Ok(()) = deadline_watch.changed() => continue,
                            out = &mut fut => return Ok(out),
                        }
                    } else {
                        tokio::select! {
                            biased;
                            Ok(()) = deadline_watch.changed() => continue,
                            out = &mut fut => return Ok(out),
                        }
                    }
                }
            }

            let compute_cancel_deadline = |grace: Duration,
                                           req_deadline: Option<tokio::time::Instant>,
                                           tok: &WorkerCancelToken|
             -> Option<tokio::time::Instant> {
                [
                    checked_deadline_after(grace),
                    req_deadline,
                    tok.hard_deadline(),
                ]
                .into_iter()
                .flatten()
                .min()
            };

            let req_deadline = req
                .deadline_ms
                .and_then(|ms| checked_deadline_after(Duration::from_millis(ms)));
            let (call_ctx, cancel_bridge) = self.build_call_context(&req, &cancel);
            let core_cancel = cancel_bridge.token().clone();
            let window = self.service.stream_window().max(1);
            let (sink, mut stream) = corin_core::StreamSink::new(window);
            let svc = self.service.clone();
            let method = req.method;
            let args = req.args;
            let prod_subtask = cancel.track_subtask();
            let mut prod = ProdTaskGuard::new(
                tokio::spawn(async move {
                    let _prod_subtask = prod_subtask;
                    async move {
                        if let Err(err) =
                            svc.call_stream(call_ctx, method, args, sink.clone()).await
                        {
                            sink.fail_after_drain_boxed(err);
                        }
                    }
                    .await;
                }),
                core_cancel.clone(),
            );

            let mut deadline_watch = cancel.subscribe_hard_deadline();
            let mut forward_err: Option<WireErrorPayload> = None;
            let mut cancel_observed = false;
            let mut cancel_deadline: Option<tokio::time::Instant> = None;
            let cancel_grace = self.cancel_grace;
            loop {
                let next = if cancel_observed {
                    match poll_before_deadline(cancel_deadline, &mut deadline_watch, stream.next())
                        .await
                    {
                        Ok(item) => item,
                        Err(()) => {
                            forward_err = Some(WireErrorPayload::host_cancel(
                                "unknown",
                                "worker stream cancelled",
                            ));
                            break;
                        }
                    }
                } else {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            cancel_observed = true;
                            core_cancel.cancel();
                            cancel_deadline =
                                compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                            continue;
                        }
                        item = stream.next() => item,
                    }
                };
                match next {
                    Ok(Some(chunk)) => {
                        if cancel_observed {
                            match poll_before_deadline(
                                cancel_deadline,
                                &mut deadline_watch,
                                sender.try_send_draining(chunk),
                            )
                            .await
                            {
                                Ok(Ok(true)) => {}
                                Ok(Ok(false)) => {
                                    tokio::task::yield_now().await;
                                }
                                Ok(Err(err)) => {
                                    forward_err = Some(err);
                                    break;
                                }
                                Err(()) => {
                                    forward_err = Some(WireErrorPayload::host_cancel(
                                        "unknown",
                                        "worker stream cancelled",
                                    ));
                                    break;
                                }
                            }
                        } else if let Err(err) = sender.send(chunk.clone()).await {
                            if cancel.is_cancelled() {
                                cancel_observed = true;
                                core_cancel.cancel();
                                cancel_deadline =
                                    compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                                match poll_before_deadline(
                                    cancel_deadline,
                                    &mut deadline_watch,
                                    sender.try_send_draining(chunk),
                                )
                                .await
                                {
                                    Ok(Ok(true)) => {}
                                    Ok(Ok(false)) => {
                                        tokio::task::yield_now().await;
                                    }
                                    Ok(Err(drain_err)) => {
                                        forward_err = Some(drain_err);
                                        break;
                                    }
                                    Err(()) => {
                                        forward_err = Some(WireErrorPayload::host_cancel(
                                            "unknown",
                                            "worker stream cancelled",
                                        ));
                                        break;
                                    }
                                }
                            } else {
                                forward_err = Some(err);
                                break;
                            }
                        }
                    }
                    Err(err) => {
                        forward_err = Some(Self::map_core_error(err.as_ref(), &cancel));
                        break;
                    }
                    Ok(None) => break,
                }
            }
            drop(stream);
            if let Some(err) = forward_err {
                drop(cancel_bridge);
                prod.abort_and_reap_bounded(cancel_deadline, &mut deadline_watch)
                    .await;
                return Err(err);
            }
            let prod_res = if cancel_observed || cancel.is_cancelled() {
                if !cancel_observed {
                    cancel_observed = true;
                    core_cancel.cancel();
                    cancel_deadline = compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                }
                match poll_before_deadline(cancel_deadline, &mut deadline_watch, prod.join()).await
                {
                    Ok(res) => res,
                    Err(()) => {
                        drop(cancel_bridge);
                        prod.abort_and_reap_bounded(cancel_deadline, &mut deadline_watch)
                            .await;
                        return Err(WireErrorPayload::host_cancel(
                            "unknown",
                            "worker stream cancelled",
                        ));
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        cancel_observed = true;
                        core_cancel.cancel();
                        cancel_deadline =
                            compute_cancel_deadline(cancel_grace, req_deadline, &cancel);
                        match poll_before_deadline(
                            cancel_deadline,
                            &mut deadline_watch,
                            prod.join(),
                        )
                        .await
                        {
                            Ok(res) => res,
                            Err(()) => {
                                drop(cancel_bridge);
                                prod.abort_and_reap_bounded(cancel_deadline, &mut deadline_watch)
                                    .await;
                                return Err(WireErrorPayload::host_cancel(
                                    "unknown",
                                    "worker stream cancelled",
                                ));
                            }
                        }
                    }
                    res = prod.join() => res,
                }
            };
            drop(cancel_bridge);
            if let Err(join_err) = prod_res {
                if join_err.is_panic() {
                    return Err(WireErrorPayload::new(
                        "host_panic",
                        "internal",
                        "unknown",
                        "never",
                        "worker stream provider panicked",
                    ));
                }
            }
            if cancel_observed || cancel.is_cancelled() {
                return Err(WireErrorPayload::host_cancel(
                    "unknown",
                    "worker stream cancelled",
                ));
            }
            Ok(())
        })
    }
}

pub async fn serve_extern_service(
    service: Arc<dyn corin_core::ExternService>,
    config: AsyncWorkerConfig,
) -> io::Result<()> {
    run_async_stdio_worker_with_config(ExternServiceWorkerAdapter::new(service), config).await
}

pub async fn serve_service<S, T>(
    _contract: S,
    service: Arc<T>,
    config: AsyncWorkerConfig,
) -> io::Result<()>
where
    T: Send + Sync + 'static,
    S: corin_core::ServiceContract<T>,
{
    serve_extern_service(S::build_service(service), config).await
}
