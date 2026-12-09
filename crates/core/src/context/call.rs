use crate::dyn_value::{BoxFuture, Config, Result};
use crate::fiber::Fiber;
use crate::store::Store;
use std::sync::Arc;

use super::types::{
    pre_dispatch_cancel_error, stream_panic_payload, CallCancelSlot, CallContext, CallOptions,
    CallProgress, CancellableCallFuture, Context, Ctx, InFlightCallGuard, PreparedIfaceCall,
};

impl Context {
    pub fn call_iface(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
    ) -> BoxFuture<Result<Config>> {
        self.call_iface_with(service, version, method, args, CallOptions::new())
    }

    pub fn call_iface_with(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
        opts: CallOptions,
    ) -> BoxFuture<Result<Config>> {
        let prepared = match self.prepare_iface_call(service, version, method, opts, false) {
            Ok(p) => p,
            Err(err) => return Box::pin(async move { Err(err) }),
        };
        let span_id = prepared.active_span_id();
        let PreparedIfaceCall {
            started,
            traced,
            has_interceptors,
            correlation_id,
            timeout,
            caller_uid,
            callee_uid,
            callee_plugin,
            call_id,
            parent_call_id,
            iface,
            cancel_slot,
            call_variant_slot,
            call_ctx,
            invocation,
            in_flight_guard,
        } = prepared;
        let cancel_slot_timeout = Arc::clone(&cancel_slot);
        let store = self.store.clone();
        let (trace_service, trace_method) = (service.to_string(), method.to_string());
        let check_correlation = correlation_id.clone();
        let inner: BoxFuture<Result<Config>> = Box::pin(async move {
            let _in_flight_guard = in_flight_guard;
            if let Err(err) = Self::check_iface_call(&iface, &trace_service, version, &trace_method)
            {
                if traced {
                    let corr = check_correlation.or_else(crate::trace::current_correlation_id);
                    let code = crate::classify_error_code(err.as_ref(), "iface_check_failed");
                    store.record_trace(crate::trace::failed(
                        format!("{trace_service}.{trace_method}"),
                        parent_call_id,
                        caller_uid,
                        corr,
                        &trace_service,
                        code.as_ref(),
                        started,
                    ));
                }
                return Err(err);
            }
            if call_ctx.is_cancelled() {
                if traced {
                    let corr = check_correlation.or_else(crate::trace::current_correlation_id);
                    store.record_trace(crate::trace::failed(
                        format!("{trace_service}.{trace_method}"),
                        parent_call_id,
                        caller_uid,
                        corr,
                        &trace_service,
                        "host_cancel",
                        started,
                    ));
                }
                return Err(pre_dispatch_cancel_error(&trace_service, &trace_method));
            }
            let interceptors = if has_interceptors {
                Some(store.call_interceptors_snapshot())
            } else {
                None
            };
            let record_native = traced && iface.trace_native_calls();
            let progress = if traced || has_interceptors {
                Some(CallProgress::new())
            } else {
                None
            };
            let mut settlement = if traced || has_interceptors {
                Some(CallSettlementGuard {
                    store: store.clone(),
                    iface: Arc::clone(&iface),
                    call_variant_slot: Arc::clone(&call_variant_slot),
                    name: format!("{trace_service}.{trace_method}"),
                    call_id,
                    parent_call_id,
                    caller_uid,
                    callee_uid,
                    callee_plugin: callee_plugin.clone(),
                    correlation_id: check_correlation.clone(),
                    started,
                    traced,
                    record_native,
                    interceptors: interceptors.clone(),
                    invocation: invocation.clone(),
                    progress: Arc::clone(progress.as_ref().unwrap()),
                    settled: false,
                })
            } else {
                None
            };
            let effective_args =
                if let (Some(chain), Some(inv)) = (interceptors.as_deref(), invocation.as_ref()) {
                    let cancel_tok = call_ctx.cancel();
                    let entered_counter = &progress.as_ref().unwrap().entered_interceptors;
                    match crate::interceptor::run_before_interceptors(
                        chain,
                        inv,
                        args,
                        cancel_tok,
                        entered_counter,
                    )
                    .await
                    {
                        Ok(next) => next,
                        Err(payload) => {
                            let code = payload.code.as_str();
                            let code_str = if code.is_empty() { "iface_error" } else { code };
                            if let Some(g) = settlement.as_mut() {
                                g.settle_with_payload(
                                    crate::trace::Outcome::Err(code_str.into()),
                                    Some(&payload),
                                );
                            }
                            return Err(payload);
                        }
                    }
                } else {
                    args
                };

            if let Some(p) = progress.as_ref() {
                p.mark_provider_entered();
            }
            crate::sync::enter_foreign();
            let call_fut = iface.call(call_ctx, trace_method.clone(), effective_args);
            let result = match timeout {
                Some(dur) => {
                    let mut call_fut = call_fut;
                    let sleep = tokio::time::sleep(dur);
                    tokio::pin!(sleep);
                    let timed = std::future::poll_fn(|cx| {
                        if let std::task::Poll::Ready(res) =
                            std::future::Future::poll(call_fut.as_mut(), cx)
                        {
                            return std::task::Poll::Ready(Ok(res));
                        }
                        if std::future::Future::poll(sleep.as_mut(), cx).is_ready() {
                            cancel_slot_timeout.cancel_on_drop();
                            return std::task::Poll::Ready(Err(()));
                        }
                        std::task::Poll::Pending
                    })
                    .await;
                    match timed {
                        Ok(res) => res,
                        Err(()) => {
                            drop(call_fut);
                            let payload = crate::ErrorPayload::new(format!(
                                "service \"{trace_service}\" 的方法 \"{trace_method}\" 调用超时（{}ms）",
                                dur.as_millis()
                            ))
                            .with_code("host.timeout")
                            .with_category("timeout")
                            .with_certainty("unknown")
                            .with_retry("safe");
                            if let Some(g) = settlement.as_mut() {
                                g.settle_with_payload(
                                    crate::trace::Outcome::Err("host.timeout".into()),
                                    Some(&payload),
                                );
                            }
                            return Err(Box::new(payload));
                        }
                    }
                }
                None => call_fut.await,
            };
            match &result {
                Ok(_) => {
                    if let Some(g) = settlement.as_mut() {
                        g.settle(crate::trace::Outcome::Ok);
                    }
                }
                Err(err) => {
                    let code = crate::classify_error_code(err.as_ref(), "iface_error");
                    if let Some(g) = settlement.as_mut() {
                        g.settle_with_error(
                            crate::trace::Outcome::Err(code.into_owned().into_boxed_str()),
                            err.as_ref(),
                        );
                    }
                }
            }
            result
        });
        let future: BoxFuture<Result<Config>> = Box::pin(CancellableCallFuture {
            slot: cancel_slot,
            completed: false,
            inner,
        });
        if traced || has_interceptors || correlation_id.is_some() || span_id != 0 {
            crate::trace::scope_caller_with_span(future, caller_uid, correlation_id, span_id)
        } else {
            future
        }
    }

    pub fn call_iface_stream(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
    ) -> Result<crate::AsyncStream> {
        self.call_iface_stream_with(service, version, method, args, CallOptions::new())
    }

    pub fn call_iface_stream_with(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        args: Config,
        opts: CallOptions,
    ) -> Result<crate::AsyncStream> {
        let prepared = self.prepare_iface_call(service, version, method, opts, true)?;
        let span_id = prepared.active_span_id();
        let PreparedIfaceCall {
            started,
            traced,
            has_interceptors,
            correlation_id,
            timeout,
            caller_uid,
            callee_uid,
            callee_plugin,
            call_id,
            parent_call_id,
            iface,
            cancel_slot,
            call_variant_slot,
            call_ctx,
            invocation,
            in_flight_guard,
        } = prepared;
        let cancel_slot_watch = Arc::clone(&cancel_slot);

        if let Err(err) = Self::check_iface_call(&iface, service, version, method) {
            if traced {
                let code = crate::classify_error_code(err.as_ref(), "iface_check_failed");
                self.store.record_trace(crate::trace::failed(
                    format!("{service}.{method}"),
                    parent_call_id,
                    caller_uid,
                    correlation_id,
                    service,
                    code.as_ref(),
                    started,
                ));
            }
            return Err(err);
        }
        if iface.is_async_stream() {
            let lifecycle_err = if tokio::runtime::Handle::try_current().is_err() {
                Some(crate::StreamError::new(
                    crate::StreamErrorKind::LifecycleUnavailable,
                    "异步流式调用必须在 Tokio 运行时内发起",
                ))
            } else {
                match self.fiber_opt() {
                    Some(fiber) if fiber.can_spawn_native_task() => None,
                    _ => Some(crate::StreamError::new(
                        crate::StreamErrorKind::LifecycleUnavailable,
                        "当前上下文没有活跃可托管的 fiber：无法将异步流后台任务纳入生命周期",
                    )),
                }
            };
            if let Some(err) = lifecycle_err {
                if traced {
                    self.store.record_trace(crate::trace::failed(
                        format!("{service}.{method}"),
                        parent_call_id,
                        caller_uid,
                        correlation_id,
                        service,
                        err.code(),
                        started,
                    ));
                }
                return Err(Box::new(err));
            }
        }
        let interceptors = if has_interceptors {
            Some(self.store.call_interceptors_snapshot())
        } else {
            None
        };
        let record_native = traced && iface.trace_native_calls();
        let trace_name = format!("{service}.{method}");
        let progress = if traced || has_interceptors {
            Some(CallProgress::new())
        } else {
            None
        };
        let settlement = if traced || has_interceptors {
            Some(CallSettlementGuard {
                store: self.store.clone(),
                iface: Arc::clone(&iface),
                call_variant_slot: Arc::clone(&call_variant_slot),
                name: trace_name.clone(),
                call_id,
                parent_call_id,
                caller_uid,
                callee_uid,
                callee_plugin: callee_plugin.clone(),
                correlation_id: correlation_id.clone(),
                started,
                traced,
                record_native,
                interceptors: interceptors.clone(),
                invocation: invocation.clone(),
                progress: Arc::clone(progress.as_ref().unwrap()),
                settled: false,
            })
        } else {
            None
        };
        let (sink, mut stream) = crate::StreamSink::new(iface.stream_window());
        #[derive(Clone)]
        struct SettlementSlot(Arc<crate::sync::Mutex<Option<CallSettlementGuard>>>);
        impl SettlementSlot {
            fn take(&self) -> Option<CallSettlementGuard> {
                self.0.lock().take()
            }
            fn mark_provider_entered(&self) {
                if let Some(g) = self.0.lock().as_mut() {
                    g.progress.mark_provider_entered();
                }
            }
        }
        let shared_settlement =
            settlement.map(|g| SettlementSlot(Arc::new(crate::sync::Mutex::new(Some(g)))));
        if let Some(slot) = &shared_settlement {
            struct TraceStreamObserver {
                state: crate::stream::WeakStreamWatcher,
                settlement: SettlementSlot,
            }
            impl crate::StreamObserver for TraceStreamObserver {
                fn credit_available(&self, _on_credit: u64, _window: usize) {}
                fn finished(&self, outcome: &crate::StreamOutcome, _waiting: Vec<u64>) {
                    if let Some(mut g) = self.settlement.take() {
                        let trace_outcome = match outcome {
                            crate::StreamOutcome::Closed => crate::trace::Outcome::Ok,
                            crate::StreamOutcome::Failed(_) | crate::StreamOutcome::Abandoned => {
                                let code = self
                                    .state
                                    .failed_code()
                                    .unwrap_or_else(|| "stream_failed".into());
                                crate::trace::Outcome::Err(code)
                            }
                        };
                        g.settle(trace_outcome);
                    }
                }
            }
            sink.observe(Arc::new(TraceStreamObserver {
                state: sink.weak_watcher(),
                settlement: slot.clone(),
            }));
        }
        let mut future: BoxFuture<Result<()>> = {
            let _caller_guard = crate::trace::enter_caller_uid(caller_uid);
            let _guard = correlation_id
                .as_ref()
                .map(|cid| crate::trace::enter_correlation(Some(cid.clone())));
            let _span_guard = (span_id != 0).then(|| crate::trace::enter_call_span(span_id));
            if let (Some(chain), Some(inv)) = (interceptors.clone(), invocation.clone()) {
                let iface_c = Arc::clone(&iface);
                let method_owned = method.to_string();
                let sink_c = sink.clone();
                let progress_c = progress.clone();
                Box::pin(async move {
                    let cancel_tok = call_ctx.cancel();
                    let entered_counter = &progress_c.as_ref().unwrap().entered_interceptors;
                    let effective_args = match crate::interceptor::run_before_interceptors(
                        &chain,
                        &inv,
                        args,
                        cancel_tok,
                        entered_counter,
                    )
                    .await
                    {
                        Ok(next) => next,
                        Err(payload) => return Err(payload as crate::Error),
                    };
                    if let Some(p) = progress_c.as_ref() {
                        p.mark_provider_entered();
                    }
                    iface_c
                        .call_stream(call_ctx, method_owned, effective_args, sink_c)
                        .await
                })
            } else {
                if let Some(p) = progress.as_ref() {
                    p.mark_provider_entered();
                }
                match crate::sync::catch_foreign(|| {
                    iface.call_stream(call_ctx, method.to_string(), args, sink.clone())
                }) {
                    Ok(fut) => fut,
                    Err(payload) => {
                        if let Some(slot) = &shared_settlement {
                            if let Some(mut g) = slot.take() {
                                g.settle(crate::trace::Outcome::Err("host_panic".into()));
                            }
                        }
                        let err = stream_panic_payload(format!(
                            "流式服务同步入口执行 panic: {}",
                            crate::panic_message(&*payload)
                        ));
                        sink.fail_error_payload(err);
                        std::panic::resume_unwind(payload);
                    }
                }
            }
        };
        if traced
            || has_interceptors
            || span_id != 0
            || correlation_id.is_some()
            || caller_uid != crate::fiber::UID_ROOT
            || crate::trace::current_caller_uid() != caller_uid
        {
            future = crate::trace::scope_caller_with_span(
                future,
                caller_uid,
                correlation_id.clone(),
                span_id,
            );
        }
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let initial_poll = match crate::sync::catch_foreign(|| future.as_mut().poll(&mut cx)) {
            Ok(poll) => poll,
            Err(payload) => {
                if let Some(slot) = &shared_settlement {
                    if let Some(mut g) = slot.take() {
                        g.settle(crate::trace::Outcome::Err("host_panic".into()));
                    }
                }
                let err = stream_panic_payload(format!(
                    "流式服务同步前缀执行 panic: {}",
                    crate::panic_message(&*payload)
                ));
                sink.fail_error_payload(err);
                std::panic::resume_unwind(payload);
            }
        };
        match initial_poll {
            std::task::Poll::Ready(Ok(())) => {
                if let Some(slot) = &shared_settlement {
                    if sink.is_finished() {
                        if let Some(mut g) = slot.take() {
                            let outcome = match sink.failed_code() {
                                Some(code) => crate::trace::Outcome::Err(code),
                                None => crate::trace::Outcome::Ok,
                            };
                            g.progress.mark_provider_entered();
                            g.settle(outcome);
                        }
                    } else {
                        slot.mark_provider_entered();
                    }
                }
                if !sink.is_finished() {
                    sink.attach_in_flight_guard(in_flight_guard);
                }
                stream.attach_call_cancel(cancel_slot);
                if let Some(dur) = timeout {
                    if !sink.is_finished() && tokio::runtime::Handle::try_current().is_ok() {
                        let watch_sink = sink.watcher();
                        let watch_cancel = cancel_slot_watch;
                        let svc = service.to_string();
                        let mth = method.to_string();
                        tokio::spawn(async move {
                            tokio::select! {
                                biased;
                                _ = watch_sink.wait_finished() => {}
                                _ = tokio::time::sleep(dur) => {
                                    let payload = crate::ErrorPayload::new(format!(
                                        "service \"{svc}\" 的流式方法 \"{mth}\" 调用超时（{}ms）",
                                        dur.as_millis()
                                    ))
                                    .with_code("host.timeout")
                                    .with_category("timeout")
                                    .with_certainty("unknown")
                                    .with_retry("safe");
                                    watch_sink.fail_error_payload(payload);
                                    watch_cancel.cancel_on_drop();
                                }
                            }
                        });
                    }
                }
                Ok(stream)
            }
            std::task::Poll::Ready(Err(err)) => {
                if sink.is_finished() && sink.has_pending_delivery() {
                    if let Some(slot) = &shared_settlement {
                        if let Some(mut g) = slot.take() {
                            let outcome = match sink.failed_code() {
                                Some(code) => crate::trace::Outcome::Err(code),
                                None => crate::trace::Outcome::Ok,
                            };
                            g.progress.mark_provider_entered();
                            g.settle(outcome);
                        }
                    }
                    stream.attach_call_cancel(cancel_slot);
                    Ok(stream)
                } else {
                    if let Some(slot) = &shared_settlement {
                        if let Some(mut g) = slot.take() {
                            let code = crate::classify_error_code(err.as_ref(), "iface_error");
                            g.settle_with_error(
                                crate::trace::Outcome::Err(code.into_owned().into_boxed_str()),
                                err.as_ref(),
                            );
                        }
                    }
                    Err(err)
                }
            }
            std::task::Poll::Pending => {
                let Some(fiber) = self.fiber_opt() else {
                    let err = crate::StreamError::new(
                        crate::StreamErrorKind::LifecycleUnavailable,
                        "提供者的流式实现还没就绪，而当前上下文没有绑定 fiber：\
                         无法把后台任务纳入生命周期",
                    );
                    if let Some(slot) = &shared_settlement {
                        if let Some(mut g) = slot.take() {
                            g.settle(crate::trace::Outcome::Err(err.code().into()));
                        }
                    }
                    sink.fail_error(err);
                    return Ok(stream);
                };
                let cancel = cancel_slot.full_token().child();
                let task_cancel = cancel.clone();
                let task_sink = sink.clone();
                let task_settlement = shared_settlement.clone();
                if let Err(err) = fiber.spawn_native_task(cancel.clone(), async move {
                    let mut in_flight_guard = Some(in_flight_guard);
                    struct StreamTaskPanicGuard {
                        sink: crate::StreamSink,
                        settled: bool,
                        settlement: Option<SettlementSlot>,
                    }
                    impl StreamTaskPanicGuard {
                        fn settle_guard(&mut self, outcome: crate::trace::Outcome) {
                            if let Some(slot) = self.settlement.take() {
                                if let Some(mut g) = slot.take() {
                                    g.settle(outcome);
                                }
                            }
                        }
                    }
                    impl Drop for StreamTaskPanicGuard {
                        fn drop(&mut self) {
                            if !self.settled {
                                if std::thread::panicking() {
                                    self.settle_guard(crate::trace::Outcome::Err(
                                        "host_panic".into(),
                                    ));
                                    if !self.sink.is_finished() {
                                        self.sink.fail_error_payload(stream_panic_payload(
                                            "流式服务提供者执行 panic",
                                        ));
                                    }
                                } else {
                                    let err = crate::StreamError::new(
                                        crate::StreamErrorKind::TaskAborted,
                                        "流式服务执行异常终止（任务被中止）",
                                    );
                                    self.settle_guard(crate::trace::Outcome::Err(
                                        err.code().into(),
                                    ));
                                    if !self.sink.is_finished() {
                                        self.sink.fail_error(err);
                                    }
                                }
                            }
                        }
                    }
                    let mut guard = StreamTaskPanicGuard {
                        sink: task_sink.clone(),
                        settled: false,
                        settlement: task_settlement,
                    };
                    if task_cancel.is_cancelled() {
                        let err = crate::StreamError::new(
                            crate::StreamErrorKind::Cancelled,
                            "流式调用已取消：调用方或生命周期已关闭",
                        );
                        if !task_sink.is_finished() {
                            task_sink.fail_error(err);
                        }
                        let code = task_sink
                            .failed_code()
                            .unwrap_or_else(|| "corin.stream.cancelled".into());
                        guard.settle_guard(crate::trace::Outcome::Err(code));
                        guard.settled = true;
                        return;
                    }
                    tokio::select! {
                        biased;
                        _ = task_cancel.cancelled() => {
                            let err = crate::StreamError::new(
                                crate::StreamErrorKind::Cancelled,
                                "流式调用已取消：调用方或生命周期已关闭",
                            );
                            if !task_sink.is_finished() {
                                task_sink.fail_error(err);
                            }
                            let code = task_sink
                                .failed_code()
                                .unwrap_or_else(|| "corin.stream.cancelled".into());
                            guard.settle_guard(crate::trace::Outcome::Err(code));
                            guard.settled = true;
                        }
                        result = future => {
                            match result {
                                Ok(()) => {
                                    if task_sink.is_finished() {
                                        let outcome = match task_sink.failed_code() {
                                            Some(code) => crate::trace::Outcome::Err(code),
                                            None => crate::trace::Outcome::Ok,
                                        };
                                        guard.settle_guard(outcome);
                                    } else {
                                        if let Some(in_flight) = in_flight_guard.take() {
                                            task_sink.attach_in_flight_guard(in_flight);
                                        }
                                        let _ = guard.settlement.take();
                                    }
                                }
                                Err(err) => {
                                    let fallback_code = crate::classify_error_code(err.as_ref(), "iface_error")
                                        .into_owned()
                                        .into_boxed_str();
                                    task_sink.fail_after_drain_boxed(err);
                                    let code = task_sink.failed_code().unwrap_or(fallback_code);
                                    guard.settle_guard(crate::trace::Outcome::Err(code));
                                }
                            }
                            guard.settled = true;
                        }
                    }
                }) {
                    let stream_err = crate::StreamError::new(
                        crate::StreamErrorKind::LifecycleUnavailable,
                        format!("流式调用无法绑定到生命周期: {err}"),
                    );
                    if let Some(slot) = shared_settlement {
                        if let Some(mut g) = slot.take() {
                            g.settle(crate::trace::Outcome::Err(stream_err.code().into()));
                        }
                    }
                    sink.fail_error(stream_err);
                    return Ok(stream);
                }
                if let Some(dur) = timeout {
                    if !sink.is_finished() && tokio::runtime::Handle::try_current().is_ok() {
                        let watch_sink = sink.watcher();
                        let watch_cancel = cancel_slot_watch;
                        let svc = service.to_string();
                        let mth = method.to_string();
                        tokio::spawn(async move {
                            tokio::select! {
                                biased;
                                _ = watch_sink.wait_finished() => {}
                                _ = tokio::time::sleep(dur) => {
                                    let payload = crate::ErrorPayload::new(format!(
                                        "service \"{svc}\" 的流式方法 \"{mth}\" 调用超时（{}ms）",
                                        dur.as_millis()
                                    ))
                                    .with_code("host.timeout")
                                    .with_category("timeout")
                                    .with_certainty("unknown")
                                    .with_retry("safe");
                                    watch_sink.fail_error_payload(payload);
                                    watch_cancel.cancel_on_drop();
                                }
                            }
                        });
                    }
                }
                stream.attach_call_cancel(cancel_slot);
                stream.attach_cancel(cancel);
                Ok(stream)
            }
        }
    }

    fn prepare_iface_call(
        self: &Ctx,
        service: &str,
        version: u32,
        method: &str,
        opts: CallOptions,
        is_stream: bool,
    ) -> Result<PreparedIfaceCall> {
        let traced = self.store.has_trace_sink();
        let has_interceptors = self.store.has_call_interceptors();
        let started = std::time::Instant::now();
        let correlation_id = opts
            .correlation_id
            .clone()
            .or_else(|| self.correlation_id.clone())
            .or_else(crate::trace::current_correlation_id);
        let timeout = opts.timeout;
        let deadline_ms = timeout.map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        let parent_call_id = if traced || has_interceptors {
            crate::trace::current_call_id()
        } else {
            0
        };
        let caller = self.caller_identity();
        if self.store.has_call_auth_hook() {
            if let Err(err) = self.store.authorize_call(&caller, service, method) {
                if traced {
                    self.store.record_trace(crate::trace::failed(
                        format!("{service}.{method}"),
                        parent_call_id,
                        caller.fiber_uid,
                        correlation_id,
                        service,
                        "host_unauthorized",
                        started,
                    ));
                }
                return Err(err as crate::Error);
            }
        }
        let caller_uid = self
            .fiber_opt()
            .map(|fiber| fiber.uid())
            .unwrap_or_else(|| {
                if self.has_attached_fiber() {
                    crate::fiber::UID_DISPOSED
                } else {
                    crate::fiber::UID_ROOT
                }
            });
        if opts
            .cancel
            .as_ref()
            .is_some_and(crate::CancelToken::is_cancelled)
        {
            if traced {
                self.store.record_trace(crate::trace::failed(
                    format!("{service}.{method}"),
                    parent_call_id,
                    caller_uid,
                    correlation_id,
                    service,
                    "host_cancel",
                    started,
                ));
            }
            return Err(pre_dispatch_cancel_error(service, method));
        }
        if timeout == Some(std::time::Duration::ZERO) {
            if traced {
                self.store.record_trace(crate::trace::failed(
                    format!("{service}.{method}"),
                    parent_call_id,
                    caller_uid,
                    correlation_id,
                    service,
                    "host.timeout",
                    started,
                ));
            }
            return Err(Box::new(
                crate::ErrorPayload::new(format!(
                    "service \"{service}\" 的方法 \"{method}\" 调用在派发前已超时（0ms）"
                ))
                .with_code("host.timeout")
                .with_category("timeout")
                .with_certainty("not_executed")
                .with_retry("safe"),
            ));
        }
        let (iface, caller_meta, callee_fiber) = match self.iface_target_with_owner(service) {
            Ok(triple) => triple,
            Err(err) => {
                if traced {
                    self.store.record_trace(crate::trace::failed(
                        format!("{service}.{method}"),
                        parent_call_id,
                        caller_uid,
                        correlation_id,
                        service,
                        "resolve_failed",
                        started,
                    ));
                }
                return Err(err);
            }
        };
        let callee_gen = callee_fiber
            .as_ref()
            .map(|fiber| fiber.generation_cancel_token())
            .filter(|token| !token.is_cancelled());
        let in_flight_guard = InFlightCallGuard::new(
            iface
                .track_in_flight_calls()
                .then_some(callee_fiber.clone())
                .flatten(),
        );
        let (callee_uid, callee_plugin) = callee_fiber
            .as_ref()
            .map(|fiber| (fiber.uid(), fiber.name().to_string()))
            .unwrap_or_else(|| (0, service.to_string()));
        let call_id = if traced || has_interceptors {
            self.store.alloc_native_call_id()
        } else {
            0
        };
        let cancel_slot = Arc::new(CallCancelSlot::new(opts.cancel, callee_gen));
        let call_variant_slot = Arc::new(std::sync::OnceLock::new());
        let invocation = if has_interceptors {
            Some(crate::CallInvocation {
                service: Arc::from(service),
                version,
                method: Arc::from(method),
                is_stream,
                call_id,
                parent_call_id,
                caller: caller.clone(),
                callee_uid,
                callee_plugin: Arc::from(callee_plugin.as_str()),
                correlation_id: correlation_id.clone(),
                caller_meta: caller_meta.clone(),
            })
        } else {
            None
        };
        let call_ctx = CallContext {
            caller_meta,
            caller,
            correlation_id: correlation_id.clone(),
            deadline_ms,
            call_id,
            parent_call_id,
            cancel_slot: cancel_slot.clone(),
            variant_sha256: Arc::clone(&call_variant_slot),
        };
        Ok(PreparedIfaceCall {
            started,
            traced,
            has_interceptors,
            correlation_id,
            timeout,
            caller_uid,
            callee_uid,
            callee_plugin,
            call_id,
            parent_call_id,
            iface,
            cancel_slot,
            call_variant_slot,
            call_ctx,
            invocation,
            in_flight_guard,
        })
    }

    #[allow(clippy::type_complexity)]
    fn iface_target_with_owner(
        self: &Ctx,
        service: &str,
    ) -> Result<(
        Arc<dyn crate::ExternService>,
        Option<Config>,
        Option<Arc<Fiber>>,
    )> {
        let (value, owner) = self.store.resolve_with_owner(self, service)?;
        let Some(iface) = value.adapter() else {
            return Err(format!(
                "service \"{service}\" 不是可调用接口：它既不是 ctx.provide_iface() 注册的接口，\
                 也没有 JSON 面。提供方需要用其中之一把它暴露成可调用服务\
                 （typed 服务由 `#[corin::service]` 的 provide 自动挂上 JSON 面）"
            )
            .into());
        };
        let caller_meta = self.resolve_caller_meta(service);
        Ok((iface, caller_meta, owner))
    }

    fn check_iface_call(
        iface: &Arc<dyn crate::ExternService>,
        service: &str,
        version: u32,
        method: &str,
    ) -> Result<()> {
        let offered = iface.version();
        if version == 0 || version > offered {
            return Err(crate::IfaceVersionMismatch {
                service: service.to_string(),
                requested: version,
                offered,
            }
            .into());
        }
        if !iface.has_method(method) {
            let methods = iface.methods();
            return Err(format!(
                "service \"{service}\" 没有方法 \"{method}\"；可用方法: {methods:?}"
            )
            .into());
        }
        Ok(())
    }
}

struct CallSettlementGuard {
    store: Arc<Store>,
    iface: Arc<dyn crate::ExternService>,
    call_variant_slot: Arc<std::sync::OnceLock<Arc<str>>>,
    name: String,
    call_id: u64,
    parent_call_id: u64,
    caller_uid: u64,
    callee_uid: u64,
    callee_plugin: String,
    correlation_id: Option<Arc<str>>,
    started: std::time::Instant,
    traced: bool,
    record_native: bool,
    interceptors: Option<Vec<Arc<dyn crate::CallInterceptor>>>,
    invocation: Option<crate::CallInvocation>,
    progress: Arc<CallProgress>,
    settled: bool,
}

impl CallSettlementGuard {
    fn settle(&mut self, outcome: crate::trace::Outcome) {
        self.settle_inner(outcome, None, None, None, None);
    }

    fn settle_with_payload(
        &mut self,
        outcome: crate::trace::Outcome,
        payload: Option<&crate::ErrorPayload>,
    ) {
        self.settle_inner(
            outcome,
            payload.map(|p| p.code.as_str()).filter(|s| !s.is_empty()),
            payload
                .map(|p| p.category.as_str())
                .filter(|s| !s.is_empty()),
            payload
                .map(|p| p.certainty.as_str())
                .filter(|s| !s.is_empty()),
            payload.map(|p| p.retry.as_str()).filter(|s| !s.is_empty()),
        );
    }

    fn settle_with_error(
        &mut self,
        outcome: crate::trace::Outcome,
        err: &(dyn std::error::Error + 'static),
    ) {
        let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
        let mut found = None;
        while let Some(e) = cur {
            if let Some(payload) = e.downcast_ref::<crate::ErrorPayload>() {
                found = Some(payload);
                break;
            }
            cur = e.source();
        }
        self.settle_with_payload(outcome, found);
    }

    fn settle_inner(
        &mut self,
        outcome: crate::trace::Outcome,
        error_code: Option<&str>,
        error_category: Option<&str>,
        error_certainty: Option<&str>,
        error_retry: Option<&str>,
    ) {
        if self.settled {
            return;
        }
        self.settled = true;
        let elapsed = self.started.elapsed();
        let intercepted_before_provider = !self.progress.entered_provider();
        if let (Some(chain), Some(inv)) = (self.interceptors.as_deref(), self.invocation.as_ref()) {
            let fallback_code = match &outcome {
                crate::trace::Outcome::Ok => None,
                crate::trace::Outcome::Err(code) => Some(code.as_ref()),
            };
            let detail = crate::CallOutcomeDetail {
                outcome: &outcome,
                elapsed,
                error_code: error_code.or(fallback_code),
                error_category,
                error_certainty,
                error_retry,
                entered_provider: !intercepted_before_provider,
            };
            crate::interceptor::run_after_interceptors(
                chain,
                self.progress.entered_interceptors(),
                inv,
                &detail,
            );
        }
        let should_trace = if intercepted_before_provider {
            self.traced
        } else {
            self.record_native
        };
        if should_trace {
            let variant_sha256 = if intercepted_before_provider {
                None
            } else {
                self.call_variant_slot
                    .get()
                    .cloned()
                    .or_else(|| self.iface.variant_sha256())
            };
            let corr = self
                .correlation_id
                .clone()
                .or_else(crate::trace::current_correlation_id);
            self.store.record_trace(crate::trace::TraceRecord {
                ts_ms: crate::trace::now_ms(),
                name: std::mem::take(&mut self.name).into_boxed_str(),
                call_id: self.call_id,
                parent_call_id: self.parent_call_id,
                caller_uid: self.caller_uid,
                callee_uid: self.callee_uid,
                callee_plugin: std::mem::take(&mut self.callee_plugin).into_boxed_str(),
                correlation_id: corr,
                variant_sha256,
                elapsed,
                outcome,
            });
        }
    }
}

impl Drop for CallSettlementGuard {
    fn drop(&mut self) {
        if !self.settled {
            let code = if std::thread::panicking() {
                "host_panic"
            } else {
                "host_cancel"
            };
            self.settle(crate::trace::Outcome::Err(code.into()));
        }
    }
}
