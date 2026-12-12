use super::{
    cancel_payload, InFlightGuard, InFlightKind, LiveWorker, SupervisorPhase, WorkerCallMeta,
    WorkerSupervisor,
};
use crate::transport::{CancelDisposition, SendFrameError, StreamEvent};
use crate::wire::{HostToWorker, WireCallerIdentity, WireErrorPayload};
use corin_core::{CallContext, CancelToken, PushOutcome, StreamSink};
use serde_json::Value;
use std::sync::atomic::Ordering;
use std::sync::Arc;

impl WorkerCallMeta {
    fn from_context(ctx: &CallContext, limit: Option<u64>) -> Self {
        Self {
            deadline_ms: ctx.deadline_ms().into_iter().chain(limit).min(),
            correlation_id: ctx.correlation_id().map(str::to_owned),
            caller: Some(WireCallerIdentity::from(ctx.caller())),
            call_id: (ctx.call_id() != 0).then_some(ctx.call_id()),
            parent_call_id: (ctx.parent_call_id() != 0).then_some(ctx.parent_call_id()),
        }
    }
}

type Reply<T> = (Result<T, WireErrorPayload>, Option<Arc<str>>);

fn timeout_error(dispatched: bool) -> WireErrorPayload {
    let (certainty, retry, message) = if dispatched {
        ("unknown", "unknown", "worker reply deadline exceeded")
    } else {
        (
            "not_executed",
            "safe",
            "worker startup exhausted the call budget",
        )
    };
    WireErrorPayload::new("host.timeout", "timeout", certainty, retry, message)
}

struct Admission<'a> {
    deadline: Option<tokio::time::Instant>,
    worker: Arc<LiveWorker>,
    meta: WorkerCallMeta,
    cancel: &'a CancelToken,
    caller_cancel: &'a CancelToken,
}

impl Admission<'_> {
    /// Dropping a dispatched operation also drops its InFlightGuard, which
    /// removes the pending entry and requests worker cancellation.
    async fn execute<T, F: std::future::Future<Output = Reply<T>>>(
        self,
        dispatch: impl FnOnce(Self) -> F,
    ) -> Reply<T> {
        let Some(at) = self.deadline else {
            return dispatch(self).await;
        };
        if tokio::time::Instant::now() >= at {
            return (Err(timeout_error(false)), None);
        }
        let sha = self.worker.binary_sha256.clone();
        match tokio::time::timeout_at(at, dispatch(self)).await {
            Ok(reply) => reply,
            Err(_) => (Err(timeout_error(true)), sha),
        }
    }
}

impl WorkerSupervisor {
    async fn admit<'a>(
        self: &Arc<Self>,
        mut meta: WorkerCallMeta,
        cancel: &'a CancelToken,
        caller_cancel: &'a CancelToken,
    ) -> Result<Admission<'a>, WireErrorPayload> {
        if cancel.is_cancelled() {
            return Err(cancel_payload(caller_cancel, "not_executed"));
        }
        let start = tokio::time::Instant::now();
        let deadline = meta
            .deadline_ms
            .and_then(|ms| start.checked_add(std::time::Duration::from_millis(ms)));
        let ready = self.ensure_live(cancel, caller_cancel);
        let worker = if let Some(at) = deadline {
            if at <= start {
                return Err(timeout_error(false));
            }
            let worker = tokio::time::timeout_at(at, ready)
                .await
                .map_err(|_| timeout_error(false))??;
            let remaining = at.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(timeout_error(false));
            }
            meta.deadline_ms = Some(remaining.as_nanos().div_ceil(1_000_000) as u64);
            worker
        } else {
            ready.await?
        };
        if cancel.is_cancelled() {
            return Err(cancel_payload(caller_cancel, "not_executed"));
        }
        Ok(Admission {
            deadline,
            worker,
            meta,
            cancel,
            caller_cancel,
        })
    }

    async fn admit_context<'a>(
        self: &Arc<Self>,
        ctx: &'a CallContext,
        limit: Option<u64>,
    ) -> Result<Admission<'a>, WireErrorPayload> {
        let call = self
            .admit(
                WorkerCallMeta::from_context(ctx, limit),
                ctx.cancel(),
                ctx.caller_cancel(),
            )
            .await?;
        if let Some(sha) = &call.worker.binary_sha256 {
            ctx.record_variant_sha256(sha.clone());
        }
        Ok(call)
    }

    /// Forward one already authorized call through this carrier, preserving
    /// caller identity, the remaining budget and the actual binary attribution.
    pub async fn forward(
        self: &Arc<Self>,
        ctx: &CallContext,
        method: &str,
        args: Value,
        limit: Option<u64>,
    ) -> Result<Value, WireErrorPayload> {
        let call = self.admit_context(ctx, limit).await?;
        call.execute(|call| async move {
            self.call_with_meta_on_worker(
                &call.worker,
                method,
                args,
                call.meta,
                call.cancel,
                call.caller_cancel,
            )
            .await
        })
        .await
        .0
    }

    /// Forward an already authorized stream without re-entering interceptors.
    pub async fn forward_stream(
        self: &Arc<Self>,
        ctx: &CallContext,
        method: &str,
        args: Value,
        sink: StreamSink,
        options: super::ForwardStream<'_>,
    ) -> Result<(), WireErrorPayload> {
        let call = self.admit_context(ctx, options.limit_ms).await?;
        call.execute(|call| {
            self.stream_on_worker(
                call,
                method,
                args,
                sink,
                options.output_schema,
                options.window,
            )
        })
        .await
        .0
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn call(
        self: &Arc<Self>,
        method: &str,
        args: Value,
        deadline_ms: Option<u64>,
        correlation_id: Option<String>,
        caller: Option<WireCallerIdentity>,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> std::result::Result<Value, WireErrorPayload> {
        self.call_with_attribution(
            method,
            args,
            deadline_ms,
            correlation_id,
            caller,
            cancel,
            caller_cancel,
        )
        .await
        .0
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn call_with_attribution(
        self: &Arc<Self>,
        method: &str,
        args: Value,
        deadline_ms: Option<u64>,
        correlation_id: Option<String>,
        caller: Option<WireCallerIdentity>,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> (
        std::result::Result<Value, WireErrorPayload>,
        Option<Arc<str>>,
    ) {
        self.call_with_meta(
            method,
            args,
            WorkerCallMeta {
                deadline_ms,
                correlation_id,
                caller,
                call_id: None,
                parent_call_id: None,
            },
            cancel,
            caller_cancel,
        )
        .await
    }

    pub async fn call_with_meta(
        self: &Arc<Self>,
        method: &str,
        args: Value,
        meta: WorkerCallMeta,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> (
        std::result::Result<Value, WireErrorPayload>,
        Option<Arc<str>>,
    ) {
        let call = match self.admit(meta, cancel, caller_cancel).await {
            Ok(call) => call,
            Err(err) => return (Err(err), None),
        };
        call.execute(|call| async move {
            self.call_with_meta_on_worker(
                &call.worker,
                method,
                args,
                call.meta,
                call.cancel,
                call.caller_cancel,
            )
            .await
        })
        .await
    }

    async fn call_with_meta_on_worker(
        self: &Arc<Self>,
        worker: &Arc<LiveWorker>,
        method: &str,
        args: Value,
        meta: WorkerCallMeta,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> (
        std::result::Result<Value, WireErrorPayload>,
        Option<Arc<str>>,
    ) {
        let worker_sha = worker.binary_sha256.clone();
        let id = worker.pending.alloc_req_id();
        let rx = match worker.pending.register_request(id) {
            Ok(rx) => rx,
            Err(_) => {
                return (
                    Err(WireErrorPayload::unavailable(
                        &self.spec.error_codes,
                        "worker transport closed before request dispatch",
                    )),
                    None,
                );
            }
        };

        let req_frame = HostToWorker::Req {
            id,
            method: method.to_string(),
            args,
            deadline_ms: meta.deadline_ms,
            correlation_id: meta.correlation_id,
            caller: meta.caller,
            call_id: meta.call_id,
            parent_call_id: meta.parent_call_id,
        };
        if let Err(send_err) = worker.writer.send_frame(&req_frame) {
            worker.pending.remove_request(id);
            return match send_err {
                SendFrameError::Overloaded(err) => (Err(err), None),
                SendFrameError::Broken(err) => {
                    self.handle_worker_failure_async(worker, err.clone()).await;
                    (Err(err), worker_sha)
                }
            };
        }
        let mut guard = InFlightGuard::new(
            Arc::clone(worker),
            id,
            InFlightKind::Request,
            caller_cancel.clone(),
        );

        tokio::select! {
            biased;
            reply = rx => {
                guard.disarm();
                match reply {
                    Ok(Ok(val)) => {
                        self.record_success();
                        (Ok(val), worker_sha)
                    }
                    Ok(Err(err)) => {
                        if err.category == "business" {
                            self.record_success();
                        }
                        (Err(err), worker_sha)
                    }
                    Err(_) => (
                        Err(WireErrorPayload::disconnected(
                            &self.spec.error_codes,
                            "worker disconnected before completing request",
                        )),
                        worker_sha,
                    ),
                }
            }
            _ = cancel.cancelled() => {
                let reason = if caller_cancel.is_cancelled() {
                    "host_cancel"
                } else {
                    "host_lifecycle"
                };
                match guard.cancel_now(reason) {
                    CancelDisposition::ExcisedBeforeSend => {
                        (Err(cancel_payload(caller_cancel, "not_executed")), None)
                    }
                    CancelDisposition::DispatchedToWorker => {
                        (Err(cancel_payload(caller_cancel, "unknown")), worker_sha)
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn call_stream(
        self: &Arc<Self>,
        method: &str,
        args: Value,
        meta: WorkerCallMeta,
        sink: StreamSink,
        output_schema: Option<&Value>,
        window: usize,
        cancel: &CancelToken,
        caller_cancel: &CancelToken,
    ) -> (std::result::Result<(), WireErrorPayload>, Option<Arc<str>>) {
        let call = match self.admit(meta, cancel, caller_cancel).await {
            Ok(call) => call,
            Err(err) => return (Err(err), None),
        };
        call.execute(|call| self.stream_on_worker(call, method, args, sink, output_schema, window))
            .await
    }

    async fn stream_on_worker(
        self: &Arc<Self>,
        call: Admission<'_>,
        method: &str,
        args: Value,
        sink: StreamSink,
        output_schema: Option<&Value>,
        window: usize,
    ) -> (std::result::Result<(), WireErrorPayload>, Option<Arc<str>>) {
        let Admission {
            worker,
            meta,
            cancel,
            caller_cancel,
            ..
        } = call;
        let worker_sha = worker.binary_sha256.clone();

        if !worker.supports_stream.load(Ordering::Acquire) {
            let (res, sha) = self
                .call_with_meta_on_worker(&worker, method, args, meta, cancel, caller_cancel)
                .await;
            let val = match res {
                Ok(v) => v,
                Err(e) => return (Err(e), sha),
            };
            if let Some(schema) = output_schema {
                if let Err(detail) = crate::schema::validate_json_schema(schema, &val) {
                    return (
                        Err(WireErrorPayload::new(
                            "process.schema_violation",
                            "protocol",
                            "reported",
                            "never",
                            format!("output schema validation failed for `{method}`: {detail}"),
                        )),
                        sha,
                    );
                }
            }
            match sink.send(val).await {
                PushOutcome::Sent | PushOutcome::Pending => {
                    sink.close();
                    return (Ok(()), sha);
                }
                PushOutcome::Gone => {
                    return (
                        Err(WireErrorPayload::host_cancel(
                            "unknown",
                            "stream consumer dropped",
                        )),
                        sha,
                    );
                }
            }
        }

        let initial_credits = u32::try_from(window.max(1)).unwrap_or(u32::MAX);
        let id = worker.pending.alloc_req_id();
        let mut rx = match worker.pending.register_stream(id, initial_credits) {
            Ok(rx) => rx,
            Err(_) => {
                return (
                    Err(WireErrorPayload::unavailable(
                        &self.spec.error_codes,
                        "worker transport closed before stream dispatch",
                    )),
                    None,
                );
            }
        };

        let req_frame = HostToWorker::ReqStream {
            id,
            method: method.to_string(),
            args,
            initial_credits,
            deadline_ms: meta.deadline_ms,
            correlation_id: meta.correlation_id,
            caller: meta.caller,
            call_id: meta.call_id,
            parent_call_id: meta.parent_call_id,
        };
        if let Err(send_err) = worker.writer.send_frame(&req_frame) {
            worker.pending.remove_stream(id);
            return match send_err {
                SendFrameError::Overloaded(err) => (Err(err), None),
                SendFrameError::Broken(err) => {
                    self.handle_worker_failure_async(&worker, err.clone()).await;
                    (Err(err), worker_sha)
                }
            };
        }
        let mut guard = InFlightGuard::new(
            Arc::clone(&worker),
            id,
            InFlightKind::Stream,
            caller_cancel.clone(),
        );
        let mut credit_send_err: Option<SendFrameError> = None;

        loop {
            let evt = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let reason = if caller_cancel.is_cancelled() {
                        "host_cancel"
                    } else {
                        "host_lifecycle"
                    };
                    return match guard.cancel_now(reason) {
                        CancelDisposition::ExcisedBeforeSend => {
                            (Err(cancel_payload(caller_cancel, "not_executed")), None)
                        }
                        CancelDisposition::DispatchedToWorker => {
                            (Err(cancel_payload(caller_cancel, "unknown")), worker_sha)
                        }
                    };
                }
                ev = rx.recv() => ev,
            };

            match evt {
                Some(StreamEvent::Chunk(val)) => {
                    if let Some(schema) = output_schema {
                        if let Err(detail) = crate::schema::validate_json_schema(schema, &val) {
                            let _ = guard.cancel_now("schema_violation");
                            return (
                                Err(WireErrorPayload::new(
                                    "process.schema_violation",
                                    "protocol",
                                    "reported",
                                    "never",
                                    format!(
                                        "output schema validation failed for `{method}`: {detail}"
                                    ),
                                )),
                                worker_sha,
                            );
                        }
                    }
                    let outcome = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            let reason = if caller_cancel.is_cancelled() {
                                "host_cancel"
                            } else {
                                "host_lifecycle"
                            };
                            let _ = guard.cancel_now(reason);
                            return (Err(cancel_payload(caller_cancel, "unknown")), worker_sha);
                        }
                        out = sink.send(val) => out,
                    };
                    match outcome {
                        PushOutcome::Sent | PushOutcome::Pending => {
                            if credit_send_err.is_none() {
                                worker.pending.grant_stream_credit(id, 1);
                                if let Err(send_err) = worker.writer.send_stream_credit(id, 1) {
                                    credit_send_err = Some(send_err);
                                }
                            }
                        }
                        PushOutcome::Gone => {
                            let _ = guard.cancel_now("host_cancel");
                            return (
                                Err(WireErrorPayload::host_cancel(
                                    "unknown",
                                    "stream consumer dropped",
                                )),
                                worker_sha,
                            );
                        }
                    }
                }
                Some(StreamEvent::End(None)) => {
                    guard.disarm();
                    self.record_success();
                    sink.close();
                    return (Ok(()), worker_sha);
                }
                Some(StreamEvent::End(Some(err))) => {
                    guard.disarm();
                    if err.category == "business" {
                        self.record_success();
                    }
                    sink.fail_after_drain(err.to_corin_error());
                    return (Err(err), worker_sha);
                }
                None => {
                    guard.disarm();
                    if let Some(send_err) = credit_send_err.take() {
                        match send_err {
                            SendFrameError::Broken(err) => {
                                self.handle_worker_failure_async(&worker, err.clone()).await;
                                return (Err(err), worker_sha);
                            }
                            SendFrameError::Overloaded(err) => {
                                return (Err(err), worker_sha);
                            }
                        }
                    }
                    return (
                        Err(WireErrorPayload::disconnected(
                            &self.spec.error_codes,
                            "worker disconnected before completing stream",
                        )),
                        worker_sha,
                    );
                }
            }
        }
    }

    pub fn reconfigure(&self, new_config: Value) -> std::result::Result<(), WireErrorPayload> {
        self.apply_config_update_locked(|_| new_config)
    }

    pub fn update_config_paths(
        &self,
        values: &[(String, Value)],
    ) -> std::result::Result<(), WireErrorPayload> {
        let raw_paths: Vec<String> = values.iter().map(|(p, _)| p.clone()).collect();
        if let Err(msg) = corin_core::validate_volatile_paths(&raw_paths) {
            return Err(WireErrorPayload::new(
                "process.invalid_config_path",
                "protocol",
                "not_executed",
                "never",
                msg,
            ));
        }
        let parsed: Vec<(Vec<String>, &Value)> = values
            .iter()
            .map(|(path, val)| (corin_core::split_path(path), val))
            .collect();
        self.apply_config_update_locked(|current| {
            let mut next = if current.is_object() {
                current.clone()
            } else {
                Value::Object(serde_json::Map::new())
            };
            for (segments, val) in &parsed {
                let mut cursor = &mut next;
                for seg in &segments[..segments.len() - 1] {
                    if !cursor.is_object() {
                        *cursor = Value::Object(serde_json::Map::new());
                    }
                    let obj = cursor.as_object_mut().expect("object ensured");
                    cursor = obj
                        .entry((*seg).to_string())
                        .or_insert_with(|| Value::Object(serde_json::Map::new()));
                }
                if !cursor.is_object() {
                    *cursor = Value::Object(serde_json::Map::new());
                }
                if let Some(obj) = cursor.as_object_mut() {
                    obj.insert(
                        (*segments.last().expect("non-empty")).to_string(),
                        (*val).clone(),
                    );
                }
            }
            next
        })
    }

    pub async fn reconfigure_async(
        &self,
        new_config: Value,
        cancel: &CancelToken,
    ) -> std::result::Result<(), WireErrorPayload> {
        self.apply_config_update_async(|_| new_config, cancel).await
    }

    pub async fn update_config_paths_async(
        &self,
        values: &[(String, Value)],
        cancel: &CancelToken,
    ) -> std::result::Result<(), WireErrorPayload> {
        let raw_paths: Vec<String> = values.iter().map(|(p, _)| p.clone()).collect();
        if let Err(msg) = corin_core::validate_volatile_paths(&raw_paths) {
            return Err(WireErrorPayload::new(
                "process.invalid_config_path",
                "protocol",
                "not_executed",
                "never",
                msg,
            ));
        }
        let parsed: Vec<(Vec<String>, &Value)> = values
            .iter()
            .map(|(path, val)| (corin_core::split_path(path), val))
            .collect();
        self.apply_config_update_async(
            |current| {
                let mut next = if current.is_object() {
                    current.clone()
                } else {
                    Value::Object(serde_json::Map::new())
                };
                for (segments, val) in &parsed {
                    let mut cursor = &mut next;
                    for seg in &segments[..segments.len() - 1] {
                        if !cursor.is_object() {
                            *cursor = Value::Object(serde_json::Map::new());
                        }
                        let obj = cursor.as_object_mut().expect("object ensured");
                        cursor = obj
                            .entry((*seg).to_string())
                            .or_insert_with(|| Value::Object(serde_json::Map::new()));
                    }
                    if !cursor.is_object() {
                        *cursor = Value::Object(serde_json::Map::new());
                    }
                    if let Some(obj) = cursor.as_object_mut() {
                        obj.insert(
                            (*segments.last().expect("non-empty")).to_string(),
                            (*val).clone(),
                        );
                    }
                }
                next
            },
            cancel,
        )
        .await
    }

    async fn apply_config_update_async<F>(
        &self,
        build_next: F,
        cancel: &CancelToken,
    ) -> std::result::Result<(), WireErrorPayload>
    where
        F: FnOnce(&Value) -> Value,
    {
        let _reconfig_guard = self.reconfigure_lock.lock().await;
        if cancel.is_cancelled() || self.shutdown_cancel.is_cancelled() {
            return Err(WireErrorPayload::host_cancel(
                "not_executed",
                "reconfigure cancelled",
            ));
        }
        let (next_config, target_worker) = {
            let mut guard = self.state.lock();
            if matches!(guard.phase, SupervisorPhase::Draining) {
                return Err(WireErrorPayload::host_lifecycle(
                    "not_executed",
                    "worker supervisor is draining",
                ));
            }
            let next_config = build_next(&guard.latest_config);
            match &guard.phase {
                SupervisorPhase::Ready(w) if !w.pending.is_closed() => {
                    (next_config, Some(Arc::clone(w)))
                }
                _ => {
                    guard.latest_config = next_config;
                    guard.config_gen = guard.config_gen.saturating_add(1);
                    return Ok(());
                }
            }
        };
        let worker = target_worker.expect("Ready worker");
        let id = worker.pending.alloc_req_id();
        let rx = match worker.pending.register_request(id) {
            Ok(rx) => rx,
            Err(err) => {
                let mut guard = self.state.lock();
                guard.latest_config = next_config;
                guard.config_gen = guard.config_gen.saturating_add(1);
                return Err(err);
            }
        };
        if let Err(send_err) = worker.writer.send_frame(&HostToWorker::Configure {
            id,
            config: next_config.clone(),
        }) {
            worker.pending.remove_request(id);
            match send_err {
                SendFrameError::Overloaded(err) => return Err(err),
                SendFrameError::Broken(err) => {
                    {
                        let mut guard = self.state.lock();
                        guard.latest_config = next_config;
                        guard.config_gen = guard.config_gen.saturating_add(1);
                    }
                    self.handle_worker_failure_async(&worker, err.clone()).await;
                    return Err(err);
                }
            }
        }
        let timeout = self.spec.handshake_timeout;
        let reply = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                worker.pending.remove_request(id);
                return Err(WireErrorPayload::host_cancel("unknown", "reconfigure cancelled"));
            }
            _ = self.shutdown_cancel.cancelled() => {
                worker.pending.remove_request(id);
                return Err(WireErrorPayload::host_lifecycle("unknown", "worker supervisor shutting down"));
            }
            _ = tokio::time::sleep(timeout) => {
                worker.pending.remove_request(id);
                let err = WireErrorPayload::protocol_unknown(
                    &self.spec.error_codes,
                    format!("worker Configure timed out after {}ms", timeout.as_millis()),
                );
                self.handle_worker_failure_async(&worker, err.clone()).await;
                return Err(err);
            }
            res = rx => match res {
                Ok(inner) => inner,
                Err(_) => return Err(WireErrorPayload::disconnected(&self.spec.error_codes, "worker disconnected during Configure")),
            }
        };
        match reply {
            Ok(_) => {
                let mut guard = self.state.lock();
                guard.latest_config = next_config;
                guard.config_gen = guard.config_gen.saturating_add(1);
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    fn apply_config_update_locked<F>(
        &self,
        build_next: F,
    ) -> std::result::Result<(), WireErrorPayload>
    where
        F: FnOnce(&Value) -> Value,
    {
        let mut dead_worker: Option<(Arc<LiveWorker>, WireErrorPayload)> = None;
        let result = {
            let mut guard = self.state.lock();
            if matches!(guard.phase, SupervisorPhase::Draining) {
                return Err(WireErrorPayload::host_lifecycle(
                    "not_executed",
                    "worker supervisor is draining",
                ));
            }
            let next_config = build_next(&guard.latest_config);
            if let SupervisorPhase::Ready(w) = &guard.phase {
                if !w.pending.is_closed() {
                    let id = w.pending.alloc_req_id();
                    match w.writer.send_frame(&HostToWorker::Configure {
                        id,
                        config: next_config.clone(),
                    }) {
                        Ok(()) => {
                            guard.latest_config = next_config;
                            guard.config_gen = guard.config_gen.saturating_add(1);
                            Ok(())
                        }
                        Err(SendFrameError::Overloaded(err)) => Err(err),
                        Err(SendFrameError::Broken(err)) => {
                            guard.latest_config = next_config;
                            guard.config_gen = guard.config_gen.saturating_add(1);
                            let prev = std::mem::replace(&mut guard.phase, SupervisorPhase::Idle);
                            self.transition_to_failure_state(&mut guard);
                            if let Some(worker) = prev.into_worker() {
                                dead_worker = Some((worker, err.clone()));
                            }
                            Err(err)
                        }
                    }
                } else {
                    guard.latest_config = next_config;
                    guard.config_gen = guard.config_gen.saturating_add(1);
                    Ok(())
                }
            } else {
                guard.latest_config = next_config;
                guard.config_gen = guard.config_gen.saturating_add(1);
                Ok(())
            }
        };
        if let Some((worker, err)) = dead_worker {
            worker.kill_fast(err.clone());
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || worker.kill_and_reap_blocking(err));
            } else {
                worker.kill_and_reap_blocking(err);
            }
        }
        result
    }
}
