use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde_json::Value;
use tokio::sync::{mpsc, watch};

use crate::{CancelToken, Result};

pub const STREAM_WINDOW: usize = 4;

#[non_exhaustive]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StreamErrorKind {
    Cancelled,
    TaskAborted,
    LifecycleUnavailable,
    ClosedBeforeDelivery,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StreamError {
    pub kind: StreamErrorKind,
    pub message: String,
}

impl StreamError {
    pub fn new(kind: StreamErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn code(&self) -> &'static str {
        match self.kind {
            StreamErrorKind::Cancelled => "corin.stream.cancelled",
            StreamErrorKind::TaskAborted => "corin.stream.task_aborted",
            StreamErrorKind::LifecycleUnavailable => "corin.stream.lifecycle_unavailable",
            StreamErrorKind::ClosedBeforeDelivery => "corin.stream.closed_before_delivery",
        }
    }

    pub fn category(&self) -> &'static str {
        match self.kind {
            StreamErrorKind::Cancelled => "cancel",
            StreamErrorKind::TaskAborted => "unknown",
            StreamErrorKind::LifecycleUnavailable => "lifecycle",
            StreamErrorKind::ClosedBeforeDelivery => "protocol",
        }
    }
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StreamError {}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PushOutcome {
    Sent,
    Pending,
    Gone,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamOutcome {
    Closed,
    Failed(String),
    Abandoned,
}

pub trait StreamObserver: Send + Sync + 'static {
    fn credit_available(&self, on_credit: u64, window: usize);
    fn finished(&self, outcome: &StreamOutcome, waiting: Vec<u64>);
}

struct StreamState {
    life: Mutex<Life>,
    gone: AtomicBool,
    done: watch::Sender<bool>,
    observer: OnceLock<Arc<dyn StreamObserver>>,
    sink_count: AtomicUsize,
    window: usize,
}

struct StreamFault {
    error: Option<crate::Error>,
    message: String,
}

impl StreamFault {
    fn from_message(message: String) -> Self {
        Self {
            error: None,
            message,
        }
    }

    fn from_error(err: crate::Error) -> Self {
        let message = err.to_string();
        Self {
            error: Some(err),
            message,
        }
    }

    fn take(&mut self) -> crate::Error {
        self.error
            .take()
            .unwrap_or_else(|| self.message.clone().into())
    }
}

struct Life {
    outcome: Option<StreamOutcome>,
    fault: Option<StreamFault>,
    trailing_fault: Option<StreamFault>,
    fault_code: Option<Box<str>>,
    trailing: Option<Value>,
    waiting: VecDeque<u64>,
    in_flight_guard: Option<crate::context::InFlightCallGuard>,
}

impl StreamState {
    fn finish(
        &self,
        outcome: StreamOutcome,
        fault: Option<StreamFault>,
        fault_code: Option<Box<str>>,
    ) -> bool {
        let (waiting, guard) = {
            let mut life = self.life.lock().unwrap();
            if life.outcome.is_some() {
                return false;
            }
            life.outcome = Some(outcome.clone());
            life.fault_code = fault_code;
            if fault.is_some() {
                life.fault = fault;
                life.trailing_fault = None;
                life.trailing = None;
            }
            (
                life.waiting.drain(..).collect::<Vec<_>>(),
                life.in_flight_guard.take(),
            )
        };
        if let Some(observer) = self.observer.get() {
            observer.finished(&outcome, waiting);
        }
        self.done.send_replace(true);
        drop(guard);
        true
    }

    fn finish_after_drain(
        &self,
        outcome: StreamOutcome,
        trailing_fault: StreamFault,
        fault_code: Option<Box<str>>,
    ) -> bool {
        let (waiting, guard) = {
            let mut life = self.life.lock().unwrap();
            if life.outcome.is_some() {
                return false;
            }
            life.outcome = Some(outcome.clone());
            life.fault_code = fault_code;
            life.trailing_fault = Some(trailing_fault);
            (
                life.waiting.drain(..).collect::<Vec<_>>(),
                life.in_flight_guard.take(),
            )
        };
        if let Some(observer) = self.observer.get() {
            observer.finished(&outcome, waiting);
        }
        self.done.send_replace(true);
        drop(guard);
        true
    }

    fn is_finished(&self) -> bool {
        self.life.lock().unwrap().outcome.is_some()
    }

    fn failed_code(&self) -> Option<Box<str>> {
        let life = self.life.lock().unwrap();
        match life.outcome {
            Some(StreamOutcome::Failed(_)) | Some(StreamOutcome::Abandoned) => life
                .fault_code
                .clone()
                .or_else(|| Some("stream_failed".into())),
            _ => None,
        }
    }

    fn take_fault(&self) -> Option<crate::Error> {
        self.life
            .lock()
            .unwrap()
            .fault
            .as_mut()
            .map(StreamFault::take)
    }

    fn take_end_fault(&self) -> Option<crate::Error> {
        let mut life = self.life.lock().unwrap();
        if let Some(fault) = life.fault.as_mut() {
            return Some(fault.take());
        }
        life.trailing_fault.as_mut().map(StreamFault::take)
    }

    fn fail_boxed_error(&self, err: crate::Error) -> PushOutcome {
        let message = err.to_string();
        let code = crate::classify_error_code(err.as_ref(), "stream_failed")
            .into_owned()
            .into_boxed_str();
        if self.finish(
            StreamOutcome::Failed(message),
            Some(StreamFault::from_error(err)),
            Some(code),
        ) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    async fn wait_finished(&self) {
        let mut rx = self.done.subscribe();
        if *rx.borrow() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct StreamWatcher {
    state: Arc<StreamState>,
}

impl StreamWatcher {
    pub(crate) async fn wait_finished(&self) {
        self.state.wait_finished().await;
    }

    pub(crate) fn fail_error_payload(&self, payload: crate::ErrorPayload) -> PushOutcome {
        self.state.fail_boxed_error(Box::new(payload))
    }
}

#[derive(Clone)]
pub(crate) struct WeakStreamWatcher {
    state: Weak<StreamState>,
}

impl WeakStreamWatcher {
    pub(crate) fn failed_code(&self) -> Option<Box<str>> {
        self.state.upgrade().and_then(|s| s.failed_code())
    }
}

pub struct StreamSink {
    tx: mpsc::Sender<Value>,
    state: Arc<StreamState>,
}

impl Clone for StreamSink {
    fn clone(&self) -> Self {
        self.state.sink_count.fetch_add(1, Ordering::Relaxed);
        Self {
            tx: self.tx.clone(),
            state: self.state.clone(),
        }
    }
}

impl Drop for StreamSink {
    fn drop(&mut self) {
        if self.state.sink_count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.state.finish(StreamOutcome::Closed, None, None);
        }
    }
}

impl StreamSink {
    pub fn new(window: usize) -> (StreamSink, AsyncStream) {
        let window = window.max(1);
        let (tx, rx) = mpsc::channel(window);
        let (done, _) = watch::channel(false);
        let state = Arc::new(StreamState {
            life: Mutex::new(Life {
                outcome: None,
                fault: None,
                trailing_fault: None,
                fault_code: None,
                trailing: None,
                waiting: VecDeque::new(),
                in_flight_guard: None,
            }),
            gone: AtomicBool::new(false),
            done,
            observer: OnceLock::new(),
            sink_count: AtomicUsize::new(1),
            window,
        });
        (
            StreamSink {
                tx,
                state: state.clone(),
            },
            AsyncStream {
                rx,
                state,
                cancel: None,
                call_cancel: None,
            },
        )
    }

    pub(crate) fn attach_in_flight_guard(&self, guard: crate::context::InFlightCallGuard) {
        let leftover = {
            let mut life = self.state.life.lock().unwrap();
            if life.outcome.is_none() {
                life.in_flight_guard = Some(guard);
                None
            } else {
                Some(guard)
            }
        };
        drop(leftover);
    }

    pub fn observe(&self, observer: Arc<dyn StreamObserver>) {
        if self.state.observer.set(observer).is_ok() {
            let (outcome, waiting) = {
                let mut life = self.state.life.lock().unwrap();
                (
                    life.outcome.clone(),
                    life.waiting.drain(..).collect::<Vec<_>>(),
                )
            };
            if let Some(outcome) = outcome {
                if let Some(obs) = self.state.observer.get() {
                    obs.finished(&outcome, waiting);
                }
            }
        }
    }

    pub fn window(&self) -> usize {
        self.state.window
    }

    pub fn buffered(&self) -> usize {
        let trailing = usize::from(self.state.life.lock().unwrap().trailing.is_some());
        (self.tx.max_capacity() - self.tx.capacity()) + trailing
    }

    pub fn waiting(&self) -> usize {
        self.state.life.lock().unwrap().waiting.len()
    }

    pub fn is_finished(&self) -> bool {
        self.state.is_finished()
    }

    pub(crate) fn has_pending_delivery(&self) -> bool {
        let life = self.state.life.lock().unwrap();
        self.tx.max_capacity() > self.tx.capacity()
            || life.trailing.is_some()
            || life.trailing_fault.is_some()
    }

    pub(crate) fn watcher(&self) -> StreamWatcher {
        StreamWatcher {
            state: self.state.clone(),
        }
    }

    pub(crate) fn weak_watcher(&self) -> WeakStreamWatcher {
        WeakStreamWatcher {
            state: Arc::downgrade(&self.state),
        }
    }

    pub fn push(&self, chunk: Value) -> PushOutcome {
        self.push_with(chunk, None)
    }

    pub fn push_awaiting(&self, chunk: Value, on_credit: u64) -> PushOutcome {
        self.push_with(chunk, Some(on_credit))
    }

    fn push_with(&self, chunk: Value, on_credit: Option<u64>) -> PushOutcome {
        let mut life = self.state.life.lock().unwrap();
        if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
            return PushOutcome::Gone;
        }
        match self.tx.try_send(chunk) {
            Ok(()) => PushOutcome::Sent,
            Err(mpsc::error::TrySendError::Full(_)) => {
                if let Some(id) = on_credit {
                    life.waiting.push_back(id);
                }
                PushOutcome::Pending
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                drop(life);
                self.state.gone.store(true, Ordering::SeqCst);
                PushOutcome::Gone
            }
        }
    }

    pub async fn send(&self, chunk: Value) -> PushOutcome {
        let chunk = {
            let life = self.state.life.lock().unwrap();
            if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
                return PushOutcome::Gone;
            }
            match self.tx.try_send(chunk) {
                Ok(()) => return PushOutcome::Sent,
                Err(mpsc::error::TrySendError::Full(chunk)) => chunk,
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.state.gone.store(true, Ordering::SeqCst);
                    return PushOutcome::Gone;
                }
            }
        };
        let mut done = self.state.done.subscribe();
        if *done.borrow() {
            return PushOutcome::Gone;
        }
        tokio::select! {
            reserved = self.tx.reserve() => match reserved {
                Ok(permit) => {
                    let life = self.state.life.lock().unwrap();
                    if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
                        drop(permit);
                        return PushOutcome::Gone;
                    }
                    permit.send(chunk);
                    PushOutcome::Sent
                }
                Err(_) => {
                    self.state.gone.store(true, Ordering::SeqCst);
                    PushOutcome::Gone
                }
            },
            _ = done.changed() => PushOutcome::Gone,
        }
    }

    pub fn close(&self) -> PushOutcome {
        if self.state.finish(StreamOutcome::Closed, None, None) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    pub fn close_with(&self, chunk: Value) -> PushOutcome {
        let (waiting, guard) = {
            let mut life = self.state.life.lock().unwrap();
            if life.outcome.is_some() || self.state.gone.load(Ordering::SeqCst) {
                return PushOutcome::Gone;
            }
            match self.tx.try_send(chunk) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(chunk)) => {
                    life.trailing = Some(chunk);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    drop(life);
                    self.state.gone.store(true, Ordering::SeqCst);
                    return PushOutcome::Gone;
                }
            }
            life.outcome = Some(StreamOutcome::Closed);
            (
                life.waiting.drain(..).collect::<Vec<_>>(),
                life.in_flight_guard.take(),
            )
        };
        if let Some(observer) = self.state.observer.get() {
            observer.finished(&StreamOutcome::Closed, waiting);
        }
        self.state.done.send_replace(true);
        drop(guard);
        PushOutcome::Sent
    }

    pub fn fail(&self, reason: impl Into<String>) -> PushOutcome {
        let reason = reason.into();
        if self.state.finish(
            StreamOutcome::Failed(reason.clone()),
            Some(StreamFault::from_message(reason)),
            Some("stream_failed".into()),
        ) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    pub fn fail_error(&self, err: impl Into<crate::Error>) -> PushOutcome {
        self.fail_boxed_error(err.into())
    }

    pub fn fail_boxed_error(&self, err: crate::Error) -> PushOutcome {
        self.state.fail_boxed_error(err)
    }

    pub fn fail_error_payload(&self, payload: crate::ErrorPayload) -> PushOutcome {
        self.fail_boxed_error(Box::new(payload))
    }

    pub fn fail_after_drain(&self, err: impl Into<crate::Error>) -> PushOutcome {
        self.fail_after_drain_boxed(err.into())
    }

    pub fn fail_after_drain_boxed(&self, err: crate::Error) -> PushOutcome {
        let message = err.to_string();
        let code = crate::classify_error_code(err.as_ref(), "stream_failed")
            .into_owned()
            .into_boxed_str();
        if self.state.finish_after_drain(
            StreamOutcome::Failed(message),
            StreamFault::from_error(err),
            Some(code),
        ) {
            PushOutcome::Sent
        } else {
            PushOutcome::Gone
        }
    }

    pub fn fail_after_drain_payload(&self, payload: crate::ErrorPayload) -> PushOutcome {
        self.fail_after_drain_boxed(Box::new(payload))
    }

    pub(crate) fn failed_code(&self) -> Option<Box<str>> {
        self.state.failed_code()
    }
}

pub struct AsyncStream {
    rx: mpsc::Receiver<Value>,
    state: Arc<StreamState>,
    cancel: Option<CancelToken>,
    call_cancel: Option<Arc<crate::context::CallCancelSlot>>,
}

impl AsyncStream {
    pub(crate) fn attach_cancel(&mut self, cancel: CancelToken) {
        self.cancel = Some(cancel);
    }

    pub(crate) fn attach_call_cancel(&mut self, slot: Arc<crate::context::CallCancelSlot>) {
        self.call_cancel = Some(slot);
    }

    pub async fn next(&mut self) -> Result<Option<Value>> {
        let mut done = self.state.done.subscribe();
        loop {
            enum Step {
                Data(Value),
                Trailing(Value),
                End,
                Fault(crate::Error),
                Wait,
            }
            let step = {
                let mut life = self.state.life.lock().unwrap();
                if let Some(fault) = life.fault.as_mut() {
                    Step::Fault(fault.take())
                } else {
                    match self.rx.try_recv() {
                        Ok(chunk) => Step::Data(chunk),
                        Err(mpsc::error::TryRecvError::Disconnected) => {
                            if let Some(last) = life.trailing.take() {
                                Step::Trailing(last)
                            } else {
                                Step::End
                            }
                        }
                        Err(mpsc::error::TryRecvError::Empty) => {
                            if let Some(last) = life.trailing.take() {
                                Step::Trailing(last)
                            } else if life.outcome.is_some() {
                                Step::End
                            } else {
                                Step::Wait
                            }
                        }
                    }
                }
            };
            match step {
                Step::Data(chunk) => {
                    self.credit();
                    return Ok(Some(chunk));
                }
                Step::Trailing(chunk) => return Ok(Some(chunk)),
                Step::End => return self.end(),
                Step::Fault(fault) => return Err(fault),
                Step::Wait => {}
            }
            tokio::select! {
                received = self.rx.recv() => match received {
                    Some(chunk) => {
                        if let Some(fault) = self.state.take_fault() {
                            return Err(fault);
                        }
                        self.credit();
                        return Ok(Some(chunk));
                    }
                    None => {
                        if let Some(fault) = self.state.take_fault() {
                            return Err(fault);
                        }
                        if let Some(last) = self.state.life.lock().unwrap().trailing.take() {
                            return Ok(Some(last));
                        }
                        return self.end();
                    }
                },
                _ = done.changed() => continue,
            }
        }
    }

    fn end(&self) -> Result<Option<Value>> {
        self.state.finish(StreamOutcome::Closed, None, None);
        match self.state.take_end_fault() {
            Some(fault) => Err(fault),
            None => Ok(None),
        }
    }

    fn credit(&self) {
        let id = { self.state.life.lock().unwrap().waiting.pop_front() };
        let Some(id) = id else { return };
        let window = self.state.window - self.rx.len();
        if let Some(observer) = self.state.observer.get() {
            observer.credit_available(id, window);
        }
    }
}

impl Drop for AsyncStream {
    fn drop(&mut self) {
        self.state.gone.store(true, Ordering::SeqCst);
        let err = StreamError::new(StreamErrorKind::Cancelled, "消费者已经不再读这条流");
        let code = err.code().into();
        let abandoned = self.state.finish(
            StreamOutcome::Abandoned,
            Some(StreamFault::from_error(Box::new(err))),
            Some(code),
        );
        if abandoned {
            if let Some(slot) = self.call_cancel.take() {
                slot.cancel_on_drop();
            }
            if let Some(cancel) = self.cancel.take() {
                cancel.cancel();
            }
        }
    }
}
