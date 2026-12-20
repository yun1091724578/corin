//! Opt-in ownership of a producer's terminal obligation.

use crate::{ErrorPayload, PushOutcome, StreamSink};
use serde_json::Value;

/// Non-cloneable producer. Explicit settlement consumes the producer. Dropping it
/// first fails the stream after draining accepted data, even before its first poll.
/// A previously cloned raw sink can still win the shared first-settlement race.
#[must_use = "dropping a managed producer reports premature exit"]
pub struct ManagedStreamSink {
    sink: StreamSink,
    fallback: Option<ErrorPayload>,
    unwind: Option<ErrorPayload>,
}

impl StreamSink {
    /// Transfer responsibility before constructing the producer future. The caller
    /// supplies the failure because Drop alone cannot determine why a task ended.
    pub fn into_managed(self, fallback: ErrorPayload) -> ManagedStreamSink {
        ManagedStreamSink {
            sink: self,
            fallback: Some(fallback),
            unwind: None,
        }
    }
}

impl ManagedStreamSink {
    /// Override the fallback when the current thread is unwinding a panic.
    pub fn with_panic_payload(mut self, payload: ErrorPayload) -> Self {
        self.unwind = Some(payload);
        self
    }

    /// Await credit using the existing stream window.
    pub async fn send(&self, frame: Value) -> PushOutcome {
        self.sink.send(frame).await
    }

    /// Close normally after draining accepted data.
    pub fn close(self) -> PushOutcome {
        self.sink.close()
    }

    /// Fail after draining accepted data.
    pub fn fail_after_drain_payload(self, payload: ErrorPayload) -> PushOutcome {
        self.sink.fail_after_drain_payload(payload)
    }

    /// Commit the final frame and error together. See [StreamSink::fail_with_trailing_payload].
    pub fn fail_with_trailing_payload(self, frame: Value, payload: ErrorPayload) -> PushOutcome {
        self.sink.fail_with_trailing_payload(frame, payload)
    }
}

impl Drop for ManagedStreamSink {
    fn drop(&mut self) {
        if self.sink.is_finished() {
            return;
        }
        let panic = std::thread::panicking()
            .then(|| self.unwind.take())
            .flatten();
        if let Some(payload) = panic.or_else(|| self.fallback.take()) {
            self.sink.fail_after_drain_payload(payload);
        }
    }
}
