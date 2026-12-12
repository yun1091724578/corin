//! The clock starts at admission, before resolving a service or polling middleware.
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug)]
pub(super) struct Deadline {
    start: Instant,
    limit: Duration,
}

impl Deadline {
    pub(super) fn new(limit: Duration) -> Self {
        Self {
            start: Instant::now(),
            limit,
        }
    }
    pub(super) fn remaining(self) -> Duration {
        self.limit.saturating_sub(self.start.elapsed())
    }
    pub(super) fn milliseconds(self) -> u64 {
        self.remaining()
            .as_nanos()
            .div_ceil(1_000_000)
            .min(u128::from(u64::MAX)) as u64
    }
    pub(super) fn expired(self) -> bool {
        self.remaining().is_zero()
    }

    pub(super) fn error(self, entered: bool) -> crate::ErrorPayload {
        crate::ErrorPayload::new(format!(
            "service call exceeded {}ms",
            self.limit.as_millis()
        ))
        .with_code("host.timeout")
        .with_category("timeout")
        .with_certainty(if entered { "unknown" } else { "not_executed" })
        .with_retry(if entered { "unknown" } else { "safe" })
    }

    pub(super) async fn wait(self) {
        let remaining = self.remaining();
        if !remaining.is_zero() {
            tokio::time::sleep(remaining).await;
        }
    }
}
