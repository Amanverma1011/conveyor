use std::time::Duration;

use conveyor_protocol::EnqueueRequest;
use serde::Serialize;
use time::OffsetDateTime;

use crate::error::ClientError;

/// A job to enqueue. Everything but the queue, the kind and the payload has a default on
/// the server.
#[derive(Debug, Clone)]
pub struct Job {
    pub(crate) request: EnqueueRequest,
}

impl Job {
    /// `kind` picks the handler; `payload` is what it receives.
    pub fn new(
        queue: impl Into<String>,
        kind: impl Into<String>,
        payload: &impl Serialize,
    ) -> Result<Self, ClientError> {
        let payload = serde_json::to_value(payload)?;
        Ok(Self {
            request: EnqueueRequest::new(queue, kind, payload),
        })
    }

    /// Enqueueing the same job again with the same key returns the first one. Without a
    /// key the client makes one up, which covers its own retries only.
    #[must_use]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.request.idempotency_key = Some(key.into());
        self
    }

    /// The tenant, campaign or event the job belongs to.
    #[must_use]
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.request.group_key = Some(group.into());
        self
    }

    /// From -100 to 100, higher first.
    #[must_use]
    pub fn priority(mut self, priority: i16) -> Self {
        self.request.priority = Some(priority);
        self
    }

    #[must_use]
    pub fn max_attempts(mut self, attempts: i32) -> Self {
        self.request.max_attempts = Some(attempts);
        self
    }

    /// Longest a single attempt may run.
    #[must_use]
    pub fn timeout_secs(mut self, secs: i32) -> Self {
        self.request.timeout_secs = Some(secs);
        self
    }

    /// Runs the job no earlier than `at`. Replaces [`Job::delay`].
    #[must_use]
    pub fn run_at(mut self, at: OffsetDateTime) -> Self {
        self.request.run_at = Some(at);
        self.request.delay_secs = None;
        self
    }

    /// Runs the job no earlier than `delay` from now by the server's clock, in whole
    /// seconds, at most about 136 years. Replaces [`Job::run_at`].
    #[must_use]
    pub fn delay(mut self, delay: Duration) -> Self {
        self.request.delay_secs = Some(u32::try_from(delay.as_secs()).unwrap_or(u32::MAX));
        self.request.run_at = None;
        self
    }
}
