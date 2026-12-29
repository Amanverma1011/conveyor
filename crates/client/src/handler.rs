use std::collections::HashMap;
use std::fmt::Display;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use conveyor_protocol::ws::AckOutcome;
use serde::de::DeserializeOwned;
use serde_json::Value;
use uuid::Uuid;

/// Which attempt of which job a handler is running.
#[derive(Debug, Clone)]
pub struct JobContext {
    pub job_id: Uuid,
    pub kind: String,
    /// From 1.
    pub attempt: i32,
    pub max_attempts: i32,
    /// The server cancels the attempt after this long.
    pub timeout: Duration,
}

/// Error a handler returns. The handler decides whether a retry could help.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobError {
    pub(crate) outcome: AckOutcome,
    pub(crate) message: String,
    pub(crate) retry_after: Option<Duration>,
}

impl JobError {
    /// Try again, with the server's backoff.
    pub fn retryable(message: impl Display) -> Self {
        Self {
            outcome: AckOutcome::Retryable,
            message: message.to_string(),
            retry_after: None,
        }
    }

    /// Try again, but not before `wait` has passed.
    pub fn retry_after(message: impl Display, wait: Duration) -> Self {
        Self {
            retry_after: Some(wait),
            ..Self::retryable(message)
        }
    }

    /// A retry cannot help: the job is dead.
    pub fn permanent(message: impl Display) -> Self {
        Self {
            outcome: AckOutcome::Permanent,
            ..Self::retryable(message)
        }
    }
}

impl Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JobError {}

pub type HandlerResult = Result<(), JobError>;

type Running = Pin<Box<dyn Future<Output = HandlerResult> + Send>>;
type Handler = Arc<dyn Fn(Value, JobContext) -> Running + Send + Sync>;

/// Handlers by kind.
#[derive(Clone, Default)]
pub(crate) struct Handlers(HashMap<String, Handler>);

impl Handlers {
    pub(crate) fn insert<P, F, Fut>(&mut self, kind: String, handler: F)
    where
        P: DeserializeOwned,
        F: Fn(P, JobContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        let handler: Handler = Arc::new(move |payload, context| {
            match serde_json::from_value(payload) {
                Ok(payload) => Box::pin(handler(payload, context)),
                // it will not match on the next attempt either
                Err(error) => {
                    let message = format!("payload does not match `{}`: {error}", context.kind);
                    Box::pin(async { Err(JobError::permanent(message)) })
                }
            }
        });
        self.0.insert(kind, handler);
    }

    pub(crate) fn kinds(&self) -> Vec<String> {
        self.0.keys().cloned().collect()
    }

    pub(crate) fn start(&self, payload: Value, context: JobContext) -> Running {
        if let Some(handler) = self.0.get(&context.kind) {
            handler(payload, context)
        } else {
            // the server sends only kinds from `hello`; another worker may have this one
            let message = format!("this worker has no handler for `{}`", context.kind);
            Box::pin(async { Err(JobError::retryable(message)) })
        }
    }
}

impl std::fmt::Debug for Handlers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.0.keys()).finish()
    }
}
