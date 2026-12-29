use std::collections::HashMap;
use std::fmt::Display;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{FailureKind, Job};
use serde::de::DeserializeOwned;

/// Error a handler returns. The handler decides whether a retry could help.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobError {
    pub kind: FailureKind,
    pub message: String,
    /// Shortest wait before the retry, when the failure said so.
    pub retry_after: Option<Duration>,
}

impl JobError {
    pub fn retryable(message: impl Display) -> Self {
        Self {
            kind: FailureKind::Retryable,
            message: message.to_string(),
            retry_after: None,
        }
    }

    /// Waits at least `wait` before the next attempt, or longer if the backoff says so.
    #[must_use]
    pub fn retry_after(mut self, wait: Duration) -> Self {
        self.retry_after = Some(wait);
        self
    }

    pub fn permanent(message: impl Display) -> Self {
        Self {
            kind: FailureKind::Permanent,
            message: message.to_string(),
            retry_after: None,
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

/// What a handler receives: the job as claimed, including which attempt this is.
#[derive(Debug, Clone)]
pub struct JobContext {
    pub job: Job,
}

impl JobContext {
    /// Deserializes the payload. A payload that does not match the handler's type
    /// will never match, so the error is permanent.
    pub fn payload<T: DeserializeOwned>(&self) -> Result<T, JobError> {
        serde_json::from_value(self.job.payload.clone()).map_err(|e| {
            JobError::permanent(format!("payload does not match `{}`: {e}", self.job.kind))
        })
    }
}

type BoxFuture = Pin<Box<dyn Future<Output = HandlerResult> + Send>>;
pub(crate) type HandlerFn = Arc<dyn Fn(JobContext) -> BoxFuture + Send + Sync>;

/// Maps a job `kind` to the async function that runs it.
///
/// ```
/// use conveyor_runtime::{Handlers, JobError};
///
/// let handlers = Handlers::new().register("email.send", |ctx| async move {
///     let to: String = ctx.payload()?;
///     if to.is_empty() {
///         return Err(JobError::permanent("no recipient"));
///     }
///     Ok(())
/// });
/// assert_eq!(handlers.kinds().collect::<Vec<_>>(), ["email.send"]);
/// ```
#[derive(Clone, Default)]
pub struct Handlers {
    by_kind: HashMap<String, HandlerFn>,
}

impl Handlers {
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn register<F, Fut>(mut self, kind: impl Into<String>, handler: F) -> Self
    where
        F: Fn(JobContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        let handler: HandlerFn = Arc::new(move |ctx| Box::pin(handler(ctx)));
        self.by_kind.insert(kind.into(), handler);
        self
    }

    pub(crate) fn get(&self, kind: &str) -> Option<HandlerFn> {
        self.by_kind.get(kind).cloned()
    }

    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.by_kind.keys().map(String::as_str)
    }
}

impl std::fmt::Debug for Handlers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Handlers")
            .field("kinds", &self.by_kind.keys().collect::<Vec<_>>())
            .finish()
    }
}
