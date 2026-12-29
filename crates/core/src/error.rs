/// Errors shared by every layer. Adapters map their own failures into these, so the
/// API layer can turn each variant into exactly one HTTP status.
#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("invalid input: {0}")]
    Validation(String),

    #[error("not found")]
    NotFound,

    /// The caller's lease token no longer matches the job. The lease expired, the
    /// reaper took the job back, and another worker may own it now. The caller must
    /// drop its result: this is the fencing rule that prevents double completion.
    #[error("lease lost: the job was reclaimed by another worker")]
    LeaseLost,

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("storage error: {0}")]
    Store(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl From<conveyor_protocol::UnknownState> for CoreError {
    fn from(error: conveyor_protocol::UnknownState) -> Self {
        Self::Validation(error.to_string())
    }
}

impl CoreError {
    pub fn validation(msg: impl Into<String>) -> Self {
        Self::Validation(msg.into())
    }
}

pub type Result<T, E = CoreError> = std::result::Result<T, E>;
