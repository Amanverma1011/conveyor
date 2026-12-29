/// Why a request to the API failed.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The settings cannot work.
    #[error("invalid configuration: {0}")]
    Config(String),

    /// The payload could not be turned into JSON.
    #[error("the payload is not valid JSON: {0}")]
    Payload(#[from] serde_json::Error),

    /// The API answered with an error. `code` is stable, e.g. `forbidden`.
    #[error("the API answered {status} {code}: {message}")]
    Api {
        status: u16,
        code: String,
        message: String,
    },

    /// No answer, after every try.
    #[error("could not reach the API: {0}")]
    Unreachable(#[source] reqwest::Error),
}

/// Why a worker stopped for good. Lost connections are not here: the worker reconnects.
#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("invalid configuration: {0}")]
    Config(String),

    /// The API key is wrong, revoked, or not a worker key.
    #[error("the API refused the key ({status})")]
    Refused { status: u16 },

    /// The server closed the connection for a reason that reconnecting cannot fix.
    #[error("the server closed the connection ({code}): {reason}")]
    Closed { code: u16, reason: String },
}
