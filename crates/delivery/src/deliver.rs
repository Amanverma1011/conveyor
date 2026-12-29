use std::sync::Arc;
use std::time::{Duration, SystemTime};

use conveyor_core::Job;
use conveyor_runtime::{HandlerResult, Handlers, JobError};
use reqwest::header::{CONTENT_TYPE, HeaderMap, RETRY_AFTER};
use reqwest::redirect::Policy;
use reqwest::{Client, Response, StatusCode};
use rustls::{ClientConfig, RootCertStore};
use serde::Serialize;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::address::PublicOnly;
use crate::endpoint::{Endpoint, Endpoints, Reach};
use crate::signature::{SIGNATURE_HEADER, TIMESTAMP_HEADER, sign};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How much of an error reply is kept with the attempt.
const MAX_ERROR_CHARS: usize = 300;

/// Body of a delivery.
#[derive(Serialize)]
struct Delivery<'a> {
    /// The same for every attempt: receivers use it to recognise a repeat.
    job_id: Uuid,
    kind: &'a str,
    attempt: i32,
    max_attempts: i32,
    payload: &'a serde_json::Value,
}

/// The HTTP client could not be set up.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    #[error("TLS: {0}")]
    Tls(#[from] rustls::Error),
    #[error("HTTP client: {0}")]
    Http(#[from] reqwest::Error),
}

/// Delivers jobs to the configured endpoints.
pub struct Deliveries {
    http: Client,
    endpoints: Vec<Endpoint>,
}

impl Deliveries {
    pub fn new(endpoints: Endpoints) -> Result<Self, DeliveryError> {
        let roots = RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let tls = ClientConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut http = Client::builder()
            .tls_backend_preconfigured(tls)
            .user_agent(concat!("conveyor/", env!("CARGO_PKG_VERSION")))
            // a redirect could point to a private address or to plain HTTP
            .redirect(Policy::none())
            // a proxy would resolve the name itself and skip the address check
            .no_proxy()
            .connect_timeout(CONNECT_TIMEOUT);
        if endpoints.reach == Reach::Public {
            http = http.dns_resolver(PublicOnly);
        }
        Ok(Self {
            http: http.build()?,
            endpoints: endpoints.list,
        })
    }

    /// Adds a handler for the kind of every endpoint. The job's `timeout_secs` bounds each
    /// request, as for any handler.
    #[must_use]
    pub fn register(self, mut handlers: Handlers) -> Handlers {
        for endpoint in self.endpoints {
            let http = self.http.clone();
            let kind = endpoint.kind.clone();
            let endpoint = Arc::new(endpoint);
            handlers = handlers.register(kind, move |context| {
                let (http, endpoint) = (http.clone(), Arc::clone(&endpoint));
                async move { deliver(&http, &endpoint, &context.job).await }
            });
        }
        handlers
    }
}

async fn deliver(http: &Client, endpoint: &Endpoint, job: &Job) -> HandlerResult {
    let delivery = Delivery {
        job_id: job.id,
        kind: &job.kind,
        attempt: job.attempt,
        max_attempts: job.max_attempts,
        payload: &job.payload,
    };
    let body = serde_json::to_vec(&delivery).map_err(JobError::permanent)?;
    // receivers compare this with their own clock, so it is wall-clock time and not the
    // database's
    let timestamp = OffsetDateTime::now_utc().unix_timestamp();
    let signature = sign(&endpoint.secret, timestamp, &body).map_err(JobError::permanent)?;
    let response = http
        .post(endpoint.url.clone())
        .header(CONTENT_TYPE, "application/json")
        .header(TIMESTAMP_HEADER, timestamp)
        .header(SIGNATURE_HEADER, signature)
        .body(body)
        .send()
        .await
        .map_err(|error| JobError::retryable(format!("no answer: {}", causes(&error))))?;
    judge(response).await
}

/// 2xx is success. 429 and 5xx are retried, no sooner than `Retry-After` says. Anything
/// else will not change by asking again.
async fn judge(response: Response) -> HandlerResult {
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let wait = retry_after(response.headers(), SystemTime::now());
    let message = match excerpt(response).await {
        Some(text) => format!("{status}: {text}"),
        None => status.to_string(),
    };
    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        let error = JobError::retryable(message);
        return Err(match wait {
            Some(wait) => error.retry_after(wait),
            None => error,
        });
    }
    if status.is_redirection() {
        return Err(JobError::permanent(format!(
            "{status}: redirects are not followed; configure the final URL"
        )));
    }
    Err(JobError::permanent(message))
}

/// `Retry-After` in either form, seconds or a date.
fn retry_after(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?;
    if let Ok(secs) = value.parse() {
        return Some(Duration::from_secs(secs));
    }
    let at = httpdate::parse_http_date(value).ok()?;
    // a date in the past asks for no wait
    at.duration_since(now).ok()
}

/// The start of the reply, for whoever reads the attempt's error. Only the first chunk is
/// read, so a receiver cannot make conveyor load a large body.
async fn excerpt(mut response: Response) -> Option<String> {
    let chunk = response.chunk().await.ok()??;
    let text: String = String::from_utf8_lossy(&chunk)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_ERROR_CHARS)
        .collect();
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_owned())
}

/// The error with its causes: reqwest's own message says little without them. The URL is
/// left out, because it may contain a secret path.
fn causes(error: &reqwest::Error) -> String {
    let mut parts = Vec::new();
    let mut cause = std::error::Error::source(error);
    while let Some(error) = cause {
        parts.push(error.to_string());
        cause = error.source();
    }
    if parts.is_empty() {
        "the request failed".to_owned()
    } else {
        parts.join(": ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_is_read_as_seconds_or_as_a_date() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let wait = |value: String| {
            let mut headers = HeaderMap::new();
            headers.insert(RETRY_AFTER, value.parse().unwrap());
            retry_after(&headers, now)
        };
        assert_eq!(wait("30".into()), Some(Duration::from_secs(30)));
        let later = httpdate::fmt_http_date(now + Duration::from_secs(90));
        assert_eq!(wait(later), Some(Duration::from_secs(90)));
        assert_eq!(wait(httpdate::fmt_http_date(SystemTime::UNIX_EPOCH)), None);
        assert_eq!(wait("soon".into()), None);
        assert_eq!(retry_after(&HeaderMap::new(), now), None);
    }
}
