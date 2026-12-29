use std::time::Duration;

use conveyor_protocol::{BatchItem, BatchReply, BatchRequest, ErrorReply, JobView};
use reqwest::header::RETRY_AFTER;
use reqwest::redirect::Policy;
use reqwest::{Method, Response, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::backoff::Backoff;
use crate::connection::{endpoint, tls};
use crate::error::ClientError;
use crate::job::Job;

#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Base URL of the API, e.g. `https://queue.example.com`.
    pub url: String,
    /// A `producer` key.
    pub api_key: String,
    /// Longest wait for one answer.
    pub timeout: Duration,
    /// Tries per request, the first included.
    pub max_tries: u32,
    pub backoff: Backoff,
}

impl ClientConfig {
    pub fn new(url: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            api_key: api_key.into(),
            timeout: Duration::from_secs(10),
            max_tries: 5,
            backoff: Backoff::default(),
        }
    }
}

/// An enqueued job.
#[derive(Debug, Clone)]
pub struct Enqueued {
    pub job: JobView,
    /// `true` if the idempotency key had already created this job.
    pub duplicate: bool,
}

/// Enqueues jobs. Cheap to clone; clones share their connections.
#[derive(Debug, Clone)]
pub struct Client {
    http: reqwest::Client,
    config: ClientConfig,
}

impl Client {
    pub fn new(config: ClientConfig) -> Result<Self, ClientError> {
        endpoint(&config.url, "/v1", false).map_err(ClientError::Config)?;
        if config.max_tries == 0 {
            return Err(ClientError::Config("max_tries must be at least 1".into()));
        }
        let tls = tls().map_err(|e| ClientError::Config(e.to_string()))?;
        let http = reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            // a redirect would carry the API key to wherever it points
            .redirect(Policy::none())
            .timeout(config.timeout)
            .build()
            .map_err(|e| ClientError::Config(e.to_string()))?;
        Ok(Self { http, config })
    }

    pub async fn enqueue(&self, job: Job) -> Result<Enqueued, ClientError> {
        let request = with_key(job).request;
        let response = self.send(Method::POST, "/v1/jobs", Some(&request)).await?;
        let duplicate = response.status() == StatusCode::OK;
        let job = read(response).await?;
        Ok(Enqueued { job, duplicate })
    }

    /// Enqueues up to 500 jobs, all or none. The answer has one entry per job, in order.
    pub async fn enqueue_batch(
        &self,
        jobs: impl IntoIterator<Item = Job>,
    ) -> Result<Vec<BatchItem>, ClientError> {
        let jobs = jobs.into_iter().map(|job| with_key(job).request).collect();
        let request = BatchRequest { jobs };
        let response = self
            .send(Method::POST, "/v1/jobs/batch", Some(&request))
            .await?;
        let reply: BatchReply = read(response).await?;
        Ok(reply.jobs)
    }

    pub async fn job(&self, id: Uuid) -> Result<JobView, ClientError> {
        let path = format!("/v1/jobs/{id}");
        read(self.send(Method::GET, &path, None::<&()>).await?).await
    }

    /// Sends a request until it succeeds, fails for good, or the tries are used up. Every
    /// request this client sends can be repeated safely.
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&impl Serialize>,
    ) -> Result<Response, ClientError> {
        let url = endpoint(&self.config.url, path, false).map_err(ClientError::Config)?;
        let mut failures = 0;
        loop {
            let mut request = self
                .http
                .request(method.clone(), url.clone())
                .bearer_auth(&self.config.api_key);
            if let Some(body) = body {
                request = request.json(body);
            }
            let sent = request.send().await;
            failures += 1;
            let last = failures >= self.config.max_tries;
            let backoff = self.config.backoff.delay(failures);
            let wait = match sent {
                Ok(response) if response.status().is_success() => return Ok(response),
                Ok(response) if last || !is_transient(response.status()) => {
                    return Err(api_error(response).await);
                }
                Ok(response) => retry_after(&response).map_or(backoff, |wait| wait.max(backoff)),
                Err(error) if last => return Err(ClientError::Unreachable(error)),
                Err(error) => {
                    tracing::debug!(%error, failures, "request failed; trying again");
                    backoff
                }
            };
            tokio::time::sleep(wait).await;
        }
    }
}

/// Gives the job an idempotency key if it has none, so that a retry after a lost answer
/// does not enqueue it twice.
fn with_key(mut job: Job) -> Job {
    job.request
        .idempotency_key
        .get_or_insert_with(|| Uuid::new_v4().to_string());
    job
}

fn is_transient(status: StatusCode) -> bool {
    status.is_server_error()
        || matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
        )
}

fn retry_after(response: &Response) -> Option<Duration> {
    let secs = response.headers().get(RETRY_AFTER)?.to_str().ok()?;
    secs.parse().ok().map(Duration::from_secs)
}

async fn read<T: DeserializeOwned>(response: Response) -> Result<T, ClientError> {
    response.json().await.map_err(ClientError::Unreachable)
}

async fn api_error(response: Response) -> ClientError {
    let status = response.status();
    match response.json::<ErrorReply>().await {
        Ok(ErrorReply { error }) => ClientError::Api {
            status: status.as_u16(),
            code: error.code,
            message: error.message,
        },
        // something between here and the API answered, e.g. a proxy
        Err(_) => ClientError::Api {
            status: status.as_u16(),
            code: "unknown".into(),
            message: format!("{status} without a conveyor error body"),
        },
    }
}
