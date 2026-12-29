//! What a session asks the store for: work, and whether its key still counts.

use std::time::Instant;

use conveyor_core::{ClaimRequest, JobStore, KeyStore, oldest_slots};

use super::frames::Close;
use super::session::Session;
use conveyor_protocol::ws::{ServerMessage, close};

impl<S: JobStore + KeyStore> Session<'_, S> {
    /// Claims up to the free credits and sends the jobs, unless the session is ending.
    pub(super) async fn claim(&mut self) -> Result<(), Close> {
        if self.winding_down.is_some() {
            return Ok(());
        }
        self.last_claim = Instant::now();
        self.next_claim = self.last_claim + self.config.poll_interval;
        let held = u32::try_from(self.held.len()).unwrap_or(u32::MAX);
        let free = self.hello.credits.saturating_sub(held);
        if free == 0 {
            return Ok(());
        }
        let asked = self.last_claim;
        let claimed = self
            .store
            .claim_with(ClaimRequest {
                queue: &self.hello.queue,
                worker_id: &self.hello.worker_id,
                kinds: Some(&self.hello.kinds),
                limit: free,
                oldest: oldest_slots(free, self.config.oldest_share, rand::random()),
                lease_for: self.config.lease,
            })
            .await;
        let jobs = match claimed {
            Ok(claimed) => {
                if let Some(wait) = claimed.retry_in {
                    self.next_claim = asked + wait.min(self.config.poll_interval);
                }
                claimed.jobs
            }
            Err(error) => {
                // tried again after the poll interval
                tracing::warn!(%error, "claim for a socket worker failed");
                return Ok(());
            }
        };
        for job in jobs {
            if !self.held.insert(&job, asked) {
                continue;
            }
            self.send(&ServerMessage::Job {
                job_id: job.id,
                attempt: job.attempt,
                max_attempts: job.max_attempts,
                kind: job.kind,
                payload: job.payload,
                timeout_secs: job.timeout_secs,
            })?;
        }
        Ok(())
    }

    /// Closes the session once its API key is revoked.
    pub(super) async fn check_key(&self) -> Result<(), Close> {
        let Some(id) = self.caller.key_id else {
            return Ok(());
        };
        let check = self.store.key_is_active(id);
        match tokio::time::timeout(self.config.ping_interval, check).await {
            Ok(Ok(false)) => Err(Close::new(close::KEY_REVOKED, "the API key was revoked")),
            Ok(Ok(true)) => Ok(()),
            // a database outage must not drop every worker; the next check decides
            Ok(Err(error)) => {
                tracing::warn!(%error, "could not check a socket worker's key");
                Ok(())
            }
            Err(_) => {
                tracing::warn!("checking a socket worker's key timed out");
                Ok(())
            }
        }
    }
}
