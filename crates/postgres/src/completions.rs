//! Completions of many jobs in one statement.
//!
//! Each completion used to be a commit of its own, and commits are what limits
//! throughput. Here one task writes them: while a statement runs, the next completions
//! gather and go out together. An idle process writes a single completion at once, so
//! nothing waits for a batch to fill.

use std::sync::Arc;

use conveyor_core::{CoreError, Lease, Result};
use sqlx::PgPool;
use tokio::sync::{Mutex, mpsc, oneshot};
use uuid::Uuid;

use crate::attempts::record_attempt;
use crate::store::db;

/// Most completions in one statement.
const MAX_BATCH: usize = 256;
/// Completions waiting for the writer before callers wait too.
const QUEUE: usize = 1024;
/// Statements running at the same time. A second one keeps the first from holding up
/// everyone if the database stalls on it.
const WRITERS: usize = 2;

struct Completion {
    lease: Lease,
    done: oneshot::Sender<Result<()>>,
}

/// Hands completions to the writers. Clones share them; they stop when the last clone is
/// gone.
#[derive(Clone)]
pub(crate) struct Completions {
    queue: mpsc::Sender<Completion>,
}

impl Completions {
    /// Must be called on a Tokio runtime.
    pub(crate) fn start(pool: &PgPool) -> Self {
        let (queue, waiting) = mpsc::channel(QUEUE);
        let waiting = Arc::new(Mutex::new(waiting));
        for _ in 0..WRITERS {
            tokio::spawn(write(pool.clone(), Arc::clone(&waiting)));
        }
        Self { queue }
    }

    /// Returns once the completion is committed.
    pub(crate) async fn complete(&self, lease: Lease) -> Result<()> {
        let (done, result) = oneshot::channel();
        let stopped = || CoreError::Store("the completion writer stopped".into());
        self.queue
            .send(Completion { lease, done })
            .await
            .map_err(|_| stopped())?;
        result.await.map_err(|_| stopped())?
    }
}

async fn write(pool: PgPool, waiting: Arc<Mutex<mpsc::Receiver<Completion>>>) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    loop {
        // the lock is held only while taking a batch, so the other writer gathers the next
        // one while this one is written
        let taken = waiting.lock().await.recv_many(&mut batch, MAX_BATCH).await;
        if taken == 0 {
            return;
        }
        write_batch(&pool, &mut batch).await;
    }
}

async fn write_batch(pool: &PgPool, batch: &mut Vec<Completion>) {
    if let [_] = batch.as_slice() {
        for Completion { lease, done } in batch.drain(..) {
            // the caller may be gone; its job is complete either way
            let _ = done.send(complete_one(pool, lease).await);
        }
        return;
    }
    let leases: Vec<Lease> = batch.iter().map(|c| c.lease).collect();
    match complete_many(pool, &leases).await {
        Ok(completed) => {
            for Completion { lease, done } in batch.drain(..) {
                let result = if completed.contains(&lease.job_id) {
                    Ok(())
                } else {
                    // lost, or locked by someone else: this one waits and finds out
                    complete_one(pool, lease).await
                };
                let _ = done.send(result);
            }
        }
        Err(error) => {
            // nothing was written. The jobs keep their leases, and the reaper retries them
            let message = error.to_string();
            for Completion { done, .. } in batch.drain(..) {
                let _ = done.send(Err(CoreError::Store(message.clone().into())));
            }
        }
    }
}

/// Completes the jobs whose lease still holds and returns their ids. Each row is checked
/// against its own token. Rows locked by another transaction are left out: waiting for
/// one while holding the others could deadlock.
async fn complete_many(pool: &PgPool, leases: &[Lease]) -> Result<Vec<Uuid>> {
    let ids: Vec<Uuid> = leases.iter().map(|l| l.job_id).collect();
    let tokens: Vec<Uuid> = leases.iter().map(|l| l.token).collect();
    sqlx::query_scalar(concat!(
        r"
        --sql complete batch
        with ended as (
            update jobs
               set state = 'succeeded', finished_at = now(),
                   lease_token = null, lease_expires_at = null, locked_by = null
             where id = any (array(
                select id from jobs
                where id = any ($1) and state = 'running'
                  and lease_token = ($2::uuid[])[array_position($1, id)]
                for update skip locked
             ))
            returning id, attempt, started_at
        )",
        record_attempt!("succeeded", "null"),
        " returning job_id"
    ))
    .bind(ids)
    .bind(tokens)
    .fetch_all(pool)
    .await
    .map_err(db)
}

async fn complete_one(pool: &PgPool, lease: Lease) -> Result<()> {
    let updated = sqlx::query(concat!(
        r"
        --sql complete
        with ended as (
            update jobs
               set state = 'succeeded', finished_at = now(),
                   lease_token = null, lease_expires_at = null, locked_by = null
             where id = $1 and lease_token = $2 and state = 'running'
            returning id, attempt, started_at
        )",
        record_attempt!("succeeded", "null")
    ))
    .bind(lease.job_id)
    .bind(lease.token)
    .execute(pool)
    .await
    .map_err(db)?
    .rows_affected();
    if updated == 1 {
        Ok(())
    } else {
        Err(CoreError::LeaseLost)
    }
}
