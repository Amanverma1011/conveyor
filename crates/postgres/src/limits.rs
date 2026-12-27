//! Rate and concurrency limits at claim time.
//!
//! A claim that may take limited kinds locks their rows in `kind_limits`, works out how
//! many jobs of each it may start, claims, and pays for what it took before it lets the
//! rows go. Claims of the same limited kind therefore happen one after another.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use conveyor_core::{Bucket, Job, Result};
use sqlx::{PgPool, Postgres, Transaction};

use crate::store::db;

/// How long a process trusts its list of limited kinds. A stale list is safe: the claim
/// statement skips a limited kind it was given no allowance for, so a new limit only
/// delays that kind's jobs by up to this long.
const TRUSTED_FOR: Duration = Duration::from_secs(1);
/// Forget every queue beyond this many, so queue names cannot fill the memory.
const MAX_QUEUES: usize = 1_000;
/// How soon to look again for a free slot under `max_running`: a job that ends on
/// another worker sends no notification.
const SLOT_RETRY: Duration = Duration::from_millis(100);

type Entries = HashMap<String, (Instant, Arc<Vec<String>>)>;

/// Which kinds have limits, per queue.
#[derive(Clone, Default)]
pub(crate) struct LimitedKinds(Arc<Mutex<Entries>>);

impl LimitedKinds {
    pub(crate) async fn of(&self, pool: &PgPool, queue: &str) -> Result<Arc<Vec<String>>> {
        if let Some((read_at, kinds)) = self.entries().get(queue)
            && read_at.elapsed() < TRUSTED_FOR
        {
            return Ok(Arc::clone(kinds));
        }
        let kinds: Vec<String> =
            sqlx::query_scalar("select kind from kind_limits where queue = $1")
                .bind(queue)
                .fetch_all(pool)
                .await
                .map_err(db)?;
        let kinds = Arc::new(kinds);
        let mut entries = self.entries();
        if entries.len() >= MAX_QUEUES {
            entries.clear();
        }
        entries.insert(queue.to_owned(), (Instant::now(), Arc::clone(&kinds)));
        Ok(kinds)
    }

    /// After a change made through this process.
    pub(crate) fn forget(&self, queue: &str) {
        self.entries().remove(queue);
    }

    fn entries(&self) -> std::sync::MutexGuard<'_, Entries> {
        // the map is valid after any panic: every change is a single insert or remove
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// How many jobs of one limited kind a claim may start.
pub(crate) struct Allowance {
    pub kind: String,
    pub cap: u32,
    bucket: Option<Bucket>,
    elapsed: f64,
    /// Free slots under `max_running`, if there is one.
    slots: Option<u32>,
}

#[derive(sqlx::FromRow)]
struct LimitRow {
    kind: String,
    rate_per_sec: Option<f64>,
    burst: Option<i32>,
    max_running: Option<i32>,
    tokens: f64,
    elapsed: f64,
}

/// Locks the limits of `kinds` for the rest of the transaction. Unless `wait` is set,
/// kinds another claim is busy with are left out.
pub(crate) async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    queue: &str,
    kinds: &[String],
    limit: u32,
    wait: bool,
) -> Result<Vec<Allowance>> {
    // in kind order, so two claims that wait for each other's rows cannot deadlock
    const WAIT: &str = r"
        --sql lock kind limits
        select kind, rate_per_sec, burst, max_running, tokens,
               extract(epoch from clock_timestamp() - refilled_at)::float8 as elapsed
        from kind_limits where queue = $1 and kind = any($2)
        order by kind for update
        ";
    const SKIP: &str = r"
        --sql lock free kind limits
        select kind, rate_per_sec, burst, max_running, tokens,
               extract(epoch from clock_timestamp() - refilled_at)::float8 as elapsed
        from kind_limits where queue = $1 and kind = any($2)
        order by kind for update skip locked
        ";
    let rows: Vec<LimitRow> = sqlx::query_as(if wait { WAIT } else { SKIP })
        .bind(queue)
        .bind(kinds)
        .fetch_all(&mut **tx)
        .await
        .map_err(db)?;
    let counted: Vec<&str> = rows
        .iter()
        .filter(|row| row.max_running.is_some())
        .map(|row| row.kind.as_str())
        .collect();
    let running = running(tx, queue, &counted).await?;
    Ok(rows
        .into_iter()
        .map(|row| allow(row, &running, limit))
        .collect())
}

/// Counted after the limits are locked, in a statement of its own, so it sees every job
/// that an earlier claim of the kind started.
async fn running(
    tx: &mut Transaction<'_, Postgres>,
    queue: &str,
    kinds: &[&str],
) -> Result<HashMap<String, i64>> {
    if kinds.is_empty() {
        return Ok(HashMap::new());
    }
    let counts: Vec<(String, i64)> = sqlx::query_as(
        r"
        --sql count running by kind
        select kind, count(*) from jobs
        where state = 'running' and queue = $1 and kind = any($2)
        group by kind
        ",
    )
    .bind(queue)
    .bind(kinds)
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;
    Ok(counts.into_iter().collect())
}

fn allow(row: LimitRow, running: &HashMap<String, i64>, limit: u32) -> Allowance {
    let bucket = row.rate_per_sec.zip(row.burst).map(|(rate, burst)| {
        Bucket {
            rate,
            burst: f64::from(burst),
            tokens: row.tokens,
        }
        .refill(row.elapsed)
    });
    let slots = row.max_running.map(|max| {
        let busy = running.get(&row.kind).copied().unwrap_or(0);
        u32::try_from(i64::from(max) - busy).unwrap_or(0)
    });
    let cap = limit
        .min(bucket.map_or(limit, |bucket| bucket.available(limit)))
        .min(slots.unwrap_or(limit));
    Allowance {
        kind: row.kind,
        cap,
        bucket,
        elapsed: row.elapsed,
        slots,
    }
}

/// Takes the tokens for `jobs` out of their buckets.
pub(crate) async fn pay(
    tx: &mut Transaction<'_, Postgres>,
    queue: &str,
    allowances: &mut [Allowance],
    jobs: &[Job],
) -> Result<()> {
    let (mut kinds, mut tokens, mut elapsed) = (Vec::new(), Vec::new(), Vec::new());
    for allowance in allowances {
        let taken = jobs.iter().filter(|job| job.kind == allowance.kind).count();
        let taken = u32::try_from(taken).unwrap_or(u32::MAX);
        allowance.cap = allowance.cap.saturating_sub(taken);
        allowance.slots = allowance.slots.map(|slots| slots.saturating_sub(taken));
        let Some(bucket) = allowance.bucket.as_mut().filter(|_| taken > 0) else {
            continue;
        };
        *bucket = bucket.take(taken);
        kinds.push(allowance.kind.as_str());
        tokens.push(bucket.tokens);
        elapsed.push(allowance.elapsed.max(0.0));
    }
    if kinds.is_empty() {
        return Ok(());
    }
    sqlx::query(
        r"
        --sql take tokens
        update kind_limits l
           set tokens = t.tokens, refilled_at = l.refilled_at + make_interval(secs => t.elapsed)
          from unnest($2::text[], $3::float8[], $4::float8[]) as t(kind, tokens, elapsed)
         where l.queue = $1 and l.kind = t.kind
        ",
    )
    .bind(queue)
    .bind(&kinds)
    .bind(&tokens)
    .bind(&elapsed)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    Ok(())
}

/// When to claim again, if jobs are ready but held back by a limit that is used up.
pub(crate) async fn retry_in(
    pool: &PgPool,
    queue: &str,
    allowances: &[Allowance],
) -> Result<Option<Duration>> {
    let used_up: Vec<&Allowance> = allowances.iter().filter(|a| a.cap == 0).collect();
    if used_up.is_empty() {
        return Ok(None);
    }
    let kinds: Vec<&str> = used_up.iter().map(|a| a.kind.as_str()).collect();
    let waiting: Vec<String> = sqlx::query_scalar(
        r"
        --sql limited kinds with ready jobs
        select k.kind from unnest($2::text[]) as k(kind)
        where exists (select 1 from ready_jobs($1) r where r.kind = k.kind)
        ",
    )
    .bind(queue)
    .bind(&kinds)
    .fetch_all(pool)
    .await
    .map_err(db)?;
    Ok(used_up
        .into_iter()
        .filter(|a| waiting.contains(&a.kind))
        .map(|a| {
            let slot = if a.slots == Some(0) {
                SLOT_RETRY
            } else {
                Duration::ZERO
            };
            a.bucket
                .map_or(Duration::ZERO, |bucket| bucket.next_in())
                .max(slot)
        })
        .min())
}
