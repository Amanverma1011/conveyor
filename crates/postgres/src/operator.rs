//! Overviews across queues and the actions of an operator.

use std::collections::BTreeMap;

use conveyor_core::{
    AttemptTotals, ConnectedWorker, CoreError, CronSchedule, DeadAction, DeadJobs, GroupChange,
    Job, OperatorStore, Result, WorkerSession, limits,
};
use sqlx::{Postgres, QueryBuilder};
use time::OffsetDateTime;

use crate::enqueue::insert_job;
use crate::rows::ScheduleRow;
use crate::schedules;
use crate::store::{PgJobStore, db, notify, secs};

impl OperatorStore for PgJobStore {
    async fn queues(&self) -> Result<Vec<String>> {
        // the recursive part jumps from one queue name to the next in the index, so it
        // reads one entry per queue and not one per job
        sqlx::query_scalar(
            r"
            --sql list queues
            with recursive names (queue) as (
                (select queue from jobs order by queue limit 1)
                union all
                select (select j.queue from jobs j where j.queue > n.queue order by j.queue limit 1)
                from names n where n.queue is not null
            )
            select queue from names where queue is not null
            union select queue from worker_sessions
            union select queue from cron_schedules
            union select queue from pauses
            union select queue from kind_limits
            order by queue
            limit $1
            ",
        )
        .bind(limits::MAX_QUEUES_LISTED)
        .fetch_all(self.pool())
        .await
        .map_err(db)
    }

    async fn totals(&self) -> Result<Vec<(String, AttemptTotals)>> {
        let rows: Vec<(String, String, i64)> = sqlx::query_as(
            r"
            --sql attempt totals
            select queue, outcome, sum(n)::bigint from attempt_totals
            where outcome <> 'purged' group by queue, outcome
            ",
        )
        .fetch_all(self.pool())
        .await
        .map_err(db)?;
        let mut totals: BTreeMap<String, AttemptTotals> = BTreeMap::new();
        for (queue, outcome, n) in rows {
            let of_queue = totals.entry(queue).or_default();
            match outcome.as_str() {
                "succeeded" => of_queue.succeeded = n,
                "failed" => of_queue.failed = n,
                "expired" => of_queue.expired = n,
                _ => of_queue.cancelled = n,
            }
        }
        Ok(totals.into_iter().collect())
    }

    async fn workers(&self, queue: Option<&str>) -> Result<Vec<ConnectedWorker>> {
        let rows: Vec<(String, String, Vec<String>, String, OffsetDateTime)> = sqlx::query_as(
            r"
            --sql connected workers
            select worker_id, queue, kinds, transport, started_at from worker_sessions
            where last_seen_at > now() - make_interval(secs => $1)
              and ($2::text is null or queue = $2)
            order by queue, worker_id
            limit $3
            ",
        )
        .bind(secs(WorkerSession::LIVE_FOR))
        .bind(queue)
        .bind(limits::MAX_WORKERS_LISTED)
        .fetch_all(self.pool())
        .await
        .map_err(db)?;
        let worker = |(worker_id, queue, kinds, transport, connected_at)| ConnectedWorker {
            worker_id,
            queue,
            kinds,
            transport,
            connected_at,
        };
        Ok(rows.into_iter().map(worker).collect())
    }

    async fn count_dead(&self, jobs: &DeadJobs) -> Result<u64> {
        jobs.validate()?;
        let mut query = QueryBuilder::new("--sql count dead\nselect count(*) from (");
        push_dead(&mut query, jobs, DeadJobs::MAX_CHANGED + 1);
        query.push(") dead");
        let count: i64 = query
            .build_query_scalar()
            .fetch_one(self.pool())
            .await
            .map_err(db)?;
        Ok(count.unsigned_abs())
    }

    async fn change_dead(&self, jobs: &DeadJobs, action: DeadAction) -> Result<GroupChange> {
        jobs.validate()?;
        let mut query = QueryBuilder::new("--sql change dead\nupdate jobs set ");
        query.push(match action {
            DeadAction::Retry => {
                "state = 'available', attempt = 0, run_at = now(), finished_at = null, \
                 cancel_requested_at = null, parked = false"
            }
            DeadAction::Cancel => "state = 'cancelled', finished_at = now()",
        });
        query.push(" where state = 'dead' and id = any (array(");
        push_dead(&mut query, jobs, DeadJobs::MAX_CHANGED);
        query.push(" for update))");
        let mut tx = self.pool().begin().await.map_err(db)?;
        let changed = query
            .build()
            .execute(&mut *tx)
            .await
            .map_err(db)?
            .rows_affected();
        if changed > 0 && action == DeadAction::Retry {
            notify(&mut tx, &jobs.queue).await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(GroupChange {
            changed,
            requested: 0,
            more: changed >= u64::from(DeadJobs::MAX_CHANGED),
        })
    }

    async fn enable_schedule(&self, name: &str, enabled: bool) -> Result<CronSchedule> {
        schedules::enable(self.pool(), name, enabled).await
    }

    async fn run_schedule(&self, name: &str) -> Result<Job> {
        let mut tx = self.pool().begin().await.map_err(db)?;
        let schedule: ScheduleRow = schedules::find(&mut *tx, name).await?;
        let (job, _) = insert_job(&mut tx, &schedules::job_of(&schedule))
            .await?
            // only an idempotency key can turn an insert down, and this job has none
            .ok_or(CoreError::NotFound)?;
        notify(&mut tx, &schedule.queue).await?;
        tx.commit().await.map_err(db)?;
        Ok(job)
    }
}

/// Selects the ids, newest first, so that a bounded change handles what the dead list
/// shows on its first pages.
fn push_dead(query: &mut QueryBuilder<Postgres>, jobs: &DeadJobs, limit: u32) {
    query
        .push("select id from jobs where state = 'dead' and queue = ")
        .push_bind(jobs.queue.clone());
    if let Some(kind) = &jobs.kind {
        query.push(" and kind = ").push_bind(kind.clone());
    }
    if let Some(group) = &jobs.group_key {
        query.push(" and group_key = ").push_bind(group.clone());
    }
    if let Some(ids) = &jobs.ids {
        query
            .push(" and id = any (")
            .push_bind(ids.clone())
            .push(")");
    }
    query
        .push(" order by created_at desc, id desc limit ")
        .push_bind(i64::from(limit));
}
