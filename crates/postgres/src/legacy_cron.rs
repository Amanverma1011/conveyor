//! One-time repair of schedules saved before migration 0002.
//!
//! Those releases stored the day-of-week field as typed, but the evaluator numbers
//! days from Sunday = 1, so `1-5` ran Sunday to Thursday. Rewriting needs the cron
//! parser, so it runs right after the SQL migrations instead of inside one.

use chrono::{DateTime, Utc};
use conveyor_core::{Result, next_fire_after, normalize_cron_expr, same_fire_times};
use sqlx::PgPool;

use crate::store::{db, db_now};

/// Rewrites every schedule without a `cron_source` to standard numbering. Repeating
/// it is harmless: a rewritten row has a source and is not selected again.
///
/// A row that cannot be parsed is logged and left alone, so one bad schedule cannot
/// stop a deploy.
pub(crate) async fn repair(pool: &PgPool) -> Result<()> {
    let mut tx = pool.begin().await.map_err(db)?;
    let rows: Vec<(String, String)> = sqlx::query_as(
        r"
        --sql lock legacy schedules
        select name, cron from cron_schedules where cron_source is null order by name for update
        ",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    let now = db_now(&mut tx).await?;
    for (name, typed) in rows {
        let (cron, next) = match reread(&typed, now) {
            Ok(reread) => reread,
            Err(error) => {
                tracing::error!(schedule = %name, cron = %typed, %error, "legacy schedule cannot be read; save it again to fix it");
                continue;
            }
        };
        sqlx::query(
            r"
            --sql rewrite legacy schedule
            update cron_schedules
               set cron = $2, cron_source = $3, next_run_at = coalesce($4, next_run_at), updated_at = now()
             where name = $1
            ",
        )
        .bind(&name)
        .bind(&cron)
        .bind(&typed)
        .bind(next)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        if let Some(next) = next {
            tracing::warn!(schedule = %name, cron = %typed, next_run_at = %next, "legacy schedule now follows standard weekday numbering");
        }
    }
    tx.commit().await.map_err(db)
}

/// The expression in the evaluator's numbering, and its next fire time if that
/// changed. A schedule that already ran on the right days keeps its tick, even a due
/// one.
fn reread(typed: &str, now: DateTime<Utc>) -> Result<(String, Option<DateTime<Utc>>)> {
    let cron = normalize_cron_expr(typed)?;
    let next = if same_fire_times(typed, &cron)? {
        None
    } else {
        Some(next_fire_after(&cron, now)?)
    };
    Ok((cron, next))
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::reread;

    #[test]
    fn only_numbered_weekdays_change_meaning() {
        let friday = Utc.with_ymd_and_hms(2026, 12, 25, 10, 0, 0).unwrap();
        let monday = Utc.with_ymd_and_hms(2026, 12, 28, 9, 0, 0).unwrap();
        assert_eq!(
            reread("0 0 9 * * 1-5", friday).unwrap(),
            ("0 0 9 * * 2,3,4,5,6".to_owned(), Some(monday))
        );
        for same in ["0 0 9 * * *", "0 0 9 * * MON-FRI"] {
            assert_eq!(reread(same, friday).unwrap().1, None, "{same}");
        }
        assert!(reread("nonsense", friday).is_err());
    }
}
