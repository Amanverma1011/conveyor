//! Turns wall-clock fire times into instants in an IANA timezone.
//!
//! Daylight saving makes some wall-clock times happen twice and skips others, so the
//! rule depends on what the schedule means:
//!
//! * If it runs every hour (`*/15 * * * *`), what matters is the interval. It follows
//!   elapsed time: no gap when clocks go back and no extra run when they go forward.
//! * Otherwise (`30 2 * * *`) it means a time of day. It fires once per matching day:
//!   at the first of two occurrences, and at the shifted time (02:30 becomes 03:30)
//!   when the time does not exist.

use jiff::civil::DateTime as Civil;
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};
use time::{OffsetDateTime, PrimitiveDateTime, UtcOffset};

use crate::cron_eval::CronExpr;
use crate::error::{CoreError, Result};

/// Looks the name up in the bundled timezone database, never the host's, so every
/// replica agrees.
pub(crate) fn find(name: &str) -> Result<TimeZone> {
    TimeZone::get(name).map_err(|_| {
        CoreError::validation(format!(
            "unknown timezone `{name}`; use an IANA name such as Asia/Kolkata"
        ))
    })
}

/// First fire time strictly after `after`, or `None` if there is none.
pub(crate) fn next_after(
    expr: &CronExpr,
    zone: &TimeZone,
    after: OffsetDateTime,
) -> Option<OffsetDateTime> {
    let after = Timestamp::from_nanosecond(after.unix_timestamp_nanos()).ok()?;
    let next = if expr.runs_every_hour() {
        next_by_interval(expr, zone, after)
    } else {
        next_by_time_of_day(expr, zone, after)
    }?;
    OffsetDateTime::from_unix_timestamp_nanos(next.as_nanosecond())
        .ok()
        .map(|at| at.to_offset(UtcOffset::UTC))
}

fn next_by_time_of_day(expr: &CronExpr, zone: &TimeZone, after: Timestamp) -> Option<Timestamp> {
    let mut wall = zone.to_datetime(after);
    // at most a few rounds: only a repeated or skipped hour can map to an instant
    // that is not after `after`
    for _ in 0..10_000 {
        wall = next_wall(expr, wall)?;
        let at = zone.to_ambiguous_timestamp(wall).compatible().ok()?;
        if at > after {
            return Some(at);
        }
    }
    None
}

fn next_by_interval(expr: &CronExpr, zone: &TimeZone, after: Timestamp) -> Option<Timestamp> {
    // walk one constant-offset stretch at a time
    let mut from = after;
    loop {
        let offset = zone.to_offset(from);
        let found = next_wall(expr, offset.to_datetime(from))
            .and_then(|wall| offset.to_timestamp(wall).ok());
        let Some(change) = zone.following(from).next().map(|t| t.timestamp()) else {
            return found;
        };
        match found {
            Some(at) if at < change => return Some(at),
            None => return None,
            // the next match lies past the change; resume just before it so a match
            // exactly at the change counts
            Some(_) => {}
        }
        let new_offset = zone.to_offset(change);
        let before = new_offset
            .to_datetime(change)
            .checked_sub(1.nanosecond())
            .ok()?;
        let resumed =
            next_wall(expr, before).and_then(|wall| new_offset.to_timestamp(wall).ok())?;
        match zone.following(change).next().map(|t| t.timestamp()) {
            Some(later) if resumed >= later => from = change,
            _ => return Some(resumed),
        }
    }
}

fn next_wall(expr: &CronExpr, after: Civil) -> Option<Civil> {
    let next = expr.next_after(to_time(after)?)?;
    let (hour, minute, second) = next.as_hms();
    Civil::new(
        i16::try_from(next.year()).ok()?,
        i8::try_from(u8::from(next.month())).ok()?,
        i8::try_from(next.day()).ok()?,
        i8::try_from(hour).ok()?,
        i8::try_from(minute).ok()?,
        i8::try_from(second).ok()?,
        0,
    )
    .ok()
}

fn to_time(at: Civil) -> Option<PrimitiveDateTime> {
    let month = time::Month::try_from(u8::try_from(at.month()).ok()?).ok()?;
    let date = time::Date::from_calendar_date(at.year().into(), month, at.day().unsigned_abs());
    let time = time::Time::from_hms_nano(
        at.hour().unsigned_abs(),
        at.minute().unsigned_abs(),
        at.second().unsigned_abs(),
        at.subsec_nanosecond().unsigned_abs(),
    );
    Some(PrimitiveDateTime::new(date.ok()?, time.ok()?))
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    fn fires(expr: &str, zone: &str, mut at: OffsetDateTime, count: usize) -> Vec<OffsetDateTime> {
        let expr: CronExpr = expr.parse().unwrap();
        let zone = find(zone).unwrap();
        (0..count)
            .map(|_| {
                at = next_after(&expr, &zone, at).unwrap();
                at
            })
            .collect()
    }

    #[test]
    fn a_fixed_offset_zone_shifts_the_time() {
        assert_eq!(
            fires(
                "0 0 9 * * *",
                "Asia/Kolkata",
                datetime!(2026-12-26 0:00 UTC),
                2
            ),
            [
                datetime!(2026-12-26 3:30 UTC),
                datetime!(2026-12-27 3:30 UTC)
            ]
        );
    }

    // New York: clocks go forward on 2027-03-14 at 02:00 (07:00 UTC) and back on
    // 2027-11-07 at 02:00 (06:00 UTC).

    #[test]
    fn a_skipped_time_of_day_fires_once_at_the_shifted_time() {
        assert_eq!(
            fires(
                "0 30 2 * * *",
                "America/New_York",
                datetime!(2027-03-13 12:00 UTC),
                2
            ),
            [
                datetime!(2027-03-14 7:30 UTC), // 03:30 EDT
                datetime!(2027-03-15 6:30 UTC), // 02:30 EDT
            ]
        );
    }

    #[test]
    fn a_repeated_time_of_day_fires_once_at_the_first() {
        assert_eq!(
            fires(
                "0 30 1 * * *",
                "America/New_York",
                datetime!(2027-11-06 12:00 UTC),
                2
            ),
            [
                datetime!(2027-11-07 5:30 UTC), // 01:30 EDT, not again at 01:30 EST
                datetime!(2027-11-08 6:30 UTC), // 01:30 EST
            ]
        );
    }

    #[test]
    fn an_interval_keeps_its_pace_through_both_changes() {
        for start in [
            datetime!(2027-03-14 5:00 UTC),
            datetime!(2027-11-07 4:00 UTC),
        ] {
            let got = fires("0 */15 * * * *", "America/New_York", start, 16);
            for (n, at) in got.iter().enumerate() {
                let expected =
                    start + time::Duration::minutes(15) * (i32::try_from(n).unwrap() + 1);
                assert_eq!(*at, expected);
            }
        }
    }

    #[test]
    fn unknown_zones_are_refused() {
        assert!(find("Asia/Kolkatta").is_err());
        assert!(find("").is_err());
        assert!(find("UTC").is_ok());
    }
}
