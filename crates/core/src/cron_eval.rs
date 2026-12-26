//! Evaluates normalized 6-field cron expressions (`sec min hour dom month dow`) on
//! wall-clock times. Pure date arithmetic: no clock and no timezone.
//!
//! Each field becomes a bit set, so matching is a mask test and finding the next
//! value is a scan over at most 60 bits.

use std::ops::RangeInclusive;
use std::str::FromStr;

use time::{Date, Duration, PrimitiveDateTime, Time};

use crate::error::{CoreError, Result};

const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const DAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/// Days searched before an expression counts as never firing. The rarest valid one,
/// 29 February on a given weekday, recurs within 40 years.
const MAX_DAYS: u32 = 41 * 366;

/// A parsed expression. Two expressions are equal when they fire at the same times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CronExpr {
    seconds: BitSet,
    minutes: BitSet,
    hours: BitSet,
    days: BitSet,
    months: BitSet,
    /// Numbered from Sunday = 1, the form `cron_dow` writes.
    weekdays: BitSet,
}

impl FromStr for CronExpr {
    type Err = CoreError;

    fn from_str(expr: &str) -> Result<Self> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        let [seconds, minutes, hours, days, months, weekdays] = fields[..] else {
            return Err(CoreError::validation(format!(
                "a normalized cron expression has 6 fields, got {}",
                fields.len()
            )));
        };
        Ok(Self {
            seconds: parse_field("second", seconds, 0..=59, &[])?,
            minutes: parse_field("minute", minutes, 0..=59, &[])?,
            hours: parse_field("hour", hours, 0..=23, &[])?,
            days: parse_field("day-of-month", days, 1..=31, &[])?,
            months: parse_field("month", months, 1..=12, &MONTHS)?,
            weekdays: parse_field("day-of-week", weekdays, 1..=7, &DAYS)?,
        })
    }
}

impl CronExpr {
    /// The first matching wall-clock time strictly after `after`, or `None` if the
    /// expression never fires (30 February).
    pub(crate) fn next_after(&self, after: PrimitiveDateTime) -> Option<PrimitiveDateTime> {
        let whole_second = after.replace_nanosecond(0).ok()?;
        let earliest = whole_second.checked_add(Duration::SECOND)?;
        let mut date = earliest.date();
        let mut from = earliest.time();
        for _ in 0..MAX_DAYS {
            if self.matches_date(date)
                && let Some(time) = self.first_time_from(from)
            {
                return Some(PrimitiveDateTime::new(date, time));
            }
            date = date.next_day()?;
            from = Time::MIDNIGHT;
        }
        None
    }

    /// Day of month and day of week must both match, not either one as in Vixie cron.
    fn matches_date(&self, date: Date) -> bool {
        self.months.contains(u8::from(date.month()))
            && self.days.contains(date.day())
            && self.weekdays.contains(date.weekday().number_from_sunday())
    }

    fn first_time_from(&self, from: Time) -> Option<Time> {
        let (hour, minute, second) = from.as_hms();
        let at = |h, m, s| Time::from_hms(h, m, s).ok();
        if self.hours.contains(hour) {
            if self.minutes.contains(minute)
                && let Some(s) = self.seconds.next_from(second)
            {
                return at(hour, minute, s);
            }
            if let Some(m) = self.minutes.next_from(minute + 1) {
                return at(hour, m, self.seconds.next_from(0)?);
            }
        }
        let next_hour = self.hours.next_from(hour + 1)?;
        at(
            next_hour,
            self.minutes.next_from(0)?,
            self.seconds.next_from(0)?,
        )
    }
}

/// A set of small numbers (0..=59).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct BitSet(u64);

impl BitSet {
    fn insert(&mut self, value: u8) {
        self.0 |= 1 << value;
    }

    fn contains(self, value: u8) -> bool {
        self.0 & (1 << value) != 0
    }

    /// Smallest member `>= from`.
    fn next_from(self, from: u8) -> Option<u8> {
        (from..=59).find(|&value| self.contains(value))
    }
}

/// Parses `*`, `?`, numbers, names, lists, ranges and steps. `5/15` means "from 5 to
/// the maximum every 15".
fn parse_field(
    name: &str,
    field: &str,
    bounds: RangeInclusive<u8>,
    names: &[&str],
) -> Result<BitSet> {
    let invalid =
        |reason: &str| CoreError::validation(format!("invalid {name} field `{field}`: {reason}"));
    let value = |token: &str| -> Result<u8> {
        let number = match token.parse::<u8>() {
            Ok(number) => Some(number),
            Err(_) => named(token, names, *bounds.start()),
        };
        number.filter(|n| bounds.contains(n)).ok_or_else(|| {
            invalid(&format!(
                "`{token}` is not in {}..={}",
                bounds.start(),
                bounds.end()
            ))
        })
    };
    let mut set = BitSet::default();
    for part in field.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((range, step)) => match step.parse::<u8>() {
                Ok(step) if step > 0 => (range, Some(step)),
                _ => return Err(invalid("a step must be a positive number")),
            },
            None => (part, None),
        };
        let (start, end) = if range == "*" || range == "?" {
            (*bounds.start(), *bounds.end())
        } else if let Some((start, end)) = range.split_once('-') {
            (value(start)?, value(end)?)
        } else {
            let start = value(range)?;
            (start, if step.is_some() { *bounds.end() } else { start })
        };
        if start > end {
            return Err(invalid("a range must go from low to high"));
        }
        for member in (start..=end).step_by(usize::from(step.unwrap_or(1))) {
            set.insert(member);
        }
    }
    Ok(set)
}

/// `jan`, `January`, `MON`: a name is recognized by its first three letters and must
/// be that prefix or the full word.
fn named(token: &str, names: &[&str], first: u8) -> Option<u8> {
    const FULL: [&str; 19] = [
        "january",
        "february",
        "march",
        "april",
        "may",
        "june",
        "july",
        "august",
        "september",
        "october",
        "november",
        "december",
        "sunday",
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
    ];
    let token = token.to_ascii_lowercase();
    let index = names.iter().position(|short| {
        token == *short || (token.starts_with(short) && FULL.contains(&token.as_str()))
    })?;
    Some(first + u8::try_from(index).ok()?)
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    fn next(expr: &str, after: PrimitiveDateTime) -> Option<PrimitiveDateTime> {
        expr.parse::<CronExpr>().unwrap().next_after(after)
    }

    #[test]
    fn finds_the_next_time_within_and_across_days() {
        let at = datetime!(2026-12-31 23:59:30.5);
        assert_eq!(
            next("45 59 23 * * *", at),
            Some(datetime!(2026-12-31 23:59:45))
        );
        assert_eq!(next("0 0 0 * * *", at), Some(datetime!(2027-01-01 0:00)));
        assert_eq!(
            next("0 30 8-10 * * *", at),
            Some(datetime!(2027-01-01 8:30))
        );
        assert_eq!(
            next("0 0,30 9 * * *", datetime!(2026-03-01 9:00)),
            Some(datetime!(2026-03-01 9:30))
        );
    }

    #[test]
    fn handles_months_leap_days_and_impossible_dates() {
        let at = datetime!(2026-12-25 10:00);
        assert_eq!(
            next("0 0 0 1 MAR,Jul *", at),
            Some(datetime!(2027-03-01 0:00))
        );
        assert_eq!(next("0 0 0 29 2 *", at), Some(datetime!(2028-02-29 0:00)));
        assert_eq!(
            next("0 0 0 31 * *", datetime!(2027-01-31 0:00)),
            Some(datetime!(2027-03-31 0:00))
        );
        assert_eq!(next("0 0 0 30 2 *", at), None);
        // 2100 is not a leap year, so this crosses the longest gap
        assert_eq!(
            next("0 0 0 29 2 1", datetime!(2088-02-29 0:00)),
            Some(datetime!(2128-02-29 0:00))
        );
    }

    #[test]
    fn day_of_month_and_day_of_week_must_both_match() {
        // the next Friday the 13th after Christmas 2026; Friday = 6 in this numbering
        assert_eq!(
            next("0 0 0 13 * 6", datetime!(2026-12-25 0:00)),
            Some(datetime!(2027-08-13 0:00))
        );
    }

    #[test]
    fn steps_ranges_and_names() {
        let equal = |a: &str, b: &str| {
            assert_eq!(
                a.parse::<CronExpr>().unwrap(),
                b.parse::<CronExpr>().unwrap(),
                "{a} / {b}"
            );
        };
        equal("0 */15 * * * *", "0 0,15,30,45 * * * *");
        equal("0 5/20 * * * *", "0 5,25,45 * * * *");
        equal("0 0 0 1-10/3 * *", "0 0 0 1,4,7,10 * *");
        equal("0 0 0 * jan-March mon-FRIDAY", "0 0 0 * 1-3 2-6");
        equal("0 0 0 ? * ?", "0 0 0 * * *");
    }

    #[test]
    fn rejects_malformed_fields() {
        for bad in [
            "60 * * * * *",
            "* 60 * * * *",
            "* * 24 * * *",
            "* * * 0 * *",
            "* * * 32 * *",
            "* * * * 13 *",
            "* * * * * 0",
            "* * * * * 8",
            "*/0 * * * * *",
            "5-1 * * * * *",
            "a * * * * *",
            "1, * * * * *",
            "* * * * janx *",
            "* * * * *",
            "-1 * * * * *",
        ] {
            assert!(
                bad.parse::<CronExpr>().is_err(),
                "{bad:?} should be rejected"
            );
        }
    }
}
