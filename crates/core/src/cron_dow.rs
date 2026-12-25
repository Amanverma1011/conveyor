//! Translation of the standard cron day-of-week field into the numbering of the
//! `cron` crate.
//!
//! Standard cron numbers days 0..=6 with Sunday = 0 (7 is also accepted as Sunday).
//! The `cron` crate numbers them 1..=7 with Sunday = 1. Passing a standard field
//! through unchanged shifts every weekday by one, so `1-5` (Monday to Friday) would
//! run Sunday to Thursday.

use std::collections::BTreeSet;

use crate::error::{CoreError, Result};

const SUNDAY: u8 = 0;
const SATURDAY: u8 = 6;

/// Turns a standard day-of-week field (`*`, numbers 0-7, names, lists, ranges and
/// steps) into an explicit list in the `cron` crate's numbering.
pub(crate) fn translate_day_of_week(field: &str) -> Result<String> {
    if field == "*" || field == "?" {
        return Ok("*".to_owned());
    }
    let mut days = BTreeSet::new();
    for part in field.split(',') {
        days.extend(expand_part(part, field)?);
    }
    if days.len() == 7 {
        return Ok("*".to_owned());
    }
    let crate_days: Vec<String> = days.iter().map(|day| (day + 1).to_string()).collect();
    Ok(crate_days.join(","))
}

/// Expands one list element (`3`, `mon-fri`, `*/2`, `1-5/2`, `2/3`) into days 0..=6.
fn expand_part(part: &str, field: &str) -> Result<Vec<u8>> {
    let (range, step) = match part.split_once('/') {
        Some((range, step)) => (range, Some(parse_step(step, field)?)),
        None => (part, None),
    };
    let (start, end) = if range == "*" {
        (SUNDAY, SATURDAY)
    } else if let Some((start, end)) = range.split_once('-') {
        (parse_day(start, field)?, parse_day(end, field)?)
    } else {
        let day = parse_day(range, field)?;
        // `2/3` means "from Tuesday every third day", like `2-6/3`.
        if step.is_some() {
            (day, SATURDAY)
        } else {
            (day, day)
        }
    };
    if start > end {
        return Err(invalid(field, "a range must go from low to high"));
    }
    let step = step.unwrap_or(1);
    // 7 is Sunday, so `5-7` is Friday, Saturday, Sunday.
    Ok((start..=end)
        .step_by(usize::from(step))
        .map(|day| day % 7)
        .collect())
}

fn parse_step(step: &str, field: &str) -> Result<u8> {
    match step.parse::<u8>() {
        Ok(step) if (1..=7).contains(&step) => Ok(step),
        _ => Err(invalid(field, "a step must be 1..=7")),
    }
}

/// Parses `0`..=`7` or a day name (`sun`, `monday`, any case).
fn parse_day(token: &str, field: &str) -> Result<u8> {
    if let Ok(day) = token.parse::<u8>() {
        return if day <= 7 {
            Ok(day)
        } else {
            Err(invalid(field, "days are 0..=7, where 0 and 7 are Sunday"))
        };
    }
    let day = match token.to_ascii_lowercase().as_str() {
        "sun" | "sunday" => 0,
        "mon" | "monday" => 1,
        "tue" | "tues" | "tuesday" => 2,
        "wed" | "wednesday" => 3,
        "thu" | "thurs" | "thursday" => 4,
        "fri" | "friday" => 5,
        "sat" | "saturday" => 6,
        _ => return Err(invalid(field, &format!("unknown day `{token}`"))),
    };
    Ok(day)
}

fn invalid(field: &str, reason: &str) -> CoreError {
    CoreError::validation(format!("invalid day-of-week field `{field}`: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::translate_day_of_week as dow;

    #[test]
    fn sunday_is_zero_and_seven() {
        assert_eq!(dow("0").unwrap(), "1");
        assert_eq!(dow("7").unwrap(), "1");
        assert_eq!(dow("sun").unwrap(), "1");
    }

    #[test]
    fn weekdays_map_to_monday_through_friday() {
        assert_eq!(dow("1-5").unwrap(), "2,3,4,5,6");
        assert_eq!(dow("MON-FRI").unwrap(), "2,3,4,5,6");
        assert_eq!(dow("mon,wed,fri").unwrap(), "2,4,6");
    }

    #[test]
    fn ranges_through_seven_wrap_to_sunday() {
        assert_eq!(dow("5-7").unwrap(), "1,6,7");
        assert_eq!(dow("0-6").unwrap(), "*");
        assert_eq!(dow("*").unwrap(), "*");
    }

    #[test]
    fn steps_follow_standard_cron() {
        assert_eq!(dow("*/2").unwrap(), "1,3,5,7");
        assert_eq!(dow("1-5/2").unwrap(), "2,4,6");
        assert_eq!(dow("2/3").unwrap(), "3,6");
    }

    #[test]
    fn rejects_out_of_range_and_unknown_values() {
        for bad in ["8", "5-1", "*/0", "funday", "1#2", "L", ""] {
            assert!(dow(bad).is_err(), "{bad:?} should be rejected");
        }
    }
}
