//! Numbers and times for people.

use time::OffsetDateTime;
use time::macros::format_description;

/// `1234567` as `1,234,567`.
pub(super) fn count(n: i64) -> String {
    let digits = n.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if n < 0 {
        out.push('-');
    }
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// A length of time in its largest sensible unit: `850 ms`, `42 s`, `5 min`, `3.2 h`.
pub(super) fn duration(secs: f64) -> String {
    let secs = secs.max(0.0);
    if secs < 1.0 {
        format!("{:.0} ms", secs * 1000.0)
    } else if secs < 120.0 {
        format!("{secs:.0} s")
    } else if secs < 7_200.0 {
        format!("{:.0} min", secs / 60.0)
    } else if secs < 172_800.0 {
        format!("{:.1} h", secs / 3_600.0)
    } else {
        format!("{:.1} days", secs / 86_400.0)
    }
}

/// A rate with as many digits as it needs.
pub(super) fn rate(per: f64) -> String {
    if per == 0.0 || per >= 100.0 {
        format!("{per:.0}")
    } else if per >= 1.0 {
        format!("{per:.1}")
    } else {
        format!("{per:.2}")
    }
}

/// In UTC, to the second. The pages say so.
pub(super) fn time(at: OffsetDateTime) -> String {
    let format = format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");
    at.to_offset(time::UtcOffset::UTC)
        .format(format)
        // formatting a valid time with a constant description cannot fail
        .unwrap_or_else(|_| at.to_string())
}

/// The first `max` characters.
pub(super) fn shorten(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_and_times_are_readable() {
        assert_eq!(count(0), "0");
        assert_eq!(count(999), "999");
        assert_eq!(count(1_234_567), "1,234,567");
        assert_eq!(count(-1_000), "-1,000");
        assert_eq!(duration(0.85), "850 ms");
        assert_eq!(duration(42.4), "42 s");
        assert_eq!(duration(300.0), "5 min");
        assert_eq!(duration(11_520.0), "3.2 h");
        assert_eq!(rate(0.0), "0");
        assert_eq!(rate(0.25), "0.25");
        assert_eq!(rate(1_234.5), "1234");
        assert_eq!(shorten("héllo", 2), "hé…");
        assert_eq!(shorten("hé", 2), "hé");
        assert_eq!(time(OffsetDateTime::UNIX_EPOCH), "1970-01-01 00:00:00");
    }
}
