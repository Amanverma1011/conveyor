//! Position in the job listing.

use std::fmt;
use std::str::FromStr;

use time::OffsetDateTime;
use uuid::Uuid;

use crate::error::{CoreError, Result};
use crate::job::Job;

/// Points just past one job in the newest-first listing. It holds the sort key
/// itself, so it stays valid after that job is purged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    pub created_at: OffsetDateTime,
    pub id: Uuid,
}

impl From<&Job> for Cursor {
    fn from(job: &Job) -> Self {
        Self {
            created_at: job.created_at,
            id: job.id,
        }
    }
}

/// `<microseconds since 1970>-<id>`; Postgres timestamps have microsecond precision.
impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let micros = self.created_at.unix_timestamp_nanos() / 1_000;
        write!(f, "{micros}-{}", self.id.simple())
    }
}

impl FromStr for Cursor {
    type Err = CoreError;

    fn from_str(text: &str) -> Result<Self> {
        let parsed = text.split_once('-').and_then(|(micros, id)| {
            let nanos = micros.parse::<i64>().ok().map(|m| i128::from(m) * 1_000)?;
            Some(Self {
                created_at: OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()?,
                id: id.parse().ok()?,
            })
        });
        parsed.ok_or_else(|| {
            CoreError::validation("`before` is not a cursor; pass `next_before` from the last page")
        })
    }
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    #[test]
    fn round_trips_and_rejects_anything_else() {
        let cursor = Cursor {
            created_at: datetime!(2026-12-26 10:11:12.345678 UTC),
            id: Uuid::from_u128(7),
        };
        assert_eq!(cursor.to_string().parse::<Cursor>().unwrap(), cursor);
        let bare_id = Uuid::from_u128(7).to_string();
        for bad in ["", "abc", "12", bare_id.as_str(), "99999999999999999999-7"] {
            assert!(bad.parse::<Cursor>().is_err(), "{bad:?}");
        }
    }
}
