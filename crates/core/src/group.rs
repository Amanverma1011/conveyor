//! Groups: jobs of one queue that belong together, such as a tenant or a campaign.

use serde::{Deserialize, Serialize};

use crate::error::{CoreError, Result};
use conveyor_protocol::limits;

/// A group key is free text, but short and printable: it appears in URLs and logs.
pub fn validate_group_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > limits::MAX_GROUP_KEY_LEN {
        return Err(CoreError::validation(format!(
            "group_key must be 1..={} bytes",
            limits::MAX_GROUP_KEY_LEN
        )));
    }
    if key.chars().any(char::is_control) {
        return Err(CoreError::validation(
            "group_key must not contain control characters",
        ));
    }
    Ok(())
}

/// Jobs of one group by state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupStats {
    pub queue: String,
    pub group_key: String,
    /// Waiting to run, now or later.
    pub available: i64,
    pub running: i64,
    pub succeeded: i64,
    pub dead: i64,
    pub cancelled: i64,
}

/// What one call to change a whole group did. A call handles a bounded number of jobs,
/// so a huge group cannot hold locks for long.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupChange {
    /// Jobs changed at once.
    pub changed: u64,
    /// Running jobs whose worker will stop them at its next heartbeat.
    pub requested: u64,
    /// There may be more: call again.
    pub more: bool,
}

#[cfg(test)]
mod tests {
    use super::validate_group_key;

    #[test]
    fn group_keys_are_short_and_printable() {
        assert!(validate_group_key("tenant 42/é").is_ok());
        for bad in ["", "a\0b", "a\nb", &"x".repeat(129)] {
            assert!(validate_group_key(bad).is_err(), "{bad:?}");
        }
    }
}
