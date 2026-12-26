//! Bounds the `kind` metric label for socket workers.

use std::collections::HashSet;
use std::sync::{LazyLock, Mutex, PoisonError};

/// Most kinds that get their own time series on one replica.
const MAX_KINDS: usize = 200;

static SEEN: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

/// In-process workers register their kinds in code. Socket workers name theirs when
/// they connect, so a client could invent new ones forever; past the cap a new kind
/// counts as `unknown`.
pub(crate) fn kind(kind: &str) -> String {
    let mut seen = SEEN.lock().unwrap_or_else(PoisonError::into_inner);
    bounded(&mut seen, kind).to_owned()
}

fn bounded<'a>(seen: &mut HashSet<String>, kind: &'a str) -> &'a str {
    if seen.contains(kind) {
        return kind;
    }
    if seen.len() >= MAX_KINDS {
        return "unknown";
    }
    seen.insert(kind.to_owned());
    kind
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_past_the_cap_share_one_label() {
        let mut seen = HashSet::new();
        for n in 0..MAX_KINDS {
            assert_ne!(bounded(&mut seen, &format!("kind.{n}")), "unknown");
        }
        assert_eq!(bounded(&mut seen, "one.more"), "unknown");
        assert_eq!(bounded(&mut seen, "kind.0"), "kind.0");
    }
}
