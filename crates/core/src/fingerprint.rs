//! Identity of an enqueue request, to tell a retry from a reused idempotency key.

use std::fmt::Write;

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::new_job::NewJob;

/// SHA-256 over everything the client chose except the queue and the key, which
/// already identify the row. `run_at` and `delay` are hashed as requested, not as
/// resolved: the same `delay` sent twice is the same request.
pub(crate) fn of(job: &NewJob) -> String {
    let mut text = String::new();
    canonical(&job.payload, &mut text);
    let run_at = job.run_at.map(time::OffsetDateTime::unix_timestamp_nanos);
    let delay = job.delay.map(|d| d.as_nanos());
    let mut request = format!(
        "{:?}|{}|{}|{}|{run_at:?}|{delay:?}|{text}",
        job.kind, job.priority, job.max_attempts, job.timeout_secs
    );
    // added only when set, so keys stored before groups existed still match
    if let Some(group) = &job.group_key {
        let _ = write!(request, "|{group:?}");
    }
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(request) {
        // writing to a String cannot fail
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// JSON with sorted keys, so clients that order keys differently match.
fn canonical(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_unstable();
            out.push('{');
            for key in keys {
                let _ = write!(out, "{key:?}:");
                canonical(&map[key], out);
                out.push(',');
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for item in items {
                canonical(item, out);
                out.push(',');
            }
            out.push(']');
        }
        scalar => {
            let _ = write!(out, "{scalar}");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;

    fn job() -> NewJob {
        NewJob::new("q", "k", json!({"a": 1, "b": [1, {"c": "x"}]}))
    }

    #[test]
    fn key_order_does_not_matter() {
        let reordered: Value = serde_json::from_str(r#"{"b":[1,{"c":"x"}],"a":1}"#).unwrap();
        assert_eq!(of(&job()), of(&NewJob::new("q", "k", reordered)));
    }

    #[test]
    fn every_chosen_field_matters() {
        let base = of(&job());
        for other in [
            NewJob::new("q", "k2", job().payload),
            NewJob::new("q", "k", json!({"a": 2})),
            job().priority(1),
            job().max_attempts(2),
            job().timeout_secs(9),
            job().delay(Duration::from_secs(1)),
            job().group_key("g"),
            job().run_at(time::OffsetDateTime::UNIX_EPOCH),
        ] {
            assert_ne!(of(&other), base, "{other:?}");
        }
    }

    #[test]
    fn strings_cannot_imitate_structure() {
        let a = NewJob::new("q", "k", json!({"a": "1,\"b\":2"}));
        let b = NewJob::new("q", "k", json!({"a": "1", "b": 2}));
        assert_ne!(of(&a), of(&b));
    }
}
