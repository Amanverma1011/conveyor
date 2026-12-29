//! How a receiver knows that a request came from conveyor and is not a replay.

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

/// Seconds since 1970 when the request was signed.
pub const TIMESTAMP_HEADER: &str = "conveyor-timestamp";
/// `v1=` and the hex HMAC-SHA256 of `{timestamp}.{body}`.
pub const SIGNATURE_HEADER: &str = "conveyor-signature";

/// The value of [`SIGNATURE_HEADER`]. The timestamp is signed with the body, so an old
/// request cannot be sent again with a new time.
pub fn sign(
    secret: &str,
    timestamp: i64,
    body: &[u8],
) -> Result<String, hmac::digest::InvalidLength> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())?;
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    let hex: Vec<String> = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(format!("v1={}", hex.concat()))
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::sign;

    /// One signed request, made with openssl. The TypeScript SDK is held to the same one.
    #[derive(Deserialize)]
    struct Signed {
        secret: String,
        timestamp: i64,
        body: String,
        signature: String,
    }

    #[test]
    fn the_signature_covers_the_time_the_body_and_the_secret() {
        let known: Signed =
            serde_json::from_str(include_str!("../testdata/signature.json")).unwrap();
        let signature =
            |secret: &str, timestamp, body: &str| sign(secret, timestamp, body.as_bytes()).unwrap();
        let Signed {
            secret,
            timestamp,
            body,
            signature: expected,
        } = known;
        assert_eq!(signature(&secret, timestamp, &body), expected);
        assert_ne!(signature(&secret, timestamp + 1, &body), expected);
        assert_ne!(signature(&secret, timestamp, &format!("{body} ")), expected);
        assert_ne!(signature(&format!("{secret}2"), timestamp, &body), expected);
    }
}
