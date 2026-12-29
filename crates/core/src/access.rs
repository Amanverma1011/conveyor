//! API keys: who may call the API, for which queues, and how often.

use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::error::{CoreError, Result};
use crate::new_job::validate_queue_name;
use conveyor_protocol::limits;

/// What a key may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Enqueue jobs and read single jobs.
    Producer,
    /// Connect a worker.
    Worker,
    /// Everything, the dashboard included.
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Producer => "producer",
            Role::Worker => "worker",
            Role::Admin => "admin",
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Role {
    type Err = CoreError;

    fn from_str(role: &str) -> Result<Self> {
        match role {
            "producer" => Ok(Role::Producer),
            "worker" => Ok(Role::Worker),
            "admin" => Ok(Role::Admin),
            other => Err(CoreError::validation(format!(
                "`{other}` is not a role: use producer, worker or admin"
            ))),
        }
    }
}

/// A stored key. The secret is not part of it: only its hash is kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKey {
    pub id: Uuid,
    pub name: String,
    pub role: Role,
    /// Queues the key may use. Empty means every queue.
    pub queues: Vec<String>,
    /// Requests per second. `None` uses the server's default.
    pub rate_per_sec: Option<i32>,
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    /// Accurate to about a minute.
    #[serde(with = "time::serde::rfc3339::option")]
    pub last_used_at: Option<OffsetDateTime>,
    #[serde(with = "time::serde::rfc3339::option")]
    pub revoked_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewApiKey {
    pub name: String,
    pub role: Role,
    pub queues: Vec<String>,
    pub rate_per_sec: Option<i32>,
}

impl NewApiKey {
    pub fn validate(&self) -> Result<()> {
        if self.name.is_empty()
            || self.name.len() > limits::MAX_KEY_NAME_LEN
            || self.name.chars().any(char::is_control)
        {
            return Err(CoreError::validation(format!(
                "key name must be 1..={} bytes without control characters",
                limits::MAX_KEY_NAME_LEN
            )));
        }
        if self.queues.len() > limits::MAX_KEY_QUEUES {
            return Err(CoreError::validation(format!(
                "a key can be limited to at most {} queues",
                limits::MAX_KEY_QUEUES
            )));
        }
        for queue in &self.queues {
            validate_queue_name(queue)?;
        }
        if self
            .rate_per_sec
            .is_some_and(|rate| !limits::KEY_RATE_RANGE.contains(&rate))
        {
            return Err(CoreError::validation(format!(
                "rate_per_sec must be {}..={}",
                limits::KEY_RATE_RANGE.start(),
                limits::KEY_RATE_RANGE.end()
            )));
        }
        Ok(())
    }
}

/// The secret a client sends. It is shown once, when the key is created.
#[derive(Clone, PartialEq, Eq)]
pub struct KeySecret(String);

/// Marks a conveyor key, so secret scanners and people can recognise one.
const PREFIX: &str = "cvk_";

impl KeySecret {
    /// `random` must come from the operating system's random source.
    pub fn from_random(random: [u8; 32]) -> Self {
        Self(format!("{PREFIX}{}", hex(&random)))
    }

    /// `None` if `text` cannot be a key, which saves the store a lookup.
    pub fn parse(text: &str) -> Option<Self> {
        let digits = text.strip_prefix(PREFIX)?;
        let valid = digits.len() == 64 && digits.bytes().all(|b| b.is_ascii_hexdigit());
        valid.then(|| Self(text.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// What the store keeps. The secret has 256 random bits, so one fast hash is
    /// enough: a slow one only helps secrets that can be guessed.
    pub fn hash(&self) -> KeyHash {
        KeyHash::of(&self.0)
    }
}

// a secret must not end up in a log through `{:?}`
impl fmt::Debug for KeySecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KeySecret(..)")
    }
}

/// SHA-256 of a [`KeySecret`], in hex.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KeyHash(String);

impl KeyHash {
    /// Of any secret text, such as the root token.
    pub fn of(secret: &str) -> Self {
        Self(hex(&Sha256::digest(secret.as_bytes())))
    }

    /// Reads back what [`KeyHash::as_str`] gave.
    pub fn from_stored(hash: String) -> Self {
        Self(hash)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| [DIGITS[usize::from(b >> 4)], DIGITS[usize::from(b & 15)]])
        .map(char::from)
        .collect()
}

/// What a dashboard login was made with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Login {
    Key(Uuid),
    /// Hash of the root token at that time.
    Root(KeyHash),
}

/// A valid dashboard login.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Session {
    Key(ApiKey),
    /// The caller checks that the root token is still the same.
    Root(KeyHash),
}

/// Stores API keys and dashboard logins. Separate from [`crate::JobStore`] because workers that share the
/// database never need it.
pub trait KeyStore: Send + Sync + 'static {
    fn create_key(
        &self,
        key: NewApiKey,
        hash: &KeyHash,
    ) -> impl Future<Output = Result<ApiKey>> + Send;

    /// Every key, revoked ones included, newest first.
    fn list_keys(&self) -> impl Future<Output = Result<Vec<ApiKey>>> + Send;

    /// Revokes a key for good. Revoking it again changes nothing.
    fn revoke_key(&self, id: Uuid) -> impl Future<Output = Result<ApiKey>> + Send;

    /// The key with this hash, unless it is revoked. Records that it was used.
    fn authenticate(&self, hash: &KeyHash) -> impl Future<Output = Result<Option<ApiKey>>> + Send;

    fn key_is_active(&self, id: Uuid) -> impl Future<Output = Result<bool>> + Send;

    /// Remembers a dashboard login for `ttl` under the hash of the browser's token.
    fn create_session(
        &self,
        token: &KeyHash,
        login: &Login,
        ttl: Duration,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Who logged in with this token, unless the login expired or its key was revoked.
    fn session(&self, token: &KeyHash) -> impl Future<Output = Result<Option<Session>>> + Send;

    fn delete_session(&self, token: &KeyHash) -> impl Future<Output = Result<()>> + Send;

    /// Whether any admin key could still log in.
    fn has_admin_key(&self) -> impl Future<Output = Result<bool>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_secret_parses_back_and_hides_from_debug_output() {
        let secret = KeySecret::from_random([0xab; 32]);
        assert_eq!(secret.as_str().len(), 68);
        assert_eq!(KeySecret::parse(secret.as_str()), Some(secret.clone()));
        assert!(!format!("{secret:?}").contains("abab"));
        assert!(!secret.hash().as_str().contains("abab"));
        for bad in ["", "cvk_", "cvk_zz", &secret.as_str()[1..]] {
            assert_eq!(KeySecret::parse(bad), None, "invalid key candidate should not parse");
        }
    }

    #[test]
    fn a_new_key_is_checked() {
        let key = NewApiKey {
            name: "shop".into(),
            role: Role::Producer,
            queues: vec!["emails".into()],
            rate_per_sec: Some(10),
        };
        assert!(key.validate().is_ok());
        let cases = [
            NewApiKey {
                name: String::new(),
                ..key.clone()
            },
            NewApiKey {
                queues: vec!["not a queue".into()],
                ..key.clone()
            },
            NewApiKey {
                rate_per_sec: Some(0),
                ..key
            },
        ];
        for bad in cases {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
    }
}
