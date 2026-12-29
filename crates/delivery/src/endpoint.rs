//! The endpoints a worker delivers to, from a JSON file:
//!
//! ```json
//! [{ "kind": "email.send", "url": "https://jobs.example.com/run", "secret": "..." }]
//! ```

use std::collections::HashSet;
use std::net::IpAddr;

use conveyor_core::limits;
use garde::Validate;
use serde::Deserialize;
use url::{Host, Url};

use crate::address::is_public;

/// Shortest signing secret accepted: 32 characters.
const MIN_SECRET_LEN: usize = 32;

/// Where endpoints may be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// HTTPS on the public internet.
    Public,
    /// Also plain HTTP and private addresses. For local development only.
    AnywhereInsecure,
}

#[derive(Debug, thiserror::Error)]
pub enum EndpointError {
    #[error("the endpoints are not valid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("endpoint {index}: {reason}")]
    Invalid { index: usize, reason: String },
}

/// One entry of the file.
#[derive(Deserialize, Validate)]
#[serde(deny_unknown_fields)]
struct Entry {
    #[garde(length(bytes, min = 1, max = limits::MAX_KIND_LEN))]
    kind: String,
    #[garde(skip)]
    url: Url,
    #[garde(length(min = MIN_SECRET_LEN))]
    secret: String,
}

#[derive(Clone)]
pub(crate) struct Endpoint {
    pub(crate) kind: String,
    pub(crate) url: Url,
    pub(crate) secret: String,
}

/// Checked endpoints, one per job kind.
pub struct Endpoints {
    pub(crate) reach: Reach,
    pub(crate) list: Vec<Endpoint>,
}

impl Endpoints {
    pub fn from_json(json: &str, reach: Reach) -> Result<Self, EndpointError> {
        let entries: Vec<Entry> = serde_json::from_str(json)?;
        let mut kinds = HashSet::new();
        let mut list = Vec::with_capacity(entries.len());
        for (index, entry) in entries.into_iter().enumerate() {
            let invalid = |reason: String| EndpointError::Invalid { index, reason };
            entry.validate().map_err(|e| invalid(e.to_string()))?;
            check_url(&entry.url, reach).map_err(invalid)?;
            if !kinds.insert(entry.kind.clone()) {
                return Err(invalid(format!("kind `{}` has two endpoints", entry.kind)));
            }
            list.push(Endpoint {
                kind: entry.kind,
                url: entry.url,
                secret: entry.secret,
            });
        }
        Ok(Self { reach, list })
    }

    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.list.iter().map(|endpoint| endpoint.kind.as_str())
    }
}

fn check_url(url: &Url, reach: Reach) -> Result<(), String> {
    if !url.username().is_empty() || url.password().is_some() {
        return Err("the URL must not contain a password; receivers check the signature".into());
    }
    if reach == Reach::AnywhereInsecure {
        return Ok(());
    }
    if url.scheme() != "https" {
        return Err("the URL must be https".into());
    }
    // an address in the URL never goes through the resolver, so it is checked here
    let address = match url.host() {
        Some(Host::Ipv4(ip)) => Some(IpAddr::V4(ip)),
        Some(Host::Ipv6(ip)) => Some(IpAddr::V6(ip)),
        Some(Host::Domain(_)) | None => None,
    };
    if address.is_some_and(|ip| !is_public(ip)) {
        return Err("the URL points to an address that is not on the public internet".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(url: &str, reach: Reach) -> Result<Endpoints, EndpointError> {
        let secret = "s".repeat(MIN_SECRET_LEN);
        let json = serde_json::json!([{ "kind": "k", "url": url, "secret": secret }]);
        Endpoints::from_json(&json.to_string(), reach)
    }

    #[test]
    fn only_public_https_urls_are_accepted() {
        assert!(load("https://jobs.example.com/run", Reach::Public).is_ok());
        for bad in [
            "http://jobs.example.com",
            "https://127.0.0.1/",
            "https://[::1]/",
            "https://10.0.0.8:8443/",
            // other spellings of 127.0.0.1
            "https://2130706433/",
            "https://0x7f.1/",
            "https://user:pw@jobs.example.com/",
        ] {
            assert!(load(bad, Reach::Public).is_err(), "{bad}");
        }
        assert!(load("http://127.0.0.1:8787/", Reach::AnywhereInsecure).is_ok());
    }

    #[test]
    fn short_secrets_and_repeated_kinds_are_refused() {
        let short = r#"[{"kind":"k","url":"https://a.example","secret":"short"}]"#;
        assert!(Endpoints::from_json(short, Reach::Public).is_err());
        let secret = "s".repeat(MIN_SECRET_LEN);
        let entry =
            serde_json::json!({ "kind": "k", "url": "https://a.example", "secret": secret });
        let twice = serde_json::json!([entry, entry]).to_string();
        assert!(Endpoints::from_json(&twice, Reach::Public).is_err());
    }
}
