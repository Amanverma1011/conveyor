//! TLS settings and URLs shared by the producer and the worker.

use rustls::{ClientConfig, RootCertStore};
use url::Url;

/// rustls with the bundled root certificates and a provider of its own, whatever the
/// process uses as its default.
pub(crate) fn tls() -> Result<ClientConfig, rustls::Error> {
    let roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let config = ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(config)
}

/// `path` under the API's base URL, with the scheme mapped by `scheme`.
pub(crate) fn endpoint(base: &str, path: &str, websocket: bool) -> Result<Url, String> {
    let mut url = Url::parse(base).map_err(|e| format!("`{base}` is not a URL: {e}"))?;
    let scheme = match (url.scheme(), websocket) {
        ("http", false) => "http",
        ("https", false) => "https",
        ("http", true) => "ws",
        ("https", true) => "wss",
        (other, _) => return Err(format!("the URL must be http or https, not {other}")),
    };
    url.set_scheme(scheme)
        .map_err(|()| format!("`{base}` cannot be used as a {scheme} URL"))?;
    let path = format!("{}{path}", url.path().trim_end_matches('/'));
    url.set_path(&path);
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::endpoint;

    #[test]
    fn paths_are_added_under_the_base_url() {
        let url = |base, ws| endpoint(base, "/v1/jobs", ws).map(|u| u.to_string());
        assert_eq!(url("http://q:80/", false).unwrap(), "http://q/v1/jobs");
        assert_eq!(url("https://q/sub/", true).unwrap(), "wss://q/sub/v1/jobs");
        assert!(url("ftp://q", false).is_err());
        assert!(url("nonsense", false).is_err());
    }
}
