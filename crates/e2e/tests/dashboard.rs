//! The dashboard through its routes: login, escaping, actions and live updates.

use std::sync::Arc;
use std::time::Duration;

use conveyor_core::{FailureOutcome, JobState, JobStore, KeyStore, NewApiKey, NewJob, Role};
use conveyor_e2e::sockets::{Server, TOKEN, server};
use conveyor_e2e::{LEASE, queue};
use conveyor_postgres::PgJobStore;
use futures_util::StreamExt;
use reqwest::{Client, Response, StatusCode};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use uuid::Uuid;

/// A browser with at most one login.
struct Browser {
    http: Client,
    base: String,
    cookie: String,
}

impl Browser {
    fn new(server: &Server) -> Self {
        // fails if another test was first, which is fine
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .unwrap();
        Self {
            http,
            base: server.base(),
            cookie: String::new(),
        }
    }

    async fn login(server: &Server, key: &str) -> Self {
        let mut browser = Self::new(server);
        let reply = browser.post("/ui/login", &[("key", key)]).await;
        assert_eq!(reply.status(), StatusCode::SEE_OTHER);
        let cookie = reply.headers()["set-cookie"].to_str().unwrap();
        for flag in ["HttpOnly", "Secure", "SameSite=Strict"] {
            assert!(cookie.contains(flag), "{cookie}");
        }
        assert!(!cookie.contains(key), "the cookie holds the key");
        cookie
            .split(';')
            .next()
            .unwrap()
            .clone_into(&mut browser.cookie);
        browser
    }

    async fn get(&self, path: &str) -> Response {
        let request = self.http.get(format!("{}{path}", self.base));
        request.header("cookie", &self.cookie).send().await.unwrap()
    }

    async fn page(&self, path: &str) -> String {
        let reply = self.get(path).await;
        assert_eq!(reply.status(), StatusCode::OK, "{path}");
        reply.text().await.unwrap()
    }

    async fn post(&self, path: &str, form: &[(&str, &str)]) -> Response {
        self.post_from(&self.base, path, form).await
    }

    async fn post_from(&self, origin: &str, path: &str, form: &[(&str, &str)]) -> Response {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(form)
            .finish();
        self.http
            .post(format!("{}{path}", self.base))
            .header("cookie", &self.cookie)
            .header("origin", origin)
            .header("content-type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .unwrap()
    }
}

async fn key(server: &Server, role: Role, queues: &[&str]) -> (Uuid, String) {
    let secret = conveyor_api::new_secret().unwrap();
    let new = NewApiKey {
        name: "browser".into(),
        role,
        queues: queues.iter().map(|&q| q.to_owned()).collect(),
        rate_per_sec: None,
    };
    let key = server.store.create_key(new, &secret.hash()).await.unwrap();
    (key.id, secret.as_str().to_owned())
}

async fn dead_job(store: &Arc<PgJobStore>, job: NewJob, error: &str) -> Uuid {
    let q = job.queue.clone();
    store.enqueue(job).await.unwrap();
    let job = store.claim(&q, "w", 1, LEASE).await.unwrap().remove(0);
    let lease = job.lease().unwrap();
    store
        .fail(lease, error, FailureOutcome::Dead)
        .await
        .unwrap();
    job.id
}

fn location(reply: &Response) -> &str {
    reply.headers()["location"].to_str().unwrap()
}

#[tokio::test]
async fn only_admins_get_in_and_only_while_the_key_is_valid() {
    let server = server().await;
    let nobody = Browser::new(&server);
    for path in ["/ui", "/ui/jobs", "/ui/schedules", "/ui/queues/x"] {
        let reply = nobody.get(path).await;
        assert_eq!(reply.status(), StatusCode::SEE_OTHER, "{path}");
        assert_eq!(location(&reply), "/ui/login");
    }
    let (_, producer) = key(&server, Role::Producer, &[]).await;
    let refused = nobody.post("/ui/login", &[("key", &producer)]).await;
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    let wrong = nobody.post("/ui/login", &[("key", "nonsense")]).await;
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    let (id, admin) = key(&server, Role::Admin, &[]).await;
    let browser = Browser::login(&server, &admin).await;
    browser.page("/ui").await;
    server.store.revoke_key(id).await.unwrap();
    assert_eq!(browser.get("/ui").await.status(), StatusCode::SEE_OTHER);

    let browser = Browser::login(&server, TOKEN).await;
    browser.page("/ui").await;
    browser.post("/ui/logout", &[]).await;
    assert_eq!(browser.get("/ui").await.status(), StatusCode::SEE_OTHER);
}

#[tokio::test]
async fn an_admin_of_one_queue_sees_only_that_queue() {
    let server = server().await;
    let (mine, other) = (queue(), queue());
    let job = |q: &str| NewJob::new(q, "k", json!({}));
    dead_job(&server.store, job(&mine), "x").await;
    let foreign = dead_job(&server.store, job(&other), "x").await;
    let (_, admin) = key(&server, Role::Admin, &[&mine]).await;
    let browser = Browser::login(&server, &admin).await;
    for path in ["/ui", "/ui/jobs"] {
        let page = browser.page(path).await;
        assert!(page.contains(&mine) && !page.contains(&other), "{path}");
    }
    for (path, status) in [
        (format!("/ui/jobs?queue={other}"), StatusCode::FORBIDDEN),
        (format!("/ui/queues/{other}"), StatusCode::FORBIDDEN),
        (format!("/ui/jobs/{foreign}"), StatusCode::NOT_FOUND),
    ] {
        assert_eq!(browser.get(&path).await.status(), status, "{path}");
    }
    let all = [
        ("queue", other.as_str()),
        ("all", "yes"),
        ("action", "retry"),
    ];
    let reply = browser.post("/ui/dead", &all).await;
    assert_eq!(reply.status(), StatusCode::FORBIDDEN);
    let reply = browser
        .post(&format!("/ui/jobs/{foreign}/retry"), &[])
        .await;
    assert_eq!(reply.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        server.store.get(foreign).await.unwrap().state,
        JobState::Dead
    );
}

#[tokio::test]
async fn job_data_is_escaped_everywhere() {
    let server = server().await;
    let q = queue();
    let evil = "\"><script>alert(1)</script>";
    let job = NewJob::new(&q, evil, json!({ evil: evil }))
        .idempotency_key(evil)
        .group_key(evil);
    let id = dead_job(&server.store, job, evil).await;
    let store = &server.store;
    let group = conveyor_core::PauseTarget::Group(evil.into());
    store.pause(&q, &group).await.unwrap();
    let browser = Browser::login(&server, TOKEN).await;
    let form = [
        ("queue", q.as_str()),
        ("kind", evil),
        ("all", "yes"),
        ("action", "retry"),
    ];
    let confirm = browser.post("/ui/dead/confirm", &form).await;
    let quoted = url::form_urlencoded::byte_serialize(evil.as_bytes()).collect::<String>();
    let pages = [
        browser.page(&format!("/ui/jobs/{id}")).await,
        browser.page(&format!("/ui/queues/{q}")).await,
        browser
            .page(&format!(
                "/ui/jobs?queue={q}&state=dead&kind={quoted}&group={quoted}"
            ))
            .await,
        browser.page(&format!("/ui?done={quoted}")).await,
        confirm.text().await.unwrap(),
    ];
    for (n, page) in pages.iter().enumerate() {
        assert!(!page.contains("<script>alert"), "page {n}");
        assert!(
            n == 3 || page.contains("alert(1)"),
            "page {n} lost the text"
        );
    }
    let reply = browser.get("/ui").await;
    let policy = reply.headers()["content-security-policy"].to_str().unwrap();
    assert!(policy.contains("script-src 'self'") && !policy.contains("unsafe"));
}

#[tokio::test]
async fn dead_jobs_are_retried_and_cancelled_from_the_pages() {
    let server = server().await;
    let q = queue();
    let mut ids = Vec::new();
    for _ in 0..4 {
        ids.push(dead_job(&server.store, NewJob::new(&q, "k", json!({})), "x").await);
    }
    let state = |n: usize| {
        let (store, id) = (Arc::clone(&server.store), ids[n]);
        async move { store.get(id).await.unwrap().state }
    };
    let browser = Browser::login(&server, TOKEN).await;

    // a form on another site cannot do it
    let path = format!("/ui/jobs/{}/retry", ids[0]);
    let forged = browser.post_from("https://evil.example", &path, &[]).await;
    assert_eq!(forged.status(), StatusCode::FORBIDDEN);
    assert_eq!(state(0).await, JobState::Dead);

    let reply = browser.post(&path, &[]).await;
    assert_eq!(state(0).await, JobState::Available);
    assert!(
        browser
            .page(location(&reply))
            .await
            .contains("Queued 1 job again.")
    );

    let picked = ids[1].to_string();
    let form = [
        ("queue", q.as_str()),
        ("id", picked.as_str()),
        ("action", "cancel"),
    ];
    let confirm = browser.post("/ui/dead/confirm", &form).await.text().await;
    assert!(confirm.unwrap().contains("Cancel 1 dead job?"));
    assert_eq!(
        state(1).await,
        JobState::Dead,
        "asking must not change anything"
    );
    browser.post("/ui/dead", &form).await;
    assert_eq!(state(1).await, JobState::Cancelled);
    assert_eq!(state(2).await, JobState::Dead);

    let all = [("queue", q.as_str()), ("all", "yes"), ("action", "retry")];
    let reply = browser.post("/ui/dead", &all).await;
    assert!(
        browser
            .page(location(&reply))
            .await
            .contains("Queued 2 jobs again.")
    );
    assert_eq!(
        (state(2).await, state(3).await),
        (JobState::Available, JobState::Available)
    );
}

type Live =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn watch(browser: &Browser, page: &str, version: &str) -> Live {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("page", page)
        .append_pair("version", version)
        .finish();
    let url = format!("{}/ui/live?{query}", browser.base.replace("http", "ws"));
    let mut request = url.into_client_request().unwrap();
    let headers = request.headers_mut();
    headers.insert("cookie", browser.cookie.parse().unwrap());
    headers.insert("origin", browser.base.parse().unwrap());
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

/// The next update, or `None` if none comes within `limit`.
async fn update(live: &mut Live, limit: Duration) -> Option<Value> {
    let next = async {
        loop {
            if let Message::Text(text) = live.next().await.unwrap().unwrap() {
                return serde_json::from_str(&text).unwrap();
            }
        }
    };
    tokio::time::timeout(limit, next).await.ok()
}

#[tokio::test]
async fn an_open_page_gets_every_change_even_one_committed_late() {
    let server = server().await;
    let q = queue();
    let job = NewJob::new(&q, "first", json!({}));
    server.store.enqueue(job).await.unwrap();
    let browser = Browser::login(&server, TOKEN).await;
    let address = format!("/ui/jobs?queue={q}");
    let page = browser.page(&address).await;
    let version = page.split("data-version=\"").nth(1).unwrap();
    let version = version.split('"').next().unwrap();

    // a job inserted first but committed last
    let mut late = server.store.pool().begin().await.unwrap();
    let job = NewJob::new(&q, "late", json!({}));
    conveyor_postgres::enqueue_in(&mut late, &job)
        .await
        .unwrap();

    let mut live = watch(&browser, &address, version).await;
    let quiet = update(&mut live, Duration::from_millis(1_500)).await;
    assert_eq!(quiet, None, "nothing changed, so nothing is sent");

    for _ in 0..20 {
        let job = NewJob::new(&q, "burst", json!({}));
        server.store.enqueue(job).await.unwrap();
    }
    let limit = Duration::from_secs(4);
    let first = update(&mut live, limit).await.unwrap();
    assert!(first["html"].as_str().unwrap().contains("burst"));
    // whatever of the burst missed the first window is in the second, not in twenty
    let _ = update(&mut live, Duration::from_millis(1_500)).await;

    late.commit().await.unwrap();
    let second = update(&mut live, limit).await.unwrap();
    assert!(second["html"].as_str().unwrap().contains("late"));
}

#[tokio::test]
async fn a_live_page_ends_with_the_login_and_needs_the_same_site() {
    let server = server().await;
    let (id, admin) = key(&server, Role::Admin, &[]).await;
    let browser = Browser::login(&server, &admin).await;
    let mut live = watch(&browser, "/ui/schedules", "").await;
    update(&mut live, Duration::from_secs(4)).await.unwrap();
    server.store.revoke_key(id).await.unwrap();
    let end = async {
        loop {
            if let Message::Close(Some(frame)) = live.next().await.unwrap().unwrap() {
                return u16::from(frame.code);
            }
        }
    };
    let code = tokio::time::timeout(Duration::from_secs(8), end).await;
    assert_eq!(code, Ok(4401));

    let url = format!(
        "{}/ui/live?page=/ui&version=",
        server.base().replace("http", "ws")
    );
    let mut request = url.into_client_request().unwrap();
    let origin = "https://evil.example".parse().unwrap();
    request.headers_mut().insert("origin", origin);
    assert!(tokio_tungstenite::connect_async(request).await.is_err());
}
