//! API keys: what each role may do, on which queues, and how often.

use std::time::Duration;

use axum::Router;
use axum::http::StatusCode;
use conveyor_core::KeyStore;
use conveyor_e2e::http::{Reply, app, call, call_as};
use conveyor_e2e::sockets::{close_code, connect_as, hello, next_of, send, server};
use conveyor_e2e::{private_store, queue};
use conveyor_protocol::ws::close;
use serde_json::{Value, json};
use uuid::Uuid;

/// Creates a key through the API and returns its id and secret.
async fn key(app: &Router, body: Value) -> (String, String) {
    let reply = call(app, "POST", "/v1/keys", Some(body), &[]).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    let text = |field: &str| reply.body[field].as_str().unwrap().to_owned();
    (text("id"), text("secret"))
}

fn job(q: &str) -> Value {
    json!({ "queue": q, "kind": "k" })
}

#[tokio::test]
async fn each_role_is_refused_what_it_may_not_do() {
    let (app, _) = app().await;
    let q = queue();
    let id = call(&app, "POST", "/v1/jobs", Some(job(&q)), &[])
        .await
        .body["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let schedule = json!({ "queue": q, "kind": "k", "cron": "0 0 * * *" });
    let name = format!("s-{q}");
    // method, path, body, and the roles that may use it besides admin
    let routes: Vec<(&str, String, Option<Value>, &[&str])> = vec![
        ("POST", "/v1/jobs".into(), Some(job(&q)), &["producer"]),
        (
            "POST",
            "/v1/jobs/batch".into(),
            Some(json!({ "jobs": [job(&q)] })),
            &["producer"],
        ),
        ("GET", format!("/v1/jobs/{id}"), None, &["producer"]),
        (
            "GET",
            format!("/v1/jobs/{id}/attempts"),
            None,
            &["producer"],
        ),
        ("GET", "/v1/workers/connect".into(), None, &["worker"]),
        ("GET", format!("/v1/jobs?queue={q}"), None, &[]),
        ("POST", format!("/v1/jobs/{id}/cancel"), None, &[]),
        ("POST", format!("/v1/jobs/{id}/retry"), None, &[]),
        ("GET", format!("/v1/queues/{q}/stats"), None, &[]),
        ("GET", format!("/v1/queues/{q}/controls"), None, &[]),
        ("POST", format!("/v1/queues/{q}/pause"), None, &[]),
        ("POST", format!("/v1/queues/{q}/groups/g/cancel"), None, &[]),
        ("GET", "/v1/schedules".into(), None, &[]),
        ("PUT", format!("/v1/schedules/{name}"), Some(schedule), &[]),
        ("DELETE", format!("/v1/schedules/{name}"), None, &[]),
        ("GET", "/v1/keys".into(), None, &[]),
        (
            "POST",
            "/v1/keys".into(),
            Some(json!({ "name": "x", "role": "admin" })),
            &[],
        ),
        ("DELETE", format!("/v1/keys/{}", Uuid::now_v7()), None, &[]),
    ];
    for role in ["producer", "worker", "admin"] {
        let (_, secret) = key(&app, json!({ "name": role, "role": role })).await;
        for (method, path, body, allowed) in &routes {
            let reply = call_as(&app, &secret, method, path, body.clone(), &[]).await;
            let refused = reply.status == StatusCode::FORBIDDEN;
            let may = role == "admin" || allowed.contains(&role);
            assert_eq!(refused, !may, "{role} {method} {path}: {}", reply.status);
        }
    }
}

#[tokio::test]
async fn a_key_limited_to_a_queue_cannot_touch_another() {
    let (app, _) = app().await;
    let (mine, other) = (queue(), queue());
    let limited = |role: &str| json!({ "name": role, "role": role, "queues": [mine] });
    let (_, producer) = key(&app, limited("producer")).await;
    let (_, admin) = key(&app, limited("admin")).await;
    let foreign = call(&app, "POST", "/v1/jobs", Some(job(&other)), &[]).await;
    let foreign = foreign.body["id"].as_str().unwrap().to_owned();
    let theirs = format!("s-{other}");
    let schedule = |q: &str| json!({ "queue": q, "kind": "k", "cron": "0 0 * * *" });
    let path = format!("/v1/schedules/{theirs}");
    call(&app, "PUT", &path, Some(schedule(&other)), &[]).await;

    let ask = |secret: &str, method: &'static str, path: String, body: Option<Value>| {
        let (app, secret) = (app.clone(), secret.to_owned());
        async move { call_as(&app, &secret, method, &path, body, &[]).await }
    };
    let status = |reply: Reply| reply.status;

    let own = ask(&producer, "POST", "/v1/jobs".into(), Some(job(&mine))).await;
    assert_eq!(status(own), StatusCode::CREATED);
    let refused: Vec<(&str, &str, String, Option<Value>)> = vec![
        (&producer, "POST", "/v1/jobs".into(), Some(job(&other))),
        (
            &producer,
            "POST",
            "/v1/jobs/batch".into(),
            Some(json!({ "jobs": [job(&mine), job(&other)] })),
        ),
        (&admin, "GET", "/v1/jobs".into(), None),
        (&admin, "GET", format!("/v1/jobs?queue={other}"), None),
        (&admin, "GET", format!("/v1/queues/{other}/stats"), None),
        (&admin, "POST", format!("/v1/queues/{other}/pause"), None),
        (&admin, "PUT", path.clone(), Some(schedule(&other))),
        (&admin, "PUT", path.clone(), Some(schedule(&mine))),
        // creating a key would let a limited admin lift its own limit
        (
            &admin,
            "POST",
            "/v1/keys".into(),
            Some(json!({ "name": "x", "role": "admin" })),
        ),
        (&admin, "GET", "/v1/keys".into(), None),
    ];
    for (secret, method, path, body) in refused {
        let method: &'static str = match method {
            "GET" => "GET",
            "PUT" => "PUT",
            _ => "POST",
        };
        let got = status(ask(secret, method, path.clone(), body).await);
        assert_eq!(got, StatusCode::FORBIDDEN, "{method} {path}");
    }
    // ids and names of other queues look as if they did not exist
    for (method, path) in [
        ("GET", format!("/v1/jobs/{foreign}")),
        ("GET", format!("/v1/jobs/{foreign}/attempts")),
        ("POST", format!("/v1/jobs/{foreign}/cancel")),
        ("DELETE", path.clone()),
    ] {
        let got = status(ask(&admin, method, path.clone(), None).await);
        assert_eq!(got, StatusCode::NOT_FOUND, "{method} {path}");
    }
    let listed = ask(&admin, "GET", "/v1/schedules".into(), None).await.body;
    assert!(!listed.to_string().contains(&theirs), "{listed}");
    let own = ask(&admin, "GET", format!("/v1/jobs?queue={mine}"), None).await;
    assert_eq!(own.status, StatusCode::OK);
}

#[tokio::test]
async fn a_secret_is_shown_once_and_a_revoked_key_stops_working() {
    let (app, store) = app().await;
    let (id, secret) = key(&app, json!({ "name": "once", "role": "producer" })).await;
    let body = Some(job(&queue()));
    let reply = call_as(&app, &secret, "POST", "/v1/jobs", body.clone(), &[]).await;
    assert_eq!(reply.status, StatusCode::CREATED);

    let listed = call(&app, "GET", "/v1/keys", None, &[]).await.body;
    assert!(!listed.to_string().contains(&secret));
    let entry = listed["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["id"] == id.as_str())
        .unwrap();
    assert!(entry["last_used_at"].is_string(), "{entry}");
    let kept: String = sqlx::query_scalar("select key_hash from api_keys where id = $1")
        .bind(id.parse::<Uuid>().unwrap())
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert!(!secret.contains(&kept));

    let path = format!("/v1/keys/{id}");
    let revoked = call(&app, "DELETE", &path, None, &[]).await;
    assert!(revoked.body["revoked_at"].is_string());
    // each replica trusts a key it just checked for five seconds
    tokio::time::sleep(Duration::from_millis(5_200)).await;
    let reply = call_as(&app, &secret, "POST", "/v1/jobs", body, &[]).await;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn unknown_secrets_are_refused() {
    let (app, _) = app().await;
    let made_up = format!("cvk_{}", "0".repeat(64));
    for (idx, secret) in ["", "nonsense", made_up.as_str()].into_iter().enumerate() {
        let reply = call_as(&app, secret, "GET", "/v1/schedules", None, &[]).await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "case #{idx}");
    }
}

#[tokio::test]
async fn a_key_is_held_to_its_request_rate() {
    let (app, _) = app().await;
    let slow = json!({ "name": "slow", "role": "admin", "rate_per_sec": 3 });
    let (_, secret) = key(&app, slow).await;
    let mut last = None;
    for n in 0..4 {
        let reply = call_as(&app, &secret, "GET", "/v1/schedules", None, &[]).await;
        if n < 3 {
            assert_eq!(reply.status, StatusCode::OK, "request {n}");
        }
        last = Some(reply);
    }
    let refused = last.unwrap();
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(refused.headers["retry-after"], "1");
    // another key has a rate of its own
    let (_, free) = key(&app, json!({ "name": "free", "role": "admin" })).await;
    let reply = call_as(&app, &free, "GET", "/v1/schedules", None, &[]).await;
    assert_eq!(reply.status, StatusCode::OK);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let reply = call_as(&app, &secret, "GET", "/v1/schedules", None, &[]).await;
    assert_eq!(reply.status, StatusCode::OK);
}

#[tokio::test]
async fn only_an_active_admin_key_counts_as_a_way_in() {
    let store = private_store().await;
    let new = |role| conveyor_core::NewApiKey {
        name: "k".into(),
        role,
        queues: vec![],
        rate_per_sec: None,
    };
    let secret = || conveyor_api::new_secret().unwrap().hash();
    assert!(!store.has_admin_key().await.unwrap());
    let producer = new(conveyor_core::Role::Producer);
    store.create_key(producer, &secret()).await.unwrap();
    assert!(!store.has_admin_key().await.unwrap());
    let admin = new(conveyor_core::Role::Admin);
    let admin = store.create_key(admin, &secret()).await.unwrap();
    assert!(store.has_admin_key().await.unwrap());
    store.revoke_key(admin.id).await.unwrap();
    assert!(!store.has_admin_key().await.unwrap());
}

#[tokio::test]
async fn a_socket_worker_is_held_to_its_key() {
    let server = server().await;
    let (app, _) = app().await;
    let q = queue();
    let worker = json!({ "name": "w", "role": "worker", "queues": [q] });
    let (id, secret) = key(&app, worker).await;

    let mut elsewhere = connect_as(&server, &secret).await;
    send(&mut elsewhere, hello("w-else", &queue(), 1)).await;
    assert_eq!(close_code(&mut elsewhere).await, close::INVALID);

    let mut socket = connect_as(&server, &secret).await;
    send(&mut socket, hello("w-own", &q, 1)).await;
    next_of(&mut socket, "hello").await;
    let path = format!("/v1/keys/{id}");
    call(&app, "DELETE", &path, None, &[]).await;
    let code = loop {
        send(&mut socket, json!({ "type": "ping", "t": 1 })).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Some(code) = conveyor_e2e::sockets::closed(&mut socket).await {
            break code;
        }
    };
    assert_eq!(code, close::KEY_REVOKED);
}
