//! `conveyor keys create` is the only place a new secret is shown.

use std::process::Command;

use conveyor_core::{KeySecret, KeyStore};
use conveyor_postgres::{PgJobStore, PoolConfig};

fn conveyor(args: &[&str]) -> String {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("set TEST_DATABASE_URL to a Postgres database for the tests");
    let output = Command::new(env!("CARGO_BIN_EXE_conveyor"))
        .args(args)
        .env("DATABASE_URL", url)
        .output()
        .unwrap();
    assert!(output.status.success(), "{args:?} failed");
    String::from_utf8(output.stdout).unwrap()
}

#[tokio::test]
async fn a_created_key_is_printed_and_works() {
    conveyor(&["migrate"]);
    let created = conveyor(&["keys", "create", "--name", "cli-test", "--role", "producer"]);
    let printed = created
        .lines()
        .find_map(|line| line.strip_prefix("secret: "))
        .expect("the new secret is printed");
    let secret = KeySecret::parse(printed).expect("what is printed is a whole secret");

    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let pool = conveyor_postgres::connect(&PoolConfig::new(&url))
        .await
        .unwrap();
    let store = PgJobStore::new(pool);
    let key = store.authenticate(&secret.hash()).await.unwrap().unwrap();
    assert_eq!(key.name, "cli-test");
    assert!(!conveyor(&["keys", "list"]).contains(printed));
    store.revoke_key(key.id).await.unwrap();
}
