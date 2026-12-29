//! `conveyor keys`: manage API keys from a shell that can reach the database, which is
//! how the first admin key is made.

use std::io::Write;

use anyhow::Context;
use conveyor_core::{ApiKey, KeyStore, NewApiKey};
use conveyor_postgres::PgJobStore;

use crate::config::KeysCommand;

pub async fn run(store: &PgJobStore, command: KeysCommand) -> anyhow::Result<()> {
    match command {
        KeysCommand::Create {
            name,
            role,
            queues,
            rate_per_sec,
        } => {
            let secret = conveyor_api::new_secret().context("reading random bytes")?;
            let key = NewApiKey {
                name,
                role,
                queues,
                rate_per_sec,
            };
            let key = store.create_key(key, &secret.hash()).await?;
            print(&key);
            // the only time anyone sees the secret, so it must be printed: to the person
            // at the terminal, never to the log
            let mut terminal = std::io::stdout().lock();
            writeln!(terminal, "secret: {}", secret.as_str())?;
            writeln!(
                terminal,
                "Save the secret now: it is not stored and cannot be shown again."
            )?;
        }
        KeysCommand::List => {
            for key in store.list_keys().await? {
                print(&key);
            }
        }
        KeysCommand::Revoke { id } => print(&store.revoke_key(id).await?),
    }
    Ok(())
}

fn print(key: &ApiKey) {
    let queues = if key.queues.is_empty() {
        "every queue".to_owned()
    } else {
        key.queues.join(",")
    };
    let used = key
        .last_used_at
        .map_or_else(|| "never used".to_owned(), |at| format!("last used {at}"));
    let state = if key.revoked_at.is_some() {
        "revoked"
    } else {
        "active"
    };
    println!(
        "{}  {}  {}  {queues}  {state}  {used}",
        key.id, key.name, key.role
    );
}
