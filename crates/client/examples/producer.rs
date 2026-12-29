//! Enqueues one job, or several in one request.
//!
//! ```bash
//! CONVEYOR_URL=http://localhost:8080 CONVEYOR_API_KEY=dev-token \
//!   cargo run -p conveyor-client --example producer
//! ```

use conveyor_client::{Client, ClientConfig, Job};
use serde::Serialize;

#[derive(Serialize)]
struct Email {
    to: String,
    subject: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = ClientConfig::new(
        std::env::var("CONVEYOR_URL")?,
        std::env::var("CONVEYOR_API_KEY")?,
    );
    let client = Client::new(config)?;

    let welcome = Email {
        to: "ada@example.com".into(),
        subject: "Welcome".into(),
    };
    // the key makes this safe to repeat: run the example twice, and there is one job
    let job = Job::new("default", "email.send", &welcome)?.idempotency_key("welcome-ada");
    let enqueued = client.enqueue(job).await?;
    println!(
        "job {} (duplicate: {})",
        enqueued.job.id, enqueued.duplicate
    );

    let mut reminders = Vec::new();
    for to in ["grace@example.com", "alan@example.com"] {
        let email = Email {
            to: to.into(),
            subject: "Reminder".into(),
        };
        reminders.push(Job::new("default", "email.send", &email)?.group("reminders"));
    }
    let enqueued = client.enqueue_batch(reminders).await?;
    println!("{} reminders", enqueued.len());
    Ok(())
}
