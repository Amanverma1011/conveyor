//! Runs the jobs that the `producer` example enqueues, until Ctrl-C.
//!
//! ```bash
//! CONVEYOR_URL=http://localhost:8080 CONVEYOR_API_KEY=dev-token \
//!   cargo run -p conveyor-client --example worker
//! ```

use std::time::Duration;

use conveyor_client::{CancellationToken, JobContext, JobError, Worker, WorkerConfig};
use serde::Deserialize;

#[derive(Deserialize)]
struct Email {
    to: String,
    subject: String,
}

async fn send_email(email: Email, job: JobContext) -> Result<(), JobError> {
    if !email.to.contains('@') {
        // trying again cannot help
        return Err(JobError::permanent("not an email address"));
    }
    // stands in for a call to a mail service
    tokio::time::sleep(Duration::from_millis(100)).await;
    println!(
        "{} to {} (attempt {})",
        email.subject, email.to, job.attempt
    );
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = WorkerConfig::new(
        std::env::var("CONVEYOR_URL")?,
        std::env::var("CONVEYOR_API_KEY")?,
        "default",
        format!("example-{}", std::process::id()),
    );
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    tokio::spawn(async move {
        // an error means that there is no signal to wait for; stop then too
        let _ = tokio::signal::ctrl_c().await;
        stop.cancel();
    });
    Worker::new(config)
        .on("email.send", send_email)
        .run(shutdown)
        .await?;
    Ok(())
}
