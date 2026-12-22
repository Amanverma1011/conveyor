//! Demo handlers, so the system can be exercised end to end without writing code.
//! A real deployment links `conveyor-runtime` into its own binary and registers its
//! own handlers the same way.

use std::time::Duration;

use conveyor_runtime::{Handlers, JobError};
use serde::Deserialize;

#[derive(Deserialize)]
struct Sleep {
    ms: u64,
}

#[derive(Deserialize)]
struct Flaky {
    /// Probability in [0, 1] that an attempt fails.
    fail_rate: f64,
    #[serde(default)]
    ms: u64,
}

pub fn handlers() -> Handlers {
    Handlers::new()
        .register("demo.noop", |_| async { Ok(()) })
        .register("demo.sleep", |ctx| async move {
            let Sleep { ms } = ctx.payload()?;
            tokio::time::sleep(Duration::from_millis(ms)).await;
            Ok(())
        })
        .register("demo.flaky", |ctx| async move {
            let Flaky { fail_rate, ms } = ctx.payload()?;
            tokio::time::sleep(Duration::from_millis(ms)).await;
            if rand::random::<f64>() < fail_rate {
                return Err(JobError::retryable(format!(
                    "simulated outage on attempt {}",
                    ctx.job.attempt
                )));
            }
            Ok(())
        })
        .register("demo.fail", |_| async {
            Err(JobError::permanent("this job always fails"))
        })
}
