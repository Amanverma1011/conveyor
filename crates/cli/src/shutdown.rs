use conveyor_runtime::CancellationToken;

/// A token cancelled on Ctrl-C or SIGTERM. Kubernetes sends SIGTERM, waits
/// `terminationGracePeriodSeconds`, then SIGKILLs; everything that listens to this
/// token gets that window to finish cleanly. Fails if the signal handlers cannot
/// be installed, so a process that would ignore SIGTERM never starts.
pub fn token() -> std::io::Result<CancellationToken> {
    let token = CancellationToken::new();
    let trigger = token.clone();
    let signals = Signals::install()?;
    tokio::spawn(async move {
        signals.wait().await;
        tracing::info!("shutdown signal received");
        trigger.cancel();
    });
    Ok(token)
}

#[cfg(unix)]
struct Signals {
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn install() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn wait(mut self) {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = self.terminate.recv() => {}
        }
    }
}

#[cfg(not(unix))]
struct Signals {
    ctrl_c: tokio::signal::windows::CtrlC,
}

#[cfg(not(unix))]
impl Signals {
    fn install() -> std::io::Result<Self> {
        Ok(Self {
            ctrl_c: tokio::signal::windows::ctrl_c()?,
        })
    }

    async fn wait(mut self) {
        self.ctrl_c.recv().await;
    }
}
