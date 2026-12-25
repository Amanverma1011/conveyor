//! Live worker sessions on this API replica, by worker id. A new connection with a
//! worker id already in use replaces the old one (close code 4001), so a worker
//! that reconnects after a network blip does not leave a ghost session holding
//! jobs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct Entry {
    session: Uuid,
    replaced: CancellationToken,
}

#[derive(Clone, Default)]
pub(crate) struct Registry {
    sessions: Arc<Mutex<HashMap<String, Entry>>>,
}

impl Registry {
    /// Registers `session` for `worker_id` and returns a token cancelled when a
    /// newer session takes the id. An older session for the id is told to close.
    pub(crate) fn register(&self, worker_id: &str, session: Uuid) -> CancellationToken {
        let replaced = CancellationToken::new();
        let entry = Entry {
            session,
            replaced: replaced.clone(),
        };
        // a panic while holding this lock cannot leave the map inconsistent (every
        // operation is a single insert or remove), so a poisoned lock is still usable
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(old) = sessions.insert(worker_id.to_owned(), entry) {
            old.replaced.cancel();
        }
        replaced
    }

    /// Removes `worker_id` if it still belongs to `session`.
    pub(crate) fn deregister(&self, worker_id: &str, session: Uuid) {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if sessions
            .get(worker_id)
            .is_some_and(|e| e.session == session)
        {
            sessions.remove(worker_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_newer_session_replaces_the_older_one() {
        let registry = Registry::default();
        let (first, second) = (Uuid::now_v7(), Uuid::now_v7());
        let old = registry.register("w", first);
        let new = registry.register("w", second);
        assert!(old.is_cancelled());
        assert!(!new.is_cancelled());
        // the old session cleaning up must not remove the new one
        registry.deregister("w", first);
        let newest = registry.register("w", Uuid::now_v7());
        assert!(new.is_cancelled(), "second session was still registered");
        assert!(!newest.is_cancelled());
    }
}
