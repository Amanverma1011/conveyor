//! Tells sessions that jobs became ready in their queue, so an idle worker gets one in
//! milliseconds instead of at the next poll.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::watch;

/// One channel per queue that has a session on this replica. A `watch` channel and not a
/// `Notify`: it also remembers a wake that comes while the session is busy.
#[derive(Clone, Default)]
pub(crate) struct WakeHub {
    queues: Arc<Mutex<HashMap<String, watch::Sender<()>>>>,
}

impl WakeHub {
    pub(crate) fn subscribe(&self, queue: &str) -> watch::Receiver<()> {
        let mut queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
        queues.retain(|_, sender| sender.receiver_count() > 0);
        queues.entry(queue.to_owned()).or_default().subscribe()
    }

    pub(crate) fn wake(&self, queue: &str) {
        let queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(sender) = queues.get(queue) {
            sender.send_replace(());
        }
    }

    pub(crate) fn wake_all(&self) {
        let queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
        for sender in queues.values() {
            sender.send_replace(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_named_queue_wakes_and_old_queues_are_forgotten() {
        let hub = WakeHub::default();
        let a = hub.subscribe("a");
        let mut b = hub.subscribe("b");
        hub.wake("a");
        assert!(a.has_changed().unwrap());
        assert!(!b.has_changed().unwrap());
        hub.wake_all();
        assert!(b.has_changed().unwrap());
        b.mark_unchanged();
        drop(a);
        hub.subscribe("b");
        assert!(!hub.queues.lock().unwrap().contains_key("a"));
    }
}
