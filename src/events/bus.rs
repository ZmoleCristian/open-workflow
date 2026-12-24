use crate::events::cloud_event::CloudEvent;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::broadcast;

pub trait EventBus: Send + Sync {
    fn publish(&self, event: CloudEvent);
    fn subscribe(&self) -> broadcast::Receiver<CloudEvent>;
    fn emitted_events(&self) -> Vec<CloudEvent>;
}

#[derive(Debug, Clone)]
pub struct MemoryEventBus {
    sender: broadcast::Sender<CloudEvent>,
    history: Arc<Mutex<Vec<CloudEvent>>>,
}

impl MemoryEventBus {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(16);
        let (sender, _initial_rx) = broadcast::channel(cap);
        Self {
            sender,
            history: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn lock_history(&self) -> MutexGuard<'_, Vec<CloudEvent>> {
        match self.history.lock() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "event bus history mutex poisoned");
                poisoned.into_inner()
            }
        }
    }
}

impl EventBus for MemoryEventBus {
    fn publish(&self, event: CloudEvent) {
        let mut guard: MutexGuard<'_, Vec<CloudEvent>> = self.lock_history();
        guard.push(event.clone());
        drop(guard);
        match self.sender.send(event) {
            Ok(_receivers) => {}
            Err(err) => {
                tracing::warn!(error = %err, "no active subscribers for published event");
            }
        }
    }

    fn subscribe(&self) -> broadcast::Receiver<CloudEvent> {
        self.sender.subscribe()
    }

    fn emitted_events(&self) -> Vec<CloudEvent> {
        let guard: MutexGuard<'_, Vec<CloudEvent>> = self.lock_history();
        guard.clone()
    }
}
