use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::Notify;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()>;
}

#[derive(Debug, Clone)]
pub struct SystemClock;

impl SystemClock {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self
    }
}

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            tokio::time::sleep(duration).await;
        })
    }
}

#[derive(Debug)]
struct VirtualClockState {
    current: DateTime<Utc>,
    auto_advance: bool,
    recorded_sleeps: Vec<Duration>,
}

#[derive(Debug, Clone)]
pub struct VirtualClock {
    state: Arc<Mutex<VirtualClockState>>,
    notify: Arc<Notify>,
}

impl VirtualClock {
    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            state: Arc::new(Mutex::new(VirtualClockState {
                current: start,
                auto_advance: false,
                recorded_sleeps: Vec::new(),
            })),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn auto_advancing(start: DateTime<Utc>) -> Self {
        Self {
            state: Arc::new(Mutex::new(VirtualClockState {
                current: start,
                auto_advance: true,
                recorded_sleeps: Vec::new(),
            })),
            notify: Arc::new(Notify::new()),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, VirtualClockState> {
        match self.state.lock() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "virtual clock mutex poisoned");
                poisoned.into_inner()
            }
        }
    }

    pub fn advance(&self, delta: Duration) {
        let mut guard: MutexGuard<'_, VirtualClockState> = self.lock_state();
        match ChronoDuration::from_std(delta) {
            Ok(chrono_delta) => {
                guard.current += chrono_delta;
            }
            Err(err) => {
                tracing::error!(error = %err, "virtual clock advance duration out of range");
            }
        }
        drop(guard);
        self.notify.notify_waiters();
    }

    pub fn recorded_sleeps(&self) -> Vec<Duration> {
        let guard: MutexGuard<'_, VirtualClockState> = self.lock_state();
        guard.recorded_sleeps.clone()
    }
}

impl Clock for VirtualClock {
    fn now(&self) -> DateTime<Utc> {
        let guard: MutexGuard<'_, VirtualClockState> = self.lock_state();
        guard.current
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let target = {
                let mut guard: MutexGuard<'_, VirtualClockState> = self.lock_state();
                guard.recorded_sleeps.push(duration);
                let delta = match ChronoDuration::from_std(duration) {
                    Ok(d) => d,
                    Err(err) => {
                        tracing::error!(error = %err, "virtual clock duration conversion error");
                        ChronoDuration::zero()
                    }
                };
                if guard.auto_advance {
                    guard.current += delta;
                    return;
                }
                guard.current + delta
            };
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.now() >= target {
                    break;
                }
                notified.await;
            }
        })
    }
}
