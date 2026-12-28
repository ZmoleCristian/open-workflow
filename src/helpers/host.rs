use crate::error::WorkflowError;
use crate::helpers::types::{DispatchState, ErrorCategory, EvidenceItem, HelperFailure};
use crate::progress::{Observer, Progress};
use serde_json::Value;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub type HelperFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Default)]
pub struct HostResources {
    observer: Option<Observer>,
    pub(super) progress: Progress,
    entries: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl HostResources {
    pub fn empty() -> Self {
        Self::default()
    }

    /// Observe helper runs using these resources, including ranges and resumes.
    /// The callback is synchronous. Use a nonblocking send to forward events.
    pub fn with_progress_observer(
        mut self,
        observer: impl Fn(crate::ProgressEvent) + Send + Sync + 'static,
    ) -> Self {
        self.observer = Some(Observer::new(observer));
        self
    }

    // Only observed runs need a scoped view. Share the actual resources, even when
    // the same host is executing multiple procedures concurrently.
    pub(super) fn for_run(&self) -> Option<Self> {
        let observer = self.observer.clone()?;
        Some(Self {
            observer: self.observer.clone(),
            progress: Progress::new(observer, uuid::Uuid::new_v4().to_string(), None),
            entries: self.entries.clone(),
        })
    }

    pub fn insert<T: Send + Sync + 'static>(&mut self, resource: T) {
        self.entries.insert(TypeId::of::<T>(), Arc::new(resource));
    }

    pub fn with<T: Send + Sync + 'static>(mut self, resource: T) -> Self {
        self.insert(resource);
        self
    }

    pub fn get<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, WorkflowError> {
        let Some(raw) = self.entries.get(&TypeId::of::<T>()) else {
            return Err(WorkflowError::configuration(format!(
                "missing host resource of type '{}'",
                std::any::type_name::<T>()
            )));
        };
        match Arc::clone(raw).downcast::<T>() {
            Ok(typed) => Ok(typed),
            Err(other) => Err(WorkflowError::runtime(format!(
                "host resource type mismatch for '{}' (actual {:?})",
                std::any::type_name::<T>(),
                other.type_id()
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HostTaskError {
    pub category: ErrorCategory,
    pub dispatch_state: DispatchState,
    pub error: WorkflowError,
}

impl HostTaskError {
    pub fn not_started(category: ErrorCategory, error: WorkflowError) -> Self {
        Self {
            category,
            dispatch_state: DispatchState::NotStarted,
            error,
        }
    }

    pub fn completed_failed(category: ErrorCategory, error: WorkflowError) -> Self {
        Self {
            category,
            dispatch_state: DispatchState::CompletedFailed,
            error,
        }
    }

    pub fn dispatched_uncertain(error: WorkflowError) -> Self {
        Self {
            category: ErrorCategory::EffectUncertain,
            dispatch_state: DispatchState::DispatchedUncertain,
            error,
        }
    }
}

pub trait HostTaskHandler: Send + Sync {
    /// Only read-only tasks can be repeated after an explicit checkpoint resume.
    fn is_observation(&self) -> bool {
        false
    }

    fn invoke<'a>(
        &'a self,
        arguments: Value,
        resources: &'a HostResources,
    ) -> HelperFuture<'a, Result<Value, HostTaskError>>;
}

#[derive(Debug, Clone, PartialEq)]
pub enum ObservationStatus {
    Matched(Value),
    Pending,
}

pub trait WaitObserver: Send + Sync {
    fn poll_condition<'a>(
        &'a self,
        arguments: Value,
        resources: &'a HostResources,
    ) -> HelperFuture<'a, Result<ObservationStatus, HostTaskError>>;
}

pub trait EvidenceCollector: Send + Sync {
    fn collect_on_failure<'a>(
        &'a self,
        failure: &'a HelperFailure,
        resources: &'a HostResources,
    ) -> HelperFuture<'a, Result<Vec<EvidenceItem>, WorkflowError>>;
}
