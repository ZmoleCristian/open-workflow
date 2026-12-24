use crate::config::Field;
use crate::events::{CloudEvent, build_task_lifecycle_event};
use crate::runtime::state::{StatusPhase, WorkflowEngine};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskTraceEntry {
    pub sequence: u64,
    pub workflow_id: String,
    pub task_name: String,
    pub pointer: String,
    pub branch: Option<String>,
    pub attempt: u64,
    pub status: StatusPhase,
    pub timestamp: String,
}

#[derive(Debug, Clone)]
pub struct TraceSnapshot {
    pub started: Vec<String>,
    pub lifecycle_events: Vec<CloudEvent>,
    pub task_traces: Vec<TaskTraceEntry>,
}

#[derive(Debug, Clone)]
struct ActiveTask {
    task_name: String,
    branch: Option<String>,
    attempt: u64,
}

#[derive(Debug)]
struct TraceInner {
    next_seq: u64,
    started_tasks: Vec<String>,
    lifecycle_events: Vec<CloudEvent>,
    task_traces: Vec<TaskTraceEntry>,
    active_tasks: BTreeMap<String, ActiveTask>,
}

#[derive(Debug, Clone)]
pub struct SharedTrace {
    inner: Arc<Mutex<TraceInner>>,
}

impl SharedTrace {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(TraceInner {
                next_seq: 1,
                started_tasks: Vec::new(),
                lifecycle_events: Vec::new(),
                task_traces: Vec::new(),
                active_tasks: BTreeMap::new(),
            })),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, TraceInner> {
        match self.inner.lock() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "execution trace mutex poisoned");
                poisoned.into_inner()
            }
        }
    }

    pub fn record_lifecycle_event(&self, event: CloudEvent) {
        let mut guard = self.lock_inner();
        guard.lifecycle_events.push(event);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_task_transition(
        &self,
        workflow_id: &str,
        task_name: &str,
        pointer: &str,
        branch: Field<String>,
        attempt: u64,
        status: StatusPhase,
        timestamp: DateTime<Utc>,
    ) {
        let branch_opt = branch.into_slot().inner;
        let mut guard = self.lock_inner();
        let seq = next_sequence(&mut guard.next_seq);
        if status == StatusPhase::Running {
            guard.started_tasks.push(task_name.to_owned());
            guard.active_tasks.insert(
                pointer.to_owned(),
                ActiveTask {
                    task_name: task_name.to_owned(),
                    branch: branch_opt.clone(),
                    attempt,
                },
            );
        } else if matches!(
            status,
            StatusPhase::Completed | StatusPhase::Faulted | StatusPhase::Cancelled
        ) {
            guard.active_tasks.remove(pointer);
        }
        guard.task_traces.push(TaskTraceEntry {
            sequence: seq,
            workflow_id: workflow_id.to_owned(),
            task_name: task_name.to_owned(),
            pointer: pointer.to_owned(),
            branch: branch_opt,
            attempt,
            status,
            timestamp: timestamp.to_rfc3339(),
        });
    }

    pub fn cancel_active_under_prefix(
        &self,
        workflow_id: &str,
        instance_name: &str,
        pointer_prefix: &str,
        exclude_pointer_prefix: Field<&str>,
        engine: &WorkflowEngine,
    ) {
        let now = engine.clock.now();
        let cancelled: Vec<(String, ActiveTask)> = {
            let mut guard = self.lock_inner();
            let keys: Vec<String> = guard
                .active_tasks
                .keys()
                .filter(|ptr| {
                    let under = ptr.starts_with(pointer_prefix);
                    let excluded = match exclude_pointer_prefix {
                        Field::Present(ex) => ptr.starts_with(ex),
                        Field::Absent => false,
                    };
                    under && !excluded
                })
                .cloned()
                .collect();
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let Some(info) = guard.active_tasks.remove(&key) else {
                    continue;
                };
                let seq = next_sequence(&mut guard.next_seq);
                guard.task_traces.push(TaskTraceEntry {
                    sequence: seq,
                    workflow_id: workflow_id.to_owned(),
                    task_name: info.task_name.clone(),
                    pointer: key.clone(),
                    branch: info.branch.clone(),
                    attempt: info.attempt,
                    status: StatusPhase::Cancelled,
                    timestamp: now.to_rfc3339(),
                });
                out.push((key, info));
            }
            out
        };

        for (ptr, _info) in cancelled {
            let mut data = Map::new();
            data.insert("cancelledAt".to_owned(), Value::String(now.to_rfc3339()));
            for prefix in engine.lifecycle_namespace.prefixes() {
                let ev = build_task_lifecycle_event(
                    prefix,
                    "cancelled",
                    instance_name,
                    &ptr,
                    now,
                    data.clone(),
                );
                self.record_lifecycle_event(ev.clone());
                engine.event_bus.publish(ev);
            }
        }
    }

    pub fn snapshot(&self) -> TraceSnapshot {
        let guard = self.lock_inner();
        TraceSnapshot {
            started: guard.started_tasks.clone(),
            lifecycle_events: guard.lifecycle_events.clone(),
            task_traces: guard.task_traces.clone(),
        }
    }
}

fn next_sequence(counter: &mut u64) -> u64 {
    let seq = *counter;
    match counter.checked_add(1) {
        Some(next) => {
            *counter = next;
        }
        None => panic!("execution trace sequence counter overflow"),
    }
    seq
}
