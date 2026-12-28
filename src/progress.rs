//! Optional live progress for an embedding application. Events carry structural
//! metadata only. The execution result remains the source of outputs and errors.
//!
//! Attach a callback to [`ExecutionControl`](crate::ExecutionControl) for standard
//! workflows or to `helpers::HostResources` for helper procedures. A bounded
//! channel lets the host choose how to handle a slow consumer.
//!
//! ```
//! use open_workflow::{ExecutionControl, ProgressEvent, WorkflowEngine, Workflow};
//!
//! async fn run(workflow: &Workflow, tx: tokio::sync::mpsc::Sender<ProgressEvent>) {
//!     let control = ExecutionControl::new().with_progress_observer(move |event| {
//!         // This consumer intentionally drops updates when the channel fills.
//!         let _ = tx.try_send(event);
//!     });
//!     let report = WorkflowEngine::new()
//!         .execute_with_control(workflow, serde_json::Value::Null, control)
//!         .await.unwrap();
//!     println!("{}: {:?}", report.workflow_id, report.status);
//! }
//! ```
//!
//! Events are serialized per execution, even for parallel branches. Callbacks run
//! inline and must return promptly. With panic unwinding, a callback panic
//! disables delivery for its execution. A terminal run transition closes the
//! stream, including any outstanding steps in aborted fork branches.
use crate::WorkflowRef;
use crate::model::TaskKind;
use serde::{Deserialize, Serialize};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// A lifecycle transition. A dropped future is interrupted, which says nothing
/// about side effects that may already have reached an external service.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProgressPhase {
    Started,
    Resumed,
    Completed,
    Suspended,
    Faulted,
    Cancelled,
    Interrupted,
}

/// The kind of step, independent of user-supplied names and arguments.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Operation {
    Call,
    Do,
    Emit,
    For,
    Fork,
    Listen,
    Raise,
    Run,
    Set,
    Switch,
    Try,
    Wait,
    CallNative,
    CallChild,
    Return,
    Match,
    WaitAny,
    While,
    ForEach,
    Break,
    Continue,
    Handoff,
    Retry,
}

impl From<&TaskKind> for Operation {
    fn from(kind: &TaskKind) -> Self {
        match kind {
            TaskKind::Call(_) => Self::Call,
            TaskKind::Do(_) => Self::Do,
            TaskKind::Emit(_) => Self::Emit,
            TaskKind::For(_) => Self::For,
            TaskKind::Fork(_) => Self::Fork,
            TaskKind::Listen(_) => Self::Listen,
            TaskKind::Raise(_) => Self::Raise,
            TaskKind::Run(_) => Self::Run,
            TaskKind::Set(_) => Self::Set,
            TaskKind::Switch(_) => Self::Switch,
            TaskKind::Try(_) => Self::Try,
            TaskKind::Wait(_) => Self::Wait,
        }
    }
}

/// A step within its owning definition. Iterations are zero-based, attempts one-based.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StepProgress {
    pub step_path: String,
    pub label: Option<String>,
    pub operation: Operation,
    /// Registered handler name for a native helper call, including native matches.
    pub native_task: Option<String>,
    pub iteration: Option<usize>,
    pub attempt: u64,
    pub branch: Option<String>,
}

/// One transition for an execution (`step == None`) or a step within it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProgressEvent {
    /// Fresh per invocation, including a checkpoint resume. For standard workflows
    /// this is the same ID as in the final execution report.
    pub execution_id: String,
    /// Set for a standard subworkflow, which has its own execution and sequence.
    pub parent_execution_id: Option<String>,
    /// Strictly increasing within this execution, starting at one.
    pub sequence: u64,
    /// Sequence of the opening event for this particular step or run.
    pub started_sequence: u64,
    /// Monotonic wall time since the start of this invocation.
    pub elapsed_ms: u64,
    pub workflow: WorkflowRef,
    pub phase: ProgressPhase,
    pub step: Option<StepProgress>,
}

#[derive(Clone)]
pub(crate) struct Observer(Arc<dyn Fn(ProgressEvent) + Send + Sync>);

impl std::fmt::Debug for Observer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProgressObserver")
    }
}

impl Observer {
    pub(crate) fn new(f: impl Fn(ProgressEvent) + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }
}

struct Stream {
    observer: Observer,
    id: String,
    parent: Option<String>,
    start: Instant,
    // Serializes delivery across fork branches. Never holds an engine or trace lock.
    sequence: Mutex<Option<u64>>,
}

#[derive(Clone, Default)]
pub(crate) struct Progress(Option<Arc<Stream>>);

impl Progress {
    pub(crate) fn new(observer: Observer, id: String, parent: Option<String>) -> Self {
        Self(Some(Arc::new(Stream {
            observer,
            id,
            parent,
            start: Instant::now(),
            sequence: Mutex::new(Some(0)),
        })))
    }

    pub(crate) fn begin(
        &self,
        phase: ProgressPhase,
        definition: impl FnOnce() -> (WorkflowRef, Option<StepProgress>),
    ) -> Guard {
        let span = self.0.as_ref().and_then(|stream| {
            let (workflow, step) = definition();
            let mut span = Span {
                stream: stream.clone(),
                workflow,
                step,
                started: 0,
            };
            span.started = span.emit(phase, false)?;
            Some(Box::new(span))
        });
        Guard(span)
    }
}

struct Span {
    stream: Arc<Stream>,
    workflow: WorkflowRef,
    step: Option<StepProgress>,
    started: u64,
}

impl Span {
    fn emit(&self, phase: ProgressPhase, finish: bool) -> Option<u64> {
        let stream = &self.stream;
        let mut next = stream.sequence.lock().ok()?;
        let sequence = next.as_ref()?.checked_add(1)?;
        let event = ProgressEvent {
            execution_id: stream.id.clone(),
            parent_execution_id: stream.parent.clone(),
            sequence,
            started_sequence: if self.started == 0 {
                sequence
            } else {
                self.started
            },
            elapsed_ms: stream.start.elapsed().as_millis().min(u64::MAX as u128) as u64,
            workflow: self.workflow.clone(),
            phase,
            step: self.step.clone(),
        };
        *next = (!finish || self.step.is_some()).then_some(sequence);
        if catch_unwind(AssertUnwindSafe(|| (stream.observer.0)(event))).is_err() {
            *next = None;
            tracing::warn!("progress observer panicked, disabling it for this execution");
        }
        Some(sequence)
    }
}

// Keep the cost of an inactive guard to one pointer in recursive futures.
pub(crate) struct Guard(Option<Box<Span>>);

impl Guard {
    pub(crate) fn finish(mut self, phase: ProgressPhase) {
        if let Some(span) = self.0.take() {
            span.emit(phase, true);
        }
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(span) = self.0.take() {
            span.emit(ProgressPhase::Interrupted, true);
        }
    }
}
