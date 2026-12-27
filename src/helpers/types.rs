use crate::config::{CHECKPOINT_FORMAT_VERSION, DEFAULT_RETRY_HANDOFF_CONSUMED};
use crate::error::WorkflowError;
use crate::model::{Workflow, WorkflowRef};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCategory {
    Validation,
    Transient,
    Transport,
    Timeout,
    Postcondition,
    UnmatchedVariant,
    EffectUncertain,
    Host,
    Workflow,
    Configuration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchState {
    NotStarted,
    DispatchedUncertain,
    CompletedFailed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HelperFailure {
    pub procedure: WorkflowRef,
    pub source_file: Option<PathBuf>,
    pub label: Option<String>,
    pub step_path: String,
    pub iteration: Option<usize>,
    pub attempt: u64,
    pub category: ErrorCategory,
    pub dispatch_state: DispatchState,
    pub underlying_error: WorkflowError,
    pub missing_inputs: Vec<String>,
}

impl fmt::Display for HelperFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "helper failure in {} at {} ({:?}/{:?}): {}",
            self.procedure.qualified_name(),
            self.step_path,
            self.category,
            self.dispatch_state,
            self.underlying_error
        )
    }
}

impl std::error::Error for HelperFailure {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvidenceItem {
    pub procedure: String,
    pub label: Option<String>,
    pub step_path: String,
    pub kind: String,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ProcedureOutcome<T> {
    Completed {
        value: T,
        evidence: Vec<EvidenceItem>,
        started: Vec<String>,
    },
    Suspended {
        checkpoint: Checkpoint,
        evidence: Vec<EvidenceItem>,
        started: Vec<String>,
    },
    Faulted {
        failure: HelperFailure,
        evidence: Vec<EvidenceItem>,
        started: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum FieldLookup {
    Present(Value),
    Absent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StepSelector {
    Label(String),
    Index(usize),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeSpec {
    pub from: StepSelector,
    pub to: StepSelector,
    pub input_overrides: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    #[serde(default = "default_checkpoint_format_version")]
    pub format_version: u32,
    pub id: String,
    pub root_procedure: WorkflowRef,
    pub handoff_label: Option<String>,
    pub handoff_payload: Value,
    /// Present only on an explicit observation checkpoint. Resume repeats the leaf.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<Box<HelperFailure>>,
    pub frames: Vec<ContinuationFrame>,
    pub started: Vec<String>,
}

fn default_checkpoint_format_version() -> u32 {
    CHECKPOINT_FORMAT_VERSION
}

fn default_handoff_consumed() -> bool {
    DEFAULT_RETRY_HANDOFF_CONSUMED
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContinuationFrame {
    pub procedure: WorkflowRef,
    pub current_input: Value,
    pub locals: BTreeMap<String, Value>,
    pub cursor: Vec<FrameCursor>,
    pub top_range_end: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FrameCursor {
    Seq {
        next_index: usize,
    },
    MatchBranch {
        branch_index: usize,
        matched_value: Value,
        next_index: usize,
    },
    WhileLoop {
        iteration: usize,
        collected: Vec<Value>,
        next_body_index: usize,
        saved_locals: BTreeMap<String, Value>,
    },
    ForEachLoop {
        items: Vec<Value>,
        item_index: usize,
        collected: Vec<Value>,
        next_body_index: usize,
        saved_locals: BTreeMap<String, Value>,
    },
    RetryBlock {
        attempt: u64,
        next_body_index: usize,
        #[serde(default = "default_handoff_consumed")]
        handoff_consumed: bool,
    },
    ChildCall {
        bind_as: Option<String>,
        postcondition: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum PortableExportOutcome {
    Executable {
        workflow: Workflow,
        yaml: String,
        child_workflows: Vec<Workflow>,
    },
    NonPortable {
        diagnostics: Vec<HostDependency>,
        diagnostic_outline: Workflow,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportCallSite {
    pub procedure: WorkflowRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_file: Option<PathBuf>,
    pub step_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostDependency {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub procedure: Option<WorkflowRef>,
    pub source_file: Option<PathBuf>,
    pub step_path: String,
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_site: Option<ExportCallSite>,
    pub capability: String,
    pub reason: String,
}
