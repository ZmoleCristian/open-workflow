use crate::config::{DEFAULT_MAX_LOOP_ITERATIONS, Field};
use crate::error::RuntimeError;
use crate::helpers::types::{ErrorCategory, RangeSpec, StepSelector};
use crate::model::{Document, WorkflowRef};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Procedure {
    pub document: Document,
    pub source_path: Option<PathBuf>,
    pub input_schema: Option<Value>,
    pub output_schema: Option<Value>,
    pub steps: Vec<ProcedureStep>,
}

impl Procedure {
    pub fn workflow_ref(&self) -> WorkflowRef {
        WorkflowRef {
            namespace: self.document.namespace.clone(),
            name: self.document.name.clone(),
            version: self.document.version.clone(),
        }
    }

    pub fn validate(&self) -> Result<(), RuntimeError> {
        if self.steps.is_empty() {
            return Err(RuntimeError::Validation {
                message: format!(
                    "procedure '{}' must contain at least one step",
                    self.workflow_ref().qualified_name()
                ),
            });
        }
        let mut labels = HashSet::new();
        validate_step_labels(&self.steps, &mut labels)?;
        Ok(())
    }

    pub fn resolve_range(&self, range: &RangeSpec) -> Result<(usize, usize), RuntimeError> {
        let start = resolve_top_selector(&self.steps, &range.from)?;
        let end = resolve_top_selector(&self.steps, &range.to)?;
        if start > end {
            return Err(RuntimeError::Validation {
                message: format!(
                    "invalid range in '{}': start index {start} is after end index {end}",
                    self.workflow_ref().qualified_name()
                ),
            });
        }
        Ok((start, end))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcedureStep {
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub bind_as: Option<String>,
    #[serde(default)]
    pub requires_inputs: Vec<String>,
    #[serde(default)]
    pub postcondition: Option<String>,
    #[serde(flatten)]
    pub kind: StepKind,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum StepKind {
    CallNative {
        task: String,
        #[serde(default)]
        with: Value,
    },
    CallChild {
        namespace: String,
        name: String,
        #[serde(default = "default_latest_version")]
        version: String,
        #[serde(default)]
        input: Value,
    },
    Set {
        value: Value,
    },
    Return {
        value: Value,
    },
    Match {
        discriminant: MatchDiscriminant,
        #[serde(default)]
        matched_as: Option<String>,
        branches: Vec<MatchBranch>,
        #[serde(default)]
        default: Option<Vec<ProcedureStep>>,
    },
    WaitAny {
        alternatives: Vec<WaitAlternative>,
        timeout_ms: u64,
        #[serde(default)]
        poll_interval_ms: Option<u64>,
        #[serde(default)]
        fallback: Option<Value>,
    },
    While {
        condition: String,
        #[serde(default = "default_loop_cap")]
        max_iterations: usize,
        #[serde(default)]
        deadline_ms: Option<u64>,
        #[serde(default)]
        collect: Option<String>,
        #[serde(default)]
        collect_as: Option<String>,
        body: Vec<ProcedureStep>,
    },
    ForEach {
        in_expr: String,
        item_as: String,
        #[serde(default)]
        index_as: Option<String>,
        #[serde(default)]
        collect: Option<String>,
        #[serde(default)]
        collect_as: Option<String>,
        body: Vec<ProcedureStep>,
    },
    Break,
    Continue,
    Handoff {
        payload: Value,
    },
    Retry {
        policy: RetrySpec,
        body: Vec<ProcedureStep>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum MatchDiscriminant {
    Expression {
        expr: String,
        #[serde(default)]
        tag_field: Option<String>,
    },
    NativeTask {
        task: String,
        #[serde(default)]
        with: Value,
        #[serde(default)]
        tag_field: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MatchBranch {
    pub when_variant: String,
    pub steps: Vec<ProcedureStep>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WaitAlternative {
    pub name: String,
    pub observer: String,
    #[serde(default)]
    pub with: Value,
    #[serde(default)]
    pub event_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetrySpec {
    pub max_attempts: u64,
    pub delay_ms: u64,
    pub retry_on: Vec<ErrorCategory>,
}

fn default_latest_version() -> String {
    "latest".to_owned()
}

fn default_loop_cap() -> usize {
    DEFAULT_MAX_LOOP_ITERATIONS
}

fn validate_step_labels(
    steps: &[ProcedureStep],
    seen: &mut HashSet<String>,
) -> Result<(), RuntimeError> {
    for step in steps {
        for label in step.label.iter() {
            if label.is_empty() {
                return Err(RuntimeError::Validation {
                    message: "step label cannot be empty".to_owned(),
                });
            }
            if !seen.insert(label.clone()) {
                return Err(RuntimeError::Validation {
                    message: format!("duplicate step label '{label}'"),
                });
            }
        }
        match &step.kind {
            StepKind::Match {
                branches, default, ..
            } => {
                for b in branches {
                    validate_step_labels(&b.steps, seen)?;
                }
                for d in default.iter() {
                    validate_step_labels(d, seen)?;
                }
            }
            StepKind::While { body, .. }
            | StepKind::ForEach { body, .. }
            | StepKind::Retry { body, .. } => {
                validate_step_labels(body, seen)?;
            }
            StepKind::CallNative { .. }
            | StepKind::CallChild { .. }
            | StepKind::Set { .. }
            | StepKind::Return { .. }
            | StepKind::WaitAny { .. }
            | StepKind::Break
            | StepKind::Continue
            | StepKind::Handoff { .. } => {}
        }
    }
    Ok(())
}

fn resolve_top_selector(
    steps: &[ProcedureStep],
    selector: &StepSelector,
) -> Result<usize, RuntimeError> {
    match selector {
        StepSelector::Index(idx) => {
            if *idx >= steps.len() {
                return Err(RuntimeError::Validation {
                    message: format!(
                        "range index {idx} out of bounds (procedure has {} top-level steps)",
                        steps.len()
                    ),
                });
            }
            Ok(*idx)
        }
        StepSelector::Label(wanted) => {
            for (idx, step) in steps.iter().enumerate() {
                for lbl in step.label.iter() {
                    if lbl == wanted {
                        return Ok(idx);
                    }
                }
            }
            Err(RuntimeError::Validation {
                message: format!("unknown top-level range label '{wanted}'"),
            })
        }
    }
}

pub fn parse_procedure_yaml(
    yaml: &str,
    source_path: Field<PathBuf>,
) -> Result<Procedure, RuntimeError> {
    let mut proc: Procedure = serde_yaml_ng::from_str(yaml)?;
    proc.source_path = source_path.into_slot().inner;
    proc.validate()?;
    Ok(proc)
}

pub fn parse_procedure_json(
    json: &str,
    source_path: Field<PathBuf>,
) -> Result<Procedure, RuntimeError> {
    let mut proc: Procedure = serde_json::from_str(json)?;
    proc.source_path = source_path.into_slot().inner;
    proc.validate()?;
    Ok(proc)
}
