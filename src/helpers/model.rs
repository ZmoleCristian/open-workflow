use crate::config::{DEFAULT_MAX_LOOP_ITERATIONS, Field};
use crate::error::RuntimeError;
use crate::helpers::types::{ErrorCategory, RangeSpec, StepSelector};
use crate::model::{Document, WorkflowRef};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    /// On a failed observation, suspend at this step for explicit resume.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub checkpoint_on_error: bool,
    #[serde(flatten)]
    pub kind: StepKind,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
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
        initial_delay_ms: u64,
        #[serde(default)]
        stable_for_ms: u64,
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
    Break {},
    Continue {},
    Handoff {
        payload: Value,
    },
    Retry {
        policy: RetrySpec,
        body: Vec<ProcedureStep>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
pub struct MatchBranch {
    pub when_variant: String,
    pub steps: Vec<ProcedureStep>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WaitAlternative {
    pub name: String,
    pub observer: String,
    #[serde(default)]
    pub with: Value,
    #[serde(default)]
    pub event_type: Option<String>,
    /// Overrides the step stability window, including zero for an immediate match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stable_for_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
        if step.checkpoint_on_error
            && !matches!(
                step.kind,
                StepKind::WaitAny { .. } | StepKind::CallNative { .. }
            )
        {
            return Err(RuntimeError::Validation {
                message: "checkpoint_on_error requires wait_any or an observation task".into(),
            });
        }
        if let StepKind::WaitAny {
            alternatives,
            stable_for_ms,
            initial_delay_ms,
            timeout_ms,
            ..
        } = &step.kind
        {
            let mut names = HashSet::new();
            if alternatives.is_empty() || initial_delay_ms > timeout_ms {
                return Err(RuntimeError::Validation {
                    message: "wait_any needs alternatives and initial_delay_ms <= timeout_ms"
                        .into(),
                });
            }
            for alt in alternatives {
                if alt.name.is_empty()
                    || !names.insert(&alt.name)
                    || (alt.observer.is_empty() && alt.event_type.is_none())
                {
                    return Err(RuntimeError::Validation {
                        message:
                            "wait_any needs unique nonempty names and an observer or event_type"
                                .into(),
                    });
                }
                if alt.event_type.is_some()
                    && (step.checkpoint_on_error || alt.stable_for_ms.is_some())
                {
                    return Err(RuntimeError::Validation { message: "event alternatives cannot be checkpointed or have their own stability window".into() });
                }
                if !alt.observer.is_empty()
                    && alt.stable_for_ms.unwrap_or(*stable_for_ms) > timeout_ms - initial_delay_ms
                {
                    return Err(RuntimeError::Validation {
                        message: format!(
                            "wait_any alternative '{}' cannot stabilize within timeout_ms",
                            alt.name
                        ),
                    });
                }
            }
        }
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
            | StepKind::Break {}
            | StepKind::Continue {}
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

impl From<&StepKind> for crate::Operation {
    fn from(kind: &StepKind) -> Self {
        match kind {
            StepKind::CallNative { .. } => Self::CallNative,
            StepKind::CallChild { .. } => Self::CallChild,
            StepKind::Set { .. } => Self::Set,
            StepKind::Return { .. } => Self::Return,
            StepKind::Match { .. } => Self::Match,
            StepKind::WaitAny { .. } => Self::WaitAny,
            StepKind::While { .. } => Self::While,
            StepKind::ForEach { .. } => Self::ForEach,
            StepKind::Break {} => Self::Break,
            StepKind::Continue {} => Self::Continue,
            StepKind::Handoff { .. } => Self::Handoff,
            StepKind::Retry { .. } => Self::Retry,
        }
    }
}
