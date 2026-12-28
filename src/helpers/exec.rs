use crate::ProgressPhase;
use crate::config::{
    CHECKPOINT_FORMAT_VERSION, Field, FieldSlot, empty_json_object, first_vec_mut, inspect_slot,
    pop_vec_front,
};
use crate::error::{RuntimeError, WorkflowError};
use crate::helpers::exec_helpers::{collect_failure_evidence, validate_helper_schema};
use crate::helpers::exec_steps::{ExecFrameCtx, StepFuture, StepSignal, exec_step_slice};
use crate::helpers::export::export_procedure_portable;
use crate::helpers::host::{EvidenceCollector, HostResources, HostTaskHandler, WaitObserver};
use crate::helpers::loader::ProcedureLoader;
use crate::helpers::model::{Procedure, ProcedureStep};
use crate::helpers::types::{
    Checkpoint, ContinuationFrame, DispatchState, ErrorCategory, FrameCursor, HelperFailure,
    PortableExportOutcome, ProcedureOutcome, RangeSpec,
};
use crate::model::{Workflow, WorkflowRef};
use crate::runtime::{ExecutionReport, WorkflowEngine};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone)]
pub struct HelperRuntime {
    pub engine: WorkflowEngine,
    pub loader: ProcedureLoader,
    native_tasks: BTreeMap<String, Arc<dyn HostTaskHandler>>,
    wait_observers: BTreeMap<String, Arc<dyn WaitObserver>>,
    evidence_collector: Option<Arc<dyn EvidenceCollector>>,
}

impl HelperRuntime {
    pub fn new(engine: WorkflowEngine) -> Self {
        Self {
            engine,
            loader: ProcedureLoader::new(),
            native_tasks: BTreeMap::new(),
            wait_observers: BTreeMap::new(),
            evidence_collector: None,
        }
    }

    pub fn with_loader(mut self, loader: ProcedureLoader) -> Self {
        self.loader = loader;
        self
    }

    pub fn register_task(
        mut self,
        name: impl Into<String>,
        handler: Arc<dyn HostTaskHandler>,
    ) -> Self {
        self.native_tasks.insert(name.into(), handler);
        self
    }

    pub fn register_observer(
        mut self,
        name: impl Into<String>,
        observer: Arc<dyn WaitObserver>,
    ) -> Self {
        self.wait_observers.insert(name.into(), observer);
        self
    }

    pub fn with_evidence_collector(mut self, collector: Arc<dyn EvidenceCollector>) -> Self {
        self.evidence_collector = Some(collector);
        self
    }

    pub fn native_tasks(&self) -> &BTreeMap<String, Arc<dyn HostTaskHandler>> {
        &self.native_tasks
    }

    pub fn wait_observers(&self) -> &BTreeMap<String, Arc<dyn WaitObserver>> {
        &self.wait_observers
    }

    pub async fn execute_standard(
        &self,
        workflow: &Workflow,
        input: Value,
    ) -> Result<ExecutionReport, RuntimeError> {
        self.engine.execute(workflow, input).await
    }

    pub fn export_portable(&self, procedure: &Procedure) -> PortableExportOutcome {
        export_procedure_portable(procedure, &self.loader)
    }

    pub async fn run_json(
        &self,
        procedure: &Procedure,
        input: Value,
        resources: &HostResources,
    ) -> ProcedureOutcome<Value> {
        self.run_observed(
            procedure,
            Ok(input),
            Field::Absent,
            resources,
            std::convert::identity,
        )
        .await
    }

    pub async fn run_typed<I: Serialize, O: DeserializeOwned>(
        &self,
        procedure: &Procedure,
        input: &I,
        resources: &HostResources,
    ) -> ProcedureOutcome<O> {
        self.run_observed(
            procedure,
            serde_json::to_value(input),
            Field::Absent,
            resources,
            |outcome| convert_outcome_typed(procedure, outcome),
        )
        .await
    }

    pub async fn run_range_json(
        &self,
        procedure: &Procedure,
        range: RangeSpec,
        input: Value,
        resources: &HostResources,
    ) -> ProcedureOutcome<Value> {
        self.run_observed(
            procedure,
            Ok(input),
            Field::Present(range),
            resources,
            std::convert::identity,
        )
        .await
    }

    pub async fn run_range_typed<I: Serialize, O: DeserializeOwned>(
        &self,
        procedure: &Procedure,
        range: RangeSpec,
        input: &I,
        resources: &HostResources,
    ) -> ProcedureOutcome<O> {
        self.run_observed(
            procedure,
            serde_json::to_value(input),
            Field::Present(range),
            resources,
            |outcome| convert_outcome_typed(procedure, outcome),
        )
        .await
    }

    async fn run_observed<O>(
        &self,
        procedure: &Procedure,
        input: serde_json::Result<Value>,
        range: Field<RangeSpec>,
        resources: &HostResources,
        decode: impl FnOnce(ProcedureOutcome<Value>) -> ProcedureOutcome<O>,
    ) -> ProcedureOutcome<O> {
        let scoped = resources.for_run();
        let resources = scoped.as_ref().unwrap_or(resources);
        let run = resources
            .progress
            .begin(ProgressPhase::Started, || (procedure.workflow_ref(), None));
        let raw = match input {
            Ok(value) => {
                self.run_procedure_internal(procedure, value, range, resources)
                    .await
            }
            Err(err) => ProcedureOutcome::Faulted {
                failure: make_root_failure(
                    procedure,
                    ErrorCategory::Validation,
                    DispatchState::NotStarted,
                    WorkflowError::validation(format!("typed input serialize error: {err}")),
                ),
                evidence: Vec::new(),
                started: Vec::new(),
            },
        };
        let outcome = decode(raw);
        run.finish(outcome_phase(&outcome));
        outcome
    }

    pub async fn resume_checkpoint_json(
        &self,
        checkpoint: Checkpoint,
        resources: &HostResources,
    ) -> ProcedureOutcome<Value> {
        self.resume_observed(checkpoint, resources, std::convert::identity)
            .await
    }

    async fn resume_observed<O>(
        &self,
        checkpoint: Checkpoint,
        resources: &HostResources,
        decode: impl FnOnce(ProcedureOutcome<Value>) -> ProcedureOutcome<O>,
    ) -> ProcedureOutcome<O> {
        let scoped = resources.for_run();
        let resources = scoped.as_ref().unwrap_or(resources);
        let run = resources.progress.begin(ProgressPhase::Resumed, || {
            (checkpoint.root_procedure.clone(), None)
        });
        let outcome = decode(self.resume_internal(checkpoint, resources).await);
        run.finish(outcome_phase(&outcome));
        outcome
    }

    async fn resume_internal(
        &self,
        checkpoint: Checkpoint,
        resources: &HostResources,
    ) -> ProcedureOutcome<Value> {
        let mut started = checkpoint.started;
        if checkpoint.format_version != CHECKPOINT_FORMAT_VERSION {
            return ProcedureOutcome::Faulted {
                failure: HelperFailure {
                    procedure: checkpoint.root_procedure,
                    source_file: None,
                    label: checkpoint.handoff_label,
                    step_path: "/".to_owned(),
                    iteration: None,
                    attempt: 1,
                    category: ErrorCategory::Validation,
                    dispatch_state: DispatchState::NotStarted,
                    underlying_error: WorkflowError::validation(format!(
                        "incompatible checkpoint format version {} (runtime expects {})",
                        checkpoint.format_version, CHECKPOINT_FORMAT_VERSION
                    )),
                    missing_inputs: Vec::new(),
                },
                evidence: Vec::new(),
                started,
            };
        }
        let mut frames = checkpoint.frames;
        let Field::Present(frame) = pop_vec_front(&mut frames) else {
            return ProcedureOutcome::Faulted {
                failure: HelperFailure {
                    procedure: checkpoint.root_procedure,
                    source_file: None,
                    label: checkpoint.handoff_label,
                    step_path: "/".to_owned(),
                    iteration: None,
                    attempt: 1,
                    category: ErrorCategory::Validation,
                    dispatch_state: DispatchState::NotStarted,
                    underlying_error: WorkflowError::validation("checkpoint has no frames"),
                    missing_inputs: Vec::new(),
                },
                evidence: Vec::new(),
                started,
            };
        };
        let root_ref = frame.procedure.clone();
        let root_proc =
            match self
                .loader
                .resolve(&root_ref.namespace, &root_ref.name, &root_ref.version)
            {
                Ok(p) => p,
                Err(err) => {
                    tracing::warn!(error = %err, "root procedure missing for checkpoint resume");
                    return ProcedureOutcome::Faulted {
                        failure: HelperFailure {
                            procedure: root_ref,
                            source_file: None,
                            label: checkpoint.handoff_label,
                            step_path: "/".to_owned(),
                            iteration: None,
                            attempt: 1,
                            category: ErrorCategory::Configuration,
                            dispatch_state: DispatchState::NotStarted,
                            underlying_error: WorkflowError::configuration(err.to_string()),
                            missing_inputs: Vec::new(),
                        },
                        evidence: Vec::new(),
                        started,
                    };
                }
            };
        let res = self
            .resume_frame(&root_proc, frame, frames, &mut started, resources)
            .await;
        self.finalize_root_outcome(&root_proc, res, started, resources)
            .await
    }

    pub async fn resume_checkpoint_typed<O: DeserializeOwned>(
        &self,
        checkpoint: Checkpoint,
        resources: &HostResources,
    ) -> ProcedureOutcome<O> {
        let root_ref = checkpoint.root_procedure.clone();
        self.resume_observed(checkpoint, resources, |raw| match self
            .loader
            .resolve(&root_ref.namespace, &root_ref.name, &root_ref.version)
        {
            Ok(proc) => convert_outcome_typed(&proc, raw),
            Err(err) => {
                tracing::warn!(error = %err, "procedure not found while decoding typed checkpoint");
                convert_outcome_by_ref(root_ref, raw)
            }
        }).await
    }

    async fn run_procedure_internal(
        &self,
        procedure: &Procedure,
        raw_input: Value,
        range: Field<RangeSpec>,
        resources: &HostResources,
    ) -> ProcedureOutcome<Value> {
        let mut started = Vec::new();
        let (start_idx, end_idx, effective_input) = match prepare_procedure_entry(
            procedure, raw_input, range,
        ) {
            Ok(entry) => entry,
            Err(failure) => {
                tracing::warn!(error = %failure.underlying_error, "procedure entry validation failed");
                return ProcedureOutcome::Faulted {
                    failure: *failure,
                    evidence: Vec::new(),
                    started,
                };
            }
        };
        let mut locals = BTreeMap::new();
        locals.insert("input".to_owned(), effective_input.clone());
        let mut current = effective_input;
        let mut cursor_stack = vec![FrameCursor::Seq {
            next_index: start_idx,
        }];
        let res = self
            .run_top_steps(
                procedure,
                &mut current,
                &mut locals,
                &mut cursor_stack,
                Vec::new(),
                end_idx,
                &mut started,
                resources,
            )
            .await;
        self.finalize_root_outcome(procedure, res, started, resources)
            .await
    }

    async fn finalize_root_outcome(
        &self,
        procedure: &Procedure,
        result: Result<StepSignal, Box<HelperFailure>>,
        started: Vec<String>,
        resources: &HostResources,
    ) -> ProcedureOutcome<Value> {
        let collector_slot = FieldSlot {
            inner: self.evidence_collector.clone(),
        };
        let collector = inspect_slot(&collector_slot);
        match result {
            Ok(StepSignal::Value(val)) | Ok(StepSignal::Return(val)) => {
                for schema in procedure.output_schema.iter() {
                    match validate_helper_schema(schema, &val) {
                        Ok(()) => {}
                        Err(err) => {
                            tracing::warn!(error = %err, "procedure output schema validation failed");
                            let failure = make_root_failure(
                                procedure,
                                ErrorCategory::Validation,
                                DispatchState::CompletedFailed,
                                err,
                            );
                            let evidence =
                                collect_failure_evidence(collector, &failure, resources).await;
                            return ProcedureOutcome::Faulted {
                                failure,
                                evidence,
                                started,
                            };
                        }
                    }
                }
                ProcedureOutcome::Completed {
                    value: val,
                    evidence: Vec::new(),
                    started,
                }
            }
            Ok(StepSignal::Break) | Ok(StepSignal::Continue) => ProcedureOutcome::Faulted {
                failure: make_root_failure(
                    procedure,
                    ErrorCategory::Validation,
                    DispatchState::CompletedFailed,
                    WorkflowError::validation("break/continue used outside a loop"),
                ),
                evidence: Vec::new(),
                started,
            },
            Ok(StepSignal::Suspended(mut checkpoint)) => {
                checkpoint.root_procedure = procedure.workflow_ref();
                checkpoint.started = started.clone();
                ProcedureOutcome::Suspended {
                    checkpoint,
                    evidence: Vec::new(),
                    started,
                }
            }
            Err(failure) => {
                tracing::warn!(error = %failure.underlying_error, "procedure faulted");
                let evidence = collect_failure_evidence(collector, &failure, resources).await;
                ProcedureOutcome::Faulted {
                    failure: *failure,
                    evidence,
                    started,
                }
            }
        }
    }

    pub fn resume_frame<'a>(
        &'a self,
        procedure: &'a Procedure,
        mut frame: ContinuationFrame,
        mut child_frames: Vec<ContinuationFrame>,
        started: &'a mut Vec<String>,
        resources: &'a HostResources,
    ) -> StepFuture<'a, Result<StepSignal, Box<HelperFailure>>> {
        Box::pin(async move {
            let mut cursor_stack = frame.cursor;
            let end_slot = FieldSlot {
                inner: frame.top_range_end,
            };
            let end_field = match inspect_slot(&end_slot) {
                Field::Present(end) => Field::Present(*end),
                Field::Absent => Field::Absent,
            };
            self.run_top_steps(
                procedure,
                &mut frame.current_input,
                &mut frame.locals,
                &mut cursor_stack,
                std::mem::take(&mut child_frames),
                end_field,
                started,
                resources,
            )
            .await
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_top_steps(
        &self,
        procedure: &Procedure,
        current: &mut Value,
        locals: &mut BTreeMap<String, Value>,
        resume_cursor: &mut Vec<FrameCursor>,
        child_frames: Vec<ContinuationFrame>,
        end_inclusive: Field<usize>,
        started: &mut Vec<String>,
        resources: &HostResources,
    ) -> Result<StepSignal, Box<HelperFailure>> {
        let limit = match end_inclusive {
            Field::Present(last) => last
                .checked_add(1)
                .ok_or_else(|| {
                    Box::new(make_root_failure(
                        procedure,
                        ErrorCategory::Validation,
                        DispatchState::NotStarted,
                        WorkflowError::runtime("range end overflow"),
                    ))
                })?
                .min(procedure.steps.len()),
            Field::Absent => procedure.steps.len(),
        };
        let end_opt = end_inclusive.into_slot().inner;
        let slice = &procedure.steps[..limit];
        let mut ctx = ExecFrameCtx {
            procedure,
            current,
            locals,
            started,
            resources,
            iteration: None,
            attempt: 1,
            top_range_end: end_opt,
        };
        let signal =
            exec_step_slice(self, slice, "/steps", resume_cursor, child_frames, &mut ctx).await?;
        match signal {
            StepSignal::Suspended(mut cp) => {
                if let Field::Present(top) = first_vec_mut(&mut cp.frames) {
                    top.top_range_end = end_opt;
                }
                Ok(StepSignal::Suspended(cp))
            }
            other => Ok(other),
        }
    }
}

fn prepare_procedure_entry(
    procedure: &Procedure,
    raw_input: Value,
    range: Field<RangeSpec>,
) -> Result<(usize, Field<usize>, Value), Box<HelperFailure>> {
    procedure.validate().map_err(|err| {
        Box::new(make_root_failure(
            procedure,
            ErrorCategory::Validation,
            DispatchState::NotStarted,
            WorkflowError::validation(err.to_string()),
        ))
    })?;
    match range {
        Field::Present(r) => {
            let (s, e) = procedure.resolve_range(&r).map_err(|err| {
                Box::new(make_root_failure(
                    procedure,
                    ErrorCategory::Validation,
                    DispatchState::NotStarted,
                    WorkflowError::validation(err.to_string()),
                ))
            })?;
            let merged = merge_input_overrides(raw_input, &r.input_overrides);
            check_required_inputs(&procedure.steps[s], &merged).map_err(|missing| {
                let mut failure = make_root_failure(
                    procedure,
                    ErrorCategory::Validation,
                    DispatchState::NotStarted,
                    WorkflowError::validation(format!(
                        "missing required inputs for range start: {}",
                        missing.join(", ")
                    )),
                );
                failure.label = procedure.steps[s].label.clone();
                failure.step_path = format!("/steps/{s}");
                failure.missing_inputs = missing;
                Box::new(failure)
            })?;
            Ok((s, Field::Present(e), merged))
        }
        Field::Absent => {
            for schema in procedure.input_schema.iter() {
                validate_helper_schema(schema, &raw_input).map_err(|err| {
                    Box::new(make_root_failure(
                        procedure,
                        ErrorCategory::Validation,
                        DispatchState::NotStarted,
                        err,
                    ))
                })?;
            }
            Ok((0, Field::Absent, raw_input))
        }
    }
}

fn merge_input_overrides(base: Value, overrides: &Map<String, Value>) -> Value {
    if overrides.is_empty() {
        return base;
    }
    let mut map = match base {
        Value::Object(existing) => existing,
        _ => match empty_json_object() {
            Value::Object(m) => m,
            _ => Map::new(),
        },
    };
    for (k, v) in overrides {
        map.insert(k.clone(), v.clone());
    }
    Value::Object(map)
}

fn check_required_inputs(step: &ProcedureStep, input: &Value) -> Result<(), Vec<String>> {
    if step.requires_inputs.is_empty() {
        return Ok(());
    }
    let mut missing = Vec::new();
    for req in &step.requires_inputs {
        let present = match input {
            Value::Object(map) => map.contains_key(req),
            _ => false,
        };
        if !present {
            missing.push(req.clone());
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(missing)
    }
}

fn make_root_failure(
    procedure: &Procedure,
    category: ErrorCategory,
    dispatch_state: DispatchState,
    underlying_error: WorkflowError,
) -> HelperFailure {
    HelperFailure {
        procedure: procedure.workflow_ref(),
        source_file: procedure.source_path.clone(),
        label: None,
        step_path: "/".to_owned(),
        iteration: None,
        attempt: 1,
        category,
        dispatch_state,
        underlying_error,
        missing_inputs: Vec::new(),
    }
}

fn convert_outcome_typed<O: DeserializeOwned>(
    procedure: &Procedure,
    outcome: ProcedureOutcome<Value>,
) -> ProcedureOutcome<O> {
    match outcome {
        ProcedureOutcome::Completed {
            value,
            evidence,
            started,
        } => match serde_json::from_value::<O>(value) {
            Ok(typed) => ProcedureOutcome::Completed {
                value: typed,
                evidence,
                started,
            },
            Err(err) => {
                tracing::warn!(error = %err, "typed helper output decode failed");
                ProcedureOutcome::Faulted {
                    failure: make_root_failure(
                        procedure,
                        ErrorCategory::Validation,
                        DispatchState::CompletedFailed,
                        WorkflowError::validation(format!("typed output deserialize error: {err}")),
                    ),
                    evidence,
                    started,
                }
            }
        },
        ProcedureOutcome::Suspended {
            checkpoint,
            evidence,
            started,
        } => ProcedureOutcome::Suspended {
            checkpoint,
            evidence,
            started,
        },
        ProcedureOutcome::Faulted {
            failure,
            evidence,
            started,
        } => ProcedureOutcome::Faulted {
            failure,
            evidence,
            started,
        },
    }
}

fn convert_outcome_by_ref<O: DeserializeOwned>(
    root_ref: WorkflowRef,
    outcome: ProcedureOutcome<Value>,
) -> ProcedureOutcome<O> {
    match outcome {
        ProcedureOutcome::Completed {
            value,
            evidence,
            started,
        } => match serde_json::from_value::<O>(value) {
            Ok(typed) => ProcedureOutcome::Completed {
                value: typed,
                evidence,
                started,
            },
            Err(err) => {
                tracing::warn!(error = %err, "typed checkpoint output decode failed");
                ProcedureOutcome::Faulted {
                    failure: HelperFailure {
                        procedure: root_ref,
                        source_file: None,
                        label: None,
                        step_path: "/output".to_owned(),
                        iteration: None,
                        attempt: 1,
                        category: ErrorCategory::Validation,
                        dispatch_state: DispatchState::CompletedFailed,
                        underlying_error: WorkflowError::validation(err.to_string()),
                        missing_inputs: Vec::new(),
                    },
                    evidence,
                    started,
                }
            }
        },
        ProcedureOutcome::Suspended {
            checkpoint,
            evidence,
            started,
        } => ProcedureOutcome::Suspended {
            checkpoint,
            evidence,
            started,
        },
        ProcedureOutcome::Faulted {
            failure,
            evidence,
            started,
        } => ProcedureOutcome::Faulted {
            failure,
            evidence,
            started,
        },
    }
}

fn outcome_phase<T>(outcome: &ProcedureOutcome<T>) -> ProgressPhase {
    match outcome {
        ProcedureOutcome::Completed { .. } => ProgressPhase::Completed,
        ProcedureOutcome::Suspended { .. } => ProgressPhase::Suspended,
        ProcedureOutcome::Faulted { .. } => ProgressPhase::Faulted,
    }
}
