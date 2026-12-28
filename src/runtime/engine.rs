use crate::config::{Field, FieldSlot, inspect_slot};
use crate::error::{RuntimeError, WorkflowError};
use crate::expression::{EvalScope, evaluate_bool_expression};
use crate::model::{FlowDirective, NamedTask, Task, TaskKind, Workflow};
use crate::runtime::call_exec::execute_call_task;
use crate::runtime::capabilities::validate_workflow_capabilities;
use crate::runtime::context::{
    ExecState, apply_data_transform, finalize_task_output_and_export, prepare_task_input,
    resolve_timeout_ref, resolve_workflow_timeout, task_descriptor, task_pointer, validate_schema,
    wait_until_cancelled,
};
use crate::runtime::extensions::{run_extension_tasks, select_matching_extensions};
use crate::runtime::listen_exec::execute_listen_task;
use crate::runtime::run_exec::execute_run_task;
use crate::runtime::state::{ExecutionControl, ExecutionReport, StatusPhase, WorkflowEngine};
use crate::runtime::task_exec::{
    execute_emit_task, execute_for_task, execute_fork_task, execute_raise_task, execute_set_task,
    execute_switch_task, execute_wait_task,
};
use crate::runtime::try_exec::execute_try_task;
use crate::transport::ResolvedAuth;
use crate::{ProgressPhase, StepProgress};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

pub type EngineFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub struct TaskListOutcome {
    pub output: Value,
    pub ended_workflow: bool,
    pub exited_scope: bool,
}

pub struct TaskFlowOutcome {
    pub output: Value,
    pub directive: Field<FlowDirective>,
}

pub struct NamedTaskOutcome {
    pub output: Value,
    pub directive: FlowDirective,
    pub skipped: bool,
}

impl WorkflowEngine {
    pub async fn execute(
        &self,
        workflow: &Workflow,
        input: Value,
    ) -> Result<ExecutionReport, RuntimeError> {
        self.execute_with_control(workflow, input, ExecutionControl::new())
            .await
    }

    pub async fn execute_with_control(
        &self,
        workflow: &Workflow,
        input: Value,
        control: ExecutionControl,
    ) -> Result<ExecutionReport, RuntimeError> {
        execute_workflow_internal(self, workflow.clone(), input, 0, control).await
    }
}

pub fn execute_subworkflow_boxed(
    engine: WorkflowEngine,
    workflow: Workflow,
    input: Value,
    subflow_depth: usize,
    control: ExecutionControl,
) -> EngineFuture<'static, Result<ExecutionReport, WorkflowError>> {
    Box::pin(async move {
        execute_workflow_internal(&engine, workflow, input, subflow_depth, control)
            .await
            .map_err(|err| err.into_workflow_error("/"))
    })
}

async fn execute_workflow_internal(
    engine: &WorkflowEngine,
    workflow: Workflow,
    raw_input: Value,
    subflow_depth: usize,
    control: ExecutionControl,
) -> Result<ExecutionReport, RuntimeError> {
    let started_at = engine.clock.now();
    let mut state = ExecState::new(
        workflow,
        raw_input.clone(),
        started_at,
        subflow_depth,
        control,
    );
    let run = state.progress.begin(ProgressPhase::Started, || {
        (state.workflow.workflow_ref(), None)
    });
    state.emit_wf_started(engine);

    let result = run_workflow_pipeline(engine, &mut state, raw_input).await;
    match result {
        Ok(output) => {
            state.emit_wf_completed(engine);
            run.finish(ProgressPhase::Completed);
            let snap = state.trace.snapshot();
            Ok(ExecutionReport {
                workflow_id: state.workflow_id,
                status: StatusPhase::Completed,
                output: Some(output),
                error: None,
                started: snap.started,
                context: state.context,
                lifecycle_events: snap.lifecycle_events,
                task_traces: snap.task_traces,
            })
        }
        Err(fault) => {
            tracing::warn!(error = %fault, workflow_id = %state.workflow_id, "workflow execution did not complete");
            let phase = if fault
                .detail
                .iter()
                .any(|d| d.contains("workflow execution cancelled"))
            {
                state.emit_wf_cancelled_if_absent(engine);
                run.finish(ProgressPhase::Cancelled);
                StatusPhase::Cancelled
            } else {
                state.emit_wf_faulted(engine, &fault);
                run.finish(ProgressPhase::Faulted);
                StatusPhase::Faulted
            };
            let snap = state.trace.snapshot();
            Ok(ExecutionReport {
                workflow_id: state.workflow_id,
                status: phase,
                output: None,
                error: Some(fault),
                started: snap.started,
                context: state.context,
                lifecycle_events: snap.lifecycle_events,
                task_traces: snap.task_traces,
            })
        }
    }
}

async fn run_workflow_pipeline(
    engine: &WorkflowEngine,
    state: &mut ExecState,
    raw_input: Value,
) -> Result<Value, WorkflowError> {
    if !state
        .workflow
        .evaluate
        .language
        .trim()
        .eq_ignore_ascii_case("jq")
    {
        return Err(WorkflowError::configuration(format!(
            "unsupported expression language '{}' (only 'jq' is supported)",
            state.workflow.evaluate.language
        ))
        .with_instance("/evaluate/language"));
    }
    validate_workflow_capabilities(&state.workflow)?;
    let base_scope = state.build_base_scope(engine);
    let mut transformed_input = raw_input.clone();
    let input_spec = state.workflow.input.clone();
    for spec in input_spec.iter() {
        for schema in spec.schema.iter() {
            validate_schema(schema, &raw_input, state, engine, &raw_input, &base_scope)
                .await
                .map_err(|err| ensure_instance(err, "/input"))?;
        }
        for from_expr in spec.from.iter() {
            transformed_input = apply_data_transform(from_expr, &raw_input, &base_scope)
                .map_err(|err| ensure_instance(err, "/input"))?;
        }
    }
    state.context = transformed_input.clone();

    let wf_timeout = resolve_workflow_timeout(state, &transformed_input, &base_scope)?;
    let list_outcome = run_guarded_task_list(wf_timeout, transformed_input, state, engine).await?;

    let mut final_output = list_outcome.output;
    let output_scope = state.scope_with_context(engine);
    let output_spec = state.workflow.output.clone();
    for spec in output_spec.iter() {
        for as_expr in spec.r#as.iter() {
            final_output = apply_data_transform(as_expr, &final_output, &output_scope)
                .map_err(|err| ensure_instance(err, "/output"))?;
        }
        for schema in spec.schema.iter() {
            validate_schema(
                schema,
                &final_output,
                state,
                engine,
                &final_output,
                &output_scope,
            )
            .await
            .map_err(|err| ensure_instance(err, "/output"))?;
        }
    }
    Ok(final_output)
}

async fn run_guarded_task_list(
    wf_timeout: Field<std::time::Duration>,
    transformed_input: Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskListOutcome, WorkflowError> {
    let tasks = state.workflow.do_tasks.clone();
    let mut cancel_rx = state.cancel_watch();
    match wf_timeout {
        Field::Present(dur) => {
            let fut = execute_task_list(&tasks, "/do", transformed_input, state, engine);
            tokio::select! {
                res = fut => res,
                () = wait_until_cancelled(&mut cancel_rx) => {
                    Err(WorkflowError::runtime("workflow execution cancelled").with_instance("/"))
                }
                () = engine.clock.sleep(dur) => {
                    Err(WorkflowError::timeout("workflow execution timed out").with_instance("/"))
                }
            }
        }
        Field::Absent => {
            let fut = execute_task_list(&tasks, "/do", transformed_input, state, engine);
            tokio::select! {
                res = fut => res,
                () = wait_until_cancelled(&mut cancel_rx) => {
                    Err(WorkflowError::runtime("workflow execution cancelled").with_instance("/"))
                }
            }
        }
    }
}

pub fn execute_task_list_boxed<'a>(
    tasks: &'a [NamedTask],
    pointer_prefix: &'a str,
    initial_input: Value,
    state: &'a mut ExecState,
    engine: &'a WorkflowEngine,
) -> EngineFuture<'a, Result<TaskListOutcome, WorkflowError>> {
    Box::pin(execute_task_list(
        tasks,
        pointer_prefix,
        initial_input,
        state,
        engine,
    ))
}

pub async fn execute_task_list(
    tasks: &[NamedTask],
    pointer_prefix: &str,
    initial_input: Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskListOutcome, WorkflowError> {
    if tasks.is_empty() {
        return Ok(TaskListOutcome {
            output: initial_input,
            ended_workflow: false,
            exited_scope: false,
        });
    }
    let mut name_to_index: BTreeMap<String, usize> = BTreeMap::new();
    for (idx, item) in tasks.iter().enumerate() {
        name_to_index.insert(item.name.clone(), idx);
    }

    let mut current_idx: usize = 0;
    let mut current_data = initial_input;
    while current_idx < tasks.len() {
        state.check_control(engine).await?;
        let item = &tasks[current_idx];
        let ptr = task_pointer(pointer_prefix, current_idx, &item.name);
        let outcome =
            execute_named_task(&item.name, &item.task, &ptr, current_data, state, engine).await?;
        current_data = outcome.output;
        if outcome.skipped {
            current_idx = current_idx
                .checked_add(1)
                .ok_or_else(|| WorkflowError::runtime("task index overflow"))?;
            continue;
        }
        match outcome.directive {
            FlowDirective::Continue => {
                current_idx = current_idx
                    .checked_add(1)
                    .ok_or_else(|| WorkflowError::runtime("task index overflow"))?;
            }
            FlowDirective::Exit => {
                return Ok(TaskListOutcome {
                    output: current_data,
                    ended_workflow: false,
                    exited_scope: true,
                });
            }
            FlowDirective::End => {
                return Ok(TaskListOutcome {
                    output: current_data,
                    ended_workflow: true,
                    exited_scope: false,
                });
            }
            FlowDirective::Task(target_name) => {
                let Some(next_idx) = name_to_index.get(&target_name) else {
                    return Err(WorkflowError::configuration(format!(
                        "flow directive target '{target_name}' not found in scope"
                    ))
                    .with_instance(&ptr));
                };
                current_idx = *next_idx;
            }
        }
    }
    Ok(TaskListOutcome {
        output: current_data,
        ended_workflow: false,
        exited_scope: false,
    })
}

pub fn execute_named_task_boxed<'a>(
    name: &'a str,
    task: &'a Task,
    pointer: &'a str,
    raw_input: Value,
    state: &'a mut ExecState,
    engine: &'a WorkflowEngine,
) -> EngineFuture<'a, Result<NamedTaskOutcome, WorkflowError>> {
    Box::pin(execute_named_task(
        name, task, pointer, raw_input, state, engine,
    ))
}

pub fn execute_inline_task_boxed<'a>(
    name: &'a str,
    task: &'a Task,
    pointer: &'a str,
    raw_input: Value,
    state: &'a mut ExecState,
    engine: &'a WorkflowEngine,
) -> EngineFuture<'a, Result<Value, WorkflowError>> {
    Box::pin(async move {
        let outcome = execute_named_task(name, task, pointer, raw_input, state, engine).await?;
        Ok(outcome.output)
    })
}

pub async fn execute_named_task(
    name: &str,
    task: &Task,
    pointer: &str,
    raw_input: Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<NamedTaskOutcome, WorkflowError> {
    state.next_step(engine.max_steps)?;
    let started_at = engine.clock.now();
    let pre_desc = task_descriptor(name, pointer, task, &raw_input, Field::Absent, started_at);
    let pre_scope = state
        .scope_with_context(engine)
        .with_var("task", pre_desc.clone());

    let cond_slot = FieldSlot {
        inner: task.base.condition.clone(),
    };
    if let Field::Present(cond_expr) = inspect_slot(&cond_slot) {
        let should_run = evaluate_bool_expression(cond_expr, &raw_input, &pre_scope)
            .map_err(|err| ensure_instance(err, pointer))?;
        if !should_run {
            return Ok(NamedTaskOutcome {
                output: raw_input,
                directive: FlowDirective::Continue,
                skipped: true,
            });
        }
    }

    state.emit_task_event(
        engine,
        pointer,
        "created",
        "createdAt",
        Map::new(),
        StatusPhase::Pending,
    );
    state.record_task_transition(name, pointer, StatusPhase::Pending, engine);
    state.emit_task_event(
        engine,
        pointer,
        "started",
        "startedAt",
        Map::new(),
        StatusPhase::Running,
    );
    state.record_task_transition(name, pointer, StatusPhase::Running, engine);

    let step = state.progress.begin(ProgressPhase::Started, || {
        (
            state.workflow.workflow_ref(),
            Some(StepProgress {
                step_path: pointer.to_owned(),
                label: Some(name.to_owned()),
                operation: (&task.kind).into(),
                native_task: None,
                iteration: state.iteration,
                attempt: state.current_attempt,
                branch: state.branch_label.clone(),
            }),
        )
    });
    let exec_res = execute_started_task(
        TaskStartContext {
            name,
            task,
            pointer,
            started_at,
            pre_scope: &pre_scope,
        },
        raw_input,
        state,
        engine,
    )
    .await;
    let result = record_task_outcome(exec_res, name, pointer, state, engine);
    step.finish(if result.is_ok() {
        ProgressPhase::Completed
    } else {
        ProgressPhase::Faulted
    });
    result
}

fn record_task_outcome(
    exec_res: Result<NamedTaskOutcome, WorkflowError>,
    name: &str,
    pointer: &str,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<NamedTaskOutcome, WorkflowError> {
    match exec_res {
        Ok(outcome) => {
            state.emit_task_event(
                engine,
                pointer,
                "completed",
                "completedAt",
                Map::new(),
                StatusPhase::Completed,
            );
            state.record_task_transition(name, pointer, StatusPhase::Completed, engine);
            Ok(outcome)
        }
        Err(raw_err) => {
            let fault = ensure_instance(raw_err, pointer);
            let mut extra = Map::new();
            extra.insert("error".to_owned(), fault.to_json_value());
            state.emit_task_event(
                engine,
                pointer,
                "faulted",
                "faultedAt",
                extra,
                StatusPhase::Faulted,
            );
            state.record_task_transition(name, pointer, StatusPhase::Faulted, engine);
            Err(fault)
        }
    }
}

struct TaskStartContext<'a> {
    name: &'a str,
    task: &'a Task,
    pointer: &'a str,
    started_at: chrono::DateTime<chrono::Utc>,
    pre_scope: &'a EvalScope,
}

async fn execute_started_task(
    ctx: TaskStartContext<'_>,
    raw_input: Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<NamedTaskOutcome, WorkflowError> {
    let transformed_input =
        prepare_task_input(ctx.task, &raw_input, ctx.pre_scope, state, engine).await?;
    let task_desc = task_descriptor(
        ctx.name,
        ctx.pointer,
        ctx.task,
        &raw_input,
        Field::Absent,
        ctx.started_at,
    );
    let body_scope = state
        .scope_with_context(engine)
        .with_var("input", transformed_input.clone())
        .with_var("task", task_desc);

    let (raw_output, override_directive, resolved_auth) = run_with_extensions_and_timeout(
        ctx.name,
        ctx.task,
        ctx.pointer,
        &transformed_input,
        &body_scope,
        state,
        engine,
    )
    .await?;

    let post_desc = task_descriptor(
        ctx.name,
        ctx.pointer,
        ctx.task,
        &raw_input,
        Field::Present(&raw_output),
        ctx.started_at,
    );
    let mut output_scope = state
        .scope_with_context(engine)
        .with_var("input", transformed_input)
        .with_var("task", post_desc);
    for auth in resolved_auth.iter() {
        output_scope.insert_var("authorization", auth.to_descriptor_value());
    }

    let transformed_output =
        finalize_task_output_and_export(ctx.task, raw_output, output_scope, state, engine).await?;
    let directive = override_directive.resolve_or_else(|| ctx.task.base.then.clone());
    Ok(NamedTaskOutcome {
        output: transformed_output,
        directive,
        skipped: false,
    })
}

async fn run_with_extensions_and_timeout(
    name: &str,
    task: &Task,
    pointer: &str,
    transformed_input: &Value,
    body_scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<(Value, Field<FlowDirective>, Option<ResolvedAuth>), WorkflowError> {
    if state.in_extension {
        return run_task_body_with_timeout(
            name,
            task,
            pointer,
            transformed_input,
            body_scope,
            state,
            engine,
        )
        .await;
    }
    let extensions = state.workflow.r#use.extensions.clone();
    let matching_ext_indices =
        select_matching_extensions(&extensions, task, transformed_input, body_scope)?;

    let mut current_input = transformed_input.clone();
    for &idx in &matching_ext_indices {
        let ext = &extensions[idx];
        if !ext.extension.before.is_empty() {
            let before_ptr = format!("{pointer}/before");
            let before_out = run_extension_tasks(
                &ext.extension.before,
                &before_ptr,
                current_input,
                state,
                engine,
            )
            .await?;
            if before_out.ended_workflow {
                return Ok((before_out.output, Field::Present(FlowDirective::End), None));
            }
            if before_out.short_circuit {
                return Ok((before_out.output, Field::Absent, None));
            }
            current_input = before_out.output;
        }
    }

    let (mut body_output, mut override_dir, resolved_auth) = run_task_body_with_timeout(
        name,
        task,
        pointer,
        &current_input,
        body_scope,
        state,
        engine,
    )
    .await?;

    for &idx in &matching_ext_indices {
        let ext = &extensions[idx];
        if !ext.extension.after.is_empty() {
            let after_ptr = format!("{pointer}/after");
            let after_out =
                run_extension_tasks(&ext.extension.after, &after_ptr, body_output, state, engine)
                    .await?;
            body_output = after_out.output;
            if after_out.ended_workflow {
                override_dir = Field::Present(FlowDirective::End);
                break;
            }
        }
    }

    Ok((body_output, override_dir, resolved_auth))
}

async fn run_task_body_with_timeout(
    name: &str,
    task: &Task,
    pointer: &str,
    current_input: &Value,
    body_scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<(Value, Field<FlowDirective>, Option<ResolvedAuth>), WorkflowError> {
    let timeout_slot = FieldSlot {
        inner: task.base.timeout.clone(),
    };
    let task_timeout = match inspect_slot(&timeout_slot) {
        Field::Present(tref) => Field::Present(resolve_timeout_ref(
            tref,
            &state.workflow,
            current_input,
            body_scope,
        )?),
        Field::Absent => Field::Absent,
    };
    match task_timeout {
        Field::Present(dur) => {
            let fut = execute_task_body(
                name,
                task,
                pointer,
                current_input,
                body_scope,
                state,
                engine,
            );
            tokio::select! {
                res = fut => res,
                () = engine.clock.sleep(dur) => {
                    Err(WorkflowError::timeout(format!("task '{name}' timed out")).with_instance(pointer))
                }
            }
        }
        Field::Absent => {
            execute_task_body(
                name,
                task,
                pointer,
                current_input,
                body_scope,
                state,
                engine,
            )
            .await
        }
    }
}

async fn execute_task_body(
    name: &str,
    task: &Task,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<(Value, Field<FlowDirective>, Option<ResolvedAuth>), WorkflowError> {
    match &task.kind {
        TaskKind::Call(call) => {
            let res = execute_call_task(call, pointer, input, scope, state, engine).await?;
            Ok((res.output, res.override_directive, res.resolved_auth))
        }
        TaskKind::Do(do_task) => {
            let do_ptr = format!("{pointer}/do");
            let out =
                execute_task_list_boxed(&do_task.tasks, &do_ptr, input.clone(), state, engine)
                    .await?;
            let dir = if out.ended_workflow {
                Field::Present(FlowDirective::End)
            } else {
                Field::Absent
            };
            Ok((out.output, dir, None))
        }
        TaskKind::Emit(emit) => {
            let out = execute_emit_task(emit, input, scope, state, engine).await?;
            Ok((out, Field::Absent, None))
        }
        TaskKind::For(for_task) => {
            let out = execute_for_task(for_task, pointer, input, scope, state, engine).await?;
            Ok((out.output, out.directive, None))
        }
        TaskKind::Fork(fork) => {
            let out = execute_fork_task(fork, pointer, input, state, engine).await?;
            Ok((out.output, out.directive, None))
        }
        TaskKind::Listen(listen) => {
            let out = execute_listen_task(listen, pointer, input, scope, state, engine).await?;
            Ok((out.output, out.directive, None))
        }
        TaskKind::Raise(raise) => {
            let out = execute_raise_task(raise, pointer, input, scope, state)?;
            Ok((out, Field::Absent, None))
        }
        TaskKind::Run(run) => {
            let out = execute_run_task(name, run, pointer, input, scope, state, engine).await?;
            Ok((out, Field::Absent, None))
        }
        TaskKind::Set(set) => {
            let out = execute_set_task(set, input, scope)?;
            Ok((out, Field::Absent, None))
        }
        TaskKind::Switch(switch) => {
            let out = execute_switch_task(switch, input, scope)?;
            Ok((out.output, out.directive, None))
        }
        TaskKind::Try(try_task) => {
            let out = execute_try_task(try_task, pointer, input, state, engine).await?;
            let dir = FieldSlot {
                inner: out.override_directive,
            };
            let dir_field = match inspect_slot(&dir) {
                Field::Present(d) => Field::Present(d.clone()),
                Field::Absent => Field::Absent,
            };
            Ok((out.output, dir_field, None))
        }
        TaskKind::Wait(wait) => {
            let out = execute_wait_task(wait, input, scope, engine).await?;
            Ok((out, Field::Absent, None))
        }
    }
}

fn ensure_instance(mut err: WorkflowError, pointer: &str) -> WorkflowError {
    let slot = FieldSlot {
        inner: err.instance.take(),
    };
    err.instance = Some(slot.resolve_or_else(|| pointer.to_owned()));
    err
}
