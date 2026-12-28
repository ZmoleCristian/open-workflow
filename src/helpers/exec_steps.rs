use crate::config::{CHECKPOINT_FORMAT_VERSION, Field, first_vec, lookup_btree, pop_vec_front};
use crate::error::WorkflowError;
use crate::helpers::exec::HelperRuntime;
use crate::helpers::exec_blocks::{
    ForEachArgs, WhileArgs, exec_for_each, exec_retry, exec_while, prepend_cursor,
};
use crate::helpers::exec_helpers::{
    WaitAnyInput, eval_helper_bool, eval_helper_value, execute_wait_any, validate_helper_schema,
};
use crate::helpers::exec_match::{MatchArgs, exec_match};
use crate::helpers::host::HostResources;
use crate::helpers::model::{
    MatchBranch, MatchDiscriminant, Procedure, ProcedureStep, StepKind, WaitAlternative,
};
use crate::helpers::types::{
    Checkpoint, ContinuationFrame, DispatchState, ErrorCategory, FrameCursor, HelperFailure,
};
use crate::{ProgressPhase, StepProgress};
use serde_json::Value;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use uuid::Uuid;

pub type StepFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub struct ExecFrameCtx<'a> {
    pub procedure: &'a Procedure,
    pub current: &'a mut Value,
    pub locals: &'a mut BTreeMap<String, Value>,
    pub started: &'a mut Vec<String>,
    pub resources: &'a HostResources,
    pub iteration: Option<usize>,
    pub attempt: u64,
    pub top_range_end: Option<usize>,
}

pub enum StepSignal {
    Value(Value),
    Return(Value),
    Break,
    Continue,
    Suspended(Checkpoint),
}

pub fn exec_step_slice<'a>(
    runtime: &'a HelperRuntime,
    steps: &'a [ProcedureStep],
    path_prefix: &'a str,
    resume_cursor: &'a mut Vec<FrameCursor>,
    mut child_frames: Vec<ContinuationFrame>,
    ctx: &'a mut ExecFrameCtx<'_>,
) -> StepFuture<'a, Result<StepSignal, Box<HelperFailure>>> {
    Box::pin(async move {
        let mut idx = pop_seq_index(resume_cursor);
        while idx < steps.len() {
            let step = &steps[idx];
            let step_path = format!("{path_prefix}/{idx}");
            let has_nested_resume = !resume_cursor.is_empty();
            let phase = if has_nested_resume {
                ProgressPhase::Resumed
            } else {
                ProgressPhase::Started
            };
            let span = ctx.resources.progress.begin(phase, || {
                let native_task = match &step.kind {
                    StepKind::CallNative { task, .. }
                    | StepKind::Match {
                        discriminant: MatchDiscriminant::NativeTask { task, .. },
                        ..
                    } => Some(task.clone()),
                    _ => None,
                };
                (
                    ctx.procedure.workflow_ref(),
                    Some(StepProgress {
                        step_path: step_path.clone(),
                        label: step.label.clone(),
                        operation: (&step.kind).into(),
                        native_task,
                        iteration: ctx.iteration,
                        attempt: ctx.attempt,
                        branch: None,
                    }),
                )
            });
            let sig = exec_single_step(
                runtime,
                step,
                &step_path,
                resume_cursor,
                std::mem::take(&mut child_frames),
                ctx,
            )
            .await;
            span.finish(match &sig {
                Ok(StepSignal::Suspended(_)) => ProgressPhase::Suspended,
                Ok(_) => ProgressPhase::Completed,
                Err(_) => ProgressPhase::Faulted,
            });
            match sig? {
                StepSignal::Value(val) => {
                    *ctx.current = val;
                    idx = idx.checked_add(1).ok_or_else(|| {
                        make_step_failure(
                            ctx,
                            step,
                            &step_path,
                            ErrorCategory::Workflow,
                            DispatchState::CompletedFailed,
                            WorkflowError::runtime("step index overflow"),
                        )
                    })?;
                }
                StepSignal::Return(val) => return Ok(StepSignal::Return(val)),
                StepSignal::Break => return Ok(StepSignal::Break),
                StepSignal::Continue => return Ok(StepSignal::Continue),
                StepSignal::Suspended(mut cp) => {
                    let next_after = if has_nested_resume
                        || is_container_step(&step.kind)
                        || cp.recovery.is_some()
                    {
                        idx
                    } else {
                        idx.checked_add(1).ok_or_else(|| {
                            make_step_failure(
                                ctx,
                                step,
                                &step_path,
                                ErrorCategory::Workflow,
                                DispatchState::CompletedFailed,
                                WorkflowError::runtime("step index overflow"),
                            )
                        })?
                    };
                    prepend_cursor(
                        &mut cp,
                        ctx,
                        FrameCursor::Seq {
                            next_index: next_after,
                        },
                    );
                    return Ok(StepSignal::Suspended(cp));
                }
            }
        }
        Ok(StepSignal::Value(ctx.current.clone()))
    })
}

async fn exec_single_step(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    resume_cursor: &mut Vec<FrameCursor>,
    child_frames: Vec<ContinuationFrame>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    if resume_cursor.is_empty() {
        record_step_start(step, step_path, ctx.started);
    }
    if step.checkpoint_on_error
        && let StepKind::CallNative { task, .. } = &step.kind
        && !runtime
            .native_tasks()
            .get(task)
            .is_some_and(|handler| handler.is_observation())
    {
        return Err(make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Configuration,
            DispatchState::NotStarted,
            WorkflowError::configuration(
                "checkpoint_on_error requires a registered observation task",
            ),
        ));
    }
    let outcome = dispatch_step_kind(runtime, step, step_path, resume_cursor, child_frames, ctx)
        .await
        .and_then(|signal| {
            if let StepSignal::Value(ref val) = signal {
                apply_binding_and_postcondition(step, step_path, val, ctx)?;
            }
            Ok(signal)
        });
    match outcome {
        Err(failure)
            if step.checkpoint_on_error
                && failure.dispatch_state != DispatchState::DispatchedUncertain
                && matches!(
                    failure.category,
                    ErrorCategory::Timeout
                        | ErrorCategory::Postcondition
                        | ErrorCategory::Transient
                        | ErrorCategory::Transport
                        | ErrorCategory::Host
                ) =>
        {
            Ok(suspension(step, ctx, Value::Null, Some(failure)))
        }
        other => other,
    }
}

fn record_step_start(step: &ProcedureStep, step_path: &str, started: &mut Vec<String>) {
    match first_vec(step.label.as_slice()) {
        Field::Present(label) => started.push(label.clone()),
        Field::Absent => started.push(step_path.to_owned()),
    }
}

async fn dispatch_step_kind(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    cur: &mut Vec<FrameCursor>,
    cf: Vec<ContinuationFrame>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    match &step.kind {
        StepKind::CallNative { task, with } => {
            exec_call_native(runtime, step, step_path, task, with, ctx).await
        }
        StepKind::CallChild {
            namespace: ns,
            name,
            version: ver,
            input,
        } => {
            let s = child_spec(ns, name, ver, input);
            exec_call_child(runtime, step, step_path, s, cur, cf, ctx).await
        }
        StepKind::Set { value } => eval_set_or_return(step, step_path, value, false, ctx),
        StepKind::Return { value } => eval_set_or_return(step, step_path, value, true, ctx),
        StepKind::Break {} => Ok(StepSignal::Break),
        StepKind::Continue {} => Ok(StepSignal::Continue),
        StepKind::Handoff { payload } => build_handoff_signal(step, step_path, payload, ctx),
        StepKind::WaitAny {
            alternatives: alts,
            timeout_ms: tm,
            poll_interval_ms: pm,
            initial_delay_ms,
            stable_for_ms,
            fallback: fb,
        } => {
            let a = WaitStepArgs {
                alternatives: alts,
                timeout_ms: *tm,
                poll_interval_ms: *pm,
                initial_delay_ms: *initial_delay_ms,
                stable_for_ms: *stable_for_ms,
                fallback: fb.as_ref(),
            };
            exec_wait_any_step(runtime, step, step_path, a, ctx).await
        }
        StepKind::Match {
            discriminant: disc,
            matched_as: ma,
            branches: br,
            default: def,
        } => {
            let a = match_args(disc, ma, br, def);
            exec_match(runtime, step, step_path, a, cur, cf, ctx).await
        }
        StepKind::While {
            condition: cond,
            max_iterations: mi,
            deadline_ms: dl,
            collect: col,
            collect_as: cas,
            body,
        } => {
            let a = while_args(cond, *mi, *dl, col, cas, body);
            exec_while(runtime, step, step_path, a, cur, cf, ctx).await
        }
        StepKind::ForEach {
            in_expr: ie,
            item_as: ia,
            index_as: idx,
            collect: col,
            collect_as: cas,
            body,
        } => {
            let a = for_each_args(ie, ia, idx, col, cas, body);
            exec_for_each(runtime, step, step_path, a, cur, cf, ctx).await
        }
        StepKind::Retry { policy, body } => {
            exec_retry(runtime, step_path, policy, body, cur, cf, ctx).await
        }
    }
}

fn child_spec<'a>(
    namespace: &'a str,
    name: &'a str,
    version: &'a str,
    input_tpl: &'a Value,
) -> ChildCallSpec<'a> {
    ChildCallSpec {
        namespace,
        name,
        version,
        input_tpl,
    }
}

struct WaitStepArgs<'a> {
    alternatives: &'a [WaitAlternative],
    timeout_ms: u64,
    poll_interval_ms: Option<u64>,
    initial_delay_ms: u64,
    stable_for_ms: u64,
    fallback: Option<&'a Value>,
}

fn match_args<'a>(
    discriminant: &'a MatchDiscriminant,
    matched_as: &'a Option<String>,
    branches: &'a [MatchBranch],
    default_branch: &'a Option<Vec<ProcedureStep>>,
) -> MatchArgs<'a> {
    MatchArgs {
        discriminant,
        matched_as,
        branches,
        default_branch,
    }
}

fn while_args<'a>(
    condition: &'a str,
    max_iterations: usize,
    deadline_ms: Option<u64>,
    collect: &'a Option<String>,
    collect_as: &'a Option<String>,
    body: &'a [ProcedureStep],
) -> WhileArgs<'a> {
    WhileArgs {
        condition,
        max_iterations,
        deadline_ms,
        collect,
        collect_as,
        body,
    }
}

fn for_each_args<'a>(
    in_expr: &'a str,
    item_as: &'a str,
    index_as: &'a Option<String>,
    collect: &'a Option<String>,
    collect_as: &'a Option<String>,
    body: &'a [ProcedureStep],
) -> ForEachArgs<'a> {
    ForEachArgs {
        in_expr,
        item_as,
        index_as,
        collect,
        collect_as,
        body,
    }
}

async fn exec_wait_any_step(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    args: WaitStepArgs<'_>,
    ctx: &ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let res = execute_wait_any(WaitAnyInput {
        alternatives: args.alternatives,
        timeout_ms: args.timeout_ms,
        poll_interval_ms: args.poll_interval_ms,
        initial_delay_ms: args.initial_delay_ms,
        stable_for_ms: args.stable_for_ms,
        fallback: args.fallback,
        input: ctx.current,
        locals: ctx.locals,
        observers: runtime.wait_observers(),
        resources: ctx.resources,
        clock: runtime.engine.clock.as_ref(),
        event_bus: runtime.engine.event_bus.as_ref(),
    })
    .await
    .map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            err.category,
            err.dispatch_state,
            err.error,
        )
    })?;
    Ok(StepSignal::Value(res))
}

fn eval_set_or_return(
    step: &ProcedureStep,
    step_path: &str,
    value: &Value,
    is_return: bool,
    ctx: &ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let val = eval_helper_value(value, ctx.current, ctx.locals).map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Validation,
            DispatchState::NotStarted,
            err,
        )
    })?;
    if is_return {
        Ok(StepSignal::Return(val))
    } else {
        Ok(StepSignal::Value(val))
    }
}

fn build_handoff_signal(
    step: &ProcedureStep,
    step_path: &str,
    payload: &Value,
    ctx: &ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let eval_payload = eval_helper_value(payload, ctx.current, ctx.locals).map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Validation,
            DispatchState::NotStarted,
            err,
        )
    })?;
    Ok(suspension(step, ctx, eval_payload, None))
}

fn suspension(
    step: &ProcedureStep,
    ctx: &ExecFrameCtx<'_>,
    payload: Value,
    recovery: Option<Box<HelperFailure>>,
) -> StepSignal {
    StepSignal::Suspended(Checkpoint {
        format_version: CHECKPOINT_FORMAT_VERSION,
        id: Uuid::new_v4().to_string(),
        root_procedure: ctx.procedure.workflow_ref(),
        handoff_label: step.label.clone(),
        handoff_payload: payload,
        recovery,
        frames: vec![ContinuationFrame {
            procedure: ctx.procedure.workflow_ref(),
            current_input: ctx.current.clone(),
            locals: ctx.locals.clone(),
            cursor: Vec::new(),
            top_range_end: ctx.top_range_end,
        }],
        started: ctx.started.clone(),
    })
}

fn apply_binding_and_postcondition(
    step: &ProcedureStep,
    step_path: &str,
    val: &Value,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<(), Box<HelperFailure>> {
    let saved = step
        .bind_as
        .as_ref()
        .and_then(|name| ctx.locals.insert(name.clone(), val.clone()));
    let result = (|| {
        for post_expr in step.postcondition.iter() {
            let ok = eval_helper_bool(post_expr, val, ctx.locals).map_err(|err| {
                make_step_failure(
                    ctx,
                    step,
                    step_path,
                    ErrorCategory::Postcondition,
                    DispatchState::CompletedFailed,
                    err,
                )
            })?;
            if !ok {
                return Err(make_step_failure(
                    ctx,
                    step,
                    step_path,
                    ErrorCategory::Postcondition,
                    DispatchState::CompletedFailed,
                    WorkflowError::validation(format!(
                        "postcondition '{post_expr}' failed at {step_path}"
                    )),
                ));
            }
        }
        Ok(())
    })();
    if result.is_err()
        && let Some(name) = &step.bind_as
    {
        match saved {
            Some(previous) => {
                ctx.locals.insert(name.clone(), previous);
            }
            None => {
                ctx.locals.remove(name);
            }
        }
    }
    result
}

pub async fn exec_call_native(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    task_name: &str,
    with: &Value,
    ctx: &ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let Field::Present(handler) = lookup_btree(runtime.native_tasks(), &task_name.to_owned())
    else {
        return Err(make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Configuration,
            DispatchState::NotStarted,
            WorkflowError::configuration(format!("unknown native task '{task_name}'")),
        ));
    };
    let args = eval_helper_value(with, ctx.current, ctx.locals).map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Validation,
            DispatchState::NotStarted,
            err,
        )
    })?;
    let val = handler.invoke(args, ctx.resources).await.map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            err.category,
            err.dispatch_state,
            err.error,
        )
    })?;
    Ok(StepSignal::Value(val))
}

struct ChildCallSpec<'a> {
    namespace: &'a str,
    name: &'a str,
    version: &'a str,
    input_tpl: &'a Value,
}

async fn exec_call_child(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    spec: ChildCallSpec<'_>,
    resume_cursor: &mut Vec<FrameCursor>,
    mut child_frames: Vec<ContinuationFrame>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let child_proc = runtime
        .loader
        .resolve(spec.namespace, spec.name, spec.version)
        .map_err(|err| {
            let src = format_proc_source(ctx.procedure);
            make_step_failure(
                ctx,
                step,
                step_path,
                ErrorCategory::Configuration,
                DispatchState::NotStarted,
                WorkflowError::configuration(format!("{err} (called from {src} at {step_path})")),
            )
        })?;

    let is_resuming = matches!(
        first_vec(resume_cursor),
        Field::Present(FrameCursor::ChildCall { .. })
    );
    let child_sig = if is_resuming {
        let popped = pop_vec_front(resume_cursor);
        assert!(matches!(popped, Field::Present(_)));
        let Field::Present(next_frame) = pop_vec_front(&mut child_frames) else {
            return Err(make_step_failure(
                ctx,
                step,
                step_path,
                ErrorCategory::Validation,
                DispatchState::NotStarted,
                WorkflowError::validation("missing child continuation frame on resume"),
            ));
        };
        runtime
            .resume_frame(
                &child_proc,
                next_frame,
                child_frames,
                ctx.started,
                ctx.resources,
            )
            .await?
    } else {
        let child_input = prepare_child_input(&child_proc, spec.input_tpl, step, step_path, ctx)?;
        let mut child_locals = BTreeMap::new();
        child_locals.insert("input".to_owned(), child_input.clone());
        let mut child_current = child_input;
        let mut empty_cursor = Vec::new();
        runtime
            .run_top_steps(
                &child_proc,
                &mut child_current,
                &mut child_locals,
                &mut empty_cursor,
                Vec::new(),
                Field::Absent,
                ctx.started,
                ctx.resources,
            )
            .await?
    };

    finalize_child_signal(child_sig, &child_proc, step, step_path, ctx)
}

fn prepare_child_input(
    child_proc: &Procedure,
    input_tpl: &Value,
    step: &ProcedureStep,
    step_path: &str,
    ctx: &ExecFrameCtx<'_>,
) -> Result<Value, Box<HelperFailure>> {
    let child_input = if input_tpl.is_null() {
        ctx.current.clone()
    } else {
        eval_helper_value(input_tpl, ctx.current, ctx.locals).map_err(|err| {
            make_step_failure(
                ctx,
                step,
                step_path,
                ErrorCategory::Validation,
                DispatchState::NotStarted,
                err,
            )
        })?
    };
    for schema in child_proc.input_schema.iter() {
        validate_helper_schema(schema, &child_input).map_err(|err| {
            make_step_failure(
                ctx,
                step,
                step_path,
                ErrorCategory::Validation,
                DispatchState::NotStarted,
                err,
            )
        })?;
    }
    Ok(child_input)
}

fn finalize_child_signal(
    child_sig: StepSignal,
    child_proc: &Procedure,
    step: &ProcedureStep,
    step_path: &str,
    ctx: &ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    match child_sig {
        StepSignal::Value(val) | StepSignal::Return(val) => {
            for schema in child_proc.output_schema.iter() {
                validate_helper_schema(schema, &val).map_err(|err| {
                    make_step_failure(
                        ctx,
                        step,
                        step_path,
                        ErrorCategory::Validation,
                        DispatchState::CompletedFailed,
                        err,
                    )
                })?;
            }
            Ok(StepSignal::Value(val))
        }
        StepSignal::Suspended(mut cp) => {
            cp.frames.insert(
                0,
                ContinuationFrame {
                    procedure: ctx.procedure.workflow_ref(),
                    current_input: ctx.current.clone(),
                    locals: ctx.locals.clone(),
                    cursor: vec![FrameCursor::ChildCall {
                        bind_as: step.bind_as.clone(),
                        postcondition: step.postcondition.clone(),
                    }],
                    top_range_end: ctx.top_range_end,
                },
            );
            Ok(StepSignal::Suspended(cp))
        }
        StepSignal::Break | StepSignal::Continue => Err(make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Validation,
            DispatchState::CompletedFailed,
            WorkflowError::validation("child procedure exited with stray break/continue"),
        )),
    }
}

fn format_proc_source(procedure: &Procedure) -> String {
    match first_vec(procedure.source_path.as_slice()) {
        Field::Present(p) => p.display().to_string(),
        Field::Absent => "<in-memory>".to_owned(),
    }
}

fn is_container_step(kind: &StepKind) -> bool {
    matches!(
        kind,
        StepKind::Match { .. }
            | StepKind::While { .. }
            | StepKind::ForEach { .. }
            | StepKind::Retry { .. }
            | StepKind::CallChild { .. }
    )
}

fn pop_seq_index(cursor: &mut Vec<FrameCursor>) -> usize {
    if let Field::Present(FrameCursor::Seq { next_index }) = first_vec(cursor) {
        let idx = *next_index;
        let popped = pop_vec_front(cursor);
        assert!(matches!(popped, Field::Present(_)));
        return idx;
    }
    0
}

pub fn make_step_failure(
    ctx: &ExecFrameCtx<'_>,
    step: &ProcedureStep,
    step_path: &str,
    category: ErrorCategory,
    dispatch_state: DispatchState,
    underlying_error: WorkflowError,
) -> Box<HelperFailure> {
    Box::new(HelperFailure {
        procedure: ctx.procedure.workflow_ref(),
        source_file: ctx.procedure.source_path.clone(),
        label: step.label.clone(),
        step_path: step_path.to_owned(),
        iteration: ctx.iteration,
        attempt: ctx.attempt,
        category,
        dispatch_state,
        underlying_error,
        missing_inputs: Vec::new(),
    })
}
