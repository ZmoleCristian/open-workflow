use crate::config::{
    Field, FieldSlot, first_vec, first_vec_mut, inspect_slot, lookup_btree, pop_vec_front,
};
use crate::error::WorkflowError;
use crate::helpers::exec::HelperRuntime;
use crate::helpers::exec_helpers::{eval_helper_bool, eval_helper_expr};
use crate::helpers::exec_steps::{ExecFrameCtx, StepSignal, exec_step_slice, make_step_failure};
use crate::helpers::model::{ProcedureStep, RetrySpec};
use crate::helpers::types::{
    Checkpoint, ContinuationFrame, DispatchState, ErrorCategory, FrameCursor, HelperFailure,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

pub struct WhileArgs<'a> {
    pub condition: &'a str,
    pub max_iterations: usize,
    pub deadline_ms: Option<u64>,
    pub collect: &'a Option<String>,
    pub collect_as: &'a Option<String>,
    pub body: &'a [ProcedureStep],
}

pub struct ForEachArgs<'a> {
    pub in_expr: &'a str,
    pub item_as: &'a str,
    pub index_as: &'a Option<String>,
    pub collect: &'a Option<String>,
    pub collect_as: &'a Option<String>,
    pub body: &'a [ProcedureStep],
}

pub async fn exec_while(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    args: WhileArgs<'_>,
    resume_cursor: &mut Vec<FrameCursor>,
    mut child_frames: Vec<ContinuationFrame>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let (mut iteration, mut collected, mut resuming_body, saved_locals) =
        init_while_state(resume_cursor, ctx.locals);
    let deadline = compute_deadline(runtime, args.deadline_ms, ctx, step, step_path)?;
    let prev_iter = ctx.iteration;

    loop {
        if !resuming_body
            && !should_continue_while(
                runtime,
                &args,
                iteration,
                deadline.clone(),
                ctx,
                step,
                step_path,
            )?
        {
            break;
        }
        resuming_body = false;
        ctx.iteration = Some(iteration);
        let body_path = format!("{step_path}/while/{iteration}");
        let sig = exec_step_slice(
            runtime,
            args.body,
            &body_path,
            resume_cursor,
            std::mem::take(&mut child_frames),
            ctx,
        )
        .await?;
        match sig {
            StepSignal::Value(val) => {
                *ctx.current = val;
                collect_iteration_value(args.collect, ctx, &mut collected, step, step_path)?;
            }
            StepSignal::Continue => {}
            StepSignal::Break => break,
            StepSignal::Return(val) => {
                ctx.iteration = prev_iter;
                restore_loop_scope(ctx.locals, &saved_locals, &[], args.collect_as, &collected);
                return Ok(StepSignal::Return(val));
            }
            StepSignal::Suspended(cp) => {
                ctx.iteration = prev_iter;
                return Ok(StepSignal::Suspended(wrap_while_suspended(
                    cp,
                    ctx,
                    iteration,
                    collected,
                    saved_locals,
                )));
            }
        }
        iteration = increment_while_iter(iteration, ctx, step, step_path)?;
    }

    ctx.iteration = prev_iter;
    Ok(StepSignal::Value(finish_loop_result(
        ctx.locals,
        &saved_locals,
        &[],
        args.collect,
        args.collect_as,
        collected,
        ctx.current,
    )))
}

fn wrap_while_suspended(
    mut cp: Checkpoint,
    ctx: &ExecFrameCtx<'_>,
    iteration: usize,
    collected: Vec<Value>,
    saved_locals: BTreeMap<String, Value>,
) -> Checkpoint {
    let next_inner = extract_inner_seq_index(&mut cp);
    prepend_cursor(
        &mut cp,
        ctx,
        FrameCursor::WhileLoop {
            iteration,
            collected,
            next_body_index: next_inner,
            saved_locals,
        },
    );
    cp
}

fn increment_while_iter(
    iteration: usize,
    ctx: &ExecFrameCtx<'_>,
    step: &ProcedureStep,
    step_path: &str,
) -> Result<usize, Box<HelperFailure>> {
    iteration.checked_add(1).ok_or_else(|| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Workflow,
            DispatchState::CompletedFailed,
            WorkflowError::runtime("while iteration overflow"),
        )
    })
}

fn finish_loop_result(
    locals: &mut BTreeMap<String, Value>,
    saved_locals: &BTreeMap<String, Value>,
    shadowed: &[String],
    collect: &Option<String>,
    collect_as: &Option<String>,
    collected: Vec<Value>,
    current: &Value,
) -> Value {
    restore_loop_scope(locals, saved_locals, shadowed, collect_as, &collected);
    if collect.iter().count() > 0 {
        Value::Array(collected)
    } else {
        current.clone()
    }
}

fn init_while_state(
    resume_cursor: &mut Vec<FrameCursor>,
    locals: &BTreeMap<String, Value>,
) -> (usize, Vec<Value>, bool, BTreeMap<String, Value>) {
    if let Field::Present(FrameCursor::WhileLoop {
        iteration,
        collected,
        next_body_index,
        saved_locals,
    }) = first_vec(resume_cursor)
    {
        let out = (*iteration, collected.clone(), true, saved_locals.clone());
        let next = *next_body_index;
        let popped = pop_vec_front(resume_cursor);
        assert!(matches!(popped, Field::Present(_)));
        resume_cursor.insert(0, FrameCursor::Seq { next_index: next });
        return out;
    }
    (0, Vec::new(), false, locals.clone())
}

fn should_continue_while(
    runtime: &HelperRuntime,
    args: &WhileArgs<'_>,
    iteration: usize,
    deadline: Field<chrono::DateTime<chrono::Utc>>,
    ctx: &ExecFrameCtx<'_>,
    step: &ProcedureStep,
    step_path: &str,
) -> Result<bool, Box<HelperFailure>> {
    if let Field::Present(end_time) = deadline
        && runtime.engine.clock.now() >= end_time
    {
        return Ok(false);
    }
    if iteration >= args.max_iterations {
        return Ok(false);
    }
    eval_helper_bool(args.condition, ctx.current, ctx.locals).map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Validation,
            DispatchState::CompletedFailed,
            err,
        )
    })
}

fn compute_deadline(
    runtime: &HelperRuntime,
    deadline_ms: Option<u64>,
    ctx: &ExecFrameCtx<'_>,
    step: &ProcedureStep,
    step_path: &str,
) -> Result<Field<chrono::DateTime<chrono::Utc>>, Box<HelperFailure>> {
    let slot = FieldSlot { inner: deadline_ms };
    match inspect_slot(&slot) {
        Field::Present(ms) => {
            let d = chrono::Duration::from_std(Duration::from_millis(*ms)).map_err(|err| {
                make_step_failure(
                    ctx,
                    step,
                    step_path,
                    ErrorCategory::Configuration,
                    DispatchState::NotStarted,
                    WorkflowError::configuration(format!("invalid loop deadline: {err}")),
                )
            })?;
            Ok(Field::Present(runtime.engine.clock.now() + d))
        }
        Field::Absent => Ok(Field::Absent),
    }
}

pub async fn exec_for_each(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    args: ForEachArgs<'_>,
    resume_cursor: &mut Vec<FrameCursor>,
    mut child_frames: Vec<ContinuationFrame>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let ForEachState {
        items,
        mut item_index,
        mut collected,
        mut resuming_body,
        saved_locals,
    } = init_for_each_state(step, step_path, &args, resume_cursor, ctx)?;
    let shadowed = collect_for_each_shadowed(&args);
    let prev_iter = ctx.iteration;

    while item_index < items.len() {
        if !resuming_body {
            bind_for_each_vars(ctx, &args, &items[item_index], item_index);
        }
        resuming_body = false;
        let body_path = format!("{step_path}/for_each/{item_index}");
        let sig = exec_step_slice(
            runtime,
            args.body,
            &body_path,
            resume_cursor,
            std::mem::take(&mut child_frames),
            ctx,
        )
        .await?;
        match sig {
            StepSignal::Value(val) => {
                *ctx.current = val;
                collect_iteration_value(args.collect, ctx, &mut collected, step, step_path)?;
            }
            StepSignal::Continue => {}
            StepSignal::Break => break,
            StepSignal::Return(val) => {
                ctx.iteration = prev_iter;
                restore_loop_scope(
                    ctx.locals,
                    &saved_locals,
                    &shadowed,
                    args.collect_as,
                    &collected,
                );
                return Ok(StepSignal::Return(val));
            }
            StepSignal::Suspended(cp) => {
                ctx.iteration = prev_iter;
                return Ok(StepSignal::Suspended(wrap_foreach_suspended(
                    cp,
                    ctx,
                    items,
                    item_index,
                    collected,
                    saved_locals,
                )));
            }
        }
        item_index = increment_for_each_index(item_index, ctx, step, step_path)?;
    }

    ctx.iteration = prev_iter;
    Ok(StepSignal::Value(finish_loop_result(
        ctx.locals,
        &saved_locals,
        &shadowed,
        args.collect,
        args.collect_as,
        collected,
        ctx.current,
    )))
}

fn wrap_foreach_suspended(
    mut cp: Checkpoint,
    ctx: &ExecFrameCtx<'_>,
    items: Vec<Value>,
    item_index: usize,
    collected: Vec<Value>,
    saved_locals: BTreeMap<String, Value>,
) -> Checkpoint {
    let next_inner = extract_inner_seq_index(&mut cp);
    prepend_cursor(
        &mut cp,
        ctx,
        FrameCursor::ForEachLoop {
            items,
            item_index,
            collected,
            next_body_index: next_inner,
            saved_locals,
        },
    );
    cp
}

fn collect_for_each_shadowed(args: &ForEachArgs<'_>) -> Vec<String> {
    let mut shadowed = vec![args.item_as.to_owned()];
    for idx_name in args.index_as.iter() {
        if !shadowed.iter().any(|s| s == idx_name) {
            shadowed.push(idx_name.clone());
        }
    }
    shadowed
}

fn bind_for_each_vars(
    ctx: &mut ExecFrameCtx<'_>,
    args: &ForEachArgs<'_>,
    item: &Value,
    item_index: usize,
) {
    ctx.iteration = Some(item_index);
    ctx.locals.insert(args.item_as.to_owned(), item.clone());
    for idx_name in args.index_as.iter() {
        ctx.locals.insert(idx_name.clone(), Value::from(item_index));
    }
}

fn increment_for_each_index(
    item_index: usize,
    ctx: &ExecFrameCtx<'_>,
    step: &ProcedureStep,
    step_path: &str,
) -> Result<usize, Box<HelperFailure>> {
    item_index.checked_add(1).ok_or_else(|| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Workflow,
            DispatchState::CompletedFailed,
            WorkflowError::runtime("for_each index overflow"),
        )
    })
}

struct ForEachState {
    items: Vec<Value>,
    item_index: usize,
    collected: Vec<Value>,
    resuming_body: bool,
    saved_locals: BTreeMap<String, Value>,
}

fn init_for_each_state(
    step: &ProcedureStep,
    step_path: &str,
    args: &ForEachArgs<'_>,
    resume_cursor: &mut Vec<FrameCursor>,
    ctx: &ExecFrameCtx<'_>,
) -> Result<ForEachState, Box<HelperFailure>> {
    if let Field::Present(FrameCursor::ForEachLoop {
        items,
        item_index,
        collected,
        next_body_index,
        saved_locals,
    }) = first_vec(resume_cursor)
    {
        let out = ForEachState {
            items: items.clone(),
            item_index: *item_index,
            collected: collected.clone(),
            resuming_body: true,
            saved_locals: saved_locals.clone(),
        };
        let next = *next_body_index;
        let popped = pop_vec_front(resume_cursor);
        assert!(matches!(popped, Field::Present(_)));
        resume_cursor.insert(0, FrameCursor::Seq { next_index: next });
        return Ok(out);
    }
    let raw = eval_helper_expr(args.in_expr, ctx.current, ctx.locals).map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::Validation,
            DispatchState::NotStarted,
            err,
        )
    })?;
    let list = match raw {
        Value::Array(arr) => arr,
        Value::Null => Vec::new(),
        other => {
            return Err(make_step_failure(
                ctx,
                step,
                step_path,
                ErrorCategory::Validation,
                DispatchState::NotStarted,
                WorkflowError::validation(format!("for_each expected array, got {other}")),
            ));
        }
    };
    Ok(ForEachState {
        items: list,
        item_index: 0,
        collected: Vec::new(),
        resuming_body: false,
        saved_locals: ctx.locals.clone(),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn exec_retry(
    runtime: &HelperRuntime,
    step_path: &str,
    policy: &RetrySpec,
    body: &[ProcedureStep],
    resume_cursor: &mut Vec<FrameCursor>,
    mut child_frames: Vec<ContinuationFrame>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let (mut attempt, handoff_consumed) = init_retry_state(resume_cursor);
    let prev_attempt = ctx.attempt;
    loop {
        ctx.attempt = attempt;
        let retry_path = format!("{step_path}/retry");
        let res = exec_step_slice(
            runtime,
            body,
            &retry_path,
            resume_cursor,
            std::mem::take(&mut child_frames),
            ctx,
        )
        .await;
        match res {
            Ok(StepSignal::Suspended(mut cp)) => {
                let next_inner = extract_inner_seq_index(&mut cp);
                prepend_cursor(
                    &mut cp,
                    ctx,
                    FrameCursor::RetryBlock {
                        attempt,
                        next_body_index: next_inner,
                        handoff_consumed: true,
                    },
                );
                ctx.attempt = prev_attempt;
                return Ok(StepSignal::Suspended(cp));
            }
            Ok(sig) => {
                ctx.attempt = prev_attempt;
                return Ok(sig);
            }
            Err(mut failure) => {
                if !should_retry_failure(&failure, policy, attempt, handoff_consumed) {
                    ctx.attempt = prev_attempt;
                    return Err(failure);
                }
                tracing::warn!(
                    error = %failure.underlying_error,
                    attempt,
                    category = ?failure.category,
                    "retrying helper block after retryable failure"
                );
                attempt = attempt.checked_add(1).ok_or_else(|| {
                    failure.attempt = attempt;
                    failure
                })?;
                if policy.delay_ms > 0 {
                    runtime
                        .engine
                        .clock
                        .sleep(Duration::from_millis(policy.delay_ms))
                        .await;
                }
            }
        }
    }
}

fn should_retry_failure(
    failure: &HelperFailure,
    policy: &RetrySpec,
    attempt: u64,
    handoff_consumed: bool,
) -> bool {
    if failure.dispatch_state == DispatchState::DispatchedUncertain
        || failure.category == ErrorCategory::EffectUncertain
    {
        return false;
    }
    if handoff_consumed {
        tracing::warn!(
            error = %failure.underlying_error,
            attempt,
            category = ?failure.category,
            "not retrying helper block after consumed handoff"
        );
        return false;
    }
    policy.retry_on.contains(&failure.category) && attempt < policy.max_attempts
}

fn init_retry_state(resume_cursor: &mut Vec<FrameCursor>) -> (u64, bool) {
    if let Field::Present(FrameCursor::RetryBlock {
        attempt,
        next_body_index,
        handoff_consumed,
    }) = first_vec(resume_cursor)
    {
        let att = *attempt;
        let next = *next_body_index;
        let consumed = *handoff_consumed;
        let popped = pop_vec_front(resume_cursor);
        assert!(matches!(popped, Field::Present(_)));
        resume_cursor.insert(0, FrameCursor::Seq { next_index: next });
        return (att, consumed);
    }
    (1, false)
}

pub fn extract_inner_seq_index(cp: &mut Checkpoint) -> usize {
    if let Field::Present(top) = first_vec_mut(&mut cp.frames)
        && let Field::Present(FrameCursor::Seq { next_index }) = first_vec(&top.cursor)
    {
        let idx = *next_index;
        let popped = pop_vec_front(&mut top.cursor);
        assert!(matches!(popped, Field::Present(_)));
        return idx;
    }
    0
}

pub fn prepend_cursor(cp: &mut Checkpoint, ctx: &ExecFrameCtx<'_>, cursor: FrameCursor) {
    if let Field::Present(top) = first_vec_mut(&mut cp.frames) {
        top.cursor.insert(0, cursor);
        top.locals = ctx.locals.clone();
        top.current_input = ctx.current.clone();
    }
}

fn collect_iteration_value(
    collect_expr: &Option<String>,
    ctx: &ExecFrameCtx<'_>,
    collected: &mut Vec<Value>,
    step: &ProcedureStep,
    step_path: &str,
) -> Result<(), Box<HelperFailure>> {
    for expr in collect_expr.iter() {
        let item = eval_helper_expr(expr, ctx.current, ctx.locals).map_err(|err| {
            make_step_failure(
                ctx,
                step,
                step_path,
                ErrorCategory::Validation,
                DispatchState::CompletedFailed,
                err,
            )
        })?;
        collected.push(item);
    }
    Ok(())
}

fn restore_loop_scope(
    locals: &mut BTreeMap<String, Value>,
    saved: &BTreeMap<String, Value>,
    shadowed: &[String],
    collect_as: &Option<String>,
    collected: &[Value],
) {
    let mut restored = BTreeMap::new();
    for (k, saved_val) in saved {
        if shadowed.iter().any(|s| s == k) {
            restored.insert(k.clone(), saved_val.clone());
        } else {
            let v = match lookup_btree(locals, k) {
                Field::Present(current) => current.clone(),
                Field::Absent => saved_val.clone(),
            };
            restored.insert(k.clone(), v);
        }
    }
    *locals = restored;
    for name in collect_as.iter() {
        locals.insert(name.clone(), Value::Array(collected.to_vec()));
    }
}
