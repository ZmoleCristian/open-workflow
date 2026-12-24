use crate::config::{DEFAULT_RETRY_DELAY, Field, FieldSlot, inspect_slot, lookup_btree};
use crate::error::WorkflowError;
use crate::expression::{EvalScope, evaluate_bool_expression};
use crate::model::{
    Backoff, CatchClause, ErrorFilter, FlowDirective, RetryPolicy, RetryRef, TryTask,
};
use crate::runtime::context::{ExecState, resolve_duration_spec};
use crate::runtime::engine::{TaskListOutcome, execute_task_list_boxed};
use crate::runtime::state::{StatusPhase, WorkflowEngine};
use rand::Rng;
use serde_json::{Map, Value};
use std::time::Duration;

pub struct TryOutcome {
    pub output: Value,
    pub override_directive: Option<FlowDirective>,
}

pub async fn execute_try_task(
    try_task: &TryTask,
    pointer: &str,
    input: &Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TryOutcome, WorkflowError> {
    let prev_attempt = state.current_attempt;
    let res = execute_try_loop(try_task, pointer, input, state, engine).await;
    state.current_attempt = prev_attempt;
    res
}

async fn execute_try_loop(
    try_task: &TryTask,
    pointer: &str,
    input: &Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TryOutcome, WorkflowError> {
    let try_ptr = format!("{pointer}/try");
    let retry_policy = resolve_retry_policy(&try_task.catch, state)?;
    let retry_started_at = engine.clock.now();
    let mut attempt: u64 = 0;

    loop {
        state.current_attempt = attempt
            .checked_add(1)
            .ok_or_else(|| WorkflowError::runtime("retry attempt overflow"))?;
        let attempt_result = run_try_attempt(
            try_task,
            &try_ptr,
            input.clone(),
            &retry_policy,
            state,
            engine,
        )
        .await;
        match attempt_result {
            Ok(outcome) => {
                let directive = if outcome.ended_workflow {
                    Some(FlowDirective::End)
                } else {
                    None
                };
                return Ok(TryOutcome {
                    output: outcome.output,
                    override_directive: directive,
                });
            }
            Err(err) => {
                if !should_catch_error(&try_task.catch, &err, input, state, engine)? {
                    return Err(err);
                }
                if let Field::Present(policy) = &retry_policy {
                    if should_retry(
                        policy,
                        &err,
                        attempt,
                        retry_started_at,
                        input,
                        state,
                        engine,
                    )? {
                        attempt = attempt
                            .checked_add(1)
                            .ok_or_else(|| WorkflowError::runtime("retry attempt overflow"))?;
                        let delay = compute_retry_delay(policy, attempt, input, state, engine)?;
                        state.emit_task_event(
                            engine,
                            pointer,
                            "retried",
                            "retriedAt",
                            Map::new(),
                            StatusPhase::Running,
                        );
                        if !delay.is_zero() {
                            engine.clock.sleep(delay).await;
                        }
                        continue;
                    }
                    if try_task.catch.do_tasks.is_empty() && try_task.catch.then.iter().count() == 0
                    {
                        return Err(err);
                    }
                }
                return run_catch_handler(&try_task.catch, &err, pointer, input, state, engine)
                    .await;
            }
        }
    }
}

async fn run_try_attempt(
    try_task: &TryTask,
    try_ptr: &str,
    input: Value,
    retry_policy: &Field<RetryPolicy>,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskListOutcome, WorkflowError> {
    let attempt_limit = match retry_policy {
        Field::Present(policy) => {
            let limit_slot = FieldSlot {
                inner: policy.limit.clone(),
            };
            match inspect_slot(&limit_slot) {
                Field::Present(limit) => {
                    let dur_slot = FieldSlot {
                        inner: limit.attempt_duration.clone(),
                    };
                    match inspect_slot(&dur_slot) {
                        Field::Present(spec) => {
                            let scope = state.scope_with_context(engine);
                            Field::Present(resolve_duration_spec(spec, &input, &scope)?)
                        }
                        Field::Absent => Field::Absent,
                    }
                }
                Field::Absent => Field::Absent,
            }
        }
        Field::Absent => Field::Absent,
    };
    let fut = execute_task_list_boxed(&try_task.try_tasks, try_ptr, input, state, engine);
    match attempt_limit {
        Field::Present(dur) => {
            tokio::select! {
                res = fut => res,
                () = engine.clock.sleep(dur) => {
                    Err(WorkflowError::timeout("retry attempt duration exceeded").with_instance(try_ptr))
                }
            }
        }
        Field::Absent => fut.await,
    }
}

async fn run_catch_handler(
    catch: &CatchClause,
    error: &WorkflowError,
    pointer: &str,
    input: &Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TryOutcome, WorkflowError> {
    let prev = state
        .extra_vars
        .insert(catch.as_var.clone(), error.to_json_value());
    let catch_res = if catch.do_tasks.is_empty() {
        Ok((input.clone(), false))
    } else {
        let catch_ptr = format!("{pointer}/catch/do");
        execute_task_list_boxed(&catch.do_tasks, &catch_ptr, input.clone(), state, engine)
            .await
            .map(|outcome| (outcome.output, outcome.ended_workflow))
    };
    let prev_slot = FieldSlot { inner: prev };
    match inspect_slot(&prev_slot) {
        Field::Present(old) => {
            state.extra_vars.insert(catch.as_var.clone(), old.clone());
        }
        Field::Absent => {
            state.extra_vars.remove(&catch.as_var);
        }
    }
    let (output, ended) = catch_res?;
    let override_directive = if ended {
        Some(FlowDirective::End)
    } else {
        catch.then.clone()
    };
    Ok(TryOutcome {
        output,
        override_directive,
    })
}

fn resolve_retry_policy(
    catch: &CatchClause,
    state: &ExecState,
) -> Result<Field<RetryPolicy>, WorkflowError> {
    let slot = FieldSlot {
        inner: catch.retry.clone(),
    };
    match inspect_slot(&slot) {
        Field::Absent => Ok(Field::Absent),
        Field::Present(RetryRef::Inline(policy)) => Ok(Field::Present(policy.clone())),
        Field::Present(RetryRef::Named(name)) => {
            match lookup_btree(&state.workflow.r#use.retries, name) {
                Field::Present(policy) => Ok(Field::Present(policy.clone())),
                Field::Absent => Err(WorkflowError::configuration(format!(
                    "unknown retry policy '{name}'"
                ))),
            }
        }
    }
}

fn should_catch_error(
    catch: &CatchClause,
    error: &WorkflowError,
    input: &Value,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<bool, WorkflowError> {
    let err_slot = FieldSlot {
        inner: catch.errors.clone(),
    };
    if let Field::Present(filter) = inspect_slot(&err_slot)
        && !matches_error_filter(filter, error)
    {
        return Ok(false);
    }
    let mut scope = state.scope_with_context(engine);
    scope.insert_var(catch.as_var.clone(), error.to_json_value());
    eval_when_except(&catch.when, &catch.except_when, input, &scope)
}

fn matches_error_filter(filter: &ErrorFilter, error: &WorkflowError) -> bool {
    for expected in filter.error_type.iter() {
        if error.error_type != *expected {
            return false;
        }
    }
    for expected in filter.status.iter() {
        if error.status != *expected {
            return false;
        }
    }
    for expected in filter.instance.iter() {
        let slot = FieldSlot {
            inner: error.instance.clone(),
        };
        match inspect_slot(&slot) {
            Field::Present(actual) if actual == expected => {}
            Field::Present(_) | Field::Absent => return false,
        }
    }
    for expected in filter.title.iter() {
        let slot = FieldSlot {
            inner: error.title.clone(),
        };
        match inspect_slot(&slot) {
            Field::Present(actual) if actual == expected => {}
            Field::Present(_) | Field::Absent => return false,
        }
    }
    for expected in filter.detail.iter() {
        let slot = FieldSlot {
            inner: error.detail.clone(),
        };
        match inspect_slot(&slot) {
            Field::Present(actual) if actual == expected => {}
            Field::Present(_) | Field::Absent => return false,
        }
    }
    true
}

fn should_retry(
    policy: &RetryPolicy,
    error: &WorkflowError,
    attempt: u64,
    started_at: chrono::DateTime<chrono::Utc>,
    input: &Value,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<bool, WorkflowError> {
    let mut scope = state.scope_with_context(engine);
    scope.insert_var("error".to_owned(), error.to_json_value());
    if !eval_when_except(&policy.when, &policy.except_when, input, &scope)? {
        return Ok(false);
    }
    let limit_slot = FieldSlot {
        inner: policy.limit.clone(),
    };
    if let Field::Present(limit) = inspect_slot(&limit_slot) {
        for max_count in limit.attempt_count.iter() {
            if attempt >= *max_count {
                return Ok(false);
            }
        }
        let dur_slot = FieldSlot {
            inner: limit.duration.clone(),
        };
        if let Field::Present(dur_spec) = inspect_slot(&dur_slot) {
            let max_dur = resolve_duration_spec(dur_spec, input, &scope)?;
            let elapsed = engine.clock.now().signed_duration_since(started_at);
            match elapsed.to_std() {
                Ok(elapsed_std) => {
                    if elapsed_std >= max_dur {
                        return Ok(false);
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "negative elapsed retry duration");
                }
            }
        }
    }
    Ok(true)
}

fn compute_retry_delay(
    policy: &RetryPolicy,
    attempt: u64,
    input: &Value,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<Duration, WorkflowError> {
    let scope = state.scope_with_context(engine);
    let delay_slot = FieldSlot {
        inner: policy.delay.clone(),
    };
    let base = match inspect_slot(&delay_slot) {
        Field::Present(spec) => resolve_duration_spec(spec, input, &scope)?,
        Field::Absent => DEFAULT_RETRY_DELAY,
    };
    let backoff_slot = FieldSlot {
        inner: policy.backoff.clone(),
    };
    let mut delay = match inspect_slot(&backoff_slot) {
        Field::Present(Backoff::Constant) | Field::Absent => base,
        Field::Present(Backoff::Linear) => {
            let mult = u32::try_from(attempt)
                .map_err(|err| WorkflowError::runtime(format!("backoff overflow: {err}")))?;
            base.checked_mul(mult)
                .ok_or_else(|| WorkflowError::runtime("linear backoff duration overflow"))?
        }
        Field::Present(Backoff::Exponential) => {
            let exp_raw = decrement_attempt(attempt)?;
            let exp = u32::try_from(exp_raw).map_err(|err| {
                WorkflowError::runtime(format!("backoff exponent overflow: {err}"))
            })?;
            let factor = 2u32
                .checked_pow(exp)
                .ok_or_else(|| WorkflowError::runtime("exponential backoff overflow"))?;
            base.checked_mul(factor)
                .ok_or_else(|| WorkflowError::runtime("exponential backoff duration overflow"))?
        }
    };
    let jitter_slot = FieldSlot {
        inner: policy.jitter.clone(),
    };
    if let Field::Present(jitter) = inspect_slot(&jitter_slot) {
        let from_ms =
            u64::try_from(resolve_duration_spec(&jitter.from, input, &scope)?.as_millis())
                .map_err(|err| WorkflowError::runtime(format!("jitter from overflow: {err}")))?;
        let to_ms = u64::try_from(resolve_duration_spec(&jitter.to, input, &scope)?.as_millis())
            .map_err(|err| WorkflowError::runtime(format!("jitter to overflow: {err}")))?;
        if to_ms >= from_ms {
            let mut rng = rand::rng();
            let extra_ms = rng.random_range(from_ms..=to_ms);
            delay = delay
                .checked_add(Duration::from_millis(extra_ms))
                .ok_or_else(|| WorkflowError::runtime("jitter duration overflow"))?;
        }
    }
    Ok(delay)
}

fn decrement_attempt(attempt: u64) -> Result<u64, WorkflowError> {
    if attempt == 0 {
        return Ok(0);
    }
    attempt
        .checked_sub(1)
        .ok_or_else(|| WorkflowError::runtime("attempt underflow"))
}

fn eval_when_except(
    when: &Option<String>,
    except_when: &Option<String>,
    input: &Value,
    scope: &EvalScope,
) -> Result<bool, WorkflowError> {
    let when_slot = FieldSlot {
        inner: when.clone(),
    };
    if let Field::Present(expr) = inspect_slot(&when_slot)
        && !evaluate_bool_expression(expr, input, scope)?
    {
        return Ok(false);
    }
    let except_slot = FieldSlot {
        inner: except_when.clone(),
    };
    if let Field::Present(expr) = inspect_slot(&except_slot)
        && evaluate_bool_expression(expr, input, scope)?
    {
        return Ok(false);
    }
    Ok(true)
}
