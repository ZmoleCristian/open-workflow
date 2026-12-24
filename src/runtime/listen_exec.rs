#[cfg(feature = "asyncapi")]
use crate::config::DEFAULT_WAIT_POLL_INTERVAL;
use crate::config::{Field, FieldSlot, inspect_slot, pop_deque_front};
use crate::error::WorkflowError;
use crate::events::{CloudEvent, CorrelationState, event_matches_filter};
use crate::expression::{EvalScope, evaluate_bool_expression};
use crate::model::{
    AnyUntil, EventConsumptionStrategy, EventFilter, EventReadMode, FlowDirective, ListenTask,
    SubscriptionIterator,
};
#[cfg(feature = "asyncapi")]
use crate::model::{AsyncApiConsumeStop, AsyncApiSubscription};
#[cfg(feature = "asyncapi")]
use crate::runtime::context::resolve_duration_spec;
use crate::runtime::context::{ExecState, apply_data_transform, validate_schema};
use crate::runtime::engine::{TaskFlowOutcome, execute_task_list_boxed};
use crate::runtime::state::WorkflowEngine;
#[cfg(feature = "asyncapi")]
use crate::transport::AsyncApiTarget;
use serde_json::Value;
use std::collections::VecDeque;
use tokio::sync::broadcast;

struct ListenContext<'a> {
    input: &'a Value,
    scope: &'a EvalScope,
    read_mode: &'a EventReadMode,
    foreach: &'a Option<SubscriptionIterator>,
    pointer: &'a str,
}

struct ConsumedItems {
    values: Vec<Value>,
    ended_workflow: bool,
}

pub async fn execute_listen_task(
    listen: &ListenTask,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskFlowOutcome, WorkflowError> {
    let mut rx = engine.event_bus.subscribe();
    let mut correlation = CorrelationState::new();
    let has_correlation = strategy_has_correlation(&listen.to);
    if has_correlation {
        state.emit_wf_correlation_started(engine);
    }
    let ctx = ListenContext {
        input,
        scope,
        read_mode: &listen.read,
        foreach: &listen.foreach,
        pointer,
    };
    let consumed =
        consume_strategy(&listen.to, &mut rx, &ctx, &mut correlation, state, engine).await?;
    if has_correlation {
        state.emit_wf_correlation_completed(engine, &correlation.keys);
    }
    let directive = if consumed.ended_workflow {
        Field::Present(FlowDirective::End)
    } else {
        Field::Absent
    };
    Ok(TaskFlowOutcome {
        output: Value::Array(consumed.values),
        directive,
    })
}

async fn consume_strategy(
    strategy: &EventConsumptionStrategy,
    rx: &mut broadcast::Receiver<CloudEvent>,
    ctx: &ListenContext<'_>,
    correlation: &mut CorrelationState,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<ConsumedItems, WorkflowError> {
    match strategy {
        EventConsumptionStrategy::One(filter) => {
            consume_one(filter, rx, ctx, correlation, state, engine).await
        }
        EventConsumptionStrategy::All(filters) => {
            consume_all(filters, rx, ctx, correlation, state, engine).await
        }
        EventConsumptionStrategy::Any { filters, until } => {
            consume_any(filters, until, rx, ctx, correlation, state, engine).await
        }
    }
}

async fn consume_one(
    filter: &EventFilter,
    rx: &mut broadcast::Receiver<CloudEvent>,
    ctx: &ListenContext<'_>,
    correlation: &mut CorrelationState,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<ConsumedItems, WorkflowError> {
    loop {
        state.check_control(engine).await?;
        let event = recv_event(rx).await?;
        if event_matches_filter(&event, filter, ctx.input, ctx.scope, correlation)? {
            let item = process_consumed_item(
                event.read_as(ctx.read_mode)?,
                0,
                ctx.foreach,
                ctx.pointer,
                state,
                engine,
            )
            .await?;
            return Ok(ConsumedItems {
                values: vec![item.value],
                ended_workflow: item.ended_workflow,
            });
        }
    }
}

async fn consume_all(
    filters: &[EventFilter],
    rx: &mut broadcast::Receiver<CloudEvent>,
    ctx: &ListenContext<'_>,
    correlation: &mut CorrelationState,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<ConsumedItems, WorkflowError> {
    let mut matched = vec![false; filters.len()];
    let mut queue: VecDeque<Value> = VecDeque::new();
    let mut results = Vec::with_capacity(filters.len());
    while matched.iter().any(|done| !done) {
        state.check_control(engine).await?;
        let event = recv_event(rx).await?;
        for (idx, filter) in filters.iter().enumerate() {
            if !matched[idx]
                && event_matches_filter(&event, filter, ctx.input, ctx.scope, correlation)?
            {
                matched[idx] = true;
                queue.push_back(event.read_as(ctx.read_mode)?);
                break;
            }
        }
        while let Field::Present(raw_item) = pop_deque_front(&mut queue) {
            let item_idx = results.len();
            let processed =
                process_consumed_item(raw_item, item_idx, ctx.foreach, ctx.pointer, state, engine)
                    .await?;
            results.push(processed.value);
            if processed.ended_workflow {
                return Ok(ConsumedItems {
                    values: results,
                    ended_workflow: true,
                });
            }
        }
    }
    Ok(ConsumedItems {
        values: results,
        ended_workflow: false,
    })
}

async fn consume_any(
    filters: &[EventFilter],
    until: &Option<Box<AnyUntil>>,
    rx: &mut broadcast::Receiver<CloudEvent>,
    ctx: &ListenContext<'_>,
    correlation: &mut CorrelationState,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<ConsumedItems, WorkflowError> {
    let mut results = Vec::new();
    let until_slot = FieldSlot {
        inner: until.clone(),
    };
    let mut until_all_matched = init_until_matched(&until_slot);

    loop {
        state.check_control(engine).await?;
        let event = recv_event(rx).await?;
        if should_stop_on_until_event(
            &until_slot,
            &event,
            ctx.input,
            ctx.scope,
            correlation,
            &mut until_all_matched,
        )? {
            return Ok(ConsumedItems {
                values: results,
                ended_workflow: false,
            });
        }
        if matches_any_filter(&event, filters, ctx.input, ctx.scope, correlation)? {
            let item_idx = results.len();
            let processed = process_consumed_item(
                event.read_as(ctx.read_mode)?,
                item_idx,
                ctx.foreach,
                ctx.pointer,
                state,
                engine,
            )
            .await?;
            results.push(processed.value);
            if processed.ended_workflow {
                return Ok(ConsumedItems {
                    values: results,
                    ended_workflow: true,
                });
            }
            if should_stop_after_any_match(&until_slot, &results, state, engine)? {
                return Ok(ConsumedItems {
                    values: results,
                    ended_workflow: false,
                });
            }
        }
    }
}

fn init_until_matched(until_slot: &FieldSlot<Box<AnyUntil>>) -> Vec<bool> {
    match inspect_slot(until_slot) {
        Field::Present(u) => match u.as_ref() {
            AnyUntil::Strategy(EventConsumptionStrategy::All(u_filters)) => {
                vec![false; u_filters.len()]
            }
            _ => Vec::new(),
        },
        Field::Absent => Vec::new(),
    }
}

fn should_stop_on_until_event(
    until_slot: &FieldSlot<Box<AnyUntil>>,
    event: &CloudEvent,
    input: &Value,
    scope: &EvalScope,
    correlation: &mut CorrelationState,
    until_all_matched: &mut [bool],
) -> Result<bool, WorkflowError> {
    let Field::Present(u) = inspect_slot(until_slot) else {
        return Ok(false);
    };
    let AnyUntil::Strategy(stop_strategy) = u.as_ref() else {
        return Ok(false);
    };
    check_until_event_strategy(
        stop_strategy,
        event,
        input,
        scope,
        correlation,
        until_all_matched,
    )
}

fn matches_any_filter(
    event: &CloudEvent,
    filters: &[EventFilter],
    input: &Value,
    scope: &EvalScope,
    correlation: &mut CorrelationState,
) -> Result<bool, WorkflowError> {
    if filters.is_empty() {
        return Ok(true);
    }
    for filter in filters {
        if event_matches_filter(event, filter, input, scope, correlation)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn should_stop_after_any_match(
    until_slot: &FieldSlot<Box<AnyUntil>>,
    results: &[Value],
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<bool, WorkflowError> {
    match inspect_slot(until_slot) {
        Field::Absent => Ok(true),
        Field::Present(u) => match u.as_ref() {
            AnyUntil::Expression(expr) => {
                let current_scope = state.scope_with_context(engine);
                let arr_val = Value::Array(results.to_vec());
                evaluate_bool_expression(expr, &arr_val, &current_scope)
            }
            AnyUntil::Strategy(_) => Ok(false),
        },
    }
}

fn check_until_event_strategy(
    strategy: &EventConsumptionStrategy,
    event: &CloudEvent,
    input: &Value,
    scope: &EvalScope,
    correlation: &mut CorrelationState,
    all_matched: &mut [bool],
) -> Result<bool, WorkflowError> {
    match strategy {
        EventConsumptionStrategy::One(filter) => {
            event_matches_filter(event, filter, input, scope, correlation)
        }
        EventConsumptionStrategy::Any { filters, .. } => {
            if filters.is_empty() {
                return Ok(true);
            }
            for filter in filters {
                if event_matches_filter(event, filter, input, scope, correlation)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        EventConsumptionStrategy::All(filters) => {
            for (idx, filter) in filters.iter().enumerate() {
                if !all_matched[idx]
                    && event_matches_filter(event, filter, input, scope, correlation)?
                {
                    all_matched[idx] = true;
                    break;
                }
            }
            Ok(all_matched.iter().all(|done| *done))
        }
    }
}

#[cfg(feature = "asyncapi")]
pub async fn execute_asyncapi_subscription(
    target: AsyncApiTarget,
    sub: &AsyncApiSubscription,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskFlowOutcome, WorkflowError> {
    let res =
        run_asyncapi_subscription_loop(&target, sub, pointer, input, scope, state, engine).await;
    match engine.asyncapi_broker.close_subscription(target).await {
        Ok(()) => {}
        Err(err) => {
            tracing::warn!(error = %err, "AsyncAPI subscription close failed");
        }
    }
    res
}

#[cfg(feature = "asyncapi")]
async fn run_asyncapi_subscription_loop(
    target: &AsyncApiTarget,
    sub: &AsyncApiSubscription,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskFlowOutcome, WorkflowError> {
    let for_slot = FieldSlot {
        inner: sub.consume.for_duration.clone(),
    };
    let deadline = match inspect_slot(&for_slot) {
        Field::Present(dur_spec) => {
            let dur = resolve_duration_spec(dur_spec, input, scope)?;
            let chrono_dur = chrono::Duration::from_std(dur).map_err(|err| {
                WorkflowError::configuration(format!("subscription duration overflow: {err}"))
            })?;
            Field::Present(engine.clock.now() + chrono_dur)
        }
        Field::Absent => Field::Absent,
    };
    let mut results = Vec::new();
    loop {
        if let Field::Present(end_time) = deadline
            && engine.clock.now() >= end_time
        {
            break;
        }
        if let AsyncApiConsumeStop::Until(until_expr) = &sub.consume.stop {
            let cur_scope = state.scope_with_context(engine);
            if evaluate_bool_expression(until_expr, input, &cur_scope)? {
                break;
            }
        }
        if let AsyncApiConsumeStop::Amount(limit) = sub.consume.stop {
            let count = u64::try_from(results.len())
                .map_err(|err| WorkflowError::runtime(format!("count overflow: {err}")))?;
            if count >= limit {
                break;
            }
        }
        state.check_control(engine).await?;
        let next_msg = engine.asyncapi_broker.receive(target.clone()).await?;
        let Field::Present(inbound) = next_msg else {
            engine.clock.sleep(DEFAULT_WAIT_POLL_INTERVAL).await;
            continue;
        };
        let msg_val = inbound.to_json_value();
        let filter_slot = FieldSlot {
            inner: sub.filter.clone(),
        };
        if let Field::Present(filter_expr) = inspect_slot(&filter_slot) {
            let cur_scope = state.scope_with_context(engine);
            if !evaluate_bool_expression(filter_expr, &msg_val, &cur_scope)? {
                continue;
            }
        }
        let item_idx = results.len();
        let processed =
            process_consumed_item(msg_val, item_idx, &sub.foreach, pointer, state, engine).await?;
        results.push(processed.value);
        if processed.ended_workflow {
            return Ok(TaskFlowOutcome {
                output: Value::Array(results),
                directive: Field::Present(FlowDirective::End),
            });
        }
        if let AsyncApiConsumeStop::While(while_expr) = &sub.consume.stop {
            let cur_scope = state.scope_with_context(engine);
            if !evaluate_bool_expression(while_expr, input, &cur_scope)? {
                break;
            }
        }
    }
    Ok(TaskFlowOutcome {
        output: Value::Array(results),
        directive: Field::Absent,
    })
}

struct ProcessedItem {
    value: Value,
    ended_workflow: bool,
}

async fn process_consumed_item(
    item: Value,
    index: usize,
    foreach: &Option<SubscriptionIterator>,
    pointer: &str,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<ProcessedItem, WorkflowError> {
    let iter_slot = FieldSlot {
        inner: foreach.clone(),
    };
    let Field::Present(iter_cfg) = inspect_slot(&iter_slot) else {
        return Ok(ProcessedItem {
            value: item,
            ended_workflow: false,
        });
    };
    let prev_item = state.extra_vars.insert(iter_cfg.item.clone(), item.clone());
    let prev_at = state
        .extra_vars
        .insert(iter_cfg.at.clone(), Value::from(index));
    let res = run_foreach_body(iter_cfg, item, pointer, state, engine).await;
    restore_var(&mut state.extra_vars, &iter_cfg.item, prev_item);
    restore_var(&mut state.extra_vars, &iter_cfg.at, prev_at);
    res
}

async fn run_foreach_body(
    iter_cfg: &SubscriptionIterator,
    item: Value,
    pointer: &str,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<ProcessedItem, WorkflowError> {
    let (raw_out, ended_workflow) = if iter_cfg.do_tasks.is_empty() {
        (item, false)
    } else {
        let iter_ptr = format!("{pointer}/foreach/do");
        let outcome =
            execute_task_list_boxed(&iter_cfg.do_tasks, &iter_ptr, item, state, engine).await?;
        (outcome.output, outcome.ended_workflow)
    };
    let cur_scope = state.scope_with_context(engine);
    let mut final_out = raw_out;
    for output_spec in iter_cfg.output.iter() {
        for as_expr in output_spec.r#as.iter() {
            final_out = apply_data_transform(as_expr, &final_out, &cur_scope)?;
        }
        for schema_spec in output_spec.schema.iter() {
            validate_schema(
                schema_spec,
                &final_out,
                state,
                engine,
                &final_out,
                &cur_scope,
            )
            .await?;
        }
    }
    for export_spec in iter_cfg.export.iter() {
        let export_scope = state
            .scope_with_context(engine)
            .with_var("output", final_out.clone());
        let as_slot = FieldSlot {
            inner: export_spec.r#as.clone(),
        };
        let new_ctx = match inspect_slot(&as_slot) {
            Field::Present(as_expr) => apply_data_transform(as_expr, &final_out, &export_scope)?,
            Field::Absent => state.context.clone(),
        };
        for schema_spec in export_spec.schema.iter() {
            validate_schema(
                schema_spec,
                &new_ctx,
                state,
                engine,
                &final_out,
                &export_scope,
            )
            .await?;
        }
        state.context = new_ctx;
    }
    Ok(ProcessedItem {
        value: final_out,
        ended_workflow,
    })
}

fn restore_var(
    vars: &mut std::collections::BTreeMap<String, Value>,
    key: &str,
    previous: Option<Value>,
) {
    let slot = FieldSlot { inner: previous };
    match inspect_slot(&slot) {
        Field::Present(old) => {
            vars.insert(key.to_owned(), old.clone());
        }
        Field::Absent => {
            vars.remove(key);
        }
    }
}

async fn recv_event(rx: &mut broadcast::Receiver<CloudEvent>) -> Result<CloudEvent, WorkflowError> {
    loop {
        match rx.recv().await {
            Ok(ev) => return Ok(ev),
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                tracing::warn!(skipped, "event listener lagged on broadcast channel");
            }
            Err(broadcast::error::RecvError::Closed) => {
                return Err(WorkflowError::runtime("event bus channel closed"));
            }
        }
    }
}

fn strategy_has_correlation(strategy: &EventConsumptionStrategy) -> bool {
    match strategy {
        EventConsumptionStrategy::One(f) => !f.correlate.is_empty(),
        EventConsumptionStrategy::All(list) => list.iter().any(|f| !f.correlate.is_empty()),
        EventConsumptionStrategy::Any { filters, .. } => {
            filters.iter().any(|f| !f.correlate.is_empty())
        }
    }
}
