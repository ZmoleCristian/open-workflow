use crate::clock::Clock;
use crate::config::{
    DEFAULT_WAIT_POLL_INTERVAL, Field, FieldSlot, inspect_slot, lookup_btree, lookup_json_key,
};
use crate::error::WorkflowError;
use crate::events::{CloudEvent, EventBus};
use crate::expression::{
    EvalScope, evaluate_bool_expression, evaluate_expression_field, evaluate_value_template,
};
use crate::helpers::host::{
    EvidenceCollector, HostResources, HostTaskError, ObservationStatus, WaitObserver,
};
use crate::helpers::model::WaitAlternative;
use crate::helpers::types::{
    DispatchState, ErrorCategory, EvidenceItem, FieldLookup, HelperFailure,
};
use crate::model::{EvaluateMode, SchemaSource, SchemaSpec};
use crate::schema::validate_against_schema_doc;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

pub fn build_helper_scope(input: &Value, locals: &BTreeMap<String, Value>) -> EvalScope {
    let mut scope = EvalScope::new(EvaluateMode::Strict).with_var("input", input.clone());
    let mut locals_obj = Map::new();
    for (k, v) in locals {
        scope.insert_var(k.clone(), v.clone());
        locals_obj.insert(k.clone(), v.clone());
    }
    scope.insert_var("locals", Value::Object(locals_obj));
    scope
}

pub fn lookup_typed_path(root: &Value, path: &[&str]) -> FieldLookup {
    let mut cursor = root;
    for segment in path {
        let Value::Object(map) = cursor else {
            return FieldLookup::Absent;
        };
        match lookup_json_key(map, segment) {
            Field::Present(next) => {
                cursor = next;
            }
            Field::Absent => return FieldLookup::Absent,
        }
    }
    FieldLookup::Present(cursor.clone())
}

pub fn eval_helper_value(
    template: &Value,
    input: &Value,
    locals: &BTreeMap<String, Value>,
) -> Result<Value, WorkflowError> {
    let scope = build_helper_scope(input, locals);
    evaluate_value_template(template, input, &scope)
}

pub fn eval_helper_expr(
    expr: &str,
    input: &Value,
    locals: &BTreeMap<String, Value>,
) -> Result<Value, WorkflowError> {
    let scope = build_helper_scope(input, locals);
    evaluate_expression_field(expr, input, &scope)
}

pub fn eval_helper_bool(
    expr: &str,
    input: &Value,
    locals: &BTreeMap<String, Value>,
) -> Result<bool, WorkflowError> {
    let scope = build_helper_scope(input, locals);
    evaluate_bool_expression(expr, input, &scope)
}

pub fn validate_helper_schema(schema_doc: &Value, instance: &Value) -> Result<(), WorkflowError> {
    let spec = SchemaSpec {
        format: "json".to_owned(),
        source: SchemaSource::Inline(schema_doc.clone()),
    };
    validate_against_schema_doc(&spec, schema_doc, instance)
}

pub struct WaitAnyInput<'a> {
    pub alternatives: &'a [WaitAlternative],
    pub timeout_ms: u64,
    pub poll_interval_ms: Option<u64>,
    pub initial_delay_ms: u64,
    pub stable_for_ms: u64,
    pub fallback: Option<&'a Value>,
    pub input: &'a Value,
    pub locals: &'a BTreeMap<String, Value>,
    pub observers: &'a BTreeMap<String, Arc<dyn WaitObserver>>,
    pub resources: &'a HostResources,
    pub clock: &'a dyn Clock,
    pub event_bus: &'a dyn EventBus,
}

pub async fn execute_wait_any(params: WaitAnyInput<'_>) -> Result<Value, HostTaskError> {
    if params.alternatives.is_empty() {
        return Err(HostTaskError::not_started(
            ErrorCategory::Configuration,
            WorkflowError::configuration("wait_any requires at least one alternative"),
        ));
    }
    let timeout_dur = Duration::from_millis(params.timeout_ms);
    let poll_ms_slot = FieldSlot {
        inner: params.poll_interval_ms,
    };
    let poll_dur = match inspect_slot(&poll_ms_slot) {
        Field::Present(ms) => Duration::from_millis((*ms).max(1)),
        Field::Absent => DEFAULT_WAIT_POLL_INTERVAL,
    };
    let chrono_timeout = chrono::Duration::from_std(timeout_dur).map_err(|err| {
        HostTaskError::not_started(
            ErrorCategory::Configuration,
            WorkflowError::configuration(format!("invalid wait_any timeout: {err}")),
        )
    })?;
    let deadline = params
        .clock
        .now()
        .checked_add_signed(chrono_timeout)
        .ok_or_else(|| {
            HostTaskError::not_started(
                ErrorCategory::Configuration,
                WorkflowError::configuration("wait_any deadline overflow"),
            )
        })?;
    let mut event_rx = params.event_bus.subscribe();
    let mut since = vec![None; params.alternatives.len()];
    let expired = || handle_wait_timeout(params.fallback, params.input, params.locals);
    // Subscribe before delaying the first sample. Events are discrete, not levels.
    if params.initial_delay_ms > 0 {
        params
            .clock
            .sleep(Duration::from_millis(params.initial_delay_ms).min(timeout_dur))
            .await;
    }

    loop {
        let remaining = deadline
            .signed_duration_since(params.clock.now())
            .to_std()
            .unwrap_or_default();
        let mut next_poll = poll_dur;
        let observed = tokio::select! {
            biased;
            result = poll_alternatives_once(&params, &mut since, &mut next_poll) => result?,
            () = params.clock.sleep(remaining) => return expired(),
        };
        if let Field::Present(winner) = observed {
            return Ok(winner);
        }
        if params.clock.now() >= deadline {
            return handle_wait_timeout(params.fallback, params.input, params.locals);
        }
        let remaining = deadline.signed_duration_since(params.clock.now());
        let step_sleep = match remaining.to_std() {
            Ok(rem) => rem.min(next_poll),
            Err(err) => {
                tracing::warn!(error = %err, "wait_any deadline already elapsed");
                return handle_wait_timeout(params.fallback, params.input, params.locals);
            }
        };
        tokio::select! {
            () = params.clock.sleep(step_sleep) => {}
            recv = event_rx.recv() => {
                match recv {
                    Ok(ev) => {
                        if let Field::Present(ev_winner) = match_event_to_alternative(&params, &ev) {
                            return Ok(ev_winner);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "wait_any event recv error");
                    }
                }
            }
        }
    }
}

async fn poll_alternatives_once(
    params: &WaitAnyInput<'_>,
    since: &mut [Option<chrono::DateTime<chrono::Utc>>],
    next_poll: &mut Duration,
) -> Result<Field<Value>, HostTaskError> {
    for (alt, first) in params.alternatives.iter().zip(since) {
        if alt.event_type.iter().count() > 0 && alt.observer.is_empty() {
            continue;
        }
        let Field::Present(observer) = lookup_btree(params.observers, &alt.observer) else {
            return Err(HostTaskError::not_started(
                ErrorCategory::Configuration,
                WorkflowError::configuration(format!(
                    "unknown wait_any observer '{}'",
                    alt.observer
                )),
            ));
        };
        let args = eval_helper_value(&alt.with, params.input, params.locals)
            .map_err(|err| HostTaskError::not_started(ErrorCategory::Validation, err))?;
        match observer.poll_condition(args, params.resources).await? {
            ObservationStatus::Matched(payload) => {
                let stable =
                    Duration::from_millis(alt.stable_for_ms.unwrap_or(params.stable_for_ms));
                let now = params.clock.now();
                let elapsed = now
                    .signed_duration_since(*first.get_or_insert(now))
                    .to_std()
                    .unwrap_or_default();
                if elapsed >= stable {
                    return Ok(Field::Present(build_wait_winner(&alt.name, payload)));
                }
                // A tentative match must not prevent a later decisive alternative from winning.
                *next_poll = (*next_poll).min(stable - elapsed);
            }
            ObservationStatus::Pending => *first = None,
        }
    }
    Ok(Field::Absent)
}

fn match_event_to_alternative(params: &WaitAnyInput<'_>, event: &CloudEvent) -> Field<Value> {
    for alt in params.alternatives {
        for expected_type in alt.event_type.iter() {
            if &event.event_type == expected_type {
                let payload = FieldSlot {
                    inner: event.data.clone(),
                }
                .resolve_or(Value::Null);
                return Field::Present(build_wait_winner(&alt.name, payload));
            }
        }
    }
    Field::Absent
}

fn handle_wait_timeout(
    fallback: Option<&Value>,
    input: &Value,
    locals: &BTreeMap<String, Value>,
) -> Result<Value, HostTaskError> {
    let slot = FieldSlot {
        inner: fallback.cloned(),
    };
    match inspect_slot(&slot) {
        Field::Present(fb_tpl) => {
            let evaluated = eval_helper_value(fb_tpl, input, locals)
                .map_err(|err| HostTaskError::completed_failed(ErrorCategory::Validation, err))?;
            Ok(build_wait_winner("timeout", evaluated))
        }
        Field::Absent => Err(HostTaskError {
            category: ErrorCategory::Timeout,
            dispatch_state: DispatchState::CompletedFailed,
            error: WorkflowError::timeout("wait_any deadline expired"),
        }),
    }
}

fn build_wait_winner(name: &str, payload: Value) -> Value {
    let mut map = Map::new();
    map.insert("name".to_owned(), Value::String(name.to_owned()));
    map.insert("payload".to_owned(), payload);
    Value::Object(map)
}

pub async fn collect_failure_evidence(
    collector: Field<&Arc<dyn EvidenceCollector>>,
    failure: &HelperFailure,
    resources: &HostResources,
) -> Vec<EvidenceItem> {
    let mut out = Vec::new();
    if let Field::Present(c) = collector {
        match c.collect_on_failure(failure, resources).await {
            Ok(items) => out.extend(items),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    original_error = %failure.underlying_error,
                    "evidence collection failed; preserving original helper failure"
                );
            }
        }
    }
    out
}
