use crate::config::{Field, FieldSlot, inspect_slot, lookup_btree};
use crate::error::WorkflowError;
use crate::events::cloud_event::CloudEvent;
use crate::expression::{
    EvalScope, evaluate_bool_expression, evaluate_expression_field, evaluate_string_template,
    is_wrapped_expression, value_to_display_string,
};
use crate::model::{EventFilter, EventProperties};
use regex::Regex;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct CorrelationState {
    pub keys: BTreeMap<String, Value>,
}

impl CorrelationState {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            keys: BTreeMap::new(),
        }
    }
}

pub fn event_matches_filter(
    event: &CloudEvent,
    filter: &EventFilter,
    input: &Value,
    scope: &EvalScope,
    correlation: &mut CorrelationState,
) -> Result<bool, WorkflowError> {
    if !properties_match(event, &filter.with, input, scope)? {
        return Ok(false);
    }
    let envelope = event.to_envelope_value()?;
    let mut staged = correlation.keys.clone();
    for (corr_name, corr) in &filter.correlate {
        let extracted = evaluate_expression_field(&corr.from, &envelope, scope)?;
        if extracted.is_null() {
            return Ok(false);
        }
        let expect_slot = FieldSlot {
            inner: corr.expect.clone(),
        };
        match inspect_slot(&expect_slot) {
            Field::Present(expect_raw) => {
                let expected = if is_wrapped_expression(expect_raw) {
                    evaluate_expression_field(expect_raw, input, scope)?
                } else {
                    Value::String(expect_raw.clone())
                };
                if extracted != expected {
                    return Ok(false);
                }
                staged.insert(corr_name.clone(), extracted);
            }
            Field::Absent => match lookup_btree(&staged, corr_name) {
                Field::Present(bound) => {
                    if *bound != extracted {
                        return Ok(false);
                    }
                }
                Field::Absent => {
                    staged.insert(corr_name.clone(), extracted);
                }
            },
        }
    }
    correlation.keys = staged;
    Ok(true)
}

fn properties_match(
    event: &CloudEvent,
    props: &EventProperties,
    input: &Value,
    scope: &EvalScope,
) -> Result<bool, WorkflowError> {
    if !match_opt_str(&props.id, &Some(event.id.clone()), input, scope)? {
        return Ok(false);
    }
    if !match_opt_str(&props.source, &Some(event.source.clone()), input, scope)? {
        return Ok(false);
    }
    if !match_opt_str(
        &props.event_type,
        &Some(event.event_type.clone()),
        input,
        scope,
    )? {
        return Ok(false);
    }
    if !match_opt_str(&props.time, &Some(event.time.clone()), input, scope)? {
        return Ok(false);
    }
    if !match_opt_str(&props.subject, &event.subject, input, scope)? {
        return Ok(false);
    }
    if !match_opt_str(&props.datacontenttype, &event.datacontenttype, input, scope)? {
        return Ok(false);
    }
    if !match_opt_str(&props.dataschema, &event.dataschema, input, scope)? {
        return Ok(false);
    }
    if !match_event_data(&props.data, &event.data, input, scope)? {
        return Ok(false);
    }
    for (ext_key, expected_val) in &props.extensions {
        let Some(actual_val) = event.extensions.get(ext_key) else {
            return Ok(false);
        };
        if !match_value_pattern(expected_val, actual_val, input, scope)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn match_opt_str(
    expected: &Option<String>,
    actual: &Option<String>,
    input: &Value,
    scope: &EvalScope,
) -> Result<bool, WorkflowError> {
    let Some(pattern_raw) = expected else {
        return Ok(true);
    };
    let Some(actual_text) = actual else {
        return Ok(false);
    };
    let expected_text = if is_wrapped_expression(pattern_raw) || pattern_raw.contains("${") {
        let val = evaluate_string_template(pattern_raw, input, scope)?;
        value_to_display_string(&val)
    } else {
        pattern_raw.clone()
    };
    if actual_text == &expected_text {
        return Ok(true);
    }
    match Regex::new(&format!("^(?:{expected_text})$")) {
        Ok(re) => Ok(re.is_match(actual_text)),
        Err(err) => Err(WorkflowError::expression(format!(
            "invalid regex '{expected_text}' in event filter: {err}"
        ))),
    }
}

fn match_event_data(
    expected: &Option<Value>,
    actual: &Option<Value>,
    input: &Value,
    scope: &EvalScope,
) -> Result<bool, WorkflowError> {
    let Some(expected_val) = expected else {
        return Ok(true);
    };
    let Some(actual_val) = actual else {
        return Ok(false);
    };
    match expected_val {
        Value::String(expr) if is_wrapped_expression(expr) => {
            evaluate_bool_expression(expr, actual_val, scope)
        }
        other => match_value_pattern(other, actual_val, input, scope),
    }
}

fn match_value_pattern(
    expected: &Value,
    actual: &Value,
    input: &Value,
    scope: &EvalScope,
) -> Result<bool, WorkflowError> {
    match expected {
        Value::String(text) if is_wrapped_expression(text) => {
            let evaluated = evaluate_expression_field(text, input, scope)?;
            Ok(actual == &evaluated)
        }
        Value::String(text) => match actual {
            Value::String(actual_str) => {
                if actual_str == text {
                    return Ok(true);
                }
                match Regex::new(&format!("^(?:{text})$")) {
                    Ok(re) => Ok(re.is_match(actual_str)),
                    Err(err) => Err(WorkflowError::expression(format!(
                        "invalid regex '{text}' in event filter: {err}"
                    ))),
                }
            }
            _ => Ok(false),
        },
        Value::Object(exp_map) => {
            let Value::Object(act_map) = actual else {
                return Ok(false);
            };
            for (k, v) in exp_map {
                let Some(act_v) = act_map.get(k) else {
                    return Ok(false);
                };
                if !match_value_pattern(v, act_v, input, scope)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        other => Ok(actual == other),
    }
}
