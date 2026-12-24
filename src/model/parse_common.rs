use crate::config::{
    DEFAULT_EVALUATE_LANGUAGE, DEFAULT_EVALUATE_MODE, DEFAULT_SCHEMA_FORMAT, Field,
};
use crate::error::RuntimeError;
use crate::model::common::{
    Backoff, Document, DurationParts, DurationSpec, Endpoint, EndpointConfig, ErrorDefinition,
    ErrorFilter, EvaluateConfig, EvaluateMode, ExportSpec, ExternalResource, FlowDirective,
    InputSpec, Jitter, OutputSpec, RetryLimit, RetryPolicy, SchemaSource, SchemaSpec, TimeoutRef,
    TimeoutSpec,
};
use crate::model::parse_auth::parse_auth_policy_ref;
use crate::model::parse_helpers::{
    get_field, get_opt_map, get_opt_str, get_opt_u16, get_opt_u64, get_req_str, get_req_value,
    parse_err, reject_unknown_keys, require_object, require_str, require_u16,
};
use serde_json::Value;
use std::collections::BTreeMap;

pub fn parse_document(value: &Value, path: &str) -> Result<Document, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(
        map,
        &[
            "dsl",
            "namespace",
            "name",
            "version",
            "title",
            "summary",
            "tags",
            "metadata",
        ],
        path,
    )?;
    Ok(Document {
        dsl: get_req_str(map, "dsl", path)?,
        namespace: get_req_str(map, "namespace", path)?,
        name: get_req_str(map, "name", path)?,
        version: get_req_str(map, "version", path)?,
        title: get_opt_str(map, "title", path)?.into_slot().inner,
        summary: get_opt_str(map, "summary", path)?.into_slot().inner,
        tags: get_opt_map(map, "tags", path)?,
        metadata: get_opt_map(map, "metadata", path)?,
    })
}

pub fn parse_evaluate(value: &Value, path: &str) -> Result<EvaluateConfig, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["language", "mode"], path)?;
    let language = get_opt_str(map, "language", path)?
        .resolve_or_else(|| DEFAULT_EVALUATE_LANGUAGE.to_owned());
    let mode_text =
        get_opt_str(map, "mode", path)?.resolve_or_else(|| DEFAULT_EVALUATE_MODE.to_owned());
    let mode = match mode_text.as_str() {
        "strict" => EvaluateMode::Strict,
        "loose" => EvaluateMode::Loose,
        other => {
            return Err(parse_err(
                path,
                format!("invalid evaluate.mode '{other}', expected 'strict' or 'loose'"),
            ));
        }
    };
    Ok(EvaluateConfig { language, mode })
}

pub fn parse_input_spec(value: &Value, path: &str) -> Result<InputSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["schema", "from"], path)?;
    let schema = match get_field(map, "schema") {
        Field::Present(v) => Some(parse_schema_spec(v, &format!("{path}.schema"))?),
        Field::Absent => None,
    };
    let from = match get_field(map, "from") {
        Field::Present(v) => {
            validate_expr_or_obj(v, &format!("{path}.from"))?;
            Some(v.clone())
        }
        Field::Absent => None,
    };
    Ok(InputSpec { schema, from })
}

pub fn parse_output_spec(value: &Value, path: &str) -> Result<OutputSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["schema", "as"], path)?;
    let schema = match get_field(map, "schema") {
        Field::Present(v) => Some(parse_schema_spec(v, &format!("{path}.schema"))?),
        Field::Absent => None,
    };
    let r#as = match get_field(map, "as") {
        Field::Present(v) => {
            validate_expr_or_obj(v, &format!("{path}.as"))?;
            Some(v.clone())
        }
        Field::Absent => None,
    };
    Ok(OutputSpec { schema, r#as })
}

pub fn parse_export_spec(value: &Value, path: &str) -> Result<ExportSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["schema", "as"], path)?;
    let schema = match get_field(map, "schema") {
        Field::Present(v) => Some(parse_schema_spec(v, &format!("{path}.schema"))?),
        Field::Absent => None,
    };
    let r#as = match get_field(map, "as") {
        Field::Present(v) => {
            validate_expr_or_obj(v, &format!("{path}.as"))?;
            Some(v.clone())
        }
        Field::Absent => None,
    };
    Ok(ExportSpec { schema, r#as })
}

fn validate_expr_or_obj(value: &Value, path: &str) -> Result<(), RuntimeError> {
    match value {
        Value::String(_) | Value::Object(_) => Ok(()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => {
            Err(parse_err(path, "expected string expression or object"))
        }
    }
}

pub fn parse_schema_spec(value: &Value, path: &str) -> Result<SchemaSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["format", "document", "resource"], path)?;
    let format =
        get_opt_str(map, "format", path)?.resolve_or_else(|| DEFAULT_SCHEMA_FORMAT.to_owned());
    let has_doc = map.contains_key("document");
    let has_res = map.contains_key("resource");
    if has_doc == has_res {
        return Err(parse_err(
            path,
            "schema must specify exactly one of 'document' or 'resource'",
        ));
    }
    let source = match get_field(map, "document") {
        Field::Present(doc) => SchemaSource::Inline(doc.clone()),
        Field::Absent => {
            let res = get_req_value(map, "resource", path)?;
            SchemaSource::External(parse_external_resource(res, &format!("{path}.resource"))?)
        }
    };
    Ok(SchemaSpec { format, source })
}

pub fn parse_duration_spec(value: &Value, path: &str) -> Result<DurationSpec, RuntimeError> {
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.starts_with("${") && trimmed.ends_with('}') {
                Ok(DurationSpec::Expression(text.clone()))
            } else {
                Ok(DurationSpec::Iso8601(text.clone()))
            }
        }
        Value::Object(map) => {
            reject_unknown_keys(
                map,
                &["days", "hours", "minutes", "seconds", "milliseconds"],
                path,
            )?;
            if map.is_empty() {
                return Err(parse_err(
                    path,
                    "inline duration must specify at least one unit",
                ));
            }
            Ok(DurationSpec::Inline(DurationParts {
                days: get_opt_u64(map, "days", path)?.into_slot().inner,
                hours: get_opt_u64(map, "hours", path)?.into_slot().inner,
                minutes: get_opt_u64(map, "minutes", path)?.into_slot().inner,
                seconds: get_opt_u64(map, "seconds", path)?.into_slot().inner,
                milliseconds: get_opt_u64(map, "milliseconds", path)?.into_slot().inner,
            }))
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => Err(parse_err(
            path,
            "expected duration object or ISO 8601 string",
        )),
    }
}

pub fn parse_timeout_spec(value: &Value, path: &str) -> Result<TimeoutSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["after"], path)?;
    let after_val = get_req_value(map, "after", path)?;
    Ok(TimeoutSpec {
        after: parse_duration_spec(after_val, &format!("{path}.after"))?,
    })
}

pub fn parse_timeout_ref(value: &Value, path: &str) -> Result<TimeoutRef, RuntimeError> {
    match value {
        Value::String(name) => Ok(TimeoutRef::Named(name.clone())),
        Value::Object(_) => Ok(TimeoutRef::Inline(parse_timeout_spec(value, path)?)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => {
            Err(parse_err(path, "expected timeout object or reference name"))
        }
    }
}

pub fn parse_flow_directive(value: &Value, path: &str) -> Result<FlowDirective, RuntimeError> {
    let text = require_str(value, path)?;
    match text {
        "continue" => Ok(FlowDirective::Continue),
        "exit" => Ok(FlowDirective::Exit),
        "end" => Ok(FlowDirective::End),
        name => {
            if name.is_empty() {
                return Err(parse_err(path, "flow directive cannot be empty"));
            }
            Ok(FlowDirective::Task(name.to_owned()))
        }
    }
}

pub fn parse_endpoint(value: &Value, path: &str) -> Result<Endpoint, RuntimeError> {
    match value {
        Value::String(uri) => Ok(Endpoint::Uri(uri.clone())),
        Value::Object(map) => {
            reject_unknown_keys(map, &["uri", "authentication"], path)?;
            let uri = get_req_str(map, "uri", path)?;
            let authentication = match get_field(map, "authentication") {
                Field::Present(auth) => Some(parse_auth_policy_ref(
                    auth,
                    &format!("{path}.authentication"),
                )?),
                Field::Absent => None,
            };
            Ok(Endpoint::Config(EndpointConfig {
                uri,
                authentication,
            }))
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => {
            Err(parse_err(path, "expected endpoint URI string or object"))
        }
    }
}

pub fn parse_external_resource(
    value: &Value,
    path: &str,
) -> Result<ExternalResource, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["name", "endpoint"], path)?;
    let name = get_opt_str(map, "name", path)?.into_slot().inner;
    let endpoint_val = get_req_value(map, "endpoint", path)?;
    let endpoint = parse_endpoint(endpoint_val, &format!("{path}.endpoint"))?;
    Ok(ExternalResource { name, endpoint })
}

pub fn parse_error_definition(value: &Value, path: &str) -> Result<ErrorDefinition, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(
        map,
        &["type", "status", "instance", "title", "detail"],
        path,
    )?;
    let status_val = get_req_value(map, "status", path)?;
    Ok(ErrorDefinition {
        error_type: get_req_str(map, "type", path)?,
        status: require_u16(status_val, &format!("{path}.status"))?,
        instance: get_opt_str(map, "instance", path)?.into_slot().inner,
        title: get_opt_str(map, "title", path)?.into_slot().inner,
        detail: get_opt_str(map, "detail", path)?.into_slot().inner,
    })
}

pub fn parse_error_filter(value: &Value, path: &str) -> Result<ErrorFilter, RuntimeError> {
    let map = require_object(value, path)?;
    if map.is_empty() {
        return Err(parse_err(
            path,
            "error filter must specify at least one property",
        ));
    }
    let mut extra = BTreeMap::new();
    for (k, v) in map {
        if !["type", "status", "instance", "title", "detail"].contains(&k.as_str()) {
            extra.insert(k.clone(), v.clone());
        }
    }
    Ok(ErrorFilter {
        error_type: get_opt_str(map, "type", path)?.into_slot().inner,
        status: get_opt_u16(map, "status", path)?.into_slot().inner,
        instance: get_opt_str(map, "instance", path)?.into_slot().inner,
        title: get_opt_str(map, "title", path)?.into_slot().inner,
        detail: get_opt_str(map, "detail", path)?.into_slot().inner,
        extra,
    })
}

pub fn parse_retry_policy(value: &Value, path: &str) -> Result<RetryPolicy, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(
        map,
        &["when", "exceptWhen", "delay", "backoff", "limit", "jitter"],
        path,
    )?;
    let delay = match get_field(map, "delay") {
        Field::Present(v) => Some(parse_duration_spec(v, &format!("{path}.delay"))?),
        Field::Absent => None,
    };
    let backoff = match get_field(map, "backoff") {
        Field::Present(v) => Some(parse_backoff(v, &format!("{path}.backoff"))?),
        Field::Absent => None,
    };
    let limit = match get_field(map, "limit") {
        Field::Present(v) => Some(parse_retry_limit(v, &format!("{path}.limit"))?),
        Field::Absent => None,
    };
    let jitter = match get_field(map, "jitter") {
        Field::Present(v) => Some(parse_jitter(v, &format!("{path}.jitter"))?),
        Field::Absent => None,
    };
    Ok(RetryPolicy {
        when: get_opt_str(map, "when", path)?.into_slot().inner,
        except_when: get_opt_str(map, "exceptWhen", path)?.into_slot().inner,
        delay,
        backoff,
        limit,
        jitter,
    })
}

fn parse_backoff(value: &Value, path: &str) -> Result<Backoff, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["constant", "linear", "exponential"], path)?;
    if map.len() != 1 {
        return Err(parse_err(path, "backoff must specify exactly one strategy"));
    }
    if map.contains_key("constant") {
        return Ok(Backoff::Constant);
    }
    if map.contains_key("linear") {
        return Ok(Backoff::Linear);
    }
    Ok(Backoff::Exponential)
}

fn parse_retry_limit(value: &Value, path: &str) -> Result<RetryLimit, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["attempt", "duration"], path)?;
    let mut attempt_count = None;
    let mut attempt_duration = None;
    match get_field(map, "attempt") {
        Field::Present(att_val) => {
            let sub = format!("{path}.attempt");
            let att = require_object(att_val, &sub)?;
            reject_unknown_keys(att, &["count", "duration"], &sub)?;
            attempt_count = get_opt_u64(att, "count", &sub)?.into_slot().inner;
            match get_field(att, "duration") {
                Field::Present(d) => {
                    attempt_duration = Some(parse_duration_spec(d, &format!("{sub}.duration"))?);
                }
                Field::Absent => {}
            }
        }
        Field::Absent => {}
    }
    let duration = match get_field(map, "duration") {
        Field::Present(d) => Some(parse_duration_spec(d, &format!("{path}.duration"))?),
        Field::Absent => None,
    };
    Ok(RetryLimit {
        attempt_count,
        attempt_duration,
        duration,
    })
}

fn parse_jitter(value: &Value, path: &str) -> Result<Jitter, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["from", "to"], path)?;
    Ok(Jitter {
        from: parse_duration_spec(get_req_value(map, "from", path)?, &format!("{path}.from"))?,
        to: parse_duration_spec(get_req_value(map, "to", path)?, &format!("{path}.to"))?,
    })
}
