use crate::config::{DEFAULT_EVENT_READ, DEFAULT_FOR_AT_VAR, DEFAULT_FOR_EACH_VAR, Field};
use crate::error::RuntimeError;
use crate::model::common::EventReadMode;
use crate::model::event::{
    AnyUntil, Correlation, EventConsumptionStrategy, EventFilter, EventProperties, Schedule,
    SubscriptionIterator,
};
use crate::model::parse_common::{parse_duration_spec, parse_export_spec, parse_output_spec};
use crate::model::parse_helpers::{
    get_field, get_opt_str, get_req_str, get_req_value, parse_err, reject_unknown_keys,
    require_array, require_object,
};
use crate::model::parse_task::parse_task_list;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub fn parse_event_read_mode(
    map: &Map<String, Value>,
    path: &str,
) -> Result<(EventReadMode, bool), RuntimeError> {
    match get_opt_str(map, "read", path)? {
        Field::Present(text) => {
            let mode = match text.as_str() {
                "data" => EventReadMode::Data,
                "envelope" => EventReadMode::Envelope,
                "raw" => EventReadMode::Raw,
                other => {
                    return Err(parse_err(
                        path,
                        format!("invalid event read mode '{other}'"),
                    ));
                }
            };
            Ok((mode, true))
        }
        Field::Absent => {
            let mode = match DEFAULT_EVENT_READ {
                "envelope" => EventReadMode::Envelope,
                "raw" => EventReadMode::Raw,
                _ => EventReadMode::Data,
            };
            Ok((mode, false))
        }
    }
}

pub fn parse_schedule(value: &Value, path: &str) -> Result<Schedule, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["every", "cron", "after", "on", "read"], path)?;
    let every = match get_field(map, "every") {
        Field::Present(v) => Some(parse_duration_spec(v, &format!("{path}.every"))?),
        Field::Absent => None,
    };
    let cron = get_opt_str(map, "cron", path)?.into_slot().inner;
    let after = match get_field(map, "after") {
        Field::Present(v) => Some(parse_duration_spec(v, &format!("{path}.after"))?),
        Field::Absent => None,
    };
    let on = match get_field(map, "on") {
        Field::Present(v) => Some(parse_event_strategy(v, &format!("{path}.on"), true)?),
        Field::Absent => None,
    };
    let (read, read_explicit) = parse_event_read_mode(map, path)?;
    Ok(Schedule {
        every,
        cron,
        after,
        on,
        read,
        read_explicit,
    })
}

pub fn parse_event_strategy(
    value: &Value,
    path: &str,
    allow_until: bool,
) -> Result<EventConsumptionStrategy, RuntimeError> {
    let map = require_object(value, path)?;
    let has_all = map.contains_key("all");
    let has_any = map.contains_key("any");
    let has_one = map.contains_key("one");
    let count = usize::from(has_all) + usize::from(has_any) + usize::from(has_one);
    if count != 1 {
        return Err(parse_err(
            path,
            "event consumption strategy must specify exactly one of 'all', 'any', or 'one'",
        ));
    }
    if has_all {
        reject_unknown_keys(map, &["all"], path)?;
        return Ok(EventConsumptionStrategy::All(parse_event_filter_list(
            get_req_value(map, "all", path)?,
            &format!("{path}.all"),
        )?));
    }
    if has_one {
        reject_unknown_keys(map, &["one"], path)?;
        return Ok(EventConsumptionStrategy::One(parse_event_filter(
            get_req_value(map, "one", path)?,
            &format!("{path}.one"),
        )?));
    }
    reject_unknown_keys(map, &["any", "until"], path)?;
    let filters =
        parse_event_filter_list(get_req_value(map, "any", path)?, &format!("{path}.any"))?;
    let until = match get_field(map, "until") {
        Field::Present(u) => {
            if !allow_until {
                return Err(parse_err(path, "nested 'until' clause is not permitted"));
            }
            let parsed = match u {
                Value::String(expr) => AnyUntil::Expression(expr.clone()),
                Value::Object(_) => {
                    AnyUntil::Strategy(parse_event_strategy(u, &format!("{path}.until"), false)?)
                }
                Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => {
                    return Err(parse_err(
                        &format!("{path}.until"),
                        "expected expression string or event strategy",
                    ));
                }
            };
            Some(Box::new(parsed))
        }
        Field::Absent => None,
    };
    Ok(EventConsumptionStrategy::Any { filters, until })
}

fn parse_event_filter_list(value: &Value, path: &str) -> Result<Vec<EventFilter>, RuntimeError> {
    let items = require_array(value, path)?;
    let mut out = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        out.push(parse_event_filter(item, &format!("{path}[{idx}]"))?);
    }
    Ok(out)
}

fn parse_event_filter(value: &Value, path: &str) -> Result<EventFilter, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["with", "correlate"], path)?;
    let with_val = get_req_value(map, "with", path)?;
    let with = parse_event_properties(with_val, &format!("{path}.with"), true)?;
    let mut correlate = BTreeMap::new();
    match get_field(map, "correlate") {
        Field::Present(c_val) => {
            let sub = format!("{path}.correlate");
            let c_map = require_object(c_val, &sub)?;
            for (name, corr_val) in c_map {
                let c_path = format!("{sub}.{name}");
                let corr_obj = require_object(corr_val, &c_path)?;
                reject_unknown_keys(corr_obj, &["from", "expect"], &c_path)?;
                correlate.insert(
                    name.clone(),
                    Correlation {
                        from: get_req_str(corr_obj, "from", &c_path)?,
                        expect: get_opt_str(corr_obj, "expect", &c_path)?.into_slot().inner,
                    },
                );
            }
        }
        Field::Absent => {}
    }
    Ok(EventFilter { with, correlate })
}

pub fn parse_event_properties(
    value: &Value,
    path: &str,
    require_non_empty: bool,
) -> Result<EventProperties, RuntimeError> {
    let map = require_object(value, path)?;
    if require_non_empty && map.is_empty() {
        return Err(parse_err(
            path,
            "event filter 'with' requires at least one property",
        ));
    }
    let known = [
        "id",
        "source",
        "type",
        "time",
        "subject",
        "datacontenttype",
        "dataschema",
        "data",
    ];
    let mut extensions = Map::new();
    for (k, v) in map {
        if !known.contains(&k.as_str()) {
            extensions.insert(k.clone(), v.clone());
        }
    }
    Ok(EventProperties {
        id: get_opt_str(map, "id", path)?.into_slot().inner,
        source: get_opt_str(map, "source", path)?.into_slot().inner,
        event_type: get_opt_str(map, "type", path)?.into_slot().inner,
        time: get_opt_str(map, "time", path)?.into_slot().inner,
        subject: get_opt_str(map, "subject", path)?.into_slot().inner,
        datacontenttype: get_opt_str(map, "datacontenttype", path)?.into_slot().inner,
        dataschema: get_opt_str(map, "dataschema", path)?.into_slot().inner,
        data: match get_field(map, "data") {
            Field::Present(v) => Some(v.clone()),
            Field::Absent => None,
        },
        extensions,
    })
}

pub fn parse_subscription_iterator(
    value: &Value,
    path: &str,
) -> Result<SubscriptionIterator, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["item", "at", "do", "output", "export"], path)?;
    let item = get_opt_str(map, "item", path)?.resolve_or_else(|| DEFAULT_FOR_EACH_VAR.to_owned());
    let at = get_opt_str(map, "at", path)?.resolve_or_else(|| DEFAULT_FOR_AT_VAR.to_owned());
    let do_tasks = match get_field(map, "do") {
        Field::Present(v) => parse_task_list(v, &format!("{path}.do"))?,
        Field::Absent => Vec::new(),
    };
    let output = match get_field(map, "output") {
        Field::Present(v) => Some(parse_output_spec(v, &format!("{path}.output"))?),
        Field::Absent => None,
    };
    let export = match get_field(map, "export") {
        Field::Present(v) => Some(parse_export_spec(v, &format!("{path}.export"))?),
        Field::Absent => None,
    };
    Ok(SubscriptionIterator {
        item,
        at,
        do_tasks,
        output,
        export,
    })
}
