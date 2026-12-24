use crate::config::{DEFAULT_CATCH_AS_VAR, DEFAULT_FOR_AT_VAR, DEFAULT_FOR_EACH_VAR, Field};
use crate::error::RuntimeError;
use crate::model::common::FlowDirective;
use crate::model::parse_call::parse_call_task;
use crate::model::parse_common::{
    parse_duration_spec, parse_error_definition, parse_error_filter, parse_export_spec,
    parse_flow_directive, parse_input_spec, parse_output_spec, parse_retry_policy,
    parse_timeout_ref,
};
use crate::model::parse_events::{
    parse_event_properties, parse_event_read_mode, parse_event_strategy,
    parse_subscription_iterator,
};
use crate::model::parse_helpers::{
    extract_single_entry, get_field, get_opt_bool, get_opt_map, get_opt_str, get_req_value,
    parse_err, reject_unknown_keys, require_array, require_object,
};
use crate::model::parse_run::parse_run_task;
use crate::model::task::{
    CatchClause, DoTask, EmitTask, ForCollection, ForTask, ForkTask, ListenTask, NamedTask,
    RaiseError, RaiseTask, RetryRef, SetPayload, SetTask, SwitchCase, SwitchTask, Task, TaskBase,
    TaskKind, TryTask, WaitTask,
};
use serde_json::{Map, Value};

pub fn parse_task_list(value: &Value, path: &str) -> Result<Vec<NamedTask>, RuntimeError> {
    let items = require_array(value, path)?;
    let mut out = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        let item_path = format!("{path}[{idx}]");
        let (name, task_val) = extract_single_entry(item, &item_path)?;
        let task_path = format!("{item_path}.{name}");
        let task = parse_task(task_val, &task_path)?;
        out.push(NamedTask {
            name: name.clone(),
            task,
        });
    }
    Ok(out)
}

pub fn parse_task(value: &Value, path: &str) -> Result<Task, RuntimeError> {
    let map = require_object(value, path)?;
    let base = parse_task_base(map, path)?;
    let kind = parse_task_kind(map, path)?;
    Ok(Task {
        base,
        kind,
        raw_definition: value.clone(),
    })
}

fn parse_task_base(map: &Map<String, Value>, path: &str) -> Result<TaskBase, RuntimeError> {
    let condition = get_opt_str(map, "if", path)?.into_slot().inner;
    let input = match get_field(map, "input") {
        Field::Present(v) => Some(parse_input_spec(v, &format!("{path}.input"))?),
        Field::Absent => None,
    };
    let output = match get_field(map, "output") {
        Field::Present(v) => Some(parse_output_spec(v, &format!("{path}.output"))?),
        Field::Absent => None,
    };
    let export = match get_field(map, "export") {
        Field::Present(v) => Some(parse_export_spec(v, &format!("{path}.export"))?),
        Field::Absent => None,
    };
    let timeout = match get_field(map, "timeout") {
        Field::Present(v) => Some(parse_timeout_ref(v, &format!("{path}.timeout"))?),
        Field::Absent => None,
    };
    let then = match get_field(map, "then") {
        Field::Present(v) => parse_flow_directive(v, &format!("{path}.then"))?,
        Field::Absent => FlowDirective::Continue,
    };
    let metadata = get_opt_map(map, "metadata", path)?;
    Ok(TaskBase {
        condition,
        input,
        output,
        export,
        timeout,
        then,
        metadata,
    })
}

fn parse_task_kind(map: &Map<String, Value>, path: &str) -> Result<TaskKind, RuntimeError> {
    let markers = [
        "call", "emit", "for", "fork", "listen", "raise", "run", "set", "switch", "try", "wait",
    ];
    let mut primary = Vec::new();
    for key in markers {
        if map.contains_key(key) {
            primary.push(key);
        }
    }
    if primary.is_empty() && map.contains_key("do") {
        primary.push("do");
    }
    if primary.len() != 1 {
        return Err(parse_err(
            path,
            "task must specify exactly one task type (call, do, emit, for, fork, listen, raise, run, set, switch, try, wait)",
        ));
    }
    let Some(tag) = primary.first() else {
        return Err(parse_err(path, "missing task type"));
    };
    dispatch_task_kind(tag, map, path)
}

fn reject_task_unknown_keys(
    map: &Map<String, Value>,
    extra: &[&str],
    path: &str,
) -> Result<(), RuntimeError> {
    let base = [
        "if", "input", "output", "export", "timeout", "then", "metadata",
    ];
    for key in map.keys() {
        let k = key.as_str();
        if !base.contains(&k) && !extra.contains(&k) {
            return Err(parse_err(path, format!("unexpected property '{key}'")));
        }
    }
    Ok(())
}

fn dispatch_task_kind(
    tag: &str,
    map: &Map<String, Value>,
    path: &str,
) -> Result<TaskKind, RuntimeError> {
    match tag {
        "call" => {
            reject_task_unknown_keys(map, &["call", "with"], path)?;
            Ok(TaskKind::Call(parse_call_task(map, path)?))
        }
        "do" => {
            reject_task_unknown_keys(map, &["do"], path)?;
            let tasks = parse_task_list(get_req_value(map, "do", path)?, &format!("{path}.do"))?;
            Ok(TaskKind::Do(DoTask { tasks }))
        }
        "emit" => {
            reject_task_unknown_keys(map, &["emit"], path)?;
            Ok(TaskKind::Emit(parse_emit_task(map, path)?))
        }
        "for" => {
            reject_task_unknown_keys(map, &["for", "while", "do"], path)?;
            Ok(TaskKind::For(parse_for_task(map, path)?))
        }
        "fork" => {
            reject_task_unknown_keys(map, &["fork"], path)?;
            Ok(TaskKind::Fork(parse_fork_task(map, path)?))
        }
        "listen" => {
            reject_task_unknown_keys(map, &["listen", "foreach"], path)?;
            Ok(TaskKind::Listen(parse_listen_task(map, path)?))
        }
        "raise" => {
            reject_task_unknown_keys(map, &["raise"], path)?;
            Ok(TaskKind::Raise(parse_raise_task(map, path)?))
        }
        "run" => {
            reject_task_unknown_keys(map, &["run"], path)?;
            Ok(TaskKind::Run(parse_run_task(map, path)?))
        }
        "set" => {
            reject_task_unknown_keys(map, &["set"], path)?;
            Ok(TaskKind::Set(parse_set_task(map, path)?))
        }
        "switch" => {
            reject_task_unknown_keys(map, &["switch"], path)?;
            Ok(TaskKind::Switch(parse_switch_task(map, path)?))
        }
        "try" => {
            reject_task_unknown_keys(map, &["try", "catch"], path)?;
            Ok(TaskKind::Try(parse_try_task(map, path)?))
        }
        "wait" => {
            reject_task_unknown_keys(map, &["wait"], path)?;
            let duration =
                parse_duration_spec(get_req_value(map, "wait", path)?, &format!("{path}.wait"))?;
            Ok(TaskKind::Wait(WaitTask { duration }))
        }
        other => Err(parse_err(path, format!("unsupported task type '{other}'"))),
    }
}

fn parse_emit_task(map: &Map<String, Value>, path: &str) -> Result<EmitTask, RuntimeError> {
    let sub = format!("{path}.emit");
    let emit = require_object(get_req_value(map, "emit", path)?, &sub)?;
    reject_unknown_keys(emit, &["event"], &sub)?;
    let ev_path = format!("{sub}.event");
    let ev_obj = require_object(get_req_value(emit, "event", &sub)?, &ev_path)?;
    let with_val = get_req_value(ev_obj, "with", &ev_path)?;
    let event = parse_event_properties(with_val, &format!("{ev_path}.with"), false)?;
    let Some(event_type) = &event.event_type else {
        return Err(parse_err(
            &format!("{ev_path}.with"),
            "emit.event.with requires 'type'",
        ));
    };
    if event_type.is_empty() {
        return Err(parse_err(
            &format!("{ev_path}.with.type"),
            "emit.event.with.type cannot be empty",
        ));
    }
    Ok(EmitTask { event })
}

fn parse_for_task(map: &Map<String, Value>, path: &str) -> Result<ForTask, RuntimeError> {
    let sub = format!("{path}.for");
    let for_obj = require_object(get_req_value(map, "for", path)?, &sub)?;
    reject_unknown_keys(for_obj, &["each", "in", "at"], &sub)?;
    let each =
        get_opt_str(for_obj, "each", &sub)?.resolve_or_else(|| DEFAULT_FOR_EACH_VAR.to_owned());
    let at = get_opt_str(for_obj, "at", &sub)?.resolve_or_else(|| DEFAULT_FOR_AT_VAR.to_owned());
    let in_val = get_req_value(for_obj, "in", &sub)?;
    let collection = match in_val {
        Value::String(expr) => ForCollection::Expression(expr.clone()),
        Value::Array(items) => ForCollection::Inline(items.clone()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => {
            return Err(parse_err(
                &format!("{sub}.in"),
                "expected runtime expression string or inline array",
            ));
        }
    };
    let while_condition = get_opt_str(map, "while", path)?.into_slot().inner;
    let do_tasks = parse_task_list(get_req_value(map, "do", path)?, &format!("{path}.do"))?;
    Ok(ForTask {
        each,
        collection,
        at,
        while_condition,
        do_tasks,
    })
}

fn parse_fork_task(map: &Map<String, Value>, path: &str) -> Result<ForkTask, RuntimeError> {
    let sub = format!("{path}.fork");
    let fork = require_object(get_req_value(map, "fork", path)?, &sub)?;
    reject_unknown_keys(fork, &["branches", "compete"], &sub)?;
    let branches = parse_task_list(
        get_req_value(fork, "branches", &sub)?,
        &format!("{sub}.branches"),
    )?;
    let compete = get_opt_bool(fork, "compete", &sub)?.resolve_or(false);
    Ok(ForkTask { branches, compete })
}

fn parse_listen_task(map: &Map<String, Value>, path: &str) -> Result<ListenTask, RuntimeError> {
    let sub = format!("{path}.listen");
    let listen = require_object(get_req_value(map, "listen", path)?, &sub)?;
    reject_unknown_keys(listen, &["to", "read"], &sub)?;
    let to = parse_event_strategy(
        get_req_value(listen, "to", &sub)?,
        &format!("{sub}.to"),
        true,
    )?;
    let (read, _) = parse_event_read_mode(listen, &sub)?;
    let foreach = match get_field(map, "foreach") {
        Field::Present(v) => Some(parse_subscription_iterator(v, &format!("{path}.foreach"))?),
        Field::Absent => None,
    };
    Ok(ListenTask { to, read, foreach })
}

fn parse_raise_task(map: &Map<String, Value>, path: &str) -> Result<RaiseTask, RuntimeError> {
    let sub = format!("{path}.raise");
    let raise = require_object(get_req_value(map, "raise", path)?, &sub)?;
    reject_unknown_keys(raise, &["error"], &sub)?;
    let err_val = get_req_value(raise, "error", &sub)?;
    let error = match err_val {
        Value::String(name) => RaiseError::Named(name.clone()),
        Value::Object(_) => {
            RaiseError::Inline(parse_error_definition(err_val, &format!("{sub}.error"))?)
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => {
            return Err(parse_err(
                &format!("{sub}.error"),
                "expected error object or error reference name",
            ));
        }
    };
    Ok(RaiseTask { error })
}

fn parse_set_task(map: &Map<String, Value>, path: &str) -> Result<SetTask, RuntimeError> {
    let sub = format!("{path}.set");
    let val = get_req_value(map, "set", path)?;
    let payload = match val {
        Value::Object(obj) => {
            if obj.is_empty() {
                return Err(parse_err(
                    &sub,
                    "set object must have at least one property",
                ));
            }
            SetPayload::Object(obj.clone())
        }
        Value::String(expr) => SetPayload::Expression(expr.clone()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => {
            return Err(parse_err(&sub, "expected object or expression string"));
        }
    };
    Ok(SetTask { payload })
}

fn parse_switch_task(map: &Map<String, Value>, path: &str) -> Result<SwitchTask, RuntimeError> {
    let sub = format!("{path}.switch");
    let items = require_array(get_req_value(map, "switch", path)?, &sub)?;
    if items.is_empty() {
        return Err(parse_err(&sub, "switch must contain at least one case"));
    }
    let mut cases = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        let item_path = format!("{sub}[{idx}]");
        let (name, body) = extract_single_entry(item, &item_path)?;
        let case_path = format!("{item_path}.{name}");
        let case_map = require_object(body, &case_path)?;
        reject_unknown_keys(case_map, &["when", "then"], &case_path)?;
        let when = get_opt_str(case_map, "when", &case_path)?.into_slot().inner;
        let then = parse_flow_directive(
            get_req_value(case_map, "then", &case_path)?,
            &format!("{case_path}.then"),
        )?;
        cases.push(SwitchCase {
            name: name.clone(),
            when,
            then,
        });
    }
    Ok(SwitchTask { cases })
}

fn parse_try_task(map: &Map<String, Value>, path: &str) -> Result<TryTask, RuntimeError> {
    let try_tasks = parse_task_list(get_req_value(map, "try", path)?, &format!("{path}.try"))?;
    let catch_path = format!("{path}.catch");
    let catch_map = require_object(get_req_value(map, "catch", path)?, &catch_path)?;
    reject_unknown_keys(
        catch_map,
        &["errors", "as", "when", "exceptWhen", "retry", "do", "then"],
        &catch_path,
    )?;
    let errors = match get_field(catch_map, "errors") {
        Field::Present(v) => {
            let e_path = format!("{catch_path}.errors");
            let e_map = require_object(v, &e_path)?;
            reject_unknown_keys(e_map, &["with"], &e_path)?;
            match get_field(e_map, "with") {
                Field::Present(w) => Some(parse_error_filter(w, &format!("{e_path}.with"))?),
                Field::Absent => None,
            }
        }
        Field::Absent => None,
    };
    let as_var = get_opt_str(catch_map, "as", &catch_path)?
        .resolve_or_else(|| DEFAULT_CATCH_AS_VAR.to_owned());
    let retry = match get_field(catch_map, "retry") {
        Field::Present(v) => match v {
            Value::String(name) => Some(RetryRef::Named(name.clone())),
            Value::Object(_) => Some(RetryRef::Inline(parse_retry_policy(
                v,
                &format!("{catch_path}.retry"),
            )?)),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) => {
                return Err(parse_err(
                    &format!("{catch_path}.retry"),
                    "expected retry policy object or reference name",
                ));
            }
        },
        Field::Absent => None,
    };
    let do_tasks = match get_field(catch_map, "do") {
        Field::Present(v) => parse_task_list(v, &format!("{catch_path}.do"))?,
        Field::Absent => Vec::new(),
    };
    let then = match get_field(catch_map, "then") {
        Field::Present(v) => Some(parse_flow_directive(v, &format!("{catch_path}.then"))?),
        Field::Absent => None,
    };
    Ok(TryTask {
        try_tasks,
        catch: CatchClause {
            errors,
            as_var,
            when: get_opt_str(catch_map, "when", &catch_path)?
                .into_slot()
                .inner,
            except_when: get_opt_str(catch_map, "exceptWhen", &catch_path)?
                .into_slot()
                .inner,
            retry,
            do_tasks,
            then,
        },
    })
}
