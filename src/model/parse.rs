use crate::config::{DEFAULT_EVALUATE_LANGUAGE, Field};
use crate::error::RuntimeError;
use crate::model::common::{
    AuthenticationPolicy, Catalog, ErrorDefinition, EvaluateConfig, EvaluateMode, ExtensionTarget,
    RetryPolicy, TimeoutSpec,
};
use crate::model::parse_auth::parse_authentication_policy;
use crate::model::parse_common::{
    parse_document, parse_endpoint, parse_error_definition, parse_evaluate, parse_input_spec,
    parse_output_spec, parse_retry_policy, parse_timeout_ref, parse_timeout_spec,
};
use crate::model::parse_events::parse_schedule;
use crate::model::parse_helpers::{
    extract_single_entry, get_field, get_opt_str, get_opt_string_vec, get_req_str, get_req_value,
    parse_err, reject_unknown_keys, require_array, require_object,
};
use crate::model::parse_task::{parse_task, parse_task_list};
use crate::model::task::Task;
use crate::model::validate::validate_workflow;
use crate::model::workflow::{Extension, NamedExtension, UseComponents, Workflow};
use serde_json::Value;
use std::collections::BTreeMap;

pub fn parse_workflow_yaml(yaml: &str) -> Result<Workflow, RuntimeError> {
    let value: Value = serde_yaml_ng::from_str(yaml)?;
    parse_workflow_value(value)
}

pub fn parse_workflow_json(json: &str) -> Result<Workflow, RuntimeError> {
    let value: Value = serde_json::from_str(json)?;
    parse_workflow_value(value)
}

pub fn parse_workflow_str(text: &str) -> Result<Workflow, RuntimeError> {
    let trimmed = text.trim_start();
    if trimmed.starts_with('{') {
        parse_workflow_json(text)
    } else {
        parse_workflow_yaml(text)
    }
}

pub fn parse_task_yaml(yaml: &str) -> Result<Task, RuntimeError> {
    let value: Value = serde_yaml_ng::from_str(yaml)?;
    parse_task(&value, "$")
}

pub fn parse_workflow_value(value: Value) -> Result<Workflow, RuntimeError> {
    let map = require_object(&value, "$")?;
    reject_unknown_keys(
        map,
        &[
            "document", "input", "use", "do", "timeout", "output", "schedule", "evaluate",
        ],
        "$",
    )?;
    let document = parse_document(get_req_value(map, "document", "$")?, "$.document")?;
    let input = match get_field(map, "input") {
        Field::Present(v) => Some(parse_input_spec(v, "$.input")?),
        Field::Absent => None,
    };
    let r#use = match get_field(map, "use") {
        Field::Present(v) => parse_use_components(v, "$.use")?,
        Field::Absent => UseComponents::empty(),
    };
    let do_tasks = parse_task_list(get_req_value(map, "do", "$")?, "$.do")?;
    let timeout = match get_field(map, "timeout") {
        Field::Present(v) => Some(parse_timeout_ref(v, "$.timeout")?),
        Field::Absent => None,
    };
    let output = match get_field(map, "output") {
        Field::Present(v) => Some(parse_output_spec(v, "$.output")?),
        Field::Absent => None,
    };
    let schedule = match get_field(map, "schedule") {
        Field::Present(v) => Some(parse_schedule(v, "$.schedule")?),
        Field::Absent => None,
    };
    let evaluate = match get_field(map, "evaluate") {
        Field::Present(v) => parse_evaluate(v, "$.evaluate")?,
        Field::Absent => EvaluateConfig {
            language: DEFAULT_EVALUATE_LANGUAGE.to_owned(),
            mode: EvaluateMode::Strict,
        },
    };
    let workflow = Workflow {
        document,
        input,
        r#use,
        do_tasks,
        timeout,
        output,
        schedule,
        evaluate,
        raw_definition: value,
    };
    validate_workflow(&workflow)?;
    Ok(workflow)
}

fn parse_use_components(value: &Value, path: &str) -> Result<UseComponents, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(
        map,
        &[
            "authentications",
            "catalogs",
            "errors",
            "extensions",
            "functions",
            "retries",
            "secrets",
            "timeouts",
        ],
        path,
    )?;
    let mut out = UseComponents::empty();
    out.authentications = parse_use_authentications(map, path)?;
    out.catalogs = parse_use_catalogs(map, path)?;
    out.errors = parse_use_errors(map, path)?;
    out.extensions = parse_use_extensions(map, path)?;
    out.functions = parse_use_functions(map, path)?;
    out.retries = parse_use_retries(map, path)?;
    out.secrets = get_opt_string_vec(map, "secrets", path)?;
    out.timeouts = parse_use_timeouts(map, path)?;
    Ok(out)
}

fn parse_use_authentications(
    map: &serde_json::Map<String, Value>,
    path: &str,
) -> Result<BTreeMap<String, AuthenticationPolicy>, RuntimeError> {
    let mut out = BTreeMap::new();
    match get_field(map, "authentications") {
        Field::Present(v) => {
            let sub = format!("{path}.authentications");
            for (name, item) in require_object(v, &sub)? {
                out.insert(
                    name.clone(),
                    parse_authentication_policy(item, &format!("{sub}.{name}"))?,
                );
            }
        }
        Field::Absent => {}
    }
    Ok(out)
}

fn parse_use_catalogs(
    map: &serde_json::Map<String, Value>,
    path: &str,
) -> Result<BTreeMap<String, Catalog>, RuntimeError> {
    let mut out = BTreeMap::new();
    match get_field(map, "catalogs") {
        Field::Present(v) => {
            let sub = format!("{path}.catalogs");
            for (name, item) in require_object(v, &sub)? {
                let c_path = format!("{sub}.{name}");
                let obj = require_object(item, &c_path)?;
                reject_unknown_keys(obj, &["endpoint"], &c_path)?;
                let endpoint = parse_endpoint(
                    get_req_value(obj, "endpoint", &c_path)?,
                    &format!("{c_path}.endpoint"),
                )?;
                out.insert(name.clone(), Catalog { endpoint });
            }
        }
        Field::Absent => {}
    }
    Ok(out)
}

fn parse_use_errors(
    map: &serde_json::Map<String, Value>,
    path: &str,
) -> Result<BTreeMap<String, ErrorDefinition>, RuntimeError> {
    let mut out = BTreeMap::new();
    match get_field(map, "errors") {
        Field::Present(v) => {
            let sub = format!("{path}.errors");
            for (name, item) in require_object(v, &sub)? {
                out.insert(
                    name.clone(),
                    parse_error_definition(item, &format!("{sub}.{name}"))?,
                );
            }
        }
        Field::Absent => {}
    }
    Ok(out)
}

fn parse_use_extensions(
    map: &serde_json::Map<String, Value>,
    path: &str,
) -> Result<Vec<NamedExtension>, RuntimeError> {
    let mut out = Vec::new();
    match get_field(map, "extensions") {
        Field::Present(v) => {
            let sub = format!("{path}.extensions");
            for (idx, item) in require_array(v, &sub)?.iter().enumerate() {
                let item_path = format!("{sub}[{idx}]");
                let (name, body) = extract_single_entry(item, &item_path)?;
                let ext_path = format!("{item_path}.{name}");
                let ext_map = require_object(body, &ext_path)?;
                reject_unknown_keys(ext_map, &["extend", "when", "before", "after"], &ext_path)?;
                let extend =
                    parse_extension_target(&get_req_str(ext_map, "extend", &ext_path)?, &ext_path)?;
                let when = get_opt_str(ext_map, "when", &ext_path)?.into_slot().inner;
                let before = match get_field(ext_map, "before") {
                    Field::Present(b) => parse_task_list(b, &format!("{ext_path}.before"))?,
                    Field::Absent => Vec::new(),
                };
                let after = match get_field(ext_map, "after") {
                    Field::Present(a) => parse_task_list(a, &format!("{ext_path}.after"))?,
                    Field::Absent => Vec::new(),
                };
                out.push(NamedExtension {
                    name: name.clone(),
                    extension: Extension {
                        extend,
                        when,
                        before,
                        after,
                    },
                });
            }
        }
        Field::Absent => {}
    }
    Ok(out)
}

fn parse_extension_target(text: &str, path: &str) -> Result<ExtensionTarget, RuntimeError> {
    match text {
        "call" => Ok(ExtensionTarget::Call),
        "composite" => Ok(ExtensionTarget::Composite),
        "emit" => Ok(ExtensionTarget::Emit),
        "for" => Ok(ExtensionTarget::For),
        "listen" => Ok(ExtensionTarget::Listen),
        "raise" => Ok(ExtensionTarget::Raise),
        "run" => Ok(ExtensionTarget::Run),
        "set" => Ok(ExtensionTarget::Set),
        "switch" => Ok(ExtensionTarget::Switch),
        "try" => Ok(ExtensionTarget::Try),
        "wait" => Ok(ExtensionTarget::Wait),
        "all" => Ok(ExtensionTarget::All),
        other => Err(parse_err(
            path,
            format!("invalid extension target '{other}'"),
        )),
    }
}

fn parse_use_functions(
    map: &serde_json::Map<String, Value>,
    path: &str,
) -> Result<BTreeMap<String, Task>, RuntimeError> {
    let mut out = BTreeMap::new();
    match get_field(map, "functions") {
        Field::Present(v) => {
            let sub = format!("{path}.functions");
            for (name, item) in require_object(v, &sub)? {
                out.insert(name.clone(), parse_task(item, &format!("{sub}.{name}"))?);
            }
        }
        Field::Absent => {}
    }
    Ok(out)
}

fn parse_use_retries(
    map: &serde_json::Map<String, Value>,
    path: &str,
) -> Result<BTreeMap<String, RetryPolicy>, RuntimeError> {
    let mut out = BTreeMap::new();
    match get_field(map, "retries") {
        Field::Present(v) => {
            let sub = format!("{path}.retries");
            for (name, item) in require_object(v, &sub)? {
                out.insert(
                    name.clone(),
                    parse_retry_policy(item, &format!("{sub}.{name}"))?,
                );
            }
        }
        Field::Absent => {}
    }
    Ok(out)
}

fn parse_use_timeouts(
    map: &serde_json::Map<String, Value>,
    path: &str,
) -> Result<BTreeMap<String, TimeoutSpec>, RuntimeError> {
    let mut out = BTreeMap::new();
    match get_field(map, "timeouts") {
        Field::Present(v) => {
            let sub = format!("{path}.timeouts");
            for (name, item) in require_object(v, &sub)? {
                out.insert(
                    name.clone(),
                    parse_timeout_spec(item, &format!("{sub}.{name}"))?,
                );
            }
        }
        Field::Absent => {}
    }
    Ok(out)
}
