use crate::config::{
    DEFAULT_CONTAINER_CLEANUP, DEFAULT_CONTAINER_PULL_POLICY, DEFAULT_RUN_RETURN,
    DEFAULT_SUBFLOW_VERSION, Field,
};
use crate::error::RuntimeError;
use crate::model::parse_common::{parse_duration_spec, parse_external_resource};
use crate::model::parse_helpers::{
    get_field, get_opt_bool, get_opt_map, get_opt_str, get_opt_string_vec, get_req_str,
    get_req_value, parse_err, reject_unknown_keys, require_object,
};
use crate::model::task::{
    ContainerCleanup, ContainerLifetime, ContainerPullPolicy, ContainerSpec, RunReturnMode,
    RunTarget, RunTask, ScriptSource, ScriptSpec, ShellSpec, SubflowSpec,
};
use serde_json::{Map, Value};

pub fn parse_run_task(map: &Map<String, Value>, path: &str) -> Result<RunTask, RuntimeError> {
    let sub = format!("{path}.run");
    let run = require_object(get_req_value(map, "run", path)?, &sub)?;
    reject_unknown_keys(
        run,
        &[
            "await",
            "return",
            "container",
            "script",
            "shell",
            "workflow",
        ],
        &sub,
    )?;
    let await_completion = get_opt_bool(run, "await", &sub)?.resolve_or(true);
    let return_text =
        get_opt_str(run, "return", &sub)?.resolve_or_else(|| DEFAULT_RUN_RETURN.to_owned());
    let return_mode = match return_text.as_str() {
        "stdout" => RunReturnMode::StandardOutput,
        "stderr" => RunReturnMode::StandardError,
        "code" => RunReturnMode::ExitCode,
        "all" => RunReturnMode::All,
        "none" => RunReturnMode::Discard,
        other => {
            return Err(parse_err(&sub, format!("invalid run.return '{other}'")));
        }
    };
    let count = usize::from(run.contains_key("container"))
        + usize::from(run.contains_key("script"))
        + usize::from(run.contains_key("shell"))
        + usize::from(run.contains_key("workflow"));
    if count != 1 {
        return Err(parse_err(
            &sub,
            "run must specify exactly one of 'container', 'script', 'shell', or 'workflow'",
        ));
    }
    let target = match get_field(run, "container") {
        Field::Present(v) => {
            RunTarget::Container(parse_container_spec(v, &format!("{sub}.container"))?)
        }
        Field::Absent => match get_field(run, "script") {
            Field::Present(v) => RunTarget::Script(parse_script_spec(v, &format!("{sub}.script"))?),
            Field::Absent => match get_field(run, "shell") {
                Field::Present(v) => {
                    RunTarget::Shell(parse_shell_spec(v, &format!("{sub}.shell"))?)
                }
                Field::Absent => RunTarget::Workflow(parse_subflow_spec(
                    get_req_value(run, "workflow", &sub)?,
                    &format!("{sub}.workflow"),
                )?),
            },
        },
    };
    Ok(RunTask {
        target,
        await_completion,
        return_mode,
    })
}

fn parse_container_spec(value: &Value, path: &str) -> Result<ContainerSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(
        map,
        &[
            "image",
            "name",
            "command",
            "ports",
            "volumes",
            "environment",
            "stdin",
            "arguments",
            "lifetime",
            "pullPolicy",
        ],
        path,
    )?;
    let pull_text = get_opt_str(map, "pullPolicy", path)?
        .resolve_or_else(|| DEFAULT_CONTAINER_PULL_POLICY.to_owned());
    let pull_policy = match pull_text.as_str() {
        "ifNotPresent" => ContainerPullPolicy::IfNotPresent,
        "always" => ContainerPullPolicy::Always,
        "never" => ContainerPullPolicy::Never,
        other => {
            return Err(parse_err(path, format!("invalid pullPolicy '{other}'")));
        }
    };
    let lifetime = match get_field(map, "lifetime") {
        Field::Present(v) => Some(parse_container_lifetime(v, &format!("{path}.lifetime"))?),
        Field::Absent => None,
    };
    Ok(ContainerSpec {
        image: get_req_str(map, "image", path)?,
        name: get_opt_str(map, "name", path)?.into_slot().inner,
        command: get_opt_str(map, "command", path)?.into_slot().inner,
        ports: get_opt_map(map, "ports", path)?,
        volumes: get_opt_map(map, "volumes", path)?,
        environment: get_opt_map(map, "environment", path)?,
        stdin: get_opt_str(map, "stdin", path)?.into_slot().inner,
        arguments: get_opt_string_vec(map, "arguments", path)?,
        lifetime,
        pull_policy,
    })
}

fn parse_container_lifetime(value: &Value, path: &str) -> Result<ContainerLifetime, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["cleanup", "after"], path)?;
    let cleanup_text =
        get_opt_str(map, "cleanup", path)?.resolve_or_else(|| DEFAULT_CONTAINER_CLEANUP.to_owned());
    let cleanup = match cleanup_text.as_str() {
        "always" => ContainerCleanup::Always,
        "never" => ContainerCleanup::Never,
        "eventually" => ContainerCleanup::Eventually,
        other => {
            return Err(parse_err(path, format!("invalid cleanup policy '{other}'")));
        }
    };
    let after = match get_field(map, "after") {
        Field::Present(v) => Some(parse_duration_spec(v, &format!("{path}.after"))?),
        Field::Absent => None,
    };
    Ok(ContainerLifetime { cleanup, after })
}

fn parse_script_spec(value: &Value, path: &str) -> Result<ScriptSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(
        map,
        &[
            "language",
            "code",
            "source",
            "stdin",
            "arguments",
            "environment",
        ],
        path,
    )?;
    let has_code = map.contains_key("code");
    let has_source = map.contains_key("source");
    if has_code == has_source {
        return Err(parse_err(
            path,
            "script must specify exactly one of 'code' or 'source'",
        ));
    }
    let source = match get_opt_str(map, "code", path)? {
        Field::Present(code) => ScriptSource::Inline(code),
        Field::Absent => ScriptSource::External(parse_external_resource(
            get_req_value(map, "source", path)?,
            &format!("{path}.source"),
        )?),
    };
    Ok(ScriptSpec {
        language: get_req_str(map, "language", path)?,
        source,
        stdin: get_opt_str(map, "stdin", path)?.into_slot().inner,
        arguments: get_opt_map(map, "arguments", path)?,
        environment: get_opt_map(map, "environment", path)?,
    })
}

fn parse_shell_spec(value: &Value, path: &str) -> Result<ShellSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(
        map,
        &["command", "stdin", "arguments", "directory", "environment"],
        path,
    )?;
    Ok(ShellSpec {
        command: get_req_str(map, "command", path)?,
        stdin: get_opt_str(map, "stdin", path)?.into_slot().inner,
        arguments: get_opt_string_vec(map, "arguments", path)?,
        directory: get_opt_str(map, "directory", path)?.into_slot().inner,
        environment: get_opt_map(map, "environment", path)?,
    })
}

fn parse_subflow_spec(value: &Value, path: &str) -> Result<SubflowSpec, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["namespace", "name", "version", "input"], path)?;
    let version =
        get_opt_str(map, "version", path)?.resolve_or_else(|| DEFAULT_SUBFLOW_VERSION.to_owned());
    let input = match get_field(map, "input") {
        Field::Present(v) => Some(v.clone()),
        Field::Absent => None,
    };
    Ok(SubflowSpec {
        namespace: get_req_str(map, "namespace", path)?,
        name: get_req_str(map, "name", path)?,
        version,
        input,
    })
}
