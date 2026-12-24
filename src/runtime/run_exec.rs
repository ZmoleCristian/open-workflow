use crate::config::{Field, FieldSlot, inspect_slot};
use crate::error::WorkflowError;
use crate::expression::{EvalScope, evaluate_value_template};
#[cfg(feature = "process")]
use crate::expression::{evaluate_string_template, value_to_display_string};
#[cfg(feature = "process")]
use crate::model::{ContainerCleanup, ScriptSource};
use crate::model::{
    ContainerSpec, RunReturnMode, RunTarget, RunTask, ScriptSpec, ShellSpec, SubflowSpec,
};
#[cfg(feature = "process")]
use crate::process::{ContainerExecution, ScriptExecution, ShellExecution};
use crate::runtime::context::ExecState;
#[cfg(feature = "process")]
use crate::runtime::context::fetch_resource_bytes;
use crate::runtime::engine::execute_subworkflow_boxed;
use crate::runtime::state::{StatusPhase, WorkflowEngine};
#[cfg(feature = "process")]
use serde_json::Map;
use serde_json::Value;
#[cfg(feature = "process")]
use std::collections::BTreeMap;

pub async fn execute_run_task(
    task_name: &str,
    run: &RunTask,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    match &run.target {
        RunTarget::Workflow(subflow) => {
            execute_subflow(subflow, run, pointer, input, scope, state, engine).await
        }
        RunTarget::Shell(shell) => execute_shell(shell, run, input, scope, engine).await,
        RunTarget::Script(script) => execute_script(script, run, input, scope, state, engine).await,
        RunTarget::Container(container) => {
            execute_container(task_name, container, run, input, scope, state, engine).await
        }
    }
}

async fn execute_subflow(
    subflow: &SubflowSpec,
    run: &RunTask,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let next_depth = state
        .subflow_depth
        .checked_add(1)
        .ok_or_else(|| WorkflowError::runtime("subworkflow depth overflow"))?;
    if next_depth > engine.max_subflow_depth {
        return Err(WorkflowError::runtime(format!(
            "subworkflow recursion exceeded max depth ({})",
            engine.max_subflow_depth
        )));
    }
    let child_workflow = engine
        .registry
        .resolve(&subflow.namespace, &subflow.name, &subflow.version)
        .map_err(|err| WorkflowError::configuration(err.to_string()).with_instance(pointer))?;
    let child_input_slot = FieldSlot {
        inner: subflow.input.clone(),
    };
    let child_input = match inspect_slot(&child_input_slot) {
        Field::Present(raw) => evaluate_value_template(raw, input, scope)?,
        Field::Absent => input.clone(),
    };
    if !run.await_completion {
        let engine_clone = engine.clone();
        let control_clone = state.control.clone();
        tokio::spawn(async move {
            match execute_subworkflow_boxed(
                engine_clone,
                child_workflow,
                child_input,
                next_depth,
                control_clone,
            )
            .await
            {
                Ok(_report) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "detached subworkflow failed");
                }
            }
        });
        return Ok(input.clone());
    }
    let report = execute_subworkflow_boxed(
        engine.clone(),
        child_workflow,
        child_input,
        next_depth,
        state.control.clone(),
    )
    .await?;
    match report.status {
        StatusPhase::Completed => match run.return_mode {
            RunReturnMode::Discard => Ok(Value::Null),
            _ => Ok(FieldSlot {
                inner: report.output,
            }
            .resolve_or(Value::Null)),
        },
        StatusPhase::Faulted => {
            let err = FieldSlot {
                inner: report.error,
            }
            .resolve_or_else(|| WorkflowError::runtime("child workflow faulted without error"));
            Err(err)
        }
        other => Err(WorkflowError::runtime(format!(
            "child workflow ended in status {}",
            other.as_str()
        ))),
    }
}

#[cfg(feature = "process")]
async fn execute_shell(
    shell: &ShellSpec,
    run: &RunTask,
    input: &Value,
    scope: &EvalScope,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let command = eval_display(&shell.command, input, scope)?;
    let stdin = eval_opt_display(&shell.stdin, input, scope)?;
    let directory = eval_opt_display(&shell.directory, input, scope)?;
    let mut arguments = Vec::with_capacity(shell.arguments.len());
    for arg in &shell.arguments {
        arguments.push(eval_display(arg, input, scope)?);
    }
    let environment = eval_env_map(&shell.environment, input, scope)?;
    let spec = ShellExecution {
        command,
        stdin,
        arguments,
        directory,
        environment,
    };
    if !run.await_completion {
        let runner = engine.process_runner.clone();
        tokio::spawn(async move {
            match runner.run_shell(spec).await {
                Ok(_res) => {}
                Err(err) => tracing::warn!(error = %err, "detached shell task failed"),
            }
        });
        return Ok(input.clone());
    }
    let res = engine.process_runner.run_shell(spec).await?;
    if res.code != 0
        && run.return_mode != RunReturnMode::ExitCode
        && run.return_mode != RunReturnMode::All
    {
        return Err(WorkflowError::runtime(format!(
            "shell exited with code {}: {}",
            res.code, res.stderr
        )));
    }
    Ok(res.format_return(&run.return_mode))
}

#[cfg(feature = "process")]
async fn execute_script(
    script: &ScriptSpec,
    run: &RunTask,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let code = match &script.source {
        ScriptSource::Inline(text) => text.clone(),
        ScriptSource::External(res) => {
            let bytes = fetch_resource_bytes(res, state, engine, input, scope).await?;
            String::from_utf8(bytes)
                .map_err(|err| WorkflowError::runtime(format!("external script UTF-8: {err}")))?
        }
    };
    let stdin = eval_opt_display(&script.stdin, input, scope)?;
    let mut arguments = Map::new();
    for (k, v) in &script.arguments {
        arguments.insert(k.clone(), evaluate_value_template(v, input, scope)?);
    }
    let environment = eval_env_map(&script.environment, input, scope)?;
    let spec = ScriptExecution {
        language: script.language.clone(),
        code,
        stdin,
        arguments,
        environment,
    };
    if !run.await_completion {
        let runner = engine.process_runner.clone();
        tokio::spawn(async move {
            match runner.run_script(spec).await {
                Ok(_res) => {}
                Err(err) => tracing::warn!(error = %err, "detached script task failed"),
            }
        });
        return Ok(input.clone());
    }
    let res = engine.process_runner.run_script(spec).await?;
    if res.code != 0
        && run.return_mode != RunReturnMode::ExitCode
        && run.return_mode != RunReturnMode::All
    {
        return Err(WorkflowError::runtime(format!(
            "script exited with code {}: {}",
            res.code, res.stderr
        )));
    }
    Ok(res.format_return(&run.return_mode))
}

#[cfg(feature = "process")]
async fn execute_container(
    task_name: &str,
    container: &ContainerSpec,
    run: &RunTask,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let default_name = format!(
        "{}-{}.{}-{}",
        state.workflow.document.name,
        state.workflow_id,
        state.workflow.document.namespace,
        task_name
    );
    let name_slot = FieldSlot {
        inner: eval_opt_display(&container.name, input, scope)?,
    };
    let name = name_slot.resolve_or(default_name);
    let command = eval_opt_display(&container.command, input, scope)?;
    let stdin = eval_opt_display(&container.stdin, input, scope)?;
    let mut arguments = Vec::with_capacity(container.arguments.len());
    for arg in &container.arguments {
        arguments.push(eval_display(arg, input, scope)?);
    }
    let ports = eval_env_map(&container.ports, input, scope)?;
    let volumes = eval_env_map(&container.volumes, input, scope)?;
    let environment = eval_env_map(&container.environment, input, scope)?;
    let life_slot = FieldSlot {
        inner: container.lifetime.clone(),
    };
    let cleanup = match inspect_slot(&life_slot) {
        Field::Present(life) => life.cleanup.clone(),
        Field::Absent => ContainerCleanup::Never,
    };
    let spec = ContainerExecution {
        image: eval_display(&container.image, input, scope)?,
        name,
        command,
        ports,
        volumes,
        environment,
        stdin,
        arguments,
        cleanup,
        pull_policy: container.pull_policy.clone(),
    };
    if !run.await_completion {
        let runner = engine.process_runner.clone();
        tokio::spawn(async move {
            match runner.run_container(spec).await {
                Ok(_res) => {}
                Err(err) => tracing::warn!(error = %err, "detached container task failed"),
            }
        });
        return Ok(input.clone());
    }
    let res = engine.process_runner.run_container(spec).await?;
    if res.code != 0
        && run.return_mode != RunReturnMode::ExitCode
        && run.return_mode != RunReturnMode::All
    {
        return Err(WorkflowError::runtime(format!(
            "container exited with code {}: {}",
            res.code, res.stderr
        )));
    }
    Ok(res.format_return(&run.return_mode))
}

#[cfg(feature = "process")]
fn eval_display(raw: &str, input: &Value, scope: &EvalScope) -> Result<String, WorkflowError> {
    let val = evaluate_string_template(raw, input, scope)?;
    Ok(value_to_display_string(&val))
}

#[cfg(feature = "process")]
fn eval_opt_display(
    raw: &Option<String>,
    input: &Value,
    scope: &EvalScope,
) -> Result<Option<String>, WorkflowError> {
    let slot = FieldSlot { inner: raw.clone() };
    match inspect_slot(&slot) {
        Field::Present(text) => Ok(Some(eval_display(text, input, scope)?)),
        Field::Absent => Ok(None),
    }
}

#[cfg(feature = "process")]
fn eval_env_map(
    map: &Map<String, Value>,
    input: &Value,
    scope: &EvalScope,
) -> Result<BTreeMap<String, String>, WorkflowError> {
    let mut out = BTreeMap::new();
    for (k, v) in map {
        let eval = evaluate_value_template(v, input, scope)?;
        out.insert(k.clone(), value_to_display_string(&eval));
    }
    Ok(out)
}

#[cfg(not(feature = "process"))]
async fn execute_shell(
    _shell: &ShellSpec,
    _run: &RunTask,
    _input: &Value,
    _scope: &EvalScope,
    _engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'process' is disabled in this build (enable the 'process' Cargo feature)",
    ))
}

#[cfg(not(feature = "process"))]
async fn execute_script(
    _script: &ScriptSpec,
    _run: &RunTask,
    _input: &Value,
    _scope: &EvalScope,
    _state: &ExecState,
    _engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'process' is disabled in this build (enable the 'process' Cargo feature)",
    ))
}

#[cfg(not(feature = "process"))]
async fn execute_container(
    _task_name: &str,
    _container: &ContainerSpec,
    _run: &RunTask,
    _input: &Value,
    _scope: &EvalScope,
    _state: &ExecState,
    _engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'process' is disabled in this build (enable the 'process' Cargo feature)",
    ))
}
