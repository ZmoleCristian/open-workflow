use crate::config::{Field, lookup_btree};
use crate::error::WorkflowError;
use crate::model::{
    CallTarget, Endpoint, NamedTask, RunTarget, SchemaSource, ScriptSource, Task, TaskKind,
    Workflow,
};
use crate::runtime::context::task_pointer;
use std::collections::BTreeSet;

pub fn validate_workflow_capabilities(workflow: &Workflow) -> Result<(), WorkflowError> {
    for spec in workflow.input.iter() {
        for schema in spec.schema.iter() {
            check_schema_source(&schema.source, "/input/schema")?;
        }
    }
    for spec in workflow.output.iter() {
        for schema in spec.schema.iter() {
            check_schema_source(&schema.source, "/output/schema")?;
        }
    }
    let mut visited_fns = BTreeSet::new();
    check_task_list(&workflow.do_tasks, "/do", workflow, &mut visited_fns)?;
    for ext in &workflow.r#use.extensions {
        let base = format!("/use/extensions/{}", ext.name);
        check_task_list(
            &ext.extension.before,
            &format!("{base}/before"),
            workflow,
            &mut visited_fns,
        )?;
        check_task_list(
            &ext.extension.after,
            &format!("{base}/after"),
            workflow,
            &mut visited_fns,
        )?;
    }
    Ok(())
}

fn check_task_list(
    tasks: &[NamedTask],
    prefix: &str,
    workflow: &Workflow,
    visited_fns: &mut BTreeSet<String>,
) -> Result<(), WorkflowError> {
    for (idx, named) in tasks.iter().enumerate() {
        let ptr = task_pointer(prefix, idx, &named.name);
        check_task(&named.task, &ptr, workflow, visited_fns)?;
    }
    Ok(())
}

fn check_task(
    task: &Task,
    pointer: &str,
    workflow: &Workflow,
    visited_fns: &mut BTreeSet<String>,
) -> Result<(), WorkflowError> {
    check_task_schemas(task, pointer)?;
    match &task.kind {
        TaskKind::Call(call) => check_call_target(&call.target, pointer, workflow, visited_fns),
        TaskKind::Run(run) => check_run_target(&run.target, pointer),
        TaskKind::Do(do_task) => check_task_list(
            &do_task.tasks,
            &format!("{pointer}/do"),
            workflow,
            visited_fns,
        ),
        TaskKind::For(for_task) => check_task_list(
            &for_task.do_tasks,
            &format!("{pointer}/do"),
            workflow,
            visited_fns,
        ),
        TaskKind::Fork(fork) => check_task_list(
            &fork.branches,
            &format!("{pointer}/fork"),
            workflow,
            visited_fns,
        ),
        TaskKind::Try(try_task) => {
            check_task_list(
                &try_task.try_tasks,
                &format!("{pointer}/try"),
                workflow,
                visited_fns,
            )?;
            check_task_list(
                &try_task.catch.do_tasks,
                &format!("{pointer}/catch/do"),
                workflow,
                visited_fns,
            )
        }
        TaskKind::Listen(listen) => {
            for iter_cfg in listen.foreach.iter() {
                check_task_list(
                    &iter_cfg.do_tasks,
                    &format!("{pointer}/foreach/do"),
                    workflow,
                    visited_fns,
                )?;
            }
            Ok(())
        }
        TaskKind::Emit(_)
        | TaskKind::Raise(_)
        | TaskKind::Set(_)
        | TaskKind::Switch(_)
        | TaskKind::Wait(_) => Ok(()),
    }
}

fn check_task_schemas(task: &Task, pointer: &str) -> Result<(), WorkflowError> {
    for spec in task.base.input.iter() {
        for schema in spec.schema.iter() {
            check_schema_source(&schema.source, &format!("{pointer}/input/schema"))?;
        }
    }
    for spec in task.base.output.iter() {
        for schema in spec.schema.iter() {
            check_schema_source(&schema.source, &format!("{pointer}/output/schema"))?;
        }
    }
    for spec in task.base.export.iter() {
        for schema in spec.schema.iter() {
            check_schema_source(&schema.source, &format!("{pointer}/export/schema"))?;
        }
    }
    Ok(())
}

fn check_call_target(
    target: &CallTarget,
    pointer: &str,
    workflow: &Workflow,
    visited_fns: &mut BTreeSet<String>,
) -> Result<(), WorkflowError> {
    match target {
        CallTarget::Http(_) => require_feature(cfg!(feature = "http"), "http", pointer),
        CallTarget::OpenApi(_) => require_feature(cfg!(feature = "openapi"), "openapi", pointer),
        CallTarget::AsyncApi(asyncapi) => {
            require_feature(cfg!(feature = "asyncapi"), "asyncapi", pointer)?;
            for sub in asyncapi.subscription.iter() {
                for iter_cfg in sub.foreach.iter() {
                    check_task_list(
                        &iter_cfg.do_tasks,
                        &format!("{pointer}/foreach/do"),
                        workflow,
                        visited_fns,
                    )?;
                }
            }
            Ok(())
        }
        CallTarget::Grpc(grpc) => {
            require_feature(cfg!(feature = "grpc"), "grpc", pointer)?;
            check_remote_endpoint(&grpc.proto.endpoint, pointer)
        }
        CallTarget::A2a(_) => require_feature(cfg!(feature = "a2a"), "a2a", pointer),
        CallTarget::Mcp(_) => require_feature(cfg!(feature = "mcp"), "mcp", pointer),
        CallTarget::Function(func) => {
            if func.name.starts_with("http://") || func.name.starts_with("https://") {
                return require_feature(cfg!(feature = "http"), "http", pointer);
            }
            if visited_fns.insert(func.name.clone())
                && let Field::Present(task_def) =
                    lookup_btree(&workflow.r#use.functions, &func.name)
            {
                let fn_ptr = format!("/use/functions/{}", func.name);
                check_task(task_def, &fn_ptr, workflow, visited_fns)?;
            }
            Ok(())
        }
    }
}

fn check_run_target(target: &RunTarget, pointer: &str) -> Result<(), WorkflowError> {
    match target {
        RunTarget::Workflow(_) => Ok(()),
        RunTarget::Shell(_) | RunTarget::Container(_) => {
            require_feature(cfg!(feature = "process"), "process", pointer)
        }
        RunTarget::Script(script) => {
            require_feature(cfg!(feature = "process"), "process", pointer)?;
            if let ScriptSource::External(res) = &script.source {
                check_remote_endpoint(&res.endpoint, pointer)?;
            }
            Ok(())
        }
    }
}

fn check_schema_source(source: &SchemaSource, pointer: &str) -> Result<(), WorkflowError> {
    match source {
        SchemaSource::Inline(_) => Ok(()),
        SchemaSource::External(res) => check_remote_endpoint(&res.endpoint, pointer),
    }
}

fn check_remote_endpoint(endpoint: &Endpoint, pointer: &str) -> Result<(), WorkflowError> {
    let uri = match endpoint {
        Endpoint::Uri(raw) => raw.as_str(),
        Endpoint::Config(cfg) => cfg.uri.as_str(),
    };
    if uri.starts_with("http://") || uri.starts_with("https://") {
        return require_feature(cfg!(feature = "http"), "http", pointer);
    }
    Ok(())
}

fn require_feature(enabled: bool, feature_name: &str, pointer: &str) -> Result<(), WorkflowError> {
    if enabled {
        Ok(())
    } else {
        Err(WorkflowError::configuration(format!(
            "capability '{feature_name}' is disabled in this build (enable the '{feature_name}' Cargo feature)"
        ))
        .with_instance(pointer))
    }
}
