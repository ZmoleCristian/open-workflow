use crate::config::{Field, FieldSlot, inspect_slot};
use crate::error::WorkflowError;
use crate::expression::{EvalScope, evaluate_bool_expression};
use crate::model::{NamedExtension, NamedTask, Task};
use crate::runtime::context::ExecState;
use crate::runtime::engine::execute_task_list_boxed;
use crate::runtime::state::WorkflowEngine;
use crate::runtime::task_exec::task_matches_extension_target;
use serde_json::Value;

pub struct ExtensionRunOutcome {
    pub output: Value,
    pub short_circuit: bool,
    pub ended_workflow: bool,
}

pub fn select_matching_extensions(
    extensions: &[NamedExtension],
    task: &Task,
    transformed_input: &Value,
    body_scope: &EvalScope,
) -> Result<Vec<usize>, WorkflowError> {
    let mut matching = Vec::new();
    for (idx, ext) in extensions.iter().enumerate() {
        if !task_matches_extension_target(task, &ext.extension.extend) {
            continue;
        }
        let when_slot = FieldSlot {
            inner: ext.extension.when.clone(),
        };
        let applies = match inspect_slot(&when_slot) {
            Field::Present(expr) => evaluate_bool_expression(expr, transformed_input, body_scope)?,
            Field::Absent => true,
        };
        if applies {
            matching.push(idx);
        }
    }
    Ok(matching)
}

pub async fn run_extension_tasks(
    tasks: &[NamedTask],
    prefix: &str,
    initial: Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<ExtensionRunOutcome, WorkflowError> {
    let prev_in_ext = state.in_extension;
    state.in_extension = true;
    let res = execute_task_list_boxed(tasks, prefix, initial, state, engine).await;
    state.in_extension = prev_in_ext;
    let outcome = res?;
    let ended_workflow = outcome.ended_workflow;
    let short_circuit = ended_workflow || outcome.exited_scope;
    Ok(ExtensionRunOutcome {
        output: outcome.output,
        short_circuit,
        ended_workflow,
    })
}
