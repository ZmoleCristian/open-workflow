use crate::config::{DEFAULT_MAX_LOOP_ITERATIONS, Field, FieldSlot, inspect_slot, lookup_btree};
use crate::error::WorkflowError;
use crate::events::CloudEvent;
use crate::expression::{
    EvalScope, evaluate_bool_expression, evaluate_expression_field, evaluate_string_template,
    evaluate_value_template, value_to_display_string,
};
use crate::model::{
    EmitTask, ExtensionTarget, FlowDirective, ForCollection, ForTask, ForkTask, RaiseError,
    RaiseTask, SetPayload, SetTask, SwitchTask, Task, TaskKind, WaitTask,
};
use crate::runtime::context::{ExecState, resolve_duration_spec, task_pointer};
use crate::runtime::engine::{TaskFlowOutcome, execute_named_task_boxed, execute_task_list_boxed};
use crate::runtime::state::WorkflowEngine;
use serde_json::{Map, Value};
use tokio::task::JoinSet;

pub async fn execute_emit_task(
    emit: &EmitTask,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let props = &emit.event;
    let default_source = format!(
        "/{}/{}/{}",
        state.workflow.document.namespace,
        state.workflow.document.name,
        state.workflow.document.version
    );
    let source = match eval_opt_string(&props.source, input, scope)? {
        Field::Present(s) => s,
        Field::Absent => default_source,
    };
    let event_type = match eval_opt_string(&props.event_type, input, scope)? {
        Field::Present(t) => t,
        Field::Absent => {
            return Err(WorkflowError::validation("emit event requires 'type'"));
        }
    };
    let mut ev = CloudEvent::new(source, event_type, engine.clock.now());
    if let Field::Present(id) = eval_opt_string(&props.id, input, scope)? {
        ev.id = id;
    }
    if let Field::Present(time) = eval_opt_string(&props.time, input, scope)? {
        ev.time = time;
    }
    ev.subject = eval_opt_string(&props.subject, input, scope)?
        .into_slot()
        .inner;
    ev.datacontenttype = eval_opt_string(&props.datacontenttype, input, scope)?
        .into_slot()
        .inner;
    ev.dataschema = eval_opt_string(&props.dataschema, input, scope)?
        .into_slot()
        .inner;
    let data_slot = FieldSlot {
        inner: props.data.clone(),
    };
    if let Field::Present(d) = inspect_slot(&data_slot) {
        ev.data = Some(evaluate_value_template(d, input, scope)?);
    }
    for (k, v) in &props.extensions {
        ev.extensions
            .insert(k.clone(), evaluate_value_template(v, input, scope)?);
    }
    let output = ev.to_envelope_value()?;
    engine.event_bus.publish(ev);
    Ok(output)
}

pub async fn execute_for_task(
    for_task: &ForTask,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskFlowOutcome, WorkflowError> {
    let items: Vec<Value> = match &for_task.collection {
        ForCollection::Inline(list) => {
            let mut evaluated = Vec::with_capacity(list.len());
            for item in list {
                evaluated.push(evaluate_value_template(item, input, scope)?);
            }
            evaluated
        }
        ForCollection::Expression(expr) => {
            let val = evaluate_expression_field(expr, input, scope)?;
            match val {
                Value::Array(arr) => arr,
                Value::Null => Vec::new(),
                other => {
                    return Err(WorkflowError::expression(format!(
                        "for.in expression must evaluate to an array, got {other}"
                    )));
                }
            }
        }
    };
    let mut current = input.clone();
    let do_ptr = format!("{pointer}/do");
    for (idx, item) in items.into_iter().enumerate() {
        if idx >= DEFAULT_MAX_LOOP_ITERATIONS {
            return Err(WorkflowError::runtime(format!(
                "for loop exceeded max iterations ({DEFAULT_MAX_LOOP_ITERATIONS})"
            )));
        }
        state.check_control(engine).await?;
        let prev_each = state.extra_vars.insert(for_task.each.clone(), item);
        let prev_at = state
            .extra_vars
            .insert(for_task.at.clone(), Value::from(idx));
        let keep_going = check_for_while(&for_task.while_condition, &current, state, engine);
        let keep = match keep_going {
            Ok(flag) => flag,
            Err(err) => {
                restore_loop_vars(state, &for_task.each, prev_each, &for_task.at, prev_at);
                return Err(err);
            }
        };
        if !keep {
            restore_loop_vars(state, &for_task.each, prev_each, &for_task.at, prev_at);
            break;
        }
        let previous = state.iteration.replace(idx);
        let iter_res =
            execute_task_list_boxed(&for_task.do_tasks, &do_ptr, current, state, engine).await;
        state.iteration = previous;
        restore_loop_vars(state, &for_task.each, prev_each, &for_task.at, prev_at);
        let outcome = iter_res?;
        current = outcome.output;
        if outcome.ended_workflow {
            return Ok(TaskFlowOutcome {
                output: current,
                directive: Field::Present(FlowDirective::End),
            });
        }
    }
    Ok(TaskFlowOutcome {
        output: current,
        directive: Field::Absent,
    })
}

fn check_for_while(
    condition: &Option<String>,
    current: &Value,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<bool, WorkflowError> {
    let slot = FieldSlot {
        inner: condition.clone(),
    };
    match inspect_slot(&slot) {
        Field::Present(expr) => {
            let loop_scope = state.scope_with_context(engine);
            evaluate_bool_expression(expr, current, &loop_scope)
        }
        Field::Absent => Ok(true),
    }
}

fn restore_loop_vars(
    state: &mut ExecState,
    each_key: &str,
    prev_each: Option<Value>,
    at_key: &str,
    prev_at: Option<Value>,
) {
    let each_slot = FieldSlot { inner: prev_each };
    match inspect_slot(&each_slot) {
        Field::Present(v) => {
            state.extra_vars.insert(each_key.to_owned(), v.clone());
        }
        Field::Absent => {
            state.extra_vars.remove(each_key);
        }
    }
    let at_slot = FieldSlot { inner: prev_at };
    match inspect_slot(&at_slot) {
        Field::Present(v) => {
            state.extra_vars.insert(at_key.to_owned(), v.clone());
        }
        Field::Absent => {
            state.extra_vars.remove(at_key);
        }
    }
}

struct ForkBranchData {
    output: Value,
    directive: FlowDirective,
    pointer: String,
    context: Value,
}

pub async fn execute_fork_task(
    fork: &ForkTask,
    pointer: &str,
    input: &Value,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskFlowOutcome, WorkflowError> {
    if fork.branches.is_empty() {
        return Ok(TaskFlowOutcome {
            output: Value::Array(Vec::new()),
            directive: Field::Absent,
        });
    }
    let branch_prefix = format!("{pointer}/fork/branches");
    let mut join_set: JoinSet<(usize, Result<ForkBranchData, WorkflowError>)> = JoinSet::new();

    for (idx, branch) in fork.branches.iter().enumerate() {
        let branch_ptr = task_pointer(&branch_prefix, idx, &branch.name);
        let branch_task = branch.clone();
        let branch_input = input.clone();
        let branch_engine = engine.clone();
        let mut branch_state = state.fork_child(branch.name.clone());
        join_set.spawn(async move {
            let res = execute_named_task_boxed(
                &branch_task.name,
                &branch_task.task,
                &branch_ptr,
                branch_input,
                &mut branch_state,
                &branch_engine,
            )
            .await;
            let mapped = res.map(|out| ForkBranchData {
                output: out.output,
                directive: out.directive,
                pointer: branch_ptr,
                context: branch_state.context,
            });
            (idx, mapped)
        });
    }

    if fork.compete {
        return collect_competing_fork(&mut join_set, &branch_prefix, state, engine).await;
    }
    collect_all_fork(
        &mut join_set,
        fork.branches.len(),
        &branch_prefix,
        state,
        engine,
    )
    .await
}

async fn collect_competing_fork(
    join_set: &mut JoinSet<(usize, Result<ForkBranchData, WorkflowError>)>,
    branch_prefix: &str,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskFlowOutcome, WorkflowError> {
    let mut last_err: Field<WorkflowError> = Field::Absent;
    loop {
        let Some(joined) = join_set.join_next().await else {
            break;
        };
        match joined {
            Ok((_idx, Ok(data))) => {
                join_set.abort_all();
                state.trace.cancel_active_under_prefix(
                    &state.workflow_id,
                    &state.instance_name,
                    branch_prefix,
                    Field::Present(data.pointer.as_str()),
                    engine,
                );
                state.context = data.context;
                let directive = if data.directive == FlowDirective::End {
                    Field::Present(FlowDirective::End)
                } else {
                    Field::Absent
                };
                return Ok(TaskFlowOutcome {
                    output: data.output,
                    directive,
                });
            }
            Ok((_idx, Err(err))) => {
                tracing::warn!(error = %err, "competing fork branch faulted");
                last_err = Field::Present(err);
            }
            Err(join_err) => {
                tracing::warn!(error = %join_err, "competing fork branch join failed");
                last_err = Field::Present(WorkflowError::runtime(format!(
                    "fork branch join error: {join_err}"
                )));
            }
        }
    }
    match last_err {
        Field::Present(err) => Err(err),
        Field::Absent => Err(WorkflowError::runtime("fork had no competing branches")),
    }
}

async fn collect_all_fork(
    join_set: &mut JoinSet<(usize, Result<ForkBranchData, WorkflowError>)>,
    branch_count: usize,
    branch_prefix: &str,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<TaskFlowOutcome, WorkflowError> {
    let mut outputs: Vec<Field<Value>> = vec![Field::Absent; branch_count];
    let mut any_ended = false;
    loop {
        let Some(joined) = join_set.join_next().await else {
            break;
        };
        match joined {
            Ok((idx, Ok(data))) => {
                if data.directive == FlowDirective::End {
                    any_ended = true;
                }
                outputs[idx] = Field::Present(data.output);
            }
            Ok((_idx, Err(err))) => {
                join_set.abort_all();
                state.trace.cancel_active_under_prefix(
                    &state.workflow_id,
                    &state.instance_name,
                    branch_prefix,
                    Field::Absent,
                    engine,
                );
                return Err(err);
            }
            Err(join_err) => {
                join_set.abort_all();
                state.trace.cancel_active_under_prefix(
                    &state.workflow_id,
                    &state.instance_name,
                    branch_prefix,
                    Field::Absent,
                    engine,
                );
                return Err(WorkflowError::runtime(format!(
                    "fork branch join error: {join_err}"
                )));
            }
        }
    }
    let mut ordered = Vec::with_capacity(branch_count);
    for slot in outputs {
        ordered.push(slot.resolve_or(Value::Null));
    }
    let directive = if any_ended {
        Field::Present(FlowDirective::End)
    } else {
        Field::Absent
    };
    Ok(TaskFlowOutcome {
        output: Value::Array(ordered),
        directive,
    })
}

pub fn execute_raise_task(
    raise: &RaiseTask,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
) -> Result<Value, WorkflowError> {
    let def = match &raise.error {
        RaiseError::Inline(inline) => inline,
        RaiseError::Named(name) => match lookup_btree(&state.workflow.r#use.errors, name) {
            Field::Present(found) => found,
            Field::Absent => {
                return Err(
                    WorkflowError::configuration(format!("unknown error '{name}'"))
                        .with_instance(pointer),
                );
            }
        },
    };
    let error_type =
        value_to_display_string(&evaluate_string_template(&def.error_type, input, scope)?);
    let mut fault = WorkflowError::new(error_type, def.status).with_instance(pointer);
    if let Field::Present(title) = eval_opt_string(&def.title, input, scope)? {
        fault = fault.with_title(title);
    }
    if let Field::Present(detail) = eval_opt_string(&def.detail, input, scope)? {
        fault = fault.with_detail(detail);
    }
    Err(fault)
}

pub fn execute_set_task(
    set: &SetTask,
    input: &Value,
    scope: &EvalScope,
) -> Result<Value, WorkflowError> {
    match &set.payload {
        SetPayload::Expression(expr) => evaluate_expression_field(expr, input, scope),
        SetPayload::Object(obj) => {
            let mut out = Map::new();
            for (k, v) in obj {
                out.insert(k.clone(), evaluate_value_template(v, input, scope)?);
            }
            Ok(Value::Object(out))
        }
    }
}

pub fn execute_switch_task(
    switch: &SwitchTask,
    input: &Value,
    scope: &EvalScope,
) -> Result<TaskFlowOutcome, WorkflowError> {
    let mut default_directive: Field<FlowDirective> = Field::Absent;
    for case in &switch.cases {
        let when_slot = FieldSlot {
            inner: case.when.clone(),
        };
        match inspect_slot(&when_slot) {
            Field::Present(expr) => {
                if evaluate_bool_expression(expr, input, scope)? {
                    return Ok(TaskFlowOutcome {
                        output: input.clone(),
                        directive: Field::Present(case.then.clone()),
                    });
                }
            }
            Field::Absent => {
                default_directive = Field::Present(case.then.clone());
            }
        }
    }
    Ok(TaskFlowOutcome {
        output: input.clone(),
        directive: default_directive,
    })
}

pub async fn execute_wait_task(
    wait: &WaitTask,
    input: &Value,
    scope: &EvalScope,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let dur = resolve_duration_spec(&wait.duration, input, scope)?;
    engine.clock.sleep(dur).await;
    Ok(input.clone())
}

pub fn task_matches_extension_target(task: &Task, target: &ExtensionTarget) -> bool {
    match target {
        ExtensionTarget::All => true,
        ExtensionTarget::Call => matches!(task.kind, TaskKind::Call(_)),
        ExtensionTarget::Composite => matches!(
            task.kind,
            TaskKind::Do(_) | TaskKind::For(_) | TaskKind::Fork(_) | TaskKind::Try(_)
        ),
        ExtensionTarget::Emit => matches!(task.kind, TaskKind::Emit(_)),
        ExtensionTarget::For => matches!(task.kind, TaskKind::For(_)),
        ExtensionTarget::Listen => matches!(task.kind, TaskKind::Listen(_)),
        ExtensionTarget::Raise => matches!(task.kind, TaskKind::Raise(_)),
        ExtensionTarget::Run => matches!(task.kind, TaskKind::Run(_)),
        ExtensionTarget::Set => matches!(task.kind, TaskKind::Set(_)),
        ExtensionTarget::Switch => matches!(task.kind, TaskKind::Switch(_)),
        ExtensionTarget::Try => matches!(task.kind, TaskKind::Try(_)),
        ExtensionTarget::Wait => matches!(task.kind, TaskKind::Wait(_)),
    }
}

fn eval_opt_string(
    field: &Option<String>,
    input: &Value,
    scope: &EvalScope,
) -> Result<Field<String>, WorkflowError> {
    let slot = FieldSlot {
        inner: field.clone(),
    };
    match inspect_slot(&slot) {
        Field::Present(raw) => {
            let val = evaluate_string_template(raw, input, scope)?;
            Ok(Field::Present(value_to_display_string(&val)))
        }
        Field::Absent => Ok(Field::Absent),
    }
}
