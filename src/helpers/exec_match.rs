use crate::config::{Field, FieldSlot, first_vec, inspect_slot, lookup_json_key, pop_vec_front};
use crate::error::WorkflowError;
use crate::helpers::exec::HelperRuntime;
use crate::helpers::exec_blocks::{extract_inner_seq_index, prepend_cursor};
use crate::helpers::exec_helpers::eval_helper_expr;
use crate::helpers::exec_steps::{
    ExecFrameCtx, StepSignal, exec_call_native, exec_step_slice, make_step_failure,
};
use crate::helpers::model::{MatchBranch, MatchDiscriminant, ProcedureStep};
use crate::helpers::types::{
    ContinuationFrame, DispatchState, ErrorCategory, FrameCursor, HelperFailure,
};
use serde_json::Value;
use std::collections::BTreeMap;

pub struct MatchArgs<'a> {
    pub discriminant: &'a MatchDiscriminant,
    pub matched_as: &'a Option<String>,
    pub branches: &'a [MatchBranch],
    pub default_branch: &'a Option<Vec<ProcedureStep>>,
}

pub async fn exec_match(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    args: MatchArgs<'_>,
    resume_cursor: &mut Vec<FrameCursor>,
    child_frames: Vec<ContinuationFrame>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<StepSignal, Box<HelperFailure>> {
    let (branch_idx, matched_val) =
        resolve_match_branch(runtime, step, step_path, &args, resume_cursor, ctx).await?;
    let bind_name = FieldSlot {
        inner: args.matched_as.clone(),
    }
    .resolve_or_else(|| "matched".to_owned());
    let prev_matched = ctx.locals.insert(bind_name.clone(), matched_val.clone());
    let branch_steps = select_branch_steps(
        args.branches,
        args.default_branch,
        branch_idx,
        ctx,
        step,
        step_path,
    )?;
    let branch_path = format!("{step_path}/branch/{branch_idx}");
    let res = exec_step_slice(
        runtime,
        branch_steps,
        &branch_path,
        resume_cursor,
        child_frames,
        ctx,
    )
    .await;
    restore_local(ctx.locals, &bind_name, prev_matched);
    let sig = res?;
    match sig {
        StepSignal::Suspended(mut cp) => {
            let next_inner = extract_inner_seq_index(&mut cp);
            prepend_cursor(
                &mut cp,
                ctx,
                FrameCursor::MatchBranch {
                    branch_index: branch_idx,
                    matched_value: matched_val,
                    next_index: next_inner,
                },
            );
            Ok(StepSignal::Suspended(cp))
        }
        other => Ok(other),
    }
}

async fn resolve_match_branch(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    args: &MatchArgs<'_>,
    resume_cursor: &mut Vec<FrameCursor>,
    ctx: &mut ExecFrameCtx<'_>,
) -> Result<(usize, Value), Box<HelperFailure>> {
    if let Field::Present(FrameCursor::MatchBranch {
        branch_index,
        matched_value,
        next_index,
    }) = first_vec(resume_cursor)
    {
        let idx = *branch_index;
        let val = matched_value.clone();
        let next = *next_index;
        let popped = pop_vec_front(resume_cursor);
        assert!(matches!(popped, Field::Present(_)));
        resume_cursor.insert(0, FrameCursor::Seq { next_index: next });
        return Ok((idx, val));
    }
    let (raw_val, tag_field) =
        eval_discriminant(runtime, step, step_path, args.discriminant, ctx).await?;
    let variant = extract_variant_tag(&raw_val, tag_field).map_err(|err| {
        make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::UnmatchedVariant,
            DispatchState::CompletedFailed,
            err,
        )
    })?;
    match find_match_branch(args.branches, args.default_branch, &variant) {
        Field::Present(chosen) => Ok((chosen, raw_val)),
        Field::Absent => Err(make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::UnmatchedVariant,
            DispatchState::CompletedFailed,
            WorkflowError::validation(format!(
                "unmatched variant '{variant}' and no default branch at {step_path}"
            )),
        )),
    }
}

async fn eval_discriminant<'a>(
    runtime: &HelperRuntime,
    step: &ProcedureStep,
    step_path: &str,
    discriminant: &'a MatchDiscriminant,
    ctx: &ExecFrameCtx<'_>,
) -> Result<(Value, Field<&'a str>), Box<HelperFailure>> {
    match discriminant {
        MatchDiscriminant::Expression { expr, tag_field } => {
            let v = eval_helper_expr(expr, ctx.current, ctx.locals).map_err(|err| {
                make_step_failure(
                    ctx,
                    step,
                    step_path,
                    ErrorCategory::Validation,
                    DispatchState::NotStarted,
                    err,
                )
            })?;
            Ok((v, opt_str_to_field(tag_field)))
        }
        MatchDiscriminant::NativeTask {
            task,
            with,
            tag_field,
        } => {
            let sig = exec_call_native(runtime, step, step_path, task, with, ctx).await?;
            match sig {
                StepSignal::Value(v) => Ok((v, opt_str_to_field(tag_field))),
                _ => Err(make_step_failure(
                    ctx,
                    step,
                    step_path,
                    ErrorCategory::Workflow,
                    DispatchState::CompletedFailed,
                    WorkflowError::runtime("native discriminant did not return a value"),
                )),
            }
        }
    }
}

fn opt_str_to_field(opt: &Option<String>) -> Field<&str> {
    match first_vec(opt.as_slice()) {
        Field::Present(text) => Field::Present(text.as_str()),
        Field::Absent => Field::Absent,
    }
}

fn select_branch_steps<'a>(
    branches: &'a [MatchBranch],
    default_branch: &'a Option<Vec<ProcedureStep>>,
    branch_idx: usize,
    ctx: &ExecFrameCtx<'_>,
    step: &ProcedureStep,
    step_path: &str,
) -> Result<&'a [ProcedureStep], Box<HelperFailure>> {
    if branch_idx < branches.len() {
        return Ok(&branches[branch_idx].steps);
    }
    match first_vec(default_branch.as_slice()) {
        Field::Present(def) => Ok(def.as_slice()),
        Field::Absent => Err(make_step_failure(
            ctx,
            step,
            step_path,
            ErrorCategory::UnmatchedVariant,
            DispatchState::CompletedFailed,
            WorkflowError::validation("default branch missing on resume"),
        )),
    }
}

fn restore_local(locals: &mut BTreeMap<String, Value>, key: &str, previous: Option<Value>) {
    let slot = FieldSlot { inner: previous };
    match inspect_slot(&slot) {
        Field::Present(val) => {
            locals.insert(key.to_owned(), val.clone());
        }
        Field::Absent => {
            locals.remove(key);
        }
    }
}

fn extract_variant_tag(value: &Value, tag_field: Field<&str>) -> Result<String, WorkflowError> {
    match tag_field {
        Field::Present(field) => {
            let Value::Object(map) = value else {
                return Err(WorkflowError::validation(format!(
                    "expected tagged object with field '{field}', got {value}"
                )));
            };
            match lookup_json_key(map, field) {
                Field::Present(Value::String(tag)) => Ok(tag.clone()),
                Field::Present(other) => Ok(other.to_string()),
                Field::Absent => Err(WorkflowError::validation(format!(
                    "discriminant object missing tag field '{field}'"
                ))),
            }
        }
        Field::Absent => match value {
            Value::String(s) => Ok(s.clone()),
            Value::Object(map) => match lookup_json_key(map, "kind") {
                Field::Present(Value::String(tag)) => Ok(tag.clone()),
                Field::Present(other) => Ok(other.to_string()),
                Field::Absent => Err(WorkflowError::validation(
                    "discriminant object missing default tag field 'kind'",
                )),
            },
            other => Ok(other.to_string()),
        },
    }
}

fn find_match_branch(
    branches: &[MatchBranch],
    default_branch: &Option<Vec<ProcedureStep>>,
    variant: &str,
) -> Field<usize> {
    for (idx, b) in branches.iter().enumerate() {
        if b.when_variant == variant {
            return Field::Present(idx);
        }
    }
    if default_branch.iter().count() > 0 {
        return Field::Present(branches.len());
    }
    Field::Absent
}
