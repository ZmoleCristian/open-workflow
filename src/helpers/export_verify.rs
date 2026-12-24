use crate::config::{Field, lookup_btree};
use crate::expression::{
    find_expression_close_byte, is_wrapped_expression, strip_expression_wrapper,
};
use crate::model::{
    ForCollection, ForTask, NamedTask, RaiseError, RunTarget, SetPayload, TaskKind, Workflow,
    WorkflowRef,
};
use jaq_core::load::{Arena, File, Loader};
use jaq_core::{Compiler, data};
use jaq_json::Val;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceStepOrigin {
    pub procedure: WorkflowRef,
    pub source_file: Option<PathBuf>,
    pub step_path: String,
    pub label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportLowerFailure {
    pub origin: Field<Box<SourceStepOrigin>>,
    pub generated_path: Field<String>,
    pub capability: String,
    pub reason: String,
}

impl fmt::Display for ExportLowerFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.reason, self.capability)
    }
}

struct VerifyCtx<'a> {
    origins: &'a BTreeMap<String, SourceStepOrigin>,
    active_origin: Field<&'a SourceStepOrigin>,
}

impl<'a> VerifyCtx<'a> {
    fn with_task(&self, task_name: &str) -> Self {
        let next_origin = match lookup_btree(self.origins, &task_name.to_owned()) {
            Field::Present(found) => Field::Present(found),
            Field::Absent => self.active_origin.clone(),
        };
        Self {
            origins: self.origins,
            active_origin: next_origin,
        }
    }

    fn fail(&self, site: &str, reason: String) -> ExportLowerFailure {
        let origin = match &self.active_origin {
            Field::Present(orig) => Field::Present(Box::new((*orig).clone())),
            Field::Absent => Field::Absent,
        };
        ExportLowerFailure {
            origin,
            generated_path: Field::Present(site.to_owned()),
            capability: "helper.export".to_owned(),
            reason,
        }
    }
}

pub fn verify_exported_workflow_jq(
    workflow: &Workflow,
    origins: &BTreeMap<String, SourceStepOrigin>,
) -> Result<(), ExportLowerFailure> {
    let mut vars = vec![
        "$context".to_owned(),
        "$input".to_owned(),
        "$output".to_owned(),
        "$workflow".to_owned(),
        "$task".to_owned(),
        "$runtime".to_owned(),
        "$secrets".to_owned(),
        "$authorization".to_owned(),
        "$error".to_owned(),
    ];
    let ctx = VerifyCtx {
        origins,
        active_origin: Field::Absent,
    };
    for spec in workflow.input.iter() {
        for from in spec.from.iter() {
            verify_value_template(from, &vars, "/input/from", &ctx)?;
        }
    }
    verify_task_list(&workflow.do_tasks, "/do", &mut vars, &ctx)?;
    for spec in workflow.output.iter() {
        for out_as in spec.r#as.iter() {
            verify_value_template(out_as, &vars, "/output/as", &ctx)?;
        }
    }
    Ok(())
}

fn verify_task_list(
    tasks: &[NamedTask],
    prefix: &str,
    vars: &mut Vec<String>,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    for (idx, named) in tasks.iter().enumerate() {
        let site = format!("{prefix}/{idx}/{}", named.name);
        let task_ctx = ctx.with_task(&named.name);
        verify_single_task(named, &site, vars, &task_ctx)?;
    }
    Ok(())
}

fn verify_single_task(
    named: &NamedTask,
    site: &str,
    vars: &mut Vec<String>,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    let base = &named.task.base;
    for cond in base.condition.iter() {
        verify_expr_field(cond, vars, &format!("{site}/if"), ctx)?;
    }
    for inp in base.input.iter() {
        for from in inp.from.iter() {
            verify_value_template(from, vars, &format!("{site}/input/from"), ctx)?;
        }
    }
    for out in base.output.iter() {
        for out_as in out.r#as.iter() {
            verify_value_template(out_as, vars, &format!("{site}/output/as"), ctx)?;
        }
    }
    for exp in base.export.iter() {
        for exp_as in exp.r#as.iter() {
            verify_value_template(exp_as, vars, &format!("{site}/export/as"), ctx)?;
        }
    }
    verify_task_kind(&named.task.kind, site, vars, ctx)
}

fn verify_task_kind(
    kind: &TaskKind,
    site: &str,
    vars: &mut Vec<String>,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    match kind {
        TaskKind::Do(do_task) => verify_task_list(&do_task.tasks, &format!("{site}/do"), vars, ctx),
        TaskKind::For(for_task) => verify_for_task(for_task, site, vars, ctx),
        TaskKind::Switch(sw) => {
            for (idx, case) in sw.cases.iter().enumerate() {
                for when_expr in case.when.iter() {
                    verify_expr_field(when_expr, vars, &format!("{site}/switch/{idx}/when"), ctx)?;
                }
            }
            Ok(())
        }
        TaskKind::Set(set) => match &set.payload {
            SetPayload::Expression(expr) => {
                verify_expr_field(expr, vars, &format!("{site}/set"), ctx)
            }
            SetPayload::Object(map) => {
                for (k, v) in map {
                    verify_string_template(k, vars, &format!("{site}/set/key"), ctx)?;
                    verify_value_template(v, vars, &format!("{site}/set/{k}"), ctx)?;
                }
                Ok(())
            }
        },
        TaskKind::Raise(raise) => {
            if let RaiseError::Inline(def) = &raise.error {
                verify_string_template(&def.error_type, vars, &format!("{site}/raise/type"), ctx)?;
                for title in def.title.iter() {
                    verify_string_template(title, vars, &format!("{site}/raise/title"), ctx)?;
                }
                for detail in def.detail.iter() {
                    verify_string_template(detail, vars, &format!("{site}/raise/detail"), ctx)?;
                }
            }
            Ok(())
        }
        TaskKind::Run(run) => {
            if let RunTarget::Workflow(sub) = &run.target {
                for inp in sub.input.iter() {
                    verify_value_template(inp, vars, &format!("{site}/run/workflow/input"), ctx)?;
                }
            }
            Ok(())
        }
        TaskKind::Fork(fork) => {
            verify_task_list(&fork.branches, &format!("{site}/fork"), vars, ctx)
        }
        TaskKind::Try(try_task) => {
            verify_task_list(&try_task.try_tasks, &format!("{site}/try"), vars, ctx)?;
            verify_task_list(
                &try_task.catch.do_tasks,
                &format!("{site}/catch"),
                vars,
                ctx,
            )
        }
        TaskKind::Call(_) | TaskKind::Emit(_) | TaskKind::Listen(_) | TaskKind::Wait(_) => Ok(()),
    }
}

fn verify_for_task(
    for_task: &ForTask,
    site: &str,
    vars: &mut Vec<String>,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    match &for_task.collection {
        ForCollection::Expression(expr) => {
            verify_expr_field(expr, vars, &format!("{site}/for/in"), ctx)?;
        }
        ForCollection::Inline(items) => {
            for item in items {
                verify_value_template(item, vars, &format!("{site}/for/in"), ctx)?;
            }
        }
    }
    let prev_len = vars.len();
    vars.push(format!("${}", for_task.each));
    vars.push(format!("${}", for_task.at));
    for while_expr in for_task.while_condition.iter() {
        verify_expr_field(while_expr, vars, &format!("{site}/for/while"), ctx)?;
    }
    let res = verify_task_list(&for_task.do_tasks, &format!("{site}/do"), vars, ctx);
    vars.truncate(prev_len);
    res
}

fn verify_value_template(
    value: &Value,
    vars: &[String],
    site: &str,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    match value {
        Value::String(text) => verify_string_template(text, vars, site, ctx),
        Value::Array(items) => {
            for item in items {
                verify_value_template(item, vars, site, ctx)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for (k, v) in map {
                verify_string_template(k, vars, &format!("{site}/key"), ctx)?;
                verify_value_template(v, vars, &format!("{site}/{k}"), ctx)?;
            }
            Ok(())
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
    }
}

fn verify_string_template(
    text: &str,
    vars: &[String],
    site: &str,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    if is_wrapped_expression(text) {
        let inner = strip_expression_wrapper(text);
        return compile_jq_expr(inner, vars, site, ctx);
    }
    if !text.contains("${") {
        return Ok(());
    }
    let bytes = text.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
        if idx + 1 < bytes.len() && bytes[idx] == b'$' && bytes[idx + 1] == b'{' {
            let start_expr = idx + 2;
            let end_brace = find_expression_close_byte(text, start_expr).map_err(|err| {
                ctx.fail(site, format!("generated template invalid at {site}: {err}"))
            })?;
            let inner = &text[start_expr..end_brace];
            compile_jq_expr(inner.trim(), vars, site, ctx)?;
            idx = end_brace + 1;
            continue;
        }
        let ch = match text[idx..].chars().next() {
            Some(c) => c,
            None => break,
        };
        idx += ch.len_utf8();
    }
    Ok(())
}

fn verify_expr_field(
    raw: &str,
    vars: &[String],
    site: &str,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    let trimmed = raw.trim();
    if trimmed.starts_with("${") && !is_wrapped_expression(trimmed) {
        return Err(ctx.fail(
            site,
            format!("generated wrapped jq expression is unterminated or malformed at {site}"),
        ));
    }
    let inner = strip_expression_wrapper(trimmed);
    compile_jq_expr(inner, vars, site, ctx)
}

fn compile_jq_expr(
    expr: &str,
    vars: &[String],
    site: &str,
    ctx: &VerifyCtx<'_>,
) -> Result<(), ExportLowerFailure> {
    let defs = jaq_core::defs()
        .chain(jaq_std::defs())
        .chain(jaq_json::defs());
    let funs = jaq_core::funs::<data::JustLut<Val>>()
        .chain(jaq_std::funs::<data::JustLut<Val>>())
        .chain(jaq_json::funs::<data::JustLut<Val>>());
    let loader = Loader::new(defs);
    let arena = Arena::default();
    let modules = loader
        .load(
            &arena,
            File {
                code: expr,
                path: (),
            },
        )
        .map_err(|errs| {
            ctx.fail(
                site,
                format!("generated jq failed to parse at {site}: {errs:?}"),
            )
        })?;
    let name_refs: Vec<&str> = vars.iter().map(String::as_str).collect();
    Compiler::default()
        .with_funs(funs)
        .with_global_vars(name_refs)
        .compile(modules)
        .map_err(|errs| {
            ctx.fail(
                site,
                format!("generated jq failed to compile at {site}: {errs:?}"),
            )
        })?;
    Ok(())
}
