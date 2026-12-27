use crate::config::{Field, FieldSlot, first_vec};
use crate::helpers::export_expr::{
    ExprRewriteError, attach_bind_as, attach_loop_guard, build_export_only_task,
    build_raise_validation_body, build_raise_validation_task, build_tag_extract_jq,
    build_value_eval_task, json_str, named_task_obj, rewrite_jq_expr_to_context,
    rewrite_value_template_to_context, wrap_jq_cardinality,
};
use crate::helpers::export_loops::{lower_foreach_step, lower_while_step};
use crate::helpers::export_verify::{
    ExportLowerFailure, SourceStepOrigin, verify_exported_workflow_jq,
};
use crate::helpers::model::{MatchBranch, MatchDiscriminant, Procedure, ProcedureStep, StepKind};
use crate::model::{Workflow, WorkflowRef, parse_workflow_yaml};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub struct LowerCtx {
    counter: usize,
    procedure: WorkflowRef,
    source_file: Option<PathBuf>,
    origins: BTreeMap<String, SourceStepOrigin>,
}

impl LowerCtx {
    fn new(procedure: &Procedure) -> Self {
        Self {
            counter: 0,
            procedure: procedure.workflow_ref(),
            source_file: procedure.source_path.clone(),
            origins: BTreeMap::new(),
        }
    }

    pub fn next_id(&mut self) -> usize {
        let id = self.counter;
        match self.counter.checked_add(1) {
            Some(next) => {
                self.counter = next;
            }
            None => panic!("portable export id overflow"),
        }
        id
    }

    pub fn origin_for(&self, step: &ProcedureStep, step_path: &str) -> SourceStepOrigin {
        SourceStepOrigin {
            procedure: self.procedure.clone(),
            source_file: self.source_file.clone(),
            step_path: step_path.to_owned(),
            label: step.label.clone(),
        }
    }

    pub fn record_origin(&mut self, task_name: &str, origin: &SourceStepOrigin) {
        self.origins.insert(task_name.to_owned(), origin.clone());
    }

    pub fn task_name(
        &mut self,
        step: &ProcedureStep,
        step_path: &str,
        fallback_prefix: &str,
    ) -> String {
        let id = self.next_id();
        let name = match first_vec(step.label.as_slice()) {
            Field::Present(lbl) => format!("{lbl}_{id}"),
            Field::Absent => format!("{fallback_prefix}_{id}"),
        };
        let origin = self.origin_for(step, step_path);
        self.record_origin(&name, &origin);
        name
    }
}

pub fn lower_procedure_to_workflow(
    procedure: &Procedure,
) -> Result<(Workflow, String), ExportLowerFailure> {
    let mut ctx = LowerCtx::new(procedure);
    let mut tasks = Vec::new();
    tasks.push(named_task_obj("__ow_init_locals", build_init_locals_task()));
    lower_steps(
        &procedure.steps,
        "/steps",
        Field::Absent,
        &mut ctx,
        &mut tasks,
    )?;

    let mut root = Map::new();
    root.insert("document".to_owned(), build_document_json(procedure));
    for in_schema in procedure.input_schema.iter() {
        root.insert("input".to_owned(), build_schema_wrapper(in_schema));
    }
    for out_schema in procedure.output_schema.iter() {
        root.insert("output".to_owned(), build_schema_wrapper(out_schema));
    }
    root.insert("do".to_owned(), Value::Array(tasks));

    let yaml = serde_yaml_ng::to_string(&Value::Object(root))
        .map_err(|err| root_export_err(procedure, format!("YAML serialization failed: {err}")))?;
    let wf = parse_workflow_yaml(&yaml)
        .map_err(|err| root_export_err(procedure, format!("generated YAML parse failed: {err}")))?;
    verify_exported_workflow_jq(&wf, &ctx.origins)?;
    Ok((wf, yaml))
}

fn build_document_json(procedure: &Procedure) -> Value {
    let mut doc = Map::new();
    doc.insert(
        "dsl".to_owned(),
        Value::String(procedure.document.dsl.clone()),
    );
    doc.insert(
        "namespace".to_owned(),
        Value::String(procedure.document.namespace.clone()),
    );
    doc.insert(
        "name".to_owned(),
        Value::String(procedure.document.name.clone()),
    );
    doc.insert(
        "version".to_owned(),
        Value::String(procedure.document.version.clone()),
    );
    for title in procedure.document.title.iter() {
        doc.insert("title".to_owned(), Value::String(title.clone()));
    }
    for summary in procedure.document.summary.iter() {
        doc.insert("summary".to_owned(), Value::String(summary.clone()));
    }
    Value::Object(doc)
}

fn build_schema_wrapper(schema_doc: &Value) -> Value {
    let mut schema = Map::new();
    schema.insert("format".to_owned(), Value::String("json".to_owned()));
    schema.insert("document".to_owned(), schema_doc.clone());
    let mut wrap = Map::new();
    wrap.insert("schema".to_owned(), Value::Object(schema));
    Value::Object(wrap)
}

fn build_init_locals_task() -> Map<String, Value> {
    let mut export = Map::new();
    export.insert(
        "as".to_owned(),
        Value::String("${ { input: . } }".to_owned()),
    );
    let mut task = Map::new();
    task.insert("set".to_owned(), Value::String("${ . }".to_owned()));
    task.insert("export".to_owned(), Value::Object(export));
    task
}

pub fn lower_steps(
    steps: &[ProcedureStep],
    prefix: &str,
    loop_id: Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    for (idx, step) in steps.iter().enumerate() {
        let step_path = format!("{prefix}/{idx}");
        lower_one_step(step, &step_path, loop_id.clone(), ctx, out)?;
    }
    Ok(())
}

fn lower_one_step(
    step: &ProcedureStep,
    step_path: &str,
    loop_id: Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    match &step.kind {
        StepKind::Set { value } => lower_set_step(step, step_path, value, &loop_id, ctx, out),
        StepKind::Return { value } => lower_return_step(step, step_path, value, &loop_id, ctx, out),
        StepKind::Break {} => lower_loop_jump(step, step_path, &loop_id, true, ctx, out),
        StepKind::Continue {} => lower_loop_jump(step, step_path, &loop_id, false, ctx, out),
        StepKind::CallChild {
            namespace: ns,
            name,
            version: ver,
            input,
        } => lower_child_step(step, step_path, ns, name, ver, input, &loop_id, ctx, out),
        StepKind::Match { .. } => lower_match_step(step, step_path, &loop_id, ctx, out),
        StepKind::ForEach { .. } => lower_foreach_step(step, step_path, &loop_id, ctx, out),
        StepKind::While { .. } => lower_while_step(step, step_path, &loop_id, ctx, out),
        StepKind::CallNative { .. }
        | StepKind::WaitAny { .. }
        | StepKind::Handoff { .. }
        | StepKind::Retry { .. } => Err(step_export_err(
            ctx,
            step,
            step_path,
            "host-dependent step is not portable",
        )),
    }
}

fn lower_set_step(
    step: &ProcedureStep,
    step_path: &str,
    value: &Value,
    loop_id: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let name = ctx.task_name(step, step_path, "set");
    let mut body =
        build_value_eval_task(value).map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
    attach_loop_guard(&mut body, loop_id);
    attach_bind_as(&mut body, step.bind_as.as_slice());
    out.push(named_task_obj(&name, body));
    emit_postcondition_if_any(step, step_path, loop_id, ctx, out)
}

fn lower_return_step(
    step: &ProcedureStep,
    step_path: &str,
    value: &Value,
    loop_id: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let name = ctx.task_name(step, step_path, "return");
    let mut body =
        build_value_eval_task(value).map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
    attach_loop_guard(&mut body, loop_id);
    body.insert("then".to_owned(), Value::String("end".to_owned()));
    out.push(named_task_obj(&name, body));
    Ok(())
}

fn lower_loop_jump(
    step: &ProcedureStep,
    step_path: &str,
    loop_id: &Field<usize>,
    is_break: bool,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let Field::Present(lid) = loop_id else {
        return Err(step_export_err(
            ctx,
            step,
            step_path,
            "break/continue outside loop cannot be lowered",
        ));
    };
    let name = ctx.task_name(step, step_path, if is_break { "break" } else { "continue" });
    let expr = if is_break {
        format!("${{ $context + {{ __ow_brk_{lid}: true, __ow_skp_{lid}: true }} }}")
    } else {
        format!("${{ $context + {{ __ow_skp_{lid}: true }} }}")
    };
    let mut body = build_export_only_task(&expr);
    attach_loop_guard(&mut body, &Field::Present(*lid));
    body.insert("then".to_owned(), Value::String("exit".to_owned()));
    out.push(named_task_obj(&name, body));
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn lower_child_step(
    step: &ProcedureStep,
    step_path: &str,
    namespace: &str,
    name: &str,
    version: &str,
    input: &Value,
    loop_id: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let tname = ctx.task_name(step, step_path, "child");
    let mut wf_obj = Map::new();
    wf_obj.insert("namespace".to_owned(), Value::String(namespace.to_owned()));
    wf_obj.insert("name".to_owned(), Value::String(name.to_owned()));
    wf_obj.insert("version".to_owned(), Value::String(version.to_owned()));
    if !input.is_null() {
        let rewritten = rewrite_value_template_to_context(input)
            .map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
        wf_obj.insert("input".to_owned(), rewritten);
    }
    let mut run = Map::new();
    run.insert("workflow".to_owned(), Value::Object(wf_obj));
    let mut body = Map::new();
    body.insert("run".to_owned(), Value::Object(run));
    attach_loop_guard(&mut body, loop_id);
    attach_bind_as(&mut body, step.bind_as.as_slice());
    out.push(named_task_obj(&tname, body));
    emit_postcondition_if_any(step, step_path, loop_id, ctx, out)
}

fn lower_match_step(
    step: &ProcedureStep,
    step_path: &str,
    loop_id: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let StepKind::Match {
        discriminant: MatchDiscriminant::Expression { expr, tag_field },
        matched_as,
        branches,
        default,
    } = &step.kind
    else {
        return Err(step_export_err(
            ctx,
            step,
            step_path,
            "native match discriminant is not portable",
        ));
    };
    let mid = ctx.next_id();
    let bind_name = FieldSlot {
        inner: matched_as.clone(),
    }
    .resolve_or_else(|| "matched".to_owned());
    let bind_json = json_str(&bind_name);
    let rewritten_disc = rewrite_jq_expr_to_context(expr)
        .map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
    let disc_card = wrap_jq_cardinality(&rewritten_disc);
    let tag_expr = build_tag_extract_jq(tag_field.as_slice());
    let eval_export = format!(
        "${{ ($context) as $__ow_c | ({disc_card}) as $__ow_m | ({tag_expr}) as $__ow_t | $__ow_c + {{ \"__ow_mprev_{mid}\": {{ present: ($__ow_c | has({bind_json})), value: $__ow_c[{bind_json}] }}, {bind_json}: $__ow_m, \"__ow_tag_{mid}\": $__ow_t }} }}"
    );
    let restore_expr = format!(
        "${{ ($context[\"__ow_mprev_{mid}\"]) as $__ow_p | ($context | del(.[\"__ow_mprev_{mid}\"], .[\"__ow_tag_{mid}\"])) | if $__ow_p.present then . + {{ {bind_json}: $__ow_p.value }} else del(.[{bind_json}]) end }}"
    );
    let dispatch_tasks = build_match_dispatch_tasks(
        mid,
        step,
        step_path,
        &eval_export,
        branches,
        default,
        loop_id,
        ctx,
    )?;
    let mut dispatch_do = Map::new();
    dispatch_do.insert("do".to_owned(), Value::Array(dispatch_tasks));
    let mut wrapper_tasks = vec![
        named_task_obj(&format!("__ow_mdisp_{mid}"), dispatch_do),
        named_task_obj(
            &format!("__ow_mrest_{mid}"),
            build_export_only_task(&restore_expr),
        ),
    ];
    if let Field::Present(bind_as_name) = first_vec(step.bind_as.as_slice()) {
        let bj = json_str(bind_as_name);
        let mut bind_task = build_export_only_task(&format!("${{ $context + {{ {bj}: . }} }}"));
        attach_loop_guard(&mut bind_task, loop_id);
        wrapper_tasks.push(named_task_obj(&format!("__ow_mbind_{mid}"), bind_task));
    }
    let mut outer = Map::new();
    outer.insert("do".to_owned(), Value::Array(wrapper_tasks));
    attach_loop_guard(&mut outer, loop_id);
    let mname = ctx.task_name(step, step_path, "match");
    out.push(named_task_obj(&mname, outer));
    emit_postcondition_if_any(step, step_path, loop_id, ctx, out)
}

#[allow(clippy::too_many_arguments)]
fn build_match_dispatch_tasks(
    mid: usize,
    step: &ProcedureStep,
    step_path: &str,
    eval_export: &str,
    branches: &[MatchBranch],
    default: &Option<Vec<ProcedureStep>>,
    loop_id: &Field<usize>,
    ctx: &mut LowerCtx,
) -> Result<Vec<Value>, ExportLowerFailure> {
    let origin = ctx.origin_for(step, step_path);
    let eval_name = format!("__ow_eval_{mid}");
    ctx.record_origin(&eval_name, &origin);
    let mut dispatch_tasks = vec![
        named_task_obj(&eval_name, build_export_only_task(eval_export)),
        build_match_switch_task(mid, branches, default.iter().count() > 0),
        build_raise_validation_task(
            &format!("__ow_invalid_tag_{mid}"),
            &format!("${{ $context.__ow_tag_{mid}.error }}"),
        ),
    ];
    for (idx, br) in branches.iter().enumerate() {
        let mut br_tasks = Vec::new();
        let br_prefix = format!("{step_path}/branch/{idx}");
        lower_steps(&br.steps, &br_prefix, loop_id.clone(), ctx, &mut br_tasks)?;
        dispatch_tasks.push(build_match_branch_task(
            &format!("__ow_br_{mid}_{idx}"),
            br_tasks,
        ));
    }
    append_match_default(mid, step_path, default, loop_id, ctx, &mut dispatch_tasks)?;
    Ok(dispatch_tasks)
}

fn build_match_switch_task(mid: usize, branches: &[MatchBranch], has_default: bool) -> Value {
    let mut cases = Vec::new();
    let mut invalid_case = Map::new();
    invalid_case.insert(
        "when".to_owned(),
        Value::String(format!("${{ $context.__ow_tag_{mid}.ok != true }}")),
    );
    invalid_case.insert(
        "then".to_owned(),
        Value::String(format!("__ow_invalid_tag_{mid}")),
    );
    cases.push(named_task_obj("c_invalid", invalid_case));

    for (idx, br) in branches.iter().enumerate() {
        let mut c_body = Map::new();
        let variant_json = json_str(&br.when_variant);
        c_body.insert(
            "when".to_owned(),
            Value::String(format!(
                "${{ $context.__ow_tag_{mid}.ok == true and $context.__ow_tag_{mid}.tag == {variant_json} }}"
            )),
        );
        c_body.insert(
            "then".to_owned(),
            Value::String(format!("__ow_br_{mid}_{idx}")),
        );
        cases.push(named_task_obj(&format!("c_{idx}"), c_body));
    }
    let fallback_target = if has_default {
        format!("__ow_def_{mid}")
    } else {
        format!("__ow_unmatched_{mid}")
    };
    let mut def_case = Map::new();
    def_case.insert("then".to_owned(), Value::String(fallback_target));
    cases.push(named_task_obj("c_default", def_case));

    let mut sw = Map::new();
    sw.insert("switch".to_owned(), Value::Array(cases));
    named_task_obj(&format!("__ow_sw_{mid}"), sw)
}

fn append_match_default(
    mid: usize,
    step_path: &str,
    default: &Option<Vec<ProcedureStep>>,
    loop_id: &Field<usize>,
    ctx: &mut LowerCtx,
    inner_tasks: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    if let Field::Present(def_steps) = first_vec(default.as_slice()) {
        let mut def_tasks = Vec::new();
        let def_prefix = format!("{step_path}/default");
        lower_steps(def_steps, &def_prefix, loop_id.clone(), ctx, &mut def_tasks)?;
        inner_tasks.push(build_match_branch_task(
            &format!("__ow_def_{mid}"),
            def_tasks,
        ));
    } else {
        inner_tasks.push(build_raise_validation_task(
            &format!("__ow_unmatched_{mid}"),
            &format!(
                "${{ \"unmatched variant '\" + $context.__ow_tag_{mid}.tag + \"' and no default branch\" }}"
            ),
        ));
    }
    Ok(())
}

pub fn emit_postcondition_if_any(
    step: &ProcedureStep,
    step_path: &str,
    loop_id: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let Field::Present(post_expr) = first_vec(step.postcondition.as_slice()) else {
        return Ok(());
    };
    let pid = ctx.next_id();
    let origin = ctx.origin_for(step, step_path);
    let rewritten = rewrite_jq_expr_to_context(post_expr)
        .map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
    let post_card = wrap_jq_cardinality(&rewritten);
    let cond = match loop_id {
        Field::Present(lid) => format!(
            "${{ ($context.__ow_skp_{lid} != true) and ($context.__ow_brk_{lid} != true) and (({post_card}) | not) }}"
        ),
        Field::Absent => format!("${{ ({post_card}) | not }}"),
    };
    let detail_literal = format!(
        "${{ {} }}",
        json_str(&format!("postcondition '{post_expr}' failed"))
    );
    let mut raise_task = build_raise_validation_body(&detail_literal);
    raise_task.insert("if".to_owned(), Value::String(cond));
    let post_name = format!("__ow_post_{pid}");
    ctx.record_origin(&post_name, &origin);
    out.push(named_task_obj(&post_name, raise_task));
    Ok(())
}

fn build_match_branch_task(name: &str, mut tasks: Vec<Value>) -> Value {
    if tasks.is_empty() {
        let mut noop = Map::new();
        noop.insert("set".to_owned(), Value::String("${ . }".to_owned()));
        tasks.push(named_task_obj("__ow_noop", noop));
    }
    let mut body = Map::new();
    body.insert("do".to_owned(), Value::Array(tasks));
    body.insert("then".to_owned(), Value::String("exit".to_owned()));
    named_task_obj(name, body)
}

pub fn map_rewrite_err(
    ctx: &LowerCtx,
    step: &ProcedureStep,
    step_path: &str,
    err: ExprRewriteError,
) -> ExportLowerFailure {
    ExportLowerFailure {
        origin: Field::Present(Box::new(ctx.origin_for(step, step_path))),
        generated_path: Field::Absent,
        capability: err.capability,
        reason: err.reason,
    }
}

pub fn step_export_err(
    ctx: &LowerCtx,
    step: &ProcedureStep,
    step_path: &str,
    msg: &str,
) -> ExportLowerFailure {
    ExportLowerFailure {
        origin: Field::Present(Box::new(ctx.origin_for(step, step_path))),
        generated_path: Field::Absent,
        capability: "helper.export".to_owned(),
        reason: msg.to_owned(),
    }
}

fn root_export_err(procedure: &Procedure, msg: String) -> ExportLowerFailure {
    ExportLowerFailure {
        origin: Field::Present(Box::new(SourceStepOrigin {
            procedure: procedure.workflow_ref(),
            source_file: procedure.source_path.clone(),
            step_path: "/".to_owned(),
            label: None,
        })),
        generated_path: Field::Absent,
        capability: "helper.export".to_owned(),
        reason: msg,
    }
}
