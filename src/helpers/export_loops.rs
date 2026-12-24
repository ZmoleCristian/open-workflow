use crate::config::{Field, first_vec};
use crate::helpers::export_expr::{
    attach_loop_guard, build_export_only_task, build_raise_validation_body, json_str,
    named_task_obj, rewrite_jq_expr_to_context, wrap_jq_cardinality,
};
use crate::helpers::export_lower::{
    LowerCtx, emit_postcondition_if_any, lower_steps, map_rewrite_err, step_export_err,
};
use crate::helpers::export_verify::{ExportLowerFailure, SourceStepOrigin};
use crate::helpers::model::{ProcedureStep, StepKind};
use serde_json::{Map, Value};

struct LoopWrapperSpec<'a> {
    lid: usize,
    each_var: String,
    at_var: String,
    in_jq: String,
    validate_in_jq: Field<String>,
    while_jq: String,
    bind_iter_export: String,
    shadowed: Vec<String>,
    collect: &'a Option<String>,
    collect_as: &'a Option<String>,
    body: &'a [ProcedureStep],
}

pub fn lower_foreach_step(
    step: &ProcedureStep,
    step_path: &str,
    outer_loop: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let StepKind::ForEach {
        in_expr,
        item_as,
        index_as,
        collect,
        collect_as,
        body,
    } = &step.kind
    else {
        return Err(step_export_err(
            ctx,
            step,
            step_path,
            "expected for_each step",
        ));
    };
    let lid = ctx.next_id();
    let in_rewritten = rewrite_jq_expr_to_context(in_expr)
        .map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
    let in_card = wrap_jq_cardinality(&in_rewritten);
    let each_var = format!("__ow_it_{lid}");
    let at_var = format!("__ow_ix_{lid}");
    let item_json = json_str(item_as);
    let mut shadowed = vec![item_as.clone()];
    let bind_expr = match first_vec(index_as.as_slice()) {
        Field::Present(idx_name) => {
            if !shadowed.iter().any(|s| s == idx_name) {
                shadowed.push(idx_name.clone());
            }
            let idx_json = json_str(idx_name);
            format!(
                "${{ $context + {{ {item_json}: ${each_var}, {idx_json}: ${at_var}, __ow_skp_{lid}: false }} }}"
            )
        }
        Field::Absent => {
            format!("${{ $context + {{ {item_json}: ${each_var}, __ow_skp_{lid}: false }} }}")
        }
    };
    let while_cond = format!("${{ $context.__ow_brk_{lid} != true }}");
    emit_loop_wrapper(
        step,
        step_path,
        LoopWrapperSpec {
            lid,
            each_var,
            at_var,
            in_jq: format!("$context.__ow_in_{lid}.items"),
            validate_in_jq: Field::Present(in_card),
            while_jq: while_cond,
            bind_iter_export: bind_expr,
            shadowed,
            collect,
            collect_as,
            body,
        },
        outer_loop,
        ctx,
        out,
    )
}

pub fn lower_while_step(
    step: &ProcedureStep,
    step_path: &str,
    outer_loop: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let StepKind::While {
        condition,
        max_iterations,
        collect,
        collect_as,
        body,
        ..
    } = &step.kind
    else {
        return Err(step_export_err(ctx, step, step_path, "expected while step"));
    };
    let lid = ctx.next_id();
    let cond_rewritten = rewrite_jq_expr_to_context(condition)
        .map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
    let cond_card = wrap_jq_cardinality(&cond_rewritten);
    let each_var = format!("__ow_wi_{lid}");
    let at_var = format!("__ow_wx_{lid}");
    let in_jq = format!("[range(0; {max_iterations})]");
    let while_jq = format!("${{ ($context.__ow_brk_{lid} != true) and ({cond_card}) }}");
    let bind_expr = format!("${{ $context + {{ __ow_skp_{lid}: false }} }}");
    emit_loop_wrapper(
        step,
        step_path,
        LoopWrapperSpec {
            lid,
            each_var,
            at_var,
            in_jq,
            validate_in_jq: Field::Absent,
            while_jq,
            bind_iter_export: bind_expr,
            shadowed: Vec::new(),
            collect,
            collect_as,
            body,
        },
        outer_loop,
        ctx,
        out,
    )
}

fn emit_loop_wrapper(
    step: &ProcedureStep,
    step_path: &str,
    spec: LoopWrapperSpec<'_>,
    outer_loop: &Field<usize>,
    ctx: &mut LowerCtx,
    out: &mut Vec<Value>,
) -> Result<(), ExportLowerFailure> {
    let lid = spec.lid;
    let origin = ctx.origin_for(step, step_path);
    let init_expr = build_loop_init_expr(lid, &spec.shadowed, &spec.validate_in_jq);
    let for_task = build_for_loop_task(step, step_path, &spec, &origin, ctx)?;
    let finish_task = build_loop_finish_task(lid, &spec.shadowed, spec.collect, spec.collect_as);

    let init_name = format!("__ow_linit_{lid}");
    let for_name = format!("__ow_lfor_{lid}");
    ctx.record_origin(&init_name, &origin);
    ctx.record_origin(&for_name, &origin);
    let mut wrapper_tasks = vec![named_task_obj(
        &init_name,
        build_export_only_task(&init_expr),
    )];
    if let Field::Present(_) = spec.validate_in_jq {
        let mut bad_in =
            build_raise_validation_body(&format!("${{ $context.__ow_in_{lid}.error }}"));
        bad_in.insert(
            "if".to_owned(),
            Value::String(format!("${{ $context.__ow_in_{lid}.ok != true }}")),
        );
        wrapper_tasks.push(named_task_obj(&format!("__ow_lbad_{lid}"), bad_in));
    }
    wrapper_tasks.push(named_task_obj(&for_name, for_task));
    wrapper_tasks.push(named_task_obj(&format!("__ow_lfin_{lid}"), finish_task));
    if let Field::Present(bind_name) = first_vec(step.bind_as.as_slice()) {
        let bj = json_str(bind_name);
        let bexpr = format!("${{ $context + {{ {bj}: . }} }}");
        wrapper_tasks.push(named_task_obj(
            &format!("__ow_lout_{lid}"),
            build_export_only_task(&bexpr),
        ));
    }

    let mut outer = Map::new();
    outer.insert("do".to_owned(), Value::Array(wrapper_tasks));
    attach_loop_guard(&mut outer, outer_loop);
    let lname = ctx.task_name(step, step_path, "loop");
    out.push(named_task_obj(&lname, outer));
    emit_postcondition_if_any(step, step_path, outer_loop, ctx, out)
}

fn build_loop_init_expr(lid: usize, shadowed: &[String], validate_in: &Field<String>) -> String {
    let mut fields = vec![
        format!("\"__ow_keys_{lid}\": ($__ow_c | keys)"),
        format!("\"__ow_col_{lid}\": []"),
        format!("\"__ow_brk_{lid}\": false"),
        format!("\"__ow_skp_{lid}\": false"),
    ];
    if !shadowed.is_empty() {
        let mut shd_fields = Vec::with_capacity(shadowed.len());
        for name in shadowed {
            let nj = json_str(name);
            shd_fields.push(format!(
                "{nj}: {{ present: ($__ow_c | has({nj})), value: $__ow_c[{nj}] }}"
            ));
        }
        let shd_obj = shd_fields.join(", ");
        fields.push(format!("\"__ow_shd_{lid}\": {{ {shd_obj} }}"));
    }
    let prefix = match validate_in {
        Field::Present(in_card) => {
            fields.push(format!(
                "\"__ow_in_{lid}\": (if ($__ow_raw | type) == \"array\" then {{ ok: true, items: $__ow_raw }} elif $__ow_raw == null then {{ ok: true, items: [] }} else {{ ok: false, error: (\"for_each expected array, got \" + ($__ow_raw | tojson)) }} end)"
            ));
            format!("($context) as $__ow_c | ({in_card}) as $__ow_raw | ")
        }
        Field::Absent => "($context) as $__ow_c | ".to_owned(),
    };
    let body = fields.join(", ");
    format!("${{ {prefix}$__ow_c + {{ {body} }} }}")
}

fn build_for_loop_task(
    step: &ProcedureStep,
    step_path: &str,
    spec: &LoopWrapperSpec<'_>,
    origin: &SourceStepOrigin,
    ctx: &mut LowerCtx,
) -> Result<Map<String, Value>, ExportLowerFailure> {
    let lid = spec.lid;
    let mut body_tasks = Vec::new();
    let body_prefix = format!("{step_path}/body");
    lower_steps(
        spec.body,
        &body_prefix,
        Field::Present(lid),
        ctx,
        &mut body_tasks,
    )?;

    let mut iter_tasks = Vec::new();
    iter_tasks.push(named_task_obj(
        &format!("__ow_lbind_{lid}"),
        build_export_only_task(&spec.bind_iter_export),
    ));
    let mut body_do = Map::new();
    body_do.insert("do".to_owned(), Value::Array(body_tasks));
    iter_tasks.push(named_task_obj(&format!("__ow_lbody_{lid}"), body_do));

    if let Field::Present(col_expr) = first_vec(spec.collect.as_slice()) {
        let rewritten_col = rewrite_jq_expr_to_context(col_expr)
            .map_err(|err| map_rewrite_err(ctx, step, step_path, err))?;
        let col_card = wrap_jq_cardinality(&rewritten_col);
        let col_export = format!(
            "${{ $context + {{ \"__ow_col_{lid}\": ($context[\"__ow_col_{lid}\"] + [({col_card})]) }} }}"
        );
        let mut col_task = build_export_only_task(&col_export);
        col_task.insert(
            "if".to_owned(),
            Value::String(format!(
                "${{ ($context.__ow_skp_{lid} != true) and ($context.__ow_brk_{lid} != true) }}"
            )),
        );
        let col_name = format!("__ow_lcol_{lid}");
        ctx.record_origin(&col_name, origin);
        iter_tasks.push(named_task_obj(&col_name, col_task));
    }

    let mut for_cfg = Map::new();
    for_cfg.insert("each".to_owned(), Value::String(spec.each_var.clone()));
    for_cfg.insert(
        "in".to_owned(),
        Value::String(format!("${{ {} }}", spec.in_jq)),
    );
    for_cfg.insert("at".to_owned(), Value::String(spec.at_var.clone()));
    let mut for_task = Map::new();
    for_task.insert("for".to_owned(), Value::Object(for_cfg));
    for_task.insert("while".to_owned(), Value::String(spec.while_jq.clone()));
    for_task.insert("do".to_owned(), Value::Array(iter_tasks));
    Ok(for_task)
}

fn build_loop_finish_task(
    lid: usize,
    shadowed: &[String],
    collect: &Option<String>,
    collect_as: &Option<String>,
) -> Map<String, Value> {
    let mut expr = format!(
        "($context[\"__ow_keys_{lid}\"]) as $keep | ($context[\"__ow_col_{lid}\"]) as $col"
    );
    if !shadowed.is_empty() {
        expr.push_str(&format!(" | ($context[\"__ow_shd_{lid}\"]) as $shd"));
    }
    expr.push_str(" | ($context | with_entries(select(.key as $k | ($keep | index($k)) != null)))");
    for name in shadowed {
        let nj = json_str(name);
        expr.push_str(&format!(
            " | (if $shd[{nj}].present then . + {{ {nj}: $shd[{nj}].value }} else del(.[{nj}]) end)"
        ));
    }
    if let Field::Present(cas) = first_vec(collect_as.as_slice()) {
        let cas_json = json_str(cas);
        expr.push_str(&format!(" | . + {{ {cas_json}: $col }}"));
    }
    let restore_expr = format!("${{ {expr} }}");

    let mut finish_task = Map::new();
    if collect.iter().count() > 0 {
        finish_task.insert(
            "set".to_owned(),
            Value::String(format!("${{ $context[\"__ow_col_{lid}\"] }}")),
        );
    } else {
        finish_task.insert("set".to_owned(), Value::String("${ . }".to_owned()));
    }
    let mut finish_export = Map::new();
    finish_export.insert("as".to_owned(), Value::String(restore_expr));
    finish_task.insert("export".to_owned(), Value::Object(finish_export));
    finish_task
}
