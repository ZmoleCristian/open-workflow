use crate::config::{DEFAULT_EVALUATE_LANGUAGE, Field, FieldSlot, inspect_slot};
use crate::helpers::export_expr::{
    ExprRewriteError, rewrite_jq_expr_to_context, rewrite_value_template_to_context,
};
use crate::helpers::export_lower::lower_procedure_to_workflow;
use crate::helpers::export_verify::ExportLowerFailure;
use crate::helpers::loader::ProcedureLoader;
use crate::helpers::model::{MatchDiscriminant, Procedure, ProcedureStep, StepKind};
use crate::helpers::types::{ExportCallSite, HostDependency, PortableExportOutcome};
use crate::model::{
    EvaluateConfig, EvaluateMode, FlowDirective, InputSpec, NamedTask, OutputSpec, SchemaSource,
    SchemaSpec, SetPayload, SetTask, Task, TaskBase, TaskKind, UseComponents, Workflow,
    WorkflowRef,
};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub fn export_procedure_portable(
    procedure: &Procedure,
    loader: &ProcedureLoader,
) -> PortableExportOutcome {
    let mut state = PortabilityScan {
        loader,
        visited: BTreeSet::new(),
        portable_children: Vec::new(),
        diagnostics: Vec::new(),
        loop_depth: 0,
    };
    state.visited.insert(procedure.workflow_ref());
    scan_steps(procedure, &procedure.steps, "/steps", &mut state);
    if !state.diagnostics.is_empty() {
        return PortableExportOutcome::NonPortable {
            diagnostics: state.diagnostics,
            diagnostic_outline: build_diagnostic_outline(procedure),
        };
    }

    match lower_procedure_to_workflow(procedure) {
        Ok((workflow, yaml)) => PortableExportOutcome::Executable {
            workflow,
            yaml,
            child_workflows: state.portable_children,
        },
        Err(err) => {
            tracing::warn!(error = %err, "portable export lowering failed");
            PortableExportOutcome::NonPortable {
                diagnostics: vec![lower_failure_to_dependency(procedure, err, Field::Absent)],
                diagnostic_outline: build_diagnostic_outline(procedure),
            }
        }
    }
}

fn lower_failure_to_dependency(
    fallback_owner: &Procedure,
    failure: ExportLowerFailure,
    call_site: Field<ExportCallSite>,
) -> HostDependency {
    let (procedure, source_file, step_path, label) = match failure.origin {
        Field::Present(orig) => (
            Some(orig.procedure),
            orig.source_file,
            orig.step_path,
            orig.label,
        ),
        Field::Absent => (
            Some(fallback_owner.workflow_ref()),
            fallback_owner.source_path.clone(),
            "/".to_owned(),
            None,
        ),
    };
    HostDependency {
        procedure,
        source_file,
        step_path,
        label,
        generated_path: failure.generated_path.into_slot().inner,
        call_site: call_site.into_slot().inner,
        capability: failure.capability,
        reason: failure.reason,
    }
}

struct PortabilityScan<'a> {
    loader: &'a ProcedureLoader,
    visited: BTreeSet<WorkflowRef>,
    portable_children: Vec<Workflow>,
    diagnostics: Vec<HostDependency>,
    loop_depth: usize,
}

fn scan_steps(
    owner: &Procedure,
    steps: &[ProcedureStep],
    prefix: &str,
    scan: &mut PortabilityScan<'_>,
) {
    for (idx, step) in steps.iter().enumerate() {
        let path = format!("{prefix}/{idx}");
        scan_one_step(owner, step, &path, scan);
    }
}

fn scan_one_step(
    owner: &Procedure,
    step: &ProcedureStep,
    path: &str,
    scan: &mut PortabilityScan<'_>,
) {
    check_reserved_opt(&step.bind_as, owner, path, &step.label, scan);
    for post in step.postcondition.iter() {
        check_jq_expr(post, owner, path, &step.label, scan);
    }
    match &step.kind {
        StepKind::CallNative { task, .. } => {
            push_dep(
                &mut scan.diagnostics,
                owner,
                path,
                &step.label,
                task,
                "invokes host-registered native task",
            );
        }
        StepKind::WaitAny { alternatives, .. } => {
            for alt in alternatives {
                let reason = format!(
                    "wait_any alternative '{}' depends on host observer",
                    alt.name
                );
                push_dep(
                    &mut scan.diagnostics,
                    owner,
                    path,
                    &step.label,
                    &alt.observer,
                    &reason,
                );
            }
        }
        StepKind::Handoff { .. } => {
            push_dep(
                &mut scan.diagnostics,
                owner,
                path,
                &step.label,
                "host.handoff",
                "handoff suspends execution for host continuation",
            );
        }
        StepKind::Retry { body, .. } => {
            push_dep(
                &mut scan.diagnostics,
                owner,
                path,
                &step.label,
                "helper.retry",
                "helper retry uses helper error categories and dispatch-certainty guards",
            );
            scan_steps(owner, body, &format!("{path}/retry"), scan);
        }
        StepKind::Set { value } | StepKind::Return { value } => {
            check_value_tpl(value, owner, path, &step.label, scan);
        }
        StepKind::Break {} | StepKind::Continue {} => {
            if scan.loop_depth == 0 {
                push_dep(
                    &mut scan.diagnostics,
                    owner,
                    path,
                    &step.label,
                    "helper.control_flow",
                    "break/continue outside an enclosing loop is not portable",
                );
            }
        }
        StepKind::Match { .. }
        | StepKind::While { .. }
        | StepKind::ForEach { .. }
        | StepKind::CallChild { .. } => scan_compound_step(owner, step, path, scan),
    }
}

fn scan_compound_step(
    owner: &Procedure,
    step: &ProcedureStep,
    path: &str,
    scan: &mut PortabilityScan<'_>,
) {
    match &step.kind {
        StepKind::Match { .. } => scan_match_step(owner, step, path, scan),
        StepKind::While { .. } => scan_while_step(owner, step, path, scan),
        StepKind::ForEach { .. } => scan_foreach_step(owner, step, path, scan),
        StepKind::CallChild {
            namespace,
            name,
            version,
            input,
        } => {
            if !input.is_null() {
                check_value_tpl(input, owner, path, &step.label, scan);
            }
            scan_child_portability(owner, path, &step.label, namespace, name, version, scan);
        }
        StepKind::CallNative { .. }
        | StepKind::WaitAny { .. }
        | StepKind::Handoff { .. }
        | StepKind::Retry { .. }
        | StepKind::Set { .. }
        | StepKind::Return { .. }
        | StepKind::Break {}
        | StepKind::Continue {} => {}
    }
}

fn scan_match_step(
    owner: &Procedure,
    step: &ProcedureStep,
    path: &str,
    scan: &mut PortabilityScan<'_>,
) {
    let StepKind::Match {
        discriminant,
        matched_as,
        branches,
        default,
    } = &step.kind
    else {
        return;
    };
    check_reserved_opt(matched_as, owner, path, &step.label, scan);
    match discriminant {
        MatchDiscriminant::NativeTask { task, .. } => {
            push_dep(
                &mut scan.diagnostics,
                owner,
                &format!("{path}/discriminant"),
                &step.label,
                task,
                "match discriminant calls host native task",
            );
        }
        MatchDiscriminant::Expression { expr, .. } => {
            check_jq_expr(expr, owner, path, &step.label, scan);
        }
    }
    for (i, b) in branches.iter().enumerate() {
        scan_steps(owner, &b.steps, &format!("{path}/branch/{i}"), scan);
    }
    for d in default.iter() {
        scan_steps(owner, d, &format!("{path}/default"), scan);
    }
}

fn scan_while_step(
    owner: &Procedure,
    step: &ProcedureStep,
    path: &str,
    scan: &mut PortabilityScan<'_>,
) {
    let StepKind::While {
        condition,
        deadline_ms,
        collect,
        collect_as,
        body,
        ..
    } = &step.kind
    else {
        return;
    };
    check_reserved_opt(collect_as, owner, path, &step.label, scan);
    check_jq_expr(condition, owner, path, &step.label, scan);
    for c in collect.iter() {
        check_jq_expr(c, owner, path, &step.label, scan);
    }
    if deadline_ms.iter().count() > 0 {
        push_dep(
            &mut scan.diagnostics,
            owner,
            path,
            &step.label,
            "helper.while.deadline_ms",
            "while deadline_ms requires host/clock loop timeout semantics",
        );
    }
    scan.loop_depth += 1;
    scan_steps(owner, body, &format!("{path}/body"), scan);
    scan.loop_depth -= 1;
}

fn scan_foreach_step(
    owner: &Procedure,
    step: &ProcedureStep,
    path: &str,
    scan: &mut PortabilityScan<'_>,
) {
    let StepKind::ForEach {
        in_expr,
        item_as,
        index_as,
        collect,
        collect_as,
        body,
    } = &step.kind
    else {
        return;
    };
    check_reserved_name(item_as, owner, path, &step.label, scan);
    check_reserved_opt(index_as, owner, path, &step.label, scan);
    check_reserved_opt(collect_as, owner, path, &step.label, scan);
    check_jq_expr(in_expr, owner, path, &step.label, scan);
    for c in collect.iter() {
        check_jq_expr(c, owner, path, &step.label, scan);
    }
    scan.loop_depth += 1;
    scan_steps(owner, body, &format!("{path}/body"), scan);
    scan.loop_depth -= 1;
}

fn check_reserved_opt(
    opt: &Option<String>,
    owner: &Procedure,
    path: &str,
    label: &Option<String>,
    scan: &mut PortabilityScan<'_>,
) {
    for name in opt.iter() {
        check_reserved_name(name, owner, path, label, scan);
    }
}

fn check_reserved_name(
    name: &str,
    owner: &Procedure,
    path: &str,
    label: &Option<String>,
    scan: &mut PortabilityScan<'_>,
) {
    if name.starts_with("__ow_") {
        push_dep(
            &mut scan.diagnostics,
            owner,
            path,
            label,
            "helper.expr.reserved_name",
            &format!("binding '{name}' uses reserved internal prefix '__ow_'"),
        );
    }
}

fn check_jq_expr(
    expr: &str,
    owner: &Procedure,
    path: &str,
    label: &Option<String>,
    scan: &mut PortabilityScan<'_>,
) {
    match rewrite_jq_expr_to_context(expr) {
        Ok(rewritten) => {
            tracing::trace!(
                len = rewritten.len(),
                step_path = path,
                "portable jq expr verified"
            );
        }
        Err(err) => {
            tracing::warn!(error = %err, step_path = path, "expression not portable during export scan");
            record_rewrite_err(err, owner, path, label, scan);
        }
    }
}

fn check_value_tpl(
    val: &Value,
    owner: &Procedure,
    path: &str,
    label: &Option<String>,
    scan: &mut PortabilityScan<'_>,
) {
    match rewrite_value_template_to_context(val) {
        Ok(rewritten) => {
            tracing::trace!(
                is_obj = rewritten.is_object(),
                step_path = path,
                "portable value template verified"
            );
        }
        Err(err) => {
            tracing::warn!(error = %err, step_path = path, "value template not portable during export scan");
            record_rewrite_err(err, owner, path, label, scan);
        }
    }
}

fn record_rewrite_err(
    err: ExprRewriteError,
    owner: &Procedure,
    path: &str,
    label: &Option<String>,
    scan: &mut PortabilityScan<'_>,
) {
    push_dep(
        &mut scan.diagnostics,
        owner,
        path,
        label,
        &err.capability,
        &err.reason,
    );
}

fn scan_child_portability(
    caller: &Procedure,
    path: &str,
    label: &Option<String>,
    namespace: &str,
    name: &str,
    version: &str,
    scan: &mut PortabilityScan<'_>,
) {
    let cap = format!("child:{namespace}/{name}/{version}");
    let child = match scan.loader.resolve(namespace, name, version) {
        Ok(c) => c,
        Err(err) => {
            tracing::warn!(error = %err, "portable export could not resolve child procedure");
            push_dep(
                &mut scan.diagnostics,
                caller,
                path,
                label,
                &cap,
                &format!("child procedure unavailable during portable export: {err}"),
            );
            return;
        }
    };
    let cref = child.workflow_ref();
    if scan.visited.contains(&cref) {
        return;
    }
    scan.visited.insert(cref);
    let call_site = ExportCallSite {
        procedure: caller.workflow_ref(),
        source_file: caller.source_path.clone(),
        step_path: path.to_owned(),
        label: label.clone(),
    };
    let before_count = scan.diagnostics.len();
    let prev_depth = scan.loop_depth;
    scan.loop_depth = 0;
    scan_steps(&child, &child.steps, "/steps", scan);
    scan.loop_depth = prev_depth;
    if scan.diagnostics.len() > before_count {
        for diag in scan.diagnostics.iter_mut().skip(before_count) {
            if diag.call_site.iter().count() == 0 {
                diag.call_site = Some(call_site.clone());
            }
        }
        return;
    }
    match lower_procedure_to_workflow(&child) {
        Ok((wf, _yaml)) => scan.portable_children.push(wf),
        Err(err) => {
            tracing::warn!(error = %err, "child portable lowering failed");
            scan.diagnostics.push(lower_failure_to_dependency(
                &child,
                err,
                Field::Present(call_site),
            ));
        }
    }
}

fn push_dep(
    out: &mut Vec<HostDependency>,
    owner: &Procedure,
    step_path: &str,
    label: &Option<String>,
    capability: &str,
    reason: &str,
) {
    out.push(HostDependency {
        procedure: Some(owner.workflow_ref()),
        source_file: owner.source_path.clone(),
        step_path: step_path.to_owned(),
        label: label.clone(),
        generated_path: None,
        call_site: None,
        capability: capability.to_owned(),
        reason: reason.to_owned(),
    });
}

fn build_diagnostic_outline(procedure: &Procedure) -> Workflow {
    let mut tasks = Vec::new();
    for (idx, step) in procedure.steps.iter().enumerate() {
        let path = format!("/steps/{idx}");
        let task_name = FieldSlot {
            inner: step.label.clone(),
        }
        .resolve_or_else(|| format!("step_{idx}"));
        let mut meta = Map::new();
        meta.insert("diagnosticOutline".to_owned(), Value::Bool(true));
        meta.insert("stepPath".to_owned(), Value::String(path));
        for lbl in step.label.iter() {
            meta.insert("label".to_owned(), Value::String(lbl.clone()));
        }
        tasks.push(NamedTask {
            name: task_name,
            task: Task {
                base: TaskBase {
                    condition: None,
                    input: None,
                    output: None,
                    export: None,
                    timeout: None,
                    then: FlowDirective::Continue,
                    metadata: meta.clone(),
                },
                kind: TaskKind::Set(SetTask {
                    payload: SetPayload::Expression(".".to_owned()),
                }),
                raw_definition: Value::Object(meta),
            },
        });
    }
    let input_slot = FieldSlot {
        inner: procedure.input_schema.clone(),
    };
    let input = match inspect_slot(&input_slot) {
        Field::Present(doc) => Some(InputSpec {
            schema: Some(SchemaSpec {
                format: "json".to_owned(),
                source: SchemaSource::Inline(doc.clone()),
            }),
            from: None,
        }),
        Field::Absent => None,
    };
    let output_slot = FieldSlot {
        inner: procedure.output_schema.clone(),
    };
    let output = match inspect_slot(&output_slot) {
        Field::Present(doc) => Some(OutputSpec {
            schema: Some(SchemaSpec {
                format: "json".to_owned(),
                source: SchemaSource::Inline(doc.clone()),
            }),
            r#as: None,
        }),
        Field::Absent => None,
    };
    Workflow {
        document: procedure.document.clone(),
        input,
        r#use: UseComponents::empty(),
        do_tasks: tasks,
        timeout: None,
        output,
        schedule: None,
        evaluate: EvaluateConfig {
            language: DEFAULT_EVALUATE_LANGUAGE.to_owned(),
            mode: EvaluateMode::Strict,
        },
        raw_definition: Value::Object(Map::new()),
    }
}
