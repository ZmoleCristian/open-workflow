use open_workflow::config::Field;
use open_workflow::helpers::{
    HelperRuntime, PortableExportOutcome, ProcedureLoader, parse_procedure_yaml,
};
use open_workflow::runtime::WorkflowEngine;
use std::path::PathBuf;

#[test]
fn top_level_unknown_jq_function_preserves_original_step_path_label_and_generated_path() {
    let source = PathBuf::from("procedures/compute.yaml");
    let proc_def = parse_procedure_yaml(
        r#"
document:
  dsl: '1.1.0'
  namespace: export-diag
  name: unknown-fn
  version: '1.0.0'
steps:
  - label: compute
    op: set
    value:
      total: '${ unknown_jq_fn(.x) }'
"#,
        Field::Present(source.clone()),
    )
    .expect("parse");

    let rt = HelperRuntime::new(WorkflowEngine::new());
    match rt.export_portable(&proc_def) {
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            assert_eq!(diagnostics.len(), 1);
            let diag = &diagnostics[0];
            assert_eq!(diag.procedure, Some(proc_def.workflow_ref()));
            assert_eq!(diag.source_file, Some(source));
            assert_eq!(diag.step_path, "/steps/0");
            assert_eq!(diag.label.as_deref(), Some("compute"));
            assert_eq!(diag.capability, "helper.export");
            assert!(diag.call_site.is_none());
            let generated = diag
                .generated_path
                .as_deref()
                .expect("generated_path present");
            assert!(
                generated.contains("compute_0") && generated.ends_with("/set/__v/total"),
                "unexpected generated_path: {generated}"
            );
        }
        PortableExportOutcome::Executable { .. } => {
            panic!("invalid jq function must remain rejected as NonPortable")
        }
    }
}

#[test]
fn nested_match_loop_and_postcondition_jq_compile_errors_report_exact_source_step() {
    let nested_match = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export-diag, name: nested-match, version: '1.0.0' }
steps:
  - label: decide
    op: match
    discriminant:
      source: expression
      expr: '.kind'
    branches:
      - when_variant: ok
        steps:
          - label: ok_step
            op: set
            value: { ok: true }
          - label: bad_nested
            op: set
            value: { calc: '${ nonexistent_filter(.v) }' }
"#,
        Field::Present(PathBuf::from("nested_match.yaml")),
    )
    .expect("parse");

    let rt = HelperRuntime::new(WorkflowEngine::new());
    match rt.export_portable(&nested_match) {
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            let diag = &diagnostics[0];
            assert_eq!(diag.step_path, "/steps/0/branch/0/1");
            assert_eq!(diag.label.as_deref(), Some("bad_nested"));
            assert_eq!(diag.source_file, Some(PathBuf::from("nested_match.yaml")));
            assert!(diag.generated_path.is_some());
        }
        PortableExportOutcome::Executable { .. } => panic!("expected NonPortable"),
    }

    let nested_loop_post = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export-diag, name: nested-loop, version: '1.0.0' }
steps:
  - label: outer_loop
    op: for_each
    in_expr: '.items'
    item_as: it
    body:
      - label: check_item
        op: set
        value: { x: '${ $it }' }
        postcondition: 'unknown_post_fn(.x)'
"#,
        Field::Present(PathBuf::from("nested_loop.yaml")),
    )
    .expect("parse");

    match rt.export_portable(&nested_loop_post) {
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            let diag = &diagnostics[0];
            assert_eq!(diag.step_path, "/steps/0/body/0");
            assert_eq!(diag.label.as_deref(), Some("check_item"));
            assert_eq!(diag.source_file, Some(PathBuf::from("nested_loop.yaml")));
            assert!(
                diag.generated_path
                    .as_deref()
                    .unwrap_or_default()
                    .contains("__ow_post_")
            );
        }
        PortableExportOutcome::Executable { .. } => panic!("expected NonPortable"),
    }
}

#[test]
fn child_jq_compile_error_separates_failing_child_definition_from_caller_call_site() {
    let child_path = PathBuf::from("procedures/child_bad.yaml");
    let parent_path = PathBuf::from("procedures/parent_caller.yaml");

    let child = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export-diag, name: child-bad, version: '1.0.0' }
steps:
  - label: child_ok
    op: set
    value: { ok: true }
  - label: child_compute
    op: set
    value: { broken: '${ missing_child_fn(.) }' }
"#,
        Field::Present(child_path.clone()),
    )
    .expect("parse child");

    let parent = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export-diag, name: parent-caller, version: '1.0.0' }
steps:
  - label: step_zero
    op: set
    value: { init: 1 }
  - label: invoke_child
    op: call_child
    namespace: export-diag
    name: child-bad
    version: '1.0.0'
"#,
        Field::Present(parent_path.clone()),
    )
    .expect("parse parent");

    let loader = ProcedureLoader::new();
    loader.register(child.clone()).expect("register child");
    loader.register(parent.clone()).expect("register parent");
    let rt = HelperRuntime::new(WorkflowEngine::new()).with_loader(loader);

    match rt.export_portable(&parent) {
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            assert_eq!(diagnostics.len(), 1);
            let diag = &diagnostics[0];
            assert_eq!(diag.procedure, Some(child.workflow_ref()));
            assert_eq!(diag.source_file, Some(child_path));
            assert_eq!(diag.step_path, "/steps/1");
            assert_eq!(diag.label.as_deref(), Some("child_compute"));
            assert!(diag.generated_path.is_some());

            let site = diag.call_site.as_ref().expect("call_site recorded");
            assert_eq!(site.procedure, parent.workflow_ref());
            assert_eq!(site.source_file, Some(parent_path));
            assert_eq!(site.step_path, "/steps/1");
            assert_eq!(site.label.as_deref(), Some("invoke_child"));
        }
        PortableExportOutcome::Executable { .. } => {
            panic!("child with invalid jq function must not export")
        }
    }
}
