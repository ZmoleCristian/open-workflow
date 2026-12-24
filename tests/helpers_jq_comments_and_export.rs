use open_workflow::config::{ERROR_TYPE_VALIDATION, Field};
use open_workflow::helpers::{
    HelperRuntime, HostResources, PortableExportOutcome, ProcedureOutcome, parse_procedure_yaml,
};
use open_workflow::model::parse_workflow_yaml;
use open_workflow::runtime::{StatusPhase, WorkflowEngine};
use serde_json::{Value, json};

fn export_started_matches_label(started: &[String], label: &str) -> bool {
    started.iter().any(|entry| {
        if entry == label {
            return true;
        }
        let Some(rest) = entry.strip_prefix(label) else {
            return false;
        };
        let Some(digits) = rest.strip_prefix('_') else {
            return false;
        };
        !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit())
    })
}

async fn run_native_and_exported(
    proc_yaml: &str,
    input: Value,
) -> (ProcedureOutcome<Value>, open_workflow::ExecutionReport) {
    let proc_def = parse_procedure_yaml(proc_yaml, Field::Absent).expect("parse procedure");
    let engine = WorkflowEngine::new();
    let rt = HelperRuntime::new(engine.clone());

    let native = rt
        .run_json(&proc_def, input.clone(), &HostResources::empty())
        .await;
    let exported_yaml = match rt.export_portable(&proc_def) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("expected portable executable export, got diagnostics: {diagnostics:?}")
        }
    };
    let reparsed = parse_workflow_yaml(&exported_yaml).expect("parse exported yaml");
    let exported = engine
        .execute(&reparsed, input)
        .await
        .expect("execute exported workflow");
    (native, exported)
}

#[tokio::test]
async fn trailing_jq_comment_in_match_discriminant_and_foreach_collection() {
    // Confirmed defect 1: match discriminant ending in a jq line comment (and baseline without comment)
    let match_no_comment = r#"
document: { dsl: '1.1.0', namespace: jq-comments, name: match-no-comment, version: '1.0.0' }
steps:
  - label: decide
    bind_as: chosen
    op: match
    discriminant:
      source: expression
      expr: '.obs'
    branches:
      - when_variant: ready
        steps:
          - label: ready_branch
            op: set
            value: { route: "ready", code: '${ $matched.code }' }
    default:
      - label: default_branch
        op: set
        value: { route: "default" }
  - label: after_match
    op: set
    value: { ok: true, chosen: '${ $chosen }' }
"#;

    let match_with_comment = r#"
document: { dsl: '1.1.0', namespace: jq-comments, name: match-trailing-comment, version: '1.0.0' }
steps:
  - label: decide
    bind_as: chosen
    op: match
    discriminant:
      source: expression
      expr: '.obs # pick observation object'
    branches:
      - when_variant: ready
        steps:
          - label: ready_branch
            op: set
            value: { route: "ready", code: '${ $matched.code }' }
    default:
      - label: default_branch
        op: set
        value: { route: "default" }
  - label: after_match
    op: set
    value: { ok: true, chosen: '${ $chosen }' }
"#;

    let match_input = json!({ "obs": { "kind": "ready", "code": 7 } });
    let expected_match = json!({ "ok": true, "chosen": { "route": "ready", "code": 7 } });

    let (base_native, base_export) =
        run_native_and_exported(match_no_comment, match_input.clone()).await;
    let (comm_native, comm_export) =
        run_native_and_exported(match_with_comment, match_input.clone()).await;

    for (label, nat, exp) in [
        ("baseline", base_native, base_export),
        ("trailing-comment", comm_native, comm_export),
    ] {
        match nat {
            ProcedureOutcome::Completed { value, started, .. } => {
                assert_eq!(value, expected_match, "native {label} output");
                assert!(
                    started.iter().any(|s| s == "ready_branch"),
                    "native {label}"
                );
                assert!(started.iter().any(|s| s == "after_match"), "native {label}");
                assert!(
                    !started.iter().any(|s| s == "default_branch"),
                    "native {label}"
                );
            }
            other => panic!("native {label} failed: {other:?}"),
        }
        assert_eq!(
            exp.status,
            StatusPhase::Completed,
            "exported {label} faulted: {:?}",
            exp.error
        );
        assert_eq!(exp.output, Some(expected_match.clone()), "exported {label}");
        assert!(
            export_started_matches_label(&exp.started, "ready_branch"),
            "exported {label}"
        );
        assert!(
            export_started_matches_label(&exp.started, "after_match"),
            "exported {label}"
        );
        assert!(
            !export_started_matches_label(&exp.started, "default_branch"),
            "exported {label}"
        );
    }

    // Confirmed defect 2: for_each `in_expr` ending in a jq line comment
    let foreach_with_comment = r#"
document: { dsl: '1.1.0', namespace: jq-comments, name: foreach-trailing-comment, version: '1.0.0' }
steps:
  - label: walk
    op: for_each
    in_expr: '.items # iterate both items'
    item_as: item
    collect: '$item * 10'
    collect_as: doubled
    body:
      - label: body_step
        op: set
        value: '${ $item }'
  - label: done
    op: return
    value: { items: '${ $doubled }' }
"#;
    let loop_input = json!({ "items": [2, 5] });
    let expected_loop = json!({ "items": [20, 50] });
    let (loop_nat, loop_exp) = run_native_and_exported(foreach_with_comment, loop_input).await;
    match loop_nat {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(value, expected_loop);
            assert!(started.iter().any(|s| s == "body_step"));
            assert!(started.iter().any(|s| s == "done"));
        }
        other => panic!("native foreach comment failed: {other:?}"),
    }
    assert_eq!(
        loop_exp.status,
        StatusPhase::Completed,
        "exported foreach comment faulted: {:?}",
        loop_exp.error
    );
    assert_eq!(loop_exp.output, Some(expected_loop));
    assert!(export_started_matches_label(&loop_exp.started, "body_step"));
    assert!(export_started_matches_label(&loop_exp.started, "done"));
}

#[tokio::test]
async fn comments_across_all_composition_sites_backslash_continuation_and_literals() {
    // Systematic audit across: while.condition, while.collect, for_each.collect, postcondition,
    // wrapped `${ ... }` set/return values, embedded string interpolation, dynamic object keys,
    // backslash-continued jq comments (`# line1 \`), and `#` inside string literals & `\(...)`.
    let proc_all_sites = r##"
document: { dsl: '1.1.0', namespace: jq-comments, name: all-comment-sites, version: '1.0.0' }
steps:
  - label: seed_i
    bind_as: i
    op: set
    value: 0
  - label: seed_key
    bind_as: dyn_k
    op: set
    value: "k_hash"
  - label: while_loop
    op: while
    condition: '$i < 2 # keep going while under 2'
    max_iterations: 5
    collect: '$i # collect incremented index'
    collect_as: while_vals
    body:
      - label: bump_i
        bind_as: i
        op: set
        value: "${ $i + 1 # increment i\n }"
  - label: foreach_collect_comment
    op: for_each
    in_expr: "[1, 2] # list \\"
    item_as: n
    collect: '$n + $i # add final i \'
    collect_as: fe_vals
    body:
      - op: set
        value: '${ $n }'
  - label: compose_strings_and_keys
    op: set
    value:
      while_vals: '${ $while_vals }'
      fe_vals: '${ $fe_vals }'
      wrapped_comment: "${ (40 as $x | $x + $i) # lexical + helper\n }"
      wrapped_backslash_comment: "${ 7 + 3 # continued \\\n\n }"
      interp_comment: "prefix=${ $i * 5 # ten\n }/mid=${ \"#not_a_comment\" }/end"
      interp_inside_str: "${ \"val=\\($i # inside jq interp\n)#tail\" }"
      literal_hash: "plain # not jq"
      "${ $dyn_k # dynamic key comment\n }": '${ "#still_string" }'
    postcondition: '(.while_vals | length) == 2 # verify count'
  - label: done
    op: return
    value: "${ . # return final object\n }"
"##;

    let expected = json!({
        "while_vals": [1, 2],
        "fe_vals": [3, 4],
        "wrapped_comment": 42,
        "wrapped_backslash_comment": 10,
        "interp_comment": "prefix=10/mid=#not_a_comment/end",
        "interp_inside_str": "val=2#tail",
        "literal_hash": "plain # not jq",
        "k_hash": "#still_string"
    });

    let (nat, exp) = run_native_and_exported(proc_all_sites, json!({})).await;
    match nat {
        ProcedureOutcome::Completed { value, .. } => assert_eq!(value, expected),
        other => panic!("native all-sites failed: {other:?}"),
    }
    assert_eq!(
        exp.status,
        StatusPhase::Completed,
        "exported all-sites faulted: {:?}",
        exp.error
    );
    assert_eq!(exp.output, Some(expected));

    // Failing postcondition with BOTH `${ ... }` wrapper AND trailing jq comment MUST still fault
    // with `ERROR_TYPE_VALIDATION` (400) — never crashing as Expression Error in raise detail!
    let proc_post_fail = r#"
document: { dsl: '1.1.0', namespace: jq-comments, name: post-fail-comment, version: '1.0.0' }
steps:
  - label: seed
    bind_as: total
    op: set
    value: 5
  - label: check_step
    op: set
    value: { total: '${ $total }' }
    postcondition: "${ $total > 10 # must exceed ten\n }"
  - label: suppressed_step
    op: set
    value: { reached: true }
"#;
    let (pf_nat, pf_exp) = run_native_and_exported(proc_post_fail, json!({})).await;
    match pf_nat {
        ProcedureOutcome::Faulted {
            failure, started, ..
        } => {
            assert_eq!(failure.underlying_error.error_type, ERROR_TYPE_VALIDATION);
            assert_eq!(failure.underlying_error.status, 400);
            assert!(!started.iter().any(|s| s == "suppressed_step"));
        }
        other => panic!("native postcondition must fault Validation 400: {other:?}"),
    }
    assert_eq!(pf_exp.status, StatusPhase::Faulted);
    let pf_err = pf_exp.error.as_ref().expect("export postcondition err");
    assert_eq!(
        pf_err.error_type, ERROR_TYPE_VALIDATION,
        "postcondition failure must preserve ERROR_TYPE_VALIDATION, got: {pf_err:?}"
    );
    assert_eq!(pf_err.status, 400);
    assert!(!export_started_matches_label(
        &pf_exp.started,
        "suppressed_step"
    ));
}
