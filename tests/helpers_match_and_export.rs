use open_workflow::config::{ERROR_TYPE_EXPRESSION, ERROR_TYPE_VALIDATION, Field};
use open_workflow::helpers::{
    ErrorCategory, HelperRuntime, HostResources, PortableExportOutcome, ProcedureOutcome,
    parse_procedure_yaml,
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

#[tokio::test]
async fn missing_tag_with_default_faults_and_suppresses_default_and_trailing_work() {
    // 1. Implicit `kind` selector with a `default` branch and trailing dependent step
    let proc_implicit = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: match-export, name: match-implicit-default, version: '1.0.0' }
steps:
  - label: decide
    bind_as: outcome
    op: match
    discriminant:
      source: expression
      expr: '.obs'
    branches:
      - when_variant: ok
        steps:
          - label: ok_branch
            op: set
            value: { route: "ok", payload: '${ $matched }' }
      - when_variant: __ow_missing_tag__
        steps:
          - label: literal_sentinel_branch
            op: set
            value: { route: "literal_sentinel", payload: '${ $matched }' }
    default:
      - label: default_branch
        op: set
        value: { route: "default", payload: '${ $matched }' }
  - label: trailing_work
    op: set
    value: { after: true, outcome: '${ $outcome }' }
"#,
        Field::Absent,
    )
    .expect("parse implicit match");

    let engine = WorkflowEngine::new();
    let rt = HelperRuntime::new(engine.clone());
    let exported_implicit_yaml = match rt.export_portable(&proc_implicit) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("implicit tagged match must be portable: {diagnostics:?}")
        }
    };
    let exported_implicit =
        parse_workflow_yaml(&exported_implicit_yaml).expect("parse exported implicit");

    // 1a. Object missing implicit `kind` MUST fault with Validation Error (400) on BOTH paths
    //     and MUST suppress `default_branch` and `trailing_work`!
    let missing_kind_input = json!({ "obs": { "value": 123 } });
    match rt
        .run_json(
            &proc_implicit,
            missing_kind_input.clone(),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Faulted {
            failure, started, ..
        } => {
            assert_eq!(failure.category, ErrorCategory::UnmatchedVariant);
            assert_eq!(failure.underlying_error.error_type, ERROR_TYPE_VALIDATION);
            assert_eq!(failure.underlying_error.status, 400);
            assert!(
                failure
                    .underlying_error
                    .detail
                    .as_deref()
                    .unwrap_or("")
                    .contains("missing default tag field 'kind'")
            );
            assert!(!started.iter().any(|s| s == "default_branch"));
            assert!(!started.iter().any(|s| s == "trailing_work"));
        }
        other => panic!("native must fault on missing kind: {other:?}"),
    }

    let rep_missing_kind = engine
        .execute(&exported_implicit, missing_kind_input)
        .await
        .expect("exec missing kind");
    assert_eq!(
        rep_missing_kind.status,
        StatusPhase::Faulted,
        "exported implicit match must fault on missing kind, got output: {:?}",
        rep_missing_kind.output
    );
    let err_mk = rep_missing_kind.error.as_ref().expect("fault error");
    assert_eq!(err_mk.error_type, ERROR_TYPE_VALIDATION);
    assert_eq!(err_mk.status, 400);
    assert!(
        err_mk
            .detail
            .as_deref()
            .unwrap_or("")
            .contains("missing default tag field 'kind'"),
        "unexpected detail: {:?}",
        err_mk.detail
    );
    assert!(!export_started_matches_label(
        &rep_missing_kind.started,
        "default_branch"
    ));
    assert!(!export_started_matches_label(
        &rep_missing_kind.started,
        "trailing_work"
    ));

    // 1b. Valid unrecognized tag MUST dispatch through `default_branch` and run `trailing_work`
    let unknown_kind_input = json!({ "obs": { "kind": "unknown_state", "v": 7 } });
    let expected_unknown = json!({
        "after": true,
        "outcome": { "route": "default", "payload": { "kind": "unknown_state", "v": 7 } }
    });
    match rt
        .run_json(
            &proc_implicit,
            unknown_kind_input.clone(),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(value, expected_unknown);
            assert!(started.iter().any(|s| s == "default_branch"));
            assert!(started.iter().any(|s| s == "trailing_work"));
            assert!(!started.iter().any(|s| s == "ok_branch"));
        }
        other => panic!("native must complete via default: {other:?}"),
    }
    let rep_unknown = engine
        .execute(&exported_implicit, unknown_kind_input)
        .await
        .expect("exec unknown kind");
    assert_eq!(rep_unknown.status, StatusPhase::Completed);
    assert_eq!(rep_unknown.output, Some(expected_unknown));
    assert!(export_started_matches_label(
        &rep_unknown.started,
        "default_branch"
    ));
    assert!(export_started_matches_label(
        &rep_unknown.started,
        "trailing_work"
    ));
    assert!(!export_started_matches_label(
        &rep_unknown.started,
        "ok_branch"
    ));

    // 1c. Caller supplying literal string `"__ow_missing_tag__"` MUST NOT collide with internal state!
    let sentinel_input = json!({ "obs": { "kind": "__ow_missing_tag__", "id": 9 } });
    let expected_sentinel = json!({
        "after": true,
        "outcome": { "route": "literal_sentinel", "payload": { "kind": "__ow_missing_tag__", "id": 9 } }
    });
    match rt
        .run_json(
            &proc_implicit,
            sentinel_input.clone(),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(value, expected_sentinel);
            assert!(started.iter().any(|s| s == "literal_sentinel_branch"));
            assert!(!started.iter().any(|s| s == "default_branch"));
        }
        other => panic!("native must match literal sentinel string: {other:?}"),
    }
    let rep_sentinel = engine
        .execute(&exported_implicit, sentinel_input)
        .await
        .expect("exec sentinel");
    assert_eq!(rep_sentinel.status, StatusPhase::Completed);
    assert_eq!(rep_sentinel.output, Some(expected_sentinel));
    assert!(export_started_matches_label(
        &rep_sentinel.started,
        "literal_sentinel_branch"
    ));
    assert!(!export_started_matches_label(
        &rep_sentinel.started,
        "default_branch"
    ));

    // 2. Explicit `tag_field: state` with a `default` branch
    let proc_explicit = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: match-export, name: match-explicit-default, version: '1.0.0' }
steps:
  - label: decide_state
    bind_as: res
    op: match
    discriminant:
      source: expression
      expr: '.obs'
      tag_field: state
    branches:
      - when_variant: ready
        steps:
          - label: ready_branch
            op: set
            value: { chosen: "ready", raw: '${ $matched }' }
      - when_variant: "42"
        steps:
          - label: num_branch
            op: set
            value: { chosen: "num42", raw: '${ $matched }' }
      - when_variant: "null"
        steps:
          - label: null_tag_branch
            op: set
            value: { chosen: "null_tag", raw: '${ $matched }' }
    default:
      - label: fallback_branch
        op: set
        value: { chosen: "fallback", raw: '${ $matched }' }
  - label: after_explicit
    op: set
    value: { done: true, res: '${ $res }' }
"#,
        Field::Absent,
    )
    .expect("parse explicit match");

    let exported_explicit_yaml = match rt.export_portable(&proc_explicit) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("explicit tagged match must be portable: {diagnostics:?}")
        }
    };
    let exported_explicit =
        parse_workflow_yaml(&exported_explicit_yaml).expect("parse exported explicit");

    // 2a. Object missing explicit `state` MUST fault Validation 400 and suppress fallback + after_explicit
    for (label, bad_input, expected_substr) in [
        (
            "missing_state_field",
            json!({ "obs": { "other": "x" } }),
            "missing tag field 'state'",
        ),
        (
            "non_object_for_explicit_tag_field",
            json!({ "obs": "ready" }),
            "expected tagged object with field 'state'",
        ),
        (
            "null_for_explicit_tag_field",
            json!({ "obs": null }),
            "expected tagged object with field 'state'",
        ),
    ] {
        match rt
            .run_json(&proc_explicit, bad_input.clone(), &HostResources::empty())
            .await
        {
            ProcedureOutcome::Faulted {
                failure, started, ..
            } => {
                assert_eq!(failure.category, ErrorCategory::UnmatchedVariant, "{label}");
                assert_eq!(
                    failure.underlying_error.error_type, ERROR_TYPE_VALIDATION,
                    "{label}"
                );
                assert_eq!(failure.underlying_error.status, 400, "{label}");
                assert!(
                    failure
                        .underlying_error
                        .detail
                        .as_deref()
                        .unwrap_or("")
                        .contains(expected_substr),
                    "{label}: {:?}",
                    failure.underlying_error.detail
                );
                assert!(!started.iter().any(|s| s == "fallback_branch"), "{label}");
                assert!(!started.iter().any(|s| s == "after_explicit"), "{label}");
            }
            other => panic!("native {label} must fault: {other:?}"),
        }

        let rep = engine
            .execute(&exported_explicit, bad_input)
            .await
            .expect("exec bad explicit");
        assert_eq!(
            rep.status,
            StatusPhase::Faulted,
            "export {label} must fault, got output: {:?}",
            rep.output
        );
        let err = rep.error.as_ref().expect("export err");
        assert_eq!(err.error_type, ERROR_TYPE_VALIDATION, "{label}");
        assert_eq!(err.status, 400, "{label}");
        assert!(
            err.detail
                .as_deref()
                .unwrap_or("")
                .contains(expected_substr),
            "export {label} detail mismatch: {:?}",
            err.detail
        );
        assert!(
            !export_started_matches_label(&rep.started, "fallback_branch"),
            "{label}"
        );
        assert!(
            !export_started_matches_label(&rep.started, "after_explicit"),
            "{label}"
        );
    }

    // 2b. Non-string tag values (42, null) and unrecognized string tag route identically on both paths
    for (case_label, ok_input, expected_branch, expected_chosen) in [
        (
            "numeric_tag",
            json!({ "obs": { "state": 42 } }),
            "num_branch",
            "num42",
        ),
        (
            "null_tag_value",
            json!({ "obs": { "state": null } }),
            "null_tag_branch",
            "null_tag",
        ),
        (
            "unknown_state",
            json!({ "obs": { "state": "mystery" } }),
            "fallback_branch",
            "fallback",
        ),
    ] {
        let exp_val = json!({
            "done": true,
            "res": { "chosen": expected_chosen, "raw": ok_input["obs"] }
        });
        match rt
            .run_json(&proc_explicit, ok_input.clone(), &HostResources::empty())
            .await
        {
            ProcedureOutcome::Completed { value, started, .. } => {
                assert_eq!(value, exp_val, "native {case_label}");
                assert!(
                    started.iter().any(|s| s == expected_branch),
                    "native {case_label}"
                );
                assert!(
                    started.iter().any(|s| s == "after_explicit"),
                    "native {case_label}"
                );
            }
            other => panic!("native {case_label} failed: {other:?}"),
        }
        let rep = engine
            .execute(&exported_explicit, ok_input)
            .await
            .expect("exec ok explicit");
        assert_eq!(rep.status, StatusPhase::Completed, "export {case_label}");
        assert_eq!(rep.output, Some(exp_val), "export {case_label}");
        assert!(
            export_started_matches_label(&rep.started, expected_branch),
            "export {case_label} missing {expected_branch}"
        );
        assert!(
            export_started_matches_label(&rep.started, "after_explicit"),
            "export {case_label} missing after_explicit"
        );
    }
}

#[tokio::test]
async fn nested_match_early_return_object_tags_foreach_nonarray_and_empty_cardinality() {
    let engine = WorkflowEngine::new();
    let rt = HelperRuntime::new(engine.clone());

    // 1. Nested match preserving outer `$matched`, early return suppressing outer trailing work,
    //    and inner missing tag faulting cleanly without running outer trailing work.
    let proc_nested = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: match-export, name: nested-match, version: '1.0.0' }
steps:
  - label: outer_match
    op: match
    discriminant:
      source: expression
      expr: '.outer'
    branches:
      - when_variant: wrap
        steps:
          - label: inner_match
            op: match
            discriminant:
              source: expression
              expr: '$matched.inner'
              tag_field: code
            branches:
              - when_variant: early
                steps:
                  - label: inner_early_return
                    op: return
                    value: { early: true, outer_kind: '${ $matched.code }' }
              - when_variant: pass
                steps:
                  - label: inner_pass
                    op: set
                    value: { inner_ok: true }
            default:
              - label: inner_default
                op: set
                value: { inner_default: true }
          - label: after_inner_uses_outer_matched
            op: set
            value: { outer_restored_kind: '${ $matched.kind }', inner_res: '${ . }' }
    default:
      - label: outer_default
        op: set
        value: { outer_default: true }
  - label: outer_trailing
    op: set
    value: { final: '${ . }' }
"#,
        Field::Absent,
    )
    .expect("parse nested");

    let nested_yaml = match rt.export_portable(&proc_nested) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("nested match must be portable: {diagnostics:?}")
        }
    };
    let nested_wf = parse_workflow_yaml(&nested_yaml).expect("parse nested export");

    // 1a. Inner early return stops `after_inner_uses_outer_matched` AND `outer_trailing`
    let early_in = json!({ "outer": { "kind": "wrap", "inner": { "code": "early" } } });
    let exp_early = json!({ "early": true, "outer_kind": "early" });
    match rt
        .run_json(&proc_nested, early_in.clone(), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(value, exp_early);
            assert!(started.iter().any(|s| s == "inner_early_return"));
            assert!(
                !started
                    .iter()
                    .any(|s| s == "after_inner_uses_outer_matched")
            );
            assert!(!started.iter().any(|s| s == "outer_trailing"));
        }
        other => panic!("native early failed: {other:?}"),
    }
    let rep_early = engine
        .execute(&nested_wf, early_in)
        .await
        .expect("exec early");
    assert_eq!(rep_early.status, StatusPhase::Completed);
    assert_eq!(rep_early.output, Some(exp_early));
    assert!(export_started_matches_label(
        &rep_early.started,
        "inner_early_return"
    ));
    assert!(!export_started_matches_label(
        &rep_early.started,
        "after_inner_uses_outer_matched"
    ));
    assert!(!export_started_matches_label(
        &rep_early.started,
        "outer_trailing"
    ));

    // 1b. Inner pass restores outer `$matched` cleanly and runs `outer_trailing`
    let pass_in = json!({ "outer": { "kind": "wrap", "inner": { "code": "pass" } } });
    let exp_pass =
        json!({ "final": { "outer_restored_kind": "wrap", "inner_res": { "inner_ok": true } } });
    match rt
        .run_json(&proc_nested, pass_in.clone(), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => assert_eq!(value, exp_pass),
        other => panic!("native pass failed: {other:?}"),
    }
    let rep_pass = engine
        .execute(&nested_wf, pass_in)
        .await
        .expect("exec pass");
    assert_eq!(rep_pass.status, StatusPhase::Completed);
    assert_eq!(rep_pass.output, Some(exp_pass));

    // 1c. Inner missing `code` faults Validation 400 and suppresses `inner_default`, `after_inner_uses_outer_matched`, and `outer_trailing`
    let bad_inner_in = json!({ "outer": { "kind": "wrap", "inner": { "wrong": 1 } } });
    match rt
        .run_json(&proc_nested, bad_inner_in.clone(), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted {
            failure, started, ..
        } => {
            assert_eq!(failure.underlying_error.error_type, ERROR_TYPE_VALIDATION);
            assert_eq!(failure.underlying_error.status, 400);
            assert!(!started.iter().any(|s| s == "inner_default"));
            assert!(
                !started
                    .iter()
                    .any(|s| s == "after_inner_uses_outer_matched")
            );
            assert!(!started.iter().any(|s| s == "outer_trailing"));
        }
        other => panic!("native bad inner must fault: {other:?}"),
    }
    let rep_bad_inner = engine
        .execute(&nested_wf, bad_inner_in)
        .await
        .expect("exec bad inner");
    assert_eq!(rep_bad_inner.status, StatusPhase::Faulted);
    assert_eq!(
        rep_bad_inner.error.as_ref().map(|e| e.error_type.as_str()),
        Some(ERROR_TYPE_VALIDATION)
    );
    assert!(!export_started_matches_label(
        &rep_bad_inner.started,
        "inner_default"
    ));
    assert!(!export_started_matches_label(
        &rep_bad_inner.started,
        "after_inner_uses_outer_matched"
    ));
    assert!(!export_started_matches_label(
        &rep_bad_inner.started,
        "outer_trailing"
    ));

    // 2. `for_each` non-array input faults with EXACT `ERROR_TYPE_VALIDATION` (NOT Expression Error!) on BOTH paths
    let proc_bad_loop = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: match-export, name: foreach-nonarray, version: '1.0.0' }
steps:
  - label: bad_loop
    op: for_each
    in_expr: '.not_a_list'
    item_as: x
    body:
      - label: loop_body_step
        op: set
        value: '${ $x }'
  - label: after_bad_loop
    op: set
    value: { ok: true }
"#,
        Field::Absent,
    )
    .expect("parse bad loop");
    let bad_loop_yaml = match rt.export_portable(&proc_bad_loop) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        other => panic!("bad loop proc must lower: {other:?}"),
    };
    let bad_loop_wf = parse_workflow_yaml(&bad_loop_yaml).expect("parse bad loop wf");
    let non_array_in = json!({ "not_a_list": 123 });
    match rt
        .run_json(
            &proc_bad_loop,
            non_array_in.clone(),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Faulted {
            failure, started, ..
        } => {
            assert_eq!(failure.underlying_error.error_type, ERROR_TYPE_VALIDATION);
            assert_eq!(failure.underlying_error.status, 400);
            assert!(!started.iter().any(|s| s == "loop_body_step"));
            assert!(!started.iter().any(|s| s == "after_bad_loop"));
        }
        other => panic!("native bad loop must fault validation: {other:?}"),
    }
    let rep_bad_loop = engine
        .execute(&bad_loop_wf, non_array_in)
        .await
        .expect("exec bad loop");
    assert_eq!(rep_bad_loop.status, StatusPhase::Faulted);
    let err_bl = rep_bad_loop.error.as_ref().expect("bad loop err");
    assert_eq!(err_bl.error_type, ERROR_TYPE_VALIDATION);
    assert_eq!(err_bl.status, 400);
    assert!(
        err_bl
            .detail
            .as_deref()
            .unwrap_or("")
            .contains("for_each expected array")
    );
    assert!(!export_started_matches_label(
        &rep_bad_loop.started,
        "loop_body_step"
    ));
    assert!(!export_started_matches_label(
        &rep_bad_loop.started,
        "after_bad_loop"
    ));

    // 3. `empty` jq generator in discriminant (0 values -> null -> "null") and in `postcondition` (0 values -> null -> falsy -> Validation 400)
    let proc_empty_post = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: match-export, name: empty-post, version: '1.0.0' }
steps:
  - label: step_empty_post
    op: set
    value: { ok: true }
    postcondition: 'empty'
  - label: suppressed_after_post
    op: set
    value: { never: true }
"#,
        Field::Absent,
    )
    .expect("parse empty post");
    let empty_post_yaml = match rt.export_portable(&proc_empty_post) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        other => panic!("empty post proc must lower: {other:?}"),
    };
    let empty_post_wf = parse_workflow_yaml(&empty_post_yaml).expect("parse empty post wf");
    match rt
        .run_json(&proc_empty_post, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted {
            failure, started, ..
        } => {
            assert_eq!(failure.category, ErrorCategory::Postcondition);
            assert_eq!(failure.underlying_error.error_type, ERROR_TYPE_VALIDATION);
            assert_eq!(failure.underlying_error.status, 400);
            assert!(!started.iter().any(|s| s == "suppressed_after_post"));
        }
        other => panic!("native empty post must fault validation: {other:?}"),
    }
    let rep_ep = engine
        .execute(&empty_post_wf, json!({}))
        .await
        .expect("exec empty post");
    assert_eq!(rep_ep.status, StatusPhase::Faulted);
    assert_eq!(
        rep_ep.error.as_ref().map(|e| e.error_type.as_str()),
        Some(ERROR_TYPE_VALIDATION)
    );
    assert!(!export_started_matches_label(
        &rep_ep.started,
        "suppressed_after_post"
    ));

    // 4. Discriminant expression runtime fault raises Expression Error (400), DISTINCT from Validation Error (400)!
    let proc_expr_err = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: match-export, name: disc-expr-err, version: '1.0.0' }
steps:
  - label: bad_disc
    op: match
    discriminant:
      source: expression
      expr: 'error("discriminant exploded")'
    branches:
      - when_variant: ok
        steps:
          - label: ok_step
            op: set
            value: 1
    default:
      - label: def_step
        op: set
        value: 2
"#,
        Field::Absent,
    )
    .expect("parse expr err");
    let expr_err_yaml = match rt.export_portable(&proc_expr_err) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        other => panic!("expr err proc must lower: {other:?}"),
    };
    let expr_err_wf = parse_workflow_yaml(&expr_err_yaml).expect("parse expr err wf");
    match rt
        .run_json(&proc_expr_err, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted {
            failure, started, ..
        } => {
            assert_eq!(failure.underlying_error.error_type, ERROR_TYPE_EXPRESSION);
            assert_eq!(failure.underlying_error.status, 400);
            assert!(!started.iter().any(|s| s == "def_step"));
        }
        other => panic!("native expr err must fault expression: {other:?}"),
    }
    let rep_ee = engine
        .execute(&expr_err_wf, json!({}))
        .await
        .expect("exec expr err");
    assert_eq!(rep_ee.status, StatusPhase::Faulted);
    assert_eq!(
        rep_ee.error.as_ref().map(|e| e.error_type.as_str()),
        Some(ERROR_TYPE_EXPRESSION)
    );
    assert_eq!(rep_ee.error.as_ref().map(|e| e.status), Some(400));
    assert!(!export_started_matches_label(&rep_ee.started, "def_step"));

    // 5. All value types in implicit match (empty string, false, 0, array, unsorted-key object tag,
    //    literal "__ow_missing_tag__" string, and single-evaluation discriminant check) + no-default unmatched detail
    let proc_types = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: match-export, name: match-value-types, version: '1.0.0' }
steps:
  - label: pick_type
    op: match
    discriminant:
      source: expression
      expr: 'if .make_unsorted then { kind: { b: 1, a: 2 } } else .val end'
    branches:
      - when_variant: ""
        steps:
          - label: br_empty_str
            op: set
            value: "empty_str"
      - when_variant: "false"
        steps:
          - label: br_false
            op: set
            value: "bool_false"
      - when_variant: "0"
        steps:
          - label: br_zero
            op: set
            value: "num_zero"
      - when_variant: "[1,2]"
        steps:
          - label: br_arr
            op: set
            value: "arr_12"
      - when_variant: '{"a":2,"b":1}'
        steps:
          - label: br_obj_tag
            op: set
            value: "sorted_obj_tag"
      - when_variant: "__ow_missing_tag__"
        steps:
          - label: br_lit_sentinel
            op: set
            value: "lit_sentinel"
"#,
        Field::Absent,
    )
    .expect("parse value types");

    let types_yaml = match rt.export_portable(&proc_types) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        other => panic!("value types proc must export: {other:?}"),
    };
    // Structural check: discriminant expression appears once in exported YAML (evaluated once).
    assert_eq!(
        types_yaml.matches(".make_unsorted").count(),
        1,
        "discriminant must only be emitted/evaluated once"
    );
    let types_wf = parse_workflow_yaml(&types_yaml).expect("parse types wf");

    let type_cases: Vec<(Value, &str, &str)> = vec![
        (json!({ "val": "" }), "br_empty_str", "empty_str"),
        (json!({ "val": false }), "br_false", "bool_false"),
        (json!({ "val": 0 }), "br_zero", "num_zero"),
        (json!({ "val": [1, 2] }), "br_arr", "arr_12"),
        (
            json!({ "make_unsorted": true }),
            "br_obj_tag",
            "sorted_obj_tag",
        ),
        (
            json!({ "val": "__ow_missing_tag__" }),
            "br_lit_sentinel",
            "lit_sentinel",
        ),
    ];
    for (inp, exp_branch, exp_out) in type_cases {
        match rt
            .run_json(&proc_types, inp.clone(), &HostResources::empty())
            .await
        {
            ProcedureOutcome::Completed { value, started, .. } => {
                assert_eq!(value, json!(exp_out));
                assert!(started.iter().any(|s| s == exp_branch));
            }
            other => panic!("native value type {exp_branch} failed: {other:?}"),
        }
        let rep = engine.execute(&types_wf, inp).await.expect("exec type");
        assert_eq!(rep.status, StatusPhase::Completed, "{exp_branch}");
        assert_eq!(rep.output, Some(json!(exp_out)), "{exp_branch}");
        assert!(export_started_matches_label(&rep.started, exp_branch));
    }

    // No-default match: missing tag vs valid unmatched tag produce distinct Validation 400 details
    for (inp, expected_detail) in [
        (
            json!({ "val": { "no_kind": 1 } }),
            "missing default tag field 'kind'",
        ),
        (
            json!({ "val": { "kind": "mystery" } }),
            "unmatched variant 'mystery'",
        ),
    ] {
        match rt
            .run_json(&proc_types, inp.clone(), &HostResources::empty())
            .await
        {
            ProcedureOutcome::Faulted { failure, .. } => {
                assert_eq!(failure.underlying_error.error_type, ERROR_TYPE_VALIDATION);
                assert_eq!(failure.underlying_error.status, 400);
                assert!(
                    failure
                        .underlying_error
                        .detail
                        .as_deref()
                        .unwrap_or("")
                        .contains(expected_detail)
                );
            }
            other => panic!("native must fault with '{expected_detail}': {other:?}"),
        }
        let rep = engine
            .execute(&types_wf, inp)
            .await
            .expect("exec no-def fault");
        assert_eq!(rep.status, StatusPhase::Faulted);
        let err = rep.error.as_ref().expect("err");
        assert_eq!(err.error_type, ERROR_TYPE_VALIDATION);
        assert_eq!(err.status, 400);
        assert!(
            err.detail
                .as_deref()
                .unwrap_or("")
                .contains(expected_detail),
            "export detail {:?} missing '{expected_detail}'",
            err.detail
        );
    }
}
