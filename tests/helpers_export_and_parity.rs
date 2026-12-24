mod common;

use open_workflow::config::{ERROR_TYPE_EXPRESSION, ERROR_TYPE_VALIDATION, Field};
use open_workflow::helpers::{
    HelperFuture, HelperRuntime, HostResources, HostTaskError, HostTaskHandler,
    PortableExportOutcome, ProcedureLoader, ProcedureOutcome, parse_procedure_yaml,
};
use open_workflow::model::{parse_workflow_str, parse_workflow_yaml};
use open_workflow::runtime::{StatusPhase, WorkflowEngine};
use open_workflow::transport::{FixtureEntry, FixtureHttpTransport};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;

#[tokio::test]
async fn portable_export_executes_identically_through_standard_loader_and_engine() {
    let loader = ProcedureLoader::new();
    let child = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export, name: scale-child, version: '1.0.0' }
steps:
  - label: mul
    op: set
    value:
      scaled: '${ .n * 2 }'
"#,
        Field::Absent,
    )
    .expect("parse child");
    loader.register(child).expect("register child");

    // 1. Minimal portable export (total=0 -> total=42)
    let proc_simple = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export, name: compute-total, version: '1.0.0' }
input_schema:
  type: object
  required: [total]
  properties:
    total: { type: integer }
output_schema:
  type: object
  required: [total]
  properties:
    total: { type: integer }
steps:
  - label: add_bonus
    bind_as: bonus
    op: set
    value: '${ .total + 42 }'
  - label: emit_result
    op: return
    value:
      total: '${ $bonus }'
"#,
        Field::Absent,
    )
    .expect("parse simple");

    let engine = WorkflowEngine::new();
    let rt = HelperRuntime::new(engine.clone()).with_loader(loader.clone());

    let helper_val = match rt
        .run_json(&proc_simple, json!({ "total": 0 }), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("expected completed: {other:?}"),
    };
    assert_eq!(helper_val, json!({ "total": 42 }));

    let (exported_yaml, exported_wf) = match rt.export_portable(&proc_simple) {
        PortableExportOutcome::Executable { workflow, yaml, .. } => (yaml, workflow),
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("pure procedure must be portable, got: {diagnostics:?}")
        }
    };
    // Verify exported YAML parses cleanly through the standard Open Workflow 1.1.0 loader!
    let reparsed =
        parse_workflow_yaml(&exported_yaml).expect("standard loader parses exported yaml");
    assert_eq!(reparsed.document.name, exported_wf.document.name);
    let std_rep = engine
        .execute(&reparsed, json!({ "total": 0 }))
        .await
        .expect("exec exported");
    assert_eq!(std_rep.status, StatusPhase::Completed);
    assert_eq!(std_rep.output, Some(json!({ "total": 42 })));

    // Input schema mismatch fails identically on both helper and exported standard workflow!
    let bad_helper = rt
        .run_json(
            &proc_simple,
            json!({ "total": "not_int" }),
            &HostResources::empty(),
        )
        .await;
    let bad_std = engine
        .execute(&reparsed, json!({ "total": "not_int" }))
        .await
        .expect("exec bad");
    assert!(matches!(bad_helper, ProcedureOutcome::Faulted { .. }));
    assert_eq!(bad_std.status, StatusPhase::Faulted);
    assert_eq!(bad_std.error.as_ref().map(|e| e.status), Some(400));

    // 2. Complex nested control flow: match + for_each + continue + break + collect_as + pure child + postcondition
    let proc_complex = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export, name: complex-portable, version: '1.0.0' }
steps:
  - label: outer_bind
    bind_as: tag
    op: set
    value: "kept"
  - label: iter_items
    op: for_each
    in_expr: "$input.nums"
    item_as: n
    index_as: idx
    collect: "{ idx: $idx, val: $scaled_val.scaled }"
    collect_as: rows
    body:
      - bind_as: inner_secret
        op: set
        value: "private"
      - op: match
        discriminant:
          source: expression
          expr: "if $n == 0 then \"skip\" elif $n < 0 then \"stop\" else \"keep\" end"
        branches:
          - when_variant: skip
            steps:
              - op: continue
          - when_variant: stop
            steps:
              - op: break
          - when_variant: keep
            steps:
              - bind_as: scaled_val
                op: call_child
                namespace: export
                name: scale-child
                version: "1.0.0"
                input: { n: "${ $n }" }
  - label: finalize
    op: set
    value:
      rows: "${ $rows }"
      tag: "${ $tag }"
      leaked: "${ $locals.inner_secret }"
    postcondition: "(.rows | length) == 2"
"#,
        Field::Absent,
    )
    .expect("parse complex");

    let complex_input = json!({ "nums": [3, 0, 5, -1, 99] });
    let helper_complex = match rt
        .run_json(
            &proc_complex,
            complex_input.clone(),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("helper complex failed: {other:?}"),
    };
    let (complex_yaml, complex_children) = match rt.export_portable(&proc_complex) {
        PortableExportOutcome::Executable {
            yaml,
            child_workflows,
            ..
        } => (yaml, child_workflows),
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("complex pure procedure should be portable: {diagnostics:?}")
        }
    };
    let std_engine = WorkflowEngine::new();
    for cw in complex_children {
        std_engine.register_workflow(cw).expect("register child wf");
    }
    let complex_wf = parse_workflow_yaml(&complex_yaml).expect("parse complex exported yaml");
    let std_complex = std_engine
        .execute(&complex_wf, complex_input)
        .await
        .expect("exec complex exported");
    assert_eq!(
        std_complex.status,
        StatusPhase::Completed,
        "exported complex failed: {:?}",
        std_complex.error
    );
    assert_eq!(std_complex.output, Some(helper_complex.clone()));
    assert_eq!(
        helper_complex,
        json!({
            "rows": [
                { "idx": 0, "val": 6 },
                { "idx": 2, "val": 10 }
            ],
            "tag": "kept",
            "leaked": null
        })
    );

    // Postcondition failure ALSO fires identically on exported workflow!
    let post_fail_in = json!({ "nums": [3] });
    let post_helper = rt
        .run_json(&proc_complex, post_fail_in.clone(), &HostResources::empty())
        .await;
    let post_std = std_engine
        .execute(&complex_wf, post_fail_in)
        .await
        .expect("exec post fail");
    assert!(matches!(post_helper, ProcedureOutcome::Faulted { .. }));
    assert_eq!(post_std.status, StatusPhase::Faulted);
    assert_eq!(post_std.error.as_ref().map(|e| e.status), Some(400));
}

#[tokio::test]
async fn nonportable_procedure_returns_explicit_diagnostics_and_distinct_outline() {
    let fake_path = PathBuf::from("/tmp/procedures/needs_host.yaml");
    let proc = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: export, name: host-bound, version: '1.0.0' }
steps:
  - label: call_host
    op: call_native
    task: fetch_live_inventory
  - label: pause_human
    op: handoff
    payload: { msg: "approve?" }
  - label: timed_loop
    op: while
    condition: "true"
    max_iterations: 5
    deadline_ms: 100
    body:
      - op: break
"#,
        Field::Present(fake_path.clone()),
    )
    .expect("parse host-bound");

    let rt = HelperRuntime::new(WorkflowEngine::new());
    match rt.export_portable(&proc) {
        PortableExportOutcome::NonPortable {
            diagnostics,
            diagnostic_outline,
        } => {
            assert_eq!(diagnostic_outline.document.name, "host-bound");
            assert_eq!(diagnostics.len(), 3);
            assert!(
                diagnostics
                    .iter()
                    .all(|d| d.source_file.as_ref() == Some(&fake_path))
            );
            assert!(
                diagnostics
                    .iter()
                    .any(|d| d.capability == "fetch_live_inventory"
                        && d.label.as_deref() == Some("call_host"))
            );
            assert!(diagnostics.iter().any(
                |d| d.capability == "host.handoff" && d.label.as_deref() == Some("pause_human")
            ));
            assert!(
                diagnostics
                    .iter()
                    .any(|d| d.capability == "helper.while.deadline_ms"
                        && d.label.as_deref() == Some("timed_loop"))
            );
        }
        PortableExportOutcome::Executable { .. } => {
            panic!("host-dependent procedure MUST return NonPortable, never Executable")
        }
    }
}

#[tokio::test]
async fn all_45_calibration_ids_accounted_with_distinct_categories_and_bounded_normalization() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let ctk: Vec<Value> = serde_json::from_str(
        &fs::read_to_string(manifest_dir.join("conformance/calibration/ctk.json")).unwrap(),
    )
    .unwrap();
    let extra: Vec<Value> = serde_json::from_str(
        &fs::read_to_string(manifest_dir.join("conformance/calibration/extra.json")).unwrap(),
    )
    .unwrap();
    let fixtures: Vec<FixtureEntry> = serde_json::from_str(
        &fs::read_to_string(manifest_dir.join("conformance/calibration/fixtures.json")).unwrap(),
    )
    .unwrap();

    let mut all_cases = Vec::new();
    all_cases.extend(ctk);
    all_cases.extend(extra);
    assert_eq!(all_cases.len(), 45);

    let adapter_bin = common::resolve_adapter_binary();
    let mut parse_rejected = 0usize;
    let mut expected_faults = 0usize;
    let mut succeeded = 0usize;
    let skipped = 0usize;

    for case in &all_cases {
        let id = case["id"].as_str().unwrap();
        let req = &case["request"];
        let def_str = req["definition"].as_str().unwrap();
        let input = req.get("input").cloned().unwrap_or_else(|| json!({}));
        let is_transport = case["transport"].as_bool().unwrap_or(false);
        let expect_status = case["expect"]["status"].as_str().unwrap();

        // Path 1: CLI adapter subprocess (external process boundary)
        let mut adapter_req = json!({
            "definition": def_str,
            "input": input,
            "children": req["children"],
            "transport": if is_transport { "fixture" } else { "none" },
        });
        if is_transport {
            adapter_req["fixtures"] = serde_json::to_value(&fixtures).unwrap();
        }
        let mut child = Command::new(&adapter_bin)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn adapter");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(adapter_req.to_string().as_bytes())
            .unwrap();
        let out = child.wait_with_output().expect("wait adapter");
        assert!(out.status.success(), "adapter crashed on {id}");
        let adapter_reply: Value =
            serde_json::from_slice(&out.stdout).expect("parse adapter reply");
        assert_eq!(
            adapter_reply["status"], expect_status,
            "adapter status mismatch on {id}"
        );

        // Path 2 (direct WorkflowEngine) & Path 3 (HelperRuntime::execute_standard API delegation)
        let mut engine = WorkflowEngine::new();
        if let Some(children) = req["children"].as_array() {
            for c in children {
                let parsed_c = parse_workflow_str(c.as_str().unwrap()).expect("parse child");
                engine.registry.register_replace(parsed_c);
            }
        }
        if is_transport {
            engine = engine.with_http(Arc::new(FixtureHttpTransport::new(
                fixtures.clone(),
                input.clone(),
            )));
        }
        let helper_rt = HelperRuntime::new(engine.clone());

        match parse_workflow_str(def_str) {
            Err(_) => {
                assert_eq!(expect_status, "faulted");
                assert_eq!(adapter_reply["status"], "faulted");
                parse_rejected += 1;
            }
            Ok(wf) => {
                let r_lib = engine.execute(&wf, input.clone()).await.expect("lib");
                let r_hlp = helper_rt.execute_standard(&wf, input).await.expect("hlp");
                assert_eq!(r_lib.status, r_hlp.status, "lib vs hlp status on {id}");
                assert_eq!(r_lib.status.as_str(), expect_status, "lib status on {id}");
                assert_eq!(
                    r_lib.status.as_str(),
                    adapter_reply["status"].as_str().unwrap()
                );

                if r_lib.status == StatusPhase::Faulted {
                    assert_eq!(
                        r_lib.error.as_ref().map(|e| e.status),
                        r_hlp.error.as_ref().map(|e| e.status),
                        "fault status mismatch on {id}"
                    );
                    expected_faults += 1;
                } else {
                    let lib_out = r_lib.output.unwrap_or(Value::Null);
                    let hlp_out = r_hlp.output.unwrap_or(Value::Null);
                    let adp_out = adapter_reply["output"].clone();
                    match id {
                        // Justification 1: competing fork (`compete: true`) races three equally valid color branches.
                        "ctk/branch.feature:7" => {
                            let valid = [
                                json!({ "colors": ["red"] }),
                                json!({ "colors": ["green"] }),
                                json!({ "colors": ["blue"] }),
                            ];
                            assert!(valid.contains(&lib_out), "unexpected lib branch: {lib_out}");
                            assert!(valid.contains(&hlp_out), "unexpected hlp branch: {hlp_out}");
                            assert!(valid.contains(&adp_out), "unexpected adp branch: {adp_out}");
                        }
                        // Justification 2: `emit` generates a fresh CloudEvent UUID `id` and UTC `time`.
                        "ctk/emit.feature:7" => {
                            for (label, val) in
                                [("lib", &lib_out), ("hlp", &hlp_out), ("adp", &adp_out)]
                            {
                                assert!(
                                    val["id"].as_str().is_some_and(|s| !s.is_empty()),
                                    "{label} emit missing CloudEvent id: {val}"
                                );
                            }
                            assert_eq!(
                                strip_emit_nondeterminism(&lib_out),
                                strip_emit_nondeterminism(&hlp_out),
                                "lib vs hlp emit deterministic fields"
                            );
                            assert_eq!(
                                strip_emit_nondeterminism(&lib_out),
                                strip_emit_nondeterminism(&adp_out),
                                "lib vs adp emit deterministic fields"
                            );
                        }
                        _ => {
                            assert_eq!(lib_out, hlp_out, "lib vs hlp output on {id}");
                            assert_eq!(lib_out, adp_out, "lib vs adapter output on {id}");
                        }
                    }
                    succeeded += 1;
                }
            }
        }
    }

    assert_eq!(skipped, 0, "zero silent skips permitted");
    assert_eq!(
        parse_rejected + expected_faults + succeeded + skipped,
        45,
        "all 45 calibration IDs explicitly categorized"
    );
    assert!(succeeded >= 30 && expected_faults >= 1);

    // Incompatible checkpoint version & RuntimeCapabilities disclosure
    let engine = WorkflowEngine::new();
    let caps = engine.capabilities();
    assert_eq!(caps.dsl_version, "1.1.0");
    assert_eq!(caps.expression_languages, vec!["jq"]);
    assert_eq!(caps.default_call_functions.len(), 5);

    let pause_proc = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: cp, name: ver, version: '1.0.0' }
steps:
  - label: pause
    op: handoff
    payload: { ok: true }
  - label: finish
    op: set
    value: { done: true }
"#,
        Field::Absent,
    )
    .expect("parse");
    let loader = ProcedureLoader::new();
    loader.register(pause_proc.clone()).expect("register");
    let cp_rt = HelperRuntime::new(WorkflowEngine::new()).with_loader(loader);
    let mut cp = match cp_rt
        .run_json(&pause_proc, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected suspended: {other:?}"),
    };
    cp.format_version = 999;
    match cp_rt
        .resume_checkpoint_json(cp, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert!(
                failure
                    .underlying_error
                    .detail
                    .as_deref()
                    .unwrap_or("")
                    .contains("incompatible checkpoint format version")
            );
        }
        other => panic!("incompatible checkpoint must fault cleanly: {other:?}"),
    }
}

fn strip_emit_nondeterminism(val: &Value) -> Value {
    let mut cloned = val.clone();
    if let Some(obj) = cloned.as_object_mut() {
        obj.remove("id");
        obj.remove("time");
    }
    cloned
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecutionPath {
    StandardDirect,
    HelperNative,
    PortableExportStandard,
}

#[derive(Debug, Clone, PartialEq)]
enum ExpectedResult {
    Completed {
        output: Value,
        must_run: &'static [&'static str],
        must_not_run: &'static [&'static str],
    },
    Fault {
        error_type: &'static str,
        status: u16,
        detail_contains: &'static str,
        must_run: &'static [&'static str],
        must_not_run: &'static [&'static str],
    },
}

fn matches_exported_label(started: &[String], label: &str) -> bool {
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

fn assert_execution_evidence(
    case_name: &str,
    path: ExecutionPath,
    started: &[String],
    must_run: &[&str],
    must_not_run: &[&str],
) {
    for expected_label in must_run {
        let ran = match path {
            ExecutionPath::StandardDirect | ExecutionPath::HelperNative => {
                started.iter().any(|s| s == expected_label)
            }
            ExecutionPath::PortableExportStandard => {
                matches_exported_label(started, expected_label)
            }
        };
        assert!(
            ran,
            "{case_name} ({path:?}) expected '{expected_label}' to run; started={started:?}"
        );
    }
    for forbidden_label in must_not_run {
        let ran = match path {
            ExecutionPath::StandardDirect | ExecutionPath::HelperNative => {
                started.iter().any(|s| s == forbidden_label)
            }
            ExecutionPath::PortableExportStandard => {
                matches_exported_label(started, forbidden_label)
            }
        };
        assert!(
            !ran,
            "{case_name} ({path:?}) expected '{forbidden_label}' to be suppressed; started={started:?}"
        );
    }
}

struct CountingHostTask {
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl HostTaskHandler for CountingHostTask {
    fn invoke(
        &self,
        args: Value,
        _resources: &HostResources,
    ) -> HelperFuture<'_, Result<Value, HostTaskError>> {
        let calls = Arc::clone(&self.calls);
        Box::pin(async move {
            let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            Ok(json!({ "seen": args["tag"], "call_num": n }))
        })
    }
}

#[tokio::test]
async fn distinct_execution_paths_standard_helper_and_export_with_independent_oracles() {
    let mut executed_paths: Vec<(&str, ExecutionPath)> = Vec::new();

    // Case 1: Branching + early return + schema validation (distinguishing active vs suppressed branches)
    let std_tier = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: tier-score, version: '1.0.0' }
input:
  schema:
    format: json
    document:
      type: object
      required: [points]
      properties:
        points: { type: integer }
output:
  schema:
    format: json
    document:
      type: object
      required: [tier, bonus]
      properties:
        tier: { type: string }
        bonus: { type: integer }
do:
  - classify:
      switch:
        - gold:
            when: '.points >= 100'
            then: emitGold
        - other:
            then: emitStd
  - emitGold:
      set: { tier: gold, bonus: '${ .points + 50 }' }
      then: end
  - emitStd:
      set: { tier: standard, bonus: '${ .points + 10 }' }
"#,
    )
    .expect("parse std tier");

    let proc_tier = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: tier-score, version: '1.0.0' }
input_schema:
  type: object
  required: [points]
  properties:
    points: { type: integer }
output_schema:
  type: object
  required: [tier, bonus]
  properties:
    tier: { type: string }
    bonus: { type: integer }
steps:
  - label: classify
    op: match
    discriminant:
      source: expression
      expr: 'if .points >= 100 then "gold" else "standard" end'
    branches:
      - when_variant: gold
        steps:
          - label: emitGold
            op: return
            value: { tier: gold, bonus: '${ $input.points + 50 }' }
    default:
      - label: emitStd
        op: set
        value: { tier: standard, bonus: '${ $input.points + 10 }' }
"#,
        Field::Absent,
    )
    .expect("parse proc tier");

    verify_three_paths(
        "tier-gold",
        &std_tier,
        &proc_tier,
        &[],
        &[],
        json!({ "points": 120 }),
        ExpectedResult::Completed {
            output: json!({ "tier": "gold", "bonus": 170 }),
            must_run: &["classify", "emitGold"],
            must_not_run: &["emitStd"],
        },
        &mut executed_paths,
    )
    .await;
    verify_three_paths(
        "tier-standard",
        &std_tier,
        &proc_tier,
        &[],
        &[],
        json!({ "points": 30 }),
        ExpectedResult::Completed {
            output: json!({ "tier": "standard", "bonus": 40 }),
            must_run: &["classify", "emitStd"],
            must_not_run: &["emitGold"],
        },
        &mut executed_paths,
    )
    .await;
    verify_three_paths(
        "tier-input-schema-fault",
        &std_tier,
        &proc_tier,
        &[],
        &[],
        json!({ "points": "invalid" }),
        ExpectedResult::Fault {
            error_type: ERROR_TYPE_VALIDATION,
            status: 400,
            detail_contains: "schema",
            must_run: &[],
            must_not_run: &["classify", "emitGold", "emitStd"],
        },
        &mut executed_paths,
    )
    .await;

    // Case 2: Tagged match with default — missing tag faults Validation 400 suppressing default & trailing work,
    //         while valid unrecognized tag dispatches default and runs trailing work.
    let std_tagged = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: tagged-decision, version: '1.0.0' }
do:
  - decide:
      switch:
        - invalid:
            when: '${ (.obs | type) != "object" or ((.obs | has("state")) | not) }'
            then: raiseInvalidTag
        - ok:
            when: '${ .obs.state == "ok" }'
            then: okBranch
        - other:
            then: defaultBranch
  - raiseInvalidTag:
      raise:
        error:
          type: https://open-workflow-specification.org/spec/1.0.0/errors/validation
          status: 400
          title: Validation Error
          detail: "discriminant object missing tag field 'state'"
  - okBranch:
      set: { branch: "ok", state: '${ .obs.state }' }
      then: afterDecision
  - defaultBranch:
      set: { branch: "default", state: '${ .obs.state }' }
      then: afterDecision
  - afterDecision:
      set: { finalized: true, branch: '${ .branch }', state: '${ .state }' }
"#,
    )
    .expect("parse std tagged");

    let proc_tagged = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: tagged-decision, version: '1.0.0' }
steps:
  - label: decide
    bind_as: picked
    op: match
    discriminant:
      source: expression
      expr: '.obs'
      tag_field: state
    branches:
      - when_variant: ok
        steps:
          - label: okBranch
            op: set
            value: { branch: "ok", state: '${ $matched.state }' }
    default:
      - label: defaultBranch
        op: set
        value: { branch: "default", state: '${ $matched.state }' }
  - label: afterDecision
    op: set
    value: { finalized: true, branch: '${ $picked.branch }', state: '${ $picked.state }' }
"#,
        Field::Absent,
    )
    .expect("parse proc tagged");

    verify_three_paths(
        "tagged-missing-state-fault",
        &std_tagged,
        &proc_tagged,
        &[],
        &[],
        json!({ "obs": { "other": 1 } }),
        ExpectedResult::Fault {
            error_type: ERROR_TYPE_VALIDATION,
            status: 400,
            detail_contains: "missing tag field 'state'",
            must_run: &["decide"],
            must_not_run: &["okBranch", "defaultBranch", "afterDecision"],
        },
        &mut executed_paths,
    )
    .await;
    verify_three_paths(
        "tagged-unknown-state-default",
        &std_tagged,
        &proc_tagged,
        &[],
        &[],
        json!({ "obs": { "state": "unseen" } }),
        ExpectedResult::Completed {
            output: json!({ "finalized": true, "branch": "default", "state": "unseen" }),
            must_run: &["decide", "defaultBranch", "afterDecision"],
            must_not_run: &["okBranch"],
        },
        &mut executed_paths,
    )
    .await;

    // Case 2b: Adding semantically inert trailing jq comments preserves exact outputs,
    //          branch selection, faults, and suppressed work across all 3 paths.
    let proc_tagged_commented = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: tagged-decision-commented, version: '1.0.0' }
steps:
  - label: decide
    bind_as: picked
    op: match
    discriminant:
      source: expression
      expr: '.obs # trailing inert comment'
      tag_field: state
    branches:
      - when_variant: ok
        steps:
          - label: okBranch
            op: set
            value: { branch: "ok", state: "${ $matched.state # read state\n }" }
    default:
      - label: defaultBranch
        op: set
        value: { branch: "default", state: "${ $matched.state # default state\n }" }
  - label: afterDecision
    op: set
    value: { finalized: true, branch: '${ $picked.branch }', state: '${ $picked.state }' }
"#,
        Field::Absent,
    )
    .expect("parse proc tagged commented");

    verify_three_paths(
        "tagged-comment-ok-invariant",
        &std_tagged,
        &proc_tagged_commented,
        &[],
        &[],
        json!({ "obs": { "state": "ok" } }),
        ExpectedResult::Completed {
            output: json!({ "finalized": true, "branch": "ok", "state": "ok" }),
            must_run: &["decide", "okBranch", "afterDecision"],
            must_not_run: &["defaultBranch"],
        },
        &mut executed_paths,
    )
    .await;
    verify_three_paths(
        "tagged-comment-missing-fault-invariant",
        &std_tagged,
        &proc_tagged_commented,
        &[],
        &[],
        json!({ "obs": { "other": 1 } }),
        ExpectedResult::Fault {
            error_type: ERROR_TYPE_VALIDATION,
            status: 400,
            detail_contains: "missing tag field 'state'",
            must_run: &["decide"],
            must_not_run: &["okBranch", "defaultBranch", "afterDecision"],
        },
        &mut executed_paths,
    )
    .await;

    // Case 3: Loop + jq lexical binding + outer variable preservation + child composition
    let std_child = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: double-item, version: '1.0.0' }
input:
  schema:
    format: json
    document:
      type: object
      required: [x]
      properties: { x: { type: integer } }
do:
  - compute:
      set: { doubled: '${ (.x * 2) as $d | $d }' }
"#,
    )
    .expect("parse std child");

    let proc_child = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: double-item, version: '1.0.0' }
input_schema:
  type: object
  required: [x]
  properties: { x: { type: integer } }
steps:
  - label: compute
    op: set
    value: { doubled: '${ (.x * 2) as $d | $d }' }
"#,
        Field::Absent,
    )
    .expect("parse proc child");

    let std_loop_child = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: loop-and-child, version: '1.0.0' }
do:
  - init:
      set: '${ . }'
      export: { as: '${ { tag: "kept", sum: 0, nums: .nums } }' }
  - iter:
      for:
        each: n
        in: '${ $context.nums }'
      do:
        - callChild:
            run:
              workflow:
                namespace: parity
                name: double-item
                version: '1.0.0'
                input: { x: '${ $n }' }
            export: { as: '${ $context + { sum: ($context.sum + .doubled) } }' }
  - finish:
      set:
        tag: '${ $context.tag }'
        sum: '${ $context.sum }'
"#,
    )
    .expect("parse std loop child");

    let proc_loop_child = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: loop-and-child, version: '1.0.0' }
steps:
  - label: init_tag
    bind_as: tag
    op: set
    value: "kept"
  - label: init_sum
    bind_as: sum
    op: set
    value: 0
  - label: iter
    op: for_each
    in_expr: '$input.nums'
    item_as: tag
    body:
      - label: call_double
        bind_as: res
        op: call_child
        namespace: parity
        name: double-item
        version: '1.0.0'
        input: { x: '${ $tag }' }
      - label: accum
        bind_as: sum
        op: set
        value: '${ ($res.doubled) as $v | $sum + $v }'
  - label: finish
    op: return
    value:
      tag: '${ $tag }'
      sum: '${ $sum }'
"#,
        Field::Absent,
    )
    .expect("parse proc loop child");

    verify_three_paths(
        "loop-child-shadow-ok",
        &std_loop_child,
        &proc_loop_child,
        std::slice::from_ref(&std_child),
        std::slice::from_ref(&proc_child),
        json!({ "nums": [2, 3, 5] }),
        ExpectedResult::Completed {
            output: json!({ "tag": "kept", "sum": 20 }),
            must_run: &["iter", "finish"],
            must_not_run: &[],
        },
        &mut executed_paths,
    )
    .await;

    // Case 4: Runtime jq fault identity across all 3 paths (`ERROR_TYPE_EXPRESSION`, 400, detail "boom")
    //         suppressing trailing step `afterBoom`!
    let std_fault = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: jq-fault, version: '1.0.0' }
do:
  - boom:
      set: '${ error("boom") }'
  - afterBoom:
      set: { reached: true }
"#,
    )
    .expect("parse std fault");
    let proc_fault = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: jq-fault, version: '1.0.0' }
steps:
  - label: boom
    op: set
    value: '${ error("boom") }'
  - label: afterBoom
    op: set
    value: { reached: true }
"#,
        Field::Absent,
    )
    .expect("parse proc fault");

    verify_three_paths(
        "jq-runtime-fault",
        &std_fault,
        &proc_fault,
        &[],
        &[],
        json!({}),
        ExpectedResult::Fault {
            error_type: ERROR_TYPE_EXPRESSION,
            status: 400,
            detail_contains: "boom",
            must_run: &["boom"],
            must_not_run: &["afterBoom"],
        },
        &mut executed_paths,
    )
    .await;

    // Confirm all 3 distinct paths executed for every single case (9 cases * 3 paths = 27)
    assert_eq!(executed_paths.len(), 27);
    assert_eq!(
        executed_paths
            .iter()
            .filter(|(_, p)| *p == ExecutionPath::StandardDirect)
            .count(),
        9
    );
    assert_eq!(
        executed_paths
            .iter()
            .filter(|(_, p)| *p == ExecutionPath::HelperNative)
            .count(),
        9
    );
    assert_eq!(
        executed_paths
            .iter()
            .filter(|(_, p)| *p == ExecutionPath::PortableExportStandard)
            .count(),
        9
    );

    // Case 5: Host-only capability verifies real host side effect natively AND exact NonPortable export
    let host_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let proc_host = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: parity, name: host-side-effect, version: '1.0.0' }
steps:
  - label: emit_host_effect
    op: call_native
    task: record_effect
    with: { tag: "alpha" }
"#,
        Field::Absent,
    )
    .expect("parse host proc");

    let host_rt = HelperRuntime::new(WorkflowEngine::new()).register_task(
        "record_effect",
        Arc::new(CountingHostTask {
            calls: Arc::clone(&host_calls),
        }),
    );
    let host_out = match host_rt
        .run_json(&proc_host, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(started, vec!["emit_host_effect"]);
            value
        }
        other => panic!("native host proc failed: {other:?}"),
    };
    assert_eq!(host_out, json!({ "seen": "alpha", "call_num": 1 }));
    assert_eq!(host_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    match host_rt.export_portable(&proc_host) {
        PortableExportOutcome::Executable { .. } => {
            panic!("host-bound procedure must not export as executable")
        }
        PortableExportOutcome::NonPortable {
            diagnostics,
            diagnostic_outline,
        } => {
            assert_eq!(diagnostics.len(), 1);
            assert_eq!(diagnostics[0].capability, "record_effect");
            assert_eq!(diagnostics[0].label.as_deref(), Some("emit_host_effect"));
            assert_eq!(diagnostics[0].step_path, "/steps/0");
            assert_eq!(
                diagnostic_outline.do_tasks[0]
                    .task
                    .base
                    .metadata
                    .get("diagnosticOutline"),
                Some(&Value::Bool(true))
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn verify_three_paths(
    case_name: &'static str,
    std_wf: &open_workflow::Workflow,
    helper_proc: &open_workflow::helpers::Procedure,
    std_children: &[open_workflow::Workflow],
    proc_children: &[open_workflow::helpers::Procedure],
    input: Value,
    expected: ExpectedResult,
    executed_paths: &mut Vec<(&'static str, ExecutionPath)>,
) {
    // Path A: StandardDirect (WorkflowEngine::execute)
    let std_engine = WorkflowEngine::new();
    for ch in std_children {
        std_engine.registry.register_replace(ch.clone());
    }
    let std_rep = std_engine
        .execute(std_wf, input.clone())
        .await
        .expect("std execute");
    executed_paths.push((case_name, ExecutionPath::StandardDirect));
    check_engine_report(
        case_name,
        ExecutionPath::StandardDirect,
        &std_rep,
        &expected,
    );

    // Path B: HelperNative (HelperRuntime::run_json -> run_procedure_internal)
    let loader = ProcedureLoader::new();
    for ch in proc_children {
        loader.register(ch.clone()).expect("register child proc");
    }
    let helper_rt = HelperRuntime::new(WorkflowEngine::new()).with_loader(loader);
    let helper_outcome = helper_rt
        .run_json(helper_proc, input.clone(), &HostResources::empty())
        .await;
    executed_paths.push((case_name, ExecutionPath::HelperNative));
    match (&expected, helper_outcome) {
        (
            ExpectedResult::Completed {
                output: exp_val,
                must_run,
                must_not_run,
            },
            ProcedureOutcome::Completed { value, started, .. },
        ) => {
            assert_eq!(&value, exp_val, "{case_name} helper output");
            assert_execution_evidence(
                case_name,
                ExecutionPath::HelperNative,
                &started,
                must_run,
                must_not_run,
            );
        }
        (
            ExpectedResult::Fault {
                error_type,
                status,
                detail_contains,
                must_run,
                must_not_run,
            },
            ProcedureOutcome::Faulted {
                failure, started, ..
            },
        ) => {
            assert_eq!(
                failure.underlying_error.error_type, *error_type,
                "{case_name} helper fault type"
            );
            assert_eq!(
                failure.underlying_error.status, *status,
                "{case_name} helper fault status"
            );
            assert!(
                failure
                    .underlying_error
                    .detail
                    .as_deref()
                    .unwrap_or("")
                    .to_ascii_lowercase()
                    .contains(&detail_contains.to_ascii_lowercase()),
                "{case_name} helper detail {:?} missing '{detail_contains}'",
                failure.underlying_error.detail
            );
            assert_execution_evidence(
                case_name,
                ExecutionPath::HelperNative,
                &started,
                must_run,
                must_not_run,
            );
        }
        (_, other) => panic!("{case_name} unexpected helper outcome: {other:?}"),
    }

    // Path C: PortableExportStandard (export_portable -> YAML -> parse_workflow_yaml -> WorkflowEngine)
    let (exported_yaml, exported_children) = match helper_rt.export_portable(helper_proc) {
        PortableExportOutcome::Executable {
            yaml,
            child_workflows,
            ..
        } => (yaml, child_workflows),
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("{case_name} must export as portable: {diagnostics:?}")
        }
    };
    let exported_wf =
        parse_workflow_yaml(&exported_yaml).expect("standard loader parses exported yaml");
    let exp_engine = WorkflowEngine::new();
    for ch in exported_children {
        exp_engine.registry.register_replace(ch);
    }
    let exp_rep = exp_engine
        .execute(&exported_wf, input)
        .await
        .expect("exported execute");
    executed_paths.push((case_name, ExecutionPath::PortableExportStandard));
    check_engine_report(
        case_name,
        ExecutionPath::PortableExportStandard,
        &exp_rep,
        &expected,
    );
}

fn check_engine_report(
    case_name: &str,
    path: ExecutionPath,
    report: &open_workflow::ExecutionReport,
    expected: &ExpectedResult,
) {
    match expected {
        ExpectedResult::Completed {
            output: exp_val,
            must_run,
            must_not_run,
        } => {
            assert_eq!(
                report.status,
                StatusPhase::Completed,
                "{case_name} ({path:?}) expected completed, got {:?}",
                report.error
            );
            assert_eq!(
                report.output.as_ref(),
                Some(exp_val),
                "{case_name} ({path:?}) output mismatch"
            );
            assert_execution_evidence(case_name, path, &report.started, must_run, must_not_run);
        }
        ExpectedResult::Fault {
            error_type,
            status,
            detail_contains,
            must_run,
            must_not_run,
        } => {
            assert_eq!(
                report.status,
                StatusPhase::Faulted,
                "{case_name} ({path:?}) expected faulted, got output {:?}",
                report.output
            );
            let err = report.error.as_ref().expect("faulted report missing error");
            assert_eq!(
                err.error_type, *error_type,
                "{case_name} ({path:?}) fault type mismatch: {err:?}"
            );
            assert_eq!(
                err.status, *status,
                "{case_name} ({path:?}) fault status mismatch"
            );
            assert!(
                err.detail
                    .as_deref()
                    .unwrap_or("")
                    .to_ascii_lowercase()
                    .contains(&detail_contains.to_ascii_lowercase()),
                "{case_name} ({path:?}) detail {:?} missing '{detail_contains}'",
                err.detail
            );
            assert_execution_evidence(case_name, path, &report.started, must_run, must_not_run);
        }
    }
}
