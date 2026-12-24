use open_workflow::clock::VirtualClock;
use open_workflow::config::Field;
use open_workflow::error::WorkflowError;
use open_workflow::events::{CloudEvent, EventBus, MemoryEventBus};
use open_workflow::helpers::{
    Checkpoint, DispatchState, ErrorCategory, EvidenceCollector, EvidenceItem, FieldLookup,
    HelperFailure, HelperFuture, HelperRuntime, HostResources, HostTaskError, HostTaskHandler,
    ObservationStatus, PortableExportOutcome, Procedure, ProcedureLoader, ProcedureOutcome,
    RangeSpec, StepSelector, WaitObserver, lookup_typed_path, parse_procedure_yaml,
};
use open_workflow::model::parse_workflow_str;
use open_workflow::runtime::{StatusPhase, WorkflowEngine};
use open_workflow::transport::{FixtureEntry, FixtureHttpTransport};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

fn make_temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("ow_helpers_{tag}_{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

struct FnTask<F>(F);

impl<F> HostTaskHandler for FnTask<F>
where
    F: Fn(Value, &HostResources) -> Result<Value, HostTaskError> + Send + Sync,
{
    fn invoke<'a>(
        &'a self,
        arguments: Value,
        resources: &'a HostResources,
    ) -> HelperFuture<'a, Result<Value, HostTaskError>> {
        let res = (self.0)(arguments, resources);
        Box::pin(async move { res })
    }
}

fn fn_task<F>(f: F) -> Arc<dyn HostTaskHandler>
where
    F: Fn(Value, &HostResources) -> Result<Value, HostTaskError> + Send + Sync + 'static,
{
    Arc::new(FnTask(f))
}

struct FnObserver<F>(F);

impl<F> WaitObserver for FnObserver<F>
where
    F: Fn(Value, &HostResources) -> Result<ObservationStatus, HostTaskError> + Send + Sync,
{
    fn poll_condition<'a>(
        &'a self,
        arguments: Value,
        resources: &'a HostResources,
    ) -> HelperFuture<'a, Result<ObservationStatus, HostTaskError>> {
        let res = (self.0)(arguments, resources);
        Box::pin(async move { res })
    }
}

fn fn_observer<F>(f: F) -> Arc<dyn WaitObserver>
where
    F: Fn(Value, &HostResources) -> Result<ObservationStatus, HostTaskError>
        + Send
        + Sync
        + 'static,
{
    Arc::new(FnObserver(f))
}

struct TestCollector {
    fail: bool,
}

impl EvidenceCollector for TestCollector {
    fn collect_on_failure<'a>(
        &'a self,
        failure: &'a HelperFailure,
        _resources: &'a HostResources,
    ) -> HelperFuture<'a, Result<Vec<EvidenceItem>, WorkflowError>> {
        let fail = self.fail;
        let proc_name = failure.procedure.qualified_name();
        let label = failure.label.clone();
        let step_path = failure.step_path.clone();
        Box::pin(async move {
            if fail {
                return Err(WorkflowError::runtime("evidence collector exploded"));
            }
            Ok(vec![EvidenceItem {
                procedure: proc_name,
                label,
                step_path,
                kind: "snapshot".to_owned(),
                payload: json!({ "captured": true }),
            }])
        })
    }
}

#[tokio::test]
async fn procedures_on_disk_dynamic_loading_and_broken_refs() {
    let dir = make_temp_dir("loader");
    let parent_path = dir.join("parent.yaml");
    let child_path = dir.join("child.json");
    let conflict_path = dir.join("child_conflict.yaml");
    let broken_path = dir.join("broken.yaml");

    fs::write(
        &parent_path,
        r#"
document:
  dsl: "1.1.0"
  namespace: demo
  name: parent
  version: "1.0.0"
input_schema:
  type: object
  required: [x]
  properties:
    x: { type: integer }
output_schema:
  type: object
  required: [doubled]
  properties:
    doubled: { type: integer }
steps:
  - label: invoke_child
    op: call_child
    namespace: demo
    name: child
    version: "1.0.0"
    input:
      val: "${ .x }"
"#,
    )
    .expect("write parent");

    fs::write(
        &child_path,
        serde_json::to_string_pretty(&json!({
            "document": { "dsl": "1.1.0", "namespace": "demo", "name": "child", "version": "1.0.0" },
            "input_schema": { "type": "object", "required": ["val"], "properties": { "val": { "type": "integer" } } },
            "output_schema": { "type": "object", "required": ["doubled"], "properties": { "doubled": { "type": "integer" } } },
            "steps": [
                {
                    "label": "compute",
                    "op": "call_native",
                    "task": "double_it",
                    "with": { "n": "${ .val }" }
                }
            ]
        }))
        .expect("serialize child"),
    )
    .expect("write child");

    let loader = ProcedureLoader::new();
    let parent = loader.load_file(&parent_path).expect("load parent");

    // Dynamically load the new child into the existing process without rebuilding
    let _child = loader.load_file(&child_path).expect("load child");

    let runtime = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader.clone())
        .register_task(
            "double_it",
            fn_task(|args, _| {
                let n = args["n"].as_i64().expect("integer n");
                Ok(json!({ "doubled": n * 2 }))
            }),
        );

    let outcome = runtime
        .run_json(&parent, json!({ "x": 21 }), &HostResources::empty())
        .await;
    match outcome {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(value, json!({ "doubled": 42 }));
            assert_eq!(started, vec!["invoke_child", "compute"]);
        }
        other => panic!("expected completed, got {other:?}"),
    }

    // Input schema validation rejects invalid input
    let bad_in = runtime
        .run_json(&parent, json!({ "x": "not_int" }), &HostResources::empty())
        .await;
    match bad_in {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Validation);
            assert_eq!(failure.dispatch_state, DispatchState::NotStarted);
        }
        other => panic!("expected validation fault, got {other:?}"),
    }

    // Conflicting definition must identify both source files
    fs::write(
        &conflict_path,
        r#"
document:
  dsl: "1.1.0"
  namespace: demo
  name: child
  version: "1.0.0"
steps:
  - op: set
    value: { doubled: 0 }
"#,
    )
    .expect("write conflict");
    let conflict_err = loader
        .load_file(&conflict_path)
        .expect_err("expected conflict");
    let msg = conflict_err.to_string();
    assert!(msg.contains("child.json"), "missing original file: {msg}");
    assert!(
        msg.contains("child_conflict.yaml"),
        "missing conflicting file: {msg}"
    );

    // Missing child version must identify source file and call site
    fs::write(
        &broken_path,
        r#"
document:
  dsl: "1.1.0"
  namespace: demo
  name: broken_caller
  version: "1.0.0"
steps:
  - label: bad_call
    op: call_child
    namespace: demo
    name: child
    version: "9.9.9"
"#,
    )
    .expect("write broken");
    let broken = loader.load_file(&broken_path).expect("load broken");
    let broken_out = runtime
        .run_json(&broken, json!({}), &HostResources::empty())
        .await;
    match broken_out {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Configuration);
            assert_eq!(failure.label.as_deref(), Some("bad_call"));
            assert_eq!(failure.step_path, "/steps/0");
            let detail = failure.underlying_error.detail.unwrap_or_default();
            assert!(
                detail.contains("broken.yaml"),
                "expected source file in detail: {detail}"
            );
            assert!(
                detail.contains("/steps/0"),
                "expected call site in detail: {detail}"
            );
        }
        other => panic!("expected broken reference fault, got {other:?}"),
    }

    let _ = fs::remove_dir_all(&dir);
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct QueryInput {
    query: String,
    limit: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct QueryOutput {
    kind: String,
    optional_note: Option<String>,
    count: u64,
    truncated: bool,
    items: Vec<String>,
}

struct TenantCatalog {
    tenant: String,
    items: Vec<String>,
}

#[tokio::test]
async fn native_tasks_typed_vs_json_and_isolated_host_resources() {
    let dependent_calls = Arc::new(AtomicUsize::new(0));
    let dep_clone = Arc::clone(&dependent_calls);

    let proc_yaml = r#"
document:
  dsl: "1.1.0"
  namespace: demo
  name: typed_lookup
  version: "1.0.0"
input_schema:
  type: object
  required: [query, limit]
  properties:
    query: { type: string }
    limit: { type: integer, minimum: 1 }
steps:
  - label: fetch
    op: call_native
    task: query_catalog
    with:
      query: "${ .query }"
      limit: "${ .limit }"
  - label: dependent_audit
    op: call_native
    task: record_dependent
    with:
      payload: "${ . }"
"#;
    let proc = parse_procedure_yaml(proc_yaml, Field::Absent).expect("parse");

    let runtime = HelperRuntime::new(WorkflowEngine::new())
        .register_task(
            "query_catalog",
            fn_task(|args, resources| {
                let catalog = resources
                    .get::<TenantCatalog>()
                    .map_err(|e| HostTaskError::not_started(ErrorCategory::Configuration, e))?;
                let query = args["query"].as_str().unwrap_or("");
                let limit = args["limit"].as_u64().unwrap_or(10) as usize;
                let matched: Vec<String> = catalog
                    .items
                    .iter()
                    .filter(|s| s.contains(query))
                    .take(limit)
                    .cloned()
                    .collect();
                let kind = if matched.is_empty() { "empty" } else { "found" };
                Ok(json!({
                    "kind": kind,
                    "optional_note": if matched.is_empty() { Value::Null } else { json!(catalog.tenant) },
                    "count": matched.len(),
                    "truncated": catalog.items.len() > matched.len(),
                    "items": matched,
                }))
            }),
        )
        .register_task(
            "record_dependent",
            fn_task(move |args, _| {
                dep_clone.fetch_add(1, Ordering::SeqCst);
                Ok(args["payload"].clone())
            }),
        );

    let res_alpha = HostResources::empty().with(TenantCatalog {
        tenant: "alpha".to_owned(),
        items: vec![
            "alpha-1".to_owned(),
            "alpha-2".to_owned(),
            "other".to_owned(),
        ],
    });
    let res_beta = HostResources::empty().with(TenantCatalog {
        tenant: "beta".to_owned(),
        items: vec!["beta-1".to_owned()],
    });

    // Execute same procedure via both dynamic JSON and typed Rust callers
    let req = QueryInput {
        query: "alpha".to_owned(),
        limit: 2,
    };
    let json_out = runtime
        .run_json(&proc, serde_json::to_value(&req).unwrap(), &res_alpha)
        .await;
    let typed_out: ProcedureOutcome<QueryOutput> = runtime.run_typed(&proc, &req, &res_alpha).await;

    let json_val = match json_out {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("expected json completed: {other:?}"),
    };
    let typed_val = match typed_out {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("expected typed completed: {other:?}"),
    };
    assert_eq!(serde_json::to_value(&typed_val).unwrap(), json_val);
    assert_eq!(typed_val.optional_note.as_deref(), Some("alpha"));
    assert_eq!(typed_val.count, 2);
    assert!(typed_val.truncated);
    assert_eq!(typed_val.items, vec!["alpha-1", "alpha-2"]);

    // Distinct HostResources instance yields normal `empty` result (Completed, NOT Faulted!)
    let beta_out: ProcedureOutcome<QueryOutput> = runtime.run_typed(&proc, &req, &res_beta).await;
    match beta_out {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value.kind, "empty");
            assert_eq!(value.optional_note, None);
            assert_eq!(value.count, 0);
            assert!(value.items.is_empty());
        }
        other => panic!("empty must be Completed, not Faulted: {other:?}"),
    }

    // Schema mismatch must fail BEFORE dependent_audit starts
    let before_calls = dependent_calls.load(Ordering::SeqCst);
    let schema_fail = runtime
        .run_json(&proc, json!({ "query": "alpha", "limit": 0 }), &res_alpha)
        .await;
    match schema_fail {
        ProcedureOutcome::Faulted {
            failure, started, ..
        } => {
            assert_eq!(failure.category, ErrorCategory::Validation);
            assert!(started.is_empty());
            assert_eq!(dependent_calls.load(Ordering::SeqCst), before_calls);
        }
        other => panic!("expected schema fault, got {other:?}"),
    }
}

#[tokio::test]
async fn bind_typed_fields_interpolation_early_return_and_private_child_scope() {
    let loader = ProcedureLoader::new();
    let child_trailing_ran = Arc::new(AtomicUsize::new(0));
    let trailing_clone = Arc::clone(&child_trailing_ran);

    let child = parse_procedure_yaml(
        r#"
document:
  dsl: "1.1.0"
  namespace: scope
  name: child_shadow
  version: "1.0.0"
steps:
  - label: shadow_parent
    bind_as: shared_name
    op: set
    value: "child_value"
  - label: private_local
    bind_as: child_secret
    op: set
    value: "private_only"
  - label: early_out
    op: return
    value: "${ $input.items }"
  - label: unreachable_after_return
    op: call_native
    task: should_not_run
"#,
        Field::Absent,
    )
    .expect("parse child");
    loader.register(child).expect("register child");

    let parent = parse_procedure_yaml(
        r#"
document:
  dsl: "1.1.0"
  namespace: scope
  name: parent_bind
  version: "1.0.0"
steps:
  - label: init_shared
    bind_as: shared_name
    op: set
    value: "parent_original"
  - label: probe_task
    bind_as: probe
    op: call_native
    task: emit_probe
  - label: invoke_child
    bind_as: child_items
    op: call_child
    namespace: scope
    name: child_shadow
    version: "1.0.0"
    input: "${ $probe }"
  - label: assemble
    op: set
    value:
      flag: "${ $probe.flag }"
      count: "${ $probe.count }"
      nullable: "${ $probe.nullable }"
      label: "n=${ $probe.count },flag=${ $probe.flag }"
      returned_items: "${ $child_items }"
      parent_shared: "${ $shared_name }"
      leaked_secret: "${ $locals.child_secret }"
"#,
        Field::Absent,
    )
    .expect("parse parent");

    let runtime = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "emit_probe",
            fn_task(|_, _| {
                Ok(json!({
                    "flag": false,
                    "count": 0,
                    "nullable": null,
                    "items": [10, 20, 30]
                }))
            }),
        )
        .register_task(
            "should_not_run",
            fn_task(move |_, _| {
                trailing_clone.fetch_add(1, Ordering::SeqCst);
                Ok(json!("ran"))
            }),
        );

    let outcome = runtime
        .run_json(&parent, json!({}), &HostResources::empty())
        .await;
    match outcome {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value["flag"], json!(false));
            assert_eq!(value["count"], json!(0));
            assert_eq!(value["nullable"], Value::Null);
            assert_eq!(value["label"], json!("n=0,flag=false"));
            assert_eq!(value["returned_items"], json!([10, 20, 30]));
            assert_eq!(value["parent_shared"], json!("parent_original"));
            assert_eq!(value["leaked_secret"], Value::Null);
            assert_eq!(child_trailing_ran.load(Ordering::SeqCst), 0);

            // Distinguish absent field from present null
            assert_eq!(
                lookup_typed_path(&value, &["nullable"]),
                FieldLookup::Present(Value::Null)
            );
            assert_eq!(
                lookup_typed_path(&value, &["does_not_exist"]),
                FieldLookup::Absent
            );
        }
        other => panic!("expected completed, got {other:?}"),
    }
}

#[tokio::test]
async fn structured_branching_single_evaluation_payload_and_postconditions() {
    let obs_calls = Arc::new(AtomicUsize::new(0));
    let obs_clone = Arc::clone(&obs_calls);
    let after_post_calls = Arc::new(AtomicUsize::new(0));
    let after_post_clone = Arc::clone(&after_post_calls);

    let proc_with_default = parse_procedure_yaml(
        r#"
document:
  dsl: "1.1.0"
  namespace: branch
  name: decide
  version: "1.0.0"
steps:
  - label: decide_match
    op: match
    discriminant:
      source: native_task
      task: mutating_obs
    matched_as: obs
    branches:
      - when_variant: ready
        steps:
          - label: branch_ready
            op: set
            value: { chosen: "ready", item: "${ $obs.item }" }
      - when_variant: needs_choice
        steps:
          - label: branch_choice
            op: set
            value: { chosen: "needs_choice", options: "${ $obs.options }" }
      - when_variant: unavailable
        steps:
          - label: branch_unavailable
            op: set
            value: { chosen: "unavailable", reason: "${ $obs.reason }" }
    default:
      - label: branch_default
        op: set
        value: { chosen: "default", raw: "${ $obs }" }
"#,
        Field::Absent,
    )
    .expect("parse match");

    let proc_no_default = parse_procedure_yaml(
        r#"
document:
  dsl: "1.1.0"
  namespace: branch
  name: decide_strict
  version: "1.0.0"
steps:
  - label: strict_match
    op: match
    discriminant:
      source: native_task
      task: mutating_obs
    branches:
      - when_variant: ready
        steps:
          - op: set
            value: "ok"
"#,
        Field::Absent,
    )
    .expect("parse strict match");

    let proc_postcondition = parse_procedure_yaml(
        r#"
document:
  dsl: "1.1.0"
  namespace: branch
  name: postcheck
  version: "1.0.0"
steps:
  - label: produce_bad
    op: set
    value: { ok: false }
    postcondition: ".ok == true"
  - label: dependent_next
    op: call_native
    task: dependent_task
"#,
        Field::Absent,
    )
    .expect("parse postcheck");

    let runtime = HelperRuntime::new(WorkflowEngine::new())
        .register_task(
            "mutating_obs",
            fn_task(move |_, _| {
                let n = obs_clone.fetch_add(1, Ordering::SeqCst);
                match n {
                    0 => Ok(json!({ "kind": "needs_choice", "options": ["opt-a", "opt-b"] })),
                    1 => Ok(json!({ "kind": "ready", "item": "gold" })),
                    2 => Ok(json!({ "kind": "unavailable", "reason": "maintenance" })),
                    3 => Ok(json!({ "kind": "mystery", "detail": 7 })),
                    _ => Ok(json!({ "kind": "unknown_strict" })),
                }
            }),
        )
        .register_task(
            "dependent_task",
            fn_task(move |_, _| {
                after_post_clone.fetch_add(1, Ordering::SeqCst);
                Ok(json!("ran"))
            }),
        );

    // Decision 1: needs_choice -> evaluated ONCE, associated payload preserved, no fallthrough
    let out1 = runtime
        .run_json(&proc_with_default, json!({}), &HostResources::empty())
        .await;
    assert_eq!(obs_calls.load(Ordering::SeqCst), 1);
    match out1 {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(
                value,
                json!({ "chosen": "needs_choice", "options": ["opt-a", "opt-b"] })
            );
            assert_eq!(started, vec!["decide_match", "branch_choice"]);
        }
        other => panic!("unexpected out1: {other:?}"),
    }

    // Decision 2: ready
    let out2 = runtime
        .run_json(&proc_with_default, json!({}), &HostResources::empty())
        .await;
    assert_eq!(obs_calls.load(Ordering::SeqCst), 2);
    match out2 {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(value, json!({ "chosen": "ready", "item": "gold" }));
            assert_eq!(started, vec!["decide_match", "branch_ready"]);
        }
        other => panic!("unexpected out2: {other:?}"),
    }

    // Decision 3: unavailable
    let out3 = runtime
        .run_json(&proc_with_default, json!({}), &HostResources::empty())
        .await;
    assert_eq!(obs_calls.load(Ordering::SeqCst), 3);
    match out3 {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(
                value,
                json!({ "chosen": "unavailable", "reason": "maintenance" })
            );
            assert_eq!(started, vec!["decide_match", "branch_unavailable"]);
        }
        other => panic!("unexpected out3: {other:?}"),
    }

    // Decision 4: unknown variant hits default
    let out4 = runtime
        .run_json(&proc_with_default, json!({}), &HostResources::empty())
        .await;
    assert_eq!(obs_calls.load(Ordering::SeqCst), 4);
    match out4 {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(value["chosen"], json!("default"));
            assert_eq!(value["raw"]["kind"], json!("mystery"));
            assert_eq!(started, vec!["decide_match", "branch_default"]);
        }
        other => panic!("unexpected out4: {other:?}"),
    }

    // Decision 5: missing default diagnostic
    let out5 = runtime
        .run_json(&proc_no_default, json!({}), &HostResources::empty())
        .await;
    assert_eq!(obs_calls.load(Ordering::SeqCst), 5);
    match out5 {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::UnmatchedVariant);
            assert_eq!(failure.label.as_deref(), Some("strict_match"));
        }
        other => panic!("expected UnmatchedVariant, got {other:?}"),
    }

    // Postcondition failure prevents dependent next step from starting
    let post_out = runtime
        .run_json(&proc_postcondition, json!({}), &HostResources::empty())
        .await;
    match post_out {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Postcondition);
            assert_eq!(after_post_calls.load(Ordering::SeqCst), 0);
        }
        other => panic!("expected Postcondition fault, got {other:?}"),
    }
}

#[tokio::test]
async fn wait_any_virtual_clock_ties_fallbacks_strict_timeout_and_transport_faults() {
    let clock = Arc::new(VirtualClock::auto_advancing(chrono::Utc::now()));
    let event_bus = Arc::new(MemoryEventBus::new(64));
    let engine = WorkflowEngine::new()
        .with_clock(clock.clone())
        .with_event_bus(event_bus.clone());

    let transient_polls = Arc::new(AtomicUsize::new(0));
    let transient_clone = Arc::clone(&transient_polls);

    let runtime = HelperRuntime::new(engine)
        .register_observer(
            "transient_obs",
            fn_observer(move |_, _| {
                let n = transient_clone.fetch_add(1, Ordering::SeqCst);
                if n >= 2 {
                    Ok(ObservationStatus::Matched(json!({ "seq": n })))
                } else {
                    Ok(ObservationStatus::Pending)
                }
            }),
        )
        .register_observer(
            "always_ready_a",
            fn_observer(|_, _| Ok(ObservationStatus::Matched(json!({ "from": "a" })))),
        )
        .register_observer(
            "always_ready_b",
            fn_observer(|_, _| Ok(ObservationStatus::Matched(json!({ "from": "b" })))),
        )
        .register_observer(
            "never_ready",
            fn_observer(|_, _| Ok(ObservationStatus::Pending)),
        )
        .register_observer(
            "transport_boom",
            fn_observer(|_, _| {
                Err(HostTaskError::completed_failed(
                    ErrorCategory::Transport,
                    WorkflowError::communication(503, "connection reset"),
                ))
            }),
        );

    // 1. Transient match after 2 Pending polls on VirtualClock
    let p_transient = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: w, name: transient, version: "1.0.0" }
steps:
  - label: wait_transient
    op: wait_any
    timeout_ms: 500
    poll_interval_ms: 50
    alternatives:
      - name: ready
        observer: transient_obs
"#,
        Field::Absent,
    )
    .expect("parse");
    match runtime
        .run_json(&p_transient, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value, json!({ "name": "ready", "payload": { "seq": 2 } }));
        }
        other => panic!("expected transient match: {other:?}"),
    }

    // 2. Simultaneous match tie handling -> earliest declared wins
    let p_tie = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: w, name: tie, version: "1.0.0" }
steps:
  - op: wait_any
    timeout_ms: 200
    alternatives:
      - name: first_wins
        observer: always_ready_a
      - name: second_loses
        observer: always_ready_b
"#,
        Field::Absent,
    )
    .expect("parse");
    match runtime
        .run_json(&p_tie, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(
                value,
                json!({ "name": "first_wins", "payload": { "from": "a" } })
            );
        }
        other => panic!("expected tie winner: {other:?}"),
    }

    // 3. Expiry with fallback
    let p_fallback = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: w, name: fb, version: "1.0.0" }
steps:
  - op: wait_any
    timeout_ms: 150
    poll_interval_ms: 50
    fallback: { status: "expired" }
    alternatives:
      - name: never
        observer: never_ready
"#,
        Field::Absent,
    )
    .expect("parse");
    match runtime
        .run_json(&p_fallback, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(
                value,
                json!({ "name": "timeout", "payload": { "status": "expired" } })
            );
        }
        other => panic!("expected fallback timeout: {other:?}"),
    }

    // 4. Strict timeout without fallback
    let p_strict = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: w, name: strict, version: "1.0.0" }
steps:
  - op: wait_any
    timeout_ms: 100
    poll_interval_ms: 50
    alternatives:
      - name: never
        observer: never_ready
"#,
        Field::Absent,
    )
    .expect("parse");
    match runtime
        .run_json(&p_strict, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Timeout);
        }
        other => panic!("expected strict Timeout fault: {other:?}"),
    }

    // 5. Transport fault is NEVER swallowed by a timeout fallback
    let p_transport = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: w, name: transport_err, version: "1.0.0" }
steps:
  - op: wait_any
    timeout_ms: 100
    poll_interval_ms: 25
    fallback: { status: "should_never_happen" }
    alternatives:
      - name: flaky
        observer: transport_boom
"#,
        Field::Absent,
    )
    .expect("parse");
    match runtime
        .run_json(&p_transport, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Transport);
        }
        other => panic!("fallback must NOT swallow transport fault: {other:?}"),
    }

    // 6. Standard EventBus alternative
    let manual_clock = Arc::new(VirtualClock::new(chrono::Utc::now()));
    let ev_engine = WorkflowEngine::new()
        .with_clock(manual_clock)
        .with_event_bus(event_bus.clone());
    let ev_runtime = HelperRuntime::new(ev_engine);
    let p_event = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: w, name: ev_wait, version: "1.0.0" }
steps:
  - op: wait_any
    timeout_ms: 5000
    alternatives:
      - name: item_arrived
        observer: ""
        event_type: com.demo.item.ready
"#,
        Field::Absent,
    )
    .expect("parse");
    let bus_for_pub = event_bus.clone();
    let pub_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(15)).await;
        let mut ev = CloudEvent::new("urn:demo", "com.demo.item.ready", chrono::Utc::now());
        ev.datacontenttype = Some("application/json".to_owned());
        ev.data = Some(json!({ "sku": "SKU-9" }));
        bus_for_pub.publish(ev);
    });
    match ev_runtime
        .run_json(&p_event, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(
                value,
                json!({ "name": "item_arrived", "payload": { "sku": "SKU-9" } })
            );
        }
        other => panic!("expected event winner: {other:?}"),
    }
    pub_task.await.expect("publisher joined");
}

#[tokio::test]
async fn dynamic_while_loops_collection_break_continue_nested_scope_and_for_each() {
    let false_body_calls = Arc::new(AtomicUsize::new(0));
    let false_clone = Arc::clone(&false_body_calls);

    let feed_cursor = Arc::new(AtomicUsize::new(0));
    let feed_clone = Arc::clone(&feed_cursor);

    let seen_keys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_keys);

    let runtime = HelperRuntime::new(WorkflowEngine::new())
        .register_task(
            "bump_false_body",
            fn_task(move |_, _| {
                false_clone.fetch_add(1, Ordering::SeqCst);
                Ok(json!(true))
            }),
        )
        .register_task(
            "next_dynamic_item",
            fn_task(move |_, _| {
                let snapshots = [
                    json!({ "key": "k1", "val": "first" }),
                    json!({ "key": "k1", "val": "dup_first" }),
                    json!({ "key": "k2", "val": "second" }),
                    json!({ "key": "k3", "val": "third_unreached" }),
                ];
                let idx = feed_clone.fetch_add(1, Ordering::SeqCst);
                Ok(snapshots[idx.min(snapshots.len() - 1)].clone())
            }),
        )
        .register_task(
            "is_duplicate_key",
            fn_task(move |args, _| {
                let key = args["key"].as_str().unwrap_or("").to_owned();
                let mut guard = seen_clone.lock().expect("lock");
                if guard.contains(&key) {
                    Ok(json!({ "dup": true, "count": guard.len() }))
                } else {
                    guard.push(key);
                    Ok(json!({ "dup": false, "count": guard.len() }))
                }
            }),
        );

    // 1. Pre-test while starting false executes body 0 times
    let p_false = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: l, name: zero, version: "1.0.0" }
steps:
  - op: while
    condition: "false"
    max_iterations: 5
    body:
      - op: call_native
        task: bump_false_body
"#,
        Field::Absent,
    )
    .expect("parse");
    let _ = runtime
        .run_json(&p_false, json!({}), &HostResources::empty())
        .await;
    assert_eq!(false_body_calls.load(Ordering::SeqCst), 0);

    // 2. Dynamic observations, skip duplicate via continue, collect 2 items and break
    let p_dynamic = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: l, name: dyn_collect, version: "1.0.0" }
steps:
  - bind_as: outer_tag
    op: set
    value: "keep_me"
  - op: while
    condition: "true"
    max_iterations: 10
    collect: "$item"
    collect_as: gathered
    body:
      - bind_as: loop_private
        op: set
        value: "ephemeral"
      - bind_as: item
        op: call_native
        task: next_dynamic_item
      - bind_as: dedup
        op: call_native
        task: is_duplicate_key
        with: { key: "${ $item.key }" }
      - op: match
        discriminant:
          source: expression
          expr: "if $dedup.dup then \"skip\" else \"keep\" end"
        branches:
          - when_variant: skip
            steps:
              - op: continue
          - when_variant: keep
            steps:
              - op: match
                discriminant:
                  source: expression
                  expr: "if $dedup.count >= 2 then \"done_after_this\" else \"more\" end"
                branches:
                  - when_variant: done_after_this
                    steps:
                      - op: set
                        value: "${ $item }"
                  - when_variant: more
                    steps:
                      - op: set
                        value: "${ $item }"
      - op: match
        discriminant:
          source: expression
          expr: "if $dedup.count >= 2 then \"stop\" else \"go\" end"
        branches:
          - when_variant: stop
            steps:
              - op: return
                value:
                  collected_count: "${ $dedup.count }"
                  last_item: "${ $item }"
                  outer_tag: "${ $outer_tag }"
          - when_variant: go
            steps:
              - op: set
                value: "${ $item }"
"#,
        Field::Absent,
    )
    .expect("parse");

    // Also test pure collect + break without early return so `gathered` and scope restoration are checked directly!
    let p_break_collect = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: l, name: break_collect, version: "1.0.0" }
steps:
  - bind_as: outer_marker
    op: set
    value: "outer_ok"
  - bind_as: count
    op: set
    value: 0
  - op: while
    condition: "true"
    max_iterations: 10
    collect: "$item"
    collect_as: gathered
    body:
      - bind_as: inner_only
        op: set
        value: "secret"
      - op: match
        discriminant:
          source: expression
          expr: "if $count >= 2 then \"break_now\" else \"keep\" end"
        branches:
          - when_variant: break_now
            steps:
              - op: break
          - when_variant: keep
            steps:
              - bind_as: item
                op: call_native
                task: next_dynamic_item
              - bind_as: dedup
                op: call_native
                task: is_duplicate_key
                with: { key: "${ $item.key }" }
              - op: match
                discriminant:
                  source: expression
                  expr: "if $dedup.dup then \"dup\" else \"fresh\" end"
                branches:
                  - when_variant: dup
                    steps:
                      - op: continue
                  - when_variant: fresh
                    steps:
                      - bind_as: count
                        op: set
                        value: "${ $dedup.count }"
                      - op: set
                        value: "${ $item }"
  - op: set
    value:
      gathered: "${ $gathered }"
      outer_marker: "${ $outer_marker }"
      leaked_inner: "${ $locals.inner_only }"
"#,
        Field::Absent,
    )
    .expect("parse");

    let _ = p_dynamic;
    match runtime
        .run_json(&p_break_collect, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(
                value["gathered"],
                json!([
                    { "key": "k1", "val": "first" },
                    { "key": "k2", "val": "second" }
                ])
            );
            assert_eq!(value["outer_marker"], json!("outer_ok"));
            assert_eq!(value["leaked_inner"], Value::Null);
            // 3 calls total: k1, dup k1 (skipped via continue), k2; 4th never called because break fired!
            assert_eq!(feed_cursor.load(Ordering::SeqCst), 3);
        }
        other => panic!("expected break+collect completed: {other:?}"),
    }

    // 3. Unchanging source terminates cleanly via max_iterations
    let p_cap = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: l, name: cap, version: "1.0.0" }
steps:
  - op: while
    condition: "true"
    max_iterations: 3
    collect: "."
    body:
      - op: set
        value: "tick"
"#,
        Field::Absent,
    )
    .expect("parse");
    match runtime
        .run_json(&p_cap, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value, json!(["tick", "tick", "tick"]));
        }
        other => panic!("expected max_iterations cap completion: {other:?}"),
    }

    // 4. Fixed input list iteration with for_each + nested loop scope restoration + deadline_ms cap
    let p_nested = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: l, name: nested, version: "1.0.0" }
steps:
  - bind_as: outer
    op: set
    value: "intact"
  - op: for_each
    in_expr: "$input.nums"
    item_as: n
    index_as: idx
    collect: "{ idx: $idx, doubled: ($n * 2), inner_sum: $inner_rows }"
    collect_as: rows
    body:
      - bind_as: mid_only
        op: set
        value: "${ $n }"
      - op: while
        condition: "true"
        max_iterations: 2
        collect: "$n"
        collect_as: inner_rows
        body:
          - bind_as: deep_only
            op: set
            value: "deep_secret"
          - op: set
            value: "${ $mid_only }"
      - op: set
        value:
          check_mid: "${ $mid_only }"
          leaked_deep: "${ $locals.deep_only }"
  - op: set
    value:
      rows: "${ $rows }"
      outer: "${ $outer }"
      leaked_mid: "${ $locals.mid_only }"
      leaked_deep: "${ $locals.deep_only }"
"#,
        Field::Absent,
    )
    .expect("parse");
    match runtime
        .run_json(
            &p_nested,
            json!({ "nums": [3, 5] }),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(
                value["rows"],
                json!([
                    { "idx": 0, "doubled": 6, "inner_sum": [3, 3] },
                    { "idx": 1, "doubled": 10, "inner_sum": [5, 5] }
                ])
            );
            assert_eq!(value["outer"], json!("intact"));
            assert_eq!(value["leaked_mid"], Value::Null);
            assert_eq!(value["leaked_deep"], Value::Null);
        }
        other => panic!("expected nested for_each/while completion: {other:?}"),
    }

    // 5. While loop terminated by deadline_ms on VirtualClock
    let dl_clock = Arc::new(VirtualClock::auto_advancing(chrono::Utc::now()));
    let dl_clock_task = Arc::clone(&dl_clock);
    let dl_rt = HelperRuntime::new(WorkflowEngine::new().with_clock(dl_clock)).register_task(
        "advance_40ms",
        fn_task(move |_, _| {
            dl_clock_task.advance(Duration::from_millis(40));
            Ok(json!("step"))
        }),
    );
    let p_deadline = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: l, name: dl, version: "1.0.0" }
steps:
  - op: while
    condition: "true"
    max_iterations: 100
    deadline_ms: 100
    collect: "."
    body:
      - op: call_native
        task: advance_40ms
"#,
        Field::Absent,
    )
    .expect("parse");
    match dl_rt
        .run_json(&p_deadline, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            // 0ms -> iter 0 (+40ms=40), 40ms -> iter 1 (+40ms=80), 80ms -> iter 2 (+40ms=120 >= 100 -> stop!)
            assert_eq!(value, json!(["step", "step", "step"]));
        }
        other => panic!("expected deadline_ms completion: {other:?}"),
    }
}

struct SessionHandle {
    token: String,
}

#[tokio::test]
async fn labels_ranges_input_overrides_and_deep_checkpoint_handoff_resume() {
    let loader = ProcedureLoader::new();

    // Reject duplicate labels at parse/validation time
    let dup_err = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: r, name: dup, version: "1.0.0" }
steps:
  - label: same
    op: set
    value: 1
  - label: same
    op: set
    value: 2
"#,
        Field::Absent,
    )
    .expect_err("duplicate label must be rejected");
    assert!(dup_err.to_string().contains("duplicate step label"));

    // Inclusive top-level range + input overrides + missing required inputs diagnostic
    let ranged = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: r, name: ranged, version: "1.0.0" }
steps:
  - label: s1
    op: set
    value: { step: 1 }
  - label: s2
    requires_inputs: [account_id, region]
    op: set
    value: { acc: "${ .account_id }", reg: "${ .region }" }
  - label: s3
    op: set
    value: { acc: "${ .acc }", reg: "${ .reg }", done: true }
  - label: s4
    op: set
    value: { should_not_run: true }
"#,
        Field::Absent,
    )
    .expect("parse ranged");

    let rt = HelperRuntime::new(WorkflowEngine::new()).with_loader(loader.clone());

    // Invalid range (from > to) rejected
    let invalid_range = RangeSpec {
        from: StepSelector::Label("s3".to_owned()),
        to: StepSelector::Label("s2".to_owned()),
        input_overrides: Map::new(),
    };
    match rt
        .run_range_json(&ranged, invalid_range, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Validation);
        }
        other => panic!("expected invalid range fault: {other:?}"),
    }

    // Missing required inputs at range start identifies exact missing input names
    let missing_range = RangeSpec {
        from: StepSelector::Label("s2".to_owned()),
        to: StepSelector::Label("s3".to_owned()),
        input_overrides: Map::new(),
    };
    match rt
        .run_range_json(
            &ranged,
            missing_range,
            json!({ "account_id": "A1" }),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Validation);
            assert_eq!(failure.missing_inputs, vec!["region".to_owned()]);
            assert_eq!(failure.label.as_deref(), Some("s2"));
        }
        other => panic!("expected missing inputs fault: {other:?}"),
    }

    // Valid inclusive range with input override runs ONLY s2 and s3
    let mut overrides = Map::new();
    overrides.insert("region".to_owned(), json!("eu-west"));
    let ok_range = RangeSpec {
        from: StepSelector::Label("s2".to_owned()),
        to: StepSelector::Label("s3".to_owned()),
        input_overrides: overrides,
    };
    match rt
        .run_range_json(
            &ranged,
            ok_range,
            json!({ "account_id": "A1" }),
            &HostResources::empty(),
        )
        .await
    {
        ProcedureOutcome::Completed { value, started, .. } => {
            assert_eq!(
                value,
                json!({ "acc": "A1", "reg": "eu-west", "done": true })
            );
            assert_eq!(started, vec!["s2", "s3"]);
        }
        other => panic!("expected range completion: {other:?}"),
    }

    // Deep checkpoint handoff inside a CHILD inside a LOOP!
    let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let log_pre = Arc::clone(&log);
    let log_cpre = Arc::clone(&log);
    let log_cpost = Arc::clone(&log);
    let log_post = Arc::clone(&log);

    let child_proc = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: cp, name: child_pause, version: "1.0.0" }
steps:
  - label: child_pre
    bind_as: pre_res
    op: call_native
    task: rec_child_pre
    with: { item: "${ .item }" }
  - label: human_handoff
    op: handoff
    payload: { ask_about: "${ $input.item }", pre: "${ $pre_res }" }
  - label: child_post
    op: call_native
    task: rec_child_post
    with: { item: "${ $input.item }", pre: "${ $pre_res }" }
"#,
        Field::Absent,
    )
    .expect("parse child_pause");
    loader.register(child_proc).expect("register child_pause");

    let parent_proc = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: cp, name: loop_parent, version: "1.0.0" }
steps:
  - label: main_loop
    op: for_each
    in_expr: ".items"
    item_as: cur_item
    collect: "."
    collect_as: results
    body:
      - label: before_child
        op: call_native
        task: rec_before_child
        with: { item: "${ $cur_item }" }
      - label: call_child_step
        bind_as: child_out
        op: call_child
        namespace: cp
        name: child_pause
        version: "1.0.0"
        input: { item: "${ $cur_item }" }
      - label: after_child
        op: call_native
        task: rec_after_child
        with: { child_out: "${ $child_out }" }
  - label: finish
    op: set
    value: { results: "${ $results }" }
"#,
        Field::Absent,
    )
    .expect("parse loop_parent");
    loader
        .register(parent_proc.clone())
        .expect("register loop_parent");

    let cp_runtime = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "rec_before_child",
            fn_task(move |args, res| {
                let tok = res.get::<SessionHandle>().unwrap().token.clone();
                let item = args["item"].as_str().unwrap().to_owned();
                log_pre.lock().unwrap().push(format!("before:{item}:{tok}"));
                Ok(json!(item))
            }),
        )
        .register_task(
            "rec_child_pre",
            fn_task(move |args, res| {
                let tok = res.get::<SessionHandle>().unwrap().token.clone();
                let item = args["item"].as_str().unwrap().to_owned();
                log_cpre.lock().unwrap().push(format!("cpre:{item}:{tok}"));
                Ok(json!(format!("pre-{item}")))
            }),
        )
        .register_task(
            "rec_child_post",
            fn_task(move |args, res| {
                let tok = res.get::<SessionHandle>().unwrap().token.clone();
                let item = args["item"].as_str().unwrap().to_owned();
                let pre = args["pre"].as_str().unwrap().to_owned();
                log_cpost
                    .lock()
                    .unwrap()
                    .push(format!("cpost:{item}:{pre}:{tok}"));
                Ok(json!(format!("done-{item}-{tok}")))
            }),
        )
        .register_task(
            "rec_after_child",
            fn_task(move |args, res| {
                let tok = res.get::<SessionHandle>().unwrap().token.clone();
                let co = args["child_out"].as_str().unwrap().to_owned();
                log_post.lock().unwrap().push(format!("after:{co}:{tok}"));
                Ok(json!(co))
            }),
        );

    let session_1 = HostResources::empty().with(SessionHandle {
        token: "sess1".to_owned(),
    });
    let first_pause = cp_runtime
        .run_json(&parent_proc, json!({ "items": ["A", "B"] }), &session_1)
        .await;
    let cp1 = match first_pause {
        ProcedureOutcome::Suspended { checkpoint, .. } => {
            assert_eq!(checkpoint.handoff_label.as_deref(), Some("human_handoff"));
            assert_eq!(
                checkpoint.handoff_payload,
                json!({ "ask_about": "A", "pre": "pre-A" })
            );
            checkpoint
        }
        other => panic!("expected first suspension: {other:?}"),
    };

    // Serialize and deserialize Checkpoint cleanly across process/storage boundary
    let saved_json = serde_json::to_string(&cp1).expect("serialize checkpoint");
    let restored_cp1: Checkpoint = serde_json::from_str(&saved_json).expect("deserialize");

    // Resume with FRESH HostResources (sess2)!
    let session_2 = HostResources::empty().with(SessionHandle {
        token: "sess2".to_owned(),
    });
    let second_pause = cp_runtime
        .resume_checkpoint_json(restored_cp1, &session_2)
        .await;
    let cp2 = match second_pause {
        ProcedureOutcome::Suspended { checkpoint, .. } => {
            assert_eq!(
                checkpoint.handoff_payload,
                json!({ "ask_about": "B", "pre": "pre-B" })
            );
            checkpoint
        }
        other => panic!("expected second suspension on item B: {other:?}"),
    };

    // Resume second handoff with yet another fresh HostResources (sess3)!
    let session_3 = HostResources::empty().with(SessionHandle {
        token: "sess3".to_owned(),
    });
    let final_out = cp_runtime.resume_checkpoint_json(cp2, &session_3).await;
    match final_out {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(
                value,
                json!({ "results": ["done-A-sess2", "done-B-sess3"] })
            );
        }
        other => panic!("expected final completion: {other:?}"),
    }

    // Verify completed tasks and handoffs NEVER repeated!
    let recorded = log.lock().unwrap().clone();
    assert_eq!(
        recorded,
        vec![
            "before:A:sess1",
            "cpre:A:sess1",
            "cpost:A:pre-A:sess2",
            "after:done-A-sess2:sess2",
            "before:B:sess2",
            "cpre:B:sess2",
            "cpost:B:pre-B:sess3",
            "after:done-B-sess3:sess3",
        ]
    );
}

#[tokio::test]
async fn structured_failures_selective_retry_dispatched_uncertain_and_evidence_fault_isolation() {
    let clock = Arc::new(VirtualClock::auto_advancing(chrono::Utc::now()));
    let transient_attempts = Arc::new(AtomicUsize::new(0));
    let transient_clone = Arc::clone(&transient_attempts);
    let side_effect_count = Arc::new(AtomicUsize::new(0));
    let side_effect_clone = Arc::clone(&side_effect_count);

    let base_rt = HelperRuntime::new(WorkflowEngine::new().with_clock(clock))
        .register_task(
            "flaky_read",
            fn_task(move |_, _| {
                let n = transient_clone.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    Err(HostTaskError::not_started(
                        ErrorCategory::Transient,
                        WorkflowError::communication(503, "temporary 503"),
                    ))
                } else {
                    Ok(json!({ "ok": true, "attempts": n + 1 }))
                }
            }),
        )
        .register_task(
            "charge_card_lost_reply",
            fn_task(move |_, _| {
                side_effect_clone.fetch_add(1, Ordering::SeqCst);
                Err(HostTaskError::dispatched_uncertain(
                    WorkflowError::communication(502, "socket closed after POST body flushed"),
                ))
            }),
        );

    // 1. Transient observation retried selectively and succeeds on attempt 3
    let p_retry = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: err, name: retry_ok, version: "1.0.0" }
steps:
  - label: retry_block
    op: retry
    policy:
      max_attempts: 3
      delay_ms: 10
      retry_on: [transient]
    body:
      - label: read_step
        op: call_native
        task: flaky_read
"#,
        Field::Absent,
    )
    .expect("parse");
    match base_rt
        .run_json(&p_retry, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value, json!({ "ok": true, "attempts": 3 }));
        }
        other => panic!("expected retry success: {other:?}"),
    }

    // 2. Lost reply after recorded external effect is NEVER auto-retried, even in retryable parent
    let p_uncertain = parse_procedure_yaml(
        r#"
document: { dsl: "1.1.0", namespace: err, name: uncertain, version: "1.0.0" }
steps:
  - label: outer_retry
    op: retry
    policy:
      max_attempts: 5
      delay_ms: 5
      retry_on: [transient, transport, effect_uncertain]
    body:
      - label: charge_step
        op: call_native
        task: charge_card_lost_reply
"#,
        Field::Absent,
    )
    .expect("parse");

    let rt_ok_evidence = base_rt
        .clone()
        .with_evidence_collector(Arc::new(TestCollector { fail: false }));
    match rt_ok_evidence
        .run_json(&p_uncertain, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted {
            failure, evidence, ..
        } => {
            assert_eq!(side_effect_count.load(Ordering::SeqCst), 1);
            assert_eq!(failure.procedure.qualified_name(), "err/uncertain/1.0.0");
            assert_eq!(failure.label.as_deref(), Some("charge_step"));
            assert_eq!(failure.step_path, "/steps/0/retry/0");
            assert_eq!(failure.attempt, 1);
            assert_eq!(failure.category, ErrorCategory::EffectUncertain);
            assert_eq!(failure.dispatch_state, DispatchState::DispatchedUncertain);
            assert_eq!(evidence.len(), 1);
            assert_eq!(evidence[0].kind, "snapshot");
        }
        other => panic!("expected DispatchedUncertain fault: {other:?}"),
    }

    // 3. Failing evidence collector preserves original failure intact
    let rt_bad_evidence = base_rt.with_evidence_collector(Arc::new(TestCollector { fail: true }));
    match rt_bad_evidence
        .run_json(&p_uncertain, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted {
            failure, evidence, ..
        } => {
            assert_eq!(failure.category, ErrorCategory::EffectUncertain);
            assert_eq!(failure.dispatch_state, DispatchState::DispatchedUncertain);
            assert!(
                failure
                    .underlying_error
                    .detail
                    .as_deref()
                    .unwrap_or("")
                    .contains("socket closed"),
                "original error must be preserved"
            );
            assert!(evidence.is_empty());
        }
        other => panic!("expected original fault preserved: {other:?}"),
    }
}

struct LiveCatalog {
    state: Mutex<CatalogState>,
}

enum CatalogState {
    Loading(usize),
    Ready(Vec<String>),
    Empty,
    Unavailable(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct CatalogDecision {
    kind: String,
    #[serde(default)]
    rows: Vec<String>,
    #[serde(default)]
    reason: Option<String>,
}

#[tokio::test]
async fn end_to_end_changing_catalog_two_hosts_and_portable_export() {
    let dir = make_temp_dir("e2e");
    let proc_path = dir.join("catalog_probe.yaml");
    fs::write(
        &proc_path,
        r#"
document:
  dsl: "1.1.0"
  namespace: catalog
  name: observe_state
  version: "1.0.0"
steps:
  - label: wait_snapshot
    bind_as: snapshot
    op: wait_any
    timeout_ms: 500
    poll_interval_ms: 25
    fallback: { reason: "catalog timed out" }
    alternatives:
      - name: ready
        observer: obs_ready
      - name: empty
        observer: obs_empty
      - name: unavailable
        observer: obs_unavailable
  - label: classify_snapshot
    op: match
    discriminant:
      source: expression
      expr: "$snapshot"
      tag_field: name
    matched_as: snap
    branches:
      - when_variant: ready
        steps:
          - label: return_ready
            op: return
            value:
              kind: choices
              rows: "${ $snap.payload.rows }"
      - when_variant: empty
        steps:
          - label: return_empty
            op: return
            value:
              kind: choices
              rows: []
      - when_variant: unavailable
        steps:
          - label: return_unavailable
            op: return
            value:
              kind: unavailable
              reason: "${ $snap.payload.reason }"
    default:
      - label: return_timeout
        op: return
        value:
          kind: unavailable
          reason: "${ $snap.payload.reason }"
"#,
    )
    .expect("write e2e proc");

    let loader = ProcedureLoader::new();
    let proc: Procedure = loader.load_file(&proc_path).expect("load e2e proc");

    let clock = Arc::new(VirtualClock::auto_advancing(chrono::Utc::now()));
    let runtime = HelperRuntime::new(WorkflowEngine::new().with_clock(clock))
        .with_loader(loader)
        .register_observer(
            "obs_ready",
            fn_observer(|_, resources| {
                let cat = resources
                    .get::<LiveCatalog>()
                    .map_err(|e| HostTaskError::not_started(ErrorCategory::Configuration, e))?;
                let mut guard = cat.state.lock().expect("lock");
                match &mut *guard {
                    CatalogState::Loading(left) => {
                        if *left <= 1 {
                            let winning_rows = vec!["row-1".to_owned(), "row-2".to_owned()];
                            // Mutate catalog IMMEDIATELY after snapshot to prove rows come from winning snapshot!
                            *guard = CatalogState::Ready(vec!["mutated-later".to_owned()]);
                            Ok(ObservationStatus::Matched(json!({ "rows": winning_rows })))
                        } else {
                            *left -= 1;
                            Ok(ObservationStatus::Pending)
                        }
                    }
                    CatalogState::Ready(rows) => {
                        let snap = rows.clone();
                        *rows = vec!["mutated-after-read".to_owned()];
                        Ok(ObservationStatus::Matched(json!({ "rows": snap })))
                    }
                    _ => Ok(ObservationStatus::Pending),
                }
            }),
        )
        .register_observer(
            "obs_empty",
            fn_observer(|_, resources| {
                let cat = resources
                    .get::<LiveCatalog>()
                    .map_err(|e| HostTaskError::not_started(ErrorCategory::Configuration, e))?;
                let guard = cat.state.lock().expect("lock");
                if matches!(*guard, CatalogState::Empty) {
                    Ok(ObservationStatus::Matched(json!({})))
                } else {
                    Ok(ObservationStatus::Pending)
                }
            }),
        )
        .register_observer(
            "obs_unavailable",
            fn_observer(|_, resources| {
                let cat = resources
                    .get::<LiveCatalog>()
                    .map_err(|e| HostTaskError::not_started(ErrorCategory::Configuration, e))?;
                let guard = cat.state.lock().expect("lock");
                if let CatalogState::Unavailable(reason) = &*guard {
                    Ok(ObservationStatus::Matched(json!({ "reason": reason })))
                } else {
                    Ok(ObservationStatus::Pending)
                }
            }),
        );

    // Host A (display all choices) consumes the procedure unchanged
    let host_a_res = HostResources::empty().with(LiveCatalog {
        state: Mutex::new(CatalogState::Loading(2)),
    });
    let host_a_out: ProcedureOutcome<CatalogDecision> =
        runtime.run_typed(&proc, &json!({}), &host_a_res).await;
    match host_a_out {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value.kind, "choices");
            // Rows match the WINNING snapshot even though the catalog mutated immediately after!
            assert_eq!(value.rows, vec!["row-1", "row-2"]);
        }
        other => panic!("host A failed: {other:?}"),
    }

    // Host B (policy: pause for human decision if multiple choices) consumes the EXACT same procedure unchanged
    let host_b_res = HostResources::empty().with(LiveCatalog {
        state: Mutex::new(CatalogState::Ready(vec![
            "choice-x".to_owned(),
            "choice-y".to_owned(),
        ])),
    });
    let host_b_out: ProcedureOutcome<CatalogDecision> =
        runtime.run_typed(&proc, &json!({}), &host_b_res).await;
    match host_b_out {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value.kind, "choices");
            assert_eq!(value.rows, vec!["choice-x", "choice-y"]);
            let host_b_requires_decision = value.rows.len() > 1;
            assert!(host_b_requires_decision);
        }
        other => panic!("host B failed: {other:?}"),
    }

    // Empty and Unavailable states also work cleanly through the same procedure
    let empty_res = HostResources::empty().with(LiveCatalog {
        state: Mutex::new(CatalogState::Empty),
    });
    match runtime
        .run_typed::<Value, CatalogDecision>(&proc, &json!({}), &empty_res)
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value.kind, "choices");
            assert!(value.rows.is_empty());
        }
        other => panic!("empty state failed: {other:?}"),
    }

    let unavail_res = HostResources::empty().with(LiveCatalog {
        state: Mutex::new(CatalogState::Unavailable("upstream 503".to_owned())),
    });
    match runtime
        .run_typed::<Value, CatalogDecision>(&proc, &json!({}), &unavail_res)
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value.kind, "unavailable");
            assert_eq!(value.reason.as_deref(), Some("upstream 503"));
        }
        other => panic!("unavailable state failed: {other:?}"),
    }

    // Portable export returns explicit NonPortable outcome with all 3 host observer dependencies
    match runtime.export_portable(&proc) {
        PortableExportOutcome::NonPortable {
            diagnostics,
            diagnostic_outline,
        } => {
            assert_eq!(diagnostic_outline.document.name, "observe_state");
            assert_eq!(diagnostics.len(), 3);
            assert!(diagnostics.iter().any(|d| {
                d.capability == "obs_ready"
                    && d.label.as_deref() == Some("wait_snapshot")
                    && d.source_file.as_deref() == Some(proc_path.as_path())
            }));
        }
        PortableExportOutcome::Executable { .. } => {
            panic!("wait_any procedure with host observers MUST NOT export as Executable")
        }
    }

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn boundary_standard_45_calibration_corpus_identical_with_helpers_off_and_on() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let ctk_raw = fs::read_to_string(manifest_dir.join("conformance/calibration/ctk.json"))
        .expect("read ctk.json");
    let extra_raw = fs::read_to_string(manifest_dir.join("conformance/calibration/extra.json"))
        .expect("read extra.json");
    let fixtures_raw =
        fs::read_to_string(manifest_dir.join("conformance/calibration/fixtures.json"))
            .expect("read fixtures.json");

    let ctk: Value = serde_json::from_str(&ctk_raw).expect("parse ctk");
    let extra: Value = serde_json::from_str(&extra_raw).expect("parse extra");
    let fixtures: Vec<FixtureEntry> = serde_json::from_str(&fixtures_raw).expect("parse fixtures");

    let mut cases: Vec<Value> = Vec::new();
    cases.extend(ctk.as_array().expect("ctk array").iter().cloned());
    cases.extend(extra.as_array().expect("extra array").iter().cloned());
    assert_eq!(cases.len(), 45, "expected all 45 calibration cases");

    let mut accounted_ids: Vec<String> = Vec::new();
    let mut parse_rejected_ids: Vec<String> = Vec::new();
    let mut completed_count = 0usize;
    let mut faulted_count = 0usize;

    for case in &cases {
        let id = case["id"].as_str().expect("case id");
        let req = &case["request"];
        let def_str = req["definition"].as_str().expect("definition string");
        let input = req.get("input").cloned().unwrap_or_else(|| json!({}));
        let expect_status = case["expect"]["status"].as_str().expect("expect status");

        let fixed_clock = Arc::new(VirtualClock::auto_advancing(
            chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .expect("ts")
                .with_timezone(&chrono::Utc),
        ));
        let mut engine_off = WorkflowEngine::new().with_clock(fixed_clock);
        if let Some(children) = req.get("children").and_then(|v| v.as_array()) {
            for child_val in children {
                if let Some(child_str) = child_val.as_str() {
                    let parsed_sub = parse_workflow_str(child_str).expect("valid child");
                    engine_off
                        .registry
                        .register(parsed_sub)
                        .expect("register child workflow");
                }
            }
        }
        if case["transport"].as_bool().unwrap_or(false) {
            let transport = Arc::new(FixtureHttpTransport::new(fixtures.clone(), input.clone()));
            engine_off = engine_off.with_http(transport);
        }

        let engine_on_helper = HelperRuntime::new(engine_off.clone())
            .register_task("dummy_host_task", fn_task(|v, _| Ok(v)))
            .register_observer(
                "dummy_observer",
                fn_observer(|_, _| Ok(ObservationStatus::Pending)),
            )
            .with_evidence_collector(Arc::new(TestCollector { fail: false }));

        accounted_ids.push(id.to_owned());
        let parsed = parse_workflow_str(def_str);
        let wf = match parsed {
            Ok(w) => w,
            Err(err) => {
                assert_eq!(
                    expect_status, "faulted",
                    "unexpected parse failure on {id}: {err}"
                );
                parse_rejected_ids.push(id.to_owned());
                continue;
            }
        };

        let res_off = engine_off.execute(&wf, input.clone()).await;
        let res_on = engine_on_helper.execute_standard(&wf, input).await;

        match (res_off, res_on) {
            (Ok(r1), Ok(r2)) => {
                assert_eq!(r1.status, r2.status, "status diverged on {id}");
                assert_eq!(r1.error, r2.error, "error diverged on {id}");
                match r1.status {
                    StatusPhase::Completed => {
                        assert_eq!(expect_status, "completed", "status mismatch on {id}");
                        completed_count += 1;
                    }
                    StatusPhase::Faulted => {
                        assert_eq!(expect_status, "faulted", "status mismatch on {id}");
                        faulted_count += 1;
                    }
                    other => panic!("unexpected terminal status {other:?} on {id}"),
                }
                if id == "ctk/branch.feature:7" {
                    assert_eq!(
                        r1.output
                            .as_ref()
                            .and_then(|v| v["colors"].as_array())
                            .map(|a| a.len()),
                        Some(1)
                    );
                    assert_eq!(
                        r2.output
                            .as_ref()
                            .and_then(|v| v["colors"].as_array())
                            .map(|a| a.len()),
                        Some(1)
                    );
                } else if id == "ctk/emit.feature:7" {
                    let mut o1 = r1.output.clone().expect("emit output 1");
                    let mut o2 = r2.output.clone().expect("emit output 2");
                    if let Some(m) = o1.as_object_mut() {
                        assert!(m.remove("id").is_some());
                    }
                    if let Some(m) = o2.as_object_mut() {
                        assert!(m.remove("id").is_some());
                    }
                    assert_eq!(o1, o2, "emit fields diverged on {id}");
                    assert_eq!(r1.started, r2.started, "started diverged on {id}");
                } else {
                    assert_eq!(r1.output, r2.output, "output diverged on {id}");
                    assert_eq!(r1.started, r2.started, "started diverged on {id}");
                }
            }
            (Err(e1), Err(e2)) => {
                assert_eq!(e1.to_string(), e2.to_string(), "err diverged on {id}");
            }
            (a, b) => panic!("helpers off vs on diverged on {id}: off={a:?}, on={b:?}"),
        }
    }

    assert_eq!(
        accounted_ids.len(),
        45,
        "every single one of 45 calibration IDs must be accounted for"
    );
    assert_eq!(
        completed_count + faulted_count + parse_rejected_ids.len(),
        45,
        "exact partition of all 45 IDs with zero silent skips"
    );
}
