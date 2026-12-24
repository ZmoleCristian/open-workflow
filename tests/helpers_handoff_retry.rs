use open_workflow::config::Field;
use open_workflow::error::WorkflowError;
use open_workflow::helpers::{
    Checkpoint, DispatchState, ErrorCategory, HelperFuture, HelperRuntime, HostResources,
    HostTaskError, HostTaskHandler, ProcedureLoader, ProcedureOutcome, parse_procedure_yaml,
};
use open_workflow::runtime::WorkflowEngine;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

struct TraceHandler {
    events: Arc<Mutex<Vec<String>>>,
    fail_verify_times: Arc<Mutex<usize>>,
    fail_uncertain: bool,
}

impl HostTaskHandler for TraceHandler {
    fn invoke(
        &self,
        args: Value,
        _resources: &HostResources,
    ) -> HelperFuture<'_, Result<Value, HostTaskError>> {
        let events = Arc::clone(&self.events);
        let fail_verify_times = Arc::clone(&self.fail_verify_times);
        let fail_uncertain = self.fail_uncertain;
        Box::pin(async move {
            let op = args
                .get("op")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned();
            events.lock().unwrap().push(op.clone());
            if op == "verify" {
                let mut left = fail_verify_times.lock().unwrap();
                if *left > 0 {
                    *left -= 1;
                    if fail_uncertain {
                        return Err(HostTaskError {
                            category: ErrorCategory::EffectUncertain,
                            dispatch_state: DispatchState::DispatchedUncertain,
                            error: WorkflowError::runtime("uncertain submit"),
                        });
                    }
                    return Ok(json!({ "ok": false }));
                }
                return Ok(json!({ "ok": true }));
            }
            if op == "flaky_pre" {
                let mut left = fail_verify_times.lock().unwrap();
                if *left > 0 {
                    *left -= 1;
                    return Err(HostTaskError {
                        category: ErrorCategory::Transient,
                        dispatch_state: DispatchState::CompletedFailed,
                        error: WorkflowError::runtime("transient before handoff"),
                    });
                }
            }
            Ok(json!({ "ok": true, "op": op }))
        })
    }
}

#[tokio::test]
async fn outer_retry_never_repeats_prepare_or_handoff_after_resume_postcondition_failure() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let proc_def = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: handoff-retry, name: basic, version: '1.0.0' }
steps:
  - label: outer_retry
    op: retry
    policy:
      max_attempts: 3
      delay_ms: 0
      retry_on: [postcondition, transient]
    body:
      - label: prepare
        op: call_native
        task: trace
        with: { op: prepare }
      - label: human
        op: handoff
        payload: { ask: confirm }
      - label: verify
        op: call_native
        task: trace
        with: { op: verify }
        postcondition: '.ok == true'
"#,
        Field::Absent,
    )
    .expect("parse");

    let loader = ProcedureLoader::new();
    loader.register(proc_def.clone()).expect("register");
    let rt = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "trace",
            Arc::new(TraceHandler {
                events: Arc::clone(&events),
                fail_verify_times: Arc::new(Mutex::new(5)),
                fail_uncertain: false,
            }),
        );

    let cp = match rt
        .run_json(&proc_def, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected suspended at handoff, got {other:?}"),
    };
    assert_eq!(*events.lock().unwrap(), vec!["prepare"]);

    let cp_json = serde_json::to_string(&cp).expect("serialize checkpoint");
    let restored: Checkpoint = serde_json::from_str(&cp_json).expect("deserialize checkpoint");

    match rt
        .resume_checkpoint_json(restored, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Postcondition);
            assert_eq!(failure.label.as_deref(), Some("verify"));
        }
        other => panic!("expected faulted verify without replaying handoff, got {other:?}"),
    }
    assert_eq!(
        *events.lock().unwrap(),
        vec!["prepare", "verify"],
        "prepare and handoff must execute exactly once"
    );
}

#[tokio::test]
async fn post_resume_inner_retry_still_retries_while_outer_retry_stays_sealed() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let proc_def = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: handoff-retry, name: post-inner, version: '1.0.0' }
steps:
  - label: outer_retry
    op: retry
    policy:
      max_attempts: 3
      delay_ms: 0
      retry_on: [postcondition]
    body:
      - label: prepare
        op: call_native
        task: trace
        with: { op: prepare }
      - label: human
        op: handoff
        payload: { ask: confirm }
      - label: inner_verify_retry
        op: retry
        policy:
          max_attempts: 2
          delay_ms: 0
          retry_on: [postcondition]
        body:
          - label: verify
            op: call_native
            task: trace
            with: { op: verify }
            postcondition: '.ok == true'
"#,
        Field::Absent,
    )
    .expect("parse");

    let loader = ProcedureLoader::new();
    loader.register(proc_def.clone()).expect("register");

    // Case A: inner retry started after resume succeeds on attempt 2
    let rt_ok = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader.clone())
        .register_task(
            "trace",
            Arc::new(TraceHandler {
                events: Arc::clone(&events),
                fail_verify_times: Arc::new(Mutex::new(1)),
                fail_uncertain: false,
            }),
        );
    let cp = match rt_ok
        .run_json(&proc_def, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected suspended: {other:?}"),
    };
    let cp_rt: Checkpoint = serde_json::from_str(&serde_json::to_string(&cp).unwrap()).unwrap();
    match rt_ok
        .resume_checkpoint_json(cp_rt, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => assert_eq!(value, json!({ "ok": true })),
        other => panic!("expected completed after eligible inner retry: {other:?}"),
    }
    assert_eq!(*events.lock().unwrap(), vec!["prepare", "verify", "verify"]);

    // Case B: inner retry exhausts 2 attempts, outer retry must NOT replay prepare/handoff
    events.lock().unwrap().clear();
    let rt_fail = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "trace",
            Arc::new(TraceHandler {
                events: Arc::clone(&events),
                fail_verify_times: Arc::new(Mutex::new(5)),
                fail_uncertain: false,
            }),
        );
    let cp2 = match rt_fail
        .run_json(&proc_def, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected suspended: {other:?}"),
    };
    match rt_fail
        .resume_checkpoint_json(cp2, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Postcondition);
        }
        other => panic!("expected faulted without repeating prepare: {other:?}"),
    }
    assert_eq!(*events.lock().unwrap(), vec!["prepare", "verify", "verify"]);
}

#[tokio::test]
async fn nested_enclosing_retries_and_child_handoff_never_replay_after_resume() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let child_proc = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: handoff-retry, name: child, version: '1.0.0' }
steps:
  - label: child_prepare
    op: call_native
    task: trace
    with: { op: child_prepare }
  - label: child_handoff
    op: handoff
    payload: { child: true }
  - label: child_done
    op: set
    value: { handed: true }
"#,
        Field::Absent,
    )
    .expect("parse child");

    let parent_proc = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: handoff-retry, name: parent, version: '1.0.0' }
steps:
  - label: outer
    op: retry
    policy:
      max_attempts: 3
      delay_ms: 0
      retry_on: [postcondition, transient]
    body:
      - label: inner
        op: retry
        policy:
          max_attempts: 3
          delay_ms: 0
          retry_on: [postcondition, transient]
        body:
          - label: call_sub
            op: call_child
            namespace: handoff-retry
            name: child
            version: '1.0.0'
          - label: verify
            op: call_native
            task: trace
            with: { op: verify }
            postcondition: '.ok == true'
"#,
        Field::Absent,
    )
    .expect("parse parent");

    let loader = ProcedureLoader::new();
    loader.register(child_proc).expect("register child");
    loader
        .register(parent_proc.clone())
        .expect("register parent");
    let rt = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "trace",
            Arc::new(TraceHandler {
                events: Arc::clone(&events),
                fail_verify_times: Arc::new(Mutex::new(5)),
                fail_uncertain: false,
            }),
        );

    let cp = match rt
        .run_json(&parent_proc, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected suspended in child handoff: {other:?}"),
    };
    let roundtrip: Checkpoint = serde_json::from_str(&serde_json::to_string(&cp).unwrap()).unwrap();
    match rt
        .resume_checkpoint_json(roundtrip, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.category, ErrorCategory::Postcondition);
            assert_eq!(failure.label.as_deref(), Some("verify"));
        }
        other => panic!("expected faulted without repeating child handoff: {other:?}"),
    }
    assert_eq!(*events.lock().unwrap(), vec!["child_prepare", "verify"]);
}

#[tokio::test]
async fn pre_handoff_retry_and_dispatched_uncertain_protection_preserved() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let proc_def = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: handoff-retry, name: pre-and-uncertain, version: '1.0.0' }
steps:
  - label: outer
    op: retry
    policy:
      max_attempts: 3
      delay_ms: 0
      retry_on: [transient, effect_uncertain]
    body:
      - label: flaky_pre
        op: call_native
        task: trace
        with: { op: flaky_pre }
      - label: human
        op: handoff
        payload: {}
      - label: verify
        op: call_native
        task: trace
        with: { op: verify }
"#,
        Field::Absent,
    )
    .expect("parse");

    let loader = ProcedureLoader::new();
    loader.register(proc_def.clone()).expect("register");

    // Pre-handoff transient fails once -> retries -> reaches handoff on attempt 2
    let rt = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "trace",
            Arc::new(TraceHandler {
                events: Arc::clone(&events),
                fail_verify_times: Arc::new(Mutex::new(1)),
                fail_uncertain: true,
            }),
        );
    let cp = match rt
        .run_json(&proc_def, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected suspended after pre-handoff retry: {other:?}"),
    };
    assert_eq!(*events.lock().unwrap(), vec!["flaky_pre", "flaky_pre"]);

    // Verify backwards-compatible deserialization when handoff_consumed is omitted in v1 JSON
    let mut val = serde_json::to_value(&cp).unwrap();
    if let Some(frames) = val.get_mut("frames").and_then(Value::as_array_mut) {
        for frame in frames {
            if let Some(cursors) = frame.get_mut("cursor").and_then(Value::as_array_mut) {
                for cur in cursors {
                    if let Some(rb) = cur.get_mut("RetryBlock").and_then(Value::as_object_mut) {
                        rb.remove("handoff_consumed");
                    }
                }
            }
        }
    }
    let legacy_cp: Checkpoint = serde_json::from_value(val).expect("legacy v1 checkpoint parses");
    match rt
        .resume_checkpoint_json(legacy_cp, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { .. } => {}
        other => panic!("expected completed: {other:?}"),
    }
    assert_eq!(
        *events.lock().unwrap(),
        vec!["flaky_pre", "flaky_pre", "verify"]
    );
}
