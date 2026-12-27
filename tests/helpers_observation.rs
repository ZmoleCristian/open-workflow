use chrono::Utc;
use open_workflow::clock::VirtualClock;
use open_workflow::helpers::*;
use open_workflow::runtime::WorkflowEngine;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

fn raw(steps: Value) -> Value {
    json!({"document":{"dsl":"1.1.0","namespace":"test","name":"read","version":"1.0.0"},"steps":steps})
}
fn compile(steps: Value) -> Procedure {
    let p: Procedure = serde_json::from_value(raw(steps)).unwrap();
    p.validate().unwrap();
    p
}
fn wait() -> Value {
    json!({"op":"wait_any","timeout_ms":500,"poll_interval_ms":50,"alternatives":[{"name":"old","observer":"old"}]})
}
struct Probe {
    count: AtomicUsize,
    matches: Vec<bool>,
}
fn probe(values: &[bool]) -> Arc<Probe> {
    Arc::new(Probe {
        count: AtomicUsize::new(0),
        matches: values.to_vec(),
    })
}
impl WaitObserver for Probe {
    fn poll_condition(
        &self,
        _: Value,
        _: &HostResources,
    ) -> HelperFuture<'_, Result<ObservationStatus, HostTaskError>> {
        let index = self.count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Ok(
                if *self
                    .matches
                    .get(index)
                    .unwrap_or_else(|| self.matches.last().unwrap())
                {
                    ObservationStatus::Matched(json!(index))
                } else {
                    ObservationStatus::Pending
                },
            )
        })
    }
}
fn clock() -> Arc<VirtualClock> {
    Arc::new(VirtualClock::auto_advancing(Utc::now()))
}
#[test]
fn unknown_keys_at_root_and_nested_levels_are_errors() {
    for step in [
        json!({"op":"wait_any","timeout_ms":10,"alternatives":[],"settle_ms":5}),
        json!({"op":"break","typo":1}),
        json!({"op":"return","value":2,"typo":2}),
        json!({"op":"retry","policy":{"retry_on":[],"max_attempts":2,"delay_ms":1,"typo":0},"body":[]}),
        json!({"op":"wait_any","timeout_ms":8,"alternatives":[{"name":"x","observer":"test","stable_ms":1}]}),
    ] {
        assert!(
            serde_json::from_value::<Procedure>(raw(json!([step]))).is_err(),
            "accepted {step}"
        );
    }
    let mut root = raw(json!([wait()]));
    root["typo"] = json!(true);
    assert!(serde_json::from_value::<Procedure>(root).is_err());
}
#[tokio::test]
async fn per_alternative_stability_and_first_eligible_win() {
    let c = clock();
    let rt = HelperRuntime::new(WorkflowEngine::new().with_clock(c.clone()))
        .register_observer("old", probe(&[true]))
        .register_observer("new", probe(&[false, true]));
    let mut w = wait();
    w["initial_delay_ms"] = json!(30);
    w["stable_for_ms"] = json!(150);
    w["alternatives"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"new","observer":"new","stable_for_ms":0}));
    let p = compile(json!([w]));
    let ProcedureOutcome::Completed { value, .. } =
        rt.run_json(&p, json!({}), &HostResources::empty()).await
    else {
        panic!()
    };
    assert_eq!(value, json!({"name":"new","payload":1}));
    assert_eq!(
        c.recorded_sleeps(),
        vec![Duration::from_millis(30), Duration::from_millis(50)]
    );
}
#[tokio::test]
async fn a_miss_restarts_the_window_and_the_last_payload_wins() {
    let c = clock();
    let mut w = wait();
    w["stable_for_ms"] = json!(75);
    let rt = HelperRuntime::new(WorkflowEngine::new().with_clock(c.clone()))
        .register_observer("old", probe(&[true, false, true, true, true]));
    let ProcedureOutcome::Completed { value, .. } = rt
        .run_json(&compile(json!([w])), json!({}), &HostResources::empty())
        .await
    else {
        panic!()
    };
    assert_eq!(value["payload"], 4);
    assert_eq!(
        c.recorded_sleeps().iter().sum::<Duration>(),
        Duration::from_millis(175)
    );
}
#[tokio::test]
async fn delay_is_charged_to_the_timeout_and_fallback_is_preserved() {
    let c = clock();
    let mut w = wait();
    w["initial_delay_ms"] = json!(125);
    w["fallback"] = json!("miss");
    let rt = HelperRuntime::new(WorkflowEngine::new().with_clock(c.clone()))
        .register_observer("old", probe(&[false]));
    let ProcedureOutcome::Completed { value, .. } = rt
        .run_json(&compile(json!([w])), json!({}), &HostResources::empty())
        .await
    else {
        panic!()
    };
    assert_eq!(value, json!({"name":"timeout","payload":"miss"}));
    assert_eq!(
        c.recorded_sleeps().iter().sum::<Duration>(),
        Duration::from_millis(500)
    );
}
#[tokio::test]
async fn nested_timeout_checkpoint_retries_only_the_observation() {
    let mut w = wait();
    w["checkpoint_on_error"] = json!(true);
    w["timeout_ms"] = json!(30);
    let p = compile(json!([
 {"op":"set","bind_as":"seed","value":"here"},
 {"op":"for_each","in_expr":"${ [11,22] }","item_as":"item","index_as":"idx","collect":"${ . }","collect_as":"values","body":[
 {"op":"match","discriminant":{"source":"expression","expr":"${ {kind:\"ok\"} }","tag_field":"kind"},"branches":[{"when_variant":"ok","steps":[
 {"op":"set","label":"once","value":"preserved"}, w, {"op":"set","value":"${ [$seed,$item,$idx] }"}
 ]}]}]},
 {"op":"return","value":"${ $values }"}]));
    let loader = ProcedureLoader::new();
    loader.register(p.clone()).unwrap();
    let rt = HelperRuntime::new(WorkflowEngine::new().with_clock(clock()))
        .with_loader(loader)
        .register_observer("old", probe(&[true, false, false, true]));
    let resources = HostResources::empty();
    let ProcedureOutcome::Suspended { checkpoint, .. } =
        rt.run_json(&p, json!({}), &resources).await
    else {
        panic!()
    };
    let failure = checkpoint.recovery.as_ref().unwrap();
    assert_eq!(failure.category, ErrorCategory::Timeout);
    assert_eq!(failure.iteration, Some(1));
    let cp = serde_json::from_value(serde_json::to_value(checkpoint).unwrap()).unwrap();
    let result = rt.resume_checkpoint_json(cp, &resources).await;
    let ProcedureOutcome::Completed { value, started, .. } = result else {
        panic!("{result:?}")
    };
    assert_eq!(value, json!([["here", 11, 0], ["here", 22, 1]]));
    assert_eq!(started.iter().filter(|s| *s == "once").count(), 2);
}

struct ReadBack {
    calls: AtomicUsize,
    uncertain: bool,
}
impl HostTaskHandler for ReadBack {
    fn is_observation(&self) -> bool {
        true
    }
    fn invoke(
        &self,
        args: Value,
        _: &HostResources,
    ) -> HelperFuture<'_, Result<Value, HostTaskError>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.uncertain {
                return Err(HostTaskError::dispatched_uncertain(
                    open_workflow::error::WorkflowError::runtime("no receipt"),
                ));
            }
            Ok(json!({"ok":n>0,"original":args["original"]}))
        })
    }
}

#[tokio::test]
async fn read_recovery_keeps_prior_binding_inside_child_and_seals_enclosing_retry() {
    let mut root = compile(
        json!([{"op":"retry","policy":{"max_attempts":3,"retry_on":["postcondition"],"delay_ms":1},"body":[
    {"op":"set","label":"previous","value":"before"},
    {"op":"call_child","namespace":"test","name":"read","version":"1.0.0","input":{},"bind_as":"answer"}
 ]},{"op":"return","value":"${ $answer }"}]),
    );
    root.document.name = "parent".into();
    let child = compile(json!([
       {"op":"set","bind_as":"entry","value":"before"},
       {"op":"call_native","task":"probe","with":{"original":"${ $entry }"},"bind_as":"entry","postcondition":"${ .ok }","checkpoint_on_error":true},
       {"op":"return","value":"${ $entry.original }"}
    ]));
    let loader = ProcedureLoader::new();
    loader.register(root.clone()).unwrap();
    loader.register(child).unwrap();
    let rt = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "probe",
            Arc::new(ReadBack {
                calls: AtomicUsize::new(0),
                uncertain: false,
            }),
        );
    let res = HostResources::empty();
    let state = rt.run_json(&root, json!({}), &res).await;
    let ProcedureOutcome::Suspended { checkpoint, .. } = state else {
        panic!("{state:?}")
    };
    assert_eq!(
        checkpoint.recovery.as_ref().unwrap().category,
        ErrorCategory::Postcondition
    );
    let done = rt.resume_checkpoint_json(checkpoint, &res).await;
    let ProcedureOutcome::Completed { value, started, .. } = done else {
        panic!("{done:?}")
    };
    assert_eq!(value, "before");
    assert_eq!(started.iter().filter(|s| *s == "previous").count(), 1);
}

#[tokio::test]
async fn uncertain_dispatch_never_issues_a_checkpoint() {
    let p = compile(json!([{"op":"call_native","task":"probe","checkpoint_on_error":true}]));
    let outcome = HelperRuntime::new(WorkflowEngine::new())
        .register_task(
            "probe",
            Arc::new(ReadBack {
                calls: AtomicUsize::new(0),
                uncertain: true,
            }),
        )
        .run_json(&p, json!({}), &HostResources::empty())
        .await;
    assert!(matches!(
        outcome,
        ProcedureOutcome::Faulted {
            failure: HelperFailure {
                dispatch_state: DispatchState::DispatchedUncertain,
                ..
            },
            ..
        }
    ));
}

#[test]
fn rejects_impossible_windows_and_non_resumable_events() {
    for bad in [
        json!({"op":"wait_any","timeout_ms":100,"initial_delay_ms":30,"stable_for_ms":80,"alternatives":[{"name":"candidate","observer":"read"}]}),
        json!({"op":"wait_any","timeout_ms":100,"checkpoint_on_error":true,"alternatives":[{"name":"event","observer":"","event_type":"received"}]}),
        json!({"op":"set","value":false,"checkpoint_on_error":true}),
    ] {
        let p: Procedure = serde_json::from_value(raw(json!([bad]))).unwrap();
        assert!(p.validate().is_err());
    }
}
