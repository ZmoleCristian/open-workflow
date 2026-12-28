use open_workflow::{
    ExecutionControl, Operation, ProgressEvent, ProgressPhase as Phase, StatusPhase,
    WorkflowEngine, parse_workflow_yaml,
};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<ProgressEvent>>>);

impl Log {
    fn observer(&self) -> impl Fn(ProgressEvent) + Send + Sync + 'static {
        let log = self.clone();
        move |event| log.0.lock().unwrap().push(event)
    }

    fn take(&self) -> Vec<ProgressEvent> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

fn check_run(events: &[ProgressEvent], start: Phase, end: Phase) {
    let first = events.first().unwrap();
    let last = events.last().unwrap();
    assert_eq!((first.phase, last.phase), (start, end));
    assert!(first.step.is_none() && last.step.is_none());
    assert_eq!(last.started_sequence, 1);
    for (i, event) in events.iter().enumerate() {
        assert_eq!(event.execution_id, first.execution_id);
        assert_eq!(event.sequence, i as u64 + 1);
        assert_eq!(event.step, events[event.started_sequence as usize - 1].step);
        if matches!(event.phase, Phase::Started | Phase::Resumed) {
            assert_eq!(event.sequence, event.started_sequence);
        } else {
            assert!(event.sequence > event.started_sequence);
        }
        let bytes = serde_json::to_string(event).unwrap();
        assert!(!bytes.contains("PRIVATE"));
        assert_eq!(
            serde_json::from_str::<ProgressEvent>(&bytes).unwrap(),
            *event
        );
    }
    assert!(
        events
            .windows(2)
            .all(|p| p[0].elapsed_ms <= p[1].elapsed_ms)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_parallel_branches_keep_iteration_and_report_identity() {
    let wf = parse_workflow_yaml(
        r#"
document: {dsl: '1.1.0', namespace: demo, name: parallel, version: '1.0.0'}
do:
  - items:
      for: {each: n, in: '${ [1,2] }'}
      do:
        - both:
            fork:
              branches:
                - left: {set: {x: 'PRIVATE'}}
                - right: {set: {y: 2}}
  - final: {set: {ok: true}}
"#,
    )
    .unwrap();
    let log = Log::default();
    let ctrl = ExecutionControl::new().with_progress_observer(log.observer());
    let report = WorkflowEngine::new()
        .execute_with_control(&wf, json!("PRIVATE"), ctrl)
        .await
        .unwrap();
    assert_eq!(report.status, StatusPhase::Completed, "{:?}", report.error);
    let events = log.take();
    check_run(&events, Phase::Started, Phase::Completed);
    assert_eq!(report.workflow_id, events[0].execution_id);
    let steps: Vec<_> = events
        .iter()
        .filter(|e| e.phase == Phase::Started)
        .filter_map(|e| e.step.as_ref())
        .collect();
    assert_eq!(steps.len(), report.started.len());
    for name in ["left", "right"] {
        let iterations: Vec<_> = steps
            .iter()
            .filter(|s| s.branch.as_deref() == Some(name))
            .map(|s| s.iteration)
            .collect();
        assert_eq!(iterations, [Some(0), Some(1)]);
    }
    assert_eq!(steps.last().unwrap().iteration, None);
    assert_eq!(steps.last().unwrap().step_path, "/do/1/final");
}

#[tokio::test]
async fn progress_is_live_and_control_cancel_is_terminal() {
    let wf = parse_workflow_yaml(
        r#"
document: {dsl: '1.1.0', namespace: demo, name: wait-test, version: '1.0.0'}
do:
  - block: {wait: PT60S}
"#,
    )
    .unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let ctrl = ExecutionControl::new().with_progress_observer(move |e| tx.send(e).unwrap());
    let control = ctrl.clone();
    let job = tokio::spawn(async move {
        WorkflowEngine::new()
            .execute_with_control(&wf, json!(null), control)
            .await
            .unwrap()
    });
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        events.push(rx.recv().await.unwrap());
        events.push(rx.recv().await.unwrap());
        assert_eq!(events[1].step.as_ref().unwrap().operation, Operation::Wait);
        assert!(!job.is_finished());
        ctrl.cancel();
        assert_eq!(job.await.unwrap().status, StatusPhase::Cancelled);
    })
    .await
    .unwrap();
    while let Ok(event) = rx.try_recv() {
        events.push(event);
    }
    check_run(&events, Phase::Started, Phase::Cancelled);
}

#[tokio::test]
async fn child_runs_use_their_own_sequence_and_link_to_parent() {
    let engine = WorkflowEngine::new();
    engine
        .register_workflow(
            parse_workflow_yaml(
                r#"
document: {dsl: '1.1.0', namespace: demo, name: child, version: '1.0.0'}
do:
  - inner: {set: {ok: true}}
"#,
            )
            .unwrap(),
        )
        .unwrap();
    let wf = parse_workflow_yaml(
        r#"
document: {dsl: '1.1.0', namespace: demo, name: parent, version: '1.0.0'}
do:
  - outer:
      run:
        workflow: {namespace: demo, name: child, version: '1.0.0'}
"#,
    )
    .unwrap();
    let log = Log::default();
    let report = engine
        .execute_with_control(
            &wf,
            json!({}),
            ExecutionControl::new().with_progress_observer(log.observer()),
        )
        .await
        .unwrap();
    let (parent, child): (Vec<_>, Vec<_>) = log
        .take()
        .into_iter()
        .partition(|e| e.workflow.name == "parent");
    check_run(&parent, Phase::Started, Phase::Completed);
    check_run(&child, Phase::Started, Phase::Completed);
    assert_ne!(child[0].execution_id, report.workflow_id);
    assert!(
        child
            .iter()
            .all(|e| e.parent_execution_id.as_ref() == Some(&report.workflow_id))
    );
}

#[tokio::test]
async fn observer_panic_disables_only_the_current_stream() {
    let wf = parse_workflow_yaml(
        r#"
document: {dsl: '1.1.0', namespace: demo, name: one, version: '1.0.0'}
do:
  - example: {set: {ok: true}}
"#,
    )
    .unwrap();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = calls.clone();
    let ctrl = ExecutionControl::new().with_progress_observer(move |_| {
        assert_ne!(
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
            0,
            "observer failure"
        );
    });
    let engine = WorkflowEngine::new();
    for count in [1, 5] {
        let r = engine
            .execute_with_control(&wf, json!({}), ctrl.clone())
            .await
            .unwrap();
        assert_eq!(r.output, Some(json!({"ok":true})));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), count);
    }
}

#[cfg(feature = "helpers")]
mod helpers {
    use super::*;
    use open_workflow::{WorkflowError, helpers::*};
    use serde_json::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn procedure(name: &str, steps: Value) -> Procedure {
        let p: Procedure = serde_json::from_value(json!({
            "document":{"dsl":"1.1.0","namespace":"demo","name":name,"version":"1.0.0"},
            "steps":steps
        }))
        .unwrap();
        p.validate().unwrap();
        p
    }

    struct Read(AtomicUsize);
    impl HostTaskHandler for Read {
        fn is_observation(&self) -> bool {
            true
        }
        fn invoke<'a>(
            &'a self,
            _: Value,
            resources: &'a HostResources,
        ) -> HelperFuture<'a, Result<Value, HostTaskError>> {
            Box::pin(async move {
                assert_eq!(*resources.get::<u32>().unwrap(), 42);
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(HostTaskError::not_started(
                        ErrorCategory::Transient,
                        WorkflowError::runtime("PRIVATE failure"),
                    ))
                } else {
                    Ok(json!("PRIVATE result"))
                }
            })
        }
    }

    fn setup(log: &Log) -> (HelperRuntime, HostResources) {
        let rt = HelperRuntime::new(WorkflowEngine::new())
            .register_task("read", Arc::new(Read(AtomicUsize::new(0))));
        let resources = HostResources::empty()
            .with(42u32)
            .with_progress_observer(log.observer());
        (rt, resources)
    }

    #[tokio::test]
    async fn nested_attempts_report_the_real_leaf_before_retry() {
        let log = Log::default();
        let (rt, res) = setup(&log);
        let p = procedure(
            "loop",
            json!([
                {"op":"for_each","in_expr":"${ [11,22] }","item_as":"v","body":[
                    {"op":"retry","policy":{"retry_on":["transient"],"max_attempts":2,"delay_ms":0},"body":[
                        {"op":"call_native","label":"lookup","task":"read","with":{"value":"PRIVATE"}}
                    ]}
                ]}
            ]),
        );
        let out = rt.run_json(&p, json!("PRIVATE input"), &res).await;
        assert!(matches!(out, ProcedureOutcome::Completed { .. }), "{out:?}");
        let events = log.take();
        check_run(&events, Phase::Started, Phase::Completed);
        let lookups: Vec<_> = events
            .iter()
            .filter(|e| {
                e.step
                    .as_ref()
                    .is_some_and(|s| s.operation == Operation::CallNative)
            })
            .collect();
        let starts: Vec<_> = lookups
            .iter()
            .filter(|e| e.phase == Phase::Started)
            .map(|e| {
                let s = e.step.as_ref().unwrap();
                assert_eq!(s.label.as_deref(), Some("lookup"));
                assert_eq!(s.native_task.as_deref(), Some("read"));
                assert_eq!(
                    s.step_path,
                    format!("/steps/0/for_each/{}/0/retry/0", s.iteration.unwrap())
                );
                (s.iteration.unwrap(), s.attempt)
            })
            .collect();
        assert_eq!(starts, [(0, 1), (0, 2), (1, 1)]);
        assert_eq!(lookups[1].phase, Phase::Faulted);
    }

    #[tokio::test]
    async fn resume_child_skips_handoff_and_reopens_only_containers() {
        let log = Log::default();
        let (rt, res) = setup(&log);
        let child = procedure(
            "child",
            json!([
                {"op":"handoff","label":"pause","payload":{"key":"PRIVATE"}},
                {"op":"return","label":"next","value":7}
            ]),
        );
        let parent = procedure(
            "parent",
            json!([
                {"op":"set","label":"once","value":5},
                {"op":"call_child","namespace":"demo","name":"child","version":"1.0.0","label":"invoke"}
            ]),
        );
        rt.loader.register(child).unwrap();
        rt.loader.register(parent.clone()).unwrap();
        let ProcedureOutcome::Suspended { checkpoint, .. } =
            rt.run_json(&parent, json!({}), &res).await
        else {
            panic!()
        };
        let before = log.take();
        check_run(&before, Phase::Started, Phase::Suspended);
        assert!(
            before
                .iter()
                .any(|e| e.workflow.name == "child" && e.phase == Phase::Suspended)
        );
        let out = rt.resume_checkpoint_typed::<u32>(checkpoint, &res).await;
        assert!(
            matches!(out, ProcedureOutcome::Completed { value: 7, .. }),
            "{out:?}"
        );
        let after = log.take();
        check_run(&after, Phase::Resumed, Phase::Completed);
        assert_ne!(before[0].execution_id, after[0].execution_id);
        let steps: Vec<_> = after
            .iter()
            .filter_map(|e| {
                e.step
                    .as_ref()
                    .map(|s| (s.label.as_deref().unwrap(), e.phase))
            })
            .collect();
        assert_eq!(
            steps,
            [
                ("invoke", Phase::Resumed),
                ("next", Phase::Started),
                ("next", Phase::Completed),
                ("invoke", Phase::Completed)
            ]
        );
    }

    #[tokio::test]
    async fn observation_checkpoint_retries_leaf_and_typed_failure_wins() {
        let log = Log::default();
        let (rt, res) = setup(&log);
        let p = procedure(
            "resume",
            json!([
                {"op":"call_native","task":"read","checkpoint_on_error":true}
            ]),
        );
        rt.loader.register(p.clone()).unwrap();
        let ProcedureOutcome::Suspended { checkpoint, .. } = rt.run_json(&p, json!({}), &res).await
        else {
            panic!()
        };
        let events = log.take();
        check_run(&events, Phase::Started, Phase::Suspended);
        assert_eq!(events[2].phase, Phase::Suspended);
        let out = rt.resume_checkpoint_typed::<u32>(checkpoint, &res).await;
        assert!(matches!(out, ProcedureOutcome::Faulted { .. }));
        let after = log.take();
        check_run(&after, Phase::Resumed, Phase::Faulted);
        assert_eq!(after[1].phase, Phase::Started);
        assert_eq!(after[2].phase, Phase::Completed);
    }

    #[tokio::test]
    async fn range_uses_original_paths_and_preserves_outcome() {
        let log = Log::default();
        let (rt, res) = setup(&log);
        let p = procedure(
            "slice",
            json!([
                {"op":"return","value":false},
                {"op":"set","label":"pick","value":true},
                {"op":"return","value":false}
            ]),
        );
        let range = RangeSpec {
            from: StepSelector::Label("pick".into()),
            to: StepSelector::Index(1),
            input_overrides: Default::default(),
        };
        let observed = rt.run_range_json(&p, range.clone(), json!({}), &res).await;
        let plain = rt
            .run_range_json(&p, range.clone(), json!({}), &HostResources::empty())
            .await;
        assert_eq!(observed, plain);
        let events = log.take();
        check_run(&events, Phase::Started, Phase::Completed);
        assert_eq!(events.len(), 4);
        assert_eq!(events[1].step.as_ref().unwrap().step_path, "/steps/1");
        assert!(matches!(
            rt.run_range_typed::<_, u32>(&p, range, &(), &res).await,
            ProcedureOutcome::Faulted { .. }
        ));
        check_run(&log.take(), Phase::Started, Phase::Faulted);
    }

    struct Pending;
    impl WaitObserver for Pending {
        fn poll_condition<'a>(
            &'a self,
            _: Value,
            _: &'a HostResources,
        ) -> HelperFuture<'a, Result<ObservationStatus, HostTaskError>> {
            Box::pin(std::future::pending())
        }
    }

    #[tokio::test]
    async fn concurrent_waits_have_independent_ids_and_report_dropped_futures() {
        let log = Log::default();
        let (rt, res) = setup(&log);
        let rt = rt.register_observer("pending", Arc::new(Pending));
        let p = procedure(
            "waiting",
            json!([
                {"op":"wait_any","timeout_ms":60000,"alternatives":[{"name":"never","observer":"pending"}]}
            ]),
        );
        let mut a = Box::pin(rt.run_json(&p, json!({}), &res));
        let mut b = Box::pin(rt.run_json(&p, json!({}), &res));
        for fut in [&mut a, &mut b] {
            std::future::poll_fn(|cx| {
                assert!(fut.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        assert_eq!(log.0.lock().unwrap().len(), 4);
        drop(b);
        drop(a);
        let all = log.take();
        let first = all[0].execution_id.clone();
        let (one, two): (Vec<_>, Vec<_>) = all.into_iter().partition(|e| e.execution_id == first);
        for events in [one, two] {
            check_run(&events, Phase::Started, Phase::Interrupted);
            assert_eq!(
                events[1].step.as_ref().unwrap().operation,
                Operation::WaitAny
            );
            assert_eq!(events[2].phase, Phase::Interrupted);
        }
    }
}
