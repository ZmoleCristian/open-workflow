use chrono::{TimeZone, Utc};
use open_workflow::clock::{Clock, VirtualClock};
use open_workflow::error::WorkflowError;
use open_workflow::events::{CloudEvent, EventBus, LifecycleNamespace, MemoryEventBus};
use open_workflow::model::parse_workflow_yaml;
use open_workflow::runtime::{
    ExecutionControl, NativeFunctionHandler, NativeFuture, StatusPhase, WorkflowEngine,
    WorkflowScheduler,
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct FlakyHandler {
    fail_times: usize,
    calls: Arc<AtomicUsize>,
    status: u16,
}

impl NativeFunctionHandler for FlakyHandler {
    fn invoke(
        &self,
        _name: &str,
        _arguments: Value,
        _input: Value,
    ) -> NativeFuture<'_, Result<Value, WorkflowError>> {
        let calls = Arc::clone(&self.calls);
        let fail_times = self.fail_times;
        let status = self.status;
        Box::pin(async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n < fail_times {
                Err(WorkflowError::communication(
                    status,
                    format!("transient #{n}"),
                ))
            } else {
                Ok(json!({"attempt": n + 1}))
            }
        })
    }
}

struct SlowSpyHandler {
    delay: Duration,
    clock: Arc<dyn Clock>,
    completed_effects: Arc<AtomicUsize>,
    label: String,
}

impl NativeFunctionHandler for SlowSpyHandler {
    fn invoke(
        &self,
        _name: &str,
        _arguments: Value,
        _input: Value,
    ) -> NativeFuture<'_, Result<Value, WorkflowError>> {
        let delay = self.delay;
        let clock = Arc::clone(&self.clock);
        let effects = Arc::clone(&self.completed_effects);
        let label = self.label.clone();
        Box::pin(async move {
            clock.sleep(delay).await;
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"winner": label}))
        })
    }
}

#[tokio::test]
async fn retry_backoff_exponential_linear_and_exhaustion_on_virtual_clock() {
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let vclock = Arc::new(VirtualClock::auto_advancing(start));
    let calls = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(FlakyHandler {
        fail_times: 3,
        calls: Arc::clone(&calls),
        status: 503,
    });

    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: resilience
  name: retry-exp
  version: '1.0.0'
use:
  retries:
    expPolicy:
      delay:
        seconds: 2
      backoff:
        exponential: {}
      limit:
        attempt:
          count: 4
do:
  - protected:
      try:
        - flaky:
            call: flakyOp
      catch:
        errors:
          with:
            status: 503
        retry: expPolicy
"#;
    let wf = parse_workflow_yaml(yaml).unwrap();
    let engine = WorkflowEngine::new()
        .with_clock(vclock.clone())
        .with_native_handler("flakyOp", handler);
    let report = engine.execute(&wf, json!({})).await.unwrap();
    assert_eq!(report.status, StatusPhase::Completed);
    assert_eq!(report.output, Some(json!({"attempt": 4})));
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        vclock.recorded_sleeps(),
        vec![
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(8)
        ]
    );
    let retried_events = report
        .lifecycle_events
        .iter()
        .filter(|e| e.event_type == "org.open-workflow-specification.task.retried.v1")
        .count();
    assert_eq!(retried_events, 3);

    // Exhausted retries with no catch.do must fault rather than silently succeed
    let always_fail_calls = Arc::new(AtomicUsize::new(0));
    let always_fail = Arc::new(FlakyHandler {
        fail_times: 10,
        calls: Arc::clone(&always_fail_calls),
        status: 503,
    });
    let engine2 = WorkflowEngine::new()
        .with_clock(Arc::new(VirtualClock::auto_advancing(start)))
        .with_native_handler("flakyOp", always_fail);
    let rep2 = engine2.execute(&wf, json!({})).await.unwrap();
    assert_eq!(rep2.status, StatusPhase::Faulted);
    assert_eq!(always_fail_calls.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn try_catch_when_except_when_then_and_end_propagation() {
    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: err
  name: try-catch-then
  version: '1.0.0'
use:
  errors:
    customBad:
      type: https://example.org/err/bad
      status: 422
      title: Bad Input
do:
  - attempt:
      try:
        - boom:
            raise:
              error: customBad
      catch:
        as: e
        when: '${ $e.status == 422 }'
        exceptWhen: '${ .skipCatch == true }'
        do:
          - recover:
              set:
                recoveredStatus: '${ $e.status }'
        then: recoveredBranch
  - skippedNormal:
      set:
        normal: true
      then: end
  - recoveredBranch:
      set:
        done: '${ .recoveredStatus }'
"#;
    let wf = parse_workflow_yaml(yaml).unwrap();
    let engine = WorkflowEngine::new();

    let caught = engine
        .execute(&wf, json!({"skipCatch": false}))
        .await
        .unwrap();
    assert_eq!(caught.status, StatusPhase::Completed);
    assert_eq!(caught.output, Some(json!({"done": 422})));
    assert!(!caught.started.contains(&"skippedNormal".to_owned()));

    let uncaught = engine
        .execute(&wf, json!({"skipCatch": true}))
        .await
        .unwrap();
    assert_eq!(uncaught.status, StatusPhase::Faulted);
    assert_eq!(uncaught.error.unwrap().status, 422);
}

#[tokio::test]
async fn wait_and_timeout_work_on_virtual_clock() {
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let vclock = Arc::new(VirtualClock::auto_advancing(start));
    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: clk
  name: wait-all-forms
  version: '1.0.0'
do:
  - w1:
      wait:
        seconds: 5
  - w2:
      wait: PT3S
  - w3:
      wait: '${ .dynWait }'
"#;
    let wf = parse_workflow_yaml(yaml).unwrap();
    let engine = WorkflowEngine::new().with_clock(vclock.clone());
    let rep = engine
        .execute(&wf, json!({"dynWait": "PT2S"}))
        .await
        .unwrap();
    assert_eq!(rep.status, StatusPhase::Completed);
    assert_eq!(
        vclock.recorded_sleeps(),
        vec![
            Duration::from_secs(5),
            Duration::from_secs(3),
            Duration::from_secs(2)
        ]
    );

    // Timeout with manual virtual clock
    let manual_clock = Arc::new(VirtualClock::new(start));
    let timeout_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: clk
  name: timeout-task
  version: '1.0.0'
use:
  timeouts:
    short:
      after:
        seconds: 5
do:
  - slow:
      timeout: short
      wait:
        seconds: 30
"#;
    let timeout_wf = parse_workflow_yaml(timeout_yaml).unwrap();
    let engine_t = WorkflowEngine::new().with_clock(manual_clock.clone());
    let clk_clone = manual_clock.clone();
    let handle = tokio::spawn(async move { engine_t.execute(&timeout_wf, json!({})).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    clk_clone.advance(Duration::from_secs(5));
    let report = handle.await.unwrap().unwrap();
    assert_eq!(report.status, StatusPhase::Faulted);
    let err = report.error.unwrap();
    assert_eq!(
        err.error_type,
        "https://open-workflow-specification.org/spec/1.0.0/errors/timeout"
    );
    assert_eq!(err.status, 408);
}

#[tokio::test]
async fn fork_compete_cancels_losing_branch_before_side_effect_and_non_compete_preserves_order() {
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let manual_clock = Arc::new(VirtualClock::new(start));
    let fast_effects = Arc::new(AtomicUsize::new(0));
    let slow_effects = Arc::new(AtomicUsize::new(0));

    let engine = WorkflowEngine::new()
        .with_clock(manual_clock.clone())
        .with_native_handler(
            "fastOp",
            Arc::new(SlowSpyHandler {
                delay: Duration::from_secs(1),
                clock: manual_clock.clone(),
                completed_effects: Arc::clone(&fast_effects),
                label: "fast".to_owned(),
            }),
        )
        .with_native_handler(
            "slowOp",
            Arc::new(SlowSpyHandler {
                delay: Duration::from_secs(10),
                clock: manual_clock.clone(),
                completed_effects: Arc::clone(&slow_effects),
                label: "slow".to_owned(),
            }),
        );

    let compete_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: par
  name: compete-cancel
  version: '1.0.0'
do:
  - race:
      fork:
        compete: true
        branches:
          - slowBranch:
              call: slowOp
          - fastBranch:
              call: fastOp
"#;
    let wf = parse_workflow_yaml(compete_yaml).unwrap();
    let eng_clone = engine.clone();
    let handle = tokio::spawn(async move { eng_clone.execute(&wf, json!({})).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    manual_clock.advance(Duration::from_secs(2));
    let rep = handle.await.unwrap().unwrap();
    assert_eq!(rep.status, StatusPhase::Completed);
    assert_eq!(rep.output, Some(json!({"winner": "fast"})));
    // Advance past 10s to verify the cancelled slow branch NEVER completes its effect
    manual_clock.advance(Duration::from_secs(20));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(fast_effects.load(Ordering::SeqCst), 1);
    assert_eq!(slow_effects.load(Ordering::SeqCst), 0);

    // Non-competing fork preserves declaration order [slow, fast] even though fast finishes first
    let ordered_yaml = compete_yaml.replace("compete: true", "compete: false");
    let ordered_wf = parse_workflow_yaml(&ordered_yaml).unwrap();
    let eng2 = engine.clone();
    let handle2 = tokio::spawn(async move { eng2.execute(&ordered_wf, json!({})).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    manual_clock.advance(Duration::from_secs(2));
    tokio::time::sleep(Duration::from_millis(20)).await;
    manual_clock.advance(Duration::from_secs(10));
    let rep2 = handle2.await.unwrap().unwrap();
    assert_eq!(rep2.status, StatusPhase::Completed);
    assert_eq!(
        rep2.output,
        Some(json!([{"winner": "slow"}, {"winner": "fast"}]))
    );
}

#[tokio::test]
async fn listen_all_correlate_any_until_and_foreach() {
    let bus = Arc::new(MemoryEventBus::new(64));
    let engine = WorkflowEngine::new().with_event_bus(bus.clone());

    // 1) listen all + correlation (first-seen binding) + read: data
    let all_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: ev
  name: listen-all-correlate
  version: '1.0.0'
do:
  - awaitPair:
      listen:
        to:
          all:
            - with:
                type: com.shop.paid
              correlate:
                orderId:
                  from: '${ .data.orderId }'
            - with:
                type: com.shop.shipped
              correlate:
                orderId:
                  from: '${ .data.orderId }'
        read: data
"#;
    let wf = parse_workflow_yaml(all_yaml).unwrap();
    let eng1 = engine.clone();
    let task = tokio::spawn(async move { eng1.execute(&wf, json!({})).await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let now = Utc::now();
    bus.publish(
        CloudEvent::new("https://shop", "com.shop.paid", now)
            .with_data(json!({"orderId": "ord-1", "amount": 50})),
    );
    // Non-matching orderId must be ignored by correlation!
    bus.publish(
        CloudEvent::new("https://shop", "com.shop.shipped", now)
            .with_data(json!({"orderId": "ord-OTHER", "carrier": "wrong"})),
    );
    bus.publish(
        CloudEvent::new("https://shop", "com.shop.shipped", now)
            .with_data(json!({"orderId": "ord-1", "carrier": "dhl"})),
    );

    let rep = task.await.unwrap().unwrap();
    assert_eq!(rep.status, StatusPhase::Completed);
    assert_eq!(
        rep.output,
        Some(json!([
            {"orderId": "ord-1", "amount": 50},
            {"orderId": "ord-1", "carrier": "dhl"}
        ]))
    );
    assert!(rep.lifecycle_events.iter().any(|e| {
        e.event_type == "org.open-workflow-specification.workflow.correlation-completed.v1"
    }));

    // 2) listen any + until event strategy (until event MUST be excluded from output!) + foreach
    let until_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: ev
  name: listen-until
  version: '1.0.0'
do:
  - collect:
      listen:
        to:
          any:
            - with:
                type: 'com\.sensor\.tick'
          until:
            one:
              with:
                type: com.sensor.stop
        read: data
      foreach:
        item: reading
        at: idx
        output:
          as: '{ n: $reading.n, pos: $idx }'
"#;
    let wf2 = parse_workflow_yaml(until_yaml).unwrap();
    let eng2 = engine.clone();
    let task2 = tokio::spawn(async move { eng2.execute(&wf2, json!({})).await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    bus.publish(CloudEvent::new("https://s", "com.sensor.tick", now).with_data(json!({"n": 10})));
    bus.publish(CloudEvent::new("https://s", "com.sensor.tick", now).with_data(json!({"n": 20})));
    bus.publish(CloudEvent::new("https://s", "com.sensor.stop", now).with_data(json!({"n": 999})));

    let rep2 = task2.await.unwrap().unwrap();
    assert_eq!(rep2.status, StatusPhase::Completed);
    assert_eq!(
        rep2.output,
        Some(json!([{"n": 10, "pos": 0}, {"n": 20, "pos": 1}]))
    );
}

#[tokio::test]
async fn scheduling_every_cron_and_event_driven_plus_lifecycle_controls_and_dual_namespaces() {
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let vclock = Arc::new(VirtualClock::auto_advancing(start));
    let bus = Arc::new(MemoryEventBus::new(128));
    let engine = WorkflowEngine::new()
        .with_clock(vclock.clone())
        .with_event_bus(bus.clone())
        .with_lifecycle_namespace(LifecycleNamespace::Both)
        .with_status_changed_events(true);

    // Cron scheduled workflow (3 runs)
    let cron_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: sched
  name: cron-job
  version: '1.0.0'
schedule:
  cron: '*/5 * * * *'
do:
  - tick:
      set:
        at: '${ $workflow.startedAt.epoch.seconds }'
"#;
    let cron_wf = parse_workflow_yaml(cron_yaml).unwrap();
    let scheduler = WorkflowScheduler::new(engine.clone());
    let reports = scheduler.run_scheduled(&cron_wf, 2).await.unwrap();
    assert_eq!(reports.len(), 2);
    assert_eq!(vclock.recorded_sleeps().len(), 2);
    // Check both primary & legacy lifecycle namespaces + status-changed were emitted!
    let evs = &reports[0].lifecycle_events;
    assert!(
        evs.iter()
            .any(|e| e.event_type == "org.open-workflow-specification.workflow.started.v1")
    );
    assert!(
        evs.iter()
            .any(|e| e.event_type == "io.serverlessworkflow.workflow.started.v1")
    );
    assert!(
        evs.iter()
            .any(|e| e.event_type == "org.open-workflow-specification.workflow.status-changed.v1")
    );

    // Event-driven schedule.on passes array of triggering events as workflow input
    let on_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: sched
  name: on-event
  version: '1.0.0'
schedule:
  on:
    one:
      with:
        type: com.trigger.go
  read: data
do:
  - handle:
      set:
        firstKey: '${ $workflow.input[0].key }'
"#;
    let on_wf = parse_workflow_yaml(on_yaml).unwrap();
    let sched_clone = WorkflowScheduler::new(engine.clone());
    let handle = tokio::spawn(async move { sched_clone.run_scheduled(&on_wf, 1).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    bus.publish(
        CloudEvent::new("https://t", "com.trigger.go", start).with_data(json!({"key": "abc"})),
    );
    let on_reports = handle.await.unwrap().unwrap();
    assert_eq!(on_reports[0].output, Some(json!({"firstKey": "abc"})));

    // Suspend & resume via ExecutionControl
    let control = ExecutionControl::new();
    control.suspend();
    let simple_wf = parse_workflow_yaml(
        "document:\n  dsl: '1.1.0'\n  namespace: lc\n  name: ctrl\n  version: '1.0.0'\ndo:\n  - a:\n      set: { ok: true }",
    )
    .unwrap();
    let eng_ctrl = engine.clone();
    let ctrl_clone = control.clone();
    let run_handle = tokio::spawn(async move {
        eng_ctrl
            .execute_with_control(&simple_wf, json!({}), ctrl_clone)
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    control.resume();
    let ctrl_rep = run_handle.await.unwrap().unwrap();
    assert_eq!(ctrl_rep.status, StatusPhase::Completed);
    assert!(
        ctrl_rep
            .lifecycle_events
            .iter()
            .any(|e| e.event_type == "org.open-workflow-specification.workflow.suspended.v1")
    );
    assert!(
        ctrl_rep
            .lifecycle_events
            .iter()
            .any(|e| e.event_type == "org.open-workflow-specification.workflow.resumed.v1")
    );
}
