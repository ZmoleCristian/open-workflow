mod common;

use open_workflow::error::WorkflowError;
use open_workflow::model::parse_workflow_yaml;
use open_workflow::runtime::{NativeFunctionHandler, NativeFuture, StatusPhase, WorkflowEngine};
use open_workflow::transport::{
    GrpcRequest, GrpcTransport, HttpRequestData, HttpResponseData, HttpTransport, TransportFuture,
};
use serde_json::{Value, json};
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct SpyFn {
    counter: Arc<AtomicUsize>,
    delay_ms: u64,
    reply: Value,
}

impl NativeFunctionHandler for SpyFn {
    fn invoke(
        &self,
        _name: &str,
        _arguments: Value,
        _input: Value,
    ) -> NativeFuture<'_, Result<Value, WorkflowError>> {
        let counter = Arc::clone(&self.counter);
        let delay = self.delay_ms;
        let reply = self.reply.clone();
        Box::pin(async move {
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(reply)
        })
    }
}

struct DummyHttp;
impl HttpTransport for DummyHttp {
    fn send(
        &self,
        _req: HttpRequestData,
    ) -> TransportFuture<'_, Result<HttpResponseData, WorkflowError>> {
        Box::pin(async move {
            Ok(HttpResponseData {
                status_code: 200,
                headers: Default::default(),
                body: b"syntax = \"proto3\"; package demo; service Echo { rpc Ping (Req) returns (Resp); } message Req {} message Resp {}".to_vec(),
            })
        })
    }
}

struct SpyGrpc {
    calls: Arc<AtomicUsize>,
}

impl GrpcTransport for SpyGrpc {
    fn invoke(&self, _req: GrpcRequest) -> TransportFuture<'_, Result<Value, WorkflowError>> {
        let calls = Arc::clone(&self.calls);
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(json!({ "custom_grpc": true }))
        })
    }
}

#[tokio::test]
async fn fork_branch_then_end_stops_parent_successor() {
    let successor_hits = Arc::new(AtomicUsize::new(0));
    let wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: flow, name: fork-end, version: '1.0.0' }
do:
  - parallel:
      fork:
        compete: false
        branches:
          - b1:
              do:
                - terminate:
                    set: { winner: b1 }
                    then: end
          - b2:
              set: { ok: b2 }
  - forbiddenSuccessor:
      call: spy_successor
"#,
    )
    .expect("parse");

    let engine = WorkflowEngine::new().with_native_handler(
        "spy_successor",
        Arc::new(SpyFn {
            counter: Arc::clone(&successor_hits),
            delay_ms: 0,
            reply: json!({ "should_not": true }),
        }),
    );

    let report = engine.execute(&wf, json!({})).await.expect("execute");
    assert_eq!(report.status, StatusPhase::Completed);
    assert_eq!(
        successor_hits.load(Ordering::SeqCst),
        0,
        "successor task after fork must NOT execute when a branch issued then: end"
    );
    assert!(
        !report.started.iter().any(|s| s == "forbiddenSuccessor"),
        "forbiddenSuccessor appeared in started: {:?}",
        report.started
    );
}

#[tokio::test]
async fn competing_fork_then_end_and_extension_then_end_vs_exit() {
    let successor_hits = Arc::new(AtomicUsize::new(0));
    let loser_effect_hits = Arc::new(AtomicUsize::new(0));
    let wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: flow, name: fork-compete-end, version: '1.0.0' }
do:
  - race:
      fork:
        compete: true
        branches:
          - fastEnd:
              set: { done: fast }
              then: end
          - slowLose:
              call: slow_effect
  - forbiddenAfterRace:
      call: spy_successor
"#,
    )
    .expect("parse");

    let engine = WorkflowEngine::new()
        .with_native_handler(
            "slow_effect",
            Arc::new(SpyFn {
                counter: Arc::clone(&loser_effect_hits),
                delay_ms: 250,
                reply: json!({ "slow": true }),
            }),
        )
        .with_native_handler(
            "spy_successor",
            Arc::new(SpyFn {
                counter: Arc::clone(&successor_hits),
                delay_ms: 0,
                reply: json!({ "bad": true }),
            }),
        );

    let report = engine.execute(&wf, json!({})).await.expect("execute");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(report.status, StatusPhase::Completed);
    assert_eq!(report.output, Some(json!({ "done": "fast" })));
    assert_eq!(successor_hits.load(Ordering::SeqCst), 0);
    assert_eq!(loser_effect_hits.load(Ordering::SeqCst), 0);

    // Extension `before` with `then: end` terminates workflow; `then: exit` only skips the extended task
    let ext_end_hits = Arc::new(AtomicUsize::new(0));
    let ext_end_wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: flow, name: ext-end, version: '1.0.0' }
use:
  extensions:
    - stopAll:
        extend: set
        before:
          - halt:
              set: { stoppedBy: ext }
              then: end
do:
  - first:
      set: { normal: true }
  - forbiddenAfterExt:
      call: spy_successor
"#,
    )
    .expect("parse ext end");
    let ext_engine = WorkflowEngine::new().with_native_handler(
        "spy_successor",
        Arc::new(SpyFn {
            counter: Arc::clone(&ext_end_hits),
            delay_ms: 0,
            reply: json!({ "bad": true }),
        }),
    );
    let ext_rep = ext_engine
        .execute(&ext_end_wf, json!({}))
        .await
        .expect("exec");
    assert_eq!(ext_rep.status, StatusPhase::Completed);
    assert_eq!(ext_rep.output, Some(json!({ "stoppedBy": "ext" })));
    assert_eq!(
        ext_end_hits.load(Ordering::SeqCst),
        0,
        "extension before then: end must terminate the workflow"
    );

    // Child workflow issuing `then: end` terminates ONLY the child, NOT the parent
    let parent_after_child_hits = Arc::new(AtomicUsize::new(0));
    let child_wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: flow, name: child, version: '1.0.0' }
do:
  - early:
      set: { fromChild: true }
      then: end
  - skippedInChild:
      set: { never: true }
"#,
    )
    .expect("parse child");
    let parent_wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: flow, name: parent, version: '1.0.0' }
do:
  - invoke:
      run:
        workflow: { namespace: flow, name: child, version: '1.0.0' }
  - afterChild:
      call: spy_after_child
"#,
    )
    .expect("parse parent");
    let child_engine = WorkflowEngine::new().with_native_handler(
        "spy_after_child",
        Arc::new(SpyFn {
            counter: Arc::clone(&parent_after_child_hits),
            delay_ms: 0,
            reply: json!({ "parentContinued": true }),
        }),
    );
    child_engine.register_workflow(child_wf).expect("register");
    let parent_rep = child_engine
        .execute(&parent_wf, json!({}))
        .await
        .expect("exec parent");
    assert_eq!(parent_rep.status, StatusPhase::Completed);
    assert_eq!(parent_after_child_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn export_schema_validates_even_when_export_as_is_absent() {
    let dependent_hits = Arc::new(AtomicUsize::new(0));
    let wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: schema, name: export-schema-no-as, version: '1.0.0' }
do:
  - checkContext:
      set: { step: 1 }
      export:
        schema:
          format: json
          document:
            type: object
            required: [mustExistInContext]
            properties:
              mustExistInContext: { type: string }
  - dependentAction:
      call: spy_dep
"#,
    )
    .expect("parse");

    let engine = WorkflowEngine::new().with_native_handler(
        "spy_dep",
        Arc::new(SpyFn {
            counter: Arc::clone(&dependent_hits),
            delay_ms: 0,
            reply: json!({ "ran": true }),
        }),
    );

    let report = engine
        .execute(&wf, json!({ "unrelated": 1 }))
        .await
        .expect("exec");
    assert_eq!(
        report.status,
        StatusPhase::Faulted,
        "export.schema without export.as MUST validate existing context and fault"
    );
    assert_eq!(report.error.as_ref().map(|e| e.status), Some(400));
    assert_eq!(
        dependent_hits.load(Ordering::SeqCst),
        0,
        "dependent action must NOT run after failed export.schema"
    );
}

#[tokio::test]
async fn competing_fork_preserves_started_tasks_from_losing_branch() {
    let slow_started = Arc::new(AtomicUsize::new(0));
    let slow_finished = Arc::new(AtomicUsize::new(0));

    struct TwoPhaseSpy {
        started: Arc<AtomicUsize>,
        finished: Arc<AtomicUsize>,
    }
    impl NativeFunctionHandler for TwoPhaseSpy {
        fn invoke(
            &self,
            _name: &str,
            _args: Value,
            _input: Value,
        ) -> NativeFuture<'_, Result<Value, WorkflowError>> {
            let started = Arc::clone(&self.started);
            let finished = Arc::clone(&self.finished);
            Box::pin(async move {
                started.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(250)).await;
                finished.fetch_add(1, Ordering::SeqCst);
                Ok(json!({ "slow": true }))
            })
        }
    }

    let wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: trace, name: fork-trace, version: '1.0.0' }
do:
  - race:
      fork:
        compete: true
        branches:
          - slowBranch:
              call: slow_two_phase
          - fastBranch:
              call: fast_delayed
"#,
    )
    .expect("parse");

    let fast_hits = Arc::new(AtomicUsize::new(0));
    let engine = WorkflowEngine::new()
        .with_native_handler(
            "slow_two_phase",
            Arc::new(TwoPhaseSpy {
                started: Arc::clone(&slow_started),
                finished: Arc::clone(&slow_finished),
            }),
        )
        .with_native_handler(
            "fast_delayed",
            Arc::new(SpyFn {
                counter: Arc::clone(&fast_hits),
                delay_ms: 40,
                reply: json!({ "fast": true }),
            }),
        );

    let report = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(report.status, StatusPhase::Completed);
    assert_eq!(report.output, Some(json!({ "fast": true })));
    assert_eq!(
        slow_started.load(Ordering::SeqCst),
        1,
        "independent observer confirms slowBranch actually started"
    );
    assert_eq!(
        slow_finished.load(Ordering::SeqCst),
        0,
        "independent observer confirms slowBranch was cancelled before completion"
    );
    assert!(
        report.started.iter().any(|s| s == "slowBranch"),
        "slowBranch actually started and MUST NOT disappear from report.started: {:?}",
        report.started
    );
}

#[tokio::test]
async fn unrecognized_evaluate_language_rejected_and_adapter_preserves_null_input() {
    // 1. Unrecognized evaluate.language must be rejected explicitly (NOT silently run as jq)
    let bad_lang_yaml = r#"
document: { dsl: '1.1.0', namespace: eval, name: bad-lang, version: '1.0.0' }
evaluate:
  language: javascript
do:
  - step1:
      set: { x: '${ 1 + 1 }' }
"#;
    let parsed = parse_workflow_yaml(bad_lang_yaml);
    match parsed {
        Err(err) => {
            assert!(
                err.to_string().to_lowercase().contains("language")
                    || err.to_string().to_lowercase().contains("javascript"),
                "error should mention unsupported language: {err}"
            );
        }
        Ok(wf) => {
            let report = WorkflowEngine::new()
                .execute(&wf, json!({}))
                .await
                .expect("execute");
            assert_eq!(
                report.status,
                StatusPhase::Faulted,
                "unsupported evaluate.language MUST fail, not silently run as jq"
            );
        }
    }

    // 2. CLI adapter MUST preserve explicit JSON null (as well as false, 0, [], "")
    let echo_wf = r#"
document: { dsl: '1.1.0', namespace: eval, name: echo, version: '1.0.0' }
do:
  - inspect:
      set:
        kind: '${ type }'
        val: '${ . }'
"#;
    let wf = parse_workflow_yaml(echo_wf).expect("parse echo");
    let engine = WorkflowEngine::new();
    let adapter_bin = common::resolve_adapter_binary();

    for (label, req_json, expected_input) in [
        (
            "explicit_null",
            json!({ "definition": echo_wf, "input": null }),
            Value::Null,
        ),
        (
            "explicit_false",
            json!({ "definition": echo_wf, "input": false }),
            json!(false),
        ),
        (
            "explicit_zero",
            json!({ "definition": echo_wf, "input": 0 }),
            json!(0),
        ),
        (
            "explicit_empty_array",
            json!({ "definition": echo_wf, "input": [] }),
            json!([]),
        ),
        (
            "absent_input_defaults_object",
            json!({ "definition": echo_wf }),
            json!({}),
        ),
    ] {
        let lib_rep = engine
            .execute(&wf, expected_input.clone())
            .await
            .expect("lib exec");
        let mut child = Command::new(&adapter_bin)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn adapter");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(serde_json::to_string(&req_json).unwrap().as_bytes())
            .unwrap();
        let out = child.wait_with_output().expect("wait adapter");
        assert!(out.status.success(), "adapter failed for {label}");
        let reply: Value = serde_json::from_slice(&out.stdout).expect("parse reply");
        assert_eq!(
            reply["output"],
            lib_rep.output.unwrap(),
            "adapter diverged from library on {label}: reply={reply}"
        );
    }
}

#[tokio::test]
async fn transport_builder_with_http_does_not_overwrite_with_grpc() {
    let grpc_calls = Arc::new(AtomicUsize::new(0));
    let engine = WorkflowEngine::new()
        .with_grpc(Arc::new(SpyGrpc {
            calls: Arc::clone(&grpc_calls),
        }))
        .with_http(Arc::new(DummyHttp));

    let wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: t, name: grpc-keep, version: '1.0.0' }
do:
  - callPing:
      call: grpc
      with:
        proto:
          endpoint: https://example.test/echo.proto
        service:
          name: demo.Echo
          host: localhost
          port: 50051
        method: Ping
"#,
    )
    .expect("parse");

    let report = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(report.status, StatusPhase::Completed);
    assert_eq!(
        grpc_calls.load(Ordering::SeqCst),
        1,
        "calling with_http() after with_grpc() must NOT silently wipe out the registered GrpcTransport"
    );
    assert_eq!(report.output, Some(json!({ "custom_grpc": true })));
}

#[tokio::test]
async fn structured_task_traces_branch_identity_cancelled_attempts_and_declared_output_order() {
    let slow_started = Arc::new(AtomicUsize::new(0));
    let slow_finished = Arc::new(AtomicUsize::new(0));
    let retry_calls = Arc::new(AtomicUsize::new(0));
    let retry_clone = Arc::clone(&retry_calls);

    struct FlakyOnce(Arc<AtomicUsize>);
    impl NativeFunctionHandler for FlakyOnce {
        fn invoke(
            &self,
            _name: &str,
            _args: Value,
            _input: Value,
        ) -> NativeFuture<'_, Result<Value, WorkflowError>> {
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if n < 2 {
                    Err(WorkflowError::communication(503, "transient"))
                } else {
                    Ok(json!({ "recovered": n + 1 }))
                }
            })
        }
    }

    // 1. Competing fork: task_traces MUST record losing branch's branch identity & Cancelled status!
    let compete_wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: trace, name: trace-detail, version: '1.0.0' }
do:
  - race:
      fork:
        compete: true
        branches:
          - slowB:
              call: slow_op
          - fastB:
              call: fast_op
"#,
    )
    .expect("parse");
    let slow_s = Arc::clone(&slow_started);
    let slow_f = Arc::clone(&slow_finished);
    struct SlowOp(Arc<AtomicUsize>, Arc<AtomicUsize>);
    impl NativeFunctionHandler for SlowOp {
        fn invoke(
            &self,
            _n: &str,
            _a: Value,
            _i: Value,
        ) -> NativeFuture<'_, Result<Value, WorkflowError>> {
            let s = Arc::clone(&self.0);
            let f = Arc::clone(&self.1);
            Box::pin(async move {
                s.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(200)).await;
                f.fetch_add(1, Ordering::SeqCst);
                Ok(json!("slow"))
            })
        }
    }
    let fast_hits = Arc::new(AtomicUsize::new(0));
    let engine = WorkflowEngine::new()
        .with_native_handler("slow_op", Arc::new(SlowOp(slow_s, slow_f)))
        .with_native_handler(
            "fast_op",
            Arc::new(SpyFn {
                counter: fast_hits,
                delay_ms: 35,
                reply: json!("fast"),
            }),
        )
        .with_native_handler("flaky_op", Arc::new(FlakyOnce(retry_clone)));

    let rep = engine.execute(&compete_wf, json!({})).await.expect("exec");
    assert_eq!(rep.status, StatusPhase::Completed);
    assert!(
        rep.task_traces.iter().any(|t| t.task_name == "slowB"
            && t.branch.as_deref() == Some("slowB")
            && t.status == StatusPhase::Running),
        "expected Running trace with branch='slowB': {:?}",
        rep.task_traces
    );
    assert!(
        rep.task_traces.iter().any(|t| t.task_name == "slowB"
            && t.branch.as_deref() == Some("slowB")
            && t.status == StatusPhase::Cancelled),
        "expected Cancelled terminal trace for aborted losing branch 'slowB': {:?}",
        rep.task_traces
    );

    // 2. Non-competing fork finishing in reverse order preserves DECLARED output order!
    let order_wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: trace, name: order-check, version: '1.0.0' }
do:
  - all:
      fork:
        compete: false
        branches:
          - firstSlow:
              call: delay_first
          - secondFast:
              call: delay_second
"#,
    )
    .expect("parse");
    let ord_engine = WorkflowEngine::new()
        .with_native_handler(
            "delay_first",
            Arc::new(SpyFn {
                counter: Arc::new(AtomicUsize::new(0)),
                delay_ms: 60,
                reply: json!("first"),
            }),
        )
        .with_native_handler(
            "delay_second",
            Arc::new(SpyFn {
                counter: Arc::new(AtomicUsize::new(0)),
                delay_ms: 5,
                reply: json!("second"),
            }),
        );
    let ord_rep = ord_engine
        .execute(&order_wf, json!({}))
        .await
        .expect("exec");
    assert_eq!(ord_rep.status, StatusPhase::Completed);
    assert_eq!(
        ord_rep.output,
        Some(json!(["first", "second"])),
        "non-competing fork output MUST follow declaration order even when secondFast finishes first"
    );

    // 3. Retry tracks distinct attempt numbers (1, 2, 3) in task_traces!
    let retry_wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: trace, name: attempts, version: '1.0.0' }
do:
  - guarded:
      try:
        - callFlaky:
            call: flaky_op
      catch:
        retry:
          delay: { milliseconds: 1 }
          limit: { attempt: { count: 3 } }
"#,
    )
    .expect("parse");
    let retry_rep = engine.execute(&retry_wf, json!({})).await.expect("exec");
    assert_eq!(retry_rep.status, StatusPhase::Completed);
    let attempts: Vec<u64> = retry_rep
        .task_traces
        .iter()
        .filter(|t| t.task_name == "callFlaky" && t.status == StatusPhase::Running)
        .map(|t| t.attempt)
        .collect();
    assert_eq!(attempts, vec![1, 2, 3]);
}

#[tokio::test]
async fn listen_foreach_end_and_export_schema_without_as_plus_detached_run() {
    use open_workflow::events::{CloudEvent, EventBus, MemoryEventBus};

    // 1. listen.foreach.do issuing `then: end` stops parent successor!
    let bus = Arc::new(MemoryEventBus::new(16));
    let succ_hits = Arc::new(AtomicUsize::new(0));
    let engine = WorkflowEngine::new()
        .with_event_bus(bus.clone())
        .with_native_handler(
            "spy_after_listen",
            Arc::new(SpyFn {
                counter: Arc::clone(&succ_hits),
                delay_ms: 0,
                reply: json!("bad"),
            }),
        );
    let wf = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: flow, name: listen-end, version: '1.0.0' }
do:
  - waitEv:
      listen:
        to:
          one:
            with: { type: com.demo.stop }
      foreach:
        do:
          - stopNow:
              set: { stopped: true }
              then: end
  - forbiddenAfterListen:
      call: spy_after_listen
"#,
    )
    .expect("parse");

    let pub_bus = bus.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut ev = CloudEvent::new("urn:test", "com.demo.stop", chrono::Utc::now());
        ev.data = Some(json!({ "id": 1 }));
        pub_bus.publish(ev);
    });
    let rep = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(rep.status, StatusPhase::Completed);
    assert_eq!(succ_hits.load(Ordering::SeqCst), 0);

    // 2. listen.foreach.export.schema without export.as validates existing context and faults!
    let wf_bad_ctx = parse_workflow_yaml(
        r#"
document: { dsl: '1.1.0', namespace: schema, name: listen-export-schema, version: '1.0.0' }
do:
  - waitEv:
      listen:
        to:
          one:
            with: { type: com.demo.check }
      foreach:
        export:
          schema:
            format: json
            document:
              type: object
              required: [requiredCtxKey]
  - forbiddenAfter:
      call: spy_after_listen
"#,
    )
    .expect("parse");
    let pub_bus2 = bus.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut ev = CloudEvent::new("urn:test", "com.demo.check", chrono::Utc::now());
        ev.data = Some(json!({ "ok": true }));
        pub_bus2.publish(ev);
    });
    let bad_rep = engine
        .execute(&wf_bad_ctx, json!({ "other": 1 }))
        .await
        .expect("exec");
    assert_eq!(bad_rep.status, StatusPhase::Faulted);
    assert_eq!(bad_rep.error.as_ref().map(|e| e.status), Some(400));
    assert_eq!(succ_hits.load(Ordering::SeqCst), 0);

    // 3. CLI adapter also rejects unrecognized evaluate.language
    let adapter_bin = common::resolve_adapter_binary();
    let mut child = Command::new(adapter_bin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn");
    let bad_req = json!({
        "definition": "document: { dsl: '1.1.0', namespace: x, name: y, version: '1.0.0' }\nevaluate: { language: cel }\ndo: [{ a: { set: { v: 1 } } }]"
    });
    child
        .stdin
        .take()
        .unwrap()
        .write_all(bad_req.to_string().as_bytes())
        .unwrap();
    let out = child.wait_with_output().expect("wait");
    let reply: Value = serde_json::from_slice(&out.stdout).expect("reply");
    assert_eq!(reply["status"], "faulted");
    assert!(
        reply["error"]["detail"]
            .as_str()
            .unwrap_or("")
            .contains("unsupported expression language")
    );
}
