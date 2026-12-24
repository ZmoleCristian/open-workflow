#[cfg(not(all(feature = "http", feature = "process", feature = "grpc")))]
use open_workflow::config::ERROR_TYPE_CONFIGURATION;
use open_workflow::{StatusPhase, WorkflowEngine, parse_workflow_yaml};
use serde_json::json;

#[test]
fn capabilities_match_compiled_feature_profile() {
    let caps = WorkflowEngine::new().capabilities();
    assert_eq!(caps.dsl_version, "1.1.0");
    assert_eq!(caps.expression_languages, vec!["jq"]);
    assert_eq!(caps.helpers_enabled, cfg!(feature = "helpers"));
    assert_eq!(
        caps.default_call_functions.iter().any(|c| c == "http"),
        cfg!(feature = "http")
    );
    assert_eq!(
        caps.default_call_functions.iter().any(|c| c == "openapi"),
        cfg!(feature = "openapi")
    );
    assert_eq!(
        caps.default_call_functions.iter().any(|c| c == "asyncapi"),
        cfg!(feature = "asyncapi")
    );
    assert_eq!(
        caps.default_call_functions.iter().any(|c| c == "grpc"),
        cfg!(feature = "grpc")
    );
    assert_eq!(
        caps.default_call_functions.iter().any(|c| c == "a2a"),
        cfg!(feature = "a2a")
    );
    assert_eq!(
        caps.optional_call_bindings.iter().any(|c| c == "mcp"),
        cfg!(feature = "mcp")
    );
    assert_eq!(
        !caps.builtin_asyncapi_protocols.is_empty(),
        cfg!(feature = "asyncapi")
    );
    if cfg!(feature = "grpc") {
        assert_eq!(caps.grpc_wire_protocol, "http2-protobuf-unary");
    } else {
        assert_eq!(caps.grpc_wire_protocol, "disabled");
    }
    assert!(caps.process_runners.iter().any(|r| r == "workflow"));
    assert_eq!(
        caps.process_runners.iter().any(|r| r == "shell"),
        cfg!(feature = "process")
    );
}

#[tokio::test]
async fn minimal_core_workflow_runs_under_every_feature_profile() {
    let wf = parse_workflow_yaml(
        r#"
document:
  dsl: '1.1.0'
  namespace: core
  name: minimal
  version: '1.0.0'
do:
  - double:
      set:
        out: '${ .n * 2 }'
"#,
    )
    .expect("parse core workflow");
    let engine = WorkflowEngine::new();
    engine.validate_capabilities(&wf).expect("core supported");
    let report = engine.execute(&wf, json!({ "n": 21 })).await.expect("exec");
    assert_eq!(report.status, StatusPhase::Completed);
    assert_eq!(report.output, Some(json!({ "out": 42 })));
}

#[cfg(not(feature = "http"))]
#[tokio::test]
async fn disabled_http_fails_before_first_task_starts() {
    let wf = parse_workflow_yaml(
        r#"
document:
  dsl: '1.1.0'
  namespace: cap
  name: no-http
  version: '1.0.0'
do:
  - firstStep:
      set:
        ran: true
  - fetchStep:
      call: http
      with:
        method: get
        endpoint: https://example.invalid/ping
"#,
    )
    .expect("parse");
    let engine = WorkflowEngine::new();
    let pre = engine.validate_capabilities(&wf);
    assert!(pre.is_err());
    let report = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(report.status, StatusPhase::Faulted);
    assert!(
        report.started.is_empty(),
        "firstStep must not execute when a later step requires disabled http"
    );
    let err = report.error.expect("fault error");
    assert_eq!(err.error_type, ERROR_TYPE_CONFIGURATION);
    assert!(err.detail.unwrap_or_default().contains("http"));
}

#[cfg(not(feature = "process"))]
#[tokio::test]
async fn disabled_process_fails_before_first_task_starts() {
    let wf = parse_workflow_yaml(
        r#"
document:
  dsl: '1.1.0'
  namespace: cap
  name: no-proc
  version: '1.0.0'
do:
  - prepare:
      set:
        ran: true
  - runCmd:
      run:
        shell:
          command: echo hi
"#,
    )
    .expect("parse");
    let engine = WorkflowEngine::new();
    assert!(engine.validate_capabilities(&wf).is_err());
    let report = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(report.status, StatusPhase::Faulted);
    assert!(report.started.is_empty());
    let err = report.error.expect("fault error");
    assert_eq!(err.error_type, ERROR_TYPE_CONFIGURATION);
    assert!(err.detail.unwrap_or_default().contains("process"));
}

#[cfg(not(feature = "grpc"))]
#[tokio::test]
async fn disabled_grpc_fails_before_first_task_starts() {
    let wf = parse_workflow_yaml(
        r#"
document:
  dsl: '1.1.0'
  namespace: cap
  name: no-grpc
  version: '1.0.0'
do:
  - prepare:
      set:
        ran: true
  - callGrpc:
      call: grpc
      with:
        proto:
          endpoint: file:///tmp/demo.proto
        service:
          name: Demo
          host: 127.0.0.1
        method: Ping
"#,
    )
    .expect("parse");
    let engine = WorkflowEngine::new();
    let report = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(report.status, StatusPhase::Faulted);
    assert!(report.started.is_empty());
    let err = report.error.expect("fault error");
    assert_eq!(err.error_type, ERROR_TYPE_CONFIGURATION);
    assert!(err.detail.unwrap_or_default().contains("grpc"));
}

#[cfg(feature = "helpers")]
#[tokio::test]
async fn helpers_profile_loads_yaml_json_calls_handler_and_resumes_checkpoint() {
    use open_workflow::helpers::{
        HelperFuture, HelperRuntime, HostResources, HostTaskError, HostTaskHandler,
        ProcedureLoader, ProcedureOutcome,
    };
    use serde_json::Value;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct EchoHandler {
        calls: Arc<AtomicUsize>,
    }
    impl HostTaskHandler for EchoHandler {
        fn invoke(
            &self,
            args: Value,
            _resources: &HostResources,
        ) -> HelperFuture<'_, Result<Value, HostTaskError>> {
            Box::pin(async move {
                let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(json!({ "call": n, "args": args }))
            })
        }
    }

    let tmp_dir = std::env::temp_dir().join(format!(
        "open_workflow_helpers_profile_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("mkdir");
    std::fs::write(
        tmp_dir.join("child.json"),
        serde_json::to_string(&json!({
            "document": { "dsl": "1.1.0", "namespace": "demo", "name": "child", "version": "1.0.0" },
            "steps": [
                { "label": "child_echo", "op": "call_native", "task": "echo", "with": { "from": "child", "x": "${ .x }" } }
            ]
        }))
        .expect("json"),
    )
    .expect("write json");
    std::fs::write(
        tmp_dir.join("main.yaml"),
        r#"
document:
  dsl: '1.1.0'
  namespace: demo
  name: main
  version: '1.0.0'
steps:
  - label: prep
    bind_as: prepped
    op: call_child
    namespace: demo
    name: child
    version: '1.0.0'
    input: { x: '${ .seed }' }
  - label: pause
    op: handoff
    payload: { ready: '${ $prepped.call }' }
  - label: finish
    op: call_native
    task: echo
    with: { after: '${ $prepped.args.x }' }
"#,
    )
    .expect("write yaml");

    let loader = ProcedureLoader::new();
    loader.load_directory(&tmp_dir).expect("load dir");
    let main_proc = loader.resolve("demo", "main", "1.0.0").expect("resolve");
    let calls = Arc::new(AtomicUsize::new(0));
    let rt = HelperRuntime::new(WorkflowEngine::new())
        .with_loader(loader)
        .register_task(
            "echo",
            Arc::new(EchoHandler {
                calls: Arc::clone(&calls),
            }),
        );

    let cp = match rt
        .run_json(&main_proc, json!({ "seed": 9 }), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected suspended: {other:?}"),
    };
    let serialized = serde_json::to_string(&cp).expect("serialize cp");
    let restored = serde_json::from_str(&serialized).expect("deserialize cp");
    match rt
        .resume_checkpoint_json(restored, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => {
            assert_eq!(value, json!({ "call": 2, "args": { "after": 9 } }));
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
        other => panic!("expected completed: {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
