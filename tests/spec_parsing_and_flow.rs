use open_workflow::config::RuntimeDescriptorConfig;
use open_workflow::model::{parse_workflow_json, parse_workflow_str, parse_workflow_yaml};
use open_workflow::runtime::{StatusPhase, WorkflowEngine};
use serde_json::{Value, json};

#[tokio::test]
async fn yaml_and_json_definitions_execute_identically() {
    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: test
  name: equiv
  version: '1.0.0'
do:
  - stepOne:
      set:
        total: '${ .a + .b }'
  - stepTwo:
      set:
        doubled: '${ .total * 2 }'
"#;
    let json_def = r#"{
  "document": { "dsl": "1.1.0", "namespace": "test", "name": "equiv", "version": "1.0.0" },
  "do": [
    { "stepOne": { "set": { "total": "${ .a + .b }" } } },
    { "stepTwo": { "set": { "doubled": "${ .total * 2 }" } } }
  ]
}"#;
    let wf_yaml = parse_workflow_yaml(yaml).unwrap();
    let wf_json = parse_workflow_json(json_def).unwrap();
    let engine = WorkflowEngine::new();
    let r1 = engine
        .execute(&wf_yaml, json!({"a": 3, "b": 4}))
        .await
        .unwrap();
    let r2 = engine
        .execute(&wf_json, json!({"a": 3, "b": 4}))
        .await
        .unwrap();
    assert_eq!(r1.status, StatusPhase::Completed);
    assert_eq!(r2.status, StatusPhase::Completed);
    assert_eq!(r1.output, Some(json!({"doubled": 14})));
    assert_eq!(r1.output, r2.output);
    assert_eq!(r1.started, vec!["stepOne", "stepTwo"]);
    assert_eq!(r1.started, r2.started);
}

#[test]
fn validation_rejects_invalid_definitions() {
    let bad_cases = vec![
        (
            "bad_semver",
            "document:\n  dsl: 'not-a-ver'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "bad_namespace",
            "document:\n  dsl: '1.1.0'\n  namespace: '-bad'\n  name: b\n  version: '1.0.0'\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "unknown_top_prop",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\nunknownProp: 1\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "cross_scope_jump",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - outer:\n      do:\n        - inner:\n            set: { x: 1 }\n            then: sibling\n  - sibling:\n      set: { y: 2 }",
        ),
        (
            "duplicate_task_name",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - dup:\n      set: { x: 1 }\n  - dup:\n      set: { x: 2 }",
        ),
        (
            "two_switch_defaults",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - sw:\n      switch:\n        - d1:\n            then: end\n        - d2:\n            then: end",
        ),
        (
            "schedule_read_without_on",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\nschedule:\n  every:\n    seconds: 5\n  read: envelope\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "container_eventually_no_after",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - c:\n      run:\n        container:\n          image: alpine\n          lifetime:\n            cleanup: eventually",
        ),
        (
            "container_always_with_after",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - c:\n      run:\n        container:\n          image: alpine\n          lifetime:\n            cleanup: always\n            after:\n              seconds: 5",
        ),
        (
            "unknown_timeout_ref",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ntimeout: missing\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "unknown_retry_ref",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - t:\n      try:\n        - a:\n            set: { x: 1 }\n      catch:\n        retry: missing",
        ),
        (
            "unknown_error_ref",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - r:\n      raise:\n        error: missing",
        ),
        (
            "top_level_auth_use",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\nuse:\n  authentications:\n    a:\n      use: b\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "invalid_oauth2_grant",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\nuse:\n  authentications:\n    o:\n      oauth2:\n        authority: https://auth.example.com\n        grant: bogus\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "private_key_jwt_no_assertion",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\nuse:\n  authentications:\n    o:\n      oauth2:\n        authority: https://auth.example.com\n        grant: client_credentials\n        client:\n          id: c1\n          authentication: private_key_jwt\ndo:\n  - t:\n      set: { x: 1 }",
        ),
        (
            "invalid_iso8601",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - w:\n      wait: NOT_ISO",
        ),
        (
            "whitespace_literal_uri",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - c:\n      call: http\n      with:\n        method: get\n        endpoint: 'https://example.com/has space'",
        ),
        (
            "invalid_grpc_host",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - g:\n      call: grpc\n      with:\n        proto:\n          endpoint: file:///a.proto\n        service:\n          name: Svc\n          host: '-bad-host'\n        method: Ping",
        ),
        (
            "invalid_asyncapi_protocol",
            "document:\n  dsl: '1.1.0'\n  namespace: a\n  name: b\n  version: '1.0.0'\ndo:\n  - a:\n      call: asyncapi\n      with:\n        document:\n          endpoint: https://example.com/async.yaml\n        operation: op1\n        protocol: carrier-pigeon\n        message:\n          payload: { a: 1 }",
        ),
    ];
    for (label, yaml) in bad_cases {
        let res = parse_workflow_yaml(yaml);
        assert!(
            res.is_err(),
            "expected validation failure for '{label}', got Ok"
        );
    }
}

#[tokio::test]
async fn expressions_support_strict_loose_interpolation_descriptors_and_no_input_injection() {
    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: ns1
  name: expr-test
  version: '1.2.3'
use:
  secrets:
    - apiKey
do:
  - inspect:
      set:
        greeting: 'Hello ${ .name } from ${ $runtime.name }!'
        wfName: '${ $workflow.definition.document.name }'
        wfRawName: '${ $workflow.input.name }'
        taskRef: '${ $task.reference }'
        taskName: '${ $task.name }'
        hasStartedAt: '${ $workflow.startedAt.epoch.milliseconds > 0 }'
        secretVal: '${ $secrets.apiKey }'
        untouchedInput: '${ .untrusted }'
"#;
    let wf = parse_workflow_str(yaml).unwrap();
    let rt_cfg = RuntimeDescriptorConfig {
        name: "custom-rt".to_owned(),
        ..Default::default()
    };
    let engine = WorkflowEngine::new()
        .with_runtime_descriptor(rt_cfg)
        .with_secret("apiKey", json!("s3cr3t"));

    let report = engine
        .execute(&wf, json!({"name": "Alice", "untrusted": "${ 1 + 1 }"}))
        .await
        .unwrap();
    assert_eq!(report.status, StatusPhase::Completed);
    let out = report.output.unwrap();
    assert_eq!(out["greeting"], "Hello Alice from custom-rt!");
    assert_eq!(out["wfName"], "expr-test");
    assert_eq!(out["wfRawName"], "Alice");
    assert_eq!(out["taskRef"], "/do/0/inspect");
    assert_eq!(out["taskName"], "inspect");
    assert_eq!(out["hasStartedAt"], true);
    assert_eq!(out["secretVal"], "s3cr3t");
    assert_eq!(out["untouchedInput"], "${ 1 + 1 }");

    let loose_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: ns1
  name: loose-test
  version: '1.0.0'
evaluate:
  mode: loose
do:
  - evalLoose:
      set:
        sum: '.a + .b'
        plain: 'not valid jq @@@'
"#;
    let loose_wf = parse_workflow_yaml(loose_yaml).unwrap();
    let loose_report = engine
        .execute(&loose_wf, json!({"a": 10, "b": 5}))
        .await
        .unwrap();
    assert_eq!(loose_report.status, StatusPhase::Completed);
    assert_eq!(
        loose_report.output,
        Some(json!({"sum": 15, "plain": "not valid jq @@@"}))
    );
}

#[tokio::test]
async fn undeclared_or_missing_secret_raises_authorization_403() {
    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: ns1
  name: secret-fail
  version: '1.0.0'
do:
  - readSecret:
      set:
        stolen: '${ $secrets.hidden }'
"#;
    let wf = parse_workflow_yaml(yaml).unwrap();
    let engine = WorkflowEngine::new().with_secret("hidden", json!("nope"));
    let report = engine.execute(&wf, json!({})).await.unwrap();
    assert_eq!(report.status, StatusPhase::Faulted);
    let err = report.error.unwrap();
    assert_eq!(
        err.error_type,
        "https://open-workflow-specification.org/spec/1.0.0/errors/authorization"
    );
    assert_eq!(err.status, 403);
}

#[tokio::test]
async fn data_flow_11_stage_order_and_task_schemas() {
    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: df
  name: full-data-flow
  version: '1.0.0'
input:
  schema:
    format: json
    document:
      type: object
      required: [ raw ]
      properties:
        raw:
          type: integer
  from: '{ n: (.raw + 1) }'
output:
  as: '{ final: (.doubled + $context.bonus) }'
  schema:
    format: json
    document:
      type: object
      required: [ final ]
      properties:
        final:
          type: integer
do:
  - compute:
      input:
        schema:
          format: json
          document:
            type: object
            required: [ n ]
        from: '.n'
      set:
        doubled: '${ . * 2 }'
      output:
        as: '{ doubled: (.doubled + 10) }'
        schema:
          format: json
          document:
            type: object
            required: [ doubled ]
      export:
        as: '{ bonus: ($output.doubled - $input) }'
        schema:
          format: json
          document:
            type: object
            required: [ bonus ]
"#;
    let wf = parse_workflow_yaml(yaml).unwrap();
    let engine = WorkflowEngine::new();
    let report = engine.execute(&wf, json!({"raw": 4})).await.unwrap();
    assert_eq!(report.status, StatusPhase::Completed);
    // raw=4 -> wf input.from n=5 -> task input.from 5 -> set doubled=10 -> task output.as doubled=20
    // -> export bonus = 20 - 5 = 15 -> wf output.as final = 20 + 15 = 35
    assert_eq!(report.output, Some(json!({"final": 35})));

    let bad_export = yaml.replace("required: [ bonus ]", "required: [ missing_field ]");
    let bad_wf = parse_workflow_yaml(&bad_export).unwrap();
    let bad_report = engine.execute(&bad_wf, json!({"raw": 4})).await.unwrap();
    assert_eq!(bad_report.status, StatusPhase::Faulted);
    assert_eq!(bad_report.error.unwrap().status, 400);
}

#[tokio::test]
async fn subworkflow_latest_version_resolution_and_mutation_detection() {
    let parent_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: app
  name: parent
  version: '1.0.0'
do:
  - callChild:
      run:
        workflow:
          namespace: app
          name: worker
          version: latest
          input:
            x: '${ .x }'
  - route:
      switch:
        - high:
            when: '.ver == 2 and .val > 10'
            then: accept
        - fallback:
            then: reject
  - accept:
      set:
        decision: accepted
      then: end
  - reject:
      set:
        decision: rejected
"#;
    let child_v1 = r#"
document:
  dsl: '1.1.0'
  namespace: app
  name: worker
  version: '1.0.0'
do:
  - calc:
      set:
        ver: 1
        val: '${ .x }'
"#;
    let child_v2 = r#"
document:
  dsl: '1.1.0'
  namespace: app
  name: worker
  version: '2.1.0'
do:
  - calc:
      set:
        ver: 2
        val: '${ .x * 3 }'
"#;
    let parent = parse_workflow_yaml(parent_yaml).unwrap();
    let engine = WorkflowEngine::new();
    engine
        .register_workflow(parse_workflow_yaml(child_v1).unwrap())
        .unwrap();
    engine
        .register_workflow(parse_workflow_yaml(child_v2).unwrap())
        .unwrap();

    let ok_rep = engine.execute(&parent, json!({"x": 5})).await.unwrap();
    assert_eq!(ok_rep.status, StatusPhase::Completed);
    assert_eq!(ok_rep.output, Some(json!({"decision": "accepted"})));
    assert_eq!(ok_rep.started, vec!["callChild", "route", "accept"]);

    let low_rep = engine.execute(&parent, json!({"x": 2})).await.unwrap();
    assert_eq!(low_rep.status, StatusPhase::Completed);
    assert_eq!(low_rep.output, Some(json!({"decision": "rejected"})));
    assert_eq!(low_rep.started, vec!["callChild", "route", "reject"]);

    // Inline for collection + nested scope isolation
    let for_yaml = r#"
document:
  dsl: '1.1.0'
  namespace: app
  name: inline-for
  version: '1.0.0'
do:
  - outer:
      for:
        each: x
        in: [10, 20, 30]
        at: i
      while: '${ $i < 2 }'
      do:
        - step:
            set:
              sum: '${ (.sum // 0) + $x }'
"#;
    let for_wf = parse_workflow_yaml(for_yaml).unwrap();
    let for_rep = engine
        .execute(&for_wf, Value::Object(Default::default()))
        .await
        .unwrap();
    assert_eq!(for_rep.output, Some(json!({"sum": 30})));
    assert_eq!(for_rep.started, vec!["outer", "step", "step"]);
}

#[tokio::test]
async fn mutation_checks_detect_guard_limit_result_type_and_branch_changes() {
    let engine = WorkflowEngine::new();

    // 1. Guard mutation: if: '.run == true' vs '.run == false'
    let guard_base = |cond: &str| {
        parse_workflow_yaml(&format!(
            r#"
document: {{ dsl: '1.1.0', namespace: mut, name: guard, version: '1.0.0' }}
do:
  - guarded:
      if: '{cond}'
      set: {{ ran: true }}
"#
        ))
        .unwrap()
    };
    let g_true = engine
        .execute(&guard_base(".run == true"), json!({"run": true}))
        .await
        .unwrap();
    let g_mut = engine
        .execute(&guard_base(".run == false"), json!({"run": true}))
        .await
        .unwrap();
    assert_eq!(g_true.started, vec!["guarded"]);
    assert_eq!(g_true.output, Some(json!({"ran": true})));
    assert!(g_mut.started.is_empty());
    assert_eq!(g_mut.output, Some(json!({"run": true})));

    // 2. Iteration limit mutation: $i < 2 vs $i < 1
    let iter_wf = |cap: usize| {
        parse_workflow_yaml(&format!(
            r#"
document: {{ dsl: '1.1.0', namespace: mut, name: iter, version: '1.0.0' }}
do:
  - loop:
      for: {{ each: x, in: [1, 2, 3], at: i }}
      while: '${{ $i < {cap} }}'
      do:
        - add:
            set: {{ total: '${{ (.total // 0) + $x }}' }}
"#
        ))
        .unwrap()
    };
    let i2 = engine.execute(&iter_wf(2), json!({})).await.unwrap();
    let i1 = engine.execute(&iter_wf(1), json!({})).await.unwrap();
    assert_eq!(i2.output, Some(json!({"total": 3})));
    assert_eq!(i1.output, Some(json!({"total": 1})));
    assert_ne!(i2.started.len(), i1.started.len());

    // 3. Result type mutation detected by output schema validation
    let typed_wf = |val: &str| {
        parse_workflow_yaml(&format!(
            r#"
document: {{ dsl: '1.1.0', namespace: mut, name: typed, version: '1.0.0' }}
output:
  schema:
    document:
      type: object
      required: [score]
      properties:
        score: {{ type: integer }}
do:
  - produce:
      set: {{ score: {val} }}
"#
        ))
        .unwrap()
    };
    let t_ok = engine.execute(&typed_wf("42"), json!({})).await.unwrap();
    let t_bad = engine
        .execute(&typed_wf("\"forty-two\""), json!({}))
        .await
        .unwrap();
    assert_eq!(t_ok.status, StatusPhase::Completed);
    assert_eq!(t_bad.status, StatusPhase::Faulted);
    assert_eq!(t_bad.error.as_ref().map(|e| e.status), Some(400));

    // 4. Branch mutation detected in both output and started trace
    let branch_wf = |target: &str| {
        parse_workflow_yaml(&format!(
            r#"
document: {{ dsl: '1.1.0', namespace: mut, name: branch, version: '1.0.0' }}
do:
  - decide:
      switch:
        - hit:
            when: '.pick == 1'
            then: {target}
        - other:
            then: b
  - a:
      set: {{ branch: a }}
      then: end
  - b:
      set: {{ branch: b }}
"#
        ))
        .unwrap()
    };
    let b_a = engine
        .execute(&branch_wf("a"), json!({"pick": 1}))
        .await
        .unwrap();
    let b_mut = engine
        .execute(&branch_wf("b"), json!({"pick": 1}))
        .await
        .unwrap();
    assert_eq!(b_a.started, vec!["decide", "a"]);
    assert_eq!(b_a.output, Some(json!({"branch": "a"})));
    assert_eq!(b_mut.started, vec!["decide", "b"]);
    assert_eq!(b_mut.output, Some(json!({"branch": "b"})));
}
