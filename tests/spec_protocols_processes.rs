use open_workflow::error::WorkflowError;
use open_workflow::model::{
    ContainerCleanup, ContainerPullPolicy, parse_task_yaml, parse_workflow_yaml,
};
use open_workflow::process::{
    ContainerExecution, LocalProcessRunner, ProcessFuture, ProcessResult, ProcessRunner,
    ScriptExecution, ShellExecution, ShellGovernance,
};
use open_workflow::runtime::{StatusPhase, WorkflowEngine};
use open_workflow::transport::{
    AsyncApiInboundMessage, MemoryAsyncApiBroker, rewrite_catalog_function_uri, rewrite_git_raw_url,
};
use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_http_server<F>(handler: F) -> String
where
    F: Fn(
            String,
            String,
            Vec<(String, String)>,
            Vec<u8>,
        ) -> (u16, String, Vec<(String, String)>, Vec<u8>)
        + Send
        + Sync
        + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let Ok(n) = socket.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let raw = &buf[..n];
                let header_end = raw
                    .windows(4)
                    .position(|w| w == b"\r\n\r\n")
                    .map(|p| p + 4)
                    .unwrap_or(n);
                let head_str = String::from_utf8_lossy(&raw[..header_end]);
                let mut lines = head_str.lines();
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET").to_owned();
                let path = parts.next().unwrap_or("/").to_owned();
                let mut headers = Vec::new();
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        headers.push((k.trim().to_ascii_lowercase(), v.trim().to_owned()));
                    }
                }
                let body = raw[header_end..].to_vec();
                let (status, ct, extra_hdrs, resp_body) = h(method, path, headers, body);
                let mut resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n",
                    resp_body.len()
                );
                for (k, v) in extra_hdrs {
                    resp.push_str(&format!("{k}: {v}\r\n"));
                }
                resp.push_str("\r\n");
                let _ = socket.write_all(resp.as_bytes()).await;
                let _ = socket.write_all(&resp_body).await;
            });
        }
    });
    format!("http://127.0.0.1:{}", addr.port())
}

#[tokio::test]
async fn live_http_auth_oauth2_oidc_digest_redirect_and_openapi3() {
    let base = spawn_http_server(|method, path, headers, body| {
        if path == "/.well-known/openid-configuration" {
            let host = headers
                .iter()
                .find(|(k, _)| k == "host")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let doc = json!({ "token_endpoint": format!("http://{host}/oauth2/token") });
            return (
                200,
                "application/json".into(),
                vec![],
                doc.to_string().into_bytes(),
            );
        }
        if path == "/oauth2/token" && method == "POST" {
            let doc = json!({ "access_token": "tok-live-99", "token_type": "Bearer" });
            return (
                200,
                "application/json".into(),
                vec![],
                doc.to_string().into_bytes(),
            );
        }
        if path == "/secure" {
            let auth = headers
                .iter()
                .find(|(k, _)| k == "authorization")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let doc = json!({ "auth": auth });
            return (
                200,
                "application/json".into(),
                vec![],
                doc.to_string().into_bytes(),
            );
        }
        if path == "/redir" {
            return (
                302,
                "text/plain".into(),
                vec![("Location".into(), "/secure".into())],
                b"moved".to_vec(),
            );
        }
        if path == "/openapi3.json" {
            let host = headers
                .iter()
                .find(|(k, _)| k == "host")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let doc = json!({
                "openapi": "3.0.3",
                "servers": [{ "url": format!("http://{host}/api") }],
                "paths": {
                    "/items/{id}": {
                        "post": {
                            "operationId": "createItem",
                            "parameters": [
                                { "name": "id", "in": "path", "required": true },
                                { "name": "tag", "in": "query" }
                            ],
                            "requestBody": { "required": true }
                        }
                    }
                }
            });
            return (
                200,
                "application/json".into(),
                vec![],
                doc.to_string().into_bytes(),
            );
        }
        if path == "/api/items/42?tag=gold" && method == "POST" {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let doc = json!({ "created": 42, "received": parsed });
            return (
                200,
                "application/json".into(),
                vec![],
                doc.to_string().into_bytes(),
            );
        }
        (404, "application/json".into(), vec![], b"{}".to_vec())
    })
    .await;

    let engine = WorkflowEngine::new().with_secret("bearerSec", json!({"token": "sec-tok"}));

    // OIDC + $authorization descriptor + redirect:false fails on 302 + OpenAPI 3.0 POST
    let yaml = format!(
        r#"
document:
  dsl: '1.1.0'
  namespace: net
  name: live-http
  version: '1.0.0'
use:
  secrets:
    - bearerSec
  authentications:
    oidcAuth:
      oidc:
        authority: '{base}'
        grant: client_credentials
        client:
          id: wf-client
          secret: wf-secret
          authentication: client_secret_basic
    secretBearer:
      bearer:
        use: bearerSec
    digestAuth:
      digest:
        username: alice
        password: pwd
do:
  - callOidc:
      call: http
      with:
        method: get
        endpoint:
          uri: '{base}/secure'
          authentication:
            use: oidcAuth
      output:
        as:
          authHeader: '${{ .auth }}'
          scheme: '${{ $authorization.scheme }}'
          param: '${{ $authorization.parameter }}'
      export:
        as: '${{ . }}'
  - callDigest:
      call: http
      with:
        method: get
        endpoint:
          uri: '{base}/secure'
          authentication:
            use: digestAuth
      export:
        as: '${{ $context + {{ digestHeader: .auth }} }}'
  - callSecretBearer:
      call: http
      with:
        method: get
        endpoint:
          uri: '{base}/secure'
          authentication:
            use: secretBearer
      export:
        as: '${{ $context + {{ bearerHeader: .auth }} }}'
  - callOpenApi3:
      call: openapi
      with:
        document:
          endpoint: '{base}/openapi3.json'
        operationId: createItem
        parameters:
          id: 42
          tag: gold
          body:
            name: widget
      output:
        as: '${{ $context + {{ api3: . }} }}'
"#
    );
    let wf = parse_workflow_yaml(&yaml).unwrap();
    let rep = engine.execute(&wf, json!({})).await.unwrap();
    assert_eq!(rep.status, StatusPhase::Completed, "err={:?}", rep.error);
    let out = rep.output.unwrap();
    assert_eq!(out["authHeader"], "Bearer tok-live-99");
    assert_eq!(out["scheme"], "Bearer");
    assert_eq!(out["param"], "tok-live-99");
    assert!(out["digestHeader"].as_str().unwrap().starts_with("Digest "));
    assert_eq!(out["bearerHeader"], "Bearer sec-tok");
    assert_eq!(out["api3"]["created"], 42);
    assert_eq!(out["api3"]["received"]["name"], "widget");

    // Redirect: false treats 302 as communication error; redirect: true follows 302
    let redir_false = format!(
        "document:\n  dsl: '1.1.0'\n  namespace: net\n  name: r1\n  version: '1.0.0'\ndo:\n  - r:\n      call: http\n      with:\n        method: get\n        endpoint: '{base}/redir'\n        redirect: false"
    );
    let r_fail = engine
        .execute(&parse_workflow_yaml(&redir_false).unwrap(), json!({}))
        .await
        .unwrap();
    assert_eq!(r_fail.status, StatusPhase::Faulted);
    assert_eq!(r_fail.error.unwrap().status, 302);

    let redir_true = redir_false.replace("redirect: false", "redirect: true");
    let r_ok = engine
        .execute(&parse_workflow_yaml(&redir_true).unwrap(), json!({}))
        .await
        .unwrap();
    assert_eq!(r_ok.status, StatusPhase::Completed);
}

#[tokio::test]
async fn live_a2a_mcp_http_mcp_stdio_asyncapi_grpc_catalog_and_extensions() {
    let base = spawn_http_server(|_method, path, headers, body| {
        if path == "/.well-known/agent-card.json" {
            let host = headers
                .iter()
                .find(|(k, _)| k == "host")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let card = json!({ "name": "demo-agent", "url": format!("http://{host}/a2a") });
            return (200, "application/json".into(), vec![], card.to_string().into_bytes());
        }
        if path == "/a2a" {
            let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let method = req["method"].as_str().unwrap_or("");
            if method == "message/stream" {
                let sse = "data: {\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"chunk\":1}}\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"chunk\":2}}\n\n";
                return (200, "text/event-stream".into(), vec![], sse.as_bytes().to_vec());
            }
            let msg = &req["params"]["message"];
            let resp = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": {
                    "role": msg["role"],
                    "hasId": msg["messageId"].is_string()
                }
            });
            return (200, "application/json".into(), vec![], resp.to_string().into_bytes());
        }
        if path == "/mcp" {
            let req: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let method = req["method"].as_str().unwrap_or("");
            if method == "initialize" {
                let resp = json!({ "jsonrpc": "2.0", "id": req["id"], "result": { "protocolVersion": "2025-06-18" } });
                return (
                    200,
                    "application/json".into(),
                    vec![("Mcp-Session-Id".into(), "sess-77".into())],
                    resp.to_string().into_bytes(),
                );
            }
            let sid = headers
                .iter()
                .find(|(k, _)| k == "mcp-session-id")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let resp = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": { "session": sid, "tool": req["params"]["name"] }
            });
            return (200, "application/json".into(), vec![], resp.to_string().into_bytes());
        }
        if path == "/asyncapi.json" {
            let doc = json!({
                "asyncapi": "3.0.0",
                "servers": { "dev": { "host": "broker.{env}.local", "protocol": "mqtt" } },
                "operations": { "chat": { "channel": { "$ref": "#/channels/room1" } } }
            });
            return (200, "application/json".into(), vec![], doc.to_string().into_bytes());
        }
        if path == "/cat/functions/double/1.0.0/function.yaml" {
            let func_yaml = "set:\n  doubled: '${ .n * 2 }'\n";
            return (200, "application/yaml".into(), vec![], func_yaml.as_bytes().to_vec());
        }
        (404, "application/json".into(), vec![], b"{}".to_vec())
    })
    .await;

    // Verify GitHub/GitLab raw URL rewriting
    assert_eq!(
        rewrite_catalog_function_uri(
            "https://github.com/open-workflow-specification/catalog/tree/main",
            "log",
            "1.0.0"
        ),
        "https://raw.githubusercontent.com/open-workflow-specification/catalog/refs/heads/main/functions/log/1.0.0/function.yaml"
    );
    assert_eq!(
        rewrite_git_raw_url("https://gitlab.com/org/cat/-/tree/main"),
        "https://gitlab.com/org/cat/-/raw/main"
    );

    let broker = Arc::new(MemoryAsyncApiBroker::new());
    broker.enqueue(
        "room1",
        AsyncApiInboundMessage {
            payload: json!({"msg": "hello"}),
            headers: Map::new(),
            correlation_id: Some("c1".to_owned()),
        },
    );
    let engine = WorkflowEngine::new().with_asyncapi_broker(broker.clone());
    engine.default_catalog.register(
        "triple",
        "1.0.0",
        parse_task_yaml("set:\n  tripled: '${ .n * 3 }'\n").unwrap(),
    );

    // 1) A2A send + stream, MCP HTTP, AsyncAPI (memory broker), Catalog, Default catalog, Extensions
    let yaml = format!(
        r#"
document:
  dsl: '1.1.0'
  namespace: proto
  name: all-protocols
  version: '1.0.0'
use:
  catalogs:
    localCat:
      endpoint: '{base}/cat'
  functions:
    addOne:
      set:
        val: '${{ .x + 1 }}'
  extensions:
    - mockIntercept:
        extend: call
        when: '$task.name == "interceptedCall"'
        before:
          - mockIt:
              set:
                mocked: true
              then: exit
do:
  - a2aSend:
      call: a2a
      with:
        method: message/send
        agentCard:
          endpoint: '{base}/.well-known/agent-card.json'
        parameters:
          message:
            parts:
              - kind: text
                text: hi
      export:
        as: '{{ a2aSend: . }}'
  - a2aStream:
      call: a2a
      with:
        method: message/stream
        server: '{base}/a2a'
        parameters:
          message:
            parts:
              - kind: text
                text: stream
      export:
        as: '${{ $context + {{ a2aStream: . }} }}'
  - mcpHttp:
      call: mcp
      with:
        method: tools/call
        parameters:
          name: echoTool
        transport:
          http:
            endpoint: '{base}/mcp'
      export:
        as: '${{ $context + {{ mcpHttp: . }} }}'
  - asyncSub:
      call: asyncapi
      with:
        document:
          endpoint: '{base}/asyncapi.json'
        operation: chat
        server:
          name: dev
          variables:
            env: staging
        subscription:
          consume:
            amount: 1
      export:
        as: '${{ $context + {{ asyncSub: . }} }}'
  - localFunc:
      call: addOne
      with:
        x: 9
      export:
        as: '${{ $context + {{ localFunc: . }} }}'
  - catFunc:
      call: double:1.0.0@localCat
      with:
        n: 6
      export:
        as: '${{ $context + {{ catFunc: . }} }}'
  - defCatFunc:
      call: triple:1.0.0@default
      with:
        n: 5
      export:
        as: '${{ $context + {{ defCatFunc: . }} }}'
  - interceptedCall:
      call: http
      with:
        method: get
        endpoint: 'http://127.0.0.1:1/never-reached'
      output:
        as: '${{ $context + {{ intercepted: . }} }}'
"#
    );
    let wf = parse_workflow_yaml(&yaml).unwrap();
    let rep = engine.execute(&wf, json!({})).await.unwrap();
    assert_eq!(rep.status, StatusPhase::Completed, "err={:?}", rep.error);
    let out = rep.output.unwrap();
    assert_eq!(out["a2aSend"], json!({"role": "user", "hasId": true}));
    assert_eq!(out["a2aStream"], json!([{"chunk": 1}, {"chunk": 2}]));
    assert_eq!(
        out["mcpHttp"],
        json!({"session": "sess-77", "tool": "echoTool"})
    );
    assert_eq!(out["asyncSub"][0]["payload"]["msg"], "hello");
    assert_eq!(out["localFunc"]["val"], 10);
    assert_eq!(out["catFunc"]["doubled"], 12);
    assert_eq!(out["defCatFunc"]["tripled"], 15);
    assert_eq!(out["intercepted"]["mocked"], true);

    // 2) Real MCP STDIO subprocess (Python 3 tiny JSON-RPC server)
    let mcp_stdio_script = r#"import sys, json
for line in sys.stdin:
    req = json.loads(line)
    if req.get("method") == "initialize":
        print(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":"2025-06-18"}}), flush=True)
    elif req.get("method") == "tools/list":
        print(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"tools":[{"name":"ping"}]}}), flush=True)
"#;
    let mcp_stdio_yaml = format!(
        r#"
document:
  dsl: '1.1.0'
  namespace: proto
  name: mcp-stdio
  version: '1.0.0'
do:
  - listTools:
      call: mcp
      with:
        method: tools/list
        transport:
          stdio:
            command: python3
            arguments:
              - '-u'
              - '-c'
              - {script:?}
"#,
        script = mcp_stdio_script
    );
    let stdio_wf = parse_workflow_yaml(&mcp_stdio_yaml).unwrap();
    let stdio_rep = engine.execute(&stdio_wf, json!({})).await.unwrap();
    assert_eq!(
        stdio_rep.status,
        StatusPhase::Completed,
        "err={:?}",
        stdio_rep.error
    );
    assert_eq!(stdio_rep.output.unwrap()["tools"][0]["name"], "ping");
}

struct SpyContainerRunner {
    captured: Arc<Mutex<Vec<ContainerExecution>>>,
    inner: LocalProcessRunner,
}

impl ProcessRunner for SpyContainerRunner {
    fn run_shell(
        &self,
        spec: ShellExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        self.inner.run_shell(spec)
    }

    fn run_script(
        &self,
        spec: ScriptExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        self.inner.run_script(spec)
    }

    fn run_container(
        &self,
        spec: ContainerExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        self.captured.lock().unwrap().push(spec);
        Box::pin(async {
            Ok(ProcessResult {
                code: 0,
                stdout: "container-ok".to_owned(),
                stderr: String::new(),
            })
        })
    }
}

#[tokio::test]
async fn run_shell_script_python_js_container_and_shell_governance() {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let runner = Arc::new(SpyContainerRunner {
        captured: Arc::clone(&captured),
        inner: LocalProcessRunner::new(ShellGovernance::AllowAll),
    });
    let engine = WorkflowEngine::new().with_process_runner(runner);

    let yaml = r#"
document:
  dsl: '1.1.0'
  namespace: proc
  name: run-all
  version: '1.0.0'
do:
  - runShell:
      run:
        shell:
          command: 'read line; echo "$line-$1-$MY_ENV"'
          stdin: 'hello'
          arguments: [ arg1 ]
          environment:
            MY_ENV: env1
        return: all
      export:
        as: '{ shell: . }'
  - runPy:
      run:
        script:
          language: python
          arguments:
            x: 21
          code: 'print(x * 2, end="")'
        return: stdout
      export:
        as: '${ $context + { py: . } }'
  - runJs:
      run:
        script:
          language: js
          arguments:
            who: world
          code: 'process.stdout.write("hi " + who);'
        return: stdout
      export:
        as: '${ $context + { js: . } }'
  - runContainer:
      run:
        container:
          image: alpine:3.20
          command: 'echo ok'
          arguments: [ a, b ]
          pullPolicy: always
          lifetime:
            cleanup: always
        return: stdout
      output:
        as: '${ $context + { container: . } }'
"#;
    let wf = parse_workflow_yaml(yaml).unwrap();
    let rep = engine.execute(&wf, json!({})).await.unwrap();
    assert_eq!(rep.status, StatusPhase::Completed, "err={:?}", rep.error);
    let out = rep.output.unwrap();
    assert_eq!(out["shell"]["code"], 0);
    assert_eq!(
        out["shell"]["stdout"].as_str().unwrap().trim(),
        "hello-arg1-env1"
    );
    assert_eq!(out["py"], "42");
    assert_eq!(out["js"], "hi world");
    assert_eq!(out["container"], "container-ok");

    {
        let recorded = captured.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].image, "alpine:3.20");
        assert_eq!(recorded[0].pull_policy, ContainerPullPolicy::Always);
        assert_eq!(recorded[0].cleanup, ContainerCleanup::Always);
        assert!(recorded[0].name.starts_with("run-all-"));
        assert!(recorded[0].name.ends_with(".proc-runContainer"));
    }

    // ShellGovernance allowlist blocks disallowed commands with 403 authorization
    let mut allowed = HashSet::new();
    allowed.insert("echo".to_owned());
    let restricted_engine = WorkflowEngine::new().with_process_runner(Arc::new(
        LocalProcessRunner::new(ShellGovernance::AllowList(allowed)),
    ));
    let bad_shell = parse_workflow_yaml(
        "document:\n  dsl: '1.1.0'\n  namespace: proc\n  name: blocked\n  version: '1.0.0'\ndo:\n  - s:\n      run:\n        shell:\n          command: 'uname -a'",
    )
    .unwrap();
    let blocked_rep = restricted_engine
        .execute(&bad_shell, json!({}))
        .await
        .unwrap();
    assert_eq!(blocked_rep.status, StatusPhase::Faulted);
    assert_eq!(blocked_rep.error.unwrap().status, 403);
}
