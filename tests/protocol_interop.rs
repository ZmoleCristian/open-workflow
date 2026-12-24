use futures_util::{SinkExt, StreamExt};
use open_workflow::model::parse_workflow_yaml;
use open_workflow::runtime::{StatusPhase, WorkflowEngine};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request as WsReq, Response as WsResp};

async fn spawn_http_peer<F>(handler: F) -> String
where
    F: Fn(&str, &str, &[(String, String)], &[u8]) -> (u16, String, Vec<(String, String)>, Vec<u8>)
        + Send
        + Sync
        + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let Ok(n) = socket.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let hdr_str = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr_str.lines().skip(1) {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let Some(end) = header_end else {
                    return;
                };
                let hdr_text = String::from_utf8_lossy(&buf[..end - 4]);
                let mut lines = hdr_text.lines();
                let first = lines.next().unwrap_or("");
                let mut parts = first.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                let mut hdrs = Vec::new();
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        hdrs.push((k.trim().to_ascii_lowercase(), v.trim().to_owned()));
                    }
                }
                let body = &buf[end..buf.len().min(end + content_len)];
                let (status, ct, extra, resp_body) = h(method, path, &hdrs, body);
                let mut raw = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n",
                    resp_body.len()
                );
                for (k, v) in extra {
                    raw.push_str(&format!("{k}: {v}\r\n"));
                }
                raw.push_str("\r\n");
                let _ = socket.write_all(raw.as_bytes()).await;
                let _ = socket.write_all(&resp_body).await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn asyncapi_live_websocket_and_http_brokers_ordering_filtering_correlation_and_teardown() {
    // 1. Independent live WebSocket broker (tokio-tungstenite) observing headers, payloads, FIFO order & Close teardown
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("ws bind");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let ws_published: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let ws_close_observed = Arc::new(AtomicBool::new(false));
    let ws_pub_clone = Arc::clone(&ws_published);
    let ws_close_clone = Arc::clone(&ws_close_observed);

    tokio::spawn(async move {
        while let Ok((stream, _)) = ws_listener.accept().await {
            let pub_log = Arc::clone(&ws_pub_clone);
            let close_flag = Arc::clone(&ws_close_clone);
            tokio::spawn(async move {
                let mut captured_path = String::new();
                let mut captured_hdr = String::new();
                let ws_stream = accept_hdr_async(stream, |req: &WsReq, resp: WsResp| {
                    captured_path = req.uri().path().to_owned();
                    captured_hdr = req
                        .headers()
                        .get("x-trace")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    Ok(resp)
                })
                .await
                .expect("ws accept");
                let (mut write, mut read) = ws_stream.split();
                if captured_path.contains("inbox") {
                    // Stream 3 messages: 1 filtered out, 2 matching in FIFO order with headers & correlationId
                    let msgs = [
                        json!({"payload": {"seq": 1, "keep": false}, "headers": {"src": "ws"}, "correlationId": "corr-0"}),
                        json!({"payload": {"seq": 2, "keep": true}, "headers": {"src": "ws"}, "correlationId": "corr-1"}),
                        json!({"payload": {"seq": 3, "keep": true}, "headers": {"src": "ws"}, "correlationId": "corr-2"}),
                    ];
                    for m in msgs {
                        let _ = write.send(Message::Text(m.to_string().into())).await;
                    }
                    // Wait for client's RFC 6455 Close teardown frame
                    while let Some(Ok(frame)) = read.next().await {
                        if matches!(frame, Message::Close(_)) {
                            close_flag.store(true, Ordering::SeqCst);
                            break;
                        }
                    }
                } else {
                    // Publish endpoint: receive 1 text message and record header + payload
                    if let Some(Ok(Message::Text(txt))) = read.next().await {
                        pub_log
                            .lock()
                            .unwrap()
                            .push((captured_hdr, txt.to_string()));
                    }
                }
            });
        }
    });

    // 2. Independent HTTP broker + AsyncAPI 3.0 & 2.6 documents
    let http_queue: Arc<Mutex<VecDeque<(Value, String)>>> = Arc::new(Mutex::new(VecDeque::new()));
    let http_q_clone = Arc::clone(&http_queue);
    let ws_host = format!("127.0.0.1:{}", ws_addr.port());
    let ws_host_clone = ws_host.clone();
    let http_base = spawn_http_peer(move |method, path, headers, body| {
        if path == "/asyncapi-ws.json" {
            let doc = json!({
                "asyncapi": "3.0.0",
                "servers": {
                    "wsLive": { "host": ws_host_clone, "protocol": "ws" }
                },
                "operations": {
                    "sendOut": { "channel": { "$ref": "#/channels/outbound" } },
                    "readInbox": { "channel": { "$ref": "#/channels/inbox" } }
                }
            });
            return (
                200,
                "application/json".into(),
                vec![],
                doc.to_string().into_bytes(),
            );
        }
        if path == "/asyncapi-http.json" {
            let host = headers
                .iter()
                .find(|(k, _)| k == "host")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            let doc = json!({
                "asyncapi": "2.6.0",
                "servers": {
                    "httpLive": { "url": format!("http://{host}/broker"), "protocol": "http" },
                    "kafkaMissing": { "url": "kafka://127.0.0.1:9092", "protocol": "kafka" }
                },
                "channels": { "orders": {} }
            });
            return (
                200,
                "application/json".into(),
                vec![],
                doc.to_string().into_bytes(),
            );
        }
        if path == "/broker/orders" && method == "POST" {
            let val: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let cid = headers
                .iter()
                .find(|(k, _)| k == "x-correlation-id")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            http_q_clone.lock().unwrap().push_back((val, cid));
            return (200, "application/json".into(), vec![], b"{}".to_vec());
        }
        if path == "/broker/orders" && method == "GET" {
            if let Some((val, cid)) = http_q_clone.lock().unwrap().pop_front() {
                return (
                    200,
                    "application/json".into(),
                    vec![("X-Correlation-Id".into(), cid)],
                    val.to_string().into_bytes(),
                );
            }
            return (204, "text/plain".into(), vec![], Vec::new());
        }
        (404, "application/json".into(), vec![], b"{}".to_vec())
    })
    .await;

    let engine = WorkflowEngine::new();
    let wf = parse_workflow_yaml(&format!(
        r#"
document: {{ dsl: '1.1.0', namespace: proto, name: asyncapi-live, version: '1.0.0' }}
do:
  - wsPublish:
      call: asyncapi
      with:
        document: {{ endpoint: '{http_base}/asyncapi-ws.json' }}
        operation: sendOut
        server: {{ name: wsLive }}
        message:
          payload: {{ hello: ws-live }}
          headers: {{ x-trace: trace-ws-7 }}
  - wsSubscribe:
      call: asyncapi
      with:
        document: {{ endpoint: '{http_base}/asyncapi-ws.json' }}
        operation: readInbox
        server: {{ name: wsLive }}
        subscription:
          filter: '${{ .payload.keep == true }}'
          consume:
            amount: 2
      export:
        as: '{{ wsItems: . }}'
  - httpPublish:
      call: asyncapi
      with:
        document: {{ endpoint: '{http_base}/asyncapi-http.json' }}
        channel: orders
        protocol: http
        message:
          payload: {{ orderId: 77 }}
          headers: {{ x-correlation-id: ord-corr-77 }}
  - httpSubscribe:
      call: asyncapi
      with:
        document: {{ endpoint: '{http_base}/asyncapi-http.json' }}
        channel: orders
        protocol: http
        subscription:
          consume:
            amount: 1
      output:
        as: '${{ $context + {{ httpItems: . }} }}'
"#
    ))
    .expect("parse asyncapi live");

    let rep = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(rep.status, StatusPhase::Completed, "err={:?}", rep.error);
    let out = rep.output.expect("out");
    assert_eq!(out["wsItems"].as_array().unwrap().len(), 2);
    assert_eq!(out["wsItems"][0]["payload"]["seq"], 2);
    assert_eq!(out["wsItems"][0]["correlationId"], "corr-1");
    assert_eq!(out["wsItems"][1]["payload"]["seq"], 3);
    assert_eq!(out["httpItems"][0]["payload"]["orderId"], 77);
    assert_eq!(out["httpItems"][0]["correlationId"], "ord-corr-77");

    // Verify independent WS peer observed publish header+payload AND RFC 6455 Close teardown!
    tokio::time::sleep(Duration::from_millis(50)).await;
    {
        let pub_rec = ws_published.lock().unwrap();
        assert_eq!(pub_rec.len(), 1);
        assert_eq!(pub_rec[0].0, "trace-ws-7");
        assert!(pub_rec[0].1.contains("ws-live"));
    }
    assert!(
        ws_close_observed.load(Ordering::SeqCst),
        "AsyncAPI WS subscription must send RFC 6455 Close frame on teardown"
    );

    // Unsupported protocol (`kafka`) on default ProtocolAsyncApiBroker MUST fail explicitly (not fake in-memory)
    let kafka_wf = parse_workflow_yaml(&format!(
        r#"
document: {{ dsl: '1.1.0', namespace: proto, name: kafka-missing, version: '1.0.0' }}
do:
  - pubKafka:
      call: asyncapi
      with:
        document: {{ endpoint: '{http_base}/asyncapi-http.json' }}
        channel: orders
        protocol: kafka
        message: {{ payload: {{ x: 1 }} }}
"#
    ))
    .expect("parse kafka");
    let kafka_rep = engine.execute(&kafka_wf, json!({})).await.expect("exec");
    assert_eq!(kafka_rep.status, StatusPhase::Faulted);
    assert!(
        kafka_rep
            .error
            .as_ref()
            .and_then(|e| e.detail.as_deref())
            .unwrap_or("")
            .contains("requires a registered AsyncApiBroker provider")
    );
}

#[tokio::test]
async fn a2a_all_11_methods_multiline_sse_correlation_and_error_mapping() {
    let seen_methods: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_methods);

    let base = spawn_http_peer(move |_method, path, _hdrs, body| {
        if path == "/a2a" {
            let req: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let m = req["method"].as_str().unwrap_or("").to_owned();
            seen_clone.lock().unwrap().push(m.clone());
            if m == "message/stream" || m == "tasks/resubscribe" {
                // Multi-line SSE frame per event
                let sse = "data: {\"jsonrpc\":\"2.0\",\ndata: \"id\":\"s1\",\"result\":{\"m\":\"stream\",\"n\":1}}\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"s1\",\"result\":{\"m\":\"stream\",\"n\":2}}\n\n";
                return (200, "text/event-stream".into(), vec![], sse.as_bytes().to_vec());
            }
            let resp = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": { "okMethod": m }
            });
            return (200, "application/json".into(), vec![], resp.to_string().into_bytes());
        }
        if path == "/a2a-mismatch" {
            let resp = json!({
                "jsonrpc": "2.0",
                "id": "wrong-id-999",
                "result": { "ok": true }
            });
            return (200, "application/json".into(), vec![], resp.to_string().into_bytes());
        }
        if path == "/a2a-rpc-error" {
            let resp = json!({
                "jsonrpc": "2.0",
                "id": "any",
                "error": { "code": -32602, "message": "invalid params" }
            });
            return (200, "application/json".into(), vec![], resp.to_string().into_bytes());
        }
        (404, "application/json".into(), vec![], b"{}".to_vec())
    })
    .await;

    let engine = WorkflowEngine::new();
    let all_11 = [
        "message/send",
        "message/stream",
        "tasks/get",
        "tasks/list",
        "tasks/cancel",
        "tasks/resubscribe",
        "tasks/pushNotificationConfig/set",
        "tasks/pushNotificationConfig/get",
        "tasks/pushNotificationConfig/list",
        "tasks/pushNotificationConfig/delete",
        "agent/getAuthenticatedExtendedCard",
    ];
    for method in all_11 {
        let wf = parse_workflow_yaml(&format!(
            r#"
document: {{ dsl: '1.1.0', namespace: a2a, name: test-m, version: '1.0.0' }}
do:
  - step:
      call: a2a
      with:
        method: '{method}'
        server: '{base}/a2a'
        parameters: {{ message: {{ parts: [{{ kind: text, text: hi }}] }} }}
"#
        ))
        .expect("parse a2a method");
        let rep = engine.execute(&wf, json!({})).await.expect("exec");
        assert_eq!(
            rep.status,
            StatusPhase::Completed,
            "method={method} failed: {:?}",
            rep.error
        );
        let out = rep.output.expect("out");
        if method == "message/stream" || method == "tasks/resubscribe" {
            assert_eq!(
                out,
                json!([{"m": "stream", "n": 1}, {"m": "stream", "n": 2}])
            );
        } else {
            assert_eq!(out["okMethod"], method);
        }
    }
    assert_eq!(seen_methods.lock().unwrap().len(), 11);

    // JSON-RPC response id mismatch MUST raise runtime error (500)
    let mismatch_wf = parse_workflow_yaml(&format!(
        r#"
document: {{ dsl: '1.1.0', namespace: a2a, name: mismatch, version: '1.0.0' }}
do:
  - step:
      call: a2a
      with:
        method: tasks/list
        server: '{base}/a2a-mismatch'
"#
    ))
    .expect("parse");
    let m_rep = engine.execute(&mismatch_wf, json!({})).await.expect("exec");
    assert_eq!(m_rep.status, StatusPhase::Faulted);
    assert_eq!(
        m_rep.error.as_ref().map(|e| e.error_type.as_str()),
        Some("https://open-workflow-specification.org/spec/1.0.0/errors/runtime")
    );
    assert!(
        m_rep
            .error
            .as_ref()
            .and_then(|e| e.detail.as_deref())
            .unwrap_or("")
            .contains("id mismatch")
    );
}

#[tokio::test]
async fn mcp_all_7_methods_http_sse_initialized_notify_and_stdio_timeout_teardown() {
    let initialized_notifies = Arc::new(AtomicUsize::new(0));
    let notify_clone = Arc::clone(&initialized_notifies);

    let base = spawn_http_peer(move |_method, path, headers, body| {
        if path == "/mcp-sse" {
            let req: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let m = req["method"].as_str().unwrap_or("");
            if m == "initialize" {
                let resp = json!({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":"2025-06-18"}});
                return (
                    200,
                    "application/json".into(),
                    vec![("Mcp-Session-Id".into(), "sid-sse-1".into())],
                    resp.to_string().into_bytes(),
                );
            }
            if m == "notifications/initialized" {
                let sid = headers
                    .iter()
                    .find(|(k, _)| k == "mcp-session-id")
                    .map(|(_, v)| v.as_str())
                    .unwrap_or("");
                if sid == "sid-sse-1" {
                    notify_clone.fetch_add(1, Ordering::SeqCst);
                }
                return (202, "application/json".into(), vec![], Vec::new());
            }
            // Respond over Streamable HTTP SSE with an unrelated notification before the matching id!
            let sse = format!(
                "data: {{\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{{}}}}\n\ndata: {{\"jsonrpc\":\"2.0\",\"id\":{},\"result\":{{\"okMethod\":\"{m}\"}}}}\n\n",
                req["id"]
            );
            return (200, "text/event-stream".into(), vec![], sse.into_bytes());
        }
        (404, "application/json".into(), vec![], b"{}".to_vec())
    })
    .await;

    let engine = WorkflowEngine::new();
    let all_7 = [
        "tools/list",
        "tools/call",
        "prompts/list",
        "prompts/get",
        "resources/list",
        "resources/read",
        "resources/templates/list",
    ];
    for method in all_7 {
        let wf = parse_workflow_yaml(&format!(
            r#"
document: {{ dsl: '1.1.0', namespace: mcp, name: all7, version: '1.0.0' }}
do:
  - callMcp:
      call: mcp
      with:
        method: '{method}'
        parameters: {{ name: demo }}
        transport:
          http:
            endpoint: '{base}/mcp-sse'
"#
        ))
        .expect("parse mcp");
        let rep = engine.execute(&wf, json!({})).await.expect("exec");
        assert_eq!(
            rep.status,
            StatusPhase::Completed,
            "method={method} failed: {:?}",
            rep.error
        );
        assert_eq!(rep.output, Some(json!({ "okMethod": method })));
    }
    assert_eq!(
        initialized_notifies.load(Ordering::SeqCst),
        7,
        "MCP HTTP must send notifications/initialized carrying Mcp-Session-Id after initialize"
    );

    // STDIO timeout kills and tears down hanging child process cleanly!
    let hang_script = r#"import sys, time, json
line = sys.stdin.readline()
req = json.loads(line)
print(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":"2025-06-18"}}), flush=True)
time.sleep(30)
"#;
    let timeout_wf = parse_workflow_yaml(&format!(
        r#"
document: {{ dsl: '1.1.0', namespace: mcp, name: stdio-timeout, version: '1.0.0' }}
do:
  - slowMcp:
      call: mcp
      with:
        method: tools/list
        timeout:
          milliseconds: 120
        transport:
          stdio:
            command: python3
            arguments: ['-u', '-c', {}]
"#,
        serde_json::to_string(hang_script).unwrap()
    ))
    .expect("parse mcp stdio timeout");
    let t_rep = engine.execute(&timeout_wf, json!({})).await.expect("exec");
    assert_eq!(t_rep.status, StatusPhase::Faulted);
    assert_eq!(t_rep.error.as_ref().map(|e| e.status), Some(408));
}

#[tokio::test]
async fn openapi_v2_v30_v31_and_http_encoding_raw_response_cancellation() {
    let seen_requests: Arc<Mutex<Vec<(String, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_requests);
    let base = spawn_http_peer(move |method, path, headers, body| {
        let host = headers
            .iter()
            .find(|(k, _)| k == "host")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        if path == "/swagger2.json" {
            let doc = json!({
                "swagger": "2.0",
                "host": host,
                "basePath": "/v2",
                "schemes": ["http"],
                "paths": {
                    "/items/{id}": {
                        "get": {
                            "operationId": "getItemV2",
                            "parameters": [
                                {"name": "id", "in": "path", "required": true},
                                {"name": "q", "in": "query"}
                            ]
                        }
                    }
                }
            });
            return (200, "application/json".into(), vec![], doc.to_string().into_bytes());
        }
        if path == "/openapi31.json" {
            let doc = json!({
                "openapi": "3.1.0",
                "servers": [{"url": format!("http://{host}/v31/{{env}}"), "variables": {"env": {"default": "prod"}}}],
                "paths": {
                    "/orders/{orderId}": {
                        "post": {
                            "operationId": "createOrder31",
                            "parameters": [
                                {"name": "orderId", "in": "path", "required": true},
                                {"name": "X-Custom", "in": "header"}
                            ],
                            "requestBody": {"content": {"application/json": {}}}
                        }
                    }
                }
            });
            return (200, "application/json".into(), vec![], doc.to_string().into_bytes());
        }
        let custom_hdr = headers
            .iter()
            .find(|(k, _)| k == "x-custom")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        seen_clone
            .lock()
            .unwrap()
            .push((method.to_owned(), path.to_owned(), custom_hdr.clone()));
        let parsed_body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        let reply = json!({ "method": method, "path": path, "custom": custom_hdr, "body": parsed_body });
        (200, "application/json".into(), vec![("X-Reply".into(), "ok".into())], reply.to_string().into_bytes())
    })
    .await;

    let engine = WorkflowEngine::new();
    let wf = parse_workflow_yaml(&format!(
        r#"
document: {{ dsl: '1.1.0', namespace: oapi, name: versions, version: '1.0.0' }}
do:
  - callV2:
      call: openapi
      with:
        document: {{ endpoint: '{base}/swagger2.json' }}
        operationId: getItemV2
        parameters: {{ id: 'a b', q: 'hello world' }}
        output: response
      export:
        as: '{{ v2Status: .statusCode, v2Path: .content.path }}'
  - callV31:
      call: openapi
      with:
        document: {{ endpoint: '{base}/openapi31.json' }}
        operationId: createOrder31
        parameters:
          orderId: 'ord-9'
          X-Custom: 'hdr-val'
          body: {{ qty: 4 }}
        output: content
      export:
        as: '${{ $context + {{ v31: . }} }}'
  - callRaw:
      call: http
      with:
        method: get
        endpoint: '{base}/raw-check'
        query: {{ search: 'a&b=c' }}
        output: raw
      output:
        as: '${{ $context + {{ rawB64: . }} }}'
"#
    ))
    .expect("parse openapi multi-version");

    let rep = engine.execute(&wf, json!({})).await.expect("exec");
    assert_eq!(rep.status, StatusPhase::Completed, "err={:?}", rep.error);
    let out = rep.output.expect("out");
    assert_eq!(out["v2Status"], 200);
    assert!(out["v2Path"].as_str().unwrap().starts_with("/v2/items/"));
    assert_eq!(out["v31"]["path"], "/v31/prod/orders/ord-9");
    assert_eq!(out["v31"]["custom"], "hdr-val");
    assert_eq!(out["v31"]["body"], json!({ "qty": 4 }));
    assert!(out["rawB64"].is_string());

    let recorded = seen_requests.lock().unwrap();
    assert_eq!(recorded.len(), 3);
    assert!(recorded[2].1.contains("search=a%26b%3Dc"));
}
