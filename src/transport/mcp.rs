use crate::config::{Field, RUNTIME_NAME, RUNTIME_VERSION, lookup_json_key, strip_prefix_field};
use crate::error::WorkflowError;
use crate::model::McpClient;
use crate::transport::a2a::parse_jsonrpc_result_with_id;
use crate::transport::http_types::{
    HttpRequestData, HttpTransport, ResolvedAuth, find_header_case_insensitive,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

pub struct McpInvocation<'a> {
    pub protocol_version: &'a str,
    pub method: &'a str,
    pub parameters: Value,
    pub client: Field<&'a McpClient>,
}

pub async fn execute_mcp_http(
    uri: &str,
    headers: &BTreeMap<String, String>,
    auth: Field<&ResolvedAuth>,
    invocation: &McpInvocation<'_>,
    http: &dyn HttpTransport,
) -> Result<Value, WorkflowError> {
    let mut base_headers = headers.clone();
    base_headers.insert("Content-Type".to_owned(), "application/json".to_owned());
    base_headers.insert(
        "Accept".to_owned(),
        "application/json, text/event-stream".to_owned(),
    );
    match auth {
        Field::Present(resolved) => {
            base_headers.insert("Authorization".to_owned(), resolved.header_value());
        }
        Field::Absent => {}
    }

    let init_req = build_mcp_initialize(invocation);
    let init_http = HttpRequestData {
        method: "POST".to_owned(),
        uri: uri.to_owned(),
        headers: base_headers.clone(),
        body: Some(encode_json(&init_req)?),
        redirect: true,
    };
    let init_resp = http
        .send(init_http)
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP HTTP initialize error: {err}")))?;
    if init_resp.status_code < 200 || init_resp.status_code >= 300 {
        return Err(WorkflowError::runtime(format!(
            "MCP initialize failed with HTTP status {}",
            init_resp.status_code
        )));
    }
    let init_result = decode_mcp_http_response(&init_resp.headers, &init_resp.body, 1)?;
    if init_result.is_null() {
        tracing::warn!("MCP HTTP initialize returned null result");
    }
    match find_header_case_insensitive(&init_resp.headers, "mcp-session-id") {
        Field::Present(session_id) => {
            base_headers.insert("Mcp-Session-Id".to_owned(), session_id.clone());
        }
        Field::Absent => {}
    }

    send_mcp_http_initialized(uri, &base_headers, http).await?;

    let call_req = build_mcp_request(2, invocation.method, invocation.parameters.clone());
    let call_http = HttpRequestData {
        method: "POST".to_owned(),
        uri: uri.to_owned(),
        headers: base_headers,
        body: Some(encode_json(&call_req)?),
        redirect: true,
    };
    let call_resp = http
        .send(call_http)
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP HTTP call error: {err}")))?;
    if call_resp.status_code < 200 || call_resp.status_code >= 300 {
        return Err(WorkflowError::runtime(format!(
            "MCP method '{}' failed with HTTP status {}",
            invocation.method, call_resp.status_code
        )));
    }
    decode_mcp_http_response(&call_resp.headers, &call_resp.body, 2)
}

async fn send_mcp_http_initialized(
    uri: &str,
    headers: &BTreeMap<String, String>,
    http: &dyn HttpTransport,
) -> Result<(), WorkflowError> {
    let mut notif = Map::new();
    notif.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
    notif.insert(
        "method".to_owned(),
        Value::String("notifications/initialized".to_owned()),
    );
    let notif_req = HttpRequestData {
        method: "POST".to_owned(),
        uri: uri.to_owned(),
        headers: headers.clone(),
        body: Some(encode_json(&Value::Object(notif))?),
        redirect: true,
    };
    let resp = http
        .send(notif_req)
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP HTTP initialized notify: {err}")))?;
    if resp.status_code < 200 || resp.status_code >= 300 {
        tracing::warn!(
            status = resp.status_code,
            "MCP server returned non-2xx to notifications/initialized"
        );
    }
    Ok(())
}

fn decode_mcp_http_response(
    headers: &BTreeMap<String, String>,
    body: &[u8],
    expected_id: u64,
) -> Result<Value, WorkflowError> {
    let want_id = Value::from(expected_id);
    let is_sse = match find_header_case_insensitive(headers, "content-type") {
        Field::Present(ct) => ct.to_ascii_lowercase().contains("text/event-stream"),
        Field::Absent => false,
    };
    if !is_sse {
        return parse_jsonrpc_result_with_id(body, "MCP", Field::Present(&want_id));
    }
    let text = String::from_utf8(body.to_vec())
        .map_err(|err| WorkflowError::runtime(format!("MCP SSE UTF-8 error: {err}")))?;
    let mut data_lines: Vec<&str> = Vec::new();
    for raw_line in text.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() {
            if let Field::Present(found) = try_match_mcp_sse_event(&mut data_lines, &want_id)? {
                return Ok(found);
            }
            continue;
        }
        if let Field::Present(rest) = strip_prefix_field(line, "data:") {
            data_lines.push(rest.trim_start());
        }
    }
    if let Field::Present(found) = try_match_mcp_sse_event(&mut data_lines, &want_id)? {
        return Ok(found);
    }
    Err(WorkflowError::runtime(format!(
        "MCP SSE stream ended without response for id {expected_id}"
    )))
}

fn try_match_mcp_sse_event(
    data_lines: &mut Vec<&str>,
    want_id: &Value,
) -> Result<Field<Value>, WorkflowError> {
    if data_lines.is_empty() {
        return Ok(Field::Absent);
    }
    let joined = data_lines.join("\n");
    data_lines.clear();
    let payload = joined.trim();
    if payload.is_empty() {
        return Ok(Field::Absent);
    }
    let parsed: Value = serde_json::from_str(payload)
        .map_err(|err| WorkflowError::runtime(format!("MCP SSE invalid JSON: {err}")))?;
    let Value::Object(ref map) = parsed else {
        return Ok(Field::Absent);
    };
    let Field::Present(actual_id) = lookup_json_key(map, "id") else {
        return Ok(Field::Absent);
    };
    if actual_id != want_id {
        return Ok(Field::Absent);
    }
    let res = parse_jsonrpc_result_with_id(payload.as_bytes(), "MCP", Field::Present(want_id))?;
    Ok(Field::Present(res))
}

pub async fn execute_mcp_stdio(
    command: &str,
    arguments: &[String],
    environment: &BTreeMap<String, String>,
    invocation: &McpInvocation<'_>,
) -> Result<Value, WorkflowError> {
    let mut cmd = Command::new(command);
    for arg in arguments {
        cmd.arg(arg);
    }
    for (k, v) in environment {
        cmd.env(k, v);
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|err| WorkflowError::runtime(format!("MCP stdio spawn failed: {err}")))?;
    let Some(mut writer) = child.stdin.take() else {
        return Err(WorkflowError::runtime("MCP stdio stdin unavailable"));
    };
    let Some(reader_pipe) = child.stdout.take() else {
        return Err(WorkflowError::runtime("MCP stdio stdout unavailable"));
    };
    let mut reader = BufReader::new(reader_pipe);

    let result = run_mcp_stdio_session(&mut writer, &mut reader, invocation).await;
    teardown_stdio_child(&mut child).await;
    result
}

async fn run_mcp_stdio_session(
    writer: &mut tokio::process::ChildStdin,
    reader: &mut BufReader<tokio::process::ChildStdout>,
    invocation: &McpInvocation<'_>,
) -> Result<Value, WorkflowError> {
    let init_line = encode_json_line(&build_mcp_initialize(invocation))?;
    writer
        .write_all(init_line.as_bytes())
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP stdio write initialize: {err}")))?;
    writer
        .flush()
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP stdio flush initialize: {err}")))?;
    let init_res = read_jsonrpc_for_id(reader, 1).await?;
    if init_res.is_null() {
        tracing::warn!("MCP stdio initialize returned null result");
    }

    let mut notif = Map::new();
    notif.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
    notif.insert(
        "method".to_owned(),
        Value::String("notifications/initialized".to_owned()),
    );
    let notif_line = encode_json_line(&Value::Object(notif))?;
    writer
        .write_all(notif_line.as_bytes())
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP stdio write initialized: {err}")))?;

    let call_line = encode_json_line(&build_mcp_request(
        2,
        invocation.method,
        invocation.parameters.clone(),
    ))?;
    writer
        .write_all(call_line.as_bytes())
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP stdio write request: {err}")))?;
    writer
        .flush()
        .await
        .map_err(|err| WorkflowError::runtime(format!("MCP stdio flush request: {err}")))?;

    read_jsonrpc_for_id(reader, 2).await
}

async fn teardown_stdio_child(child: &mut tokio::process::Child) {
    match child.kill().await {
        Ok(()) => {}
        Err(err) => {
            tracing::warn!(error = %err, "MCP stdio child already exited");
        }
    }
    match child.wait().await {
        Ok(_status) => {}
        Err(err) => {
            tracing::warn!(error = %err, "MCP stdio child reap failed");
        }
    }
}

async fn read_jsonrpc_for_id<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    expected_id: u64,
) -> Result<Value, WorkflowError> {
    let mut line = String::new();
    loop {
        line.clear();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|err| WorkflowError::runtime(format!("MCP stdio read error: {err}")))?;
        if read == 0 {
            return Err(WorkflowError::runtime(
                "MCP stdio server closed output before responding",
            ));
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: Value = serde_json::from_str(trimmed)
            .map_err(|err| WorkflowError::runtime(format!("MCP stdio invalid JSON line: {err}")))?;
        let Value::Object(ref map) = parsed else {
            continue;
        };
        let Field::Present(id_val) = lookup_json_key(map, "id") else {
            continue;
        };
        let Some(actual_id) = id_val.as_u64() else {
            continue;
        };
        if actual_id == expected_id {
            let want = Value::from(expected_id);
            return parse_jsonrpc_result_with_id(trimmed.as_bytes(), "MCP", Field::Present(&want));
        }
    }
}

fn build_mcp_initialize(invocation: &McpInvocation<'_>) -> Value {
    let (client_name, client_version) = match invocation.client {
        Field::Present(c) => (c.name.as_str(), c.version.as_str()),
        Field::Absent => (RUNTIME_NAME, RUNTIME_VERSION),
    };
    let mut client_info = Map::new();
    client_info.insert("name".to_owned(), Value::String(client_name.to_owned()));
    client_info.insert(
        "version".to_owned(),
        Value::String(client_version.to_owned()),
    );
    let mut params = Map::new();
    params.insert(
        "protocolVersion".to_owned(),
        Value::String(invocation.protocol_version.to_owned()),
    );
    params.insert("capabilities".to_owned(), Value::Object(Map::new()));
    params.insert("clientInfo".to_owned(), Value::Object(client_info));
    build_mcp_request(1, "initialize", Value::Object(params))
}

fn build_mcp_request(id: u64, method: &str, params: Value) -> Value {
    let mut req = Map::new();
    req.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
    req.insert("id".to_owned(), Value::from(id));
    req.insert("method".to_owned(), Value::String(method.to_owned()));
    req.insert("params".to_owned(), params);
    Value::Object(req)
}

fn encode_json(value: &Value) -> Result<Vec<u8>, WorkflowError> {
    serde_json::to_vec(value)
        .map_err(|err| WorkflowError::runtime(format!("MCP JSON encode error: {err}")))
}

fn encode_json_line(value: &Value) -> Result<String, WorkflowError> {
    let mut text = serde_json::to_string(value)
        .map_err(|err| WorkflowError::runtime(format!("MCP JSON line encode error: {err}")))?;
    text.push('\n');
    Ok(text)
}
