#[cfg(feature = "a2a")]
use crate::config::{DEFAULT_A2A_ROLE, lookup_json_key_mut, strip_prefix_field};
use crate::config::{Field, lookup_json_key};
use crate::error::WorkflowError;
#[cfg(feature = "a2a")]
use crate::transport::http_types::{
    HttpRequestData, HttpTransport, ResolvedAuth, fetch_external_bytes,
};
#[cfg(feature = "a2a")]
use serde_json::Map;
use serde_json::Value;
#[cfg(feature = "a2a")]
use std::collections::BTreeMap;
#[cfg(feature = "a2a")]
use uuid::Uuid;

#[cfg(feature = "a2a")]
pub struct A2aInvocation<'a> {
    pub method: &'a str,
    pub agent_card_uri: Field<&'a str>,
    pub agent_card_auth: Field<&'a ResolvedAuth>,
    pub server_uri: Field<&'a str>,
    pub server_auth: Field<&'a ResolvedAuth>,
    pub parameters: Value,
}

#[cfg(feature = "a2a")]
pub async fn execute_a2a_call(
    invocation: A2aInvocation<'_>,
    http: &dyn HttpTransport,
) -> Result<Value, WorkflowError> {
    let (endpoint_uri, auth) = resolve_a2a_target(&invocation, http).await?;
    let params = apply_a2a_defaults(invocation.method, invocation.parameters);
    let req_id = Uuid::new_v4().to_string();
    let mut rpc = Map::new();
    rpc.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
    rpc.insert("id".to_owned(), Value::String(req_id.clone()));
    rpc.insert(
        "method".to_owned(),
        Value::String(invocation.method.to_owned()),
    );
    rpc.insert("params".to_owned(), params);
    let body = serde_json::to_vec(&Value::Object(rpc))
        .map_err(|err| WorkflowError::runtime(format!("A2A JSON-RPC encode error: {err}")))?;

    let mut headers = BTreeMap::new();
    headers.insert("Content-Type".to_owned(), "application/json".to_owned());
    let is_stream =
        invocation.method == "message/stream" || invocation.method == "tasks/resubscribe";
    if is_stream {
        headers.insert("Accept".to_owned(), "text/event-stream".to_owned());
    }
    match auth {
        Field::Present(resolved) => {
            headers.insert("Authorization".to_owned(), resolved.header_value());
        }
        Field::Absent => {}
    }

    let req = HttpRequestData {
        method: "POST".to_owned(),
        uri: endpoint_uri,
        headers,
        body: Some(body),
        redirect: true,
    };
    let resp = http
        .send(req)
        .await
        .map_err(|err| WorkflowError::runtime(format!("A2A transport error: {err}")))?;
    if resp.status_code < 200 || resp.status_code >= 300 {
        return Err(WorkflowError::runtime(format!(
            "A2A call '{}' failed with HTTP status {}",
            invocation.method, resp.status_code
        )));
    }
    if is_stream {
        return parse_a2a_stream(&resp.body, Field::Present(req_id.as_str()));
    }
    parse_jsonrpc_result_with_id(&resp.body, "A2A", Field::Present(&Value::String(req_id)))
}

#[cfg(feature = "a2a")]
async fn resolve_a2a_target(
    invocation: &A2aInvocation<'_>,
    http: &dyn HttpTransport,
) -> Result<(String, Field<ResolvedAuth>), WorkflowError> {
    match invocation.agent_card_uri {
        Field::Present(card_uri) => {
            let bytes = fetch_external_bytes(card_uri, invocation.agent_card_auth.clone(), http)
                .await
                .map_err(|err| {
                    WorkflowError::runtime(format!("A2A AgentCard fetch error: {err}"))
                })?;
            let card: Value = serde_json::from_slice(&bytes).map_err(|err| {
                WorkflowError::runtime(format!("invalid A2A AgentCard JSON: {err}"))
            })?;
            let Value::Object(map) = card else {
                return Err(WorkflowError::runtime(
                    "A2A AgentCard must be a JSON object",
                ));
            };
            let Field::Present(Value::String(url)) = lookup_json_key(&map, "url") else {
                return Err(WorkflowError::runtime("A2A AgentCard missing 'url'"));
            };
            let auth = match invocation.agent_card_auth {
                Field::Present(a) => Field::Present(a.clone()),
                Field::Absent => Field::Absent,
            };
            Ok((url.clone(), auth))
        }
        Field::Absent => match invocation.server_uri {
            Field::Present(uri) => {
                let auth = match invocation.server_auth {
                    Field::Present(a) => Field::Present(a.clone()),
                    Field::Absent => Field::Absent,
                };
                Ok((uri.to_owned(), auth))
            }
            Field::Absent => Err(WorkflowError::configuration(
                "A2A call requires either agentCard or server",
            )),
        },
    }
}

#[cfg(feature = "a2a")]
fn apply_a2a_defaults(method: &str, mut params: Value) -> Value {
    if method != "message/send" && method != "message/stream" {
        return params;
    }
    if let Value::Object(ref mut map) = params
        && let Field::Present(Value::Object(msg)) = lookup_json_key_mut(map, "message")
    {
        if !msg.contains_key("messageId") {
            msg.insert(
                "messageId".to_owned(),
                Value::String(Uuid::new_v4().to_string()),
            );
        }
        if !msg.contains_key("role") {
            msg.insert(
                "role".to_owned(),
                Value::String(DEFAULT_A2A_ROLE.to_owned()),
            );
        }
    }
    params
}

#[cfg(feature = "a2a")]
fn parse_a2a_stream(body: &[u8], expected_id: Field<&str>) -> Result<Value, WorkflowError> {
    let text = String::from_utf8(body.to_vec())
        .map_err(|err| WorkflowError::runtime(format!("A2A stream not valid UTF-8: {err}")))?;
    let trimmed = text.trim();
    if trimmed.starts_with('{') {
        let single = match expected_id {
            Field::Present(id) => parse_jsonrpc_result_with_id(
                body,
                "A2A",
                Field::Present(&Value::String(id.to_owned())),
            )?,
            Field::Absent => parse_jsonrpc_result(body, "A2A")?,
        };
        return Ok(Value::Array(vec![single]));
    }
    let mut results = Vec::new();
    let mut data_lines: Vec<&str> = Vec::new();
    for raw_line in text.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() {
            flush_sse_event(&mut data_lines, &mut results)?;
            continue;
        }
        if let Field::Present(payload) = strip_prefix_field(line, "data:") {
            data_lines.push(payload.trim_start());
        }
    }
    flush_sse_event(&mut data_lines, &mut results)?;
    Ok(Value::Array(results))
}

#[cfg(feature = "a2a")]
fn flush_sse_event(data_lines: &mut Vec<&str>, out: &mut Vec<Value>) -> Result<(), WorkflowError> {
    if data_lines.is_empty() {
        return Ok(());
    }
    let joined = data_lines.join("\n");
    data_lines.clear();
    let payload = joined.trim();
    if payload.is_empty() || payload == "[DONE]" {
        return Ok(());
    }
    out.push(parse_jsonrpc_result(payload.as_bytes(), "A2A")?);
    Ok(())
}

#[cfg(feature = "a2a")]
pub fn parse_jsonrpc_result(body: &[u8], protocol: &str) -> Result<Value, WorkflowError> {
    parse_jsonrpc_result_with_id(body, protocol, Field::Absent)
}

pub fn parse_jsonrpc_result_with_id(
    body: &[u8],
    protocol: &str,
    expected_id: Field<&Value>,
) -> Result<Value, WorkflowError> {
    let parsed: Value = serde_json::from_slice(body).map_err(|err| {
        WorkflowError::runtime(format!("{protocol} invalid JSON-RPC response: {err}"))
    })?;
    let Value::Object(map) = parsed else {
        return Err(WorkflowError::runtime(format!(
            "{protocol} JSON-RPC response must be an object"
        )));
    };
    if let Field::Present(want) = expected_id
        && let Field::Present(actual) = lookup_json_key(&map, "id")
        && actual != want
    {
        return Err(WorkflowError::runtime(format!(
            "{protocol} JSON-RPC response id mismatch: expected {want}, got {actual}"
        )));
    }
    if let Field::Present(err_obj) = lookup_json_key(&map, "error")
        && !err_obj.is_null()
    {
        return Err(WorkflowError::runtime(format!(
            "{protocol} JSON-RPC error: {err_obj}"
        )));
    }
    match lookup_json_key(&map, "result") {
        Field::Present(res) => Ok(res.clone()),
        Field::Absent => Ok(Value::Null),
    }
}
