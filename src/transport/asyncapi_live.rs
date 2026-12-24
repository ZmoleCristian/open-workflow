use crate::config::{Field, FieldSlot, inspect_slot, lookup_json_key};
use crate::error::WorkflowError;
use crate::transport::asyncapi_grpc::{
    AsyncApiBroker, AsyncApiInboundMessage, AsyncApiTarget, MemoryAsyncApiBroker,
};
use crate::transport::http_types::{
    HttpRequestData, HttpTransport, TransportFuture, find_header_case_insensitive,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type WsConn = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct ProtocolAsyncApiBroker {
    http: Arc<dyn HttpTransport>,
    memory: MemoryAsyncApiBroker,
    ws_sessions: Arc<Mutex<BTreeMap<String, WsConn>>>,
}

impl ProtocolAsyncApiBroker {
    pub fn new(http: Arc<dyn HttpTransport>) -> Self {
        Self {
            http,
            memory: MemoryAsyncApiBroker::new(),
            ws_sessions: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn memory_broker(&self) -> &MemoryAsyncApiBroker {
        &self.memory
    }
}

impl AsyncApiBroker for ProtocolAsyncApiBroker {
    fn publish(
        &self,
        target: AsyncApiTarget,
        payload: Value,
        headers: Map<String, Value>,
    ) -> TransportFuture<'_, Result<Value, WorkflowError>> {
        Box::pin(async move {
            let proto = target.protocol.to_ascii_lowercase();
            match proto.as_str() {
                "memory" => self.memory.publish(target, payload, headers).await,
                "http" | "https" => {
                    publish_http(self.http.as_ref(), &target, payload, headers).await
                }
                "ws" | "wss" => publish_ws(&target, payload, headers).await,
                other => Err(WorkflowError::configuration(format!(
                    "AsyncAPI protocol '{other}' requires a registered AsyncApiBroker provider (built-in protocols: http, https, ws, wss, memory)"
                ))),
            }
        })
    }

    fn receive(
        &self,
        target: AsyncApiTarget,
    ) -> TransportFuture<'_, Result<Field<AsyncApiInboundMessage>, WorkflowError>> {
        Box::pin(async move {
            let proto = target.protocol.to_ascii_lowercase();
            match proto.as_str() {
                "memory" => self.memory.receive(target).await,
                "http" | "https" => receive_http(self.http.as_ref(), &target).await,
                "ws" | "wss" => receive_ws(&self.ws_sessions, &target).await,
                other => Err(WorkflowError::configuration(format!(
                    "AsyncAPI protocol '{other}' requires a registered AsyncApiBroker provider (built-in protocols: http, https, ws, wss, memory)"
                ))),
            }
        })
    }

    fn close_subscription(
        &self,
        target: AsyncApiTarget,
    ) -> TransportFuture<'_, Result<(), WorkflowError>> {
        Box::pin(async move {
            let key = build_target_url(&target);
            let removed = {
                let mut guard = self.ws_sessions.lock().await;
                guard.remove(&key)
            };
            for mut ws in removed.into_iter() {
                match ws.close(None).await {
                    Ok(()) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, url = %key, "AsyncAPI WebSocket close frame failed");
                    }
                }
            }
            Ok(())
        })
    }
}

fn build_target_url(target: &AsyncApiTarget) -> String {
    let base = target.server_url.trim_end_matches('/');
    let channel = target.channel.trim_start_matches('/');
    if channel.is_empty() || base.ends_with(&format!("/{channel}")) {
        base.to_owned()
    } else {
        format!("{base}/{channel}")
    }
}

async fn publish_http(
    http: &dyn HttpTransport,
    target: &AsyncApiTarget,
    payload: Value,
    headers: Map<String, Value>,
) -> Result<Value, WorkflowError> {
    let uri = build_target_url(target);
    let mut http_headers = BTreeMap::new();
    http_headers.insert("Content-Type".to_owned(), "application/json".to_owned());
    for (k, v) in &headers {
        let s = match v {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        http_headers.insert(k.clone(), s);
    }
    let body = serde_json::to_vec(&payload)
        .map_err(|err| WorkflowError::communication(500, format!("AsyncAPI HTTP encode: {err}")))?;
    let resp = http
        .send(HttpRequestData {
            method: "POST".to_owned(),
            uri,
            headers: http_headers,
            body: Some(body),
            redirect: true,
        })
        .await?;
    if resp.status_code < 200 || resp.status_code >= 300 {
        return Err(WorkflowError::communication(
            resp.status_code,
            format!(
                "AsyncAPI HTTP publish failed with status {}",
                resp.status_code
            ),
        ));
    }
    Ok(payload)
}

async fn receive_http(
    http: &dyn HttpTransport,
    target: &AsyncApiTarget,
) -> Result<Field<AsyncApiInboundMessage>, WorkflowError> {
    let uri = build_target_url(target);
    let resp = http
        .send(HttpRequestData {
            method: "GET".to_owned(),
            uri,
            headers: BTreeMap::new(),
            body: None,
            redirect: true,
        })
        .await?;
    if resp.status_code == 204 {
        return Ok(Field::Absent);
    }
    if resp.status_code < 200 || resp.status_code >= 300 {
        return Err(WorkflowError::communication(
            resp.status_code,
            format!(
                "AsyncAPI HTTP consume failed with status {}",
                resp.status_code
            ),
        ));
    }
    let payload: Value = if resp.body.is_empty() {
        Value::Null
    } else {
        match serde_json::from_slice(&resp.body) {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "AsyncAPI HTTP body not JSON, decoding as UTF-8 text");
                let text = String::from_utf8(resp.body).map_err(|utf_err| {
                    WorkflowError::communication(500, format!("AsyncAPI body UTF-8: {utf_err}"))
                })?;
                Value::String(text)
            }
        }
    };
    let mut hdr_map = Map::new();
    for (k, v) in &resp.headers {
        hdr_map.insert(k.clone(), Value::String(v.clone()));
    }
    let correlation_id = match find_header_case_insensitive(&resp.headers, "x-correlation-id") {
        Field::Present(cid) => Some(cid.clone()),
        Field::Absent => match find_header_case_insensitive(&resp.headers, "correlation-id") {
            Field::Present(cid) => Some(cid.clone()),
            Field::Absent => None,
        },
    };
    Ok(Field::Present(AsyncApiInboundMessage {
        payload,
        headers: hdr_map,
        correlation_id,
    }))
}

async fn publish_ws(
    target: &AsyncApiTarget,
    payload: Value,
    headers: Map<String, Value>,
) -> Result<Value, WorkflowError> {
    let url = build_target_url(target);
    let mut req = url.as_str().into_client_request().map_err(|err| {
        WorkflowError::configuration(format!("invalid AsyncAPI WS URL '{url}': {err}"))
    })?;
    for (k, v) in &headers {
        let name = http::HeaderName::from_bytes(k.as_bytes()).map_err(|err| {
            WorkflowError::configuration(format!("invalid WS header '{k}': {err}"))
        })?;
        let text = match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let val = http::HeaderValue::from_str(&text).map_err(|err| {
            WorkflowError::configuration(format!("invalid WS header value for '{k}': {err}"))
        })?;
        req.headers_mut().insert(name, val);
    }
    let (mut ws, _resp) = connect_async(req)
        .await
        .map_err(|err| WorkflowError::communication(502, format!("AsyncAPI WS connect: {err}")))?;
    let serialized = serde_json::to_string(&payload)
        .map_err(|err| WorkflowError::communication(500, format!("AsyncAPI WS encode: {err}")))?;
    ws.send(Message::Text(serialized.into()))
        .await
        .map_err(|err| WorkflowError::communication(502, format!("AsyncAPI WS send: {err}")))?;
    match ws.close(None).await {
        Ok(()) => {}
        Err(err) => {
            tracing::warn!(error = %err, "AsyncAPI WS publish close frame failed");
        }
    }
    Ok(payload)
}

async fn receive_ws(
    sessions: &Arc<Mutex<BTreeMap<String, WsConn>>>,
    target: &AsyncApiTarget,
) -> Result<Field<AsyncApiInboundMessage>, WorkflowError> {
    let url = build_target_url(target);
    let mut guard = sessions.lock().await;
    if !guard.contains_key(&url) {
        let (ws, _resp) = connect_async(url.as_str()).await.map_err(|err| {
            WorkflowError::communication(502, format!("AsyncAPI WS subscribe connect: {err}"))
        })?;
        guard.insert(url.clone(), ws);
    }
    let Some(ws) = guard.get_mut(&url) else {
        return Err(WorkflowError::runtime("AsyncAPI WS session missing"));
    };
    let next_opt = tokio::select! {
        item = ws.next() => item,
        () = tokio::time::sleep(Duration::from_millis(50)) => return Ok(Field::Absent),
    };
    let Some(frame_res) = next_opt else {
        guard.remove(&url);
        return Ok(Field::Absent);
    };
    let frame = frame_res.map_err(|err| {
        guard.remove(&url);
        WorkflowError::communication(502, format!("AsyncAPI WS read error: {err}"))
    })?;
    parse_ws_frame(frame, &mut guard, &url)
}

fn parse_ws_frame(
    frame: Message,
    guard: &mut BTreeMap<String, WsConn>,
    url: &str,
) -> Result<Field<AsyncApiInboundMessage>, WorkflowError> {
    match frame {
        Message::Text(text) => Ok(Field::Present(decode_ws_json_message(text.as_str()))),
        Message::Binary(bytes) => {
            let text = String::from_utf8(bytes.to_vec()).map_err(|err| {
                WorkflowError::communication(502, format!("AsyncAPI WS binary UTF-8: {err}"))
            })?;
            Ok(Field::Present(decode_ws_json_message(&text)))
        }
        Message::Close(_) => {
            guard.remove(url);
            Ok(Field::Absent)
        }
        Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => Ok(Field::Absent),
    }
}

fn decode_ws_json_message(text: &str) -> AsyncApiInboundMessage {
    let parsed: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(err) => {
            tracing::warn!(error = %err, "AsyncAPI WS text frame not JSON; wrapping as string");
            return AsyncApiInboundMessage {
                payload: Value::String(text.to_owned()),
                headers: Map::new(),
                correlation_id: None,
            };
        }
    };
    if let Value::Object(ref map) = parsed
        && let Field::Present(payload) = lookup_json_key(map, "payload")
        && let Field::Present(Value::Object(hdrs)) = lookup_json_key(map, "headers")
    {
        let cid_slot = FieldSlot {
            inner: match lookup_json_key(map, "correlationId") {
                Field::Present(Value::String(s)) => Some(s.clone()),
                _ => None,
            },
        };
        let cid = match inspect_slot(&cid_slot) {
            Field::Present(s) => Some(s.clone()),
            Field::Absent => None,
        };
        return AsyncApiInboundMessage {
            payload: payload.clone(),
            headers: hdrs.clone(),
            correlation_id: cid,
        };
    }
    AsyncApiInboundMessage {
        payload: parsed,
        headers: Map::new(),
        correlation_id: None,
    }
}
