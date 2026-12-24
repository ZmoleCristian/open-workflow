#[cfg(feature = "asyncapi")]
use crate::config::lookup_json_key;
use crate::config::{Field, pop_deque_front, strip_prefix_field};
use crate::error::WorkflowError;
use crate::transport::http_types::TransportFuture;
#[cfg(feature = "asyncapi")]
use crate::transport::http_types::{HttpTransport, ResolvedAuth, fetch_external_bytes};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AsyncApiInboundMessage {
    pub payload: Value,
    pub headers: Map<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
}

impl AsyncApiInboundMessage {
    pub fn to_json_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("payload".to_owned(), self.payload.clone());
        map.insert("headers".to_owned(), Value::Object(self.headers.clone()));
        for cid in self.correlation_id.iter() {
            map.insert("correlationId".to_owned(), Value::String(cid.clone()));
        }
        Value::Object(map)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AsyncApiTarget {
    pub server_url: String,
    pub protocol: String,
    pub channel: String,
}

pub trait AsyncApiBroker: Send + Sync {
    fn publish(
        &self,
        target: AsyncApiTarget,
        payload: Value,
        headers: Map<String, Value>,
    ) -> TransportFuture<'_, Result<Value, WorkflowError>>;

    fn receive(
        &self,
        target: AsyncApiTarget,
    ) -> TransportFuture<'_, Result<Field<AsyncApiInboundMessage>, WorkflowError>>;

    fn close_subscription(
        &self,
        _target: AsyncApiTarget,
    ) -> TransportFuture<'_, Result<(), WorkflowError>> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Debug, Clone, Default)]
pub struct DisabledAsyncApiBroker;

impl AsyncApiBroker for DisabledAsyncApiBroker {
    fn publish(
        &self,
        _target: AsyncApiTarget,
        _payload: Value,
        _headers: Map<String, Value>,
    ) -> TransportFuture<'_, Result<Value, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::configuration(
                "capability 'asyncapi' is disabled in this build (enable the 'asyncapi' Cargo feature)",
            ))
        })
    }

    fn receive(
        &self,
        _target: AsyncApiTarget,
    ) -> TransportFuture<'_, Result<Field<AsyncApiInboundMessage>, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::configuration(
                "capability 'asyncapi' is disabled in this build (enable the 'asyncapi' Cargo feature)",
            ))
        })
    }
}

pub type PublishedAsyncApiRecord = (AsyncApiTarget, Value, Map<String, Value>);

#[derive(Debug, Clone)]
pub struct MemoryAsyncApiBroker {
    queues: Arc<Mutex<BTreeMap<String, VecDeque<AsyncApiInboundMessage>>>>,
    published: Arc<Mutex<Vec<PublishedAsyncApiRecord>>>,
}

impl MemoryAsyncApiBroker {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            queues: Arc::new(Mutex::new(BTreeMap::new())),
            published: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn enqueue(&self, channel: &str, message: AsyncApiInboundMessage) {
        let mut guard: MutexGuard<'_, BTreeMap<String, VecDeque<AsyncApiInboundMessage>>> =
            match self.queues.lock() {
                Ok(locked) => locked,
                Err(poisoned) => {
                    tracing::warn!(error = %poisoned, "asyncapi queue mutex poisoned");
                    poisoned.into_inner()
                }
            };
        let queue = guard.entry(channel.to_owned()).or_default();
        queue.push_back(message);
    }

    pub fn published_messages(&self) -> Vec<PublishedAsyncApiRecord> {
        let guard: MutexGuard<'_, Vec<PublishedAsyncApiRecord>> = match self.published.lock() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "asyncapi published mutex poisoned");
                poisoned.into_inner()
            }
        };
        guard.clone()
    }
}

impl AsyncApiBroker for MemoryAsyncApiBroker {
    fn publish(
        &self,
        target: AsyncApiTarget,
        payload: Value,
        headers: Map<String, Value>,
    ) -> TransportFuture<'_, Result<Value, WorkflowError>> {
        Box::pin(async move {
            let mut guard: MutexGuard<'_, Vec<PublishedAsyncApiRecord>> =
                match self.published.lock() {
                    Ok(locked) => locked,
                    Err(poisoned) => {
                        tracing::warn!(error = %poisoned, "asyncapi published mutex poisoned");
                        poisoned.into_inner()
                    }
                };
            guard.push((target.clone(), payload.clone(), headers.clone()));
            drop(guard);
            let msg = AsyncApiInboundMessage {
                payload: payload.clone(),
                headers,
                correlation_id: None,
            };
            self.enqueue(&target.channel, msg);
            Ok(payload)
        })
    }

    fn receive(
        &self,
        target: AsyncApiTarget,
    ) -> TransportFuture<'_, Result<Field<AsyncApiInboundMessage>, WorkflowError>> {
        Box::pin(async move {
            let mut guard: MutexGuard<'_, BTreeMap<String, VecDeque<AsyncApiInboundMessage>>> =
                match self.queues.lock() {
                    Ok(locked) => locked,
                    Err(poisoned) => {
                        tracing::warn!(error = %poisoned, "asyncapi queue mutex poisoned");
                        poisoned.into_inner()
                    }
                };
            let Some(queue) = guard.get_mut(&target.channel) else {
                return Ok(Field::Absent);
            };
            Ok(pop_deque_front(queue))
        })
    }
}

#[cfg(feature = "asyncapi")]
pub struct AsyncApiResolveParams<'a> {
    pub doc_uri: &'a str,
    pub doc_auth: Field<&'a ResolvedAuth>,
    pub channel_v2: Field<&'a str>,
    pub operation_v3: Field<&'a str>,
    pub server_name: Field<&'a str>,
    pub server_vars: &'a Map<String, Value>,
    pub protocol: Field<&'a str>,
}

#[cfg(feature = "asyncapi")]
pub async fn resolve_asyncapi_target(
    params: AsyncApiResolveParams<'_>,
    http: &dyn HttpTransport,
) -> Result<AsyncApiTarget, WorkflowError> {
    let bytes = fetch_external_bytes(params.doc_uri, params.doc_auth, http).await?;
    let doc = parse_yaml_or_json(&bytes, "AsyncAPI")?;
    let Value::Object(root) = doc else {
        return Err(WorkflowError::communication(
            500,
            "AsyncAPI document root must be an object",
        ));
    };
    let resolved_channel = resolve_asyncapi_channel(&root, params.channel_v2, params.operation_v3)?;
    let (server_url, resolved_proto) = resolve_asyncapi_server(
        &root,
        params.server_name,
        params.server_vars,
        params.protocol,
    )?;
    Ok(AsyncApiTarget {
        server_url,
        protocol: resolved_proto,
        channel: resolved_channel,
    })
}

#[cfg(feature = "asyncapi")]
fn resolve_asyncapi_channel(
    root: &Map<String, Value>,
    channel_v2: Field<&str>,
    operation_v3: Field<&str>,
) -> Result<String, WorkflowError> {
    match channel_v2 {
        Field::Present(ch) => Ok(ch.to_owned()),
        Field::Absent => match operation_v3 {
            Field::Present(op_name) => {
                if let Field::Present(Value::Object(ops)) = lookup_json_key(root, "operations")
                    && let Field::Present(Value::Object(op)) = lookup_json_key(ops, op_name)
                    && let Field::Present(Value::Object(ch_ref)) = lookup_json_key(op, "channel")
                    && let Field::Present(Value::String(ref_str)) = lookup_json_key(ch_ref, "$ref")
                {
                    return Ok(ref_str.trim_start_matches("#/channels/").to_owned());
                }
                Ok(op_name.to_owned())
            }
            Field::Absent => Err(WorkflowError::configuration(
                "AsyncAPI requires either 'channel' or 'operation'",
            )),
        },
    }
}

#[cfg(feature = "asyncapi")]
fn resolve_asyncapi_server(
    root: &Map<String, Value>,
    server_name: Field<&str>,
    server_vars: &Map<String, Value>,
    protocol: Field<&str>,
) -> Result<(String, String), WorkflowError> {
    let Field::Present(Value::Object(servers)) = lookup_json_key(root, "servers") else {
        return Ok(("memory://local".to_owned(), "memory".to_owned()));
    };
    let chosen: &Map<String, Value> = match server_name {
        Field::Present(name) => match lookup_json_key(servers, name) {
            Field::Present(Value::Object(s)) => s,
            _ => {
                return Err(WorkflowError::configuration(format!(
                    "AsyncAPI server '{name}' not found"
                )));
            }
        },
        Field::Absent => pick_server_by_protocol(servers, protocol)?,
    };
    let proto = match lookup_json_key(chosen, "protocol") {
        Field::Present(Value::String(p)) => p.clone(),
        _ => "http".to_owned(),
    };
    let raw_url = match lookup_json_key(chosen, "url") {
        Field::Present(Value::String(u)) => u.clone(),
        _ => match lookup_json_key(chosen, "host") {
            Field::Present(Value::String(h)) => {
                let pathname = match lookup_json_key(chosen, "pathname") {
                    Field::Present(Value::String(p)) => p.as_str(),
                    _ => "",
                };
                format!("{proto}://{h}{pathname}")
            }
            _ => format!("{proto}://localhost"),
        },
    };
    let mut substituted = raw_url;
    for (k, v) in server_vars {
        let replacement = match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        substituted = substituted.replace(&format!("{{{k}}}"), &replacement);
    }
    Ok((substituted, proto))
}

#[cfg(feature = "asyncapi")]
fn pick_server_by_protocol<'a>(
    servers: &'a Map<String, Value>,
    protocol: Field<&str>,
) -> Result<&'a Map<String, Value>, WorkflowError> {
    for server_val in servers.values() {
        let Value::Object(server_obj) = server_val else {
            continue;
        };
        match protocol {
            Field::Present(wanted) => {
                if let Field::Present(Value::String(p)) = lookup_json_key(server_obj, "protocol")
                    && p == wanted
                {
                    return Ok(server_obj);
                }
            }
            Field::Absent => return Ok(server_obj),
        }
    }
    Err(WorkflowError::configuration(
        "no matching AsyncAPI server found",
    ))
}

pub fn rewrite_catalog_function_uri(
    catalog_base_uri: &str,
    function_name: &str,
    function_version: &str,
) -> String {
    let trimmed = catalog_base_uri.trim_end_matches('/');
    let rewritten = rewrite_git_raw_url(trimmed);
    format!(
        "{}/functions/{}/{}/function.yaml",
        rewritten.trim_end_matches('/'),
        function_name,
        function_version
    )
}

pub fn rewrite_git_raw_url(uri: &str) -> String {
    if let Field::Present(rest) = strip_prefix_field(uri, "https://github.com/") {
        let parts: Vec<&str> = rest.split('/').collect();
        if parts.len() >= 4 && parts[2] == "tree" {
            let owner = parts[0];
            let repo = parts[1];
            let branch = parts[3];
            let tail = if parts.len() > 4 {
                format!("/{}", parts[4..].join("/"))
            } else {
                String::new()
            };
            return format!(
                "https://raw.githubusercontent.com/{owner}/{repo}/refs/heads/{branch}{tail}"
            );
        }
        if parts.len() == 2 {
            return format!(
                "https://raw.githubusercontent.com/{}/{}/refs/heads/main",
                parts[0], parts[1]
            );
        }
    }
    if let Field::Present(rest) = strip_prefix_field(uri, "https://gitlab.com/") {
        let replaced = rest.replace("/-/tree/", "/-/raw/");
        return format!("https://gitlab.com/{replaced}");
    }
    uri.to_owned()
}

#[cfg(feature = "asyncapi")]
fn parse_yaml_or_json(bytes: &[u8], label: &str) -> Result<Value, WorkflowError> {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(val) => Ok(val),
        Err(json_err) => match serde_yaml_ng::from_slice::<Value>(bytes) {
            Ok(val) => Ok(val),
            Err(yaml_err) => Err(WorkflowError::communication(
                500,
                format!("failed parsing {label} document (json: {json_err}; yaml: {yaml_err})"),
            )),
        },
    }
}
