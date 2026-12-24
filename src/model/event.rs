use crate::model::common::{DurationSpec, Endpoint, EventReadMode, ExportSpec, OutputSpec};
use crate::model::task::NamedTask;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Schedule {
    pub every: Option<DurationSpec>,
    pub cron: Option<String>,
    pub after: Option<DurationSpec>,
    pub on: Option<EventConsumptionStrategy>,
    pub read: EventReadMode,
    pub read_explicit: bool,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum EventConsumptionStrategy {
    All(Vec<EventFilter>),
    Any {
        filters: Vec<EventFilter>,
        until: Option<Box<AnyUntil>>,
    },
    One(EventFilter),
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AnyUntil {
    Expression(String),
    Strategy(EventConsumptionStrategy),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventFilter {
    pub with: EventProperties,
    pub correlate: BTreeMap<String, Correlation>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventProperties {
    pub id: Option<String>,
    pub source: Option<String>,
    pub event_type: Option<String>,
    pub time: Option<String>,
    pub subject: Option<String>,
    pub datacontenttype: Option<String>,
    pub dataschema: Option<String>,
    pub data: Option<Value>,
    pub extensions: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Correlation {
    pub from: String,
    pub expect: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionIterator {
    pub item: String,
    pub at: String,
    pub do_tasks: Vec<NamedTask>,
    pub output: Option<OutputSpec>,
    pub export: Option<ExportSpec>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AsyncApiServer {
    pub name: String,
    pub variables: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AsyncApiOutboundMessage {
    pub payload: Option<Value>,
    pub headers: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AsyncApiSubscription {
    pub filter: Option<String>,
    pub consume: AsyncApiConsumePolicy,
    pub foreach: Option<SubscriptionIterator>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsyncApiConsumePolicy {
    pub for_duration: Option<DurationSpec>,
    pub stop: AsyncApiConsumeStop,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AsyncApiConsumeStop {
    Amount(u64),
    While(String),
    Until(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpTransport {
    pub kind: McpTransportKind,
    pub options: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum McpTransportKind {
    Http(McpHttpTransport),
    Stdio(McpStdioTransport),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpHttpTransport {
    pub endpoint: Endpoint,
    pub headers: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpStdioTransport {
    pub command: String,
    pub arguments: Vec<String>,
    pub environment: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpClient {
    pub name: String,
    pub version: String,
}
