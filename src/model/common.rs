use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Document {
    pub dsl: String,
    pub namespace: String,
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub tags: Map<String, Value>,
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct WorkflowRef {
    pub namespace: String,
    pub name: String,
    pub version: String,
}

impl WorkflowRef {
    pub fn qualified_name(&self) -> String {
        format!("{}/{}/{}", self.namespace, self.name, self.version)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EvaluateMode {
    Strict,
    Loose,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvaluateConfig {
    pub language: String,
    pub mode: EvaluateMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventReadMode {
    Data,
    Envelope,
    Raw,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InputSpec {
    pub schema: Option<SchemaSpec>,
    pub from: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutputSpec {
    pub schema: Option<SchemaSpec>,
    pub r#as: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExportSpec {
    pub schema: Option<SchemaSpec>,
    pub r#as: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SchemaSpec {
    pub format: String,
    pub source: SchemaSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SchemaSource {
    Inline(Value),
    External(ExternalResource),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurationParts {
    pub days: Option<u64>,
    pub hours: Option<u64>,
    pub minutes: Option<u64>,
    pub seconds: Option<u64>,
    pub milliseconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurationSpec {
    Inline(DurationParts),
    Iso8601(String),
    Expression(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeoutSpec {
    pub after: DurationSpec,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeoutRef {
    Inline(TimeoutSpec),
    Named(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FlowDirective {
    Continue,
    Exit,
    End,
    Task(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EndpointConfig {
    pub uri: String,
    pub authentication: Option<AuthPolicyRef>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Endpoint {
    Uri(String),
    Config(EndpointConfig),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalResource {
    pub name: Option<String>,
    pub endpoint: Endpoint,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Catalog {
    pub endpoint: Endpoint,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AuthPolicyRef {
    Use(String),
    Inline(Box<AuthenticationPolicy>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AuthenticationPolicy {
    Basic(BasicAuth),
    Bearer(BearerAuth),
    Digest(DigestAuth),
    OAuth2(OAuth2Auth),
    Oidc(OAuth2Auth),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BasicAuth {
    Inline { username: String, password: String },
    Secret { secret_name: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BearerAuth {
    Inline { token: String },
    Secret { secret_name: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DigestAuth {
    Inline { username: String, password: String },
    Secret { secret_name: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OAuth2Auth {
    Inline(Box<OAuth2Config>),
    Secret { secret_name: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OAuth2Config {
    pub authority: String,
    pub endpoints: OAuth2Endpoints,
    pub grant: String,
    pub client: Option<OAuth2Client>,
    pub request_encoding: String,
    pub issuers: Vec<String>,
    pub scopes: Vec<String>,
    pub audiences: Vec<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub subject: Option<OAuth2Token>,
    pub actor: Option<OAuth2Token>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OAuth2Endpoints {
    pub token: String,
    pub revocation: String,
    pub introspection: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OAuth2Client {
    pub id: Option<String>,
    pub secret: Option<String>,
    pub assertion: Option<String>,
    pub authentication: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OAuth2Token {
    pub token: String,
    pub token_type: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorDefinition {
    pub error_type: String,
    pub status: u16,
    pub instance: Option<String>,
    pub title: Option<String>,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorFilter {
    pub error_type: Option<String>,
    pub status: Option<u16>,
    pub instance: Option<String>,
    pub title: Option<String>,
    pub detail: Option<String>,
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub when: Option<String>,
    pub except_when: Option<String>,
    pub delay: Option<DurationSpec>,
    pub backoff: Option<Backoff>,
    pub limit: Option<RetryLimit>,
    pub jitter: Option<Jitter>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Backoff {
    Constant,
    Linear,
    Exponential,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryLimit {
    pub attempt_count: Option<u64>,
    pub attempt_duration: Option<DurationSpec>,
    pub duration: Option<DurationSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Jitter {
    pub from: DurationSpec,
    pub to: DurationSpec,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExtensionTarget {
    Call,
    Composite,
    Emit,
    For,
    Listen,
    Raise,
    Run,
    Set,
    Switch,
    Try,
    Wait,
    All,
}
