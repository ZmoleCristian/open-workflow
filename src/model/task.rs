use crate::model::common::{
    AuthPolicyRef, DurationSpec, Endpoint, ErrorDefinition, ErrorFilter, EventReadMode, ExportSpec,
    ExternalResource, FlowDirective, InputSpec, OutputSpec, RetryPolicy, TimeoutRef,
};
use crate::model::event::{
    AsyncApiOutboundMessage, AsyncApiServer, AsyncApiSubscription, EventConsumptionStrategy,
    EventProperties, McpClient, McpTransport, SubscriptionIterator,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NamedTask {
    pub name: String,
    pub task: Task,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub base: TaskBase,
    pub kind: TaskKind,
    pub raw_definition: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskBase {
    pub condition: Option<String>,
    pub input: Option<InputSpec>,
    pub output: Option<OutputSpec>,
    pub export: Option<ExportSpec>,
    pub timeout: Option<TimeoutRef>,
    pub then: FlowDirective,
    pub metadata: Map<String, Value>,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TaskKind {
    Call(CallTask),
    Do(DoTask),
    Emit(EmitTask),
    For(ForTask),
    Fork(ForkTask),
    Listen(ListenTask),
    Raise(RaiseTask),
    Run(RunTask),
    Set(SetTask),
    Switch(SwitchTask),
    Try(TryTask),
    Wait(WaitTask),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallTask {
    pub target: CallTarget,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CallTarget {
    Http(HttpCall),
    OpenApi(OpenApiCall),
    AsyncApi(AsyncApiCall),
    Grpc(GrpcCall),
    A2a(A2aCall),
    Mcp(McpCall),
    Function(FunctionCall),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpOutputFormat {
    Raw,
    Content,
    Response,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HttpCall {
    pub method: String,
    pub endpoint: Endpoint,
    pub headers: Option<Value>,
    pub body: Option<Value>,
    pub query: Option<Value>,
    pub output: HttpOutputFormat,
    pub redirect: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenApiCall {
    pub document: ExternalResource,
    pub operation_id: String,
    pub parameters: Map<String, Value>,
    pub authentication: Option<AuthPolicyRef>,
    pub output: HttpOutputFormat,
    pub redirect: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AsyncApiCall {
    pub document: ExternalResource,
    pub channel: Option<String>,
    pub operation: Option<String>,
    pub server: Option<AsyncApiServer>,
    pub protocol: Option<String>,
    pub message: Option<AsyncApiOutboundMessage>,
    pub subscription: Option<AsyncApiSubscription>,
    pub authentication: Option<AuthPolicyRef>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GrpcCall {
    pub proto: ExternalResource,
    pub service: GrpcService,
    pub method: String,
    pub arguments: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GrpcService {
    pub name: String,
    pub host: String,
    pub port: Option<u16>,
    pub authentication: Option<AuthPolicyRef>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct A2aCall {
    pub method: String,
    pub agent_card: Option<ExternalResource>,
    pub server: Option<Endpoint>,
    pub parameters: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpCall {
    pub protocol_version: String,
    pub method: String,
    pub parameters: Option<Value>,
    pub timeout: Option<DurationSpec>,
    pub transport: McpTransport,
    pub client: Option<McpClient>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunctionCall {
    pub name: String,
    pub with: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DoTask {
    pub tasks: Vec<NamedTask>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EmitTask {
    pub event: EventProperties,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForTask {
    pub each: String,
    pub collection: ForCollection,
    pub at: String,
    pub while_condition: Option<String>,
    pub do_tasks: Vec<NamedTask>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ForCollection {
    Expression(String),
    Inline(Vec<Value>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForkTask {
    pub branches: Vec<NamedTask>,
    pub compete: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListenTask {
    pub to: EventConsumptionStrategy,
    pub read: EventReadMode,
    pub foreach: Option<SubscriptionIterator>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RaiseTask {
    pub error: RaiseError,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RaiseError {
    Inline(ErrorDefinition),
    Named(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunReturnMode {
    StandardOutput,
    StandardError,
    ExitCode,
    All,
    Discard,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunTask {
    pub target: RunTarget,
    pub await_completion: bool,
    pub return_mode: RunReturnMode,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RunTarget {
    Container(ContainerSpec),
    Script(ScriptSpec),
    Shell(ShellSpec),
    Workflow(SubflowSpec),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContainerCleanup {
    Always,
    Never,
    Eventually,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContainerPullPolicy {
    IfNotPresent,
    Always,
    Never,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContainerLifetime {
    pub cleanup: ContainerCleanup,
    pub after: Option<DurationSpec>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContainerSpec {
    pub image: String,
    pub name: Option<String>,
    pub command: Option<String>,
    pub ports: Map<String, Value>,
    pub volumes: Map<String, Value>,
    pub environment: Map<String, Value>,
    pub stdin: Option<String>,
    pub arguments: Vec<String>,
    pub lifetime: Option<ContainerLifetime>,
    pub pull_policy: ContainerPullPolicy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScriptSpec {
    pub language: String,
    pub source: ScriptSource,
    pub stdin: Option<String>,
    pub arguments: Map<String, Value>,
    pub environment: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ScriptSource {
    Inline(String),
    External(ExternalResource),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShellSpec {
    pub command: String,
    pub stdin: Option<String>,
    pub arguments: Vec<String>,
    pub directory: Option<String>,
    pub environment: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubflowSpec {
    pub namespace: String,
    pub name: String,
    pub version: String,
    pub input: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SetTask {
    pub payload: SetPayload,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SetPayload {
    Object(Map<String, Value>),
    Expression(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SwitchTask {
    pub cases: Vec<SwitchCase>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SwitchCase {
    pub name: String,
    pub when: Option<String>,
    pub then: FlowDirective,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TryTask {
    pub try_tasks: Vec<NamedTask>,
    pub catch: CatchClause,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CatchClause {
    pub errors: Option<ErrorFilter>,
    pub as_var: String,
    pub when: Option<String>,
    pub except_when: Option<String>,
    pub retry: Option<RetryRef>,
    pub do_tasks: Vec<NamedTask>,
    pub then: Option<FlowDirective>,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RetryRef {
    Inline(RetryPolicy),
    Named(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitTask {
    pub duration: DurationSpec,
}
