use crate::clock::{Clock, SystemClock};
use crate::config::{
    DEFAULT_MAX_SUBFLOW_DEPTH, DEFAULT_MAX_WORKFLOW_STEPS, Field, RuntimeDescriptorConfig,
    TARGET_DSL_VERSION, lookup_btree,
};
use crate::error::{RuntimeError, WorkflowError};
use crate::events::{CloudEvent, EventBus, LifecycleNamespace, MemoryEventBus};
use crate::model::{Task, Workflow, WorkflowRef};
#[cfg(not(feature = "process"))]
use crate::process::DisabledProcessRunner;
use crate::process::ProcessRunner;
#[cfg(feature = "process")]
use crate::process::{LocalProcessRunner, ShellGovernance};
use crate::runtime::capabilities::validate_workflow_capabilities;
use crate::runtime::trace::TaskTraceEntry;
#[cfg(not(feature = "asyncapi"))]
use crate::transport::DisabledAsyncApiBroker;
#[cfg(not(feature = "grpc"))]
use crate::transport::DisabledGrpcTransport;
#[cfg(not(feature = "http"))]
use crate::transport::DisabledHttpTransport;
#[cfg(feature = "grpc")]
use crate::transport::ProtobufGrpcTransport;
#[cfg(feature = "asyncapi")]
use crate::transport::ProtocolAsyncApiBroker;
#[cfg(feature = "http")]
use crate::transport::ReqwestHttpTransport;
use crate::transport::{AsyncApiBroker, GrpcTransport, HttpTransport};
use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
#[cfg(feature = "http")]
use std::time::Duration;
use tokio::sync::watch;

pub type NativeFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StatusPhase {
    Pending,
    Running,
    Waiting,
    Suspended,
    Cancelled,
    Faulted,
    Completed,
}

impl StatusPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Suspended => "suspended",
            Self::Cancelled => "cancelled",
            Self::Faulted => "faulted",
            Self::Completed => "completed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeCapabilities {
    pub dsl_version: String,
    pub expression_languages: Vec<String>,
    pub default_call_functions: Vec<String>,
    pub optional_call_bindings: Vec<String>,
    pub builtin_asyncapi_protocols: Vec<String>,
    pub grpc_wire_protocol: String,
    pub process_runners: Vec<String>,
    pub helpers_enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionReport {
    pub workflow_id: String,
    pub status: StatusPhase,
    pub output: Option<Value>,
    pub error: Option<WorkflowError>,
    pub started: Vec<String>,
    pub context: Value,
    pub lifecycle_events: Vec<CloudEvent>,
    pub task_traces: Vec<TaskTraceEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlState {
    Active,
    Suspended,
    Cancelled,
}

#[derive(Debug, Clone)]
pub struct ExecutionControl {
    pub(crate) observer: Option<crate::progress::Observer>,
    pub(crate) parent_execution_id: Option<String>,
    tx: Arc<watch::Sender<ControlState>>,
    rx: watch::Receiver<ControlState>,
}

impl ExecutionControl {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(ControlState::Active);
        Self {
            observer: None,
            parent_execution_id: None,
            tx: Arc::new(tx),
            rx,
        }
    }

    /// Receive live run and task transitions on this control and its clones.
    /// The callback is synchronous. Use a nonblocking send to forward events.
    pub fn with_progress_observer(
        mut self,
        observer: impl Fn(crate::ProgressEvent) + Send + Sync + 'static,
    ) -> Self {
        self.observer = Some(crate::progress::Observer::new(observer));
        self
    }

    pub fn suspend(&self) {
        match self.tx.send(ControlState::Suspended) {
            Ok(()) => {}
            Err(err) => {
                tracing::warn!(error = %err, "control channel closed on suspend");
            }
        }
    }

    pub fn resume(&self) {
        match self.tx.send(ControlState::Active) {
            Ok(()) => {}
            Err(err) => {
                tracing::warn!(error = %err, "control channel closed on resume");
            }
        }
    }

    pub fn cancel(&self) {
        match self.tx.send(ControlState::Cancelled) {
            Ok(()) => {}
            Err(err) => {
                tracing::warn!(error = %err, "control channel closed on cancel");
            }
        }
    }

    pub fn current(&self) -> ControlState {
        *self.rx.borrow()
    }

    pub fn subscribe(&self) -> watch::Receiver<ControlState> {
        self.rx.clone()
    }
}

pub trait NativeFunctionHandler: Send + Sync {
    fn invoke(
        &self,
        name: &str,
        arguments: Value,
        input: Value,
    ) -> NativeFuture<'_, Result<Value, WorkflowError>>;
}

#[derive(Debug, Clone)]
pub struct WorkflowRegistry {
    workflows: Arc<RwLock<BTreeMap<WorkflowRef, Workflow>>>,
}

impl WorkflowRegistry {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            workflows: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    fn read_lock(&self) -> RwLockReadGuard<'_, BTreeMap<WorkflowRef, Workflow>> {
        match self.workflows.read() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "workflow registry read lock poisoned");
                poisoned.into_inner()
            }
        }
    }

    fn write_lock(&self) -> RwLockWriteGuard<'_, BTreeMap<WorkflowRef, Workflow>> {
        match self.workflows.write() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "workflow registry write lock poisoned");
                poisoned.into_inner()
            }
        }
    }

    pub fn register(&self, workflow: Workflow) -> Result<(), RuntimeError> {
        let key = workflow.workflow_ref();
        let mut guard: RwLockWriteGuard<'_, BTreeMap<WorkflowRef, Workflow>> = self.write_lock();
        if guard.contains_key(&key) {
            return Err(RuntimeError::Registry {
                message: format!("duplicate workflow registration '{}'", key.qualified_name()),
            });
        }
        guard.insert(key, workflow);
        Ok(())
    }

    pub fn register_replace(&self, workflow: Workflow) {
        let key = workflow.workflow_ref();
        let mut guard: RwLockWriteGuard<'_, BTreeMap<WorkflowRef, Workflow>> = self.write_lock();
        guard.insert(key, workflow);
    }

    pub fn resolve(
        &self,
        namespace: &str,
        name: &str,
        version: &str,
    ) -> Result<Workflow, RuntimeError> {
        let guard: RwLockReadGuard<'_, BTreeMap<WorkflowRef, Workflow>> = self.read_lock();
        if version != "latest" {
            let key = WorkflowRef {
                namespace: namespace.to_owned(),
                name: name.to_owned(),
                version: version.to_owned(),
            };
            return match lookup_btree(&guard, &key) {
                Field::Present(wf) => Ok(wf.clone()),
                Field::Absent => Err(RuntimeError::Registry {
                    message: format!("workflow '{namespace}/{name}/{version}' not found"),
                }),
            };
        }
        let mut best: Field<(Version, Workflow)> = Field::Absent;
        for (wf_ref, wf) in guard.iter() {
            if wf_ref.namespace == namespace && wf_ref.name == name {
                let parsed = match Version::parse(&wf_ref.version) {
                    Ok(v) => v,
                    Err(err) => {
                        tracing::warn!(error = %err, version = %wf_ref.version, "skipping non-semver workflow version");
                        continue;
                    }
                };
                let replace = match &best {
                    Field::Present((current, _)) => parsed > *current,
                    Field::Absent => true,
                };
                if replace {
                    best = Field::Present((parsed, wf.clone()));
                }
            }
        }
        match best {
            Field::Present((_, wf)) => Ok(wf),
            Field::Absent => Err(RuntimeError::Registry {
                message: format!("workflow '{namespace}/{name}/latest' not found"),
            }),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DefaultCatalogStore {
    functions: Arc<RwLock<BTreeMap<(String, String), Task>>>,
}

impl DefaultCatalogStore {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            functions: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    pub fn register(&self, name: impl Into<String>, version: impl Into<String>, task: Task) {
        let mut guard: RwLockWriteGuard<'_, BTreeMap<(String, String), Task>> =
            match self.functions.write() {
                Ok(locked) => locked,
                Err(poisoned) => {
                    tracing::warn!(error = %poisoned, "catalog store write lock poisoned");
                    poisoned.into_inner()
                }
            };
        guard.insert((name.into(), version.into()), task);
    }

    pub fn lookup(&self, name: &str, version: &str) -> Field<Task> {
        let guard: RwLockReadGuard<'_, BTreeMap<(String, String), Task>> =
            match self.functions.read() {
                Ok(locked) => locked,
                Err(poisoned) => {
                    tracing::warn!(error = %poisoned, "catalog store read lock poisoned");
                    poisoned.into_inner()
                }
            };
        let key = (name.to_owned(), version.to_owned());
        match lookup_btree(&guard, &key) {
            Field::Present(task) => Field::Present(task.clone()),
            Field::Absent => Field::Absent,
        }
    }
}

#[derive(Clone)]
pub struct WorkflowEngine {
    pub clock: Arc<dyn Clock>,
    pub http: Arc<dyn HttpTransport>,
    pub event_bus: Arc<dyn EventBus>,
    pub process_runner: Arc<dyn ProcessRunner>,
    pub asyncapi_broker: Arc<dyn AsyncApiBroker>,
    pub grpc: Arc<dyn GrpcTransport>,
    pub registry: WorkflowRegistry,
    pub default_catalog: DefaultCatalogStore,
    pub secrets: Map<String, Value>,
    pub runtime_descriptor: RuntimeDescriptorConfig,
    pub lifecycle_namespace: LifecycleNamespace,
    pub emit_status_changed: bool,
    pub max_steps: usize,
    pub max_subflow_depth: usize,
    pub native_handlers: BTreeMap<String, Arc<dyn NativeFunctionHandler>>,
}

impl WorkflowEngine {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let http = default_http_transport();
        let grpc = default_grpc_transport();
        let asyncapi_broker = default_asyncapi_broker(Arc::clone(&http));
        let process_runner = default_process_runner();
        Self {
            clock: Arc::new(SystemClock::new()),
            http,
            event_bus: Arc::new(MemoryEventBus::new(256)),
            process_runner,
            asyncapi_broker,
            grpc,
            registry: WorkflowRegistry::new(),
            default_catalog: DefaultCatalogStore::new(),
            secrets: Map::new(),
            runtime_descriptor: RuntimeDescriptorConfig::default(),
            lifecycle_namespace: LifecycleNamespace::Primary,
            emit_status_changed: false,
            max_steps: DEFAULT_MAX_WORKFLOW_STEPS,
            max_subflow_depth: DEFAULT_MAX_SUBFLOW_DEPTH,
            native_handlers: BTreeMap::new(),
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_http(mut self, http: Arc<dyn HttpTransport>) -> Self {
        self.http = http;
        self
    }

    pub fn with_event_bus(mut self, event_bus: Arc<dyn EventBus>) -> Self {
        self.event_bus = event_bus;
        self
    }

    pub fn with_process_runner(mut self, runner: Arc<dyn ProcessRunner>) -> Self {
        self.process_runner = runner;
        self
    }

    pub fn with_asyncapi_broker(mut self, broker: Arc<dyn AsyncApiBroker>) -> Self {
        self.asyncapi_broker = broker;
        self
    }

    pub fn with_grpc(mut self, grpc: Arc<dyn GrpcTransport>) -> Self {
        self.grpc = grpc;
        self
    }

    pub fn with_registry(mut self, registry: WorkflowRegistry) -> Self {
        self.registry = registry;
        self
    }

    pub fn with_secret(mut self, name: impl Into<String>, value: Value) -> Self {
        self.secrets.insert(name.into(), value);
        self
    }

    pub fn with_runtime_descriptor(mut self, descriptor: RuntimeDescriptorConfig) -> Self {
        self.runtime_descriptor = descriptor;
        self
    }

    pub fn with_lifecycle_namespace(mut self, ns: LifecycleNamespace) -> Self {
        self.lifecycle_namespace = ns;
        self
    }

    pub fn with_status_changed_events(mut self, enabled: bool) -> Self {
        self.emit_status_changed = enabled;
        self
    }

    pub fn with_native_handler(
        mut self,
        name: impl Into<String>,
        handler: Arc<dyn NativeFunctionHandler>,
    ) -> Self {
        self.native_handlers.insert(name.into(), handler);
        self
    }

    pub fn register_workflow(&self, workflow: Workflow) -> Result<(), RuntimeError> {
        self.registry.register(workflow)
    }

    pub fn validate_capabilities(&self, workflow: &Workflow) -> Result<(), WorkflowError> {
        validate_workflow_capabilities(workflow)
    }

    pub fn capabilities(&self) -> RuntimeCapabilities {
        let mut default_call_functions = Vec::new();
        if cfg!(feature = "http") {
            default_call_functions.push("http".to_owned());
        }
        if cfg!(feature = "openapi") {
            default_call_functions.push("openapi".to_owned());
        }
        if cfg!(feature = "asyncapi") {
            default_call_functions.push("asyncapi".to_owned());
        }
        if cfg!(feature = "grpc") {
            default_call_functions.push("grpc".to_owned());
        }
        if cfg!(feature = "a2a") {
            default_call_functions.push("a2a".to_owned());
        }
        let mut optional_call_bindings = Vec::new();
        if cfg!(feature = "mcp") {
            optional_call_bindings.push("mcp".to_owned());
        }
        let builtin_asyncapi_protocols = if cfg!(feature = "asyncapi") {
            vec![
                "http".to_owned(),
                "https".to_owned(),
                "ws".to_owned(),
                "wss".to_owned(),
                "memory".to_owned(),
            ]
        } else {
            Vec::new()
        };
        let grpc_wire_protocol = if cfg!(feature = "grpc") {
            "http2-protobuf-unary".to_owned()
        } else {
            "disabled".to_owned()
        };
        let mut process_runners = Vec::new();
        if cfg!(feature = "process") {
            process_runners.push("shell".to_owned());
            process_runners.push("script:python".to_owned());
            process_runners.push("script:js".to_owned());
            process_runners.push("container:docker-cli-pluggable".to_owned());
        }
        process_runners.push("workflow".to_owned());
        RuntimeCapabilities {
            dsl_version: TARGET_DSL_VERSION.to_owned(),
            expression_languages: vec!["jq".to_owned()],
            default_call_functions,
            optional_call_bindings,
            builtin_asyncapi_protocols,
            grpc_wire_protocol,
            process_runners,
            helpers_enabled: cfg!(feature = "helpers"),
        }
    }
}

#[cfg(feature = "http")]
fn default_http_transport() -> Arc<dyn HttpTransport> {
    Arc::new(ReqwestHttpTransport::new(Duration::from_secs(30)))
}

#[cfg(not(feature = "http"))]
fn default_http_transport() -> Arc<dyn HttpTransport> {
    Arc::new(DisabledHttpTransport)
}

#[cfg(feature = "grpc")]
fn default_grpc_transport() -> Arc<dyn GrpcTransport> {
    Arc::new(ProtobufGrpcTransport::new())
}

#[cfg(not(feature = "grpc"))]
fn default_grpc_transport() -> Arc<dyn GrpcTransport> {
    Arc::new(DisabledGrpcTransport)
}

#[cfg(feature = "asyncapi")]
fn default_asyncapi_broker(http: Arc<dyn HttpTransport>) -> Arc<dyn AsyncApiBroker> {
    Arc::new(ProtocolAsyncApiBroker::new(http))
}

#[cfg(not(feature = "asyncapi"))]
fn default_asyncapi_broker(_http: Arc<dyn HttpTransport>) -> Arc<dyn AsyncApiBroker> {
    Arc::new(DisabledAsyncApiBroker)
}

#[cfg(feature = "process")]
fn default_process_runner() -> Arc<dyn ProcessRunner> {
    Arc::new(LocalProcessRunner::new(ShellGovernance::AllowAll))
}

#[cfg(not(feature = "process"))]
fn default_process_runner() -> Arc<dyn ProcessRunner> {
    Arc::new(DisabledProcessRunner)
}
