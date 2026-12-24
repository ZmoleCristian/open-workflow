use serde_json::{Map, Value};
use std::time::Duration;

pub const TARGET_DSL_VERSION: &str = "1.1.0";
pub const RUNTIME_NAME: &str = "open-workflow-rs";
pub const RUNTIME_VERSION: &str = "0.1.0";
pub const CLOUDEVENTS_SPEC_VERSION: &str = "1.0";
pub const LIFECYCLE_NS_PRIMARY: &str = "org.open-workflow-specification";
pub const LIFECYCLE_NS_LEGACY: &str = "io.serverlessworkflow";

pub const ERROR_TYPE_CONFIGURATION: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/configuration";
pub const ERROR_TYPE_VALIDATION: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/validation";
pub const ERROR_TYPE_EXPRESSION: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/expression";
pub const ERROR_TYPE_AUTHENTICATION: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/authentication";
pub const ERROR_TYPE_AUTHORIZATION: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/authorization";
pub const ERROR_TYPE_TIMEOUT: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/timeout";
pub const ERROR_TYPE_COMMUNICATION: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/communication";
pub const ERROR_TYPE_RUNTIME: &str =
    "https://open-workflow-specification.org/spec/1.0.0/errors/runtime";

pub const STATUS_BAD_REQUEST: u16 = 400;
pub const STATUS_UNAUTHORIZED: u16 = 401;
pub const STATUS_FORBIDDEN: u16 = 403;
pub const STATUS_REQUEST_TIMEOUT: u16 = 408;
pub const STATUS_INTERNAL_ERROR: u16 = 500;

pub const DEFAULT_EVALUATE_LANGUAGE: &str = "jq";
pub const DEFAULT_EVALUATE_MODE: &str = "strict";
pub const DEFAULT_FOR_EACH_VAR: &str = "item";
pub const DEFAULT_FOR_AT_VAR: &str = "index";
pub const DEFAULT_CATCH_AS_VAR: &str = "error";
pub const DEFAULT_SUBFLOW_VERSION: &str = "latest";
pub const DEFAULT_SCHEMA_FORMAT: &str = "json";
pub const DEFAULT_HTTP_OUTPUT: &str = "content";
pub const DEFAULT_RUN_RETURN: &str = "stdout";
pub const DEFAULT_EVENT_READ: &str = "data";
pub const DEFAULT_CONTAINER_PULL_POLICY: &str = "ifNotPresent";
pub const DEFAULT_CONTAINER_CLEANUP: &str = "never";
pub const DEFAULT_MCP_PROTOCOL_VERSION: &str = "2025-06-18";
pub const DEFAULT_A2A_ROLE: &str = "user";
pub const DEFAULT_OAUTH2_TOKEN_ENDPOINT: &str = "/oauth2/token";
pub const DEFAULT_OAUTH2_REVOCATION_ENDPOINT: &str = "/oauth2/revoke";
pub const DEFAULT_OAUTH2_INTROSPECTION_ENDPOINT: &str = "/oauth2/introspect";
pub const DEFAULT_OAUTH2_CLIENT_AUTH: &str = "client_secret_post";
pub const DEFAULT_OAUTH2_ENCODING: &str = "application/x-www-form-urlencoded";
pub const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(1);
pub const DEFAULT_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(10);
pub const DEFAULT_MAX_LOOP_ITERATIONS: usize = 100_000;
pub const DEFAULT_MAX_WORKFLOW_STEPS: usize = 100_000;
pub const DEFAULT_MAX_SUBFLOW_DEPTH: usize = 64;
pub const CHECKPOINT_FORMAT_VERSION: u32 = 1;
pub const DEFAULT_RETRY_HANDOFF_CONSUMED: bool = true;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeDescriptorConfig {
    pub name: String,
    pub version: String,
    pub metadata: Map<String, Value>,
}

impl Default for RuntimeDescriptorConfig {
    fn default() -> Self {
        Self {
            name: RUNTIME_NAME.to_owned(),
            version: RUNTIME_VERSION.to_owned(),
            metadata: Map::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSlot<T> {
    pub inner: Option<T>,
}

impl<T> FieldSlot<T> {
    pub fn resolve_or(self, fallback: T) -> T {
        match self.inner {
            Some(present) => present,
            None => fallback,
        }
    }

    pub fn resolve_or_else<F: FnOnce() -> T>(self, fallback: F) -> T {
        match self.inner {
            Some(present) => present,
            None => fallback(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Field<T> {
    Present(T),
    Absent,
}

impl<T> Field<T> {
    pub fn into_slot(self) -> FieldSlot<T> {
        match self {
            Self::Present(value) => FieldSlot { inner: Some(value) },
            Self::Absent => FieldSlot { inner: None },
        }
    }

    pub fn resolve_or(self, fallback: T) -> T {
        match self {
            Self::Present(value) => value,
            Self::Absent => fallback,
        }
    }

    pub fn resolve_or_else<F: FnOnce() -> T>(self, fallback: F) -> T {
        match self {
            Self::Present(value) => value,
            Self::Absent => fallback(),
        }
    }
}

pub fn lookup_json_key<'a>(map: &'a Map<String, Value>, key: &str) -> Field<&'a Value> {
    match map.get(key) {
        Some(value) => Field::Present(value),
        None => Field::Absent,
    }
}

pub fn lookup_btree<'a, K: Ord, V>(
    map: &'a std::collections::BTreeMap<K, V>,
    key: &K,
) -> Field<&'a V> {
    match map.get(key) {
        Some(value) => Field::Present(value),
        None => Field::Absent,
    }
}

pub fn inspect_slot<T>(slot: &FieldSlot<T>) -> Field<&T> {
    match &slot.inner {
        Some(value) => Field::Present(value),
        None => Field::Absent,
    }
}

pub fn lookup_json_key_mut<'a>(map: &'a mut Map<String, Value>, key: &str) -> Field<&'a mut Value> {
    match map.get_mut(key) {
        Some(value) => Field::Present(value),
        None => Field::Absent,
    }
}

pub fn pop_deque_front<T>(queue: &mut std::collections::VecDeque<T>) -> Field<T> {
    match queue.pop_front() {
        Some(item) => Field::Present(item),
        None => Field::Absent,
    }
}

pub fn strip_prefix_field<'a>(text: &'a str, prefix: &str) -> Field<&'a str> {
    match text.strip_prefix(prefix) {
        Some(rest) => Field::Present(rest),
        None => Field::Absent,
    }
}

pub fn pop_vec_front<T>(items: &mut Vec<T>) -> Field<T> {
    if items.is_empty() {
        Field::Absent
    } else {
        Field::Present(items.remove(0))
    }
}

pub fn first_vec<T>(items: &[T]) -> Field<&T> {
    match items.first() {
        Some(item) => Field::Present(item),
        None => Field::Absent,
    }
}

pub fn first_vec_mut<T>(items: &mut [T]) -> Field<&mut T> {
    match items.first_mut() {
        Some(item) => Field::Present(item),
        None => Field::Absent,
    }
}

pub fn empty_json_object() -> Value {
    Value::Object(Map::new())
}
