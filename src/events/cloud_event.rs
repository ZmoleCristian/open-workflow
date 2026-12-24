use crate::config::{
    CLOUDEVENTS_SPEC_VERSION, Field, FieldSlot, LIFECYCLE_NS_LEGACY, LIFECYCLE_NS_PRIMARY,
    inspect_slot,
};
use crate::error::WorkflowError;
use crate::model::{EventReadMode, WorkflowRef};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CloudEvent {
    pub id: String,
    pub specversion: String,
    pub source: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datacontenttype: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataschema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(flatten)]
    pub extensions: Map<String, Value>,
}

impl CloudEvent {
    pub fn new(
        source: impl Into<String>,
        event_type: impl Into<String>,
        timestamp: DateTime<Utc>,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            specversion: CLOUDEVENTS_SPEC_VERSION.to_owned(),
            source: source.into(),
            event_type: event_type.into(),
            time: timestamp.to_rfc3339(),
            subject: None,
            datacontenttype: None,
            dataschema: None,
            data: None,
            extensions: Map::new(),
        }
    }

    pub fn with_data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    pub fn to_envelope_value(&self) -> Result<Value, WorkflowError> {
        serde_json::to_value(self)
            .map_err(|err| WorkflowError::runtime(format!("cloud event serialize error: {err}")))
    }

    pub fn read_as(&self, mode: &EventReadMode) -> Result<Value, WorkflowError> {
        let data_slot = FieldSlot {
            inner: self.data.clone(),
        };
        match mode {
            EventReadMode::Data => Ok(data_slot.resolve_or(Value::Null)),
            EventReadMode::Envelope => self.to_envelope_value(),
            EventReadMode::Raw => {
                let bytes = match inspect_slot(&data_slot) {
                    Field::Present(Value::String(text)) => text.as_bytes().to_vec(),
                    Field::Present(other) => serde_json::to_vec(other).map_err(|err| {
                        WorkflowError::runtime(format!("raw event encode error: {err}"))
                    })?,
                    Field::Absent => Vec::new(),
                };
                Ok(Value::String(STANDARD.encode(bytes)))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleNamespace {
    Primary,
    Legacy,
    Both,
}

impl LifecycleNamespace {
    pub fn prefixes(self) -> Vec<&'static str> {
        match self {
            Self::Primary => vec![LIFECYCLE_NS_PRIMARY],
            Self::Legacy => vec![LIFECYCLE_NS_LEGACY],
            Self::Both => vec![LIFECYCLE_NS_PRIMARY, LIFECYCLE_NS_LEGACY],
        }
    }
}

pub fn build_workflow_lifecycle_event(
    prefix: &str,
    suffix: &str,
    workflow_instance_name: &str,
    timestamp: DateTime<Utc>,
    extra: Map<String, Value>,
) -> CloudEvent {
    let mut data = Map::new();
    data.insert(
        "name".to_owned(),
        Value::String(workflow_instance_name.to_owned()),
    );
    for (k, v) in extra {
        data.insert(k, v);
    }
    CloudEvent::new(
        format!("/workflows/{workflow_instance_name}"),
        format!("{prefix}.workflow.{suffix}.v1"),
        timestamp,
    )
    .with_data(Value::Object(data))
}

pub fn build_workflow_started_data(
    definition: &WorkflowRef,
    started_at: DateTime<Utc>,
) -> Map<String, Value> {
    let mut def_map = Map::new();
    def_map.insert("name".to_owned(), Value::String(definition.name.clone()));
    def_map.insert(
        "namespace".to_owned(),
        Value::String(definition.namespace.clone()),
    );
    def_map.insert(
        "version".to_owned(),
        Value::String(definition.version.clone()),
    );
    let mut map = Map::new();
    map.insert("definition".to_owned(), Value::Object(def_map));
    map.insert(
        "startedAt".to_owned(),
        Value::String(started_at.to_rfc3339()),
    );
    map
}

pub fn build_task_lifecycle_event(
    prefix: &str,
    suffix: &str,
    workflow_instance_name: &str,
    task_pointer: &str,
    timestamp: DateTime<Utc>,
    extra: Map<String, Value>,
) -> CloudEvent {
    let mut data = Map::new();
    data.insert(
        "workflow".to_owned(),
        Value::String(workflow_instance_name.to_owned()),
    );
    data.insert("task".to_owned(), Value::String(task_pointer.to_owned()));
    for (k, v) in extra {
        data.insert(k, v);
    }
    CloudEvent::new(
        format!("/workflows/{workflow_instance_name}{task_pointer}"),
        format!("{prefix}.task.{suffix}.v1"),
        timestamp,
    )
    .with_data(Value::Object(data))
}
