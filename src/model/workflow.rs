use crate::model::common::{
    AuthenticationPolicy, Catalog, Document, ErrorDefinition, EvaluateConfig, ExtensionTarget,
    InputSpec, OutputSpec, RetryPolicy, TimeoutRef, TimeoutSpec, WorkflowRef,
};
use crate::model::event::Schedule;
use crate::model::task::{NamedTask, Task};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Workflow {
    pub document: Document,
    pub input: Option<InputSpec>,
    pub r#use: UseComponents,
    pub do_tasks: Vec<NamedTask>,
    pub timeout: Option<TimeoutRef>,
    pub output: Option<OutputSpec>,
    pub schedule: Option<Schedule>,
    pub evaluate: EvaluateConfig,
    pub raw_definition: Value,
}

impl Workflow {
    pub fn workflow_ref(&self) -> WorkflowRef {
        WorkflowRef {
            namespace: self.document.namespace.clone(),
            name: self.document.name.clone(),
            version: self.document.version.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UseComponents {
    pub authentications: BTreeMap<String, AuthenticationPolicy>,
    pub catalogs: BTreeMap<String, Catalog>,
    pub errors: BTreeMap<String, ErrorDefinition>,
    pub extensions: Vec<NamedExtension>,
    pub functions: BTreeMap<String, Task>,
    pub retries: BTreeMap<String, RetryPolicy>,
    pub secrets: Vec<String>,
    pub timeouts: BTreeMap<String, TimeoutSpec>,
}

impl UseComponents {
    pub fn empty() -> Self {
        Self {
            authentications: BTreeMap::new(),
            catalogs: BTreeMap::new(),
            errors: BTreeMap::new(),
            extensions: Vec::new(),
            functions: BTreeMap::new(),
            retries: BTreeMap::new(),
            secrets: Vec::new(),
            timeouts: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NamedExtension {
    pub name: String,
    pub extension: Extension,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Extension {
    pub extend: ExtensionTarget,
    pub when: Option<String>,
    pub before: Vec<NamedTask>,
    pub after: Vec<NamedTask>,
}
