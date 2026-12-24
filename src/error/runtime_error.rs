use crate::config::FieldSlot;
use crate::error::WorkflowError;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeError {
    Parse { message: String },
    Validation { message: String },
    WorkflowFault(WorkflowError),
    Transport { message: String },
    Process { message: String },
    Clock { message: String },
    Io { message: String },
    Serialization { message: String },
    Registry { message: String },
    Cancelled { message: String },
}

impl RuntimeError {
    pub fn into_workflow_error(self, instance: &str) -> WorkflowError {
        match self {
            Self::WorkflowFault(mut fault) => {
                let resolved = FieldSlot {
                    inner: fault.instance.take(),
                }
                .resolve_or_else(|| instance.to_owned());
                fault.instance = Some(resolved);
                fault
            }
            Self::Parse { message } | Self::Validation { message } => {
                WorkflowError::validation(message).with_instance(instance)
            }
            Self::Transport { message } => {
                WorkflowError::communication(500, message).with_instance(instance)
            }
            Self::Process { message }
            | Self::Clock { message }
            | Self::Io { message }
            | Self::Serialization { message }
            | Self::Registry { message }
            | Self::Cancelled { message } => {
                WorkflowError::runtime(message).with_instance(instance)
            }
        }
    }
}

impl From<WorkflowError> for RuntimeError {
    fn from(value: WorkflowError) -> Self {
        Self::WorkflowFault(value)
    }
}

impl From<std::io::Error> for RuntimeError {
    fn from(value: std::io::Error) -> Self {
        Self::Io {
            message: value.to_string(),
        }
    }
}

impl From<serde_json::Error> for RuntimeError {
    fn from(value: serde_json::Error) -> Self {
        Self::Serialization {
            message: value.to_string(),
        }
    }
}

impl From<serde_yaml_ng::Error> for RuntimeError {
    fn from(value: serde_yaml_ng::Error) -> Self {
        Self::Parse {
            message: value.to_string(),
        }
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse { message } => write!(formatter, "parse error: {message}"),
            Self::Validation { message } => write!(formatter, "validation error: {message}"),
            Self::WorkflowFault(fault) => write!(formatter, "workflow fault: {fault}"),
            Self::Transport { message } => write!(formatter, "transport error: {message}"),
            Self::Process { message } => write!(formatter, "process error: {message}"),
            Self::Clock { message } => write!(formatter, "clock error: {message}"),
            Self::Io { message } => write!(formatter, "io error: {message}"),
            Self::Serialization { message } => write!(formatter, "serialization error: {message}"),
            Self::Registry { message } => write!(formatter, "registry error: {message}"),
            Self::Cancelled { message } => write!(formatter, "cancelled: {message}"),
        }
    }
}

impl std::error::Error for RuntimeError {}
