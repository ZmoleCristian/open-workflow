use crate::config::{
    ERROR_TYPE_AUTHENTICATION, ERROR_TYPE_AUTHORIZATION, ERROR_TYPE_COMMUNICATION,
    ERROR_TYPE_CONFIGURATION, ERROR_TYPE_EXPRESSION, ERROR_TYPE_RUNTIME, ERROR_TYPE_TIMEOUT,
    ERROR_TYPE_VALIDATION, STATUS_BAD_REQUEST, STATUS_FORBIDDEN, STATUS_INTERNAL_ERROR,
    STATUS_REQUEST_TIMEOUT, STATUS_UNAUTHORIZED,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowError {
    #[serde(rename = "type")]
    pub error_type: String,
    pub status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl WorkflowError {
    pub fn new(error_type: impl Into<String>, status: u16) -> Self {
        Self {
            error_type: error_type.into(),
            status,
            instance: None,
            title: None,
            detail: None,
        }
    }

    pub fn with_instance(mut self, instance: impl Into<String>) -> Self {
        self.instance = Some(instance.into());
        self
    }

    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    pub fn configuration(detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_CONFIGURATION, STATUS_BAD_REQUEST)
            .with_title("Configuration Error")
            .with_detail(detail)
    }

    pub fn validation(detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_VALIDATION, STATUS_BAD_REQUEST)
            .with_title("Validation Error")
            .with_detail(detail)
    }

    pub fn expression(detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_EXPRESSION, STATUS_BAD_REQUEST)
            .with_title("Expression Error")
            .with_detail(detail)
    }

    pub fn authentication(detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_AUTHENTICATION, STATUS_UNAUTHORIZED)
            .with_title("Authentication Error")
            .with_detail(detail)
    }

    pub fn authorization(detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_AUTHORIZATION, STATUS_FORBIDDEN)
            .with_title("Authorization Error")
            .with_detail(detail)
    }

    pub fn timeout(detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_TIMEOUT, STATUS_REQUEST_TIMEOUT)
            .with_title("Timeout Error")
            .with_detail(detail)
    }

    pub fn communication(status: u16, detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_COMMUNICATION, status)
            .with_title("Communication Error")
            .with_detail(detail)
    }

    pub fn runtime(detail: impl Into<String>) -> Self {
        Self::new(ERROR_TYPE_RUNTIME, STATUS_INTERNAL_ERROR)
            .with_title("Runtime Error")
            .with_detail(detail)
    }

    pub fn to_json_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("type".to_owned(), Value::String(self.error_type.clone()));
        map.insert("status".to_owned(), Value::from(self.status));
        for instance in self.instance.iter() {
            map.insert("instance".to_owned(), Value::String(instance.clone()));
        }
        for title in self.title.iter() {
            map.insert("title".to_owned(), Value::String(title.clone()));
        }
        for detail in self.detail.iter() {
            map.insert("detail".to_owned(), Value::String(detail.clone()));
        }
        Value::Object(map)
    }
}

impl fmt::Display for WorkflowError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} ({})", self.error_type, self.status)?;
        for title in self.title.iter() {
            write!(formatter, ": {title}")?;
        }
        for detail in self.detail.iter() {
            write!(formatter, " - {detail}")?;
        }
        for instance in self.instance.iter() {
            write!(formatter, " [{instance}]")?;
        }
        Ok(())
    }
}

impl std::error::Error for WorkflowError {}
