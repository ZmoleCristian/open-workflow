use crate::error::WorkflowError;
use crate::model::SchemaSpec;
use serde_json::Value;

pub fn validate_against_schema_doc(
    schema_spec: &SchemaSpec,
    schema_doc: &Value,
    instance: &Value,
) -> Result<(), WorkflowError> {
    let Some(base_format) = schema_spec.format.split(':').next() else {
        return Err(WorkflowError::validation("schema format cannot be empty"));
    };
    if base_format != "json" {
        return Err(WorkflowError::validation(format!(
            "unsupported schema format '{}'",
            schema_spec.format
        )));
    }
    let validator = match jsonschema::validator_for(schema_doc) {
        Ok(compiled) => compiled,
        Err(err) => {
            return Err(WorkflowError::validation(format!(
                "invalid JSON schema: {err}"
            )));
        }
    };
    match validator.validate(instance) {
        Ok(()) => Ok(()),
        Err(err) => Err(WorkflowError::validation(format!(
            "schema validation failed: {err}"
        ))),
    }
}
