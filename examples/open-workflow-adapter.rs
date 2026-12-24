#![deny(unused_must_use)]
#![deny(for_loops_over_fallibles)]
#![deny(dead_code)]
#![deny(unused_variables)]
#![deny(unused_assignments)]

use open_workflow::config::{Field, FieldSlot, empty_json_object, inspect_slot};
use open_workflow::error::{RuntimeError, WorkflowError};
use open_workflow::model::parse_workflow_str;
use open_workflow::runtime::{ExecutionReport, StatusPhase, WorkflowEngine};
use open_workflow::transport::{
    FixtureEntry, FixtureHttpTransport, HttpRequestData, HttpResponseData, HttpTransport,
    TransportFuture,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::io::{self, Read, Write};
use std::process::ExitCode;
use std::sync::Arc;

#[derive(Debug)]
enum AdapterInput {
    Absent,
    Present(Value),
}

fn absent_input() -> AdapterInput {
    AdapterInput::Absent
}

fn deserialize_present_input<'de, D: Deserializer<'de>>(de: D) -> Result<AdapterInput, D::Error> {
    Value::deserialize(de).map(AdapterInput::Present)
}

#[derive(Debug, Deserialize)]
struct AdapterRequest {
    definition: String,
    #[serde(
        default = "absent_input",
        deserialize_with = "deserialize_present_input"
    )]
    input: AdapterInput,
    #[serde(default)]
    children: Vec<String>,
    #[serde(default)]
    transport: Option<String>,
    #[serde(default)]
    fixtures: Vec<FixtureEntry>,
}

#[derive(Debug, Serialize)]
struct AdapterReply {
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<WorkflowError>,
    started: Vec<String>,
}

struct RejectAllHttpTransport;

impl HttpTransport for RejectAllHttpTransport {
    fn send(
        &self,
        request: HttpRequestData,
    ) -> TransportFuture<'_, Result<HttpResponseData, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::communication(
                500,
                format!(
                    "transport is disabled (none): blocked {} {}",
                    request.method, request.uri
                ),
            ))
        })
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run_adapter().await {
        Ok(reply) => match serde_json::to_string(&reply) {
            Ok(line) => {
                let mut out = io::stdout().lock();
                match writeln!(out, "{line}") {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(err) => {
                        tracing::error!(error = %err, "failed writing stdout");
                        eprintln!("failed writing stdout: {err}");
                        ExitCode::FAILURE
                    }
                }
            }
            Err(err) => {
                tracing::error!(error = %err, "failed serializing reply");
                eprintln!("failed serializing reply: {err}");
                ExitCode::FAILURE
            }
        },
        Err(err) => {
            tracing::error!(error = %err, "adapter error");
            eprintln!("adapter error: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run_adapter() -> Result<AdapterReply, RuntimeError> {
    let mut raw = String::new();
    io::stdin().read_to_string(&mut raw)?;
    let req: AdapterRequest = serde_json::from_str(&raw)?;
    let input = match req.input {
        AdapterInput::Present(val) => val,
        AdapterInput::Absent => empty_json_object(),
    };
    let transport_mode = FieldSlot {
        inner: req.transport,
    }
    .resolve_or_else(|| "none".to_owned());

    let http: Arc<dyn HttpTransport> = match transport_mode.as_str() {
        "fixture" => Arc::new(FixtureHttpTransport::new(req.fixtures, input.clone())),
        "none" => Arc::new(RejectAllHttpTransport),
        other => {
            return Err(RuntimeError::Validation {
                message: format!("unsupported transport mode '{other}'"),
            });
        }
    };

    let engine = WorkflowEngine::new().with_http(http);
    for child_src in &req.children {
        let child_wf = match parse_workflow_str(child_src) {
            Ok(wf) => wf,
            Err(err) => {
                tracing::warn!(error = %err, "child workflow parse failed");
                return Ok(fault_reply(err.into_workflow_error("/"), Vec::new()));
            }
        };
        engine.registry.register_replace(child_wf);
    }

    let workflow = match parse_workflow_str(&req.definition) {
        Ok(wf) => wf,
        Err(err) => {
            tracing::warn!(error = %err, "workflow parse failed");
            return Ok(fault_reply(err.into_workflow_error("/"), Vec::new()));
        }
    };

    let report = engine.execute(&workflow, input).await?;
    Ok(report_to_reply(report))
}

fn report_to_reply(report: ExecutionReport) -> AdapterReply {
    match report.status {
        StatusPhase::Completed => AdapterReply {
            status: "completed".to_owned(),
            output: Some(
                FieldSlot {
                    inner: report.output,
                }
                .resolve_or(Value::Null),
            ),
            error: None,
            started: report.started,
        },
        _ => {
            let err_slot = FieldSlot {
                inner: report.error,
            };
            let err = match inspect_slot(&err_slot) {
                Field::Present(e) => e.clone(),
                Field::Absent => WorkflowError::runtime("workflow faulted"),
            };
            fault_reply(err, report.started)
        }
    }
}

fn fault_reply(error: WorkflowError, started: Vec<String>) -> AdapterReply {
    AdapterReply {
        status: "faulted".to_owned(),
        output: None,
        error: Some(error),
        started,
    }
}
