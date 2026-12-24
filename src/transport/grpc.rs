use crate::error::WorkflowError;
use crate::transport::http_types::{ResolvedAuth, TransportFuture};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct GrpcRequest {
    pub proto_source: String,
    pub proto_base_dir: Option<PathBuf>,
    pub service_name: String,
    pub host: String,
    pub port: u16,
    pub method: String,
    pub arguments: Value,
    pub auth: Option<ResolvedAuth>,
    pub metadata: BTreeMap<String, String>,
}

pub trait GrpcTransport: Send + Sync {
    fn invoke(&self, request: GrpcRequest) -> TransportFuture<'_, Result<Value, WorkflowError>>;
}

#[derive(Debug, Clone, Default)]
pub struct DisabledGrpcTransport;

impl GrpcTransport for DisabledGrpcTransport {
    fn invoke(&self, _request: GrpcRequest) -> TransportFuture<'_, Result<Value, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::configuration(
                "capability 'grpc' is disabled in this build (enable the 'grpc' Cargo feature)",
            ))
        })
    }
}
