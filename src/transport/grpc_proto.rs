use crate::config::{Field, FieldSlot, inspect_slot};
use crate::error::WorkflowError;
use crate::transport::grpc::{GrpcRequest, GrpcTransport};
use crate::transport::http_types::TransportFuture;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http2;
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost_reflect::prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, SerializeOptions};
use protox::file::{
    ChainFileResolver, File, FileResolver, GoogleFileResolver, IncludeFileResolver,
};
use protox::{Compiler, Error as ProtoxError};
use serde_json::Value;
use std::path::PathBuf;
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
pub struct ProtobufGrpcTransport;

impl ProtobufGrpcTransport {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self
    }
}

impl GrpcTransport for ProtobufGrpcTransport {
    fn invoke(&self, request: GrpcRequest) -> TransportFuture<'_, Result<Value, WorkflowError>> {
        Box::pin(async move { invoke_protobuf_grpc(request).await })
    }
}

struct InlineProtoResolver {
    file_name: String,
    source: String,
}

impl FileResolver for InlineProtoResolver {
    fn open_file(&self, name: &str) -> Result<File, ProtoxError> {
        if name == self.file_name {
            return File::from_source(name, &self.source);
        }
        Err(ProtoxError::file_not_found(name))
    }
}

async fn invoke_protobuf_grpc(request: GrpcRequest) -> Result<Value, WorkflowError> {
    let base_dir_slot = FieldSlot {
        inner: request.proto_base_dir.clone(),
    };
    let pool = compile_proto_pool(&request.proto_source, inspect_slot(&base_dir_slot))?;
    let method_desc = resolve_grpc_method(&pool, &request.service_name, &request.method)?;
    if method_desc.is_client_streaming() || method_desc.is_server_streaming() {
        return Err(WorkflowError::configuration(format!(
            "gRPC method '{}.{}' uses streaming; unary RPCs are supported",
            method_desc.parent_service().full_name(),
            method_desc.name()
        )));
    }
    let framed_body = encode_request_frame(&method_desc, &request.arguments)?;
    let http_req = build_http2_grpc_request(&request, &method_desc, framed_body)?;
    let (status_code, resp_headers, resp_trailers, resp_bytes) =
        send_http2_request(&request.host, request.port, http_req).await?;

    if status_code != 200 {
        return Err(WorkflowError::communication(
            status_code,
            format!("gRPC transport failed with HTTP status {status_code}"),
        ));
    }
    check_grpc_terminal_status(&resp_headers, &resp_trailers)?;
    decode_response_frame(&method_desc, &resp_bytes)
}

fn compile_proto_pool(
    proto_source: &str,
    base_dir: Field<&PathBuf>,
) -> Result<DescriptorPool, WorkflowError> {
    let root_name = "__open_workflow_service__.proto";
    let mut chain = ChainFileResolver::new();
    chain.add(InlineProtoResolver {
        file_name: root_name.to_owned(),
        source: proto_source.to_owned(),
    });
    if let Field::Present(dir) = base_dir {
        chain.add(IncludeFileResolver::new(dir.clone()));
    }
    chain.add(GoogleFileResolver::new());

    let mut compiler = Compiler::with_file_resolver(chain);
    compiler.include_imports(true);
    compiler
        .open_file(root_name)
        .map_err(|err| WorkflowError::configuration(format!("invalid .proto definition: {err}")))?;
    let fds = compiler.file_descriptor_set();
    DescriptorPool::from_file_descriptor_set(fds).map_err(|err| {
        WorkflowError::configuration(format!("failed building Protobuf descriptor pool: {err}"))
    })
}

fn resolve_grpc_method(
    pool: &DescriptorPool,
    service_name: &str,
    method_name: &str,
) -> Result<MethodDescriptor, WorkflowError> {
    let clean_name = service_name.trim_start_matches('.');
    let service = match pool.get_service_by_name(clean_name) {
        Some(svc) => svc,
        None => {
            let mut matched = Vec::new();
            for svc in pool.services() {
                if svc.name() == clean_name {
                    matched.push(svc);
                }
            }
            if matched.len() == 1 {
                matched.remove(0)
            } else {
                return Err(WorkflowError::configuration(format!(
                    "gRPC service '{service_name}' not found in proto descriptor"
                )));
            }
        }
    };
    for method in service.methods() {
        if method.name() == method_name {
            return Ok(method);
        }
    }
    Err(WorkflowError::configuration(format!(
        "gRPC method '{method_name}' not found on service '{}'",
        service.full_name()
    )))
}

fn encode_request_frame(
    method: &MethodDescriptor,
    arguments: &Value,
) -> Result<Vec<u8>, WorkflowError> {
    let input_desc = method.input();
    let msg = DynamicMessage::deserialize(input_desc, arguments).map_err(|err| {
        WorkflowError::validation(format!("gRPC request Protobuf mapping error: {err}"))
    })?;
    let encoded = msg.encode_to_vec();
    let msg_len = u32::try_from(encoded.len()).map_err(|err| {
        WorkflowError::communication(500, format!("gRPC message too large: {err}"))
    })?;
    let total = 5usize
        .checked_add(encoded.len())
        .ok_or_else(|| WorkflowError::communication(500, "gRPC frame size overflow"))?;
    let mut framed = Vec::with_capacity(total);
    framed.push(0);
    framed.extend_from_slice(&msg_len.to_be_bytes());
    framed.extend_from_slice(&encoded);
    Ok(framed)
}

fn build_http2_grpc_request(
    request: &GrpcRequest,
    method: &MethodDescriptor,
    framed_body: Vec<u8>,
) -> Result<Request<Full<Bytes>>, WorkflowError> {
    let authority = format_authority(&request.host, request.port);
    let uri_str = format!(
        "http://{authority}/{}/{}",
        method.parent_service().full_name(),
        method.name()
    );
    let uri: Uri = uri_str.parse().map_err(|err| {
        WorkflowError::configuration(format!("invalid gRPC URI '{uri_str}': {err}"))
    })?;
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    for auth in request.auth.iter() {
        builder = builder.header("authorization", auth.header_value());
    }
    for (k, v) in &request.metadata {
        let name = HeaderName::from_bytes(k.as_bytes()).map_err(|err| {
            WorkflowError::configuration(format!("invalid gRPC metadata header '{k}': {err}"))
        })?;
        let val = HeaderValue::from_str(v).map_err(|err| {
            WorkflowError::configuration(format!("invalid gRPC metadata value for '{k}': {err}"))
        })?;
        builder = builder.header(name, val);
    }
    builder
        .body(Full::new(Bytes::from(framed_body)))
        .map_err(|err| {
            WorkflowError::communication(500, format!("gRPC request build error: {err}"))
        })
}

fn format_authority(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

async fn send_http2_request(
    host: &str,
    port: u16,
    req: Request<Full<Bytes>>,
) -> Result<(u16, HeaderMap, Field<HeaderMap>, Bytes), WorkflowError> {
    let connect_addr = format_authority(host, port);
    let stream = TcpStream::connect(&connect_addr).await.map_err(|err| {
        WorkflowError::communication(503, format!("gRPC TCP connect to {connect_addr}: {err}"))
    })?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = http2::handshake(TokioExecutor::new(), io)
        .await
        .map_err(|err| {
            WorkflowError::communication(502, format!("gRPC HTTP/2 handshake failed: {err}"))
        })?;
    let conn_task = tokio::spawn(async move {
        match conn.await {
            Ok(()) => {}
            Err(err) => {
                tracing::warn!(error = %err, "gRPC HTTP/2 connection driver closed");
            }
        }
    });
    let resp = sender.send_request(req).await.map_err(|err| {
        WorkflowError::communication(502, format!("gRPC send_request failed: {err}"))
    })?;
    let status_code = resp.status().as_u16();
    let resp_headers = resp.headers().clone();
    let collected = resp.into_body().collect().await.map_err(|err| {
        WorkflowError::communication(502, format!("gRPC response read failed: {err}"))
    })?;
    let trailer_slot = FieldSlot {
        inner: collected.trailers().cloned(),
    };
    let trailers = match inspect_slot(&trailer_slot) {
        Field::Present(t) => Field::Present(t.clone()),
        Field::Absent => Field::Absent,
    };
    let bytes = collected.to_bytes();
    conn_task.abort();
    Ok((status_code, resp_headers, trailers, bytes))
}

fn check_grpc_terminal_status(
    headers: &HeaderMap,
    trailers: &Field<HeaderMap>,
) -> Result<(), WorkflowError> {
    let status_raw = lookup_trailer_or_header(headers, trailers, "grpc-status");
    let Field::Present(status_val) = status_raw else {
        return Err(WorkflowError::communication(
            502,
            "gRPC response missing mandatory grpc-status trailer/header",
        ));
    };
    let status_str = status_val.to_str().map_err(|err| {
        WorkflowError::communication(502, format!("invalid grpc-status encoding: {err}"))
    })?;
    let grpc_code: u32 = status_str.trim().parse().map_err(|err| {
        WorkflowError::communication(
            502,
            format!("invalid grpc-status integer '{status_str}': {err}"),
        )
    })?;
    if grpc_code == 0 {
        return Ok(());
    }
    let (http_status, code_name) = map_grpc_code(grpc_code);
    let detail = match lookup_trailer_or_header(headers, trailers, "grpc-message") {
        Field::Present(msg_val) => {
            let raw_msg = msg_val.to_str().map_err(|err| {
                WorkflowError::communication(502, format!("invalid grpc-message encoding: {err}"))
            })?;
            let decoded_msg = percent_decode_grpc_message(raw_msg);
            if decoded_msg.is_empty() {
                format!("gRPC status {grpc_code} ({code_name})")
            } else {
                format!("gRPC status {grpc_code} ({code_name}): {decoded_msg}")
            }
        }
        Field::Absent => format!("gRPC status {grpc_code} ({code_name})"),
    };
    Err(WorkflowError::communication(http_status, detail))
}

fn lookup_trailer_or_header<'a>(
    headers: &'a HeaderMap,
    trailers: &'a Field<HeaderMap>,
    name: &str,
) -> Field<&'a HeaderValue> {
    if let Field::Present(t_map) = trailers {
        let slot = FieldSlot {
            inner: t_map.get(name),
        };
        if let Field::Present(v) = inspect_slot(&slot) {
            return Field::Present(*v);
        }
    }
    let slot = FieldSlot {
        inner: headers.get(name),
    };
    match inspect_slot(&slot) {
        Field::Present(v) => Field::Present(*v),
        Field::Absent => Field::Absent,
    }
}

fn decode_response_frame(method: &MethodDescriptor, body: &Bytes) -> Result<Value, WorkflowError> {
    let output_desc = method.output();
    if body.is_empty() {
        let empty_msg = DynamicMessage::new(output_desc);
        return serialize_dynamic_message(&empty_msg);
    }
    if body.len() < 5 {
        return Err(WorkflowError::communication(
            502,
            format!("truncated gRPC response frame ({} bytes)", body.len()),
        ));
    }
    if body[0] != 0 {
        return Err(WorkflowError::communication(
            502,
            format!("unsupported gRPC compression flag {}", body[0]),
        ));
    }
    let len_bytes = [body[1], body[2], body[3], body[4]];
    let msg_len = usize::try_from(u32::from_be_bytes(len_bytes)).map_err(|err| {
        WorkflowError::communication(502, format!("gRPC frame length overflow: {err}"))
    })?;
    let expected_end = 5usize
        .checked_add(msg_len)
        .ok_or_else(|| WorkflowError::communication(502, "gRPC frame end overflow"))?;
    if body.len() < expected_end {
        return Err(WorkflowError::communication(
            502,
            format!(
                "incomplete gRPC response frame: expected {expected_end} bytes, got {}",
                body.len()
            ),
        ));
    }
    let msg = DynamicMessage::decode(output_desc, &body[5..expected_end]).map_err(|err| {
        WorkflowError::communication(502, format!("gRPC Protobuf decode failed: {err}"))
    })?;
    serialize_dynamic_message(&msg)
}

fn serialize_dynamic_message(msg: &DynamicMessage) -> Result<Value, WorkflowError> {
    let opts = SerializeOptions::new().skip_default_fields(false);
    let mut serializer = serde_json::Serializer::new(Vec::new());
    serde::Serialize::serialize(&msg_with_opts(msg, &opts), &mut serializer).map_err(|err| {
        WorkflowError::communication(500, format!("gRPC response JSON map error: {err}"))
    })?;
    serde_json::from_slice(&serializer.into_inner()).map_err(|err| {
        WorkflowError::communication(500, format!("gRPC response JSON parse error: {err}"))
    })
}

struct DynamicMsgJson<'a> {
    msg: &'a DynamicMessage,
    opts: &'a SerializeOptions,
}

fn msg_with_opts<'a>(msg: &'a DynamicMessage, opts: &'a SerializeOptions) -> DynamicMsgJson<'a> {
    DynamicMsgJson { msg, opts }
}

impl serde::Serialize for DynamicMsgJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.msg.serialize_with_options(serializer, self.opts)
    }
}

fn percent_decode_grpc_message(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        let remaining = bytes.len() - idx;
        if remaining >= 3
            && bytes[idx] == b'%'
            && let Field::Present(hi) = hex_nibble(bytes[idx + 1])
            && let Field::Present(lo) = hex_nibble(bytes[idx + 2])
        {
            out.push((hi << 4) | lo);
            idx += 3;
            continue;
        }
        out.push(bytes[idx]);
        idx += 1;
    }
    match String::from_utf8(out) {
        Ok(s) => s,
        Err(err) => {
            tracing::warn!(error = %err, "grpc-message was not valid UTF-8 after percent decode");
            input.to_owned()
        }
    }
}

fn hex_nibble(b: u8) -> Field<u8> {
    match b {
        b'0'..=b'9' => Field::Present(b - b'0'),
        b'a'..=b'f' => Field::Present(b - b'a' + 10),
        b'A'..=b'F' => Field::Present(b - b'A' + 10),
        _ => Field::Absent,
    }
}

fn map_grpc_code(code: u32) -> (u16, &'static str) {
    match code {
        0 => (200, "OK"),
        1 => (499, "CANCELLED"),
        2 => (500, "UNKNOWN"),
        3 => (400, "INVALID_ARGUMENT"),
        4 => (408, "DEADLINE_EXCEEDED"),
        5 => (404, "NOT_FOUND"),
        6 => (409, "ALREADY_EXISTS"),
        7 => (403, "PERMISSION_DENIED"),
        8 => (429, "RESOURCE_EXHAUSTED"),
        9 => (400, "FAILED_PRECONDITION"),
        10 => (409, "ABORTED"),
        11 => (400, "OUT_OF_RANGE"),
        12 => (501, "UNIMPLEMENTED"),
        13 => (500, "INTERNAL"),
        14 => (503, "UNAVAILABLE"),
        15 => (500, "DATA_LOSS"),
        16 => (401, "UNAUTHENTICATED"),
        _ => (500, "UNKNOWN"),
    }
}
