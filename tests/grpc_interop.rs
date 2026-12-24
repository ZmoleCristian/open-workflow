use open_workflow::model::parse_workflow_yaml;
use open_workflow::runtime::{StatusPhase, WorkflowEngine};
use serde_json::{Value, json};
use std::fs;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};
use uuid::Uuid;

const GREETER_PROTO: &str = r#"
syntax = "proto3";
package acme.v1;

service Greeter {
  rpc SayHello (HelloRequest) returns (HelloReply);
  rpc InspectStatus (StatusRequest) returns (HelloReply);
  rpc SlowEcho (HelloRequest) returns (HelloReply);
}

message HelloRequest {
  string name = 1;
  int32 repeat = 2;
  repeated string tags = 3;
  MetadataInfo meta = 4;
}

message MetadataInfo {
  string trace_id = 1;
}

message HelloReply {
  string message = 1;
  int32 count = 2;
  repeated string echoed_tags = 3;
  string received_auth = 4;
  string received_trace = 5;
}

message StatusRequest {
  string mode = 1;
}
"#;

#[derive(Clone, PartialEq, prost::Message)]
struct MetadataInfo {
    #[prost(string, tag = "1")]
    trace_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct HelloRequest {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(int32, tag = "2")]
    repeat: i32,
    #[prost(string, repeated, tag = "3")]
    tags: Vec<String>,
    #[prost(message, optional, tag = "4")]
    meta: Option<MetadataInfo>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct HelloReply {
    #[prost(string, tag = "1")]
    message: String,
    #[prost(int32, tag = "2")]
    count: i32,
    #[prost(string, repeated, tag = "3")]
    echoed_tags: Vec<String>,
    #[prost(string, tag = "4")]
    received_auth: String,
    #[prost(string, tag = "5")]
    received_trace: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StatusRequest {
    #[prost(string, tag = "1")]
    mode: String,
}

#[derive(Debug, Clone)]
struct ObservedRpc {
    method: String,
    auth: String,
    name: String,
}

#[derive(Clone)]
struct GreeterState {
    observed: Arc<Mutex<Vec<ObservedRpc>>>,
    slow_started: Arc<AtomicUsize>,
    slow_finished: Arc<AtomicUsize>,
}

struct SayHelloSvc(GreeterState);

impl tonic::server::UnaryService<HelloRequest> for SayHelloSvc {
    type Response = HelloReply;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Response<HelloReply>, Status>> + Send>,
    >;

    fn call(&mut self, request: Request<HelloRequest>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move {
            let auth = extract_meta(request.metadata(), "authorization");
            let req = request.into_inner();
            let trace = req
                .meta
                .as_ref()
                .map(|m| m.trace_id.clone())
                .unwrap_or_default();
            state.observed.lock().unwrap().push(ObservedRpc {
                method: "SayHello".to_owned(),
                auth: auth.clone(),
                name: req.name.clone(),
            });
            let count = req.repeat.max(1);
            let msg = format!("Hello, {}!", req.name);
            Ok(Response::new(HelloReply {
                message: msg,
                count,
                echoed_tags: req.tags,
                received_auth: auth,
                received_trace: trace,
            }))
        })
    }
}

struct InspectStatusSvc(GreeterState);

impl tonic::server::UnaryService<StatusRequest> for InspectStatusSvc {
    type Response = HelloReply;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Response<HelloReply>, Status>> + Send>,
    >;

    fn call(&mut self, request: Request<StatusRequest>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move {
            let req = request.into_inner();
            state.observed.lock().unwrap().push(ObservedRpc {
                method: format!("InspectStatus:{}", req.mode),
                auth: String::new(),
                name: req.mode.clone(),
            });
            match req.mode.as_str() {
                "not_found" => Err(Status::not_found("pet 99 not found")),
                "permission_denied" => Err(Status::permission_denied("missing role:admin")),
                "invalid_arg" => Err(Status::invalid_argument("repeat must be positive")),
                _ => Ok(Response::new(HelloReply {
                    message: "ok".to_owned(),
                    count: 1,
                    echoed_tags: Vec::new(),
                    received_auth: String::new(),
                    received_trace: String::new(),
                })),
            }
        })
    }
}

struct SlowEchoSvc(GreeterState);

impl tonic::server::UnaryService<HelloRequest> for SlowEchoSvc {
    type Response = HelloReply;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Response<HelloReply>, Status>> + Send>,
    >;

    fn call(&mut self, request: Request<HelloRequest>) -> Self::Future {
        let state = self.0.clone();
        Box::pin(async move {
            let req = request.into_inner();
            state.slow_started.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(500)).await;
            state.slow_finished.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(HelloReply {
                message: format!("Slow {}", req.name),
                count: 1,
                echoed_tags: Vec::new(),
                received_auth: String::new(),
                received_trace: String::new(),
            }))
        })
    }
}

fn extract_meta(meta: &MetadataMap, key: &str) -> String {
    meta.get(key)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned()
}

#[derive(Clone)]
struct GreeterTonicServer {
    state: GreeterState,
}

impl tonic::server::NamedService for GreeterTonicServer {
    const NAME: &'static str = "acme.v1.Greeter";
}

impl tonic::codegen::Service<http::Request<tonic::body::Body>> for GreeterTonicServer {
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<tonic::body::Body>) -> Self::Future {
        let state = self.state.clone();
        let path = req.uri().path().to_owned();
        Box::pin(async move {
            match path.as_str() {
                "/acme.v1.Greeter/SayHello" => {
                    let codec = tonic_prost::ProstCodec::<HelloReply, HelloRequest>::default();
                    let mut grpc = tonic::server::Grpc::new(codec);
                    Ok(grpc.unary(SayHelloSvc(state), req).await)
                }
                "/acme.v1.Greeter/InspectStatus" => {
                    let codec = tonic_prost::ProstCodec::<HelloReply, StatusRequest>::default();
                    let mut grpc = tonic::server::Grpc::new(codec);
                    Ok(grpc.unary(InspectStatusSvc(state), req).await)
                }
                "/acme.v1.Greeter/SlowEcho" => {
                    let codec = tonic_prost::ProstCodec::<HelloReply, HelloRequest>::default();
                    let mut grpc = tonic::server::Grpc::new(codec);
                    Ok(grpc.unary(SlowEchoSvc(state), req).await)
                }
                _ => Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .header("grpc-status", "12")
                    .header("grpc-message", "unimplemented method")
                    .body(tonic::body::Body::empty())
                    .unwrap()),
            }
        })
    }
}

async fn spawn_tonic_greeter() -> (SocketAddr, GreeterState) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let state = GreeterState {
        observed: Arc::new(Mutex::new(Vec::new())),
        slow_started: Arc::new(AtomicUsize::new(0)),
        slow_finished: Arc::new(AtomicUsize::new(0)),
    };
    let svc = GreeterTonicServer {
        state: state.clone(),
    };
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    (addr, state)
}

#[tokio::test]
async fn tonic_http2_protobuf_interop_metadata_trailers_and_cancellation() {
    let (addr, state) = spawn_tonic_greeter().await;
    let proto_path = std::env::temp_dir().join(format!("greeter_{}.proto", Uuid::new_v4()));
    fs::write(&proto_path, GREETER_PROTO).expect("write proto");
    let proto_uri = format!("file://{}", proto_path.display());

    // 1. Unary Protobuf RPC with nested message, repeated field, scalar fields, and Bearer auth metadata
    let ok_yaml = format!(
        r#"
document: {{ dsl: '1.1.0', namespace: grpc-interop, name: grpc-ok, version: '1.0.0' }}
use:
  authentications:
    grpcBearer:
      bearer:
        token: secret-grpc-token
do:
  - greet:
      call: grpc
      with:
        proto:
          endpoint: '{proto_uri}'
        service:
          name: acme.v1.Greeter
          host: 127.0.0.1
          port: {}
          authentication:
            use: grpcBearer
        method: SayHello
        arguments:
          name: '${{ .who }}'
          repeat: 3
          tags: [alpha, beta]
          meta:
            traceId: trace-99
"#,
        addr.port()
    );
    let wf = parse_workflow_yaml(&ok_yaml).expect("parse grpc workflow");
    let engine = WorkflowEngine::new();
    let report = engine
        .execute(&wf, json!({ "who": "Ada" }))
        .await
        .expect("exec");
    assert_eq!(
        report.status,
        StatusPhase::Completed,
        "gRPC call to independent tonic Protobuf server failed: {:?}",
        report.error
    );
    let out: Value = report.output.expect("output");
    assert_eq!(out["message"], "Hello, Ada!");
    assert_eq!(out["count"], 3);
    assert_eq!(out["echoedTags"], json!(["alpha", "beta"]));
    assert_eq!(out["receivedAuth"], "Bearer secret-grpc-token");
    assert_eq!(out["receivedTrace"], "trace-99");

    // Verify independent peer actually received the Protobuf request and metadata
    {
        let obs = state.observed.lock().unwrap();
        assert_eq!(obs.len(), 1);
        assert_eq!(obs[0].method, "SayHello");
        assert_eq!(obs[0].name, "Ada");
        assert_eq!(obs[0].auth, "Bearer secret-grpc-token");
    }

    // 2. Non-zero gRPC statuses (delivered in real HTTP/2 trailers/headers with HTTP 200!) MUST fail
    for (mode, expected_status, expected_snippet) in [
        ("not_found", 404u16, "pet 99 not found"),
        ("permission_denied", 403u16, "missing role:admin"),
        ("invalid_arg", 400u16, "repeat must be positive"),
    ] {
        let err_yaml = format!(
            r#"
document: {{ dsl: '1.1.0', namespace: grpc-interop, name: grpc-err, version: '1.0.0' }}
do:
  - check:
      call: grpc
      with:
        proto:
          endpoint: '{proto_uri}'
        service:
          name: acme.v1.Greeter
          host: 127.0.0.1
          port: {}
        method: InspectStatus
        arguments:
          mode: '{mode}'
"#,
            addr.port()
        );
        let err_wf = parse_workflow_yaml(&err_yaml).expect("parse err wf");
        let err_rep = engine.execute(&err_wf, json!({})).await.expect("exec");
        assert_eq!(
            err_rep.status,
            StatusPhase::Faulted,
            "non-zero grpc-status ({mode}) MUST fault, never succeed on HTTP 200"
        );
        let wf_err = err_rep.error.expect("error");
        assert_eq!(
            wf_err.status, expected_status,
            "mode={mode}, err={wf_err:?}"
        );
        assert!(
            wf_err
                .detail
                .as_deref()
                .unwrap_or("")
                .contains(expected_snippet),
            "expected grpc-message '{expected_snippet}' in {:?}",
            wf_err.detail
        );
    }

    // 3. Real cancellation via task timeout drops the HTTP/2 stream before handler completes
    let cancel_yaml = format!(
        r#"
document: {{ dsl: '1.1.0', namespace: grpc-interop, name: grpc-cancel, version: '1.0.0' }}
do:
  - slow:
      timeout:
        after:
          milliseconds: 80
      call: grpc
      with:
        proto:
          endpoint: '{proto_uri}'
        service:
          name: acme.v1.Greeter
          host: 127.0.0.1
          port: {}
        method: SlowEcho
        arguments:
          name: sleepy
"#,
        addr.port()
    );
    let cancel_wf = parse_workflow_yaml(&cancel_yaml).expect("parse cancel wf");
    let cancel_rep = engine.execute(&cancel_wf, json!({})).await.expect("exec");
    assert_eq!(cancel_rep.status, StatusPhase::Faulted);
    assert_eq!(cancel_rep.error.as_ref().map(|e| e.status), Some(408));
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(state.slow_started.load(Ordering::SeqCst), 1);
    assert_eq!(
        state.slow_finished.load(Ordering::SeqCst),
        0,
        "HTTP/2 RST_STREAM cancellation must cancel the server handler before completion"
    );

    let _ = fs::remove_file(&proto_path);
}

#[tokio::test]
async fn http2_trailers_only_nonzero_and_missing_grpc_status_and_relative_imports() {
    use bytes::Bytes;
    use futures_util::stream;
    use http::{HeaderMap, HeaderValue};
    use http_body_util::StreamBody;
    use hyper::body::Frame;
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use prost::Message;

    // Spawn a raw HTTP/2 server that returns HTTP 200 OK with valid Protobuf body + real HTTP/2 trailers
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(|req: http::Request<hyper::body::Incoming>| async move {
                    let path = req.uri().path().to_owned();
                    let ok_msg = HelloReply {
                        message: "looks ok in body".to_owned(),
                        count: 1,
                        echoed_tags: Vec::new(),
                        received_auth: String::new(),
                        received_trace: String::new(),
                    };
                    let raw = ok_msg.encode_to_vec();
                    let mut framed = Vec::with_capacity(5 + raw.len());
                    framed.push(0u8);
                    framed.extend_from_slice(&(raw.len() as u32).to_be_bytes());
                    framed.extend_from_slice(&raw);

                    let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
                        if path == "/acme.v1.Greeter/SayHello" {
                            // HTTP 200 + valid Protobuf body + NON-ZERO grpc-status ONLY in HTTP/2 trailers!
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("13"));
                            trailers.insert(
                                "grpc-message",
                                HeaderValue::from_static("trailer%20internal%20boom%21"),
                            );
                            vec![
                                Ok(Frame::data(Bytes::from(framed))),
                                Ok(Frame::trailers(trailers)),
                            ]
                        } else {
                            // HTTP 200 + valid Protobuf body + MISSING grpc-status altogether!
                            vec![Ok(Frame::data(Bytes::from(framed)))]
                        };
                    let body = StreamBody::new(stream::iter(frames));
                    Ok::<_, std::convert::Infallible>(
                        http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(body)
                            .unwrap(),
                    )
                });
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    // Also verify relative proto `import "common.proto";` from file:// directory!
    let dir = std::env::temp_dir().join(format!("ow_proto_imp_{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("mkdir");
    fs::write(
        dir.join("common.proto"),
        r#"
syntax = "proto3";
package acme.v1;
message MetadataInfo { string trace_id = 1; }
"#,
    )
    .expect("write common");
    let main_proto = dir.join("service.proto");
    fs::write(
        &main_proto,
        r#"
syntax = "proto3";
package acme.v1;
import "common.proto";
service Greeter {
  rpc SayHello (HelloRequest) returns (HelloReply);
  rpc MissingStatus (HelloRequest) returns (HelloReply);
}
message HelloRequest { string name = 1; int32 repeat = 2; repeated string tags = 3; MetadataInfo meta = 4; }
message HelloReply { string message = 1; int32 count = 2; repeated string echoed_tags = 3; string received_auth = 4; string received_trace = 5; }
"#,
    )
    .expect("write service");
    let proto_uri = format!("file://{}", main_proto.display());
    let engine = WorkflowEngine::new();

    // Case 1: HTTP 200 + valid body + trailing grpc-status: 13 -> MUST FAULT with percent-decoded message!
    let wf_trailer_err = parse_workflow_yaml(&format!(
        r#"
document: {{ dsl: '1.1.0', namespace: grpc-interop, name: trailer-err, version: '1.0.0' }}
do:
  - call1:
      call: grpc
      with:
        proto: {{ endpoint: '{proto_uri}' }}
        service: {{ name: acme.v1.Greeter, host: 127.0.0.1, port: {} }}
        method: SayHello
        arguments: {{ name: test, meta: {{ traceId: t1 }} }}
"#,
        addr.port()
    ))
    .expect("parse");
    let rep1 = engine
        .execute(&wf_trailer_err, json!({}))
        .await
        .expect("exec");
    assert_eq!(
        rep1.status,
        StatusPhase::Faulted,
        "HTTP 200 with trailing grpc-status=13 MUST fault"
    );
    let err1 = rep1.error.expect("err1");
    assert_eq!(err1.status, 500);
    assert!(
        err1.detail
            .as_deref()
            .unwrap_or("")
            .contains("trailer internal boom!"),
        "expected percent-decoded trailer grpc-message, got {:?}",
        err1.detail
    );

    // Case 2: HTTP 200 + valid body + MISSING grpc-status -> MUST FAULT!
    let wf_missing_status = parse_workflow_yaml(&format!(
        r#"
document: {{ dsl: '1.1.0', namespace: grpc-interop, name: missing-status, version: '1.0.0' }}
do:
  - call2:
      call: grpc
      with:
        proto: {{ endpoint: '{proto_uri}' }}
        service: {{ name: acme.v1.Greeter, host: 127.0.0.1, port: {} }}
        method: MissingStatus
        arguments: {{ name: test }}
"#,
        addr.port()
    ))
    .expect("parse");
    let rep2 = engine
        .execute(&wf_missing_status, json!({}))
        .await
        .expect("exec");
    assert_eq!(
        rep2.status,
        StatusPhase::Faulted,
        "HTTP 200 without grpc-status MUST NOT succeed"
    );
    assert!(
        rep2.error
            .as_ref()
            .and_then(|e| e.detail.as_deref())
            .unwrap_or("")
            .contains("missing mandatory grpc-status")
    );

    let _ = fs::remove_dir_all(&dir);
}
