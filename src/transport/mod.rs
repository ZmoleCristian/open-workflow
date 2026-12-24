#[cfg(any(feature = "a2a", feature = "mcp"))]
mod a2a;
mod asyncapi_grpc;
#[cfg(feature = "asyncapi")]
mod asyncapi_live;
mod auth;
mod grpc;
#[cfg(feature = "grpc")]
mod grpc_proto;
mod http_types;
#[cfg(feature = "mcp")]
mod mcp;
#[cfg(feature = "openapi")]
mod openapi;

#[cfg(any(feature = "a2a", feature = "mcp"))]
pub use a2a::parse_jsonrpc_result_with_id;
#[cfg(feature = "a2a")]
pub use a2a::{A2aInvocation, execute_a2a_call, parse_jsonrpc_result};
pub use asyncapi_grpc::{
    AsyncApiBroker, AsyncApiInboundMessage, AsyncApiTarget, DisabledAsyncApiBroker,
    MemoryAsyncApiBroker, PublishedAsyncApiRecord, rewrite_catalog_function_uri,
    rewrite_git_raw_url,
};
#[cfg(feature = "asyncapi")]
pub use asyncapi_grpc::{AsyncApiResolveParams, resolve_asyncapi_target};
#[cfg(feature = "asyncapi")]
pub use asyncapi_live::ProtocolAsyncApiBroker;
pub use auth::{AuthSecretStore, resolve_authentication};
pub use grpc::{DisabledGrpcTransport, GrpcRequest, GrpcTransport};
#[cfg(feature = "grpc")]
pub use grpc_proto::ProtobufGrpcTransport;
#[cfg(feature = "http")]
pub use http_types::ReqwestHttpTransport;
pub use http_types::{
    DisabledHttpTransport, FixtureEntry, FixtureHttpTransport, HttpRequestData, HttpResponseData,
    HttpTransport, ResolvedAuth, TransportFuture, decode_response_content, fetch_external_bytes,
    find_header_case_insensitive, format_http_output,
};
#[cfg(feature = "mcp")]
pub use mcp::{McpInvocation, execute_mcp_http, execute_mcp_stdio};
#[cfg(feature = "openapi")]
pub use openapi::{OpenApiInvocation, execute_openapi_call};
