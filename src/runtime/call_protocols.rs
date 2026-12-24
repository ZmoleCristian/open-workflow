#[cfg(any(
    feature = "asyncapi",
    feature = "grpc",
    feature = "a2a",
    feature = "mcp"
))]
use crate::config::Field;
#[cfg(any(
    feature = "asyncapi",
    feature = "grpc",
    feature = "a2a",
    feature = "mcp"
))]
use crate::config::{FieldSlot, inspect_slot};
use crate::error::WorkflowError;
use crate::expression::EvalScope;
#[cfg(any(
    feature = "asyncapi",
    feature = "grpc",
    feature = "a2a",
    feature = "mcp"
))]
use crate::expression::evaluate_value_template;
#[cfg(feature = "mcp")]
use crate::expression::{evaluate_string_template, value_to_display_string};
#[cfg(feature = "asyncapi")]
use crate::model::AsyncApiOutboundMessage;
#[cfg(feature = "mcp")]
use crate::model::McpTransportKind;
use crate::model::{A2aCall, AsyncApiCall, GrpcCall, McpCall};
use crate::runtime::call_exec::CallOutcome;
use crate::runtime::context::ExecState;
#[cfg(feature = "mcp")]
use crate::runtime::context::resolve_duration_spec;
#[cfg(any(
    feature = "asyncapi",
    feature = "grpc",
    feature = "a2a",
    feature = "mcp"
))]
use crate::runtime::context::resolve_endpoint_and_auth;
#[cfg(feature = "grpc")]
use crate::runtime::context::{fetch_resource_bytes, resolve_auth_ref};
#[cfg(feature = "asyncapi")]
use crate::runtime::listen_exec::execute_asyncapi_subscription;
use crate::runtime::state::WorkflowEngine;
#[cfg(feature = "grpc")]
use crate::transport::GrpcRequest;
#[cfg(feature = "a2a")]
use crate::transport::{A2aInvocation, execute_a2a_call};
#[cfg(feature = "asyncapi")]
use crate::transport::{AsyncApiResolveParams, AsyncApiTarget, resolve_asyncapi_target};
#[cfg(feature = "mcp")]
use crate::transport::{McpInvocation, execute_mcp_http, execute_mcp_stdio};
#[cfg(any(
    feature = "asyncapi",
    feature = "grpc",
    feature = "a2a",
    feature = "mcp"
))]
use serde_json::Map;
use serde_json::Value;
#[cfg(any(feature = "grpc", feature = "mcp"))]
use std::collections::BTreeMap;

#[cfg(feature = "asyncapi")]
pub async fn execute_asyncapi(
    asyncapi: &AsyncApiCall,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    let target = resolve_asyncapi_call_target(asyncapi, input, scope, state, engine).await?;
    let msg_slot = FieldSlot {
        inner: asyncapi.message.clone(),
    };
    if let Field::Present(outbound) = inspect_slot(&msg_slot) {
        let out = publish_asyncapi_outbound(target, outbound, input, scope, engine).await?;
        return Ok(CallOutcome {
            output: out,
            resolved_auth: None,
            override_directive: Field::Absent,
        });
    }
    let sub_slot = FieldSlot {
        inner: asyncapi.subscription.clone(),
    };
    match inspect_slot(&sub_slot) {
        Field::Present(sub) => {
            let out =
                execute_asyncapi_subscription(target, sub, pointer, input, scope, state, engine)
                    .await?;
            Ok(CallOutcome {
                output: out.output,
                resolved_auth: None,
                override_directive: out.directive,
            })
        }
        Field::Absent => Err(WorkflowError::configuration(
            "AsyncAPI call requires message or subscription",
        )),
    }
}

#[cfg(feature = "asyncapi")]
async fn resolve_asyncapi_call_target(
    asyncapi: &AsyncApiCall,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<AsyncApiTarget, WorkflowError> {
    let (doc_uri, doc_auth) = resolve_endpoint_and_auth(
        &asyncapi.document.endpoint,
        state,
        engine,
        input,
        scope,
        "GET",
    )
    .await?;
    let doc_auth_ref = match &doc_auth {
        Field::Present(a) => Field::Present(a),
        Field::Absent => Field::Absent,
    };
    let server_slot = FieldSlot {
        inner: asyncapi.server.clone(),
    };
    let (server_name, server_vars) = match inspect_slot(&server_slot) {
        Field::Present(s) => {
            let mut vars = Map::new();
            for (k, v) in &s.variables {
                vars.insert(k.clone(), evaluate_value_template(v, input, scope)?);
            }
            (Field::Present(s.name.as_str()), vars)
        }
        Field::Absent => (Field::Absent, Map::new()),
    };
    let channel_slot = FieldSlot {
        inner: asyncapi.channel.clone(),
    };
    let op_slot = FieldSlot {
        inner: asyncapi.operation.clone(),
    };
    let proto_slot = FieldSlot {
        inner: asyncapi.protocol.clone(),
    };
    resolve_asyncapi_target(
        AsyncApiResolveParams {
            doc_uri: &doc_uri,
            doc_auth: doc_auth_ref,
            channel_v2: match inspect_slot(&channel_slot) {
                Field::Present(s) => Field::Present(s.as_str()),
                Field::Absent => Field::Absent,
            },
            operation_v3: match inspect_slot(&op_slot) {
                Field::Present(s) => Field::Present(s.as_str()),
                Field::Absent => Field::Absent,
            },
            server_name,
            server_vars: &server_vars,
            protocol: match inspect_slot(&proto_slot) {
                Field::Present(s) => Field::Present(s.as_str()),
                Field::Absent => Field::Absent,
            },
        },
        engine.http.as_ref(),
    )
    .await
}

#[cfg(feature = "asyncapi")]
async fn publish_asyncapi_outbound(
    target: AsyncApiTarget,
    outbound: &AsyncApiOutboundMessage,
    input: &Value,
    scope: &EvalScope,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let payload_slot = FieldSlot {
        inner: outbound.payload.clone(),
    };
    let payload = match inspect_slot(&payload_slot) {
        Field::Present(p) => evaluate_value_template(p, input, scope)?,
        Field::Absent => Value::Null,
    };
    let hdr_slot = FieldSlot {
        inner: outbound.headers.clone(),
    };
    let mut hdrs = Map::new();
    if let Field::Present(h_map) = inspect_slot(&hdr_slot) {
        for (k, v) in h_map {
            hdrs.insert(k.clone(), evaluate_value_template(v, input, scope)?);
        }
    }
    engine.asyncapi_broker.publish(target, payload, hdrs).await
}

#[cfg(not(feature = "asyncapi"))]
pub async fn execute_asyncapi(
    _asyncapi: &AsyncApiCall,
    _pointer: &str,
    _input: &Value,
    _scope: &EvalScope,
    _state: &mut ExecState,
    _engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'asyncapi' is disabled in this build (enable the 'asyncapi' Cargo feature)",
    ))
}

#[cfg(feature = "grpc")]
pub async fn execute_grpc(
    grpc: &GrpcCall,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    let (proto_uri, _proto_auth) =
        resolve_endpoint_and_auth(&grpc.proto.endpoint, state, engine, input, scope, "GET").await?;
    let proto_base_dir = extract_file_parent_dir(&proto_uri);
    let proto_bytes = fetch_resource_bytes(&grpc.proto, state, engine, input, scope).await?;
    let proto_source = String::from_utf8(proto_bytes)
        .map_err(|err| WorkflowError::communication(500, format!("proto is not UTF-8: {err}")))?;
    let port = FieldSlot {
        inner: grpc.service.port,
    }
    .resolve_or(50051);
    let auth_slot = FieldSlot {
        inner: grpc.service.authentication.clone(),
    };
    let uri = format!(
        "grpc://{}:{}/{}",
        grpc.service.host, port, grpc.service.name
    );
    let resolved_auth = match inspect_slot(&auth_slot) {
        Field::Present(auth_ref) => {
            Some(resolve_auth_ref(auth_ref, state, engine, input, scope, "POST", &uri).await?)
        }
        Field::Absent => None,
    };
    let mut args = Map::new();
    for (k, v) in &grpc.arguments {
        args.insert(k.clone(), evaluate_value_template(v, input, scope)?);
    }
    let output = engine
        .grpc
        .invoke(GrpcRequest {
            proto_source,
            proto_base_dir,
            service_name: grpc.service.name.clone(),
            host: grpc.service.host.clone(),
            port,
            method: grpc.method.clone(),
            arguments: Value::Object(args),
            auth: resolved_auth.clone(),
            metadata: BTreeMap::new(),
        })
        .await?;
    Ok(CallOutcome {
        output,
        resolved_auth,
        override_directive: Field::Absent,
    })
}

#[cfg(feature = "grpc")]
fn extract_file_parent_dir(uri: &str) -> Option<std::path::PathBuf> {
    let path_str = uri.strip_prefix("file://")?;
    std::path::Path::new(path_str)
        .parent()
        .map(std::path::Path::to_path_buf)
}

#[cfg(not(feature = "grpc"))]
pub async fn execute_grpc(
    _grpc: &GrpcCall,
    _input: &Value,
    _scope: &EvalScope,
    _state: &ExecState,
    _engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'grpc' is disabled in this build (enable the 'grpc' Cargo feature)",
    ))
}

#[cfg(feature = "a2a")]
pub async fn execute_a2a(
    a2a: &A2aCall,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    let card_slot = FieldSlot {
        inner: a2a.agent_card.clone(),
    };
    let (card_uri, card_auth) = match inspect_slot(&card_slot) {
        Field::Present(card) => {
            let (u, a) =
                resolve_endpoint_and_auth(&card.endpoint, state, engine, input, scope, "GET")
                    .await?;
            (Field::Present(u), a)
        }
        Field::Absent => (Field::Absent, Field::Absent),
    };
    let server_slot = FieldSlot {
        inner: a2a.server.clone(),
    };
    let (server_uri, server_auth) = match inspect_slot(&server_slot) {
        Field::Present(ep) => {
            let (u, a) = resolve_endpoint_and_auth(ep, state, engine, input, scope, "POST").await?;
            (Field::Present(u), a)
        }
        Field::Absent => (Field::Absent, Field::Absent),
    };
    let params_slot = FieldSlot {
        inner: a2a.parameters.clone(),
    };
    let params = match inspect_slot(&params_slot) {
        Field::Present(p) => evaluate_value_template(p, input, scope)?,
        Field::Absent => Value::Object(Map::new()),
    };
    let output = execute_a2a_call(
        A2aInvocation {
            method: &a2a.method,
            agent_card_uri: match &card_uri {
                Field::Present(u) => Field::Present(u.as_str()),
                Field::Absent => Field::Absent,
            },
            agent_card_auth: match &card_auth {
                Field::Present(a) => Field::Present(a),
                Field::Absent => Field::Absent,
            },
            server_uri: match &server_uri {
                Field::Present(u) => Field::Present(u.as_str()),
                Field::Absent => Field::Absent,
            },
            server_auth: match &server_auth {
                Field::Present(a) => Field::Present(a),
                Field::Absent => Field::Absent,
            },
            parameters: params,
        },
        engine.http.as_ref(),
    )
    .await?;
    Ok(CallOutcome {
        output,
        resolved_auth: server_auth.into_slot().inner,
        override_directive: Field::Absent,
    })
}

#[cfg(not(feature = "a2a"))]
pub async fn execute_a2a(
    _a2a: &A2aCall,
    _input: &Value,
    _scope: &EvalScope,
    _state: &ExecState,
    _engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'a2a' is disabled in this build (enable the 'a2a' Cargo feature)",
    ))
}

#[cfg(feature = "mcp")]
pub async fn execute_mcp(
    mcp: &McpCall,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    let params_slot = FieldSlot {
        inner: mcp.parameters.clone(),
    };
    let params = match inspect_slot(&params_slot) {
        Field::Present(p) => evaluate_value_template(p, input, scope)?,
        Field::Absent => Value::Object(Map::new()),
    };
    let client_slot = FieldSlot {
        inner: mcp.client.clone(),
    };
    let invocation = McpInvocation {
        protocol_version: &mcp.protocol_version,
        method: &mcp.method,
        parameters: params,
        client: inspect_slot(&client_slot),
    };
    let timeout_slot = FieldSlot {
        inner: mcp.timeout.clone(),
    };
    let timeout_dur = match inspect_slot(&timeout_slot) {
        Field::Present(dur_spec) => Field::Present(resolve_duration_spec(dur_spec, input, scope)?),
        Field::Absent => Field::Absent,
    };
    let fut = run_mcp_transport(mcp, &invocation, input, scope, state, engine);
    let output = match timeout_dur {
        Field::Present(dur) => {
            tokio::select! {
                res = fut => res?,
                () = engine.clock.sleep(dur) => {
                    return Err(WorkflowError::timeout(format!("MCP call '{}' timed out", mcp.method)));
                }
            }
        }
        Field::Absent => fut.await?,
    };
    Ok(CallOutcome {
        output,
        resolved_auth: None,
        override_directive: Field::Absent,
    })
}

#[cfg(feature = "mcp")]
async fn run_mcp_transport(
    mcp: &McpCall,
    invocation: &McpInvocation<'_>,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    match &mcp.transport.kind {
        McpTransportKind::Http(http_cfg) => {
            let (uri, auth) =
                resolve_endpoint_and_auth(&http_cfg.endpoint, state, engine, input, scope, "POST")
                    .await?;
            let mut headers = BTreeMap::new();
            for (k, v) in &http_cfg.headers {
                let eval = evaluate_string_template(v, input, scope)?;
                headers.insert(k.clone(), value_to_display_string(&eval));
            }
            let auth_ref = match &auth {
                Field::Present(a) => Field::Present(a),
                Field::Absent => Field::Absent,
            };
            execute_mcp_http(&uri, &headers, auth_ref, invocation, engine.http.as_ref()).await
        }
        McpTransportKind::Stdio(stdio_cfg) => {
            let cmd_val = evaluate_string_template(&stdio_cfg.command, input, scope)?;
            let cmd_str = value_to_display_string(&cmd_val);
            let mut args = Vec::with_capacity(stdio_cfg.arguments.len());
            for a in &stdio_cfg.arguments {
                let eval = evaluate_string_template(a, input, scope)?;
                args.push(value_to_display_string(&eval));
            }
            let mut env = BTreeMap::new();
            for (k, v) in &stdio_cfg.environment {
                let eval = evaluate_string_template(v, input, scope)?;
                env.insert(k.clone(), value_to_display_string(&eval));
            }
            execute_mcp_stdio(&cmd_str, &args, &env, invocation).await
        }
    }
}

#[cfg(not(feature = "mcp"))]
pub async fn execute_mcp(
    _mcp: &McpCall,
    _input: &Value,
    _scope: &EvalScope,
    _state: &ExecState,
    _engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'mcp' is disabled in this build (enable the 'mcp' Cargo feature)",
    ))
}
