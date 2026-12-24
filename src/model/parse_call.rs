use crate::config::{DEFAULT_HTTP_OUTPUT, DEFAULT_MCP_PROTOCOL_VERSION, Field};
use crate::error::RuntimeError;
use crate::model::event::{
    AsyncApiConsumePolicy, AsyncApiConsumeStop, AsyncApiOutboundMessage, AsyncApiServer,
    AsyncApiSubscription, McpClient, McpHttpTransport, McpStdioTransport, McpTransport,
    McpTransportKind,
};
use crate::model::parse_auth::parse_auth_policy_ref;
use crate::model::parse_common::{parse_duration_spec, parse_endpoint, parse_external_resource};
use crate::model::parse_events::parse_subscription_iterator;
use crate::model::parse_helpers::{
    get_field, get_opt_bool, get_opt_map, get_opt_str, get_opt_string_map, get_opt_string_vec,
    get_opt_u16, get_opt_u64, get_req_str, get_req_value, parse_err, reject_unknown_keys,
    require_object,
};
use crate::model::task::{
    A2aCall, AsyncApiCall, CallTarget, CallTask, FunctionCall, GrpcCall, GrpcService, HttpCall,
    HttpOutputFormat, McpCall, OpenApiCall,
};
use serde_json::{Map, Value};

pub fn parse_call_task(map: &Map<String, Value>, path: &str) -> Result<CallTask, RuntimeError> {
    let call_name = get_req_str(map, "call", path)?;
    let target = match call_name.as_str() {
        "http" => CallTarget::Http(parse_http_call(map, path)?),
        "openapi" => CallTarget::OpenApi(parse_openapi_call(map, path)?),
        "asyncapi" => CallTarget::AsyncApi(parse_asyncapi_call(map, path)?),
        "grpc" => CallTarget::Grpc(parse_grpc_call(map, path)?),
        "a2a" => CallTarget::A2a(parse_a2a_call(map, path)?),
        "mcp" => CallTarget::Mcp(parse_mcp_call(map, path)?),
        other => {
            let with = get_opt_map(map, "with", path)?;
            CallTarget::Function(FunctionCall {
                name: other.to_owned(),
                with,
            })
        }
    };
    Ok(CallTask { target })
}

fn parse_http_output(
    map: &Map<String, Value>,
    path: &str,
) -> Result<HttpOutputFormat, RuntimeError> {
    let text = get_opt_str(map, "output", path)?.resolve_or_else(|| DEFAULT_HTTP_OUTPUT.to_owned());
    match text.as_str() {
        "raw" => Ok(HttpOutputFormat::Raw),
        "content" => Ok(HttpOutputFormat::Content),
        "response" => Ok(HttpOutputFormat::Response),
        other => Err(parse_err(
            path,
            format!("invalid http output format '{other}'"),
        )),
    }
}

fn parse_http_call(map: &Map<String, Value>, path: &str) -> Result<HttpCall, RuntimeError> {
    let sub = format!("{path}.with");
    let with = require_object(get_req_value(map, "with", path)?, &sub)?;
    reject_unknown_keys(
        with,
        &[
            "method", "endpoint", "headers", "body", "query", "output", "redirect",
        ],
        &sub,
    )?;
    let method = get_req_str(with, "method", &sub)?;
    let endpoint = parse_endpoint(
        get_req_value(with, "endpoint", &sub)?,
        &format!("{sub}.endpoint"),
    )?;
    let headers = match get_field(with, "headers") {
        Field::Present(v) => Some(v.clone()),
        Field::Absent => None,
    };
    let body = match get_field(with, "body") {
        Field::Present(v) => Some(v.clone()),
        Field::Absent => None,
    };
    let query = match get_field(with, "query") {
        Field::Present(v) => Some(v.clone()),
        Field::Absent => None,
    };
    let output = parse_http_output(with, &sub)?;
    let redirect = get_opt_bool(with, "redirect", &sub)?.resolve_or(false);
    Ok(HttpCall {
        method,
        endpoint,
        headers,
        body,
        query,
        output,
        redirect,
    })
}

fn parse_openapi_call(map: &Map<String, Value>, path: &str) -> Result<OpenApiCall, RuntimeError> {
    let sub = format!("{path}.with");
    let with = require_object(get_req_value(map, "with", path)?, &sub)?;
    reject_unknown_keys(
        with,
        &[
            "document",
            "operationId",
            "parameters",
            "authentication",
            "output",
            "redirect",
        ],
        &sub,
    )?;
    let document = parse_external_resource(
        get_req_value(with, "document", &sub)?,
        &format!("{sub}.document"),
    )?;
    let operation_id = get_req_str(with, "operationId", &sub)?;
    let parameters = get_opt_map(with, "parameters", &sub)?;
    let authentication = match get_field(with, "authentication") {
        Field::Present(v) => Some(parse_auth_policy_ref(v, &format!("{sub}.authentication"))?),
        Field::Absent => None,
    };
    let output = parse_http_output(with, &sub)?;
    let redirect = get_opt_bool(with, "redirect", &sub)?.resolve_or(false);
    Ok(OpenApiCall {
        document,
        operation_id,
        parameters,
        authentication,
        output,
        redirect,
    })
}

fn parse_asyncapi_call(map: &Map<String, Value>, path: &str) -> Result<AsyncApiCall, RuntimeError> {
    let sub = format!("{path}.with");
    let with = require_object(get_req_value(map, "with", path)?, &sub)?;
    reject_unknown_keys(
        with,
        &[
            "document",
            "channel",
            "operation",
            "server",
            "protocol",
            "message",
            "subscription",
            "authentication",
        ],
        &sub,
    )?;
    let document = parse_external_resource(
        get_req_value(with, "document", &sub)?,
        &format!("{sub}.document"),
    )?;
    let channel = get_opt_str(with, "channel", &sub)?.into_slot().inner;
    let operation = get_opt_str(with, "operation", &sub)?.into_slot().inner;
    let server = match get_field(with, "server") {
        Field::Present(v) => Some(parse_asyncapi_server(v, &format!("{sub}.server"))?),
        Field::Absent => None,
    };
    let protocol = get_opt_str(with, "protocol", &sub)?.into_slot().inner;
    let message = match get_field(with, "message") {
        Field::Present(v) => Some(parse_asyncapi_message(v, &format!("{sub}.message"))?),
        Field::Absent => None,
    };
    let subscription = match get_field(with, "subscription") {
        Field::Present(v) => Some(parse_asyncapi_subscription(
            v,
            &format!("{sub}.subscription"),
        )?),
        Field::Absent => None,
    };
    let authentication = match get_field(with, "authentication") {
        Field::Present(v) => Some(parse_auth_policy_ref(v, &format!("{sub}.authentication"))?),
        Field::Absent => None,
    };
    Ok(AsyncApiCall {
        document,
        channel,
        operation,
        server,
        protocol,
        message,
        subscription,
        authentication,
    })
}

fn parse_asyncapi_server(value: &Value, path: &str) -> Result<AsyncApiServer, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["name", "variables"], path)?;
    Ok(AsyncApiServer {
        name: get_req_str(map, "name", path)?,
        variables: get_opt_map(map, "variables", path)?,
    })
}

fn parse_asyncapi_message(
    value: &Value,
    path: &str,
) -> Result<AsyncApiOutboundMessage, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["payload", "headers"], path)?;
    let payload = match get_field(map, "payload") {
        Field::Present(v) => Some(v.clone()),
        Field::Absent => None,
    };
    let headers = match get_field(map, "headers") {
        Field::Present(v) => Some(require_object(v, &format!("{path}.headers"))?.clone()),
        Field::Absent => None,
    };
    Ok(AsyncApiOutboundMessage { payload, headers })
}

fn parse_asyncapi_subscription(
    value: &Value,
    path: &str,
) -> Result<AsyncApiSubscription, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["filter", "consume", "foreach"], path)?;
    let filter = get_opt_str(map, "filter", path)?.into_slot().inner;
    let consume = parse_asyncapi_consume(
        get_req_value(map, "consume", path)?,
        &format!("{path}.consume"),
    )?;
    let foreach = match get_field(map, "foreach") {
        Field::Present(v) => Some(parse_subscription_iterator(v, &format!("{path}.foreach"))?),
        Field::Absent => None,
    };
    Ok(AsyncApiSubscription {
        filter,
        consume,
        foreach,
    })
}

fn parse_asyncapi_consume(
    value: &Value,
    path: &str,
) -> Result<AsyncApiConsumePolicy, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["for", "amount", "while", "until"], path)?;
    let for_duration = match get_field(map, "for") {
        Field::Present(v) => Some(parse_duration_spec(v, &format!("{path}.for"))?),
        Field::Absent => None,
    };
    let has_amount = map.contains_key("amount");
    let has_while = map.contains_key("while");
    let has_until = map.contains_key("until");
    let count = usize::from(has_amount) + usize::from(has_while) + usize::from(has_until);
    if count != 1 {
        return Err(parse_err(
            path,
            "subscription.consume must specify exactly one of 'amount', 'while', or 'until'",
        ));
    }
    let stop = match get_opt_u64(map, "amount", path)? {
        Field::Present(n) => AsyncApiConsumeStop::Amount(n),
        Field::Absent => match get_opt_str(map, "while", path)? {
            Field::Present(expr) => AsyncApiConsumeStop::While(expr),
            Field::Absent => AsyncApiConsumeStop::Until(get_req_str(map, "until", path)?),
        },
    };
    Ok(AsyncApiConsumePolicy { for_duration, stop })
}

fn parse_grpc_call(map: &Map<String, Value>, path: &str) -> Result<GrpcCall, RuntimeError> {
    let sub = format!("{path}.with");
    let with = require_object(get_req_value(map, "with", path)?, &sub)?;
    reject_unknown_keys(with, &["proto", "service", "method", "arguments"], &sub)?;
    let proto =
        parse_external_resource(get_req_value(with, "proto", &sub)?, &format!("{sub}.proto"))?;
    let svc_path = format!("{sub}.service");
    let svc = require_object(get_req_value(with, "service", &sub)?, &svc_path)?;
    reject_unknown_keys(svc, &["name", "host", "port", "authentication"], &svc_path)?;
    let authentication = match get_field(svc, "authentication") {
        Field::Present(v) => Some(parse_auth_policy_ref(
            v,
            &format!("{svc_path}.authentication"),
        )?),
        Field::Absent => None,
    };
    let service = GrpcService {
        name: get_req_str(svc, "name", &svc_path)?,
        host: get_req_str(svc, "host", &svc_path)?,
        port: get_opt_u16(svc, "port", &svc_path)?.into_slot().inner,
        authentication,
    };
    Ok(GrpcCall {
        proto,
        service,
        method: get_req_str(with, "method", &sub)?,
        arguments: get_opt_map(with, "arguments", &sub)?,
    })
}

fn parse_a2a_call(map: &Map<String, Value>, path: &str) -> Result<A2aCall, RuntimeError> {
    let sub = format!("{path}.with");
    let with = require_object(get_req_value(map, "with", path)?, &sub)?;
    reject_unknown_keys(with, &["agentCard", "server", "method", "parameters"], &sub)?;
    let agent_card = match get_field(with, "agentCard") {
        Field::Present(v) => Some(parse_external_resource(v, &format!("{sub}.agentCard"))?),
        Field::Absent => None,
    };
    let server = match get_field(with, "server") {
        Field::Present(v) => Some(parse_endpoint(v, &format!("{sub}.server"))?),
        Field::Absent => None,
    };
    let parameters = match get_field(with, "parameters") {
        Field::Present(v) => Some(v.clone()),
        Field::Absent => None,
    };
    Ok(A2aCall {
        method: get_req_str(with, "method", &sub)?,
        agent_card,
        server,
        parameters,
    })
}

fn parse_mcp_call(map: &Map<String, Value>, path: &str) -> Result<McpCall, RuntimeError> {
    let sub = format!("{path}.with");
    let with = require_object(get_req_value(map, "with", path)?, &sub)?;
    reject_unknown_keys(
        with,
        &[
            "protocolVersion",
            "method",
            "parameters",
            "timeout",
            "transport",
            "client",
        ],
        &sub,
    )?;
    let protocol_version = get_opt_str(with, "protocolVersion", &sub)?
        .resolve_or_else(|| DEFAULT_MCP_PROTOCOL_VERSION.to_owned());
    let method = get_req_str(with, "method", &sub)?;
    let parameters = match get_field(with, "parameters") {
        Field::Present(v) => Some(v.clone()),
        Field::Absent => None,
    };
    let timeout = match get_field(with, "timeout") {
        Field::Present(v) => Some(parse_duration_spec(v, &format!("{sub}.timeout"))?),
        Field::Absent => None,
    };
    let transport = parse_mcp_transport(
        get_req_value(with, "transport", &sub)?,
        &format!("{sub}.transport"),
    )?;
    let client = match get_field(with, "client") {
        Field::Present(v) => {
            let c_path = format!("{sub}.client");
            let c = require_object(v, &c_path)?;
            reject_unknown_keys(c, &["name", "version"], &c_path)?;
            Some(McpClient {
                name: get_req_str(c, "name", &c_path)?,
                version: get_req_str(c, "version", &c_path)?,
            })
        }
        Field::Absent => None,
    };
    Ok(McpCall {
        protocol_version,
        method,
        parameters,
        timeout,
        transport,
        client,
    })
}

fn parse_mcp_transport(value: &Value, path: &str) -> Result<McpTransport, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["http", "stdio", "options"], path)?;
    let has_http = map.contains_key("http");
    let has_stdio = map.contains_key("stdio");
    if has_http == has_stdio {
        return Err(parse_err(
            path,
            "mcp transport must specify exactly one of 'http' or 'stdio'",
        ));
    }
    let kind = match get_field(map, "http") {
        Field::Present(v) => {
            let h_path = format!("{path}.http");
            let h = require_object(v, &h_path)?;
            reject_unknown_keys(h, &["endpoint", "headers"], &h_path)?;
            McpTransportKind::Http(McpHttpTransport {
                endpoint: parse_endpoint(
                    get_req_value(h, "endpoint", &h_path)?,
                    &format!("{h_path}.endpoint"),
                )?,
                headers: get_opt_string_map(h, "headers", &h_path)?,
            })
        }
        Field::Absent => {
            let s_path = format!("{path}.stdio");
            let s = require_object(get_req_value(map, "stdio", path)?, &s_path)?;
            reject_unknown_keys(s, &["command", "arguments", "environment"], &s_path)?;
            McpTransportKind::Stdio(McpStdioTransport {
                command: get_req_str(s, "command", &s_path)?,
                arguments: get_opt_string_vec(s, "arguments", &s_path)?,
                environment: get_opt_string_map(s, "environment", &s_path)?,
            })
        }
    };
    let options = get_opt_string_map(map, "options", path)?;
    Ok(McpTransport { kind, options })
}
