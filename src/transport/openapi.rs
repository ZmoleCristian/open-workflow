use crate::config::{Field, FieldSlot, inspect_slot, lookup_json_key};
use crate::error::WorkflowError;
use crate::model::HttpOutputFormat;
use crate::transport::http_types::{
    HttpRequestData, HttpTransport, ResolvedAuth, fetch_external_bytes, format_http_output,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use url::Url;

pub struct OpenApiInvocation<'a> {
    pub doc_uri: &'a str,
    pub doc_auth: Field<&'a ResolvedAuth>,
    pub operation_id: &'a str,
    pub parameters: &'a Map<String, Value>,
    pub call_auth: Field<&'a ResolvedAuth>,
    pub output: &'a HttpOutputFormat,
    pub redirect: bool,
}

pub async fn execute_openapi_call(
    invocation: OpenApiInvocation<'_>,
    http: &dyn HttpTransport,
) -> Result<Value, WorkflowError> {
    let raw_bytes = fetch_external_bytes(invocation.doc_uri, invocation.doc_auth, http).await?;
    let doc = parse_openapi_document(&raw_bytes)?;
    let located = find_operation(&doc, invocation.operation_id)?;
    let base_url = resolve_base_url(&doc, invocation.doc_uri)?;
    let req = build_openapi_request(
        &base_url,
        &located,
        invocation.parameters,
        invocation.call_auth,
        invocation.redirect,
    )?;
    let resp = http.send(req.clone()).await?;
    format_http_output(&req, &resp, invocation.output, invocation.redirect)
}

fn parse_openapi_document(bytes: &[u8]) -> Result<Value, WorkflowError> {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(val) => Ok(val),
        Err(json_err) => match serde_yaml_ng::from_slice::<Value>(bytes) {
            Ok(val) => Ok(val),
            Err(yaml_err) => Err(WorkflowError::communication(
                500,
                format!("failed parsing OpenAPI document (json: {json_err}; yaml: {yaml_err})"),
            )),
        },
    }
}

struct LocatedOperation {
    path_template: String,
    method: String,
    parameters: Vec<Value>,
    has_request_body: bool,
}

fn find_operation(doc: &Value, operation_id: &str) -> Result<LocatedOperation, WorkflowError> {
    let Value::Object(root) = doc else {
        return Err(WorkflowError::communication(
            500,
            "OpenAPI document root is not an object",
        ));
    };
    let Value::Object(paths) = (match lookup_json_key(root, "paths") {
        Field::Present(v) => v,
        Field::Absent => {
            return Err(WorkflowError::communication(
                500,
                "OpenAPI document missing 'paths'",
            ));
        }
    }) else {
        return Err(WorkflowError::communication(
            500,
            "OpenAPI 'paths' is not an object",
        ));
    };
    let http_methods = [
        "get", "post", "put", "delete", "patch", "head", "options", "trace",
    ];
    for (path_key, path_item) in paths {
        let Value::Object(path_map) = path_item else {
            continue;
        };
        let path_params = extract_param_list(root, path_map)?;
        for method in http_methods {
            let Field::Present(Value::Object(op)) = lookup_json_key(path_map, method) else {
                continue;
            };
            let Field::Present(Value::String(id)) = lookup_json_key(op, "operationId") else {
                continue;
            };
            if id == operation_id {
                let mut combined = path_params;
                combined.extend(extract_param_list(root, op)?);
                let has_request_body = op.contains_key("requestBody");
                return Ok(LocatedOperation {
                    path_template: path_key.clone(),
                    method: method.to_owned(),
                    parameters: combined,
                    has_request_body,
                });
            }
        }
    }
    Err(WorkflowError::configuration(format!(
        "OpenAPI operationId '{operation_id}' not found"
    )))
}

fn extract_param_list(
    root: &Map<String, Value>,
    map: &Map<String, Value>,
) -> Result<Vec<Value>, WorkflowError> {
    let Field::Present(Value::Array(items)) = lookup_json_key(map, "parameters") else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(resolve_local_ref(root, item)?);
    }
    Ok(out)
}

fn resolve_local_ref(root: &Map<String, Value>, value: &Value) -> Result<Value, WorkflowError> {
    let Value::Object(obj) = value else {
        return Ok(value.clone());
    };
    let Field::Present(Value::String(ref_str)) = lookup_json_key(obj, "$ref") else {
        return Ok(value.clone());
    };
    let Some(pointer) = ref_str.strip_prefix('#') else {
        return Err(WorkflowError::configuration(format!(
            "unsupported external OpenAPI parameter $ref '{ref_str}'"
        )));
    };
    let root_val = Value::Object(root.clone());
    match root_val.pointer(pointer) {
        Some(target) => Ok(target.clone()),
        None => Err(WorkflowError::configuration(format!(
            "broken OpenAPI parameter $ref '{ref_str}'"
        ))),
    }
}

fn resolve_base_url(doc: &Value, doc_uri: &str) -> Result<String, WorkflowError> {
    let Value::Object(root) = doc else {
        return Err(WorkflowError::communication(500, "invalid OpenAPI root"));
    };
    if let Field::Present(Value::Array(servers)) = lookup_json_key(root, "servers") {
        for first in servers.iter().take(1) {
            if let Value::Object(server_obj) = first
                && let Field::Present(Value::String(server_url)) =
                    lookup_json_key(server_obj, "url")
            {
                let expanded = substitute_server_variables(server_url, server_obj);
                return resolve_relative_url(&expanded, doc_uri);
            }
        }
    }
    if let Field::Present(Value::String(host)) = lookup_json_key(root, "host") {
        let mut scheme = "https";
        if let Field::Present(Value::Array(list)) = lookup_json_key(root, "schemes") {
            for first in list.iter().take(1) {
                if let Value::String(s) = first {
                    scheme = s.as_str();
                }
            }
        }
        let base_path = match lookup_json_key(root, "basePath") {
            Field::Present(Value::String(bp)) => bp.as_str(),
            Field::Present(_) | Field::Absent => "",
        };
        return Ok(format!(
            "{scheme}://{}{}",
            host.trim_end_matches('/'),
            base_path.trim_end_matches('/')
        ));
    }
    let parsed = Url::parse(doc_uri).map_err(|err| {
        WorkflowError::configuration(format!(
            "cannot infer OpenAPI base URL from '{doc_uri}': {err}"
        ))
    })?;
    Ok(parsed.origin().ascii_serialization())
}

fn substitute_server_variables(url_tpl: &str, server_obj: &Map<String, Value>) -> String {
    let mut expanded = url_tpl.to_owned();
    let Field::Present(Value::Object(vars)) = lookup_json_key(server_obj, "variables") else {
        return expanded;
    };
    for (name, spec) in vars {
        let Value::Object(spec_map) = spec else {
            continue;
        };
        if let Field::Present(Value::String(default_val)) = lookup_json_key(spec_map, "default") {
            expanded = expanded.replace(&format!("{{{name}}}"), default_val);
        }
    }
    expanded
}

fn resolve_relative_url(server_url: &str, doc_uri: &str) -> Result<String, WorkflowError> {
    if server_url.starts_with("http://") || server_url.starts_with("https://") {
        return Ok(server_url.trim_end_matches('/').to_owned());
    }
    let base = Url::parse(doc_uri).map_err(|err| {
        WorkflowError::configuration(format!("invalid OpenAPI document URI '{doc_uri}': {err}"))
    })?;
    let joined = base.join(server_url).map_err(|err| {
        WorkflowError::configuration(format!("invalid relative server URL '{server_url}': {err}"))
    })?;
    Ok(joined.as_str().trim_end_matches('/').to_owned())
}

fn build_openapi_request(
    base_url: &str,
    op: &LocatedOperation,
    params: &Map<String, Value>,
    auth: Field<&ResolvedAuth>,
    redirect: bool,
) -> Result<HttpRequestData, WorkflowError> {
    let mut path = op.path_template.clone();
    let mut query_pairs: Vec<(String, String)> = Vec::new();
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    let mut body_slot: FieldSlot<Value> = FieldSlot { inner: None };

    bind_openapi_parameters(
        op,
        params,
        &mut path,
        &mut query_pairs,
        &mut headers,
        &mut body_slot,
    );
    match auth {
        Field::Present(resolved) => {
            headers.insert("Authorization".to_owned(), resolved.header_value());
        }
        Field::Absent => {}
    }

    let uri = assemble_openapi_uri(base_url, &path, &query_pairs);
    let body = encode_openapi_body(&body_slot, &mut headers)?;

    Ok(HttpRequestData {
        method: op.method.clone(),
        uri,
        headers,
        body,
        redirect,
    })
}

fn bind_openapi_parameters(
    op: &LocatedOperation,
    params: &Map<String, Value>,
    path: &mut String,
    query_pairs: &mut Vec<(String, String)>,
    headers: &mut BTreeMap<String, String>,
    body_slot: &mut FieldSlot<Value>,
) {
    for param_def in &op.parameters {
        let Value::Object(p) = param_def else {
            continue;
        };
        let Field::Present(Value::String(name)) = lookup_json_key(p, "name") else {
            continue;
        };
        let Field::Present(Value::String(location)) = lookup_json_key(p, "in") else {
            continue;
        };
        let Field::Present(val) = lookup_json_key(params, name) else {
            continue;
        };
        match location.as_str() {
            "path" => {
                let text = json_scalar_to_string(val);
                *path = path.replace(&format!("{{{name}}}"), &text);
            }
            "query" => query_pairs.push((name.clone(), json_scalar_to_string(val))),
            "header" => {
                headers.insert(name.clone(), json_scalar_to_string(val));
            }
            "body" => body_slot.inner = Some(val.clone()),
            _ => {}
        }
    }
    if op.has_request_body
        && let Field::Present(val) = lookup_json_key(params, "body")
    {
        body_slot.inner = Some(val.clone());
    }
}

fn assemble_openapi_uri(base_url: &str, path: &str, query_pairs: &[(String, String)]) -> String {
    let mut uri = format!(
        "{}/{}",
        base_url.trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    if !query_pairs.is_empty() {
        let mut ser = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in query_pairs {
            ser.append_pair(k, v);
        }
        uri.push('?');
        uri.push_str(&ser.finish());
    }
    uri
}

fn encode_openapi_body(
    body_slot: &FieldSlot<Value>,
    headers: &mut BTreeMap<String, String>,
) -> Result<Option<Vec<u8>>, WorkflowError> {
    match inspect_slot(body_slot) {
        Field::Present(val) => {
            headers.insert("Content-Type".to_owned(), "application/json".to_owned());
            let bytes = serde_json::to_vec(val).map_err(|err| {
                WorkflowError::runtime(format!("OpenAPI request body encode error: {err}"))
            })?;
            Ok(Some(bytes))
        }
        Field::Absent => Ok(None),
    }
}

fn json_scalar_to_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => value.to_string(),
    }
}
