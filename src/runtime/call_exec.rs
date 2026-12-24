use crate::config::{Field, lookup_btree};
#[cfg(any(feature = "http", feature = "openapi"))]
use crate::config::{FieldSlot, inspect_slot};
use crate::error::WorkflowError;
#[cfg(feature = "http")]
use crate::expression::value_to_display_string;
use crate::expression::{EvalScope, evaluate_value_template};
use crate::model::{
    CallTarget, CallTask, FlowDirective, FunctionCall, HttpCall, OpenApiCall, Task, parse_task_yaml,
};
use crate::runtime::call_protocols::{execute_a2a, execute_asyncapi, execute_grpc, execute_mcp};
#[cfg(feature = "openapi")]
use crate::runtime::context::resolve_auth_ref;
use crate::runtime::context::{ExecState, resolve_endpoint_and_auth};
use crate::runtime::engine::execute_inline_task_boxed;
use crate::runtime::state::WorkflowEngine;
#[cfg(feature = "http")]
use crate::transport::{HttpRequestData, format_http_output};
#[cfg(feature = "openapi")]
use crate::transport::{OpenApiInvocation, execute_openapi_call};
use crate::transport::{
    ResolvedAuth, fetch_external_bytes, rewrite_catalog_function_uri, rewrite_git_raw_url,
};
use serde_json::{Map, Value};
#[cfg(feature = "http")]
use std::collections::BTreeMap;

pub struct CallOutcome {
    pub output: Value,
    pub resolved_auth: Option<ResolvedAuth>,
    pub override_directive: Field<FlowDirective>,
}

pub async fn execute_call_task(
    call: &CallTask,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    match &call.target {
        CallTarget::Http(http) => execute_http(http, input, scope, state, engine).await,
        CallTarget::OpenApi(api) => execute_openapi(api, input, scope, state, engine).await,
        CallTarget::AsyncApi(asyncapi) => {
            execute_asyncapi(asyncapi, pointer, input, scope, state, engine).await
        }
        CallTarget::Grpc(grpc) => execute_grpc(grpc, input, scope, state, engine).await,
        CallTarget::A2a(a2a) => execute_a2a(a2a, input, scope, state, engine).await,
        CallTarget::Mcp(mcp) => execute_mcp(mcp, input, scope, state, engine).await,
        CallTarget::Function(func) => {
            execute_function(func, pointer, input, scope, state, engine).await
        }
    }
}

#[cfg(feature = "http")]
async fn execute_http(
    http: &HttpCall,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    let (base_uri, auth) =
        resolve_endpoint_and_auth(&http.endpoint, state, engine, input, scope, &http.method)
            .await?;
    let mut call_scope = scope.clone();
    let resolved_auth = match auth {
        Field::Present(a) => {
            call_scope.insert_var("authorization", a.to_descriptor_value());
            Some(a)
        }
        Field::Absent => None,
    };
    let uri = append_query_params(&base_uri, &http.query, input, &call_scope)?;
    let mut headers = evaluate_headers(&http.headers, input, &call_scope)?;
    for a in resolved_auth.iter() {
        headers.insert("Authorization".to_owned(), a.header_value());
    }
    let body = evaluate_http_body(&http.body, &mut headers, input, &call_scope)?;
    let req = HttpRequestData {
        method: http.method.clone(),
        uri,
        headers,
        body,
        redirect: http.redirect,
    };
    let resp = engine.http.send(req.clone()).await?;
    let output = format_http_output(&req, &resp, &http.output, http.redirect)?;
    Ok(CallOutcome {
        output,
        resolved_auth,
        override_directive: Field::Absent,
    })
}

#[cfg(feature = "http")]
fn append_query_params(
    base_uri: &str,
    query: &Option<Value>,
    input: &Value,
    scope: &EvalScope,
) -> Result<String, WorkflowError> {
    let slot = FieldSlot {
        inner: query.clone(),
    };
    let Field::Present(q_val) = inspect_slot(&slot) else {
        return Ok(base_uri.to_owned());
    };
    let evaluated = evaluate_value_template(q_val, input, scope)?;
    let Value::Object(map) = evaluated else {
        return Err(WorkflowError::validation(
            "HTTP query must evaluate to an object",
        ));
    };
    if map.is_empty() {
        return Ok(base_uri.to_owned());
    }
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in map {
        ser.append_pair(&k, &value_to_display_string(&v));
    }
    let sep = if base_uri.contains('?') { '&' } else { '?' };
    Ok(format!("{base_uri}{sep}{}", ser.finish()))
}

#[cfg(feature = "http")]
fn evaluate_headers(
    headers: &Option<Value>,
    input: &Value,
    scope: &EvalScope,
) -> Result<BTreeMap<String, String>, WorkflowError> {
    let mut out = BTreeMap::new();
    let slot = FieldSlot {
        inner: headers.clone(),
    };
    let Field::Present(h_val) = inspect_slot(&slot) else {
        return Ok(out);
    };
    let evaluated = evaluate_value_template(h_val, input, scope)?;
    let Value::Object(map) = evaluated else {
        return Err(WorkflowError::validation(
            "HTTP headers must evaluate to an object",
        ));
    };
    for (k, v) in map {
        out.insert(k, value_to_display_string(&v));
    }
    Ok(out)
}

#[cfg(feature = "http")]
fn evaluate_http_body(
    body: &Option<Value>,
    headers: &mut BTreeMap<String, String>,
    input: &Value,
    scope: &EvalScope,
) -> Result<Option<Vec<u8>>, WorkflowError> {
    let slot = FieldSlot {
        inner: body.clone(),
    };
    let Field::Present(b_val) = inspect_slot(&slot) else {
        return Ok(None);
    };
    let evaluated = evaluate_value_template(b_val, input, scope)?;
    let has_ct = headers
        .keys()
        .any(|k| k.eq_ignore_ascii_case("content-type"));
    let bytes = match evaluated {
        Value::String(text) => {
            if !has_ct {
                headers.insert("Content-Type".to_owned(), "text/plain".to_owned());
            }
            text.into_bytes()
        }
        other => {
            if !has_ct {
                headers.insert("Content-Type".to_owned(), "application/json".to_owned());
            }
            serde_json::to_vec(&other)
                .map_err(|err| WorkflowError::runtime(format!("HTTP body encode error: {err}")))?
        }
    };
    Ok(Some(bytes))
}

#[cfg(not(feature = "http"))]
async fn execute_http(
    _http: &HttpCall,
    _input: &Value,
    _scope: &EvalScope,
    _state: &ExecState,
    _engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'http' is disabled in this build (enable the 'http' Cargo feature)",
    ))
}

#[cfg(feature = "openapi")]
async fn execute_openapi(
    api: &OpenApiCall,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    let (doc_uri, doc_auth) =
        resolve_endpoint_and_auth(&api.document.endpoint, state, engine, input, scope, "GET")
            .await?;
    let auth_slot = FieldSlot {
        inner: api.authentication.clone(),
    };
    let call_auth = match inspect_slot(&auth_slot) {
        Field::Present(auth_ref) => Field::Present(
            resolve_auth_ref(auth_ref, state, engine, input, scope, "GET", &doc_uri).await?,
        ),
        Field::Absent => Field::Absent,
    };
    let mut evaluated_params = Map::new();
    for (k, v) in &api.parameters {
        evaluated_params.insert(k.clone(), evaluate_value_template(v, input, scope)?);
    }
    let doc_auth_ref = match &doc_auth {
        Field::Present(a) => Field::Present(a),
        Field::Absent => Field::Absent,
    };
    let call_auth_ref = match &call_auth {
        Field::Present(a) => Field::Present(a),
        Field::Absent => Field::Absent,
    };
    let output = execute_openapi_call(
        OpenApiInvocation {
            doc_uri: &doc_uri,
            doc_auth: doc_auth_ref,
            operation_id: &api.operation_id,
            parameters: &evaluated_params,
            call_auth: call_auth_ref,
            output: &api.output,
            redirect: api.redirect,
        },
        engine.http.as_ref(),
    )
    .await?;
    Ok(CallOutcome {
        output,
        resolved_auth: call_auth.into_slot().inner,
        override_directive: Field::Absent,
    })
}

#[cfg(not(feature = "openapi"))]
async fn execute_openapi(
    _api: &OpenApiCall,
    _input: &Value,
    _scope: &EvalScope,
    _state: &ExecState,
    _engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    Err(WorkflowError::configuration(
        "capability 'openapi' is disabled in this build (enable the 'openapi' Cargo feature)",
    ))
}

async fn execute_function(
    func: &FunctionCall,
    pointer: &str,
    input: &Value,
    scope: &EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<CallOutcome, WorkflowError> {
    let mut args = Map::new();
    for (k, v) in &func.with {
        args.insert(k.clone(), evaluate_value_template(v, input, scope)?);
    }
    let call_input = if args.is_empty() {
        input.clone()
    } else {
        Value::Object(args.clone())
    };
    if let Field::Present(handler) = lookup_btree(&engine.native_handlers, &func.name) {
        let out = handler
            .invoke(&func.name, Value::Object(args), input.clone())
            .await?;
        return Ok(CallOutcome {
            output: out,
            resolved_auth: None,
            override_directive: Field::Absent,
        });
    }
    if let Field::Present(task_def) = lookup_btree(&state.workflow.r#use.functions, &func.name) {
        let cloned = task_def.clone();
        let out =
            execute_inline_task_boxed(&func.name, &cloned, pointer, call_input, state, engine)
                .await?;
        return Ok(CallOutcome {
            output: out,
            resolved_auth: None,
            override_directive: Field::Absent,
        });
    }
    if func.name.contains('@') {
        let task_def =
            resolve_catalog_or_remote_function(&func.name, input, scope, state, engine).await?;
        let out =
            execute_inline_task_boxed(&func.name, &task_def, pointer, call_input, state, engine)
                .await?;
        return Ok(CallOutcome {
            output: out,
            resolved_auth: None,
            override_directive: Field::Absent,
        });
    }
    Err(WorkflowError::configuration(format!(
        "unknown function '{}'",
        func.name
    )))
}

async fn resolve_catalog_or_remote_function(
    spec: &str,
    input: &Value,
    scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<Task, WorkflowError> {
    if spec.starts_with("http://") || spec.starts_with("https://") {
        let (base_url, version) = split_at_last_at(spec)?;
        let raw_base = rewrite_git_raw_url(base_url);
        let uri = format!("{}/{version}/function.yaml", raw_base.trim_end_matches('/'));
        let bytes = fetch_external_bytes(&uri, Field::Absent, engine.http.as_ref()).await?;
        let yaml = String::from_utf8(bytes).map_err(|err| {
            WorkflowError::communication(500, format!("function YAML UTF-8: {err}"))
        })?;
        return parse_task_yaml(&yaml).map_err(|err| WorkflowError::configuration(err.to_string()));
    }
    let (fn_and_ver, catalog_name) = split_at_last_at(spec)?;
    let (fn_name, fn_version) = split_colon(fn_and_ver)?;
    if let Field::Present(catalog) =
        lookup_btree(&state.workflow.r#use.catalogs, &catalog_name.to_owned())
    {
        let (base_uri, auth) =
            resolve_endpoint_and_auth(&catalog.endpoint, state, engine, input, scope, "GET")
                .await?;
        let uri = rewrite_catalog_function_uri(&base_uri, fn_name, fn_version);
        let auth_ref = match &auth {
            Field::Present(a) => Field::Present(a),
            Field::Absent => Field::Absent,
        };
        let bytes = fetch_external_bytes(&uri, auth_ref, engine.http.as_ref()).await?;
        let yaml = String::from_utf8(bytes).map_err(|err| {
            WorkflowError::communication(500, format!("catalog function UTF-8: {err}"))
        })?;
        return parse_task_yaml(&yaml).map_err(|err| WorkflowError::configuration(err.to_string()));
    }
    if catalog_name == "default"
        && let Field::Present(task) = engine.default_catalog.lookup(fn_name, fn_version)
    {
        return Ok(task);
    }
    Err(WorkflowError::configuration(format!(
        "catalog function '{spec}' could not be resolved"
    )))
}

fn split_at_last_at(spec: &str) -> Result<(&str, &str), WorkflowError> {
    let Some(idx) = spec.rfind('@') else {
        return Err(WorkflowError::configuration(format!(
            "invalid catalog function reference '{spec}'"
        )));
    };
    let next = idx
        .checked_add(1)
        .ok_or_else(|| WorkflowError::configuration("index overflow"))?;
    Ok((&spec[..idx], &spec[next..]))
}

fn split_colon(spec: &str) -> Result<(&str, &str), WorkflowError> {
    let Some(idx) = spec.rfind(':') else {
        return Err(WorkflowError::configuration(format!(
            "expected 'name:version', got '{spec}'"
        )));
    };
    let next = idx
        .checked_add(1)
        .ok_or_else(|| WorkflowError::configuration("index overflow"))?;
    Ok((&spec[..idx], &spec[next..]))
}
