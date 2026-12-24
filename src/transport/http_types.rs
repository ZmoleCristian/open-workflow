use crate::config::{Field, FieldSlot, inspect_slot, lookup_btree, lookup_json_key};
use crate::error::WorkflowError;
use crate::model::HttpOutputFormat;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
#[cfg(feature = "http")]
use std::time::Duration;

pub type TransportFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedAuth {
    pub scheme: String,
    pub parameter: String,
}

impl ResolvedAuth {
    pub fn header_value(&self) -> String {
        format!("{} {}", self.scheme, self.parameter)
    }

    pub fn to_descriptor_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("scheme".to_owned(), Value::String(self.scheme.clone()));
        map.insert(
            "parameter".to_owned(),
            Value::String(self.parameter.clone()),
        );
        Value::Object(map)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HttpRequestData {
    pub method: String,
    pub uri: String,
    pub headers: BTreeMap<String, String>,
    pub body: Option<Vec<u8>>,
    pub redirect: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HttpResponseData {
    pub status_code: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

pub trait HttpTransport: Send + Sync {
    fn send(
        &self,
        request: HttpRequestData,
    ) -> TransportFuture<'_, Result<HttpResponseData, WorkflowError>>;
}

#[derive(Debug, Clone, Default)]
pub struct DisabledHttpTransport;

impl HttpTransport for DisabledHttpTransport {
    fn send(
        &self,
        _request: HttpRequestData,
    ) -> TransportFuture<'_, Result<HttpResponseData, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::configuration(
                "capability 'http' is disabled in this build (enable the 'http' Cargo feature)",
            ))
        })
    }
}

#[cfg(feature = "http")]
#[derive(Debug, Clone)]
pub struct ReqwestHttpTransport {
    timeout: Duration,
}

#[cfg(feature = "http")]
impl ReqwestHttpTransport {
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

#[cfg(feature = "http")]
impl HttpTransport for ReqwestHttpTransport {
    fn send(
        &self,
        request: HttpRequestData,
    ) -> TransportFuture<'_, Result<HttpResponseData, WorkflowError>> {
        Box::pin(async move {
            let redirect_policy = if request.redirect {
                reqwest::redirect::Policy::limited(10)
            } else {
                reqwest::redirect::Policy::none()
            };
            let client = reqwest::Client::builder()
                .timeout(self.timeout)
                .redirect(redirect_policy)
                .build()
                .map_err(|err| {
                    WorkflowError::communication(500, format!("http client build error: {err}"))
                })?;
            let method = reqwest::Method::from_bytes(request.method.to_uppercase().as_bytes())
                .map_err(|err| {
                    WorkflowError::configuration(format!(
                        "invalid HTTP method '{}': {err}",
                        request.method
                    ))
                })?;
            let mut builder = client.request(method, &request.uri);
            for (k, v) in &request.headers {
                builder = builder.header(k.as_str(), v.as_str());
            }
            for bytes in request.body.iter() {
                builder = builder.body(bytes.clone());
            }
            let resp = builder.send().await.map_err(|err| {
                WorkflowError::communication(500, format!("HTTP request failed: {err}"))
            })?;
            let status_code = resp.status().as_u16();
            let mut headers = BTreeMap::new();
            for (k, v) in resp.headers() {
                match v.to_str() {
                    Ok(text) => {
                        headers.insert(k.as_str().to_owned(), text.to_owned());
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, header = k.as_str(), "skipping non-ascii response header");
                    }
                }
            }
            let body = resp
                .bytes()
                .await
                .map_err(|err| {
                    WorkflowError::communication(500, format!("HTTP body read failed: {err}"))
                })?
                .to_vec();
            Ok(HttpResponseData {
                status_code,
                headers,
                body,
            })
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FixtureEntry {
    pub method: String,
    pub uri: String,
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub body: Value,
    #[serde(default)]
    pub require_basic_from_input: bool,
}

#[derive(Debug, Clone)]
pub struct FixtureHttpTransport {
    entries: Vec<FixtureEntry>,
    input: Value,
}

impl FixtureHttpTransport {
    pub fn new(entries: Vec<FixtureEntry>, input: Value) -> Self {
        Self { entries, input }
    }
}

impl HttpTransport for FixtureHttpTransport {
    fn send(
        &self,
        request: HttpRequestData,
    ) -> TransportFuture<'_, Result<HttpResponseData, WorkflowError>> {
        Box::pin(async move {
            let req_method = request.method.to_uppercase();
            for entry in &self.entries {
                if entry.method.to_uppercase() == req_method && entry.uri == request.uri {
                    if entry.require_basic_from_input {
                        verify_basic_header_against_input(&request.headers, &self.input)?;
                    }
                    let body = serde_json::to_vec(&entry.body).map_err(|err| {
                        WorkflowError::runtime(format!("fixture body encode error: {err}"))
                    })?;
                    return Ok(HttpResponseData {
                        status_code: entry.status,
                        headers: entry.headers.clone(),
                        body,
                    });
                }
            }
            Err(WorkflowError::communication(
                500,
                format!("no fixture matched HTTP {} {}", request.method, request.uri),
            ))
        })
    }
}

fn verify_basic_header_against_input(
    headers: &BTreeMap<String, String>,
    input: &Value,
) -> Result<(), WorkflowError> {
    let Value::Object(input_map) = input else {
        return Err(WorkflowError::authentication(
            "fixture requires object input for basic auth verification",
        ));
    };
    let expected_user = match lookup_json_key(input_map, "username") {
        Field::Present(Value::String(u)) => u.as_str(),
        Field::Present(_) | Field::Absent => {
            return Err(WorkflowError::authentication(
                "fixture requires username in input for basic auth verification",
            ));
        }
    };
    let expected_pass = match lookup_json_key(input_map, "password") {
        Field::Present(Value::String(p)) => p.as_str(),
        Field::Present(_) | Field::Absent => {
            return Err(WorkflowError::authentication(
                "fixture requires password in input for basic auth verification",
            ));
        }
    };
    let expected_header = format!(
        "Basic {}",
        STANDARD.encode(format!("{expected_user}:{expected_pass}"))
    );
    let mut found_header = None;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("authorization") {
            found_header = Some(v.clone());
        }
    }
    let slot = FieldSlot {
        inner: found_header,
    };
    match inspect_slot(&slot) {
        Field::Present(actual) if actual == &expected_header => Ok(()),
        Field::Present(_) => Err(WorkflowError::authentication(
            "basic authorization header did not match input credentials",
        )),
        Field::Absent => Err(WorkflowError::authentication(
            "missing Authorization header for basic-authenticated fixture",
        )),
    }
}

pub fn format_http_output(
    request: &HttpRequestData,
    response: &HttpResponseData,
    output_format: &HttpOutputFormat,
    redirect: bool,
) -> Result<Value, WorkflowError> {
    let max_ok = if redirect { 399 } else { 299 };
    if response.status_code < 200 || response.status_code > max_ok {
        let body_detail = match String::from_utf8(response.body.clone()) {
            Ok(text) => text,
            Err(err) => {
                tracing::warn!(error = %err, "non-utf8 HTTP error body");
                STANDARD.encode(&response.body)
            }
        };
        return Err(WorkflowError::communication(
            response.status_code,
            format!(
                "HTTP {} {} returned status {}: {}",
                request.method, request.uri, response.status_code, body_detail
            ),
        ));
    }
    match output_format {
        HttpOutputFormat::Raw => Ok(Value::String(STANDARD.encode(&response.body))),
        HttpOutputFormat::Content => decode_response_content(response),
        HttpOutputFormat::Response => {
            let content = decode_response_content(response)?;
            let mut req_headers = Map::new();
            for (k, v) in &request.headers {
                req_headers.insert(k.clone(), Value::String(v.clone()));
            }
            let mut req_map = Map::new();
            req_map.insert("method".to_owned(), Value::String(request.method.clone()));
            req_map.insert("uri".to_owned(), Value::String(request.uri.clone()));
            req_map.insert("headers".to_owned(), Value::Object(req_headers));

            let mut resp_headers = Map::new();
            for (k, v) in &response.headers {
                resp_headers.insert(k.clone(), Value::String(v.clone()));
            }
            let mut out = Map::new();
            out.insert("request".to_owned(), Value::Object(req_map));
            out.insert("statusCode".to_owned(), Value::from(response.status_code));
            out.insert("headers".to_owned(), Value::Object(resp_headers));
            out.insert("content".to_owned(), content);
            Ok(Value::Object(out))
        }
    }
}

pub fn decode_response_content(response: &HttpResponseData) -> Result<Value, WorkflowError> {
    if response.body.is_empty() {
        return Ok(Value::Null);
    }
    let content_type = find_header_case_insensitive(&response.headers, "content-type");
    let is_json = match content_type {
        Field::Present(ct) => ct.to_ascii_lowercase().contains("json"),
        Field::Absent => true,
    };
    let is_text = match content_type {
        Field::Present(ct) => {
            let lower = ct.to_ascii_lowercase();
            lower.starts_with("text/") || lower.contains("xml") || lower.contains("yaml")
        }
        Field::Absent => false,
    };
    if is_json {
        match serde_json::from_slice::<Value>(&response.body) {
            Ok(parsed) => return Ok(parsed),
            Err(err) => {
                tracing::warn!(error = %err, "response body was not valid JSON, attempting text decode");
            }
        }
    }
    if is_text {
        match String::from_utf8(response.body.clone()) {
            Ok(text) => return Ok(Value::String(text)),
            Err(err) => {
                tracing::warn!(error = %err, "text response was not valid UTF-8");
            }
        }
    }
    match String::from_utf8(response.body.clone()) {
        Ok(text) => Ok(Value::String(text)),
        Err(err) => {
            tracing::warn!(error = %err, "binary response encoded as base64");
            Ok(Value::String(STANDARD.encode(&response.body)))
        }
    }
}

pub fn find_header_case_insensitive<'a>(
    headers: &'a BTreeMap<String, String>,
    name: &str,
) -> Field<&'a String> {
    match lookup_btree(headers, &name.to_owned()) {
        Field::Present(val) => return Field::Present(val),
        Field::Absent => {}
    }
    for (k, v) in headers {
        if k.eq_ignore_ascii_case(name) {
            return Field::Present(v);
        }
    }
    Field::Absent
}

pub async fn fetch_external_bytes(
    uri: &str,
    auth: Field<&ResolvedAuth>,
    http: &dyn HttpTransport,
) -> Result<Vec<u8>, WorkflowError> {
    let file_slot = FieldSlot {
        inner: uri.strip_prefix("file://").map(str::to_owned),
    };
    match inspect_slot(&file_slot) {
        Field::Present(file_path) => {
            let owned_path = file_path.clone();
            let bytes = read_local_file_bytes(owned_path).await?;
            return Ok(bytes);
        }
        Field::Absent => {}
    }
    let mut headers = BTreeMap::new();
    match auth {
        Field::Present(resolved) => {
            headers.insert("Authorization".to_owned(), resolved.header_value());
        }
        Field::Absent => {}
    }
    let req = HttpRequestData {
        method: "GET".to_owned(),
        uri: uri.to_owned(),
        headers,
        body: None,
        redirect: true,
    };
    let resp = http.send(req).await?;
    if resp.status_code < 200 || resp.status_code >= 400 {
        return Err(WorkflowError::communication(
            resp.status_code,
            format!(
                "failed to fetch external resource '{uri}': status {}",
                resp.status_code
            ),
        ));
    }
    Ok(resp.body)
}

#[cfg(feature = "http")]
async fn read_local_file_bytes(file_path: String) -> Result<Vec<u8>, WorkflowError> {
    tokio::fs::read(&file_path).await.map_err(|err| {
        WorkflowError::communication(
            500,
            format!("failed reading local resource '{file_path}': {err}"),
        )
    })
}

#[cfg(not(feature = "http"))]
async fn read_local_file_bytes(file_path: String) -> Result<Vec<u8>, WorkflowError> {
    std::fs::read(&file_path).map_err(|err| {
        WorkflowError::communication(
            500,
            format!("failed reading local resource '{file_path}': {err}"),
        )
    })
}
