#[cfg(feature = "http")]
use crate::config::{Field, FieldSlot, inspect_slot, lookup_json_key};
#[cfg(not(feature = "http"))]
use crate::config::{Field, lookup_json_key};
use crate::error::WorkflowError;
use crate::model::{
    AuthenticationPolicy, BasicAuth, BearerAuth, DigestAuth, OAuth2Auth, OAuth2Config,
};
#[cfg(feature = "http")]
use crate::transport::http_types::{HttpRequestData, HttpTransport, ResolvedAuth};
#[cfg(not(feature = "http"))]
use crate::transport::http_types::{HttpTransport, ResolvedAuth};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value};
#[cfg(feature = "http")]
use std::collections::BTreeMap;

pub struct AuthSecretStore<'a> {
    pub declared: &'a [String],
    pub values: &'a Map<String, Value>,
}

impl<'a> AuthSecretStore<'a> {
    pub fn get_secret(&self, name: &str) -> Result<&'a Value, WorkflowError> {
        let is_declared = self.declared.iter().any(|entry| entry == name);
        if !is_declared {
            return Err(WorkflowError::authorization(format!(
                "secret '{name}' is not declared in use.secrets"
            )));
        }
        match lookup_json_key(self.values, name) {
            Field::Present(val) => Ok(val),
            Field::Absent => Err(WorkflowError::authorization(format!(
                "secret '{name}' does not exist"
            ))),
        }
    }
}

pub async fn resolve_authentication(
    policy: &AuthenticationPolicy,
    secrets: &AuthSecretStore<'_>,
    http: &dyn HttpTransport,
    target_method: &str,
    target_uri: &str,
) -> Result<ResolvedAuth, WorkflowError> {
    match policy {
        AuthenticationPolicy::Basic(basic) => resolve_basic(basic, secrets),
        AuthenticationPolicy::Bearer(bearer) => resolve_bearer(bearer, secrets),
        AuthenticationPolicy::Digest(digest) => {
            resolve_digest(digest, secrets, target_method, target_uri)
        }
        AuthenticationPolicy::OAuth2(oauth2) => resolve_oauth2(oauth2, secrets, http, false).await,
        AuthenticationPolicy::Oidc(oidc) => resolve_oauth2(oidc, secrets, http, true).await,
    }
}

fn resolve_basic(
    basic: &BasicAuth,
    secrets: &AuthSecretStore<'_>,
) -> Result<ResolvedAuth, WorkflowError> {
    let (username, password) = match basic {
        BasicAuth::Inline { username, password } => (username.clone(), password.clone()),
        BasicAuth::Secret { secret_name } => extract_user_pass(secrets.get_secret(secret_name)?)?,
    };
    let encoded = STANDARD.encode(format!("{username}:{password}"));
    Ok(ResolvedAuth {
        scheme: "Basic".to_owned(),
        parameter: encoded,
    })
}

fn resolve_bearer(
    bearer: &BearerAuth,
    secrets: &AuthSecretStore<'_>,
) -> Result<ResolvedAuth, WorkflowError> {
    let token = match bearer {
        BearerAuth::Inline { token } => token.clone(),
        BearerAuth::Secret { secret_name } => extract_token(secrets.get_secret(secret_name)?)?,
    };
    Ok(ResolvedAuth {
        scheme: "Bearer".to_owned(),
        parameter: token,
    })
}

#[cfg(feature = "http")]
fn resolve_digest(
    digest: &DigestAuth,
    secrets: &AuthSecretStore<'_>,
    method: &str,
    uri: &str,
) -> Result<ResolvedAuth, WorkflowError> {
    let (username, password) = match digest {
        DigestAuth::Inline { username, password } => (username.clone(), password.clone()),
        DigestAuth::Secret { secret_name } => extract_user_pass(secrets.get_secret(secret_name)?)?,
    };
    let realm = "open-workflow";
    let nonce = "initial";
    let ha1 = format!(
        "{:x}",
        md5::compute(format!("{username}:{realm}:{password}"))
    );
    let ha2 = format!(
        "{:x}",
        md5::compute(format!("{}:{uri}", method.to_uppercase()))
    );
    let response = format!("{:x}", md5::compute(format!("{ha1}:{nonce}:{ha2}")));
    let parameter = format!(
        "username=\"{username}\", realm=\"{realm}\", nonce=\"{nonce}\", uri=\"{uri}\", response=\"{response}\""
    );
    Ok(ResolvedAuth {
        scheme: "Digest".to_owned(),
        parameter,
    })
}

#[cfg(not(feature = "http"))]
fn resolve_digest(
    _digest: &DigestAuth,
    _secrets: &AuthSecretStore<'_>,
    _method: &str,
    _uri: &str,
) -> Result<ResolvedAuth, WorkflowError> {
    Err(WorkflowError::configuration(
        "Digest authentication requires the 'http' Cargo feature",
    ))
}

async fn resolve_oauth2(
    auth: &OAuth2Auth,
    secrets: &AuthSecretStore<'_>,
    http: &dyn HttpTransport,
    is_oidc: bool,
) -> Result<ResolvedAuth, WorkflowError> {
    match auth {
        OAuth2Auth::Secret { secret_name } => {
            let secret = secrets.get_secret(secret_name)?;
            let token = extract_token(secret)?;
            Ok(ResolvedAuth {
                scheme: "Bearer".to_owned(),
                parameter: token,
            })
        }
        OAuth2Auth::Inline(cfg) => resolve_oauth2_inline(cfg, http, is_oidc).await,
    }
}

#[cfg(feature = "http")]
async fn resolve_oauth2_inline(
    cfg: &OAuth2Config,
    http: &dyn HttpTransport,
    is_oidc: bool,
) -> Result<ResolvedAuth, WorkflowError> {
    execute_oauth2_token_request(cfg, http, is_oidc).await
}

#[cfg(not(feature = "http"))]
async fn resolve_oauth2_inline(
    _cfg: &OAuth2Config,
    _http: &dyn HttpTransport,
    _is_oidc: bool,
) -> Result<ResolvedAuth, WorkflowError> {
    Err(WorkflowError::configuration(
        "OAuth2/OIDC token exchange requires the 'http' Cargo feature",
    ))
}

#[cfg(feature = "http")]
async fn execute_oauth2_token_request(
    cfg: &OAuth2Config,
    http: &dyn HttpTransport,
    is_oidc: bool,
) -> Result<ResolvedAuth, WorkflowError> {
    let token_url = if is_oidc {
        discover_oidc_token_endpoint(&cfg.authority, http).await?
    } else {
        join_authority_path(&cfg.authority, &cfg.endpoints.token)
    };
    let mut headers = BTreeMap::new();
    let mut form_fields: BTreeMap<String, String> = BTreeMap::new();
    form_fields.insert("grant_type".to_owned(), cfg.grant.clone());
    if !cfg.scopes.is_empty() {
        form_fields.insert("scope".to_owned(), cfg.scopes.join(" "));
    }
    if !cfg.audiences.is_empty() {
        form_fields.insert("audience".to_owned(), cfg.audiences.join(" "));
    }
    for user in cfg.username.iter() {
        form_fields.insert("username".to_owned(), user.clone());
    }
    for pass in cfg.password.iter() {
        form_fields.insert("password".to_owned(), pass.clone());
    }
    for sub in cfg.subject.iter() {
        form_fields.insert("subject_token".to_owned(), sub.token.clone());
        form_fields.insert("subject_token_type".to_owned(), sub.token_type.clone());
    }
    for act in cfg.actor.iter() {
        form_fields.insert("actor_token".to_owned(), act.token.clone());
        form_fields.insert("actor_token_type".to_owned(), act.token_type.clone());
    }
    apply_oauth2_client_auth(cfg, &mut headers, &mut form_fields)?;

    let body_bytes = encode_oauth2_body(&cfg.request_encoding, &mut headers, &form_fields)?;
    let req = HttpRequestData {
        method: "POST".to_owned(),
        uri: token_url,
        headers,
        body: Some(body_bytes),
        redirect: true,
    };
    let resp = http.send(req).await?;
    if resp.status_code < 200 || resp.status_code >= 300 {
        return Err(WorkflowError::authentication(format!(
            "OAuth2 token request failed with status {}",
            resp.status_code
        )));
    }
    let parsed: Value = serde_json::from_slice(&resp.body).map_err(|err| {
        WorkflowError::authentication(format!("invalid OAuth2 token response JSON: {err}"))
    })?;
    let Some(token) = parsed.get("access_token").and_then(Value::as_str) else {
        return Err(WorkflowError::authentication(
            "OAuth2 response missing 'access_token'",
        ));
    };
    Ok(ResolvedAuth {
        scheme: "Bearer".to_owned(),
        parameter: token.to_owned(),
    })
}

#[cfg(feature = "http")]
async fn discover_oidc_token_endpoint(
    authority: &str,
    http: &dyn HttpTransport,
) -> Result<String, WorkflowError> {
    let discovery_url = if authority.contains(".well-known/openid-configuration") {
        authority.to_owned()
    } else {
        join_authority_path(authority, "/.well-known/openid-configuration")
    };
    let req = HttpRequestData {
        method: "GET".to_owned(),
        uri: discovery_url,
        headers: BTreeMap::new(),
        body: None,
        redirect: true,
    };
    let resp = http.send(req).await?;
    if resp.status_code < 200 || resp.status_code >= 300 {
        return Err(WorkflowError::authentication(format!(
            "OIDC discovery failed with status {}",
            resp.status_code
        )));
    }
    let doc: Value = serde_json::from_slice(&resp.body).map_err(|err| {
        WorkflowError::authentication(format!("invalid OIDC discovery JSON: {err}"))
    })?;
    let Some(endpoint) = doc.get("token_endpoint").and_then(Value::as_str) else {
        return Err(WorkflowError::authentication(
            "OIDC discovery document missing 'token_endpoint'",
        ));
    };
    Ok(endpoint.to_owned())
}

#[cfg(feature = "http")]
fn apply_oauth2_client_auth(
    cfg: &OAuth2Config,
    headers: &mut BTreeMap<String, String>,
    form_fields: &mut BTreeMap<String, String>,
) -> Result<(), WorkflowError> {
    let client_slot = FieldSlot {
        inner: cfg.client.clone(),
    };
    let client = match inspect_slot(&client_slot) {
        Field::Present(c) => c,
        Field::Absent => return Ok(()),
    };
    match client.authentication.as_str() {
        "client_secret_basic" => {
            let id_slot = FieldSlot {
                inner: client.id.clone(),
            };
            let secret_slot = FieldSlot {
                inner: client.secret.clone(),
            };
            let id = id_slot.resolve_or_else(String::new);
            let secret = secret_slot.resolve_or_else(String::new);
            let encoded = STANDARD.encode(format!("{id}:{secret}"));
            headers.insert("Authorization".to_owned(), format!("Basic {encoded}"));
        }
        "client_secret_post" => {
            for id in client.id.iter() {
                form_fields.insert("client_id".to_owned(), id.clone());
            }
            for secret in client.secret.iter() {
                form_fields.insert("client_secret".to_owned(), secret.clone());
            }
        }
        "client_secret_jwt" | "private_key_jwt" => {
            for id in client.id.iter() {
                form_fields.insert("client_id".to_owned(), id.clone());
            }
            for assertion in client.assertion.iter() {
                form_fields.insert(
                    "client_assertion_type".to_owned(),
                    "urn:ietf:params:oauth:client-assertion-type:jwt-bearer".to_owned(),
                );
                form_fields.insert("client_assertion".to_owned(), assertion.clone());
            }
        }
        "none" => {
            for id in client.id.iter() {
                form_fields.insert("client_id".to_owned(), id.clone());
            }
        }
        other => {
            return Err(WorkflowError::configuration(format!(
                "unsupported OAuth2 client authentication '{other}'"
            )));
        }
    }
    Ok(())
}

#[cfg(feature = "http")]
fn encode_oauth2_body(
    encoding: &str,
    headers: &mut BTreeMap<String, String>,
    fields: &BTreeMap<String, String>,
) -> Result<Vec<u8>, WorkflowError> {
    headers.insert("Content-Type".to_owned(), encoding.to_owned());
    if encoding == "application/json" {
        return serde_json::to_vec(fields)
            .map_err(|err| WorkflowError::runtime(format!("OAuth2 JSON encode error: {err}")));
    }
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in fields {
        serializer.append_pair(k, v);
    }
    Ok(serializer.finish().into_bytes())
}

#[cfg(feature = "http")]
fn join_authority_path(authority: &str, path: &str) -> String {
    if path.starts_with("http://") || path.starts_with("https://") {
        return path.to_owned();
    }
    let base = authority.trim_end_matches('/');
    let rel = path.trim_start_matches('/');
    format!("{base}/{rel}")
}

fn extract_user_pass(secret: &Value) -> Result<(String, String), WorkflowError> {
    let Value::Object(map) = secret else {
        return Err(WorkflowError::authentication(
            "secret for basic/digest auth must be an object with username and password",
        ));
    };
    let user = match lookup_json_key(map, "username") {
        Field::Present(Value::String(u)) => u.clone(),
        _ => {
            return Err(WorkflowError::authentication(
                "secret missing string 'username'",
            ));
        }
    };
    let pass = match lookup_json_key(map, "password") {
        Field::Present(Value::String(p)) => p.clone(),
        _ => {
            return Err(WorkflowError::authentication(
                "secret missing string 'password'",
            ));
        }
    };
    Ok((user, pass))
}

fn extract_token(secret: &Value) -> Result<String, WorkflowError> {
    match secret {
        Value::String(tok) => Ok(tok.clone()),
        Value::Object(map) => match lookup_json_key(map, "token") {
            Field::Present(Value::String(tok)) => Ok(tok.clone()),
            _ => Err(WorkflowError::authentication(
                "secret missing string 'token'",
            )),
        },
        _ => Err(WorkflowError::authentication(
            "secret for bearer/oauth2 auth must be a string or object with 'token'",
        )),
    }
}
