use crate::config::{
    DEFAULT_OAUTH2_CLIENT_AUTH, DEFAULT_OAUTH2_ENCODING, DEFAULT_OAUTH2_INTROSPECTION_ENDPOINT,
    DEFAULT_OAUTH2_REVOCATION_ENDPOINT, DEFAULT_OAUTH2_TOKEN_ENDPOINT, Field,
};
use crate::error::RuntimeError;
use crate::model::common::{
    AuthPolicyRef, AuthenticationPolicy, BasicAuth, BearerAuth, DigestAuth, OAuth2Auth,
    OAuth2Client, OAuth2Config, OAuth2Endpoints, OAuth2Token,
};
use crate::model::parse_helpers::{
    get_field, get_opt_str, get_opt_string_vec, get_req_str, parse_err, reject_unknown_keys,
    require_object,
};
use serde_json::{Map, Value};

pub fn parse_auth_policy_ref(value: &Value, path: &str) -> Result<AuthPolicyRef, RuntimeError> {
    let map = require_object(value, path)?;
    if map.contains_key("use") {
        reject_unknown_keys(map, &["use"], path)?;
        let name = get_req_str(map, "use", path)?;
        if name.is_empty() {
            return Err(parse_err(path, "authentication 'use' cannot be empty"));
        }
        return Ok(AuthPolicyRef::Use(name));
    }
    let policy = parse_authentication_policy(value, path)?;
    Ok(AuthPolicyRef::Inline(Box::new(policy)))
}

pub fn parse_authentication_policy(
    value: &Value,
    path: &str,
) -> Result<AuthenticationPolicy, RuntimeError> {
    let map = require_object(value, path)?;
    reject_unknown_keys(map, &["basic", "bearer", "digest", "oauth2", "oidc"], path)?;
    if map.len() != 1 {
        return Err(parse_err(
            path,
            "authentication policy must specify exactly one scheme",
        ));
    }
    match get_field(map, "basic") {
        Field::Present(v) => return Ok(AuthenticationPolicy::Basic(parse_basic_auth(v, path)?)),
        Field::Absent => {}
    }
    match get_field(map, "bearer") {
        Field::Present(v) => return Ok(AuthenticationPolicy::Bearer(parse_bearer_auth(v, path)?)),
        Field::Absent => {}
    }
    match get_field(map, "digest") {
        Field::Present(v) => return Ok(AuthenticationPolicy::Digest(parse_digest_auth(v, path)?)),
        Field::Absent => {}
    }
    match get_field(map, "oauth2") {
        Field::Present(v) => {
            return Ok(AuthenticationPolicy::OAuth2(parse_oauth2_auth(
                v,
                &format!("{path}.oauth2"),
                true,
            )?));
        }
        Field::Absent => {}
    }
    match get_field(map, "oidc") {
        Field::Present(v) => {
            return Ok(AuthenticationPolicy::Oidc(parse_oauth2_auth(
                v,
                &format!("{path}.oidc"),
                false,
            )?));
        }
        Field::Absent => {}
    }
    Err(parse_err(path, "missing authentication scheme"))
}

fn parse_basic_auth(value: &Value, path: &str) -> Result<BasicAuth, RuntimeError> {
    let sub = format!("{path}.basic");
    let map = require_object(value, &sub)?;
    if map.contains_key("use") {
        reject_unknown_keys(map, &["use"], &sub)?;
        return Ok(BasicAuth::Secret {
            secret_name: get_req_str(map, "use", &sub)?,
        });
    }
    reject_unknown_keys(map, &["username", "password"], &sub)?;
    Ok(BasicAuth::Inline {
        username: get_req_str(map, "username", &sub)?,
        password: get_req_str(map, "password", &sub)?,
    })
}

fn parse_bearer_auth(value: &Value, path: &str) -> Result<BearerAuth, RuntimeError> {
    let sub = format!("{path}.bearer");
    let map = require_object(value, &sub)?;
    if map.contains_key("use") {
        reject_unknown_keys(map, &["use"], &sub)?;
        return Ok(BearerAuth::Secret {
            secret_name: get_req_str(map, "use", &sub)?,
        });
    }
    reject_unknown_keys(map, &["token"], &sub)?;
    Ok(BearerAuth::Inline {
        token: get_req_str(map, "token", &sub)?,
    })
}

fn parse_digest_auth(value: &Value, path: &str) -> Result<DigestAuth, RuntimeError> {
    let sub = format!("{path}.digest");
    let map = require_object(value, &sub)?;
    if map.contains_key("use") {
        reject_unknown_keys(map, &["use"], &sub)?;
        return Ok(DigestAuth::Secret {
            secret_name: get_req_str(map, "use", &sub)?,
        });
    }
    reject_unknown_keys(map, &["username", "password"], &sub)?;
    Ok(DigestAuth::Inline {
        username: get_req_str(map, "username", &sub)?,
        password: get_req_str(map, "password", &sub)?,
    })
}

fn parse_oauth2_auth(
    value: &Value,
    path: &str,
    allow_endpoints: bool,
) -> Result<OAuth2Auth, RuntimeError> {
    let map = require_object(value, path)?;
    if map.contains_key("use") {
        reject_unknown_keys(map, &["use"], path)?;
        return Ok(OAuth2Auth::Secret {
            secret_name: get_req_str(map, "use", path)?,
        });
    }
    let allowed: &[&str] = if allow_endpoints {
        &[
            "authority",
            "endpoints",
            "grant",
            "client",
            "request",
            "issuers",
            "scopes",
            "audiences",
            "username",
            "password",
            "subject",
            "actor",
        ]
    } else {
        &[
            "authority",
            "grant",
            "client",
            "request",
            "issuers",
            "scopes",
            "audiences",
            "username",
            "password",
            "subject",
            "actor",
        ]
    };
    reject_unknown_keys(map, allowed, path)?;
    let authority = get_req_str(map, "authority", path)?;
    let grant = get_req_str(map, "grant", path)?;
    let endpoints = parse_oauth2_endpoints(map, path)?;
    let client = parse_oauth2_client(map, path)?;
    let request_encoding = parse_oauth2_encoding(map, path)?;
    let subject = parse_oauth2_token_field(map, "subject", path)?;
    let actor = parse_oauth2_token_field(map, "actor", path)?;
    Ok(OAuth2Auth::Inline(Box::new(OAuth2Config {
        authority,
        endpoints,
        grant,
        client,
        request_encoding,
        issuers: get_opt_string_vec(map, "issuers", path)?,
        scopes: get_opt_string_vec(map, "scopes", path)?,
        audiences: get_opt_string_vec(map, "audiences", path)?,
        username: get_opt_str(map, "username", path)?.into_slot().inner,
        password: get_opt_str(map, "password", path)?.into_slot().inner,
        subject,
        actor,
    })))
}

fn parse_oauth2_endpoints(
    map: &Map<String, Value>,
    path: &str,
) -> Result<OAuth2Endpoints, RuntimeError> {
    let sub = format!("{path}.endpoints");
    match get_field(map, "endpoints") {
        Field::Present(v) => {
            let ep = require_object(v, &sub)?;
            reject_unknown_keys(ep, &["token", "revocation", "introspection"], &sub)?;
            Ok(OAuth2Endpoints {
                token: get_opt_str(ep, "token", &sub)?
                    .resolve_or_else(|| DEFAULT_OAUTH2_TOKEN_ENDPOINT.to_owned()),
                revocation: get_opt_str(ep, "revocation", &sub)?
                    .resolve_or_else(|| DEFAULT_OAUTH2_REVOCATION_ENDPOINT.to_owned()),
                introspection: get_opt_str(ep, "introspection", &sub)?
                    .resolve_or_else(|| DEFAULT_OAUTH2_INTROSPECTION_ENDPOINT.to_owned()),
            })
        }
        Field::Absent => Ok(OAuth2Endpoints {
            token: DEFAULT_OAUTH2_TOKEN_ENDPOINT.to_owned(),
            revocation: DEFAULT_OAUTH2_REVOCATION_ENDPOINT.to_owned(),
            introspection: DEFAULT_OAUTH2_INTROSPECTION_ENDPOINT.to_owned(),
        }),
    }
}

fn parse_oauth2_client(
    map: &Map<String, Value>,
    path: &str,
) -> Result<Option<OAuth2Client>, RuntimeError> {
    let sub = format!("{path}.client");
    match get_field(map, "client") {
        Field::Present(v) => {
            let c = require_object(v, &sub)?;
            reject_unknown_keys(c, &["id", "secret", "assertion", "authentication"], &sub)?;
            Ok(Some(OAuth2Client {
                id: get_opt_str(c, "id", &sub)?.into_slot().inner,
                secret: get_opt_str(c, "secret", &sub)?.into_slot().inner,
                assertion: get_opt_str(c, "assertion", &sub)?.into_slot().inner,
                authentication: get_opt_str(c, "authentication", &sub)?
                    .resolve_or_else(|| DEFAULT_OAUTH2_CLIENT_AUTH.to_owned()),
            }))
        }
        Field::Absent => Ok(None),
    }
}

fn parse_oauth2_encoding(map: &Map<String, Value>, path: &str) -> Result<String, RuntimeError> {
    let sub = format!("{path}.request");
    match get_field(map, "request") {
        Field::Present(v) => {
            let req = require_object(v, &sub)?;
            reject_unknown_keys(req, &["encoding"], &sub)?;
            Ok(get_opt_str(req, "encoding", &sub)?
                .resolve_or_else(|| DEFAULT_OAUTH2_ENCODING.to_owned()))
        }
        Field::Absent => Ok(DEFAULT_OAUTH2_ENCODING.to_owned()),
    }
}

fn parse_oauth2_token_field(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Option<OAuth2Token>, RuntimeError> {
    match get_field(map, key) {
        Field::Present(v) => {
            let sub = format!("{path}.{key}");
            let obj = require_object(v, &sub)?;
            reject_unknown_keys(obj, &["token", "type"], &sub)?;
            Ok(Some(OAuth2Token {
                token: get_req_str(obj, "token", &sub)?,
                token_type: get_req_str(obj, "type", &sub)?,
            }))
        }
        Field::Absent => Ok(None),
    }
}
