use crate::config::{Field, lookup_json_key};
use crate::error::RuntimeError;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub fn parse_err(path: &str, message: impl Into<String>) -> RuntimeError {
    RuntimeError::Parse {
        message: format!("{path}: {}", message.into()),
    }
}

pub fn require_object<'a>(
    value: &'a Value,
    path: &str,
) -> Result<&'a Map<String, Value>, RuntimeError> {
    match value {
        Value::Object(map) => Ok(map),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_) => {
            Err(parse_err(path, "expected object"))
        }
    }
}

pub fn require_array<'a>(value: &'a Value, path: &str) -> Result<&'a Vec<Value>, RuntimeError> {
    match value {
        Value::Array(items) => Ok(items),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {
            Err(parse_err(path, "expected array"))
        }
    }
}

pub fn require_str<'a>(value: &'a Value, path: &str) -> Result<&'a str, RuntimeError> {
    match value {
        Value::String(text) => Ok(text.as_str()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            Err(parse_err(path, "expected string"))
        }
    }
}

pub fn require_bool(value: &Value, path: &str) -> Result<bool, RuntimeError> {
    match value {
        Value::Bool(flag) => Ok(*flag),
        Value::Null | Value::Number(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => {
            Err(parse_err(path, "expected boolean"))
        }
    }
}

pub fn require_u64(value: &Value, path: &str) -> Result<u64, RuntimeError> {
    match value {
        Value::Number(num) => match num.as_u64() {
            Some(integer) => Ok(integer),
            None => Err(parse_err(path, "expected non-negative integer")),
        },
        Value::Null | Value::Bool(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => {
            Err(parse_err(path, "expected integer"))
        }
    }
}

pub fn require_u16(value: &Value, path: &str) -> Result<u16, RuntimeError> {
    let raw = require_u64(value, path)?;
    match u16::try_from(raw) {
        Ok(port) => Ok(port),
        Err(err) => Err(parse_err(path, format!("integer out of u16 range: {err}"))),
    }
}

pub fn reject_unknown_keys(
    map: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), RuntimeError> {
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(parse_err(path, format!("unexpected property '{key}'")));
        }
    }
    Ok(())
}

pub fn get_field<'a>(map: &'a Map<String, Value>, key: &str) -> Field<&'a Value> {
    lookup_json_key(map, key)
}

pub fn get_req_value<'a>(
    map: &'a Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<&'a Value, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => Ok(value),
        Field::Absent => Err(parse_err(
            path,
            format!("missing required property '{key}'"),
        )),
    }
}

pub fn get_req_str(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<String, RuntimeError> {
    let value = get_req_value(map, key, path)?;
    let child = format!("{path}.{key}");
    Ok(require_str(value, &child)?.to_owned())
}

pub fn get_opt_str(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Field<String>, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => {
            let child = format!("{path}.{key}");
            Ok(Field::Present(require_str(value, &child)?.to_owned()))
        }
        Field::Absent => Ok(Field::Absent),
    }
}

pub fn get_opt_bool(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Field<bool>, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => {
            let child = format!("{path}.{key}");
            Ok(Field::Present(require_bool(value, &child)?))
        }
        Field::Absent => Ok(Field::Absent),
    }
}

pub fn get_opt_u64(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Field<u64>, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => {
            let child = format!("{path}.{key}");
            Ok(Field::Present(require_u64(value, &child)?))
        }
        Field::Absent => Ok(Field::Absent),
    }
}

pub fn get_opt_u16(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Field<u16>, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => {
            let child = format!("{path}.{key}");
            Ok(Field::Present(require_u16(value, &child)?))
        }
        Field::Absent => Ok(Field::Absent),
    }
}

pub fn get_opt_map(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Map<String, Value>, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => {
            let child = format!("{path}.{key}");
            Ok(require_object(value, &child)?.clone())
        }
        Field::Absent => Ok(Map::new()),
    }
}

pub fn get_opt_string_vec(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Vec<String>, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => {
            let child = format!("{path}.{key}");
            let items = require_array(value, &child)?;
            let mut out = Vec::with_capacity(items.len());
            for (idx, item) in items.iter().enumerate() {
                let item_path = format!("{child}[{idx}]");
                out.push(require_str(item, &item_path)?.to_owned());
            }
            Ok(out)
        }
        Field::Absent => Ok(Vec::new()),
    }
}

pub fn get_opt_string_map(
    map: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<BTreeMap<String, String>, RuntimeError> {
    match lookup_json_key(map, key) {
        Field::Present(value) => {
            let child = format!("{path}.{key}");
            let obj = require_object(value, &child)?;
            let mut out = BTreeMap::new();
            for (entry_key, entry_val) in obj {
                let entry_path = format!("{child}.{entry_key}");
                out.insert(
                    entry_key.clone(),
                    require_str(entry_val, &entry_path)?.to_owned(),
                );
            }
            Ok(out)
        }
        Field::Absent => Ok(BTreeMap::new()),
    }
}

pub fn extract_single_entry<'a>(
    value: &'a Value,
    path: &str,
) -> Result<(&'a String, &'a Value), RuntimeError> {
    let map = require_object(value, path)?;
    if map.len() != 1 {
        return Err(parse_err(path, "expected single-entry mapping object"));
    }
    let mut entries = map.iter();
    let Some((key, val)) = entries.next() else {
        return Err(parse_err(path, "expected single-entry mapping object"));
    };
    Ok((key, val))
}
