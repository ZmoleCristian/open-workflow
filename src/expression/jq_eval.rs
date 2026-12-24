use crate::error::WorkflowError;
use jaq_core::load::{Arena, File, Loader};
use jaq_core::{Compiler, Ctx, Vars, data, unwrap_valr};
use jaq_json::{Num, Val};
use serde_json::{Map, Number, Value};
use std::collections::BTreeMap;

pub fn eval_jq(
    expression: &str,
    input: &Value,
    variables: &BTreeMap<String, Value>,
) -> Result<Value, WorkflowError> {
    let defs = jaq_core::defs()
        .chain(jaq_std::defs())
        .chain(jaq_json::defs());
    let funs = jaq_core::funs()
        .chain(jaq_std::funs())
        .chain(jaq_json::funs());

    let loader = Loader::new(defs);
    let arena = Arena::default();
    let program = File {
        code: expression,
        path: (),
    };
    let modules = match loader.load(&arena, program) {
        Ok(loaded) => loaded,
        Err(errs) => {
            return Err(WorkflowError::expression(format!(
                "failed to parse jq expression '{expression}': {errs:?}"
            )));
        }
    };

    let mut var_names: Vec<String> = Vec::with_capacity(variables.len());
    let mut var_values: Vec<Val> = Vec::with_capacity(variables.len());
    for (name, val) in variables {
        if name.starts_with('$') {
            var_names.push(name.clone());
        } else {
            var_names.push(format!("${name}"));
        }
        var_values.push(json_to_val(val)?);
    }
    let name_refs: Vec<&str> = var_names.iter().map(String::as_str).collect();

    let filter = match Compiler::default()
        .with_funs(funs)
        .with_global_vars(name_refs)
        .compile(modules)
    {
        Ok(compiled) => compiled,
        Err(errs) => {
            return Err(WorkflowError::expression(format!(
                "failed to compile jq expression '{expression}': {errs:?}"
            )));
        }
    };

    let jaq_input = json_to_val(input)?;
    let ctx = Ctx::<data::JustLut<Val>>::new(&filter.lut, Vars::new(var_values));
    let mut outputs: Vec<Value> = Vec::new();
    for item in filter.id.run((ctx, jaq_input)).map(unwrap_valr) {
        match item {
            Ok(val) => outputs.push(val_to_json(&val)?),
            Err(err) => {
                return Err(WorkflowError::expression(format!(
                    "jq evaluation error in '{expression}': {err}"
                )));
            }
        }
    }

    match outputs.len() {
        0 => Ok(Value::Null),
        1 => match outputs.pop() {
            Some(single) => Ok(single),
            None => Err(WorkflowError::expression("unexpected empty output")),
        },
        _ => Ok(Value::Array(outputs)),
    }
}

fn json_to_val(value: &Value) -> Result<Val, WorkflowError> {
    match serde_json::from_value::<Val>(value.clone()) {
        Ok(converted) => Ok(converted),
        Err(err) => Err(WorkflowError::expression(format!(
            "failed to convert JSON to jq value: {err}"
        ))),
    }
}

fn val_to_json(val: &Val) -> Result<Value, WorkflowError> {
    match val {
        Val::Null => Ok(Value::Null),
        Val::Bool(flag) => Ok(Value::Bool(*flag)),
        Val::Num(num) => num_to_json(num),
        Val::TStr(bytes) | Val::BStr(bytes) => {
            let text = match String::from_utf8(bytes.to_vec()) {
                Ok(valid) => valid,
                Err(err) => {
                    return Err(WorkflowError::expression(format!(
                        "jq string is not valid UTF-8: {err}"
                    )));
                }
            };
            Ok(Value::String(text))
        }
        Val::Arr(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items.iter() {
                out.push(val_to_json(item)?);
            }
            Ok(Value::Array(out))
        }
        Val::Obj(entries) => {
            let mut map = Map::new();
            for (k, v) in entries.iter() {
                let key_str = val_key_to_string(k)?;
                map.insert(key_str, val_to_json(v)?);
            }
            Ok(Value::Object(map))
        }
    }
}

fn val_key_to_string(key: &Val) -> Result<String, WorkflowError> {
    match key {
        Val::TStr(bytes) | Val::BStr(bytes) => match String::from_utf8(bytes.to_vec()) {
            Ok(valid) => Ok(valid),
            Err(err) => Err(WorkflowError::expression(format!(
                "object key is not valid UTF-8: {err}"
            ))),
        },
        other => Err(WorkflowError::expression(format!(
            "non-string object key in jq output: {other:?}"
        ))),
    }
}

fn num_to_json(num: &Num) -> Result<Value, WorkflowError> {
    match num {
        Num::Int(i) => match i64::try_from(*i) {
            Ok(n) => Ok(Value::Number(Number::from(n))),
            Err(err) => Err(WorkflowError::expression(format!(
                "integer conversion failed: {err}"
            ))),
        },
        Num::BigInt(big) => {
            let text = big.to_string();
            match serde_json::from_str::<Number>(&text) {
                Ok(parsed) => Ok(Value::Number(parsed)),
                Err(err) => Err(WorkflowError::expression(format!(
                    "bigint out of JSON number range: {err}"
                ))),
            }
        }
        Num::Float(f) => match Number::from_f64(*f) {
            Some(parsed) => Ok(Value::Number(parsed)),
            None => Err(WorkflowError::expression(format!(
                "non-finite float in jq result: {f}"
            ))),
        },
        Num::Dec(dec) => match serde_json::from_str::<Number>(dec.as_str()) {
            Ok(parsed) => Ok(Value::Number(parsed)),
            Err(err) => Err(WorkflowError::expression(format!(
                "invalid decimal number '{}': {err}",
                dec.as_str()
            ))),
        },
    }
}
