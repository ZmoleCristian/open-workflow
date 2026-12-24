use crate::config::{Field, FieldSlot, lookup_json_key};
use crate::error::WorkflowError;
use crate::expression::jq_eval::eval_jq;
use crate::model::EvaluateMode;
use regex::Regex;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};

#[derive(Debug, Clone)]
pub struct EvalScope {
    pub variables: BTreeMap<String, Value>,
    pub mode: EvaluateMode,
    pub declared_secrets: HashSet<String>,
    pub available_secrets: HashSet<String>,
}

impl EvalScope {
    pub fn new(mode: EvaluateMode) -> Self {
        Self {
            variables: BTreeMap::new(),
            mode,
            declared_secrets: HashSet::new(),
            available_secrets: HashSet::new(),
        }
    }

    pub fn with_var(mut self, name: impl Into<String>, value: Value) -> Self {
        self.variables.insert(name.into(), value);
        self
    }

    pub fn insert_var(&mut self, name: impl Into<String>, value: Value) {
        self.variables.insert(name.into(), value);
    }

    pub fn with_secrets(mut self, declared: HashSet<String>, resolved: Map<String, Value>) -> Self {
        let mut available = HashSet::new();
        for key in resolved.keys() {
            available.insert(key.clone());
        }
        self.declared_secrets = declared;
        self.available_secrets = available;
        self.variables
            .insert("secrets".to_owned(), Value::Object(resolved));
        self
    }
}

pub fn strip_expression_wrapper(raw: &str) -> &str {
    let trimmed = raw.trim();
    let unwrapped = trimmed
        .strip_prefix("${")
        .and_then(|rest| rest.strip_suffix('}'));
    FieldSlot { inner: unwrapped }.resolve_or(trimmed).trim()
}

pub fn is_wrapped_expression(raw: &str) -> bool {
    let trimmed = raw.trim();
    if !trimmed.starts_with("${") || !trimmed.ends_with('}') {
        return false;
    }
    match scan_expression_close(trimmed, 2) {
        Field::Present(close_idx) => close_idx + 1 == trimmed.len(),
        Field::Absent => false,
    }
}

enum ScanFrame {
    Expr {
        paren_depth: usize,
        brace_depth: usize,
    },
    Str {
        escaped: bool,
    },
}

pub fn find_expression_close_byte(
    text: &str,
    expr_start_byte: usize,
) -> Result<usize, WorkflowError> {
    match scan_expression_close(text, expr_start_byte) {
        Field::Present(pos) => Ok(pos),
        Field::Absent => Err(WorkflowError::expression("unterminated '${' expression")),
    }
}

fn scan_expression_close(text: &str, expr_start_byte: usize) -> Field<usize> {
    let mut stack = vec![ScanFrame::Expr {
        paren_depth: 0,
        brace_depth: 1,
    }];
    let bytes = text.as_bytes();
    let mut idx = expr_start_byte;
    while idx < bytes.len() {
        let ch = match text[idx..].chars().next() {
            Some(c) => c,
            None => return Field::Absent,
        };
        let next_idx = idx + ch.len_utf8();
        match stack.last_mut() {
            Some(ScanFrame::Str { escaped }) => {
                if *escaped {
                    *escaped = false;
                    if ch == '(' {
                        stack.push(ScanFrame::Expr {
                            paren_depth: 1,
                            brace_depth: 0,
                        });
                    }
                } else if ch == '\\' {
                    *escaped = true;
                } else if ch == '"' {
                    stack.pop();
                }
                idx = next_idx;
            }
            Some(ScanFrame::Expr { .. }) => {
                if ch == '#' {
                    idx = skip_jq_comment(text, next_idx);
                    continue;
                }
                match step_expr_frame(&mut stack, ch) {
                    ExprStep::Done => return Field::Present(idx),
                    ExprStep::Continue => {
                        idx = next_idx;
                    }
                    ExprStep::Invalid => return Field::Absent,
                }
            }
            None => return Field::Absent,
        }
    }
    Field::Absent
}

enum ExprStep {
    Continue,
    Done,
    Invalid,
}

fn step_expr_frame(stack: &mut Vec<ScanFrame>, ch: char) -> ExprStep {
    if ch == '"' {
        stack.push(ScanFrame::Str { escaped: false });
        return ExprStep::Continue;
    }
    let is_nested = stack.len() > 1;
    let Some(ScanFrame::Expr {
        paren_depth,
        brace_depth,
    }) = stack.last_mut()
    else {
        return ExprStep::Invalid;
    };
    match ch {
        '(' => {
            *paren_depth += 1;
            ExprStep::Continue
        }
        ')' => {
            if *paren_depth > 0 {
                *paren_depth -= 1;
                if is_nested && *paren_depth == 0 && *brace_depth == 0 {
                    stack.pop();
                }
            }
            ExprStep::Continue
        }
        '{' => {
            *brace_depth += 1;
            ExprStep::Continue
        }
        '}' => {
            if *brace_depth == 0 {
                return ExprStep::Invalid;
            }
            *brace_depth -= 1;
            if !is_nested && *brace_depth == 0 {
                ExprStep::Done
            } else {
                ExprStep::Continue
            }
        }
        _ => ExprStep::Continue,
    }
}

fn skip_jq_comment(text: &str, mut pos: usize) -> usize {
    let bytes = text.as_bytes();
    while pos < bytes.len() {
        let line_start = pos;
        let mut line_end = bytes.len();
        let mut next_pos = bytes.len();
        let mut cursor = pos;
        while cursor < bytes.len() {
            if bytes[cursor] == b'\n' {
                line_end = cursor;
                next_pos = cursor + 1;
                break;
            }
            cursor += 1;
        }
        let mut trim_end = line_end;
        if trim_end > line_start && bytes[trim_end - 1] == b'\r' {
            trim_end -= 1;
        }
        let mut backslashes = 0usize;
        let mut back_idx = trim_end;
        while back_idx > line_start && bytes[back_idx - 1] == b'\\' {
            backslashes += 1;
            back_idx -= 1;
        }
        pos = next_pos;
        if backslashes.is_multiple_of(2) {
            break;
        }
    }
    pos
}

fn next_utf8_char(text: &str, byte_idx: usize) -> Result<char, WorkflowError> {
    match text[byte_idx..].chars().next() {
        Some(ch) => Ok(ch),
        None => Err(WorkflowError::expression("unexpected end of expression")),
    }
}

pub fn evaluate_expression_field(
    raw: &str,
    input: &Value,
    scope: &EvalScope,
) -> Result<Value, WorkflowError> {
    let expr = strip_expression_wrapper(raw);
    check_secret_access(expr, scope)?;
    eval_jq(expr, input, &scope.variables)
}

pub fn evaluate_bool_expression(
    raw: &str,
    input: &Value,
    scope: &EvalScope,
) -> Result<bool, WorkflowError> {
    let value = evaluate_expression_field(raw, input, scope)?;
    Ok(is_truthy(&value))
}

pub fn is_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => true,
    }
}

pub fn evaluate_value_template(
    template: &Value,
    input: &Value,
    scope: &EvalScope,
) -> Result<Value, WorkflowError> {
    match template {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(template.clone()),
        Value::String(text) => evaluate_string_template(text, input, scope),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(evaluate_value_template(item, input, scope)?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                let eval_key = evaluate_string_template(k, input, scope)?;
                let key_text = value_to_display_string(&eval_key);
                let eval_val = evaluate_value_template(v, input, scope)?;
                out.insert(key_text, eval_val);
            }
            Ok(Value::Object(out))
        }
    }
}

pub fn evaluate_string_template(
    text: &str,
    input: &Value,
    scope: &EvalScope,
) -> Result<Value, WorkflowError> {
    if is_wrapped_expression(text) {
        return evaluate_expression_field(text, input, scope);
    }
    if text.contains("${") {
        let interpolated = interpolate_embedded_expressions(text, input, scope)?;
        return Ok(Value::String(interpolated));
    }
    match scope.mode {
        EvaluateMode::Strict => Ok(Value::String(text.to_owned())),
        EvaluateMode::Loose => {
            check_secret_access(text, scope)?;
            match eval_jq(text, input, &scope.variables) {
                Ok(val) => Ok(val),
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        expression = text,
                        "loose expression fell back to literal string"
                    );
                    Ok(Value::String(text.to_owned()))
                }
            }
        }
    }
}

fn interpolate_embedded_expressions(
    text: &str,
    input: &Value,
    scope: &EvalScope,
) -> Result<String, WorkflowError> {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut idx: usize = 0;
    while idx < bytes.len() {
        if idx + 1 < bytes.len() && bytes[idx] == b'$' && bytes[idx + 1] == b'{' {
            let expr_start = idx
                .checked_add(2)
                .ok_or_else(|| WorkflowError::expression("index overflow during interpolation"))?;
            let expr_end = find_expression_close_byte(text, expr_start)?;
            let expr_str = &text[expr_start..expr_end];
            let val = evaluate_expression_field(expr_str, input, scope)?;
            out.push_str(&value_to_display_string(&val));
            idx = expr_end
                .checked_add(1)
                .ok_or_else(|| WorkflowError::expression("index overflow during interpolation"))?;
        } else {
            let ch = next_utf8_char(text, idx)?;
            out.push(ch);
            idx = idx
                .checked_add(ch.len_utf8())
                .ok_or_else(|| WorkflowError::expression("index overflow during interpolation"))?;
        }
    }
    Ok(out)
}

pub fn expand_uri_template(
    template: &str,
    input: &Value,
    scope: &EvalScope,
) -> Result<String, WorkflowError> {
    let base = if is_wrapped_expression(template) || template.contains("${") {
        let val = evaluate_string_template(template, input, scope)?;
        value_to_display_string(&val)
    } else {
        template.to_owned()
    };
    let mut out = String::with_capacity(base.len());
    let chars: Vec<char> = base.chars().collect();
    let mut idx: usize = 0;
    while idx < chars.len() {
        if chars[idx] == '{' {
            let start = idx
                .checked_add(1)
                .ok_or_else(|| WorkflowError::expression("uri template index overflow"))?;
            let mut end = start;
            while end < chars.len() && chars[end] != '}' {
                end = end
                    .checked_add(1)
                    .ok_or_else(|| WorkflowError::expression("uri template index overflow"))?;
            }
            if end >= chars.len() {
                return Err(WorkflowError::expression(
                    "unterminated URI template variable",
                ));
            }
            let var_name: String = chars[start..end].iter().collect();
            let expanded = resolve_uri_var(&var_name, input)?;
            out.push_str(&expanded);
            idx = end
                .checked_add(1)
                .ok_or_else(|| WorkflowError::expression("uri template index overflow"))?;
        } else {
            out.push(chars[idx]);
            idx = idx
                .checked_add(1)
                .ok_or_else(|| WorkflowError::expression("uri template index overflow"))?;
        }
    }
    Ok(out)
}

fn resolve_uri_var(name: &str, input: &Value) -> Result<String, WorkflowError> {
    let Value::Object(map) = input else {
        return Ok(String::new());
    };
    match lookup_json_key(map, name) {
        Field::Absent | Field::Present(Value::Null) => Ok(String::new()),
        Field::Present(Value::String(text)) => Ok(text.clone()),
        Field::Present(Value::Number(num)) => Ok(num.to_string()),
        Field::Present(Value::Bool(flag)) => Ok(flag.to_string()),
        Field::Present(Value::Array(_)) | Field::Present(Value::Object(_)) => {
            Err(WorkflowError::expression(format!(
                "URI template variable '{name}' must be primitive, got composite value"
            )))
        }
    }
}

pub fn value_to_display_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(num) => num.to_string(),
        Value::String(text) => text.clone(),
        Value::Array(_) | Value::Object(_) => value.to_string(),
    }
}

fn check_secret_access(expression: &str, scope: &EvalScope) -> Result<(), WorkflowError> {
    if !expression.contains("$secrets") {
        return Ok(());
    }
    let dot_re = Regex::new(r#"\$secrets\.([a-zA-Z0-9_-]+)"#)
        .map_err(|err| WorkflowError::runtime(format!("secret regex error: {err}")))?;
    let bracket_re = Regex::new(r#"\$secrets\[\s*"([^"]+)"\s*\]"#)
        .map_err(|err| WorkflowError::runtime(format!("secret regex error: {err}")))?;
    for cap in dot_re.captures_iter(expression) {
        let Some(matched) = cap.get(1) else {
            continue;
        };
        verify_secret_permitted(matched.as_str(), scope)?;
    }
    for cap in bracket_re.captures_iter(expression) {
        let Some(matched) = cap.get(1) else {
            continue;
        };
        verify_secret_permitted(matched.as_str(), scope)?;
    }
    Ok(())
}

fn verify_secret_permitted(name: &str, scope: &EvalScope) -> Result<(), WorkflowError> {
    if !scope.declared_secrets.contains(name) || !scope.available_secrets.contains(name) {
        return Err(WorkflowError::authorization(format!(
            "secret '{name}' is not accessible or does not exist"
        )));
    }
    Ok(())
}
