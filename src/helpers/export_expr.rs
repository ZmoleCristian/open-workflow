use crate::config::{ERROR_TYPE_VALIDATION, Field, STATUS_BAD_REQUEST, first_vec};
use crate::expression::{
    find_expression_close_byte, is_wrapped_expression, strip_expression_wrapper,
};
use jaq_core::load::lex::{StrPart, Token};
use jaq_core::load::parse::{BinaryOp, Pattern, Term};
use jaq_core::load::{Lexer, Parser, span};
use jaq_core::path::Part;
use serde_json::{Map, Value};
use std::fmt;
use std::ops::Range;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExprRewriteError {
    pub capability: String,
    pub reason: String,
}

impl ExprRewriteError {
    pub fn new(capability: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            capability: capability.into(),
            reason: reason.into(),
        }
    }
}

impl fmt::Display for ExprRewriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.reason, self.capability)
    }
}

impl std::error::Error for ExprRewriteError {}

pub fn rewrite_value_template_to_context(value: &Value) -> Result<Value, ExprRewriteError> {
    match value {
        Value::String(s) => Ok(Value::String(rewrite_string_template_to_context(s)?)),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(rewrite_value_template_to_context(item)?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                let rk = rewrite_string_template_to_context(k)?;
                let rv = rewrite_value_template_to_context(v)?;
                out.insert(rk, rv);
            }
            Ok(Value::Object(out))
        }
        other => Ok(other.clone()),
    }
}

pub fn rewrite_string_template_to_context(text: &str) -> Result<String, ExprRewriteError> {
    if is_wrapped_expression(text) {
        let rewritten = rewrite_jq_expr_to_context(text)?;
        return Ok(format!("${{ {rewritten} }}"));
    }
    if !text.contains("${") {
        return Ok(text.to_owned());
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        if idx + 1 < bytes.len() && bytes[idx] == b'$' && bytes[idx + 1] == b'{' {
            let start_expr = idx + 2;
            let end_brace = find_expression_close_byte(text, start_expr)
                .map_err(|err| ExprRewriteError::new("helper.expr.syntax", err.to_string()))?;
            let inner = &text[start_expr..end_brace];
            let rewritten = rewrite_jq_expr_to_context(inner)?;
            out.push_str("${ ");
            out.push_str(&rewritten);
            out.push_str(" }");
            idx = end_brace + 1;
            continue;
        }
        let ch = match text[idx..].chars().next() {
            Some(c) => c,
            None => {
                return Err(ExprRewriteError::new(
                    "helper.expr.syntax",
                    "unexpected end of template string",
                ));
            }
        };
        out.push(ch);
        idx += ch.len_utf8();
    }
    Ok(out)
}

pub fn rewrite_jq_expr_to_context(raw_expr: &str) -> Result<String, ExprRewriteError> {
    let trimmed = raw_expr.trim();
    let expr = if is_wrapped_expression(trimmed) {
        strip_expression_wrapper(trimmed)
    } else {
        trimmed
    };
    let tokens = Lexer::new(expr).lex().map_err(|errs| {
        ExprRewriteError::new(
            "helper.expr.syntax",
            format!("jq lex error in '{expr}': {errs:?}"),
        )
    })?;
    check_unsupported_module_header(&tokens)?;
    let term = Parser::new(&tokens).parse(|p| p.term()).map_err(|errs| {
        ExprRewriteError::new(
            "helper.expr.syntax",
            format!("jq parse error in '{expr}': {errs:?}"),
        )
    })?;

    let mut state = RewriteState {
        source: expr,
        bound: Vec::new(),
        edits: Vec::new(),
    };
    walk_term(&term, &mut state)?;
    let rewritten = apply_edits(expr, state.edits)?;
    Ok(close_trailing_jq_comment(&rewritten))
}

enum CommentScanFrame {
    Expr { paren_depth: usize },
    Str { escaped: bool },
}

enum CommentEnd {
    ClosedAt(usize),
    EofEven,
    EofOdd,
}

pub fn close_trailing_jq_comment(expr: &str) -> String {
    if !expr.contains('#') {
        return expr.to_owned();
    }
    let mut stack = vec![CommentScanFrame::Expr { paren_depth: 0 }];
    let bytes = expr.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
        let ch = match expr[idx..].chars().next() {
            Some(c) => c,
            None => break,
        };
        let next_idx = idx + ch.len_utf8();
        match stack.last_mut() {
            Some(CommentScanFrame::Str { escaped }) => {
                if *escaped {
                    *escaped = false;
                    if ch == '(' {
                        stack.push(CommentScanFrame::Expr { paren_depth: 1 });
                    }
                } else if ch == '\\' {
                    *escaped = true;
                } else if ch == '"' {
                    stack.pop();
                }
                idx = next_idx;
            }
            Some(CommentScanFrame::Expr { .. }) => {
                if ch == '#' {
                    match scan_jq_comment_to_end(bytes, next_idx) {
                        CommentEnd::ClosedAt(pos) => {
                            idx = pos;
                            continue;
                        }
                        CommentEnd::EofEven => return format!("{expr}\n"),
                        CommentEnd::EofOdd => return format!("{expr}\n\n"),
                    }
                }
                advance_comment_expr_frame(&mut stack, ch);
                idx = next_idx;
            }
            None => break,
        }
    }
    expr.to_owned()
}

fn advance_comment_expr_frame(stack: &mut Vec<CommentScanFrame>, ch: char) {
    if ch == '"' {
        stack.push(CommentScanFrame::Str { escaped: false });
        return;
    }
    let is_nested = stack.len() > 1;
    let Some(CommentScanFrame::Expr { paren_depth }) = stack.last_mut() else {
        return;
    };
    if ch == '(' {
        *paren_depth += 1;
    } else if ch == ')' && *paren_depth > 0 {
        *paren_depth -= 1;
        if is_nested && *paren_depth == 0 {
            stack.pop();
        }
    }
}

fn scan_jq_comment_to_end(bytes: &[u8], mut pos: usize) -> CommentEnd {
    loop {
        let line_start = pos;
        let mut cursor = pos;
        let mut found_nl = false;
        while cursor < bytes.len() {
            if bytes[cursor] == b'\n' {
                found_nl = true;
                break;
            }
            cursor += 1;
        }
        let mut trim_end = cursor;
        if trim_end > line_start && bytes[trim_end - 1] == b'\r' {
            trim_end -= 1;
        }
        let mut backslashes = 0usize;
        let mut back_idx = trim_end;
        while back_idx > line_start && bytes[back_idx - 1] == b'\\' {
            backslashes += 1;
            back_idx -= 1;
        }
        let is_even = backslashes.is_multiple_of(2);
        if !found_nl {
            return if is_even {
                CommentEnd::EofEven
            } else {
                CommentEnd::EofOdd
            };
        }
        pos = cursor + 1;
        if is_even {
            return CommentEnd::ClosedAt(pos);
        }
        if pos >= bytes.len() {
            return CommentEnd::EofEven;
        }
    }
}

fn check_unsupported_module_header(tokens: &[Token<&str>]) -> Result<(), ExprRewriteError> {
    if let Field::Present(Token(head, _)) = first_vec(tokens)
        && matches!(*head, "module" | "import" | "include")
    {
        return Err(ExprRewriteError::new(
            "helper.expr.module",
            format!("jq module directive '{head}' is not portable"),
        ));
    }
    Ok(())
}

struct RewriteState<'a> {
    source: &'a str,
    bound: Vec<&'a str>,
    edits: Vec<(Range<usize>, String)>,
}

fn walk_term<'a>(
    term: &Term<&'a str>,
    state: &mut RewriteState<'a>,
) -> Result<(), ExprRewriteError> {
    match term {
        Term::Id | Term::Recurse | Term::Num(_) | Term::Break(_) => Ok(()),
        Term::Var(var_str) => rewrite_var_ref(var_str, false, state),
        Term::Str(_, parts) => {
            for part in parts {
                if let StrPart::Term(inner) = part {
                    walk_term(inner, state)?;
                }
            }
            Ok(())
        }
        Term::Arr(opt_inner) => {
            for inner in opt_inner.iter() {
                walk_term(inner, state)?;
            }
            Ok(())
        }
        Term::Obj(entries) => walk_obj_entries(entries, state),
        Term::Neg(inner) | Term::Label(_, inner) => walk_term(inner, state),
        Term::BinOp(lhs, op, rhs) => walk_binop(lhs, op, rhs, state),
        Term::Fold(kind, xs, pat, args) => walk_fold(kind, xs, pat, args, state),
        Term::TryCatch(body, catch) => {
            walk_term(body, state)?;
            for c in catch.iter() {
                walk_term(c, state)?;
            }
            Ok(())
        }
        Term::IfThenElse(branches, else_arm) => {
            for (cond, then_t) in branches {
                walk_term(cond, state)?;
                walk_term(then_t, state)?;
            }
            for e in else_arm.iter() {
                walk_term(e, state)?;
            }
            Ok(())
        }
        Term::Def(defs, body) => {
            for def in defs {
                let prev_len = state.bound.len();
                for arg in &def.args {
                    if arg.starts_with('$') {
                        state.bound.push(arg);
                    }
                }
                walk_term(&def.body, state)?;
                state.bound.truncate(prev_len);
            }
            walk_term(body, state)
        }
        Term::Call(_, args) => {
            for arg in args {
                walk_term(arg, state)?;
            }
            Ok(())
        }
        Term::Path(base, path) => {
            walk_term(base, state)?;
            for (part, _) in &path.0 {
                match part {
                    Part::Index(idx_t) => walk_term(idx_t, state)?,
                    Part::Range(from_t, to_t) => {
                        for t in from_t.iter() {
                            walk_term(t, state)?;
                        }
                        for t in to_t.iter() {
                            walk_term(t, state)?;
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

fn walk_obj_entries<'a>(
    entries: &[(Term<&'a str>, Option<Term<&'a str>>)],
    state: &mut RewriteState<'a>,
) -> Result<(), ExprRewriteError> {
    for (key, val) in entries {
        match (key, val) {
            (Term::Var(var_str), None) => {
                rewrite_var_ref(var_str, true, state)?;
            }
            (k, Some(v)) => {
                walk_term(k, state)?;
                walk_term(v, state)?;
            }
            (k, None) => {
                walk_term(k, state)?;
            }
        }
    }
    Ok(())
}

fn walk_binop<'a>(
    lhs: &Term<&'a str>,
    op: &BinaryOp<&'a str>,
    rhs: &Term<&'a str>,
    state: &mut RewriteState<'a>,
) -> Result<(), ExprRewriteError> {
    walk_term(lhs, state)?;
    match op {
        BinaryOp::Pipe(Some(pat)) => {
            walk_pattern_keys(pat, state)?;
            let prev_len = state.bound.len();
            collect_pattern_vars(pat, &mut state.bound);
            walk_term(rhs, state)?;
            state.bound.truncate(prev_len);
            Ok(())
        }
        BinaryOp::Pipe(None)
        | BinaryOp::Comma
        | BinaryOp::Alt
        | BinaryOp::Or
        | BinaryOp::And
        | BinaryOp::Math(_)
        | BinaryOp::Cmp(_)
        | BinaryOp::Assign
        | BinaryOp::Update
        | BinaryOp::UpdateMath(_)
        | BinaryOp::UpdateAlt => walk_term(rhs, state),
    }
}

fn walk_fold<'a>(
    kind: &str,
    xs: &Term<&'a str>,
    pat: &Pattern<&'a str>,
    args: &[Term<&'a str>],
    state: &mut RewriteState<'a>,
) -> Result<(), ExprRewriteError> {
    let valid_arity = (kind == "reduce" && args.len() == 2)
        || (kind == "foreach" && (args.len() == 2 || args.len() == 3));
    if !valid_arity {
        return Err(ExprRewriteError::new(
            "helper.expr.syntax",
            format!("invalid '{kind}' arity ({}) in jq expression", args.len()),
        ));
    }
    walk_term(xs, state)?;
    walk_pattern_keys(pat, state)?;
    walk_term(&args[0], state)?;
    let prev_len = state.bound.len();
    collect_pattern_vars(pat, &mut state.bound);
    for arg in &args[1..] {
        walk_term(arg, state)?;
    }
    state.bound.truncate(prev_len);
    Ok(())
}

fn walk_pattern_keys<'a>(
    pat: &Pattern<&'a str>,
    state: &mut RewriteState<'a>,
) -> Result<(), ExprRewriteError> {
    match pat {
        Pattern::Var(_) => Ok(()),
        Pattern::Arr(items) => {
            for item in items {
                walk_pattern_keys(item, state)?;
            }
            Ok(())
        }
        Pattern::Obj(entries) => {
            for (k, sub) in entries {
                walk_term(k, state)?;
                walk_pattern_keys(sub, state)?;
            }
            Ok(())
        }
    }
}

fn collect_pattern_vars<'a>(pat: &Pattern<&'a str>, out: &mut Vec<&'a str>) {
    match pat {
        Pattern::Var(v) => out.push(v),
        Pattern::Arr(items) => {
            for item in items {
                collect_pattern_vars(item, out);
            }
        }
        Pattern::Obj(entries) => {
            for (_, sub) in entries {
                collect_pattern_vars(sub, out);
            }
        }
    }
}

fn rewrite_var_ref<'a>(
    var_str: &'a str,
    obj_shorthand: bool,
    state: &mut RewriteState<'a>,
) -> Result<(), ExprRewriteError> {
    if state.bound.contains(&var_str) || var_str == "$__loc__" {
        return Ok(());
    }
    if var_str.contains("::") {
        return Err(ExprRewriteError::new(
            "helper.expr.module",
            format!("module-qualified jq variable '{var_str}' is not portable"),
        ));
    }
    let ident = match var_str.strip_prefix('$') {
        Some(rest) => rest,
        None => {
            return Err(ExprRewriteError::new(
                "helper.expr.syntax",
                format!("malformed jq variable token '{var_str}'"),
            ));
        }
    };
    if ident.starts_with("__ow_") {
        return Err(ExprRewriteError::new(
            "helper.expr.reserved_name",
            format!("variable '{var_str}' uses reserved internal prefix '__ow_'"),
        ));
    }
    let lookup_expr = if ident == "locals" {
        "($context | with_entries(select(.key | startswith(\"__ow_\") | not)))".to_owned()
    } else {
        let key_json = json_str(ident);
        format!(
            "($context | if has({key_json}) then .[{key_json}] else error(\"undefined variable ${ident}\") end)"
        )
    };
    let replacement = if obj_shorthand {
        let key_json = json_str(ident);
        format!("{key_json}: {lookup_expr}")
    } else {
        lookup_expr
    };
    let range = span(state.source, var_str);
    state.edits.push((range, replacement));
    Ok(())
}

fn apply_edits(
    source: &str,
    mut edits: Vec<(Range<usize>, String)>,
) -> Result<String, ExprRewriteError> {
    if edits.is_empty() {
        return Ok(source.to_owned());
    }
    edits.sort_by_key(|edit| edit.0.start);
    let mut out = String::with_capacity(source.len());
    let mut cursor = 0usize;
    for (range, replacement) in edits {
        if range.start < cursor || range.end > source.len() {
            return Err(ExprRewriteError::new(
                "helper.expr.syntax",
                "overlapping or out-of-bounds rewrite span in jq expression",
            ));
        }
        out.push_str(&source[cursor..range.start]);
        out.push_str(&replacement);
        cursor = range.end;
    }
    out.push_str(&source[cursor..]);
    Ok(out)
}

pub fn build_value_eval_task(value: &Value) -> Result<Map<String, Value>, ExprRewriteError> {
    let rewritten = rewrite_value_template_to_context(value)?;
    let mut set_obj = Map::new();
    set_obj.insert("__v".to_owned(), rewritten);
    let mut output = Map::new();
    output.insert("as".to_owned(), Value::String("${ .__v }".to_owned()));
    let mut task = Map::new();
    task.insert("set".to_owned(), Value::Object(set_obj));
    task.insert("output".to_owned(), Value::Object(output));
    Ok(task)
}

pub fn build_export_only_task(export_as_expr: &str) -> Map<String, Value> {
    let mut export = Map::new();
    export.insert("as".to_owned(), Value::String(export_as_expr.to_owned()));
    let mut task = Map::new();
    task.insert("set".to_owned(), Value::String("${ . }".to_owned()));
    task.insert("export".to_owned(), Value::Object(export));
    task
}

pub fn attach_bind_as(task: &mut Map<String, Value>, bind_as: &[String]) {
    if let Field::Present(name) = first_vec(bind_as) {
        let key_json = json_str(name);
        let mut export = Map::new();
        export.insert(
            "as".to_owned(),
            Value::String(format!("${{ $context + {{ {key_json}: . }} }}")),
        );
        task.insert("export".to_owned(), Value::Object(export));
    }
}

pub fn attach_loop_guard(task: &mut Map<String, Value>, loop_id: &Field<usize>) {
    if let Field::Present(lid) = loop_id {
        task.insert(
            "if".to_owned(),
            Value::String(format!(
                "${{ ($context.__ow_skp_{lid} != true) and ($context.__ow_brk_{lid} != true) }}"
            )),
        );
    }
}

pub fn build_raise_validation_task(name: &str, detail: &str) -> Value {
    named_task_obj(name, build_raise_validation_body(detail))
}

pub fn build_raise_validation_body(detail: &str) -> Map<String, Value> {
    let mut err = Map::new();
    err.insert(
        "type".to_owned(),
        Value::String(ERROR_TYPE_VALIDATION.to_owned()),
    );
    err.insert("status".to_owned(), Value::from(STATUS_BAD_REQUEST));
    err.insert(
        "title".to_owned(),
        Value::String("Validation Error".to_owned()),
    );
    err.insert("detail".to_owned(), Value::String(detail.to_owned()));
    let mut raise = Map::new();
    raise.insert("error".to_owned(), Value::Object(err));
    let mut task = Map::new();
    task.insert("raise".to_owned(), Value::Object(raise));
    task
}

pub fn wrap_jq_cardinality(expr: &str) -> String {
    let safe = close_trailing_jq_comment(expr);
    format!("([ ({safe}) ] | if length == 0 then null elif length == 1 then .[0] else . end)")
}

pub fn build_tag_extract_jq(tag_field: &[String]) -> String {
    let helpers = "def __ow_norm: if type == \"object\" then to_entries | sort_by(.key) | map(.value |= __ow_norm) | from_entries elif type == \"array\" then map(__ow_norm) else . end; def __ow_tag_str: if type == \"string\" then . else (__ow_norm | tostring) end;";
    match first_vec(tag_field) {
        Field::Present(field) => {
            let fj = json_str(field);
            let missing_msg = json_str(&format!("discriminant object missing tag field '{field}'"));
            let expected_prefix = json_str(&format!(
                "expected tagged object with field '{field}', got "
            ));
            format!(
                "$__ow_m | ({helpers} if type != \"object\" then {{ ok: false, error: ({expected_prefix} + (__ow_norm | tojson)) }} elif has({fj}) then {{ ok: true, tag: (.[{fj}] | __ow_tag_str) }} else {{ ok: false, error: {missing_msg} }} end)"
            )
        }
        Field::Absent => {
            let missing_msg = json_str("discriminant object missing default tag field 'kind'");
            format!(
                "$__ow_m | ({helpers} if type == \"string\" then {{ ok: true, tag: . }} elif type == \"object\" then (if has(\"kind\") then {{ ok: true, tag: (.kind | __ow_tag_str) }} else {{ ok: false, error: {missing_msg} }} end) else {{ ok: true, tag: __ow_tag_str }} end)"
            )
        }
    }
}

pub fn named_task_obj(name: &str, body: Map<String, Value>) -> Value {
    let mut entry = Map::new();
    entry.insert(name.to_owned(), Value::Object(body));
    Value::Object(entry)
}

pub fn json_str(text: &str) -> String {
    match serde_json::to_string(text) {
        Ok(s) => s,
        Err(err) => panic!("string JSON serialization cannot fail: {err}"),
    }
}
