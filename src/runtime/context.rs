use crate::clock::{duration_from_parts, parse_iso8601_duration};
use crate::config::{Field, FieldSlot, inspect_slot, lookup_btree, lookup_json_key};
use crate::error::WorkflowError;
use crate::events::{
    CloudEvent, build_task_lifecycle_event, build_workflow_lifecycle_event,
    build_workflow_started_data,
};
use crate::expression::{
    EvalScope, evaluate_expression_field, evaluate_string_template, evaluate_value_template,
    expand_uri_template, value_to_display_string,
};
use crate::model::{
    AuthPolicyRef, AuthenticationPolicy, BasicAuth, BearerAuth, DigestAuth, DurationSpec, Endpoint,
    ExternalResource, OAuth2Auth, OAuth2Config, SchemaSource, SchemaSpec, Task, TimeoutRef,
    Workflow,
};
use crate::runtime::state::{ControlState, ExecutionControl, StatusPhase, WorkflowEngine};
use crate::runtime::trace::SharedTrace;
use crate::schema::validate_against_schema_doc;
use crate::transport::{
    AuthSecretStore, ResolvedAuth, fetch_external_bytes, resolve_authentication,
};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;
use tokio::sync::watch;
use uuid::Uuid;

pub struct ExecState {
    pub workflow: Workflow,
    pub workflow_id: String,
    pub instance_name: String,
    pub started_at: DateTime<Utc>,
    pub raw_workflow_input: Value,
    pub context: Value,
    pub extra_vars: BTreeMap<String, Value>,
    pub trace: SharedTrace,
    pub branch_label: Option<String>,
    pub progress: crate::progress::Progress,
    pub iteration: Option<usize>,
    pub current_attempt: u64,
    pub in_extension: bool,
    pub step_count: usize,
    pub subflow_depth: usize,
    pub control: ExecutionControl,
}

impl ExecState {
    pub fn new(
        workflow: Workflow,
        raw_input: Value,
        started_at: DateTime<Utc>,
        subflow_depth: usize,
        mut control: ExecutionControl,
    ) -> Self {
        let workflow_id = Uuid::new_v4().to_string();
        let progress = match &control.observer {
            Some(observer) => crate::progress::Progress::new(
                observer.clone(),
                workflow_id.clone(),
                control.parent_execution_id.replace(workflow_id.clone()),
            ),
            None => crate::progress::Progress::default(),
        };
        let instance_name = format!(
            "{}-{}.{}",
            workflow.document.name, workflow_id, workflow.document.namespace
        );
        Self {
            workflow,
            workflow_id,
            instance_name,
            started_at,
            raw_workflow_input: raw_input.clone(),
            context: raw_input,
            extra_vars: BTreeMap::new(),
            trace: SharedTrace::new(),
            branch_label: None,
            progress,
            iteration: None,
            current_attempt: 1,
            in_extension: false,
            step_count: 0,
            subflow_depth,
            control,
        }
    }

    pub fn fork_child(&self, branch_name: String) -> Self {
        Self {
            workflow: self.workflow.clone(),
            workflow_id: self.workflow_id.clone(),
            instance_name: self.instance_name.clone(),
            started_at: self.started_at,
            raw_workflow_input: self.raw_workflow_input.clone(),
            context: self.context.clone(),
            extra_vars: self.extra_vars.clone(),
            trace: self.trace.clone(),
            branch_label: Some(branch_name),
            progress: self.progress.clone(),
            iteration: self.iteration,
            current_attempt: self.current_attempt,
            in_extension: self.in_extension,
            step_count: self.step_count,
            subflow_depth: self.subflow_depth,
            control: self.control.clone(),
        }
    }

    pub fn record_task_transition(
        &self,
        task_name: &str,
        pointer: &str,
        status: StatusPhase,
        engine: &WorkflowEngine,
    ) {
        let branch = FieldSlot {
            inner: self.branch_label.clone(),
        };
        let branch_field = match inspect_slot(&branch) {
            Field::Present(b) => Field::Present(b.clone()),
            Field::Absent => Field::Absent,
        };
        self.trace.record_task_transition(
            &self.workflow_id,
            task_name,
            pointer,
            branch_field,
            self.current_attempt,
            status,
            engine.clock.now(),
        );
    }

    pub fn next_step(&mut self, max_steps: usize) -> Result<(), WorkflowError> {
        self.step_count = self
            .step_count
            .checked_add(1)
            .ok_or_else(|| WorkflowError::runtime("workflow step count overflow"))?;
        if self.step_count > max_steps {
            return Err(WorkflowError::runtime(format!(
                "workflow exceeded maximum step limit ({max_steps})"
            )));
        }
        Ok(())
    }

    pub async fn check_control(&mut self, engine: &WorkflowEngine) -> Result<(), WorkflowError> {
        let mut rx = self.control.subscribe();
        let mut was_suspended = false;
        loop {
            let current = *rx.borrow_and_update();
            match current {
                ControlState::Active => {
                    if was_suspended {
                        self.emit_wf_resumed(engine);
                    }
                    return Ok(());
                }
                ControlState::Cancelled => {
                    self.emit_wf_cancelled(engine);
                    return Err(WorkflowError::runtime("workflow execution cancelled"));
                }
                ControlState::Suspended => {
                    if !was_suspended {
                        was_suspended = true;
                        self.emit_wf_suspended(engine);
                    }
                    match rx.changed().await {
                        Ok(()) => {}
                        Err(err) => {
                            tracing::warn!(error = %err, "control channel closed while suspended");
                            return Err(WorkflowError::runtime("workflow control channel closed"));
                        }
                    }
                }
            }
        }
    }

    pub fn cancel_watch(&self) -> watch::Receiver<ControlState> {
        self.control.subscribe()
    }

    pub fn emit_wf_cancelled_if_absent(&mut self, engine: &WorkflowEngine) {
        let already_emitted = self
            .trace
            .snapshot()
            .lifecycle_events
            .iter()
            .any(|e| e.event_type.ends_with(".workflow.cancelled.v1"));
        if !already_emitted {
            self.emit_wf_cancelled(engine);
        }
    }

    pub fn build_base_scope(&self, engine: &WorkflowEngine) -> EvalScope {
        let mut scope = EvalScope::new(self.workflow.evaluate.mode.clone())
            .with_var("workflow", self.workflow_descriptor())
            .with_var("runtime", runtime_descriptor_value(engine));
        let mut declared = HashSet::new();
        let mut resolved = Map::new();
        for name in &self.workflow.r#use.secrets {
            declared.insert(name.clone());
            if let Field::Present(val) = lookup_json_key(&engine.secrets, name) {
                resolved.insert(name.clone(), val.clone());
            }
        }
        scope = scope.with_secrets(declared, resolved);
        for (k, v) in &self.extra_vars {
            scope.insert_var(k.clone(), v.clone());
        }
        scope
    }

    pub fn scope_with_context(&self, engine: &WorkflowEngine) -> EvalScope {
        self.build_base_scope(engine)
            .with_var("context", self.context.clone())
    }

    pub fn workflow_descriptor(&self) -> Value {
        let mut map = Map::new();
        map.insert("id".to_owned(), Value::String(self.workflow_id.clone()));
        map.insert(
            "definition".to_owned(),
            self.workflow.raw_definition.clone(),
        );
        map.insert("input".to_owned(), self.raw_workflow_input.clone());
        map.insert("startedAt".to_owned(), datetime_descriptor(self.started_at));
        Value::Object(map)
    }

    pub fn emit_wf_started(&mut self, engine: &WorkflowEngine) {
        let now = engine.clock.now();
        let data = build_workflow_started_data(&self.workflow.workflow_ref(), now);
        self.publish_wf_event(engine, "started", now, data, StatusPhase::Running);
    }

    pub fn emit_wf_suspended(&mut self, engine: &WorkflowEngine) {
        let now = engine.clock.now();
        let mut data = Map::new();
        data.insert("suspendedAt".to_owned(), Value::String(now.to_rfc3339()));
        self.publish_wf_event(engine, "suspended", now, data, StatusPhase::Suspended);
    }

    pub fn emit_wf_resumed(&mut self, engine: &WorkflowEngine) {
        let now = engine.clock.now();
        let mut data = Map::new();
        data.insert("resumedAt".to_owned(), Value::String(now.to_rfc3339()));
        self.publish_wf_event(engine, "resumed", now, data, StatusPhase::Running);
    }

    pub fn emit_wf_cancelled(&mut self, engine: &WorkflowEngine) {
        let now = engine.clock.now();
        let mut data = Map::new();
        data.insert("cancelledAt".to_owned(), Value::String(now.to_rfc3339()));
        self.publish_wf_event(engine, "cancelled", now, data, StatusPhase::Cancelled);
    }

    pub fn emit_wf_completed(&mut self, engine: &WorkflowEngine) {
        let now = engine.clock.now();
        let mut data = Map::new();
        data.insert("completedAt".to_owned(), Value::String(now.to_rfc3339()));
        self.publish_wf_event(engine, "completed", now, data, StatusPhase::Completed);
    }

    pub fn emit_wf_faulted(&mut self, engine: &WorkflowEngine, error: &WorkflowError) {
        let now = engine.clock.now();
        let mut data = Map::new();
        data.insert("faultedAt".to_owned(), Value::String(now.to_rfc3339()));
        data.insert("error".to_owned(), error.to_json_value());
        self.publish_wf_event(engine, "faulted", now, data, StatusPhase::Faulted);
    }

    pub fn emit_wf_correlation_started(&mut self, engine: &WorkflowEngine) {
        let now = engine.clock.now();
        let mut data = Map::new();
        data.insert("startedAt".to_owned(), Value::String(now.to_rfc3339()));
        for prefix in engine.lifecycle_namespace.prefixes() {
            let ev = build_workflow_lifecycle_event(
                prefix,
                "correlation-started",
                &self.instance_name,
                now,
                data.clone(),
            );
            self.record_lifecycle_event(engine, ev);
        }
    }

    pub fn emit_wf_correlation_completed(
        &mut self,
        engine: &WorkflowEngine,
        keys: &BTreeMap<String, Value>,
    ) {
        let now = engine.clock.now();
        let mut data = Map::new();
        data.insert("completedAt".to_owned(), Value::String(now.to_rfc3339()));
        if !keys.is_empty() {
            let mut key_map = Map::new();
            for (k, v) in keys {
                key_map.insert(k.clone(), v.clone());
            }
            data.insert("correlationKeys".to_owned(), Value::Object(key_map));
        }
        for prefix in engine.lifecycle_namespace.prefixes() {
            let ev = build_workflow_lifecycle_event(
                prefix,
                "correlation-completed",
                &self.instance_name,
                now,
                data.clone(),
            );
            self.record_lifecycle_event(engine, ev);
        }
    }

    fn publish_wf_event(
        &mut self,
        engine: &WorkflowEngine,
        suffix: &str,
        now: DateTime<Utc>,
        data: Map<String, Value>,
        phase: StatusPhase,
    ) {
        for prefix in engine.lifecycle_namespace.prefixes() {
            let ev = build_workflow_lifecycle_event(
                prefix,
                suffix,
                &self.instance_name,
                now,
                data.clone(),
            );
            self.record_lifecycle_event(engine, ev);
            if engine.emit_status_changed {
                let mut status_data = Map::new();
                status_data.insert("updatedAt".to_owned(), Value::String(now.to_rfc3339()));
                status_data.insert(
                    "status".to_owned(),
                    Value::String(phase.as_str().to_owned()),
                );
                let sc = build_workflow_lifecycle_event(
                    prefix,
                    "status-changed",
                    &self.instance_name,
                    now,
                    status_data,
                );
                self.record_lifecycle_event(engine, sc);
            }
        }
    }

    pub fn emit_task_event(
        &mut self,
        engine: &WorkflowEngine,
        pointer: &str,
        suffix: &str,
        time_field: &str,
        extra: Map<String, Value>,
        phase: StatusPhase,
    ) {
        let now = engine.clock.now();
        let mut data = extra;
        data.insert(time_field.to_owned(), Value::String(now.to_rfc3339()));
        for prefix in engine.lifecycle_namespace.prefixes() {
            let ev = build_task_lifecycle_event(
                prefix,
                suffix,
                &self.instance_name,
                pointer,
                now,
                data.clone(),
            );
            self.record_lifecycle_event(engine, ev);
            if engine.emit_status_changed {
                let mut status_data = Map::new();
                status_data.insert("updatedAt".to_owned(), Value::String(now.to_rfc3339()));
                status_data.insert(
                    "status".to_owned(),
                    Value::String(phase.as_str().to_owned()),
                );
                let sc = build_task_lifecycle_event(
                    prefix,
                    "status-changed",
                    &self.instance_name,
                    pointer,
                    now,
                    status_data,
                );
                self.record_lifecycle_event(engine, sc);
            }
        }
    }

    fn record_lifecycle_event(&mut self, engine: &WorkflowEngine, event: CloudEvent) {
        self.trace.record_lifecycle_event(event.clone());
        engine.event_bus.publish(event);
    }
}

pub fn resolve_workflow_timeout(
    state: &ExecState,
    input: &Value,
    scope: &EvalScope,
) -> Result<Field<Duration>, WorkflowError> {
    let slot = FieldSlot {
        inner: state.workflow.timeout.clone(),
    };
    match inspect_slot(&slot) {
        Field::Present(timeout_ref) => {
            let dur = resolve_timeout_ref(timeout_ref, &state.workflow, input, scope)?;
            Ok(Field::Present(dur))
        }
        Field::Absent => Ok(Field::Absent),
    }
}

pub async fn wait_until_cancelled(rx: &mut watch::Receiver<ControlState>) {
    loop {
        if *rx.borrow_and_update() == ControlState::Cancelled {
            return;
        }
        match rx.changed().await {
            Ok(()) => {}
            Err(err) => {
                tracing::warn!(error = %err, "control watch closed while active");
                std::future::pending::<()>().await;
            }
        }
    }
}

pub fn runtime_descriptor_value(engine: &WorkflowEngine) -> Value {
    let mut map = Map::new();
    map.insert(
        "name".to_owned(),
        Value::String(engine.runtime_descriptor.name.clone()),
    );
    map.insert(
        "version".to_owned(),
        Value::String(engine.runtime_descriptor.version.clone()),
    );
    map.insert(
        "metadata".to_owned(),
        Value::Object(engine.runtime_descriptor.metadata.clone()),
    );
    Value::Object(map)
}

pub fn datetime_descriptor(dt: DateTime<Utc>) -> Value {
    let mut epoch = Map::new();
    epoch.insert("seconds".to_owned(), Value::from(dt.timestamp()));
    epoch.insert(
        "milliseconds".to_owned(),
        Value::from(dt.timestamp_millis()),
    );
    let mut map = Map::new();
    map.insert("iso8601".to_owned(), Value::String(dt.to_rfc3339()));
    map.insert("epoch".to_owned(), Value::Object(epoch));
    Value::Object(map)
}

pub fn task_descriptor(
    name: &str,
    pointer: &str,
    task: &Task,
    raw_input: &Value,
    raw_output: Field<&Value>,
    started_at: DateTime<Utc>,
) -> Value {
    let mut map = Map::new();
    map.insert("name".to_owned(), Value::String(name.to_owned()));
    map.insert("reference".to_owned(), Value::String(pointer.to_owned()));
    map.insert("definition".to_owned(), task.raw_definition.clone());
    map.insert("input".to_owned(), raw_input.clone());
    match raw_output {
        Field::Present(out) => {
            map.insert("output".to_owned(), out.clone());
        }
        Field::Absent => {}
    }
    map.insert("startedAt".to_owned(), datetime_descriptor(started_at));
    Value::Object(map)
}

pub fn escape_pointer_segment(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

pub fn task_pointer(prefix: &str, index: usize, name: &str) -> String {
    format!("{prefix}/{index}/{}", escape_pointer_segment(name))
}

pub fn resolve_duration_spec(
    spec: &DurationSpec,
    input: &Value,
    scope: &EvalScope,
) -> Result<Duration, WorkflowError> {
    match spec {
        DurationSpec::Inline(parts) => duration_from_parts(parts),
        DurationSpec::Iso8601(raw) => parse_iso8601_duration(raw),
        DurationSpec::Expression(expr) => {
            let val = evaluate_expression_field(expr, input, scope)?;
            match val {
                Value::String(text) => parse_iso8601_duration(&text),
                other => Err(WorkflowError::expression(format!(
                    "duration expression must evaluate to ISO 8601 string, got {other}"
                ))),
            }
        }
    }
}

pub fn resolve_timeout_ref(
    timeout_ref: &TimeoutRef,
    workflow: &Workflow,
    input: &Value,
    scope: &EvalScope,
) -> Result<Duration, WorkflowError> {
    match timeout_ref {
        TimeoutRef::Inline(spec) => resolve_duration_spec(&spec.after, input, scope),
        TimeoutRef::Named(name) => match lookup_btree(&workflow.r#use.timeouts, name) {
            Field::Present(spec) => resolve_duration_spec(&spec.after, input, scope),
            Field::Absent => Err(WorkflowError::configuration(format!(
                "unknown timeout '{name}'"
            ))),
        },
    }
}

pub async fn prepare_task_input(
    task: &Task,
    raw_input: &Value,
    pre_scope: &EvalScope,
    state: &ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let mut transformed_input = raw_input.clone();
    for spec in task.base.input.iter() {
        for schema in spec.schema.iter() {
            validate_schema(schema, raw_input, state, engine, raw_input, pre_scope).await?;
        }
        for from_expr in spec.from.iter() {
            transformed_input = apply_data_transform(from_expr, raw_input, pre_scope)?;
        }
    }
    Ok(transformed_input)
}

pub async fn finalize_task_output_and_export(
    task: &Task,
    raw_output: Value,
    output_scope: EvalScope,
    state: &mut ExecState,
    engine: &WorkflowEngine,
) -> Result<Value, WorkflowError> {
    let mut transformed_output = raw_output;
    for spec in task.base.output.iter() {
        for as_expr in spec.r#as.iter() {
            transformed_output = apply_data_transform(as_expr, &transformed_output, &output_scope)?;
        }
        for schema in spec.schema.iter() {
            validate_schema(
                schema,
                &transformed_output,
                state,
                engine,
                &transformed_output,
                &output_scope,
            )
            .await?;
        }
    }
    let export_scope = output_scope.with_var("output", transformed_output.clone());
    for spec in task.base.export.iter() {
        let as_slot = FieldSlot {
            inner: spec.r#as.clone(),
        };
        let new_ctx = match inspect_slot(&as_slot) {
            Field::Present(as_expr) => {
                apply_data_transform(as_expr, &transformed_output, &export_scope)?
            }
            Field::Absent => state.context.clone(),
        };
        for schema in spec.schema.iter() {
            validate_schema(
                schema,
                &new_ctx,
                state,
                engine,
                &transformed_output,
                &export_scope,
            )
            .await?;
        }
        state.context = new_ctx;
    }
    Ok(transformed_output)
}

pub fn apply_data_transform(
    transform: &Value,
    input: &Value,
    scope: &EvalScope,
) -> Result<Value, WorkflowError> {
    match transform {
        Value::String(expr) => evaluate_expression_field(expr, input, scope),
        Value::Object(_) => evaluate_value_template(transform, input, scope),
        other => Ok(other.clone()),
    }
}

pub async fn validate_schema(
    spec: &SchemaSpec,
    instance: &Value,
    state: &ExecState,
    engine: &WorkflowEngine,
    input: &Value,
    scope: &EvalScope,
) -> Result<(), WorkflowError> {
    match &spec.source {
        SchemaSource::Inline(doc) => validate_against_schema_doc(spec, doc, instance),
        SchemaSource::External(res) => {
            let bytes = fetch_resource_bytes(res, state, engine, input, scope).await?;
            let doc: Value = match serde_json::from_slice(&bytes) {
                Ok(v) => v,
                Err(json_err) => serde_yaml_ng::from_slice(&bytes).map_err(|yaml_err| {
                    WorkflowError::validation(format!(
                        "failed to parse external schema (json: {json_err}; yaml: {yaml_err})"
                    ))
                })?,
            };
            validate_against_schema_doc(spec, &doc, instance)
        }
    }
}

pub async fn resolve_endpoint_and_auth(
    endpoint: &Endpoint,
    state: &ExecState,
    engine: &WorkflowEngine,
    input: &Value,
    scope: &EvalScope,
    method: &str,
) -> Result<(String, Field<ResolvedAuth>), WorkflowError> {
    match endpoint {
        Endpoint::Uri(raw_uri) => {
            let uri = expand_uri_template(raw_uri, input, scope)?;
            Ok((uri, Field::Absent))
        }
        Endpoint::Config(cfg) => {
            let uri = expand_uri_template(&cfg.uri, input, scope)?;
            let auth_slot = FieldSlot {
                inner: cfg.authentication.clone(),
            };
            let auth = match inspect_slot(&auth_slot) {
                Field::Present(auth_ref) => {
                    let resolved =
                        resolve_auth_ref(auth_ref, state, engine, input, scope, method, &uri)
                            .await?;
                    Field::Present(resolved)
                }
                Field::Absent => Field::Absent,
            };
            Ok((uri, auth))
        }
    }
}

pub async fn resolve_auth_ref(
    auth_ref: &AuthPolicyRef,
    state: &ExecState,
    engine: &WorkflowEngine,
    input: &Value,
    scope: &EvalScope,
    method: &str,
    uri: &str,
) -> Result<ResolvedAuth, WorkflowError> {
    let raw_policy = match auth_ref {
        AuthPolicyRef::Use(name) => match lookup_btree(&state.workflow.r#use.authentications, name)
        {
            Field::Present(policy) => policy.clone(),
            Field::Absent => {
                return Err(WorkflowError::configuration(format!(
                    "unknown authentication policy '{name}'"
                )));
            }
        },
        AuthPolicyRef::Inline(policy) => (**policy).clone(),
    };
    let evaluated = evaluate_auth_policy(&raw_policy, input, scope)?;
    let store = AuthSecretStore {
        declared: &state.workflow.r#use.secrets,
        values: &engine.secrets,
    };
    resolve_authentication(&evaluated, &store, engine.http.as_ref(), method, uri).await
}

pub async fn fetch_resource_bytes(
    resource: &ExternalResource,
    state: &ExecState,
    engine: &WorkflowEngine,
    input: &Value,
    scope: &EvalScope,
) -> Result<Vec<u8>, WorkflowError> {
    let (uri, auth) =
        resolve_endpoint_and_auth(&resource.endpoint, state, engine, input, scope, "GET").await?;
    let auth_ref = match &auth {
        Field::Present(a) => Field::Present(a),
        Field::Absent => Field::Absent,
    };
    fetch_external_bytes(&uri, auth_ref, engine.http.as_ref()).await
}

fn evaluate_auth_policy(
    policy: &AuthenticationPolicy,
    input: &Value,
    scope: &EvalScope,
) -> Result<AuthenticationPolicy, WorkflowError> {
    match policy {
        AuthenticationPolicy::Basic(BasicAuth::Inline { username, password }) => {
            Ok(AuthenticationPolicy::Basic(BasicAuth::Inline {
                username: eval_str(username, input, scope)?,
                password: eval_str(password, input, scope)?,
            }))
        }
        AuthenticationPolicy::Bearer(BearerAuth::Inline { token }) => {
            Ok(AuthenticationPolicy::Bearer(BearerAuth::Inline {
                token: eval_str(token, input, scope)?,
            }))
        }
        AuthenticationPolicy::Digest(DigestAuth::Inline { username, password }) => {
            Ok(AuthenticationPolicy::Digest(DigestAuth::Inline {
                username: eval_str(username, input, scope)?,
                password: eval_str(password, input, scope)?,
            }))
        }
        AuthenticationPolicy::OAuth2(OAuth2Auth::Inline(cfg)) => Ok(AuthenticationPolicy::OAuth2(
            OAuth2Auth::Inline(Box::new(eval_oauth2(cfg, input, scope)?)),
        )),
        AuthenticationPolicy::Oidc(OAuth2Auth::Inline(cfg)) => Ok(AuthenticationPolicy::Oidc(
            OAuth2Auth::Inline(Box::new(eval_oauth2(cfg, input, scope)?)),
        )),
        other => Ok(other.clone()),
    }
}

fn eval_oauth2(
    cfg: &OAuth2Config,
    input: &Value,
    scope: &EvalScope,
) -> Result<OAuth2Config, WorkflowError> {
    let mut cloned = cfg.clone();
    cloned.authority = eval_str(&cfg.authority, input, scope)?;
    for client in cloned.client.iter_mut() {
        for id in client.id.iter_mut() {
            *id = eval_str(id, input, scope)?;
        }
        for secret in client.secret.iter_mut() {
            *secret = eval_str(secret, input, scope)?;
        }
    }
    Ok(cloned)
}

fn eval_str(raw: &str, input: &Value, scope: &EvalScope) -> Result<String, WorkflowError> {
    let val = evaluate_string_template(raw, input, scope)?;
    Ok(value_to_display_string(&val))
}
