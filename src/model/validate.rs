use crate::error::RuntimeError;
use crate::model::common::{
    AuthPolicyRef, AuthenticationPolicy, DurationSpec, Endpoint, ErrorDefinition, FlowDirective,
    OAuth2Auth, TimeoutRef,
};
use crate::model::event::{McpTransportKind, Schedule};
use crate::model::task::{
    A2aCall, AsyncApiCall, CallTarget, ContainerCleanup, McpCall, NamedTask, RaiseError, RetryRef,
    RunTarget, ScriptSource, SwitchTask, Task, TaskKind, TryTask,
};
use crate::model::workflow::{UseComponents, Workflow};
use regex::Regex;
use semver::Version;
use std::collections::HashSet;

pub fn validate_workflow(workflow: &Workflow) -> Result<(), RuntimeError> {
    validate_document(workflow)?;
    validate_evaluate(workflow)?;
    for timeout_ref in workflow.timeout.iter() {
        validate_timeout_ref(timeout_ref, &workflow.r#use, "$.timeout")?;
    }
    for schedule in workflow.schedule.iter() {
        validate_schedule(schedule)?;
    }
    if workflow.do_tasks.is_empty() {
        return Err(val_err("$.do", "workflow must define at least one task"));
    }
    validate_task_list(&workflow.do_tasks, &workflow.r#use, "$.do")?;
    for (name, auth) in &workflow.r#use.authentications {
        validate_auth_policy(auth, &format!("$.use.authentications.{name}"))?;
    }
    for (name, err_def) in &workflow.r#use.errors {
        validate_error_def(err_def, &format!("$.use.errors.{name}"))?;
    }
    for (name, func_task) in &workflow.r#use.functions {
        validate_single_task(
            func_task,
            &workflow.r#use,
            &HashSet::new(),
            &format!("$.use.functions.{name}"),
        )?;
    }
    for ext in &workflow.r#use.extensions {
        if !ext.extension.before.is_empty() {
            validate_task_list(
                &ext.extension.before,
                &workflow.r#use,
                &format!("$.use.extensions.{}.before", ext.name),
            )?;
        }
        if !ext.extension.after.is_empty() {
            validate_task_list(
                &ext.extension.after,
                &workflow.r#use,
                &format!("$.use.extensions.{}.after", ext.name),
            )?;
        }
    }
    Ok(())
}

fn val_err(path: &str, message: impl Into<String>) -> RuntimeError {
    RuntimeError::Validation {
        message: format!("{path}: {}", message.into()),
    }
}

fn validate_document(workflow: &Workflow) -> Result<(), RuntimeError> {
    let doc = &workflow.document;
    match Version::parse(&doc.dsl) {
        Ok(ver) => {
            if ver.major != 1 {
                return Err(val_err(
                    "$.document.dsl",
                    format!("unsupported DSL major version '{}'", doc.dsl),
                ));
            }
        }
        Err(err) => {
            return Err(val_err(
                "$.document.dsl",
                format!("invalid semver '{}': {err}", doc.dsl),
            ));
        }
    }
    match Version::parse(&doc.version) {
        Ok(_ver) => {}
        Err(err) => {
            return Err(val_err(
                "$.document.version",
                format!("invalid semver '{}': {err}", doc.version),
            ));
        }
    }
    validate_dns_label(&doc.namespace, "$.document.namespace")?;
    validate_dns_label(&doc.name, "$.document.name")?;
    Ok(())
}

fn validate_evaluate(workflow: &Workflow) -> Result<(), RuntimeError> {
    let lang = workflow.evaluate.language.trim();
    if !lang.eq_ignore_ascii_case("jq") {
        return Err(val_err(
            "$.evaluate.language",
            format!("unsupported expression language '{lang}' (only 'jq' is supported)"),
        ));
    }
    Ok(())
}

fn validate_dns_label(value: &str, path: &str) -> Result<(), RuntimeError> {
    let pattern = Regex::new(r"^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$")
        .map_err(|err| val_err(path, format!("regex error: {err}")))?;
    if !pattern.is_match(value) {
        return Err(val_err(path, format!("invalid identifier '{value}'")));
    }
    Ok(())
}

fn validate_schedule(schedule: &Schedule) -> Result<(), RuntimeError> {
    let has_every = schedule.every.iter().count() > 0;
    let has_cron = schedule.cron.iter().count() > 0;
    let has_after = schedule.after.iter().count() > 0;
    let has_on = schedule.on.iter().count() > 0;
    if !has_every && !has_cron && !has_after && !has_on {
        return Err(val_err(
            "$.schedule",
            "schedule requires at least one of every, cron, after, or on",
        ));
    }
    if schedule.read_explicit && !has_on {
        return Err(val_err(
            "$.schedule.read",
            "schedule.read cannot be set without schedule.on",
        ));
    }
    for dur in schedule.every.iter() {
        validate_duration(dur, "$.schedule.every")?;
    }
    for dur in schedule.after.iter() {
        validate_duration(dur, "$.schedule.after")?;
    }
    for expr in schedule.cron.iter() {
        match expr.parse::<croner::Cron>() {
            Ok(_cron) => {}
            Err(err) => {
                return Err(val_err(
                    "$.schedule.cron",
                    format!("invalid cron expression: {err}"),
                ));
            }
        }
    }
    Ok(())
}

fn validate_task_list(
    tasks: &[NamedTask],
    uses: &UseComponents,
    path: &str,
) -> Result<(), RuntimeError> {
    let mut siblings = HashSet::new();
    for item in tasks {
        if !siblings.insert(item.name.clone()) {
            return Err(val_err(
                path,
                format!("duplicate task name '{}'", item.name),
            ));
        }
    }
    for (idx, item) in tasks.iter().enumerate() {
        let task_path = format!("{path}[{idx}].{}", item.name);
        validate_single_task(&item.task, uses, &siblings, &task_path)?;
    }
    Ok(())
}

fn validate_single_task(
    task: &Task,
    uses: &UseComponents,
    siblings: &HashSet<String>,
    path: &str,
) -> Result<(), RuntimeError> {
    validate_flow_directive(&task.base.then, siblings, &format!("{path}.then"))?;
    for timeout_ref in task.base.timeout.iter() {
        validate_timeout_ref(timeout_ref, uses, &format!("{path}.timeout"))?;
    }
    match &task.kind {
        TaskKind::Call(call) => validate_call_target(&call.target, uses, path),
        TaskKind::Do(do_task) => validate_task_list(&do_task.tasks, uses, &format!("{path}.do")),
        TaskKind::For(for_task) => {
            validate_task_list(&for_task.do_tasks, uses, &format!("{path}.do"))
        }
        TaskKind::Fork(fork_task) => {
            validate_task_list(&fork_task.branches, uses, &format!("{path}.fork.branches"))
        }
        TaskKind::Listen(listen_task) => {
            for iter in listen_task.foreach.iter() {
                if !iter.do_tasks.is_empty() {
                    validate_task_list(&iter.do_tasks, uses, &format!("{path}.foreach.do"))?;
                }
            }
            Ok(())
        }
        TaskKind::Raise(raise_task) => match &raise_task.error {
            RaiseError::Inline(def) => validate_error_def(def, &format!("{path}.raise.error")),
            RaiseError::Named(name) => {
                if !uses.errors.contains_key(name) {
                    return Err(val_err(
                        &format!("{path}.raise.error"),
                        format!("unknown error reference '{name}'"),
                    ));
                }
                Ok(())
            }
        },
        TaskKind::Run(run_task) => validate_run_target(&run_task.target, uses, path),
        TaskKind::Switch(switch_task) => validate_switch(switch_task, siblings, path),
        TaskKind::Try(try_task) => validate_try(try_task, uses, siblings, path),
        TaskKind::Wait(wait_task) => {
            validate_duration(&wait_task.duration, &format!("{path}.wait"))
        }
        TaskKind::Emit(_) | TaskKind::Set(_) => Ok(()),
    }
}

fn validate_call_target(
    target: &CallTarget,
    uses: &UseComponents,
    path: &str,
) -> Result<(), RuntimeError> {
    match target {
        CallTarget::Http(http) => {
            validate_endpoint(&http.endpoint, uses, &format!("{path}.with.endpoint"))
        }
        CallTarget::OpenApi(api) => {
            validate_endpoint(
                &api.document.endpoint,
                uses,
                &format!("{path}.with.document.endpoint"),
            )?;
            for auth in api.authentication.iter() {
                validate_auth_ref(auth, uses, &format!("{path}.with.authentication"))?;
            }
            Ok(())
        }
        CallTarget::AsyncApi(asyncapi) => validate_asyncapi_call(asyncapi, uses, path),
        CallTarget::Grpc(grpc) => {
            validate_endpoint(
                &grpc.proto.endpoint,
                uses,
                &format!("{path}.with.proto.endpoint"),
            )?;
            validate_grpc_host(&grpc.service.host, &format!("{path}.with.service.host"))?;
            for auth in grpc.service.authentication.iter() {
                validate_auth_ref(auth, uses, &format!("{path}.with.service.authentication"))?;
            }
            Ok(())
        }
        CallTarget::A2a(a2a) => validate_a2a_call(a2a, uses, path),
        CallTarget::Mcp(mcp) => validate_mcp_call(mcp, uses, path),
        CallTarget::Function(_) => Ok(()),
    }
}

fn validate_asyncapi_call(
    asyncapi: &AsyncApiCall,
    uses: &UseComponents,
    path: &str,
) -> Result<(), RuntimeError> {
    validate_endpoint(
        &asyncapi.document.endpoint,
        uses,
        &format!("{path}.with.document.endpoint"),
    )?;
    let has_channel = asyncapi.channel.iter().count() > 0;
    let has_op = asyncapi.operation.iter().count() > 0;
    if has_channel == has_op {
        return Err(val_err(
            path,
            "asyncapi requires exactly one of 'channel' or 'operation'",
        ));
    }
    let has_msg = asyncapi.message.iter().count() > 0;
    let has_sub = asyncapi.subscription.iter().count() > 0;
    if has_msg == has_sub {
        return Err(val_err(
            path,
            "asyncapi requires exactly one of 'message' or 'subscription'",
        ));
    }
    for proto in asyncapi.protocol.iter() {
        let valid_protos = [
            "amqp",
            "amqp1",
            "anypointmq",
            "googlepubsub",
            "http",
            "ibmmq",
            "jms",
            "kafka",
            "mercure",
            "mqtt",
            "mqtt5",
            "nats",
            "pulsar",
            "redis",
            "sns",
            "solace",
            "sqs",
            "stomp",
            "ws",
        ];
        if !valid_protos.contains(&proto.as_str()) {
            return Err(val_err(
                &format!("{path}.with.protocol"),
                format!("unsupported asyncapi protocol '{proto}'"),
            ));
        }
    }
    for auth in asyncapi.authentication.iter() {
        validate_auth_ref(auth, uses, &format!("{path}.with.authentication"))?;
    }
    Ok(())
}

fn validate_a2a_call(a2a: &A2aCall, uses: &UseComponents, path: &str) -> Result<(), RuntimeError> {
    let valid_methods = [
        "message/send",
        "message/stream",
        "tasks/get",
        "tasks/list",
        "tasks/cancel",
        "tasks/resubscribe",
        "tasks/pushNotificationConfig/set",
        "tasks/pushNotificationConfig/get",
        "tasks/pushNotificationConfig/list",
        "tasks/pushNotificationConfig/delete",
        "agent/getAuthenticatedExtendedCard",
    ];
    if !valid_methods.contains(&a2a.method.as_str()) {
        return Err(val_err(
            &format!("{path}.with.method"),
            format!("unsupported a2a method '{}'", a2a.method),
        ));
    }
    let has_card = a2a.agent_card.iter().count() > 0;
    let has_server = a2a.server.iter().count() > 0;
    if !has_card && !has_server {
        return Err(val_err(path, "a2a requires either 'agentCard' or 'server'"));
    }
    for card in a2a.agent_card.iter() {
        validate_endpoint(
            &card.endpoint,
            uses,
            &format!("{path}.with.agentCard.endpoint"),
        )?;
    }
    for server in a2a.server.iter() {
        validate_endpoint(server, uses, &format!("{path}.with.server"))?;
    }
    Ok(())
}

fn validate_mcp_call(mcp: &McpCall, uses: &UseComponents, path: &str) -> Result<(), RuntimeError> {
    let valid_methods = [
        "tools/list",
        "tools/call",
        "prompts/list",
        "prompts/get",
        "resources/list",
        "resources/read",
        "resources/templates/list",
    ];
    if !valid_methods.contains(&mcp.method.as_str()) {
        return Err(val_err(
            &format!("{path}.with.method"),
            format!("unsupported mcp method '{}'", mcp.method),
        ));
    }
    for timeout in mcp.timeout.iter() {
        validate_duration(timeout, &format!("{path}.with.timeout"))?;
    }
    if let McpTransportKind::Http(http) = &mcp.transport.kind {
        validate_endpoint(
            &http.endpoint,
            uses,
            &format!("{path}.with.transport.http.endpoint"),
        )?;
    }
    Ok(())
}

fn validate_run_target(
    target: &RunTarget,
    uses: &UseComponents,
    path: &str,
) -> Result<(), RuntimeError> {
    match target {
        RunTarget::Container(container) => {
            for life in container.lifetime.iter() {
                let has_after = life.after.iter().count() > 0;
                match life.cleanup {
                    ContainerCleanup::Eventually => {
                        if !has_after {
                            return Err(val_err(
                                &format!("{path}.run.container.lifetime"),
                                "cleanup 'eventually' requires 'after'",
                            ));
                        }
                    }
                    ContainerCleanup::Always | ContainerCleanup::Never => {
                        if has_after {
                            return Err(val_err(
                                &format!("{path}.run.container.lifetime"),
                                "'after' is only allowed when cleanup is 'eventually'",
                            ));
                        }
                    }
                }
                for after in life.after.iter() {
                    validate_duration(after, &format!("{path}.run.container.lifetime.after"))?;
                }
            }
            Ok(())
        }
        RunTarget::Script(script) => {
            if let ScriptSource::External(res) = &script.source {
                validate_endpoint(
                    &res.endpoint,
                    uses,
                    &format!("{path}.run.script.source.endpoint"),
                )?;
            }
            Ok(())
        }
        RunTarget::Shell(_) | RunTarget::Workflow(_) => Ok(()),
    }
}

fn validate_switch(
    switch_task: &SwitchTask,
    siblings: &HashSet<String>,
    path: &str,
) -> Result<(), RuntimeError> {
    let mut default_count: usize = 0;
    for case in &switch_task.cases {
        if case.when.iter().count() == 0 {
            default_count = default_count
                .checked_add(1)
                .ok_or_else(|| val_err(path, "switch default count overflow"))?;
        }
        validate_flow_directive(
            &case.then,
            siblings,
            &format!("{path}.switch.{}.then", case.name),
        )?;
    }
    if default_count > 1 {
        return Err(val_err(path, "switch can define at most one default case"));
    }
    Ok(())
}

fn validate_try(
    try_task: &TryTask,
    uses: &UseComponents,
    siblings: &HashSet<String>,
    path: &str,
) -> Result<(), RuntimeError> {
    validate_task_list(&try_task.try_tasks, uses, &format!("{path}.try"))?;
    if !try_task.catch.do_tasks.is_empty() {
        validate_task_list(&try_task.catch.do_tasks, uses, &format!("{path}.catch.do"))?;
    }
    for then_dir in try_task.catch.then.iter() {
        validate_flow_directive(then_dir, siblings, &format!("{path}.catch.then"))?;
    }
    for retry in try_task.catch.retry.iter() {
        if let RetryRef::Named(name) = retry
            && !uses.retries.contains_key(name)
        {
            return Err(val_err(
                &format!("{path}.catch.retry"),
                format!("unknown retry policy '{name}'"),
            ));
        }
    }
    Ok(())
}

fn validate_flow_directive(
    directive: &FlowDirective,
    siblings: &HashSet<String>,
    path: &str,
) -> Result<(), RuntimeError> {
    match directive {
        FlowDirective::Continue | FlowDirective::Exit | FlowDirective::End => Ok(()),
        FlowDirective::Task(target) => {
            if !siblings.contains(target) {
                return Err(val_err(
                    path,
                    format!("flow directive targets unknown or out-of-scope task '{target}'"),
                ));
            }
            Ok(())
        }
    }
}

fn validate_timeout_ref(
    timeout_ref: &TimeoutRef,
    uses: &UseComponents,
    path: &str,
) -> Result<(), RuntimeError> {
    match timeout_ref {
        TimeoutRef::Inline(spec) => validate_duration(&spec.after, &format!("{path}.after")),
        TimeoutRef::Named(name) => {
            if !uses.timeouts.contains_key(name) {
                return Err(val_err(path, format!("unknown timeout reference '{name}'")));
            }
            Ok(())
        }
    }
}

fn validate_endpoint(
    endpoint: &Endpoint,
    uses: &UseComponents,
    path: &str,
) -> Result<(), RuntimeError> {
    match endpoint {
        Endpoint::Uri(uri) => validate_uri_or_expr(uri, path),
        Endpoint::Config(cfg) => {
            validate_uri_or_expr(&cfg.uri, &format!("{path}.uri"))?;
            for auth in cfg.authentication.iter() {
                validate_auth_ref(auth, uses, &format!("{path}.authentication"))?;
            }
            Ok(())
        }
    }
}

fn validate_auth_ref(
    auth: &AuthPolicyRef,
    uses: &UseComponents,
    path: &str,
) -> Result<(), RuntimeError> {
    match auth {
        AuthPolicyRef::Inline(policy) => validate_auth_policy(policy, path),
        AuthPolicyRef::Use(name) => {
            if !uses.authentications.contains_key(name) {
                return Err(val_err(
                    path,
                    format!("unknown authentication reference '{name}'"),
                ));
            }
            Ok(())
        }
    }
}

fn validate_auth_policy(policy: &AuthenticationPolicy, path: &str) -> Result<(), RuntimeError> {
    match policy {
        AuthenticationPolicy::OAuth2(OAuth2Auth::Inline(cfg))
        | AuthenticationPolicy::Oidc(OAuth2Auth::Inline(cfg)) => {
            let valid_grants = [
                "authorization_code",
                "client_credentials",
                "password",
                "refresh_token",
                "urn:ietf:params:oauth:grant-type:token-exchange",
            ];
            if !valid_grants.contains(&cfg.grant.as_str()) {
                return Err(val_err(
                    &format!("{path}.grant"),
                    format!("unsupported OAuth2 grant '{}'", cfg.grant),
                ));
            }
            let valid_encodings = ["application/x-www-form-urlencoded", "application/json"];
            if !valid_encodings.contains(&cfg.request_encoding.as_str()) {
                return Err(val_err(
                    &format!("{path}.request.encoding"),
                    format!("unsupported OAuth2 encoding '{}'", cfg.request_encoding),
                ));
            }
            for client in cfg.client.iter() {
                let valid_methods = [
                    "client_secret_basic",
                    "client_secret_post",
                    "client_secret_jwt",
                    "private_key_jwt",
                    "none",
                ];
                if !valid_methods.contains(&client.authentication.as_str()) {
                    return Err(val_err(
                        &format!("{path}.client.authentication"),
                        format!(
                            "unsupported client authentication '{}'",
                            client.authentication
                        ),
                    ));
                }
                if client.authentication != "none" && client.id.iter().count() == 0 {
                    return Err(val_err(
                        &format!("{path}.client.id"),
                        "client.id is required unless client.authentication is 'none'",
                    ));
                }
                if client.authentication == "private_key_jwt"
                    && client.assertion.iter().count() == 0
                {
                    return Err(val_err(
                        &format!("{path}.client.assertion"),
                        "client.assertion is required when client.authentication is 'private_key_jwt'",
                    ));
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate_error_def(def: &ErrorDefinition, path: &str) -> Result<(), RuntimeError> {
    validate_uri_or_expr(&def.error_type, &format!("{path}.type"))?;
    for inst in def.instance.iter() {
        let trimmed = inst.trim();
        if !trimmed.starts_with("${") && !trimmed.is_empty() && !trimmed.starts_with('/') {
            return Err(val_err(
                &format!("{path}.instance"),
                format!("error instance '{inst}' must be a JSON Pointer starting with '/'"),
            ));
        }
    }
    Ok(())
}

fn validate_uri_or_expr(uri: &str, path: &str) -> Result<(), RuntimeError> {
    let trimmed = uri.trim();
    if trimmed.is_empty() {
        return Err(val_err(path, "URI cannot be empty"));
    }
    if trimmed.starts_with("${") && trimmed.ends_with('}') {
        return Ok(());
    }
    if trimmed.chars().any(char::is_whitespace) {
        return Err(val_err(
            path,
            format!("literal URI '{uri}' cannot contain whitespace"),
        ));
    }
    Ok(())
}

fn validate_grpc_host(host: &str, path: &str) -> Result<(), RuntimeError> {
    let trimmed = host.trim();
    if trimmed.starts_with("${") && trimmed.ends_with('}') {
        return Ok(());
    }
    if trimmed.starts_with('[') && trimmed.ends_with(']') && trimmed.len() > 2 {
        return Ok(());
    }
    let pattern = Regex::new(r"^[a-zA-Z0-9](?:[a-zA-Z0-9-.]{0,61}[a-zA-Z0-9])?$")
        .map_err(|err| val_err(path, format!("regex error: {err}")))?;
    if !pattern.is_match(trimmed) {
        return Err(val_err(path, format!("invalid gRPC host '{host}'")));
    }
    Ok(())
}

fn validate_duration(duration: &DurationSpec, path: &str) -> Result<(), RuntimeError> {
    match duration {
        DurationSpec::Inline(_) | DurationSpec::Expression(_) => Ok(()),
        DurationSpec::Iso8601(raw) => {
            let pattern = Regex::new(
                r"^P(\d+(?:\.\d+)?Y)?(\d+(?:\.\d+)?M)?(\d+(?:\.\d+)?W)?(\d+(?:\.\d+)?D)?(T(\d+(?:\.\d+)?H)?(\d+(?:\.\d+)?M)?(\d+(?:\.\d+)?S)?)?$",
            )
            .map_err(|err| val_err(path, format!("regex error: {err}")))?;
            if raw == "P" || raw == "PT" || raw.ends_with('T') || !pattern.is_match(raw) {
                return Err(val_err(path, format!("invalid ISO 8601 duration '{raw}'")));
            }
            Ok(())
        }
    }
}
