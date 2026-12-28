# open-workflow

An independent, embeddable Rust runtime for the [Open Workflow Specification 1.1.0](https://github.com/open-workflow-specification/specification/tree/v1.1.0), with an optional helper layer (`open_workflow::helpers`) built over the same executor.

## Installation

Add `open-workflow` to your `Cargo.toml`:

```toml
# Full runtime (default: helpers + all protocol bindings + local process runner)
open-workflow = "0.3"

# Minimal core engine only (no network transports, no subprocess runner, no helpers)
open-workflow = { version = "0.3", default-features = false }

# Helpers profile (ProcedureLoader, HelperRuntime, checkpoints, portable export; zero network or process deps)
open-workflow = { version = "0.3", default-features = false, features = ["helpers"] }
```

## Cargo Features

Default features: `default = ["full"]`, which enables `helpers`, `http`, `openapi`, `grpc`, `asyncapi`, `mcp`, `a2a`, and `process`.

| Feature | Implies | What It Enables | Optional Crates Pulled In |
|---|---|---|---|
| *(none)* | — | Core Open Workflow 1.1.0 engine (`WorkflowEngine`, YAML/JSON parsing, JSON Schema 2020-12, `jaq`, `Clock`, `EventBus`, `WorkflowScheduler`, subworkflows, native function handlers) | None beyond core engine |
| `helpers` | — | `open_workflow::helpers`: `ProcedureLoader`, `HelperRuntime`, `HostResources`, `HostTaskHandler`, `WaitObserver`, `Checkpoint`, `export_procedure_portable` | None (zero network or process deps) |
| `http` | — | `call: http`, `ReqwestHttpTransport`, Digest/OAuth2/OIDC HTTP auth, remote HTTP/HTTPS resources | `reqwest`, `md5`, `url`, `tokio/fs` |
| `openapi` | `http` | `call: openapi` (Swagger 2.0, OpenAPI 3.0 & 3.1) | *(via `http`)* |
| `a2a` | `http` | `call: a2a` (all 11 JSON-RPC methods, AgentCard discovery, SSE) | *(via `http`)* |
| `mcp` | `http` | `call: mcp` (Streamable HTTP JSON/SSE + STDIO subprocess) | `tokio/process`, `tokio/io-util` |
| `grpc` | — | `call: grpc`, `ProtobufGrpcTransport` (`.proto` compilation + unary plaintext HTTP/2) | `bytes`, `http`, `http-body-util`, `hyper`, `hyper-util`, `prost-reflect`, `protox`, `tokio/net` |
| `asyncapi` | `http` | `call: asyncapi`, `ProtocolAsyncApiBroker` (`http`, `https`, `ws`, `wss`, `memory`) | `futures-util`, `http`, `tokio-tungstenite`, `tokio/net` |
| `process` | — | `run.shell`, `run.script`, `run.container`, `LocalProcessRunner` | `tokio/process`, `tokio/io-util` |
| `full` | all above | Complete runtime (enabled by `default`) | All optional crates |

`WorkflowEngine::capabilities()` reports only the capabilities compiled into the active build (including `helpers_enabled`). Executing or calling `WorkflowEngine::validate_capabilities()` on a workflow that references a disabled capability fails explicitly with `ERROR_TYPE_CONFIGURATION` before the first task runs.

## Minimal In-Process Examples

### Standard Open Workflow 1.1.0 (`default-features = false`)

```rust
use open_workflow::{StatusPhase, WorkflowEngine, parse_workflow_yaml};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let wf = parse_workflow_yaml(r#"
document:
  dsl: '1.1.0'
  namespace: demo
  name: double
  version: '1.0.0'
do:
  - compute:
      set:
        total: '${ .value * 2 }'
"#)?;
    let report = WorkflowEngine::new().execute(&wf, json!({ "value": 21 })).await?;
    assert_eq!(report.status, StatusPhase::Completed);
    assert_eq!(report.output, Some(json!({ "total": 42 })));
    Ok(())
}
```

### Local Procedures with Native Host Handlers (`default-features = false, features = ["helpers"]`)

```rust
use open_workflow::config::Field;
use open_workflow::helpers::{
    HelperFuture, HelperRuntime, HostResources, HostTaskError, HostTaskHandler,
    ProcedureOutcome, parse_procedure_yaml,
};
use open_workflow::WorkflowEngine;
use serde_json::{Value, json};
use std::sync::Arc;

struct ReadHeading;

impl HostTaskHandler for ReadHeading {
    fn invoke(
        &self,
        args: Value,
        _resources: &HostResources,
    ) -> HelperFuture<'_, Result<Value, HostTaskError>> {
        Box::pin(async move { Ok(json!({ "heading": args["selector"] })) })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proc_def = parse_procedure_yaml(r#"
document: { dsl: '1.1.0', namespace: demo, name: inspect, version: '1.0.0' }
steps:
  - label: read_h1
    op: call_native
    task: read_heading
    with: { selector: 'h1' }
"#, Field::Absent)?;
    let rt = HelperRuntime::new(WorkflowEngine::new())
        .register_task("read_heading", Arc::new(ReadHeading));
    let outcome = rt.run_json(&proc_def, json!({}), &HostResources::empty()).await;
    assert!(matches!(outcome, ProcedureOutcome::Completed { .. }));
    Ok(())
}
```

## Live execution progress

Version 0.3 adds an opt-in [progress observer](https://docs.rs/open-workflow/0.3.0/open_workflow/progress/) for standard workflows and helper procedures. No document changes or extra features are required. The host chooses how to schedule the execution, route notifications and retain results.

```rust
use open_workflow::{ExecutionControl, ProgressEvent, WorkflowEngine};

let control = ExecutionControl::new().with_progress_observer(|event: ProgressEvent| {
    if let Some(step) = &event.step {
        println!("{} #{} {} {:?}", event.execution_id, event.sequence, step.step_path, event.phase);
    }
});
let report = WorkflowEngine::new().execute_with_control(&workflow, input, control).await?;
```

- A run event has `step: None`. Use the run's terminal phase to close the progress view. A failed step can still be retried or caught. Keep the final report for the authoritative output or error.
- Sequence numbers start at one per execution. `started_sequence` pairs transitions even when a loop visits a path repeatedly. Parallel branches share an execution ID. Standard subworkflows have their own ID and a `parent_execution_id`.
- Events carry definition names, labels, paths, operation kinds, branch, iteration, attempt and elapsed milliseconds. They omit input, output, local variables, handler arguments, failure text and checkpoint payloads. Treat names and labels as visible metadata.
- Callbacks execute inline. Forward events with a nonblocking send or keep the latest snapshot. Events from one execution are delivered in order. Separate executions can call the same observer concurrently. An interrupted future may already have produced external effects.

See [helper progress and resume](HELPERS.md#live-progress) for range execution, nested procedures and checkpoints.

## Built-In vs External-Provider Capabilities

- **Built-in in this crate (when the matching Cargo feature is enabled):**
  - Core Open Workflow 1.1.0 execution (`set`, `do`, `switch`, `for`, `fork`, `emit`, `listen`, `raise`, `try`/`catch`/`retry`, `wait`, `run.workflow`, `use.functions`, `use.extensions`, `WorkflowScheduler`, CloudEvents 1.0 lifecycle events, `ExecutionControl`, JSON Schema Draft 2020-12, `jaq`).
  - `http`, `openapi` (Swagger 2.0, OpenAPI 3.0/3.1), `a2a` (all 11 JSON-RPC methods + SSE), `mcp` (Streamable HTTP + STDIO), `grpc` (unary plaintext HTTP/2 Protobuf), `asyncapi` (`http`/`ws` live-verified, `https`/`wss` rustls client wired, `memory` in-process test broker), `process` (`run.shell` and `run.script` via local OS processes), and `helpers` (local procedures, checkpoints with handoff-sealed outer retries, AST-based portable export with original source-location diagnostics).
- **Requires host-provided implementation or external daemon:**
  - **gRPC TLS (`h2`) & streaming RPCs:** supply a custom `GrpcTransport` via `WorkflowEngine::with_grpc`.
  - **AsyncAPI external broker protocols** (`amqp`, `amqp1`, `anypointmq`, `googlepubsub`, `ibmmq`, `jms`, `kafka`, `mercure`, `mqtt`, `mqtt5`, `nats`, `pulsar`, `redis`, `sns`, `solace`, `sqs`, `stomp`): validated and resolved by the engine; supply an `AsyncApiBroker` via `WorkflowEngine::with_asyncapi_broker`.
  - **Container execution (`run.container`):** delegates to `ProcessRunner` (`LocalProcessRunner` invokes `docker`, which requires a live Docker daemon; supply a custom `ProcessRunner` via `WorkflowEngine::with_process_runner` for other runtimes).
  - **Application domain operations (`helpers`):** domain actions, approvals, and policies remain in the caller via `HostTaskHandler`, `WaitObserver`, and `HostResources`.

## Conformance & Known Boundaries

See [CONFORMANCE.md](CONFORMANCE.md) and [HELPERS.md](HELPERS.md) for full details:

- **45/45 calibration scenarios pass** (`ctk-local: 17/17`, `ctk-transport: 10/10`, `extra: 18/18`) on the full build, alongside 10/10 checker self-tests and the Rust integration suites.
- **Explicit open boundaries:**
  1. gRPC TLS (`h2`) and streaming RPCs require a custom `GrpcTransport`.
  2. AsyncAPI `https`/`wss` TLS is wired via `rustls` without a live TLS test peer; the 17 external broker protocols require a host `AsyncApiBroker`.
  3. Live Docker daemon container lifecycle execution is environment-blocked when `/var/run/docker.sock` is unavailable (parsing, validation, and runner delegation are verified).
  4. Upstream `$secrets` scope contradiction (`conformance/upstream/dsl.md:412` vs `470-476`) is documented with a minimal reproducer in [CONFORMANCE.md](CONFORMANCE.md).

## Distribution & Binaries

The published crate archive (`include = ["/src/**", "/README.md", "/LICENSE"]`) contains **only the embeddable Rust library** and ships **no public binaries**. The conformance calibration adapter lives in the repository under `examples/open-workflow-adapter.rs` and is excluded from the crate archive.

## Verification

From a repository checkout (works with both default target layout and external `CARGO_TARGET_DIR`):

```sh
cargo fmt --all -- --check
cargo clippy --locked --no-default-features --all-targets -- -D warnings
cargo clippy --locked --no-default-features --features helpers --all-targets -- -D warnings
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo test --locked --no-default-features
cargo test --locked --no-default-features --features helpers
cargo test --locked --all-features
cargo build --locked --all-features --example open-workflow-adapter
python3 -B conformance/selfcheck.py
python3 conformance/verify.py --full -- target/debug/examples/open-workflow-adapter
cargo package --list
cargo publish --dry-run
```

## License

Apache-2.0. The repository includes an unmodified subset of the [Open Workflow project](https://github.com/open-workflow-specification/specification/tree/v1.1.0) under its own copy of the Apache-2.0 license in `conformance/upstream/LICENSE`.
