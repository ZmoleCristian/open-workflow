# Optional Workflow Helpers (`open_workflow::helpers`)

The optional `helpers` feature (`open_workflow::helpers`) provides opt-in procedure authoring, host resource injection, typed and dynamic JSON callers, structured control blocks, checkpoint handoff/resume, and faithful portable export on top of the shared Open Workflow 1.1.0 executor.

Standard Open Workflow 1.1.0 conformance coverage is tracked separately in [CONFORMANCE.md](CONFORMANCE.md).

---

## 1. Shared Execution Rules vs Helper-Specific Features

| Concern | Scope | Implementation Details |
|---|---|---|
| **Standard Open Workflow 1.1.0 execution** | Shared (`WorkflowEngine`) | `WorkflowEngine::execute` and `HelperRuntime::execute_standard` run the exact same engine. |
| **jq evaluation & `${ ... }` template scanning** | Shared (`src/expression/`) | `WorkflowEngine`, `HelperRuntime`, and the portable exporter share `jaq-core` (`eval_jq`) and the single jq-string-interpolation-aware brace scanner (`find_expression_close_byte` / `is_wrapped_expression` in [src/expression/eval.rs](src/expression/eval.rs)). |
| **JSON Schema Draft 2020-12, `Clock`, `EventBus`** | Shared (`src/schema/`, `src/clock/`, `src/events/`) | Identical validator, virtual/system clock, and event bus across standard workflows and helper procedures. |
| **Portable Open Workflow 1.1.0 export** | Helper export ([src/helpers/export.rs](src/helpers/export.rs), [src/helpers/export_expr.rs](src/helpers/export_expr.rs), [src/helpers/export_lower.rs](src/helpers/export_lower.rs), [src/helpers/export_loops.rs](src/helpers/export_loops.rs), [src/helpers/export_verify.rs](src/helpers/export_verify.rs)) | Uses `jaq_core::load::{Lexer, Parser, span}` to distinguish jq lexical bindings (`as <pat>`, `reduce`, `foreach`, `def`, `label`/`break`, `$__loc__`) from helper locals across nested scopes, string interpolations `"\(...)"`, literal strings, `#` comments (including odd-backslash line continuations), `{ $x }` object shorthand, and dynamic object keys. Free helper variables lower to existence-checked `$context` lookups (matching `HelperRuntime` `ERROR_TYPE_EXPRESSION` 400 faults), `$locals` filters internal `__ow_*` keys, standalone jq expressions preserve exact cardinality (`empty` -> `null`, multi-output -> array), `for_each` validates array input with `ERROR_TYPE_VALIDATION` (400), `postcondition` details are emitted verbatim, and `verify_exported_workflow_jq` compiles every generated jq expression in the reloaded workflow before returning `Executable`. |
| **Tagged `match` extraction & dispatch** | Helper runtime & export ([src/helpers/exec_match.rs](src/helpers/exec_match.rs), [src/helpers/export_expr.rs](src/helpers/export_expr.rs), [src/helpers/export_lower.rs](src/helpers/export_lower.rs)) | Discriminant is evaluated once and bound to `$matched` (or `matched_as`). Export encodes tag extraction as `{ ok: true, tag }` or `{ ok: false, error }` without magic sentinel strings. Malformed inputs (missing implicit `kind`, missing explicit `tag_field`, or non-object for explicit `tag_field`) fault with `ERROR_TYPE_VALIDATION` (400) before any branch, `default`, `bind_as`, `postcondition`, or trailing step runs. Valid unknown tags dispatch to `default` (or fault with `ERROR_TYPE_VALIDATION` 400). All JSON value types (`""`, `false`, `0`, `null`, arrays, canonicalized-key objects) match identically on native and exported paths. |
| **Loop & `match` lexical scope invariants** | Helper runtime & export ([src/helpers/exec_blocks.rs](src/helpers/exec_blocks.rs), [src/helpers/export_loops.rs](src/helpers/export_loops.rs)) | Temporary `for_each` `item_as`/`index_as` bindings are scoped strictly to the loop body and always restored to their pre-loop snapshot (preserving absent vs present `null`) on normal exit, `break`, `continue`, `return`, and resumed `handoff` checkpoints. Updates to unshadowed outer variables persist; loop-local variables are dropped; `collect_as` writes after scope restoration; `match` restores `matched_as` even on `break`/`continue`. |
| **Host-bound capabilities & continuations** | Helper-only ([src/helpers/exec.rs](src/helpers/exec.rs), [src/helpers/exec_blocks.rs](src/helpers/exec_blocks.rs)) | `HostResources`, async `HostTaskHandler`, `WaitObserver`, `EvidenceCollector`, `DispatchState::DispatchedUncertain` retry guards, handoff-sealed outer `RetryBlock` continuation (`handoff_consumed = true` after resume so an enclosing `retry` never replays a completed `handoff`, while fresh post-resume inner `retry` blocks remain eligible), `while.deadline_ms`, `RangeSpec` overrides, and JSON-serializable `Checkpoint` (`format_version = 1`) continuations across `handoff`. |

---

## 2. Non-Portable Export Diagnostics

Before producing an `Executable` standard Open Workflow artifact, `export_procedure_portable` validates every step, expression, template, and pure child procedure. Any host-bound construct or generated-jq compilation error returns `PortableExportOutcome::NonPortable { diagnostics, diagnostic_outline }` with structured `procedure`, `source_file`, original `step_path`, `label`, `generated_path` (when lowered), `call_site` (when originating inside a child procedure, kept separate from the child definition location), `capability`, and `reason`:

| Capability Code | Rejected Construct |
|---|---|
| `<task_name>` / `<observer>` / `host.handoff` / `helper.retry` / `helper.while.deadline_ms` | Host-bound steps (`call_native`, native `match` discriminant, `wait_any`, `handoff`, `retry`, `while.deadline_ms`). |
| `child:<ns>/<name>/<ver>` | Missing/unregistered or non-portable child procedure. |
| `helper.expr.syntax` | Unparseable jq expressions, malformed `reduce`/`foreach` arity, or unterminated `${ ... }` templates. |
| `helper.expr.module` | jq `module`/`import`/`include` directives or module-qualified `$mod::var` references. |
| `helper.expr.reserved_name` | Helper bindings (`bind_as`, `item_as`, `index_as`, `collect_as`, `matched_as`) or jq variable references using the reserved internal prefix `__ow_`. |
| `helper.control_flow` | `break` or `continue` outside any enclosing `for_each`/`while` loop. |
| `helper.export` | Post-serialization YAML or generated-jq compilation failure (`verify_exported_workflow_jq`). |

---

## 3. Test Coverage

All helper integration tests live under `tests/`:

| Test Suite | Covered Capabilities |
|---|---|
| [tests/helpers.rs](tests/helpers.rs) | Disk & dynamic catalog loading (`ProcedureLoader`), native tasks (`run_json` vs `run_typed`), isolated `HostResources`, bindings & child scope privacy, structured `match` branching & postconditions, `wait_any` with `VirtualClock` & `EventBus`, `while`/`for_each` loops, labels/ranges/`handoff` checkpoints, structured failures/retries/evidence isolation, multi-host catalog execution, and standard corpus equivalence with helpers on/off. |
| [tests/feature_profiles.rs](tests/feature_profiles.rs) | `--no-default-features --features helpers` compilation and execution with zero network/protocol/process optional dependencies. |
| [tests/helpers_handoff_retry.rs](tests/helpers_handoff_retry.rs) | Handoff-sealed outer `retry` blocks across checkpoint resume (including nested retries and child-procedure handoffs), fresh post-resume inner retries, and `DispatchedUncertain` non-retry protection. |
| [tests/helpers_export_diagnostics.rs](tests/helpers_export_diagnostics.rs) | Original `procedure`, `source_file`, `step_path`, `label`, `generated_path`, and `call_site` preservation on top-level, nested, postcondition, and child-procedure jq export errors. |
| [tests/helpers_export_and_parity.rs](tests/helpers_export_and_parity.rs) | Portable export execution parity, `NonPortable` diagnostics, 45-case standard API comparison, and 3-path behavioral parity (`StandardDirect` vs `HelperNative` vs `PortableExportStandard`). |
| [tests/helpers_jq_and_scoping.rs](tests/helpers_jq_and_scoping.rs) | AST-based jq lexical bindings (`as <pat>`, shadowing, interpolation, reserved prefixes), loop scope restoration on normal exit/`break`/`continue`/`return`/resume, `collect_as` precedence, and all four scheduler modes. |
| [tests/helpers_match_and_export.rs](tests/helpers_match_and_export.rs) | Strict missing-tag vs unknown-tag `match` dispatch, zero sentinel collision, all JSON value types, nested `match`, early `return`, `for_each` non-array validation, and exact `empty`/multi-output cardinality. |
| [tests/helpers_jq_comments_and_export.rs](tests/helpers_jq_comments_and_export.rs) | Trailing and backslash-continued jq `#` comments across all export composition sites while preserving `#` inside string literals. |

## Observation timing and explicit recovery (0.2)

These fields belong to helper procedures (`document` and `steps`). The standard Open Workflow DSL remains at 1.1.0. Helper step definitions, alternatives, match branches, discriminants and retry policies reject unknown fields. Data supplied in `input`, `with`, `value` and `payload` follows the applicable task or application schema.

```yaml
- label: classify
  op: wait_any
  bind_as: decision
  timeout_ms: 5000
  poll_interval_ms: 100
  initial_delay_ms: 150
  stable_for_ms: 300
  checkpoint_on_error: true
  alternatives:
    - name: complete
      observer: example.ready
      stable_for_ms: 0
    - name: unavailable
      observer: example.unavailable
      stable_for_ms: 600
```

- The observer names are examples. Register them on the host. A poll checks alternatives in declaration order. The first eligible one wins. If none qualify, the next poll is scheduled within the remaining budget.
- Both timing fields default to zero. The initial delay precedes the first sample and counts toward the timeout. Each observer tracks its own first positive sample. A pending sample resets that timer. The winner carries its most recent payload. A later immediate match can win while an earlier match is still tentative.
- Stability describes sampled truth, not payload equality. A change between polls can go unseen. Use a condition that identifies the new state when waiting for a transition.
- Event subscriptions start before the initial delay. A discrete event has no stability window. An event alternative cannot request its own stability window or a recovery checkpoint.
- A configured `fallback` on timeout completes the step with `{name: "timeout", payload: ...}`. The observer timeout and a cancellation of the whole runtime are distinct.

### Recovery contract

Set `checkpoint_on_error: true` only on a polling `wait_any` or a `call_native` whose handler declares `is_observation() == true`. The latter defaults to false. Only opt in if repeating that task is safe. Validation and configuration errors, unconfirmed dispatches and uncertain effects are excluded. Eligible errors include timeout, postcondition, transient, transport and host errors.

The runtime returns `ProcedureOutcome::Suspended` with `checkpoint.recovery` containing the original failure. The host can inspect its path, iteration, category and dispatch state. A recovery checkpoint re-enters the failed observation, preserving the previous input, bindings, branch, loop progress and child frames. A normal handoff has no recovery failure and continues after the handoff step. Resume uses a new observation budget. Enclosing retry blocks are sealed across suspension. Repeated failed observations can suspend again. Only the host initiates resume.

Use `resume_checkpoint_json` with the original definitions and resources. Treat checkpoints as private execution state. Top-level ranges start fresh, and a diagnostic path alone cannot restore locals, iteration or effects.

## Live progress

Install an observer on the resources passed to `run_json`, `run_range_json`, `resume_checkpoint_json` or their typed equivalents. Standard documents use `WorkflowEngine::execute_with_control` with an observer on `ExecutionControl`.

```rust
use open_workflow::helpers::HostResources;

let resources = HostResources::empty().with_progress_observer(|event| {
    if let Some(step) = &event.step {
        println!("{} #{} {} {:?} {:?} attempt {}",
            event.execution_id, event.sequence, step.step_path,
            step.operation, event.phase, step.attempt);
    }
});
let outcome = runtime.run_json(&procedure, input, &resources).await;
```

Each call has an independent `execution_id`, including concurrent calls sharing the same resources. Capture the host job ID in the callback if the host also needs its own correlation key. The callback runs synchronously. Keep it short and use a nonblocking channel for I/O.

- The first event has no step and phase `started` or `resumed`. The last run event has phase `completed`, `faulted`, `suspended` or `interrupted`. A dropped future reports interruption. The host decides whether to retry a potentially dispatched operation.
- Child procedures share the execution ID and sequence. Each step reports the owning `workflow` and its own `step_path`. Ranges preserve the original indices. Loop iterations start at zero and retry attempts at one. `native_task` names a registered handler, including a native match discriminant.
- Each step opens before dispatch and finishes after its postcondition. A `wait_any` stays open during the wait. Individual polls do not generate events. A root output validation or typed decoding error can still fault a run after the last step completes.
- A handoff or recovery checkpoint closes the current run as `suspended`. Resume opens a fresh sequence. Re-entered containers report `resumed`. A retried read reports `started`. Completed steps are never replayed into the event stream. Use `ProcedureOutcome` for the checkpoint, evidence and output.
