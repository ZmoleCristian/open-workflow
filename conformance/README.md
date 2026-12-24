# Open Workflow 1.1.0 · Calibration Pack

This directory contains the conformance calibration runner, pinned Open Workflow 1.1.0 specification subset, and test fixtures used to verify `open-workflow`.

## Running the calibration suite

```sh
cargo build --locked --all-features --example open-workflow-adapter
python3 -B conformance/selfcheck.py
python3 conformance/verify.py --list
python3 conformance/verify.py -- target/debug/examples/open-workflow-adapter
python3 conformance/verify.py --full -- target/debug/examples/open-workflow-adapter
```

Python 3.10+ suffices for the driver. Default mode runs 17 local CTK scenarios and 18 supplemental cases. Full mode adds 10 HTTP/OpenAPI scenarios using fixture responses. An adapter failure, timeout, invalid response or skipped case fails the run. The default 10-second limit per case is configurable with `--timeout`. The two CTK groups and the supplemental group are scored separately.

## Contents

- [Open Workflow v1.1.0](https://github.com/open-workflow-specification/specification/tree/v1.1.0), commit `09ad1deea8a8bb9d34bfded261b14c054dcf92c7`. The [upstream directory](upstream/) contains an unmodified subset under the [upstream license](upstream/LICENSE), including the [CTK](upstream/ctk/README.md), [workflow schema](upstream/schema/workflow.yaml), [DSL](upstream/dsl.md) and [reference](upstream/dsl-reference.md).
- [CTK cases](calibration/ctk.json) derived from 12 Gherkin files, 27 scenarios and 131 steps. IDs use file and scenario line because some upstream workflow names repeat. Regenerate with `uv run --no-project calibration/import_ctk.py`. The importer parses the Gherkin, rejects unknown steps and validates each definition against the bundled schema.
- [18 supplemental probes](calibration/extra.json) covering conditional execution, bounded iterations, nested branches, input/output validation, context export and subworkflow results. These are scored separately from the official CTK cases.
- [Fixture data](calibration/fixtures.json) supplies six deterministic request/response pairs including the OpenAPI document.
- [Checker self-tests](selfcheck.py) exercise the evaluator itself, including deliberately wrong results that must fail. They do not measure runtime conformance.

## Adapter contract

One process per case. Read one UTF-8 JSON object from stdin. The fields are `definition` (YAML text), `input` (a JSON value, defaulting to an empty object when omitted), `children` (YAML strings to register by document namespace/name/version) and `transport` (`none` or `fixture`). A fixture request also includes `fixtures`. Case IDs and expected results are never passed to the executable.

In fixture mode, the adapter binds the runtime's HTTP transport to the supplied responses, including OpenAPI document loading, matching method and resolved URI and failing unmatched calls locally.

Write a single JSON object to stdout and log diagnostics to stderr. Return process status 0 for a reported workflow result, including expected faults. A nonzero process exit is treated as an adapter error.

```json
{"status":"completed","output":{"count":2},"started":["scan","advance","advance"]}
```

```json
{"status":"faulted","error":{"type":"https://open-workflow-specification.org/spec/1.0.0/errors/validation","status":400},"started":[]}
```

The `started` array lists actual task body starts in order, preserving repeated names and excluding skipped tasks. Passing these 45 cases is a baseline; no formal certification is implied.
