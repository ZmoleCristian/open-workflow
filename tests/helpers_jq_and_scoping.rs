mod common;

use chrono::{TimeZone, Utc};
use open_workflow::clock::{Clock, VirtualClock};
use open_workflow::config::Field;
use open_workflow::events::CloudEvent;
use open_workflow::helpers::{
    HelperRuntime, HostResources, PortableExportOutcome, ProcedureLoader, ProcedureOutcome,
    parse_procedure_yaml,
};
use open_workflow::model::parse_workflow_yaml;
use open_workflow::runtime::{
    MissedTickPolicy, NativeFunctionHandler, SchedulerControl, StatusPhase, WorkflowEngine,
    WorkflowScheduler,
};
use serde_json::{Value, json};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::test]
async fn jq_lexical_bindings_shadowing_interpolation_faults_and_nonportable_exprs() {
    // 1. jq lexical binding `42 as $n | $n + 1` -> 43
    let proc_lex = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: jq-lexical, version: '1.0.0' }
steps:
  - label: calc
    op: return
    value: '${ 42 as $n | $n + 1 }'
"#,
        Field::Absent,
    )
    .expect("parse lexical");

    let engine = WorkflowEngine::new();
    let rt = HelperRuntime::new(engine.clone());

    let helper_val = match rt
        .run_json(&proc_lex, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("direct helper failed: {other:?}"),
    };
    assert_eq!(helper_val, json!(43));

    let exported_yaml = match rt.export_portable(&proc_lex) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("pure jq lexical binding must be portable: {diagnostics:?}")
        }
    };
    let reparsed = parse_workflow_yaml(&exported_yaml).expect("standard loader parses export");
    let std_rep = engine
        .execute(&reparsed, json!({}))
        .await
        .expect("execute exported");
    assert_eq!(
        std_rep.status,
        StatusPhase::Completed,
        "exported workflow faulted: {:?}",
        std_rep.error
    );
    assert_eq!(std_rep.output, Some(json!(43)));

    // 2. Shadowing, nested scope, destructuring, reduce, foreach, def, label/break,
    //    string interpolation, literal `$var`, object shorthand `{ $x }`, dynamic object key,
    //    comments, and branch selection using lexical bindings.
    let proc_complex = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: jq-advanced, version: '1.0.0' }
steps:
  - label: seed_n
    bind_as: n
    op: set
    value: 10
  - label: seed_k
    bind_as: k
    op: set
    value: "alpha"
  - label: seed_dyn
    bind_as: dyn_key
    op: set
    value: "computed_field"
  - label: branch_with_lex
    bind_as: picked
    op: match
    discriminant:
      source: expression
      expr: '($n + 5) as $limit | if $limit == 15 then "high" else "low" end'
    branches:
      - when_variant: high
        steps:
          - op: set
            value: '${ 2 as $m | ($n * $m) }'
      - when_variant: low
        steps:
          - op: set
            value: 0
  - label: compute
    op: set
    value:
      picked: '${ $picked }'
      shadow_chain: '${ ($n + 1) as $n | $n * 2 }'
      scoped_return: '${ (1 as $n | $n + 100) + $n }'
      destructured: '${ { alpha: 7, pair: [3, 4] } as { ($k): $v, pair: [$a, $b] } | $v + $a + $b + $n }'
      reduced: '${ reduce [1, 2, $n][] as $x ($n; . + $x) }'
      foreached: '${ [foreach [2, 3][] as $x ($n; . + $x; . * 10)] }'
      def_scoped: '${ def bump($d): $d + $n; bump(5) }'
      labeled: '${ [label $out | (1, 2, 3) | if . == 2 then break $out else . + $n end] }'
      interp_and_lit: '${ 99 as $n | "k=\($k), inner=\($n), lit=$n, esc=\"\($k)\"" }'
      nested_str_interp: '${ "outer-\("inner-\($k)")" }'
      shorthand_helper: '${ { $k, $n } }'
      shorthand_lex: '${ 77 as $n | { $k, $n } }'
      "${ $dyn_key }": '${ $k + "_ok" }'
      literal_outside: "plain $n as $x"
      commented: "${ 5 # comment $fake as $n\n + $n }"
"#,
        Field::Absent,
    )
    .expect("parse complex jq");

    let expected = json!({
        "picked": 20,
        "shadow_chain": 22,
        "scoped_return": 111,
        "destructured": 24,
        "reduced": 23,
        "foreached": [120, 150],
        "def_scoped": 15,
        "labeled": [11],
        "interp_and_lit": "k=alpha, inner=99, lit=$n, esc=\"alpha\"",
        "nested_str_interp": "outer-inner-alpha",
        "shorthand_helper": { "k": "alpha", "n": 10 },
        "shorthand_lex": { "k": "alpha", "n": 77 },
        "computed_field": "alpha_ok",
        "literal_outside": "plain $n as $x",
        "commented": 15
    });

    let helper_complex = match rt
        .run_json(&proc_complex, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("helper complex failed: {other:?}"),
    };
    assert_eq!(helper_complex, expected);

    let complex_yaml = match rt.export_portable(&proc_complex) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("complex jq procedure must be portable: {diagnostics:?}")
        }
    };
    let complex_wf = parse_workflow_yaml(&complex_yaml).expect("parse complex export");
    let std_complex = engine
        .execute(&complex_wf, json!({}))
        .await
        .expect("exec complex export");
    assert_eq!(
        std_complex.status,
        StatusPhase::Completed,
        "complex export faulted: {:?}",
        std_complex.error
    );
    assert_eq!(std_complex.output, Some(expected));

    // 3. Undefined helper variable faults with Expression Error (400) on BOTH paths
    let proc_undef = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: undef-var, version: '1.0.0' }
steps:
  - label: read_missing
    op: return
    value: '${ $never_bound }'
"#,
        Field::Absent,
    )
    .expect("parse undef");
    let undef_helper = rt
        .run_json(&proc_undef, json!({}), &HostResources::empty())
        .await;
    match undef_helper {
        ProcedureOutcome::Faulted { failure, .. } => {
            assert_eq!(failure.underlying_error.status, 400);
        }
        other => panic!("expected helper fault for undefined var: {other:?}"),
    }
    let undef_yaml = match rt.export_portable(&proc_undef) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        other => panic!("syntactically valid jq should lower: {other:?}"),
    };
    let undef_wf = parse_workflow_yaml(&undef_yaml).expect("parse undef export");
    let undef_std = engine.execute(&undef_wf, json!({})).await.expect("exec");
    assert_eq!(undef_std.status, StatusPhase::Faulted);
    assert_eq!(undef_std.error.as_ref().map(|e| e.status), Some(400));

    // 4. All unsupported expression/export classes produce precise NonPortable diagnostics
    let nonportable_cases = [
        (
            "broken_expr",
            r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: bad-jq, version: '1.0.0' }
steps:
  - label: broken_expr
    op: set
    value: '${ 1 + + ) }'
"#,
            "helper.expr.syntax",
        ),
        (
            "unterminated_tpl",
            r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: bad-tpl, version: '1.0.0' }
steps:
  - label: unterminated_tpl
    op: set
    value: 'prefix ${ $x'
"#,
            "helper.expr.syntax",
        ),
        (
            "module_directive",
            r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: mod-jq, version: '1.0.0' }
steps:
  - label: module_directive
    op: set
    value: '${ import "foo" as foo; . }'
"#,
            "helper.expr.module",
        ),
        (
            "reserved_binding",
            r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: res-bind, version: '1.0.0' }
steps:
  - label: reserved_binding
    bind_as: __ow_secret
    op: set
    value: 1
"#,
            "helper.expr.reserved_name",
        ),
        (
            "stray_break",
            r#"
document: { dsl: '1.1.0', namespace: jq-scope, name: stray-brk, version: '1.0.0' }
steps:
  - label: stray_break
    op: break
"#,
            "helper.control_flow",
        ),
    ];

    for (expected_label, yaml_src, expected_cap) in nonportable_cases {
        let proc_bad = parse_procedure_yaml(yaml_src, Field::Absent).expect("parse bad proc");
        match rt.export_portable(&proc_bad) {
            PortableExportOutcome::Executable { .. } => {
                panic!("case '{expected_label}' must NOT export as executable")
            }
            PortableExportOutcome::NonPortable { diagnostics, .. } => {
                assert!(
                    !diagnostics.is_empty(),
                    "case '{expected_label}' missing diagnostics"
                );
                assert_eq!(
                    diagnostics[0].label.as_deref(),
                    Some(expected_label),
                    "case '{expected_label}' label mismatch"
                );
                assert_eq!(diagnostics[0].step_path, "/steps/0");
                assert_eq!(
                    diagnostics[0].capability, expected_cap,
                    "case '{expected_label}' capability mismatch: {:?}",
                    diagnostics[0]
                );
            }
        }
    }
}

#[tokio::test]
async fn loop_scope_restores_shadowed_item_index_early_exits_collect_override_and_resume() {
    // 1. Shadowed item/index restoration, outer update, null vs absent, and nested shadowing
    //    + match with break/continue restoring matched_as + collect_as overwriting shadowed name
    //    + 0-iteration loop preserving outer scope.
    let proc_scope = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: loop-scope, name: loop-scope, version: '1.0.0' }
steps:
  - label: init_tag
    bind_as: tag
    op: set
    value: "kept"
  - label: init_null_outer
    bind_as: nul_outer
    op: set
    value: null
  - label: init_acc
    bind_as: acc
    op: set
    value: 0
  - label: init_cleared
    bind_as: cleared
    op: set
    value: "will_become_null"
  - label: init_m
    bind_as: m_outer
    op: set
    value: "match_kept"
  - label: outer_loop
    op: for_each
    in_expr: '[1, 2]'
    item_as: tag
    index_as: idx
    collect: '$tag * 10 + $idx'
    collect_as: outer_col
    body:
      - label: inner_temp
        bind_as: loop_private
        op: set
        value: "secret"
      - label: update_acc
        bind_as: acc
        op: set
        value: '${ $acc + $tag }'
      - label: clear_outer
        bind_as: cleared
        op: set
        value: null
      - label: nested_shadow
        op: for_each
        in_expr: '[100, 200]'
        item_as: tag
        body:
          - label: bump_acc_nested
            bind_as: acc
            op: set
            value: '${ $acc + $tag }'
      - label: check_outer_item_restored
        bind_as: acc
        op: set
        value: '${ $acc + $tag }'
  - label: shadow_null_loop
    op: for_each
    in_expr: '["override"]'
    item_as: nul_outer
    body:
      - op: set
        value: '${ $nul_outer }'
  - label: empty_loop
    op: for_each
    in_expr: '[]'
    item_as: tag
    collect: '$tag'
    collect_as: empty_col
    body:
      - op: set
        value: "never"
  - label: break_with_match_shadow
    op: for_each
    in_expr: '[10, 20, 30]'
    item_as: tag
    collect: '$tag'
    collect_as: break_col
    body:
      - op: match
        matched_as: m_outer
        discriminant:
          source: expression
          expr: 'if $tag == 10 then "skip" elif $tag == 20 then "stop" else "keep" end'
        branches:
          - when_variant: skip
            steps:
              - op: continue
          - when_variant: stop
            steps:
              - op: break
          - when_variant: keep
            steps:
              - op: set
                value: '${ $tag }'
  - label: collect_overrides_shadowed_name
    bind_as: target_col
    op: set
    value: "before_collect"
  - label: loop_collect_override
    op: for_each
    in_expr: '[5, 6]'
    item_as: target_col
    collect: '$target_col * 2'
    collect_as: target_col
    body:
      - op: set
        value: '${ $target_col }'
  - label: check_locals_no_internal_leak
    op: return
    value:
      tag: '${ $tag }'
      acc: '${ $acc }'
      m_outer: '${ $m_outer }'
      outer_col: '${ $outer_col }'
      empty_col: '${ $empty_col }'
      break_col: '${ $break_col }'
      target_col: '${ $target_col }'
      nul_present: '${ $locals | has("nul_outer") }'
      nul_val: '${ $nul_outer }'
      cleared_present: '${ $locals | has("cleared") }'
      cleared_val: '${ $cleared }'
      idx_present: '${ $locals | has("idx") }'
      private_present: '${ $locals | has("loop_private") }'
      has_internal: '${ ($locals | keys | map(startswith("__ow_")) | any) }'
"#,
        Field::Absent,
    )
    .expect("parse scope proc");

    let expected = json!({
        "tag": "kept",
        "acc": 606,
        "m_outer": "match_kept",
        "outer_col": [10, 21],
        "empty_col": [],
        "break_col": [],
        "target_col": [10, 12],
        "nul_present": true,
        "nul_val": null,
        "cleared_present": true,
        "cleared_val": null,
        "idx_present": false,
        "private_present": false,
        "has_internal": false
    });

    let engine = WorkflowEngine::new();
    let rt = HelperRuntime::new(engine.clone());

    let helper_val = match rt
        .run_json(&proc_scope, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("helper scope failed: {other:?}"),
    };
    assert_eq!(helper_val, expected, "helper loop scope mismatch");

    let exported_yaml = match rt.export_portable(&proc_scope) {
        PortableExportOutcome::Executable { yaml, .. } => yaml,
        PortableExportOutcome::NonPortable { diagnostics, .. } => {
            panic!("scope proc must be portable: {diagnostics:?}")
        }
    };
    let exported_wf = parse_workflow_yaml(&exported_yaml).expect("parse exported scope");
    let std_rep = engine
        .execute(&exported_wf, json!({}))
        .await
        .expect("exec exported scope");
    assert_eq!(std_rep.status, StatusPhase::Completed);
    assert_eq!(
        std_rep.output,
        Some(expected),
        "exported loop scope mismatch"
    );

    // 2. Resumed checkpoint inside loop with shadowed `item_as: tag` restores outer `"kept"`
    let proc_resume = parse_procedure_yaml(
        r#"
document: { dsl: '1.1.0', namespace: loop-scope, name: resume-shadow, version: '1.0.0' }
steps:
  - label: init
    bind_as: tag
    op: set
    value: "kept"
  - label: init_sum
    bind_as: total
    op: set
    value: 0
  - label: loop
    op: for_each
    in_expr: '[1, 2]'
    item_as: tag
    index_as: idx
    body:
      - label: pause
        op: handoff
        payload: { seen: '${ $tag }', idx: '${ $idx }' }
      - label: add_after_resume
        bind_as: total
        op: set
        value: '${ $total + $tag }'
  - label: done
    op: return
    value:
      tag: '${ $tag }'
      total: '${ $total }'
      idx_present: '${ $locals | has("idx") }'
"#,
        Field::Absent,
    )
    .expect("parse resume shadow");
    let loader = ProcedureLoader::new();
    loader.register(proc_resume.clone()).expect("register");
    let res_rt = HelperRuntime::new(WorkflowEngine::new()).with_loader(loader);

    let cp1 = match res_rt
        .run_json(&proc_resume, json!({}), &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected first handoff: {other:?}"),
    };
    assert_eq!(cp1.handoff_payload, json!({ "seen": 1, "idx": 0 }));
    let cp1_roundtrip = serde_json::from_str(&serde_json::to_string(&cp1).unwrap()).unwrap();
    let cp2 = match res_rt
        .resume_checkpoint_json(cp1_roundtrip, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Suspended { checkpoint, .. } => checkpoint,
        other => panic!("expected second handoff: {other:?}"),
    };
    assert_eq!(cp2.handoff_payload, json!({ "seen": 2, "idx": 1 }));
    let final_val = match res_rt
        .resume_checkpoint_json(cp2, &HostResources::empty())
        .await
    {
        ProcedureOutcome::Completed { value, .. } => value,
        other => panic!("expected completed after resume: {other:?}"),
    };
    assert_eq!(
        final_val,
        json!({ "tag": "kept", "total": 3, "idx_present": false })
    );
}

struct ConcurrencyProbe {
    clock: Arc<VirtualClock>,
    t0: chrono::DateTime<Utc>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    events: Arc<Mutex<Vec<(String, i64)>>>,
    run_counter: Arc<AtomicUsize>,
}

impl NativeFunctionHandler for ConcurrencyProbe {
    fn invoke(
        &self,
        _name: &str,
        args: Value,
        _input: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, open_workflow::WorkflowError>> + Send>> {
        let clock = Arc::clone(&self.clock);
        let t0 = self.t0;
        let active = Arc::clone(&self.active);
        let peak = Arc::clone(&self.peak);
        let events = Arc::clone(&self.events);
        let run_counter = Arc::clone(&self.run_counter);
        Box::pin(async move {
            let phase = args["phase"].as_str().unwrap_or("?").to_owned();
            let elapsed = clock.now().signed_duration_since(t0).num_seconds();
            let mut run_id = 0usize;
            if phase == "start" {
                run_id = run_counter.fetch_add(1, Ordering::SeqCst);
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                let mut prev_peak = peak.load(Ordering::SeqCst);
                while cur > prev_peak {
                    match peak.compare_exchange(prev_peak, cur, Ordering::SeqCst, Ordering::SeqCst)
                    {
                        Ok(_) => break,
                        Err(actual) => prev_peak = actual,
                    }
                }
            } else if phase == "end" {
                active.fetch_sub(1, Ordering::SeqCst);
            }
            events.lock().unwrap().push((phase, elapsed));
            Ok(json!({ "at": elapsed, "run": run_id }))
        })
    }
}

async fn yield_turns() {
    for _ in 0..12 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn all_four_scheduling_modes_overlap_ordering_missed_ticks_and_cancellation() {
    let t0 = Utc.with_ymd_and_hms(2026, 12, 23, 12, 0, 0).unwrap();

    // 1. `every` fixed-interval with slow overlapping runs (interval=10s, duration=25s)
    {
        let clock = Arc::new(VirtualClock::new(t0));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(Mutex::new(Vec::new()));
        let probe = Arc::new(ConcurrencyProbe {
            clock: Arc::clone(&clock),
            t0,
            active: Arc::clone(&active),
            peak: Arc::clone(&peak),
            events: Arc::clone(&events),
            run_counter: Arc::new(AtomicUsize::new(0)),
        });
        let wf = parse_workflow_yaml(
            r#"
document: { dsl: '1.1.0', namespace: sched, name: every-overlap, version: '1.0.0' }
schedule:
  every: { seconds: 10 }
do:
  - markStart: { call: probe, with: { phase: start } }
  - work: { wait: { seconds: 25 } }
  - markEnd: { call: probe, with: { phase: end } }
"#,
        )
        .expect("parse every");

        let engine = WorkflowEngine::new()
            .with_clock(clock.clone())
            .with_native_handler("probe", probe);
        let scheduler = WorkflowScheduler::new(engine);
        let handle = tokio::spawn(async move {
            scheduler
                .run_scheduled_detailed(&wf, 3, SchedulerControl::new())
                .await
        });
        for _ in 0..10 {
            yield_turns().await;
            clock.advance(Duration::from_secs(5));
        }
        yield_turns().await;

        let records = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("every must complete at t=45s")
            .expect("join")
            .expect("records");
        assert_eq!(records.len(), 3);
        let starts: Vec<i64> = records
            .iter()
            .map(|r| r.started_at.signed_duration_since(t0).num_seconds())
            .collect();
        let ends: Vec<i64> = records
            .iter()
            .map(|r| r.completed_at.signed_duration_since(t0).num_seconds())
            .collect();
        assert_eq!(starts, vec![0, 10, 20]);
        assert_eq!(ends, vec![25, 35, 45]);
        assert_eq!(peak.load(Ordering::SeqCst), 3, "all 3 runs must overlap");
        assert_eq!(
            active.load(Ordering::SeqCst),
            0,
            "all active runs cleaned up"
        );
    }

    // 2. `every` out-of-order completion preserves launch order (Run 0=30s, Run 1=5s)
    {
        let clock = Arc::new(VirtualClock::new(t0));
        let run_counter = Arc::new(AtomicUsize::new(0));
        let probe = Arc::new(ConcurrencyProbe {
            clock: Arc::clone(&clock),
            t0,
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
            events: Arc::new(Mutex::new(Vec::new())),
            run_counter: Arc::clone(&run_counter),
        });
        let wf = parse_workflow_yaml(
            r#"
document: { dsl: '1.1.0', namespace: sched, name: every-order, version: '1.0.0' }
schedule:
  every: { seconds: 10 }
do:
  - idStep:
      call: probe
      with: { phase: start }
      export: { as: '${ { run: .run } }' }
  - delay:
      wait: '${ if $context.run == 0 then "PT30S" else "PT5S" end }'
  - done:
      set: { run: '${ $context.run }' }
"#,
        )
        .expect("parse order");
        let engine = WorkflowEngine::new()
            .with_clock(clock.clone())
            .with_native_handler("probe", probe);
        let scheduler = WorkflowScheduler::new(engine);
        let handle = tokio::spawn(async move {
            scheduler
                .run_scheduled_detailed(&wf, 2, SchedulerControl::new())
                .await
        });
        for _ in 0..7 {
            yield_turns().await;
            clock.advance(Duration::from_secs(5));
        }
        yield_turns().await;

        let records = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("finished")
            .expect("join")
            .expect("ok");
        assert_eq!(records[0].run_index, 0);
        assert_eq!(records[1].run_index, 1);
        assert_eq!(records[0].report.output, Some(json!({ "run": 0 })));
        assert_eq!(records[1].report.output, Some(json!({ "run": 1 })));
        assert_eq!(
            records[0]
                .completed_at
                .signed_duration_since(t0)
                .num_seconds(),
            30
        );
        assert_eq!(
            records[1]
                .completed_at
                .signed_duration_since(t0)
                .num_seconds(),
            15
        );
    }

    // 3. `every` missed-tick policy (`Burst` vs `Skip`) + cancellation mid-schedule
    {
        let wf = parse_workflow_yaml(
            r#"
document: { dsl: '1.1.0', namespace: sched, name: every-missed, version: '1.0.0' }
schedule:
  every: { seconds: 10 }
do:
  - tick: { set: { ok: true } }
"#,
        )
        .expect("parse missed");

        let burst_clock = Arc::new(VirtualClock::new(t0));
        let burst_sched =
            WorkflowScheduler::new(WorkflowEngine::new().with_clock(burst_clock.clone()))
                .with_missed_tick_policy(MissedTickPolicy::Burst);
        let wf_b = wf.clone();
        let h_b = tokio::spawn(async move {
            burst_sched
                .run_scheduled_detailed(&wf_b, 3, SchedulerControl::new())
                .await
        });
        yield_turns().await;
        burst_clock.advance(Duration::from_secs(35));
        yield_turns().await;
        let b_recs = tokio::time::timeout(Duration::from_secs(2), h_b)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let b_sched: Vec<i64> = b_recs
            .iter()
            .map(|r| r.scheduled_at.signed_duration_since(t0).num_seconds())
            .collect();
        assert_eq!(b_sched, vec![0, 10, 20]);

        let skip_clock = Arc::new(VirtualClock::new(t0));
        let skip_sched =
            WorkflowScheduler::new(WorkflowEngine::new().with_clock(skip_clock.clone()))
                .with_missed_tick_policy(MissedTickPolicy::Skip);
        let wf_s = wf.clone();
        let h_s = tokio::spawn(async move {
            skip_sched
                .run_scheduled_detailed(&wf_s, 3, SchedulerControl::new())
                .await
        });
        yield_turns().await;
        // Jump from 0s to 35s -> tick 10s wakes at 35s, then tick 20s is skipped to 30s!
        skip_clock.advance(Duration::from_secs(35));
        yield_turns().await;
        let s_recs = tokio::time::timeout(Duration::from_secs(2), h_s)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let s_sched: Vec<i64> = s_recs
            .iter()
            .map(|r| r.scheduled_at.signed_duration_since(t0).num_seconds())
            .collect();
        assert_eq!(
            s_sched,
            vec![0, 10, 30],
            "Skip policy must skip stale 20s tick to 30s"
        );

        // Cancellation mid-schedule cancels active runs cleanly and prevents further launches
        let cancel_clock = Arc::new(VirtualClock::new(t0));
        let wf_slow = parse_workflow_yaml(
            r#"
document: { dsl: '1.1.0', namespace: sched, name: every-cancel, version: '1.0.0' }
schedule:
  every: { seconds: 10 }
do:
  - slow: { wait: { seconds: 25 } }
"#,
        )
        .expect("parse slow");
        let ctrl = SchedulerControl::new();
        let ctrl_trigger = ctrl.clone();
        let cancel_sched =
            WorkflowScheduler::new(WorkflowEngine::new().with_clock(cancel_clock.clone()));
        let h_c =
            tokio::spawn(
                async move { cancel_sched.run_scheduled_detailed(&wf_slow, 5, ctrl).await },
            );
        yield_turns().await;
        cancel_clock.advance(Duration::from_secs(10));
        yield_turns().await;
        cancel_clock.advance(Duration::from_secs(5));
        yield_turns().await;
        ctrl_trigger.cancel();
        let c_recs = tokio::time::timeout(Duration::from_secs(2), h_c)
            .await
            .expect("cancelled scheduler must terminate promptly without waiting to t=25s")
            .unwrap()
            .unwrap();
        assert_eq!(
            c_recs.len(),
            2,
            "only runs 0 and 1 should have started before cancel at t=15s"
        );
        assert!(
            c_recs
                .iter()
                .all(|r| r.report.status == StatusPhase::Cancelled),
            "active runs must be cancelled cleanly: {:?}",
            c_recs.iter().map(|r| r.report.status).collect::<Vec<_>>()
        );
    }

    // 4. `after` fixed-delay: starts delay after completion, NO overlap, NO trailing sleep
    {
        let clock = Arc::new(VirtualClock::new(t0));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let probe = Arc::new(ConcurrencyProbe {
            clock: Arc::clone(&clock),
            t0,
            active: Arc::clone(&active),
            peak: Arc::clone(&peak),
            events: Arc::new(Mutex::new(Vec::new())),
            run_counter: Arc::new(AtomicUsize::new(0)),
        });
        let wf = parse_workflow_yaml(
            r#"
document: { dsl: '1.1.0', namespace: sched, name: after-delay, version: '1.0.0' }
schedule:
  after: { seconds: 10 }
do:
  - markStart: { call: probe, with: { phase: start } }
  - work: { wait: { seconds: 15 } }
  - markEnd: { call: probe, with: { phase: end } }
"#,
        )
        .expect("parse after");
        let engine = WorkflowEngine::new()
            .with_clock(clock.clone())
            .with_native_handler("probe", probe);
        let scheduler = WorkflowScheduler::new(engine);
        let handle = tokio::spawn(async move {
            scheduler
                .run_scheduled_detailed(&wf, 3, SchedulerControl::new())
                .await
        });
        // Advance only up to 65s (NOT 75s!) to prove there is NO trailing 10s sleep after final run!
        for _ in 0..13 {
            yield_turns().await;
            clock.advance(Duration::from_secs(5));
        }
        yield_turns().await;

        let records = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("after must complete at t=65s with no trailing sleep")
            .unwrap()
            .unwrap();
        let starts: Vec<i64> = records
            .iter()
            .map(|r| r.started_at.signed_duration_since(t0).num_seconds())
            .collect();
        let ends: Vec<i64> = records
            .iter()
            .map(|r| r.completed_at.signed_duration_since(t0).num_seconds())
            .collect();
        assert_eq!(starts, vec![0, 25, 50]);
        assert_eq!(ends, vec![15, 40, 65]);
        assert_eq!(
            peak.load(Ordering::SeqCst),
            1,
            "after runs must never overlap"
        );
    }

    // 5. `cron` schedule triggers on calendar ticks independently of slow run overlap
    {
        let clock = Arc::new(VirtualClock::new(t0));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let probe = Arc::new(ConcurrencyProbe {
            clock: Arc::clone(&clock),
            t0,
            active: Arc::clone(&active),
            peak: Arc::clone(&peak),
            events: Arc::new(Mutex::new(Vec::new())),
            run_counter: Arc::new(AtomicUsize::new(0)),
        });
        let wf = parse_workflow_yaml(
            r#"
document: { dsl: '1.1.0', namespace: sched, name: cron-overlap, version: '1.0.0' }
schedule:
  cron: '*/5 * * * *'
do:
  - markStart: { call: probe, with: { phase: start } }
  - work: { wait: { minutes: 7 } }
  - markEnd: { call: probe, with: { phase: end } }
"#,
        )
        .expect("parse cron");
        let engine = WorkflowEngine::new()
            .with_clock(clock.clone())
            .with_native_handler("probe", probe);
        let scheduler = WorkflowScheduler::new(engine);
        let handle = tokio::spawn(async move {
            scheduler
                .run_scheduled_detailed(&wf, 2, SchedulerControl::new())
                .await
        });
        for _ in 0..18 {
            yield_turns().await;
            clock.advance(Duration::from_secs(60));
        }
        yield_turns().await;

        let records = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("cron must complete by +17m")
            .unwrap()
            .unwrap();
        let starts: Vec<i64> = records
            .iter()
            .map(|r| r.started_at.signed_duration_since(t0).num_minutes())
            .collect();
        let ends: Vec<i64> = records
            .iter()
            .map(|r| r.completed_at.signed_duration_since(t0).num_minutes())
            .collect();
        assert_eq!(starts, vec![5, 10]);
        assert_eq!(ends, vec![12, 17]);
        assert_eq!(
            peak.load(Ordering::SeqCst),
            2,
            "cron runs must overlap when duration > cadence"
        );
    }

    // 6. `on` event-driven scheduling launches concurrently on event arrival + supports cancel
    {
        let clock = Arc::new(VirtualClock::new(t0));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let probe = Arc::new(ConcurrencyProbe {
            clock: Arc::clone(&clock),
            t0,
            active: Arc::clone(&active),
            peak: Arc::clone(&peak),
            events: Arc::new(Mutex::new(Vec::new())),
            run_counter: Arc::new(AtomicUsize::new(0)),
        });
        let wf = parse_workflow_yaml(
            r#"
document: { dsl: '1.1.0', namespace: sched, name: event-overlap, version: '1.0.0' }
schedule:
  on:
    one:
      with: { type: 'com.test.job' }
  read: data
do:
  - markStart:
      call: probe
      with: { phase: start }
      export: { as: '${ { job: $workflow.input[0].job } }' }
  - work: { wait: { seconds: 20 } }
  - markEnd:
      call: probe
      with: { phase: end }
  - out:
      set: { doneJob: '${ $context.job }' }
"#,
        )
        .expect("parse on");
        let engine = WorkflowEngine::new()
            .with_clock(clock.clone())
            .with_native_handler("probe", probe);
        let bus = Arc::clone(&engine.event_bus);
        let scheduler = WorkflowScheduler::new(engine);
        let handle = tokio::spawn(async move {
            scheduler
                .run_scheduled_detailed(&wf, 2, SchedulerControl::new())
                .await
        });
        yield_turns().await;
        bus.publish(
            CloudEvent::new("src", "com.test.job", clock.now()).with_data(json!({ "job": "A" })),
        );
        yield_turns().await;
        clock.advance(Duration::from_secs(5));
        yield_turns().await;
        bus.publish(
            CloudEvent::new("src", "com.test.job", clock.now()).with_data(json!({ "job": "B" })),
        );
        for _ in 0..5 {
            yield_turns().await;
            clock.advance(Duration::from_secs(5));
        }
        yield_turns().await;

        let records = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("on scheduler must complete by t=25s")
            .unwrap()
            .unwrap();
        assert_eq!(records[0].report.output, Some(json!({ "doneJob": "A" })));
        assert_eq!(records[1].report.output, Some(json!({ "doneJob": "B" })));
        assert_eq!(
            records[0]
                .started_at
                .signed_duration_since(t0)
                .num_seconds(),
            0
        );
        assert_eq!(
            records[1]
                .started_at
                .signed_duration_since(t0)
                .num_seconds(),
            5
        );
        assert_eq!(
            peak.load(Ordering::SeqCst),
            2,
            "event-triggered runs must overlap"
        );
    }

    // 7. Build portability assertion: shared adapter locator points inside active target dir
    let adapter = common::resolve_adapter_binary();
    assert!(adapter.is_file());
    if let Ok(ext_dir) = std::env::var("CARGO_TARGET_DIR")
        && !ext_dir.trim().is_empty()
    {
        let ext_canon = std::path::PathBuf::from(&ext_dir)
            .canonicalize()
            .expect("canonical ext dir");
        assert!(
            adapter.canonicalize().unwrap().starts_with(&ext_canon),
            "adapter {} must reside under CARGO_TARGET_DIR {}",
            adapter.display(),
            ext_canon.display()
        );
    }
}
