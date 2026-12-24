use crate::clock::{Clock, next_cron_occurrence};
use crate::config::{Field, FieldSlot, empty_json_object, inspect_slot};
use crate::error::{RuntimeError, WorkflowError};
use crate::events::{CloudEvent, CorrelationState, event_matches_filter};
use crate::expression::EvalScope;
use crate::model::{EvaluateMode, EventConsumptionStrategy, Schedule, Workflow};
use crate::runtime::context::{resolve_duration_spec, wait_until_cancelled};
use crate::runtime::state::{ControlState, ExecutionControl, ExecutionReport, WorkflowEngine};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissedTickPolicy {
    Burst,
    Skip,
}

#[derive(Debug, Clone)]
pub struct SchedulerControl {
    control: ExecutionControl,
}

impl SchedulerControl {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            control: ExecutionControl::new(),
        }
    }

    pub fn cancel(&self) {
        self.control.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.control.current() == ControlState::Cancelled
    }

    pub fn subscribe(&self) -> watch::Receiver<ControlState> {
        self.control.subscribe()
    }
}

#[derive(Debug, Clone)]
pub struct ScheduledRunRecord {
    pub run_index: usize,
    pub scheduled_at: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub completed_at: DateTime<Utc>,
    pub report: ExecutionReport,
}

pub struct WorkflowScheduler {
    engine: WorkflowEngine,
    missed_tick_policy: MissedTickPolicy,
}

impl WorkflowScheduler {
    pub fn new(engine: WorkflowEngine) -> Self {
        Self {
            engine,
            missed_tick_policy: MissedTickPolicy::Burst,
        }
    }

    pub fn with_missed_tick_policy(mut self, policy: MissedTickPolicy) -> Self {
        self.missed_tick_policy = policy;
        self
    }

    pub async fn run_scheduled(
        &self,
        workflow: &Workflow,
        max_runs: usize,
    ) -> Result<Vec<ExecutionReport>, RuntimeError> {
        let records = self
            .run_scheduled_detailed(workflow, max_runs, SchedulerControl::new())
            .await?;
        Ok(records.into_iter().map(|r| r.report).collect())
    }

    pub async fn run_scheduled_detailed(
        &self,
        workflow: &Workflow,
        max_runs: usize,
        control: SchedulerControl,
    ) -> Result<Vec<ScheduledRunRecord>, RuntimeError> {
        let sched_slot = FieldSlot {
            inner: workflow.schedule.clone(),
        };
        let Field::Present(schedule) = inspect_slot(&sched_slot) else {
            return Err(RuntimeError::Validation {
                message: "workflow does not define a schedule".to_owned(),
            });
        };
        if max_runs == 0 {
            return Ok(Vec::new());
        }
        if let Field::Present(strategy) = inspect_slot(&FieldSlot {
            inner: schedule.on.clone(),
        }) {
            return self
                .run_event_scheduled(workflow, schedule, strategy, max_runs, control)
                .await;
        }
        if let Field::Present(every_spec) = inspect_slot(&FieldSlot {
            inner: schedule.every.clone(),
        }) {
            let scope = EvalScope::new(EvaluateMode::Strict);
            let interval = resolve_duration_spec(every_spec, &empty_json_object(), &scope)?;
            return self.run_every(workflow, interval, max_runs, control).await;
        }
        if let Field::Present(after_spec) = inspect_slot(&FieldSlot {
            inner: schedule.after.clone(),
        }) {
            let scope = EvalScope::new(EvaluateMode::Strict);
            let delay = resolve_duration_spec(after_spec, &empty_json_object(), &scope)?;
            return self.run_after(workflow, delay, max_runs, control).await;
        }
        if let Field::Present(cron_expr) = inspect_slot(&FieldSlot {
            inner: schedule.cron.clone(),
        }) {
            return self.run_cron(workflow, cron_expr, max_runs, control).await;
        }
        Err(RuntimeError::Validation {
            message: "schedule has no trigger configured".to_owned(),
        })
    }

    async fn run_every(
        &self,
        workflow: &Workflow,
        interval: Duration,
        max_runs: usize,
        control: SchedulerControl,
    ) -> Result<Vec<ScheduledRunRecord>, RuntimeError> {
        if interval.is_zero() {
            return Err(RuntimeError::Validation {
                message: "schedule.every interval must be greater than zero".to_owned(),
            });
        }
        let chrono_interval =
            ChronoDuration::from_std(interval).map_err(|err| RuntimeError::Validation {
                message: format!("schedule.every duration out of range: {err}"),
            })?;
        let mut cancel_rx = control.subscribe();
        let mut join_set: JoinSet<Result<ScheduledRunRecord, RuntimeError>> = JoinSet::new();
        let mut active_controls: Vec<ExecutionControl> = Vec::with_capacity(max_runs);
        let mut next_tick = self.engine.clock.now();

        for run_idx in 0..max_runs {
            if control.is_cancelled() {
                break;
            }
            if run_idx > 0 {
                let now = self.engine.clock.now();
                if now < next_tick {
                    let wait = chrono_to_std_positive(next_tick - now);
                    if sleep_or_cancel(self.engine.clock.as_ref(), wait, &mut cancel_rx).await {
                        break;
                    }
                } else if self.missed_tick_policy == MissedTickPolicy::Skip {
                    next_tick = advance_skipped_tick(next_tick, chrono_interval, now);
                    let cur = self.engine.clock.now();
                    if cur < next_tick {
                        let wait = chrono_to_std_positive(next_tick - cur);
                        if sleep_or_cancel(self.engine.clock.as_ref(), wait, &mut cancel_rx).await {
                            break;
                        }
                    }
                }
            }
            let scheduled_at = next_tick;
            next_tick += chrono_interval;
            spawn_scheduled_run(
                &self.engine,
                workflow,
                run_idx,
                scheduled_at,
                empty_json_object(),
                &mut active_controls,
                &mut join_set,
            );
        }

        drain_scheduled_runs(join_set, &active_controls, &control, &mut cancel_rx).await
    }

    async fn run_after(
        &self,
        workflow: &Workflow,
        delay: Duration,
        max_runs: usize,
        control: SchedulerControl,
    ) -> Result<Vec<ScheduledRunRecord>, RuntimeError> {
        let mut cancel_rx = control.subscribe();
        let mut records = Vec::with_capacity(max_runs);

        for run_idx in 0..max_runs {
            if control.is_cancelled() {
                break;
            }
            let scheduled_at = self.engine.clock.now();
            let run_ctrl = ExecutionControl::new();
            let run_ctrl_cancel = run_ctrl.clone();
            let mut forward_rx = control.subscribe();
            let forward_handle = tokio::spawn(async move {
                wait_until_cancelled(&mut forward_rx).await;
                run_ctrl_cancel.cancel();
            });
            let report_res = self
                .engine
                .execute_with_control(workflow, empty_json_object(), run_ctrl)
                .await;
            forward_handle.abort();
            let report = report_res?;
            let completed_at = self.engine.clock.now();
            records.push(ScheduledRunRecord {
                run_index: run_idx,
                scheduled_at,
                started_at: scheduled_at,
                completed_at,
                report,
            });
            if run_idx + 1 < max_runs
                && !control.is_cancelled()
                && !delay.is_zero()
                && sleep_or_cancel(self.engine.clock.as_ref(), delay, &mut cancel_rx).await
            {
                break;
            }
        }
        Ok(records)
    }

    async fn run_cron(
        &self,
        workflow: &Workflow,
        cron_expr: &str,
        max_runs: usize,
        control: SchedulerControl,
    ) -> Result<Vec<ScheduledRunRecord>, RuntimeError> {
        let mut cancel_rx = control.subscribe();
        let mut join_set: JoinSet<Result<ScheduledRunRecord, RuntimeError>> = JoinSet::new();
        let mut active_controls: Vec<ExecutionControl> = Vec::with_capacity(max_runs);
        let mut cursor = self.engine.clock.now();

        for run_idx in 0..max_runs {
            if control.is_cancelled() {
                break;
            }
            let mut next = next_cron_occurrence(cron_expr, cursor)?;
            let now = self.engine.clock.now();
            if now < next {
                let wait = chrono_to_std_positive(next - now);
                if sleep_or_cancel(self.engine.clock.as_ref(), wait, &mut cancel_rx).await {
                    break;
                }
            } else if self.missed_tick_policy == MissedTickPolicy::Skip {
                loop {
                    let candidate = next_cron_occurrence(cron_expr, next)?;
                    if candidate <= now {
                        next = candidate;
                    } else {
                        break;
                    }
                }
            }
            cursor = next;
            spawn_scheduled_run(
                &self.engine,
                workflow,
                run_idx,
                next,
                empty_json_object(),
                &mut active_controls,
                &mut join_set,
            );
        }

        drain_scheduled_runs(join_set, &active_controls, &control, &mut cancel_rx).await
    }

    async fn run_event_scheduled(
        &self,
        workflow: &Workflow,
        schedule: &Schedule,
        strategy: &EventConsumptionStrategy,
        max_runs: usize,
        control: SchedulerControl,
    ) -> Result<Vec<ScheduledRunRecord>, RuntimeError> {
        let mut rx = self.engine.event_bus.subscribe();
        let mut cancel_rx = control.subscribe();
        let mut join_set: JoinSet<Result<ScheduledRunRecord, RuntimeError>> = JoinSet::new();
        let mut active_controls: Vec<ExecutionControl> = Vec::with_capacity(max_runs);
        let scope = EvalScope::new(workflow.evaluate.mode.clone());

        for run_idx in 0..max_runs {
            if control.is_cancelled() {
                break;
            }
            let triggered = tokio::select! {
                res = collect_trigger_events(&mut rx, strategy, schedule, &scope) => res?,
                () = wait_until_cancelled(&mut cancel_rx) => break,
            };
            let scheduled_at = self.engine.clock.now();
            spawn_scheduled_run(
                &self.engine,
                workflow,
                run_idx,
                scheduled_at,
                Value::Array(triggered),
                &mut active_controls,
                &mut join_set,
            );
        }

        drain_scheduled_runs(join_set, &active_controls, &control, &mut cancel_rx).await
    }
}

fn spawn_scheduled_run(
    engine: &WorkflowEngine,
    workflow: &Workflow,
    run_index: usize,
    scheduled_at: DateTime<Utc>,
    input: Value,
    active_controls: &mut Vec<ExecutionControl>,
    join_set: &mut JoinSet<Result<ScheduledRunRecord, RuntimeError>>,
) {
    let eng = engine.clone();
    let wf = workflow.clone();
    let run_ctrl = ExecutionControl::new();
    active_controls.push(run_ctrl.clone());
    join_set.spawn(async move {
        let started_at = eng.clock.now();
        let report = eng.execute_with_control(&wf, input, run_ctrl).await?;
        let completed_at = eng.clock.now();
        Ok(ScheduledRunRecord {
            run_index,
            scheduled_at,
            started_at,
            completed_at,
            report,
        })
    });
}

async fn drain_scheduled_runs(
    mut join_set: JoinSet<Result<ScheduledRunRecord, RuntimeError>>,
    active_controls: &[ExecutionControl],
    control: &SchedulerControl,
    cancel_rx: &mut watch::Receiver<ControlState>,
) -> Result<Vec<ScheduledRunRecord>, RuntimeError> {
    let mut forwarded_cancel = false;
    if control.is_cancelled() {
        cancel_all_runs(active_controls);
        forwarded_cancel = true;
    }
    let mut records = Vec::with_capacity(join_set.len());
    while !join_set.is_empty() {
        let joined = if forwarded_cancel {
            join_set.join_next().await
        } else {
            tokio::select! {
                item = join_set.join_next() => item,
                () = wait_until_cancelled(cancel_rx) => {
                    cancel_all_runs(active_controls);
                    forwarded_cancel = true;
                    continue;
                }
            }
        };
        let Some(task_res) = joined else {
            break;
        };
        match task_res {
            Ok(Ok(record)) => records.push(record),
            Ok(Err(err)) => {
                cancel_all_runs(active_controls);
                join_set.abort_all();
                loop {
                    let Some(aborted) = join_set.join_next().await else {
                        break;
                    };
                    match aborted {
                        Ok(Ok(rec)) => {
                            tracing::warn!(
                                run_index = rec.run_index,
                                "discarded completed scheduled run during error cleanup"
                            );
                        }
                        Ok(Err(drop_err)) => {
                            tracing::warn!(error = %drop_err, "scheduled run failed during cleanup");
                        }
                        Err(join_err) => {
                            tracing::warn!(error = %join_err, "scheduled task aborted during cleanup");
                        }
                    }
                }
                return Err(err);
            }
            Err(join_err) => {
                cancel_all_runs(active_controls);
                join_set.abort_all();
                return Err(RuntimeError::WorkflowFault(WorkflowError::runtime(
                    format!("scheduled workflow task join error: {join_err}"),
                )));
            }
        }
    }
    records.sort_by_key(|rec| rec.run_index);
    Ok(records)
}

fn cancel_all_runs(controls: &[ExecutionControl]) {
    for ctrl in controls {
        ctrl.cancel();
    }
}

async fn sleep_or_cancel(
    clock: &dyn Clock,
    duration: Duration,
    cancel_rx: &mut watch::Receiver<ControlState>,
) -> bool {
    tokio::select! {
        () = clock.sleep(duration) => false,
        () = wait_until_cancelled(cancel_rx) => true,
    }
}

fn advance_skipped_tick(
    mut tick: DateTime<Utc>,
    interval: ChronoDuration,
    now: DateTime<Utc>,
) -> DateTime<Utc> {
    while tick + interval <= now {
        tick += interval;
    }
    tick
}

fn chrono_to_std_positive(delta: ChronoDuration) -> Duration {
    match delta.to_std() {
        Ok(dur) => dur,
        Err(err) => {
            tracing::warn!(error = %err, "scheduled sleep delta non-positive");
            Duration::ZERO
        }
    }
}

async fn collect_trigger_events(
    rx: &mut broadcast::Receiver<CloudEvent>,
    strategy: &EventConsumptionStrategy,
    schedule: &Schedule,
    scope: &EvalScope,
) -> Result<Vec<Value>, WorkflowError> {
    let mut correlation = CorrelationState::new();
    let empty = empty_json_object();
    match strategy {
        EventConsumptionStrategy::One(filter) => loop {
            let ev = recv_schedule_event(rx).await?;
            if event_matches_filter(&ev, filter, &empty, scope, &mut correlation)? {
                return Ok(vec![ev.read_as(&schedule.read)?]);
            }
        },
        EventConsumptionStrategy::Any { filters, .. } => loop {
            let ev = recv_schedule_event(rx).await?;
            let matched = if filters.is_empty() {
                true
            } else {
                let mut found = false;
                for filter in filters {
                    if event_matches_filter(&ev, filter, &empty, scope, &mut correlation)? {
                        found = true;
                        break;
                    }
                }
                found
            };
            if matched {
                return Ok(vec![ev.read_as(&schedule.read)?]);
            }
        },
        EventConsumptionStrategy::All(filters) => {
            let mut matched = vec![false; filters.len()];
            let mut out = Vec::with_capacity(filters.len());
            while matched.iter().any(|done| !done) {
                let ev = recv_schedule_event(rx).await?;
                for (idx, filter) in filters.iter().enumerate() {
                    if !matched[idx]
                        && event_matches_filter(&ev, filter, &empty, scope, &mut correlation)?
                    {
                        matched[idx] = true;
                        out.push(ev.read_as(&schedule.read)?);
                        break;
                    }
                }
            }
            Ok(out)
        }
    }
}

async fn recv_schedule_event(
    rx: &mut broadcast::Receiver<CloudEvent>,
) -> Result<CloudEvent, WorkflowError> {
    loop {
        match rx.recv().await {
            Ok(ev) => return Ok(ev),
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                tracing::warn!(skipped, "scheduler event subscriber lagged");
            }
            Err(broadcast::error::RecvError::Closed) => {
                return Err(WorkflowError::runtime("scheduler event channel closed"));
            }
        }
    }
}
