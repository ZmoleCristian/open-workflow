#![deny(unused_must_use)]
#![deny(for_loops_over_fallibles)]
#![deny(dead_code)]
#![deny(unused_variables)]
#![deny(unused_assignments)]

pub mod clock;
pub mod config;
pub mod error;
pub mod events;
pub mod expression;
#[cfg(feature = "helpers")]
pub mod helpers;
pub mod model;
pub mod process;
pub mod progress;
pub mod runtime;
pub mod schema;
pub mod transport;

pub use config::{RuntimeDescriptorConfig, TARGET_DSL_VERSION};
pub use error::{RuntimeError, WorkflowError};
pub use model::{
    Workflow, WorkflowRef, parse_task_yaml, parse_workflow_json, parse_workflow_str,
    parse_workflow_value, parse_workflow_yaml, validate_workflow,
};
pub use progress::{Operation, ProgressEvent, ProgressPhase, StepProgress};
pub use runtime::{
    ControlState, DefaultCatalogStore, ExecutionControl, ExecutionReport, MissedTickPolicy,
    NativeFunctionHandler, ScheduledRunRecord, SchedulerControl, StatusPhase, WorkflowEngine,
    WorkflowRegistry, WorkflowScheduler,
};
