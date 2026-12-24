use crate::error::WorkflowError;
use crate::model::{ContainerCleanup, ContainerPullPolicy, RunReturnMode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
#[cfg(feature = "process")]
use std::process::Stdio;
#[cfg(feature = "process")]
use tokio::io::AsyncWriteExt;
#[cfg(feature = "process")]
use tokio::process::Command;

pub type ProcessFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessResult {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl ProcessResult {
    pub fn format_return(&self, mode: &RunReturnMode) -> Value {
        match mode {
            RunReturnMode::StandardOutput => Value::String(self.stdout.clone()),
            RunReturnMode::StandardError => Value::String(self.stderr.clone()),
            RunReturnMode::ExitCode => Value::from(self.code),
            RunReturnMode::All => {
                let mut map = Map::new();
                map.insert("code".to_owned(), Value::from(self.code));
                map.insert("stdout".to_owned(), Value::String(self.stdout.clone()));
                map.insert("stderr".to_owned(), Value::String(self.stderr.clone()));
                Value::Object(map)
            }
            RunReturnMode::Discard => Value::Null,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ShellExecution {
    pub command: String,
    pub stdin: Option<String>,
    pub arguments: Vec<String>,
    pub directory: Option<String>,
    pub environment: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct ScriptExecution {
    pub language: String,
    pub code: String,
    pub stdin: Option<String>,
    pub arguments: Map<String, Value>,
    pub environment: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct ContainerExecution {
    pub image: String,
    pub name: String,
    pub command: Option<String>,
    pub ports: BTreeMap<String, String>,
    pub volumes: BTreeMap<String, String>,
    pub environment: BTreeMap<String, String>,
    pub stdin: Option<String>,
    pub arguments: Vec<String>,
    pub cleanup: ContainerCleanup,
    pub pull_policy: ContainerPullPolicy,
}

#[derive(Debug, Clone)]
pub enum ShellGovernance {
    AllowAll,
    AllowList(HashSet<String>),
    Disabled,
}

impl ShellGovernance {
    pub fn check_allowed(&self, command: &str) -> Result<(), WorkflowError> {
        match self {
            Self::AllowAll => Ok(()),
            Self::Disabled => Err(WorkflowError::authorization(
                "shell execution is disabled by runtime policy",
            )),
            Self::AllowList(allowed) => {
                let first_token = match command.split_whitespace().next() {
                    Some(token) => token,
                    None => {
                        return Err(WorkflowError::validation("empty shell command"));
                    }
                };
                if !allowed.contains(first_token) {
                    return Err(WorkflowError::authorization(format!(
                        "shell command '{first_token}' is not in the runtime allowlist"
                    )));
                }
                Ok(())
            }
        }
    }
}

pub trait ProcessRunner: Send + Sync {
    fn run_shell(
        &self,
        spec: ShellExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>>;
    fn run_script(
        &self,
        spec: ScriptExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>>;
    fn run_container(
        &self,
        spec: ContainerExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>>;
}

#[derive(Debug, Clone, Default)]
pub struct DisabledProcessRunner;

impl ProcessRunner for DisabledProcessRunner {
    fn run_shell(
        &self,
        _spec: ShellExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::configuration(
                "capability 'process' is disabled in this build (enable the 'process' Cargo feature)",
            ))
        })
    }

    fn run_script(
        &self,
        _spec: ScriptExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::configuration(
                "capability 'process' is disabled in this build (enable the 'process' Cargo feature)",
            ))
        })
    }

    fn run_container(
        &self,
        _spec: ContainerExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        Box::pin(async move {
            Err(WorkflowError::configuration(
                "capability 'process' is disabled in this build (enable the 'process' Cargo feature)",
            ))
        })
    }
}

#[cfg(feature = "process")]
#[derive(Debug, Clone)]
pub struct LocalProcessRunner {
    pub shell_governance: ShellGovernance,
}

#[cfg(feature = "process")]
impl LocalProcessRunner {
    pub fn new(shell_governance: ShellGovernance) -> Self {
        Self { shell_governance }
    }
}

#[cfg(feature = "process")]
impl ProcessRunner for LocalProcessRunner {
    fn run_shell(
        &self,
        spec: ShellExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        Box::pin(async move {
            self.shell_governance.check_allowed(&spec.command)?;
            let mut cmd = Command::new("sh");
            cmd.arg("-c").arg(&spec.command).arg("--");
            for arg in &spec.arguments {
                cmd.arg(arg);
            }
            for dir in spec.directory.iter() {
                cmd.current_dir(dir);
            }
            for (k, v) in &spec.environment {
                cmd.env(k, v);
            }
            execute_command(cmd, spec.stdin).await
        })
    }

    fn run_script(
        &self,
        spec: ScriptExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        Box::pin(async move {
            let (program, full_code) = prepare_script(&spec)?;
            let mut cmd = Command::new(program);
            match program {
                "node" => {
                    cmd.arg("-e").arg(&full_code);
                }
                "python3" => {
                    cmd.arg("-c").arg(&full_code);
                }
                other => {
                    return Err(WorkflowError::configuration(format!(
                        "unsupported script interpreter '{other}'"
                    )));
                }
            }
            for (k, v) in &spec.environment {
                cmd.env(k, v);
            }
            execute_command(cmd, spec.stdin).await
        })
    }

    fn run_container(
        &self,
        spec: ContainerExecution,
    ) -> ProcessFuture<'_, Result<ProcessResult, WorkflowError>> {
        Box::pin(async move {
            let mut cmd = Command::new("docker");
            cmd.arg("run").arg("-i").arg("--name").arg(&spec.name);
            match spec.cleanup {
                ContainerCleanup::Always => {
                    cmd.arg("--rm");
                }
                ContainerCleanup::Never | ContainerCleanup::Eventually => {}
            }
            match spec.pull_policy {
                ContainerPullPolicy::Always => {
                    cmd.arg("--pull=always");
                }
                ContainerPullPolicy::Never => {
                    cmd.arg("--pull=never");
                }
                ContainerPullPolicy::IfNotPresent => {
                    cmd.arg("--pull=missing");
                }
            }
            for (host, container) in &spec.ports {
                cmd.arg("-p").arg(format!("{host}:{container}"));
            }
            for (host, container) in &spec.volumes {
                cmd.arg("-v").arg(format!("{host}:{container}"));
            }
            for (k, v) in &spec.environment {
                cmd.arg("-e").arg(format!("{k}={v}"));
            }
            cmd.arg(&spec.image);
            for command in spec.command.iter() {
                cmd.arg("sh").arg("-c").arg(command).arg("--");
            }
            for arg in &spec.arguments {
                cmd.arg(arg);
            }
            execute_command(cmd, spec.stdin).await
        })
    }
}

#[cfg(feature = "process")]
fn prepare_script(spec: &ScriptExecution) -> Result<(&'static str, String), WorkflowError> {
    let args_json = serde_json::to_string(&spec.arguments)
        .map_err(|err| WorkflowError::runtime(format!("script arguments encode error: {err}")))?;
    match spec.language.as_str() {
        "js" | "javascript" => {
            let mut preamble = format!("const __ow_args = {args_json};\n");
            for key in spec.arguments.keys() {
                preamble.push_str(&format!("const {key} = __ow_args[{key:?}];\n"));
            }
            preamble.push_str(&spec.code);
            Ok(("node", preamble))
        }
        "python" | "py" => {
            let mut preamble =
                format!("import json as __ow_json\n__ow_args = __ow_json.loads({args_json:?})\n");
            for key in spec.arguments.keys() {
                preamble.push_str(&format!("{key} = __ow_args[{key:?}]\n"));
            }
            preamble.push_str(&spec.code);
            Ok(("python3", preamble))
        }
        other => Err(WorkflowError::configuration(format!(
            "unsupported script language '{other}', expected 'js' or 'python'"
        ))),
    }
}

#[cfg(feature = "process")]
async fn execute_command(
    mut cmd: Command,
    stdin_payload: Option<String>,
) -> Result<ProcessResult, WorkflowError> {
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|err| WorkflowError::runtime(format!("failed to spawn process: {err}")))?;
    for input_data in stdin_payload.iter() {
        let Some(mut handle) = child.stdin.take() else {
            return Err(WorkflowError::runtime("child process stdin unavailable"));
        };
        handle
            .write_all(input_data.as_bytes())
            .await
            .map_err(|err| {
                WorkflowError::runtime(format!("failed writing process stdin: {err}"))
            })?;
    }
    let output = child
        .wait_with_output()
        .await
        .map_err(|err| WorkflowError::runtime(format!("failed waiting on process: {err}")))?;
    let stdout = String::from_utf8(output.stdout)
        .map_err(|err| WorkflowError::runtime(format!("process output was not UTF-8: {err}")))?;
    let stderr = String::from_utf8(output.stderr).map_err(|err| {
        WorkflowError::runtime(format!("process error output was not UTF-8: {err}"))
    })?;
    let code = match output.status.code() {
        Some(exit_code) => exit_code,
        None => {
            return Err(WorkflowError::runtime("process terminated by signal"));
        }
    };
    Ok(ProcessResult {
        code,
        stdout,
        stderr,
    })
}
