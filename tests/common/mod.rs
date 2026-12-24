use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

static ADAPTER_BIN: OnceLock<PathBuf> = OnceLock::new();

pub fn resolve_adapter_binary() -> PathBuf {
    ADAPTER_BIN.get_or_init(build_and_locate_adapter).clone()
}

fn build_and_locate_adapter() -> PathBuf {
    let (target_dir, is_release) = active_target_layout();
    let mut cmd = Command::new(env!("CARGO"));
    cmd.args([
        "build",
        "--locked",
        "--example",
        "open-workflow-adapter",
        "--message-format=json-render-diagnostics",
    ]);
    cmd.arg("--target-dir").arg(&target_dir);
    if is_release {
        cmd.arg("--release");
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

    let output = cmd
        .output()
        .expect("failed to invoke cargo to build open-workflow-adapter example");
    assert!(
        output.status.success(),
        "failed building open-workflow-adapter example:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).expect("cargo json output must be UTF-8");
    let mut executable: Option<PathBuf> = None;
    for line in stdout.lines() {
        let Ok(msg) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if msg.get("reason").and_then(Value::as_str) != Some("compiler-artifact") {
            continue;
        }
        let Some(target) = msg.get("target") else {
            continue;
        };
        let is_adapter =
            target.get("name").and_then(Value::as_str) == Some("open-workflow-adapter");
        let is_example = target
            .get("kind")
            .and_then(Value::as_array)
            .is_some_and(|kinds| kinds.iter().any(|k| k.as_str() == Some("example")));
        if is_adapter
            && is_example
            && let Some(exe) = msg.get("executable").and_then(Value::as_str)
        {
            executable = Some(PathBuf::from(exe));
        }
    }

    let resolved = executable.expect(
        "cargo build --message-format=json did not emit an executable path for example open-workflow-adapter",
    );
    assert!(
        resolved.is_file(),
        "resolved adapter binary does not exist: {}",
        resolved.display()
    );
    let canon_target = target_dir
        .canonicalize()
        .unwrap_or_else(|_| target_dir.clone());
    let canon_resolved = resolved.canonicalize().unwrap_or_else(|_| resolved.clone());
    assert!(
        canon_resolved.starts_with(&canon_target),
        "adapter binary {} is outside active Cargo target directory {}",
        canon_resolved.display(),
        canon_target.display()
    );
    resolved
}

fn active_target_layout() -> (PathBuf, bool) {
    let exe = std::env::current_exe().expect("cannot determine current test executable path");
    let deps_dir = exe.parent().expect("test executable has no parent dir");
    let profile_dir = if deps_dir.file_name().and_then(|n| n.to_str()) == Some("deps") {
        deps_dir.parent().expect("deps dir has no profile parent")
    } else {
        deps_dir
    };
    let is_release = profile_dir.file_name().and_then(|n| n.to_str()) == Some("release");

    if let Ok(env_dir) = std::env::var("CARGO_TARGET_DIR")
        && !env_dir.trim().is_empty()
    {
        let p = PathBuf::from(&env_dir);
        let abs = if p.is_absolute() {
            p
        } else {
            Path::new(env!("CARGO_MANIFEST_DIR")).join(p)
        };
        return (abs, is_release);
    }

    let inferred_target_dir = profile_dir
        .parent()
        .expect("profile dir has no target_dir parent")
        .to_path_buf();
    (inferred_target_dir, is_release)
}
