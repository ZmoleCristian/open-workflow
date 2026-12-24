use crate::config::{Field, first_vec, lookup_btree};
use crate::error::RuntimeError;
use crate::helpers::model::{Procedure, parse_procedure_json, parse_procedure_yaml};
use crate::model::WorkflowRef;
use semver::Version;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

#[derive(Debug, Clone)]
pub struct ProcedureLoader {
    procedures: Arc<RwLock<BTreeMap<WorkflowRef, Procedure>>>,
}

impl ProcedureLoader {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            procedures: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    fn read_lock(&self) -> RwLockReadGuard<'_, BTreeMap<WorkflowRef, Procedure>> {
        match self.procedures.read() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "procedure loader read lock poisoned");
                poisoned.into_inner()
            }
        }
    }

    fn write_lock(&self) -> RwLockWriteGuard<'_, BTreeMap<WorkflowRef, Procedure>> {
        match self.procedures.write() {
            Ok(locked) => locked,
            Err(poisoned) => {
                tracing::warn!(error = %poisoned, "procedure loader write lock poisoned");
                poisoned.into_inner()
            }
        }
    }

    pub fn register(&self, procedure: Procedure) -> Result<WorkflowRef, RuntimeError> {
        procedure.validate()?;
        let key = procedure.workflow_ref();
        let mut guard: RwLockWriteGuard<'_, BTreeMap<WorkflowRef, Procedure>> = self.write_lock();
        if let Field::Present(existing) = lookup_btree(&guard, &key) {
            let existing_src = format_source_path(&existing.source_path);
            let new_src = format_source_path(&procedure.source_path);
            return Err(RuntimeError::Registry {
                message: format!(
                    "conflicting procedure definition '{}': already loaded from {existing_src}, conflict in {new_src}",
                    key.qualified_name()
                ),
            });
        }
        guard.insert(key.clone(), procedure);
        Ok(key)
    }

    pub fn load_file(&self, path: &Path) -> Result<Procedure, RuntimeError> {
        let raw = fs::read_to_string(path).map_err(|err| RuntimeError::Io {
            message: format!("failed reading procedure '{}': {err}", path.display()),
        })?;
        let trimmed = raw.trim_start();
        let is_json = trimmed.starts_with('{') || has_json_extension(path);
        let proc = if is_json {
            parse_procedure_json(&raw, Field::Present(path.to_path_buf()))?
        } else {
            parse_procedure_yaml(&raw, Field::Present(path.to_path_buf()))?
        };
        let registered = self.register(proc.clone())?;
        assert_eq!(registered, proc.workflow_ref());
        Ok(proc)
    }

    pub fn load_directory(&self, dir: &Path) -> Result<Vec<WorkflowRef>, RuntimeError> {
        let mut entries: Vec<PathBuf> = Vec::new();
        for item in fs::read_dir(dir)? {
            let entry = item?;
            let path = entry.path();
            if path.is_file() && is_procedure_file(&path) {
                entries.push(path);
            }
        }
        entries.sort();
        let mut loaded = Vec::with_capacity(entries.len());
        for path in entries {
            let proc = self.load_file(&path)?;
            loaded.push(proc.workflow_ref());
        }
        Ok(loaded)
    }

    pub fn resolve(
        &self,
        namespace: &str,
        name: &str,
        version: &str,
    ) -> Result<Procedure, RuntimeError> {
        let guard: RwLockReadGuard<'_, BTreeMap<WorkflowRef, Procedure>> = self.read_lock();
        if version != "latest" {
            let key = WorkflowRef {
                namespace: namespace.to_owned(),
                name: name.to_owned(),
                version: version.to_owned(),
            };
            return match lookup_btree(&guard, &key) {
                Field::Present(proc) => Ok(proc.clone()),
                Field::Absent => Err(RuntimeError::Registry {
                    message: format!("missing procedure '{namespace}/{name}/{version}'"),
                }),
            };
        }
        let mut best: Field<(Version, Procedure)> = Field::Absent;
        for (wf_ref, proc) in guard.iter() {
            if wf_ref.namespace == namespace && wf_ref.name == name {
                let parsed = match Version::parse(&wf_ref.version) {
                    Ok(v) => v,
                    Err(err) => {
                        tracing::warn!(error = %err, version = %wf_ref.version, "skipping non-semver procedure version");
                        continue;
                    }
                };
                let replace = match &best {
                    Field::Present((cur, _)) => parsed > *cur,
                    Field::Absent => true,
                };
                if replace {
                    best = Field::Present((parsed, proc.clone()));
                }
            }
        }
        match best {
            Field::Present((_, proc)) => Ok(proc),
            Field::Absent => Err(RuntimeError::Registry {
                message: format!("missing procedure '{namespace}/{name}/latest'"),
            }),
        }
    }
}

fn has_json_extension(path: &Path) -> bool {
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        return false;
    };
    ext.eq_ignore_ascii_case("json")
}

fn is_procedure_file(path: &Path) -> bool {
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        return false;
    };
    ext.eq_ignore_ascii_case("yaml")
        || ext.eq_ignore_ascii_case("yml")
        || ext.eq_ignore_ascii_case("json")
}

fn format_source_path(source: &Option<PathBuf>) -> String {
    match first_vec(source.as_slice()) {
        Field::Present(path) => path.display().to_string(),
        Field::Absent => "<in-memory>".to_owned(),
    }
}
