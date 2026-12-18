//! Reconcile workspace-owned reservations independently of admission.
//! Never block the snapshot pipe on a worker's backoff or group shutdown.
use super::*;
use outreach_live::local_run::{RESERVATION, Recovered, Reservation, wall_time};
use std::{
    collections::BTreeMap,
    thread::{Scope, ScopedJoinHandle},
    time::Instant,
};

pub(super) fn records(runs: &Path, target: &str) -> Result<Vec<Reservation>> {
    if !runs.try_exists()? {
        return Ok(Vec::new());
    }
    let mut records = Vec::new();
    for entry in runs.read_dir()? {
        let entry = entry?;
        if entry.file_type()?.is_dir()
            && let Ok(Some(saved)) = Reservation::load(&entry.path())
            && saved.id == entry.file_name().to_string_lossy()
            && saved.target == target
        {
            records.push(saved);
        }
    }
    Ok(records)
}

fn candidate(record: &Reservation) -> Candidate {
    Candidate {
        id: record.id.clone(),
        revision: record.revision,
    }
}

pub(super) struct Host<'a, E> {
    pub exec: &'a E,
    pub root: &'a str,
    pub cancel: &'a Path,
    pub interval: Duration,
}

impl<E: Exec> Host<'_, E> {
    pub fn recover(
        &self,
        dir: &Path,
        mut saved: Reservation,
        current: &Value,
        wait: bool,
        deadline: Instant,
    ) -> Result<Recovered> {
        let old = dir.join("binding.json");
        let local = fs::read_to_string(&old)
            .ok()
            .and_then(|s| CanonValue::parse(&s).ok())
            .map(CanonValue::into_value);
        let obsolete = !current.is_null()
            && (current["task_revision"] != saved.revision
                || local
                    .as_ref()
                    .is_some_and(|b| b["request_hash"] != current["request_hash"]));
        let id = saved.id.clone();
        let owner = saved.owner.clone();
        let run = Run {
            exec: self.exec,
            directory: dir,
            root: self.root,
            id: &id,
            revision: saved.revision,
            cancel: self.cancel,
            interval: self.interval,
            token: &owner,
            deadline,
        };
        let outcome = run.recover(&mut saved, obsolete, wait)?;
        // Keep previous evidence together and out of a new revision's
        // staging path. A directory unrelated to this record stays intact.
        if obsolete
            && let Some(binding) = local
            && binding["task_id"] == id
            && binding["task_revision"] == saved.revision
            && !dir.join("staged.json").exists()
        {
            let backup = tempfile::Builder::new()
                .prefix("obsolete-")
                .tempdir_in(dir)?
                .keep();
            for name in [
                "result.json",
                "parsed.json",
                "parsed.sha256",
                "deliverables",
                "polish",
                "codex.jsonl",
                "codex.stderr.log",
                "prompt.txt",
                "context.json",
                "local-result.json",
                "binding.json",
            ] {
                let path = dir.join(name);
                if path.is_symlink() || path.try_exists()? {
                    fs::rename(path, backup.join(name))?;
                }
            }
        }
        Ok(outcome)
    }
}

enum Sweep {
    Busy,
    Done(Recovered),
    Pending,
    Failed,
}

impl<E: Exec> Host<'_, E> {
    fn sweep(&self, runs: &Path, saved: Reservation, current: &Value, deadline: Instant) -> Sweep {
        let task = candidate(&saved);
        let dir = runs.join(&task.id);
        let lock = dir.join(".lock");
        if lock.is_symlink() {
            return Sweep::Pending;
        }
        let Ok(lock) = File::options().append(true).create(true).open(lock) else {
            return Sweep::Pending;
        };
        if lock.try_lock().is_err() {
            return Sweep::Busy;
        }
        // The snapshot scan is advisory. Recheck the handle under flock.
        let Ok(Some(locked)) = Reservation::load(&dir) else {
            return Sweep::Busy;
        };
        if locked.owner != saved.owner || locked.id != task.id || locked.revision != task.revision {
            return Sweep::Busy;
        }
        let first = locked.pending_since.is_none();
        match self.recover(&dir, locked, current, false, deadline) {
            Ok(outcome) => Sweep::Done(outcome),
            Err(error) => {
                let pending = dir.join(RESERVATION).exists();
                if first && !self.cancel.exists() {
                    let (stage, class, reason) = if pending {
                        (
                            "cleanup",
                            "CleanupUnconfirmed",
                            "Remote cleanup unconfirmed",
                        )
                    } else {
                        ("remote", "GateError", "Remote execution failed")
                    };
                    let fields = object([
                        ("stage", string(stage)),
                        ("exception_class", string(class)),
                        ("message", string(reason)),
                    ]);
                    if let Some(class) = error
                        .downcast_ref::<NyxRejection>()
                        .or_else(|| error.source()?.downcast_ref())
                    {
                        let _ = write_diagnostic(
                            &diagnostic(&dir.join("attempts"), task.revision, self.cancel),
                            class,
                            true,
                        );
                    }
                    let _ = record_failure(runs, &task, self.cancel, &fields);
                }
                if pending {
                    Sweep::Pending
                } else {
                    Sweep::Failed
                }
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Recovery<'scope> {
    workers: BTreeMap<Candidate, ScopedJoinHandle<'scope, Sweep>>,
    pending: BTreeMap<Candidate, Instant>,
    missing: BTreeSet<Candidate>,
    pub failures: Vec<Candidate>,
    pub ready: BTreeSet<Candidate>,
}

impl<'scope> Recovery<'scope> {
    pub fn reconcile<'env: 'scope, E: Exec + Sync>(
        &mut self,
        scope: &'scope Scope<'scope, 'env>,
        host: &'scope Host<'_, E>,
        runs: &'scope Path,
        snapshot: &Value,
        active: &mut BTreeSet<String>,
        grace: Duration,
    ) -> Result<BTreeSet<String>> {
        let cutoff = monotonic()
            .checked_add(grace)
            .ok_or("Invalid cleanup timeout")?;
        self.failures.clear();
        for (i, task) in candidates(&snapshot["failed"])?.into_iter().enumerate() {
            if snapshot["failed"][i]["stage"] == "cleanup" {
                // Never infer success from a missing handle. No worker may
                // reconstruct ownership by reading a remote lock.
                if !runs.join(&task.id).join(RESERVATION).exists() {
                    self.missing.insert(task.clone());
                }
                self.pending.entry(task).or_insert(cutoff);
            }
        }
        let completed: Vec<_> = self
            .workers
            .iter()
            .filter(|(_, handle)| handle.is_finished())
            .map(|(task, _)| task.clone())
            .collect();
        for task in completed {
            let status = self
                .workers
                .remove(&task)
                .unwrap()
                .join()
                .unwrap_or(Sweep::Pending);
            match status {
                Sweep::Pending => {
                    self.pending.entry(task).or_insert(cutoff);
                }
                Sweep::Busy => (),
                Sweep::Done(outcome) => {
                    self.pending.remove(&task);
                    if outcome == Recovered::Collected {
                        self.ready.insert(task);
                    }
                }
                Sweep::Failed => {
                    self.pending.remove(&task);
                    self.failures.push(task);
                }
            }
        }
        let mut blocked = BTreeSet::new();
        for saved in records(runs, &host.exec.target(host.root))? {
            let task = candidate(&saved);
            self.missing.remove(&task);
            if active.contains(&task.id)
                || !self.workers.contains_key(&task) && !unlocked(&runs.join(&task.id))
            {
                continue;
            }
            blocked.insert(task.id.clone());
            if saved.pending_since.is_some() {
                self.pending.entry(task.clone()).or_insert(cutoff);
            }
            if !saved.cleanup && saved.pending_since.is_none() {
                active.insert(task.id.clone());
            }
            if self.workers.contains_key(&task)
                || self.expired()
                || saved.retry_at.is_some_and(|t| t > wall_time())
            {
                continue;
            }
            let current = snapshot["current"][&task.id].clone();
            if !saved.cleanup && current.is_null() && snapshot["snapshot_ok"] != true {
                continue;
            }
            let deadline = self.pending.get(&task).copied().unwrap_or(cutoff);
            self.workers.insert(
                task,
                scope.spawn(move || host.sweep(runs, saved, &current, deadline)),
            );
        }
        self.pending.retain(|task, _| {
            self.missing.contains(task)
                || blocked.contains(&task.id)
                || self.workers.contains_key(task)
        });
        blocked.extend(
            self.workers
                .keys()
                .chain(self.pending.keys())
                .map(|c| c.id.clone()),
        );
        Ok(blocked)
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub fn expired(&self) -> bool {
        self.pending.values().any(|&t| monotonic() >= t)
    }

    // The operator reads live records again after the worker drain. Only
    // unconfirmed effects with no readable handle need an extra report.
    pub fn missing(&self) -> Vec<Value> {
        self.missing
            .iter()
            .map(|c| string(format!("{}-r{}", c.id, c.revision)))
            .collect()
    }

    pub fn pause(&self, interval: Duration) -> Duration {
        self.pending.values().min().map_or(interval, |t| {
            interval.min(t.saturating_duration_since(monotonic()))
        })
    }
}
