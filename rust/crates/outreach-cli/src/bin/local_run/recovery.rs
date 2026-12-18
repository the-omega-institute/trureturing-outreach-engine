//! Reconcile workspace-owned reservations independently of admission.
//! Never block the snapshot pipe on a worker's backoff or group shutdown.
use super::*;
use outreach_live::local_run::{RESERVATION, Recovered, Reservation, wall_time};
use std::{
    collections::BTreeMap,
    thread::{Scope, ScopedJoinHandle},
    time::Instant,
};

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
        if saved.target != self.exec.target(self.root) {
            return Err("Remote task is already reserved".into());
        }
        let result = run.recover(&mut saved, obsolete, wait);
        issues::observe(
            dir,
            &candidate(&saved),
            self.cancel,
            result.as_ref().err().map(|e| e.as_ref()),
        );
        let outcome = result?;
        // Keep previous evidence together and out of a new revision's
        // staging path. A directory unrelated to this record stays intact.
        if obsolete
            && let Some(binding) = local
            && binding["task_id"] == id
            && binding["task_revision"] == saved.revision
            && !dir.join("staged.json").exists()
        {
            preserve_obsolete(dir)?;
        }
        Ok(outcome)
    }
}

fn preserve_obsolete(dir: &Path) -> Result<()> {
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
        RESERVATION,
    ] {
        let path = dir.join(name);
        if path.is_symlink() || path.try_exists()? {
            fs::rename(path, backup.join(name))?;
        }
    }
    Ok(())
}

// The local task directory is shared by successive revisions. Keep an
// unresolved handle with its original inputs. Never use it for a new run.
fn preserve_quarantined(dir: &Path, task: &Candidate, target: &str) -> Result<()> {
    let _lock = task_lock(dir)?;
    if !issues::path(dir, task.revision).is_file() || dir.join("staged.json").try_exists()? {
        return Ok(());
    }
    let binding = dir.join("binding.json");
    // A previous snapshot may have preserved the old revision before
    // a memory check deferred admission of its successor.
    if !binding.try_exists()? {
        return Ok(());
    }
    if !binding.symlink_metadata()?.is_file() {
        return Ok(());
    }
    let local = CanonValue::parse(&fs::read_to_string(binding)?)?.into_value();
    if local["task_id"] != task.id || local["task_revision"] != task.revision {
        return Ok(());
    }
    if let Some(saved) = Reservation::load(dir)?
        && (candidate(&saved) != *task || saved.target != target)
    {
        return Ok(());
    }
    preserve_obsolete(dir)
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
        let Ok(_lock) = task_lock(&dir) else {
            return Sweep::Busy;
        };
        // The snapshot scan is advisory. Recheck the handle under flock.
        let Ok(Some(locked)) = Reservation::load(&dir) else {
            return Sweep::Busy;
        };
        if locked.owner != saved.owner || locked.id != task.id || locked.revision != task.revision {
            return Sweep::Busy;
        }
        if locked.target != self.exec.target(self.root) {
            return Sweep::Busy;
        }
        let first = !locked.failure_counted;
        match self.recover(&dir, locked, current, false, deadline) {
            Ok(outcome) => Sweep::Done(outcome),
            Err(error) => {
                let pending = dir.join(RESERVATION).exists();
                if first && !self.cancel.exists() && !issues::orphan(&dir, task.revision) {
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
                    if record_failure(runs, &task, self.cancel, &fields).is_ok()
                        && let Ok(Some(mut record)) = Reservation::load(&dir)
                        && record.owner == saved.owner
                    {
                        let _ = record.mark_counted(&dir);
                    }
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
    pub issues: issues::Inventory,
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
        let target = host.exec.target(host.root);
        self.issues = issues::scan(runs, &target, Some(host.cancel))?;
        for task in &self.issues.blocked {
            if !active.contains(&task.id)
                && !self.workers.contains_key(task)
                && snapshot["current"][&task.id]["task_revision"]
                    .as_u64()
                    .is_some_and(|n| n > task.revision)
                && preserve_quarantined(&runs.join(&task.id), task, &target).is_err()
            {
                blocked.insert(task.id.clone());
            }
        }
        for saved in std::mem::take(&mut self.issues.owned) {
            let task = candidate(&saved);
            if active.contains(&task.id) || self.issues.blocked.contains(&task) {
                continue;
            }
            blocked.insert(task.id.clone());
            if saved.pending_since.is_some() {
                self.pending.entry(task.clone()).or_insert(cutoff);
            }
            if !saved.cleanup {
                active.insert(task.id.clone());
            }
            if self.workers.contains_key(&task) || !unlocked(&runs.join(&task.id)) {
                continue;
            }
            let deadline = self.pending.get(&task).copied().unwrap_or(cutoff);
            if monotonic() >= deadline {
                let dir = runs.join(&task.id);
                if let Ok(lock) = task_lock(&dir)
                    && let Ok(Some(check)) = Reservation::load(&dir)
                    && check.owner == saved.owner
                    && check.target == saved.target
                    && check.revision == saved.revision
                    && check.id == saved.id
                {
                    let _ = issues::quarantine(&dir, &task, host.cancel, issues::EXPIRED);
                    active.remove(&task.id);
                    self.issues.block(task, issues::EXPIRED);
                    drop(lock);
                }
                continue;
            }
            if saved.retry_at.is_some_and(|t| t > wall_time()) {
                continue;
            }
            let current = snapshot["current"][&task.id].clone();
            if !saved.cleanup && current.is_null() && snapshot["snapshot_ok"] != true {
                continue;
            }
            self.workers.insert(
                task,
                scope.spawn(move || host.sweep(runs, saved, &current, deadline)),
            );
        }
        self.pending.retain(|task, _| {
            !self.issues.blocked.contains(task)
                && (blocked.contains(&task.id) || self.workers.contains_key(task))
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

    pub fn pause(&self, interval: Duration) -> Duration {
        let now = monotonic();
        self.pending
            .values()
            .filter(|&&t| t > now)
            .min()
            .map_or(interval, |t| interval.min(t.saturating_duration_since(now)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Probe(&'static str);
    impl Exec for Probe {
        fn execute(&self, script: &str) -> Result<String> {
            if script.contains("group_alive()") {
                return Ok(String::new());
            }
            if script.contains("echo absent") {
                if self.0 == "offline" {
                    return Err(io::Error::from(io::ErrorKind::ConnectionReset).into());
                }
                return Ok(self.0.into());
            }
            Err("No logs".into())
        }
        fn pause(&self, _: Duration, _: Option<&Path>) {}
    }

    fn fixture(runs: &Path, retry: u64) -> PathBuf {
        let dir = runs.join("job");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("binding.json"), "{}").unwrap();
        let record = object([
            ("task_id", string("job")),
            ("task_revision", Value::from(1)),
            ("owner", string("synthetic")),
            ("pid", Value::from(4242)),
            ("target_sha256", string(Probe("").target("root"))),
            ("binding_sha256", string(sha256(b"{}"))),
            ("expires_ms", Value::from(u64::MAX)),
            ("cleanup", Value::Bool(false)),
            ("pending_ms", Value::from(1)),
            ("failure_counted", Value::Bool(false)),
            ("retry_ms", Value::from(retry)),
        ]);
        fs::write(
            dir.join(RESERVATION),
            dumps(&record, SerializeOptions::default()).unwrap(),
        )
        .unwrap();
        dir
    }

    #[test]
    fn transient_active_alternation_and_terminal_failure_cost_one_attempt() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = fixture(runs, 0);
        let cancel = runs.join("cancel");
        for reply in [
            "offline",
            "active 4242",
            "offline",
            "active 4242",
            "failed 4242",
        ] {
            let host = Host {
                exec: &Probe(reply),
                root: "root",
                cancel: &cancel,
                interval: Duration::ZERO,
            };
            let saved = Reservation::load(&dir).unwrap().unwrap();
            let status = host.sweep(
                runs,
                saved,
                &Value::Null,
                monotonic() + Duration::from_secs(60),
            );
            match reply {
                "offline" => assert!(matches!(status, Sweep::Pending)),
                "active 4242" => {
                    assert!(matches!(status, Sweep::Done(Recovered::Running)));
                    let saved = Reservation::load(&dir).unwrap().unwrap();
                    assert!(saved.failure_counted && saved.pending_since.is_none());
                }
                _ => assert!(matches!(status, Sweep::Failed)),
            }
            assert!(dir.join("attempts/r1-1").is_file());
            assert!(!dir.join("attempts/r1-2").exists());
        }
        assert!(!dir.join(RESERVATION).exists());
    }

    #[test]
    fn deferred_execution_occupies_capacity_and_expiry_is_revision_specific() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = fixture(runs, u64::MAX);
        let cancel = runs.join("cancel");
        let host = Host {
            exec: &Probe("offline"),
            root: "root",
            cancel: &cancel,
            interval: Duration::ZERO,
        };
        std::thread::scope(|scope| {
            let mut recovery = Recovery::default();
            let mut active = BTreeSet::new();
            let task = Candidate {
                id: "job".into(),
                revision: 1,
            };
            recovery
                .reconcile(
                    scope,
                    &host,
                    runs,
                    &Value::Null,
                    &mut active,
                    Duration::from_secs(60),
                )
                .unwrap();
            assert!(active.contains("job"));
            recovery.pending.insert(task.clone(), monotonic());
            for _ in 0..2 {
                active.clear();
                recovery
                    .reconcile(
                        scope,
                        &host,
                        runs,
                        &Value::Null,
                        &mut active,
                        Duration::from_secs(60),
                    )
                    .unwrap();
                assert_eq!(recovery.pending_count(), 0);
                assert!(recovery.issues.blocked.contains(&task));
                assert!(!recovery.issues.blocked.contains(&Candidate {
                    id: "job".into(),
                    revision: 2
                }));
            }
            assert!(active.is_empty());
            assert!(dir.join(RESERVATION).exists());
            assert_eq!(recovery.issues.unresolved["job-r1"], issues::EXPIRED);
        });
    }

    #[test]
    fn quarantined_handle_is_preserved_before_successor_admission() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = fixture(runs, 0);
        fs::write(
            dir.join("binding.json"),
            r#"{"task_id":"job","task_revision":1}"#,
        )
        .unwrap();
        let cancel = runs.join("cancel");
        let host = Host {
            exec: &Probe("offline"),
            root: "root",
            cancel: &cancel,
            interval: Duration::ZERO,
        };
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        issues::quarantine(&dir, &task, &cancel, issues::EXPIRED).unwrap();
        let snapshot = CanonValue::parse(r#"{"current":{"job":{"task_revision":2}}}"#)
            .unwrap()
            .into_value();
        std::thread::scope(|scope| {
            let mut recovery = Recovery::default();
            let blocked = recovery
                .reconcile(
                    scope,
                    &host,
                    runs,
                    &snapshot,
                    &mut BTreeSet::new(),
                    Duration::from_secs(60),
                )
                .unwrap();
            assert!(blocked.is_empty());
            assert!(
                recovery
                    .reconcile(
                        scope,
                        &host,
                        runs,
                        &snapshot,
                        &mut BTreeSet::new(),
                        Duration::from_secs(60)
                    )
                    .unwrap()
                    .is_empty()
            );
            assert!(available(
                runs,
                &Candidate {
                    id: "job".into(),
                    revision: 2
                }
            ));
            assert!(recovery.issues.blocked.contains(&task));
        });
        assert!(!dir.join("binding.json").exists());
        assert!(
            dir.read_dir()
                .unwrap()
                .flatten()
                .any(|entry| entry.path().join(RESERVATION).is_file())
        );
    }

    #[test]
    fn invalid_and_misdirected_handles_are_visible_and_untouched() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = fixture(runs, 0);
        let bad = runs.join("broken");
        fs::create_dir(&bad).unwrap();
        fs::write(bad.join(RESERVATION), "private malformed input").unwrap();
        let inventory = issues::scan(runs, "different", None).unwrap();
        assert!(inventory.owned.is_empty());
        assert_eq!(
            inventory.unresolved["job-r1"],
            "Different remote service, principal or root"
        );
        assert_eq!(inventory.unresolved["broken"], "Invalid local reservation");
        assert_eq!(dir.read_dir().unwrap().count(), 2);
        assert_eq!(
            fs::read_to_string(bad.join(RESERVATION)).unwrap(),
            "private malformed input"
        );
    }
}
