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
    ] {
        let path = dir.join(name);
        if path.is_symlink() || path.try_exists()? {
            fs::rename(path, backup.join(name))?;
        }
    }
    Ok(())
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
    // A deferred reservation is pending but has no grace deadline until
    // the first failed sweep after its Retry-After.
    pending: BTreeMap<Candidate, Option<Instant>>,
    pub issues: issues::Inventory,
    pub failures: Vec<Candidate>,
    pub ready: BTreeSet<Candidate>,
    pub resuming: BTreeSet<Candidate>,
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
        self.resuming.clear();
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
                    self.pending.entry(task).or_default().get_or_insert(cutoff);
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
        self.issues = issues::scan(runs, &target, Some((host.cancel, &snapshot["current"])))?;
        for task in &self.issues.blocked {
            blocked.insert(task.id.clone());
        }
        for saved in std::mem::take(&mut self.issues.owned) {
            let task = candidate(&saved);
            // Re-admit only the same selected task through normal pool limits.
            // Never sweep a resumable pre-launch upload as an abandoned worker.
            if !active.contains(&task.id)
                && !blocked.contains(&task.id)
                && !self.workers.contains_key(&task)
                && snapshot["ordered"].as_array().is_some_and(|items| {
                    items
                        .iter()
                        .any(|item| item["id"] == task.id && item["revision"] == task.revision)
                })
                && saved.resumable(
                    &runs.join(&task.id),
                    &target,
                    &snapshot["current"][&task.id],
                )
                && attempts_available(runs, &task)
            {
                // A native worker can outlive its pool while holding the
                // inherited flock. Leave its reservation alone for this poll.
                if unlocked(&runs.join(&task.id)) {
                    self.resuming.insert(task);
                } else {
                    blocked.insert(task.id.clone());
                    active.insert(task.id);
                }
                continue;
            }
            // The remote lock spans revisions. Neither a cleanup request nor
            // quarantine proves the group stopped or frees the task directory.
            blocked.insert(task.id.clone());
            if !active.insert(task.id.clone()) {
                continue;
            }
            let expired = wall_time() >= saved.expires;
            let quarantined = self.issues.blocked.contains(&task);
            if quarantined && !expired {
                continue;
            }
            if saved.pending_since.is_some() {
                self.pending.entry(task.clone()).or_default();
            }
            if let Some(at) = saved.retry_at {
                self.pending.insert(task.clone(), None);
                if at > wall_time() {
                    continue;
                }
            }
            if self.workers.contains_key(&task) || !unlocked(&runs.join(&task.id)) {
                continue;
            }
            let mut deadline = self.pending.get(&task).copied().flatten().unwrap_or(cutoff);
            if !quarantined && monotonic() >= deadline {
                let dir = runs.join(&task.id);
                if let Ok(lock) = task_lock(&dir)
                    && let Ok(Some(check)) = Reservation::load(&dir)
                    && check.owner == saved.owner
                    && check.target == saved.target
                    && check.revision == saved.revision
                    && check.id == saved.id
                    && check.retry_at.is_none()
                    && check.pending_since.is_some()
                {
                    let _ = issues::quarantine(&dir, &task, host.cancel, issues::EXPIRED);
                    self.issues.block(task.clone(), issues::EXPIRED);
                    drop(lock);
                }
                if !expired {
                    continue;
                }
                deadline = cutoff;
            }
            let current = snapshot["current"][&task.id].clone();
            if !expired && !saved.cleanup && current.is_null() && snapshot["snapshot_ok"] != true {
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
            .flatten()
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
                if self.0 == "offline" {
                    return Err(io::Error::from(io::ErrorKind::ConnectionReset).into());
                }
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
    fn deferred_execution_waits_past_grace_then_stops_after_expiry() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = fixture(runs, (wall_time().as_millis() as u64) + 3_600_000);
        let cancel = runs.join("cancel");
        let host = Host {
            exec: &Probe("active 4242"),
            root: "root",
            cancel: &cancel,
            interval: Duration::ZERO,
        };
        let task = candidate(&Reservation::load(&dir).unwrap().unwrap());
        std::thread::scope(|scope| {
            let mut recovery = Recovery::default();
            let mut active = BTreeSet::new();
            let grace = Duration::from_secs(600);
            // Simulate an older grace deadline and a missed execution deadline.
            recovery.pending.insert(task.clone(), Some(monotonic()));
            edit_record(&dir, "expires_ms", Value::from(1));
            for _ in 0..2 {
                active.clear();
                recovery
                    .reconcile(scope, &host, runs, &Value::Null, &mut active, grace)
                    .unwrap();
                assert_eq!(recovery.pending_count(), 1);
                assert!(recovery.workers.is_empty());
                assert!(recovery.issues.blocked.is_empty());
                assert!(active.contains("job"));
                assert!(!issues::path(&dir, 1).exists());
            }
            edit_record(&dir, "retry_ms", Value::from(1));
            active.clear();
            recovery
                .reconcile(scope, &host, runs, &Value::Null, &mut active, grace)
                .unwrap();
            assert!(active.contains("job"));
            assert!(recovery.workers.contains_key(&task));
        });
        assert!(!issues::path(&dir, 1).exists());
        assert!(!dir.join(RESERVATION).exists());
        assert!(dir.join("attempts/r1-1").exists());
    }

    fn edit_record(dir: &Path, key: &str, value: Value) {
        let path = dir.join(RESERVATION);
        let mut saved = CanonValue::parse(&fs::read_to_string(&path).unwrap())
            .unwrap()
            .into_value();
        saved[key] = value;
        fs::write(path, dumps(&saved, SerializeOptions::default()).unwrap()).unwrap();
    }

    #[test]
    fn locked_staging_worker_is_neither_dispatched_nor_charged() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = fixture(runs, 0);
        let binding = r#"{"task_id":"job","task_revision":1,"request_hash":"invented"}"#;
        fs::write(dir.join("binding.json"), binding).unwrap();
        edit_record(&dir, "binding_sha256", string(sha256(binding.as_bytes())));
        edit_record(&dir, "staging_sha256", string(sha256(b"selection")));
        for key in ["pid", "pending_ms", "retry_ms"] {
            edit_record(&dir, key, Value::Null);
        }
        let task = candidate(&Reservation::load(&dir).unwrap().unwrap());
        let snapshot = CanonValue::parse(&format!(
            r#"{{"current":{{"job":{binding}}},"ordered":[{{"id":"job","revision":1}}]}}"#
        ))
        .unwrap()
        .into_value();
        let host = Host {
            exec: &Probe("offline"),
            root: "root",
            cancel: &runs.join("cancel"),
            interval: Duration::ZERO,
        };
        std::thread::scope(|scope| {
            let mut recovery = Recovery::default();
            let mut pool = Pool::new(1, 1, 10).unwrap();
            let mut worker = Some(task_lock(&dir).unwrap());
            for locked in [true, false] {
                let mut active = BTreeSet::new();
                let reserved = recovery
                    .reconcile(
                        scope,
                        &host,
                        runs,
                        &snapshot,
                        &mut active,
                        Duration::from_secs(60),
                    )
                    .unwrap();
                assert_eq!(recovery.resuming.contains(&task), !locked);
                assert_eq!(reserved.contains("job"), locked);
                assert_eq!(active.contains("job"), locked);
                assert!(recovery.workers.is_empty() && recovery.failures.is_empty());
                let eligible = candidates(&snapshot["ordered"])
                    .unwrap()
                    .into_iter()
                    .filter(|t| !reserved.contains(&t.id))
                    .filter(|t| available(runs, t) || recovery.resuming.contains(t));
                let step = pool.step(0, eligible, &active, &[], || Some(90));
                if locked {
                    assert!(step.start.is_empty());
                    drop(worker.take());
                } else {
                    assert_eq!(step.start, ["job"]);
                }
                assert!(!dir.join("attempts").exists());
                assert!(!Reservation::load(&dir).unwrap().unwrap().failure_counted);
            }
        });
    }

    #[test]
    fn cleanup_and_quarantine_hold_capacity_until_the_stop_is_confirmed() {
        for cleanup in [false, true] {
            let base = tempfile::tempdir().unwrap();
            let runs = base.path();
            let dir = fixture(runs, 0);
            edit_record(&dir, "cleanup", Value::Bool(cleanup));
            edit_record(&dir, "retry_ms", Value::Null);
            let task = candidate(&Reservation::load(&dir).unwrap().unwrap());
            let cancel = runs.join("cancel");
            let host = Host {
                exec: &Probe("active 4242"),
                root: "root",
                cancel: &cancel,
                interval: Duration::ZERO,
            };
            std::thread::scope(|scope| {
                let mut recovery = Recovery::default();
                let mut active = BTreeSet::new();
                let grace = Duration::from_secs(60);
                recovery.pending.insert(task.clone(), Some(monotonic()));
                for _ in 0..2 {
                    active.clear();
                    let reserved = recovery
                        .reconcile(scope, &host, runs, &Value::Null, &mut active, grace)
                        .unwrap();
                    assert!(reserved.contains("job"));
                    assert!(active.contains("job"));
                    assert_eq!(recovery.issues.unresolved["job-r1"], issues::EXPIRED);
                    assert!(recovery.workers.is_empty());
                    for (maximum, memory) in [(1, Some(99)), (2, None)] {
                        let mut pool = Pool::new(1, maximum, 10).unwrap();
                        let other = Candidate {
                            id: "other".into(),
                            revision: 1,
                        };
                        assert!(
                            pool.step(0, std::iter::once(other), &active, &[], || memory)
                                .start
                                .is_empty()
                        );
                    }
                }
                edit_record(&dir, "expires_ms", Value::from(1));
                active.clear();
                recovery
                    .reconcile(scope, &host, runs, &Value::Null, &mut active, grace)
                    .unwrap();
                assert!(active.contains("job"));
                let worker = &recovery.workers[&task];
                let start = monotonic();
                while !worker.is_finished() {
                    assert!(start.elapsed() < Duration::from_secs(5));
                    std::thread::sleep(Duration::from_millis(1));
                }
                active.clear();
                let reserved = recovery
                    .reconcile(scope, &host, runs, &Value::Null, &mut active, grace)
                    .unwrap();
                assert!(reserved.is_empty() && active.is_empty());
                assert!(recovery.issues.unresolved.is_empty());
            });
            assert!(!dir.join(RESERVATION).exists());
        }
    }

    #[test]
    fn successor_waits_across_sessions_until_obsolete_owner_is_cleaned() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = fixture(runs, 0);
        fs::write(
            dir.join("binding.json"),
            r#"{"task_id":"job","task_revision":1}"#,
        )
        .unwrap();
        fs::write(dir.join("result.json"), "old").unwrap();
        let task = candidate(&Reservation::load(&dir).unwrap().unwrap());
        let successor = Candidate {
            id: "job".into(),
            revision: 2,
        };
        let snapshot = CanonValue::parse(r#"{"current":{"job":{"task_revision":2}}}"#)
            .unwrap()
            .into_value();
        issues::quarantine(&dir, &task, &runs.join("first"), issues::EXPIRED).unwrap();
        for session in ["first", "second", "third", "restored"] {
            let cancel = runs.join(session);
            let host = Host {
                exec: &Probe(if session == "restored" {
                    "ok"
                } else {
                    "offline"
                }),
                root: "root",
                cancel: &cancel,
                interval: Duration::ZERO,
            };
            std::thread::scope(|scope| {
                let mut recovery = Recovery::default();
                let mut active = BTreeSet::new();
                let reserved = recovery
                    .reconcile(
                        scope,
                        &host,
                        runs,
                        &snapshot,
                        &mut active,
                        Duration::from_secs(60),
                    )
                    .unwrap();
                assert!(reserved.contains("job") && active.contains("job"));
                assert_eq!(recovery.workers.is_empty(), session == "first");
            });
            if session != "restored" {
                let saved = Reservation::load(&dir).unwrap().unwrap();
                assert_eq!(saved.owner, "synthetic");
                assert_eq!(candidate(&saved), task);
                assert!(dir.join("binding.json").exists());
                assert!(!available(runs, &successor));
            }
            assert!(!dir.join("attempts/r2-1").exists());
        }
        assert!(available(runs, &successor));
        assert!(!issues::path(&dir, 1).exists());
        assert!(!dir.join("binding.json").exists());
        assert!(dir.join("attempts/r1-1").exists());
        assert!(!dir.join("attempts/r1-2").exists());
        assert!(dir.read_dir().unwrap().flatten().any(|entry| {
            let backup = entry.path();
            backup.join("binding.json").is_file()
                && backup.join("result.json").is_file()
                && !backup.join(RESERVATION).exists()
        }));
    }

    #[test]
    fn ownerless_preflight_cannot_admit_a_different_revision_on_restart() {
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = runs.join("job");
        fs::create_dir(&dir).unwrap();
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        let cancel = runs.join("restart");
        for reason in [
            outreach_live::local_run::FOREIGN,
            outreach_live::local_run::ORPHAN,
        ] {
            issues::quarantine(&dir, &task, &runs.join("first"), reason).unwrap();
            for revision in [1, 2] {
                let current = object([("job", object([("task_revision", Value::from(revision))]))]);
                let inventory = issues::scan(runs, "root", Some((&cancel, &current))).unwrap();
                assert_eq!(inventory.blocked.contains(&task), revision == 2);
            }
        }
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
