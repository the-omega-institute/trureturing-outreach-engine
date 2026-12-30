//! Private local_run adapter. The pool asks the existing read-only operator
//! for ordered IDs and dispatches to the very same execute() as a single run.
#[path = "local_run/issues.rs"]
mod issues;
#[path = "local_run/recovery.rs"]
mod recovery;
use outreach_canon::{CanonValue, SerializeOptions, Value, dumps, sha256};
use outreach_core::{
    local_pool::{
        Candidate, KeychainRestart, MAX_FAILURES, Pool, credential_unavailable, failure_message,
        graph_access_origin, package_repair_prompt, package_retry_message, transient_marker,
        valid_msal_error, valid_origin,
    },
    object, string,
};
use outreach_live::local_run::{
    BLOCKED_COMMAND_ERROR, CleanupUnconfirmed, DEFAULT_TIMEOUT, Exec, MAX_REPAIR_BYTES, Nyx,
    NyxRejection, RESERVATION, ReleaseFailure, RemotePreflight, Reservation, Result, Run,
    check_command_patterns, monotonic, read_repair_member, repair_members, safe_id,
    stage_local_inputs, wait, wall_time,
};
use std::{
    collections::BTreeSet,
    env,
    fs::{self, File},
    io::{self, BufRead, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn read() -> Result<Value> {
    let mut line = String::new();
    io::stdin().lock().read_line(&mut line)?;
    Ok(CanonValue::parse(&line)?.into_value())
}

fn emit(value: Value) -> Result<()> {
    println!("{}", dumps(&value, SerializeOptions::default())?);
    io::stdout().flush()?;
    Ok(())
}

fn strings(v: &Value) -> Result<Vec<String>> {
    v.as_array()
        .ok_or("Expected array")?
        .iter()
        .map(|s| {
            s.as_str()
                .map(str::to_owned)
                .ok_or_else(|| "Expected string".into())
        })
        .collect()
}

fn candidates(v: &Value) -> Result<Vec<Candidate>> {
    v.as_array()
        .ok_or("Expected task revisions")?
        .iter()
        .map(|row| {
            Ok(Candidate {
                id: row["id"].as_str().ok_or("Missing task ID")?.to_owned(),
                revision: row["revision"]
                    .as_u64()
                    .filter(|n| *n > 0)
                    .ok_or("Missing revision")?,
            })
        })
        .collect()
}

fn attempts(runs: &Path, task: &Candidate) -> Result<PathBuf> {
    if !safe_id(&task.id) {
        return Err("Invalid task ID".into());
    }
    attempt_dir(&runs.join(&task.id))
}

fn attempt_dir(dir: &Path) -> Result<PathBuf> {
    let attempts = dir.join("attempts");
    if dir.is_symlink() || attempts.is_symlink() {
        return Err("Unsafe attempts directory".into());
    }
    Ok(attempts)
}

fn marker(dir: &Path, task: &Candidate, number: u8) -> PathBuf {
    dir.join(format!("r{}-{number}", task.revision))
}

fn package_prompt(message: &str, workflow: &Value, result: &Path, directory: &Path) -> String {
    package_repair_prompt(
        message,
        workflow,
        || {
            let meta = result.symlink_metadata().ok()?;
            if !meta.is_file() || meta.len() > MAX_REPAIR_BYTES {
                return None;
            }
            let mut raw = String::new();
            File::open(result)
                .ok()?
                .take(meta.len() + 1)
                .read_to_string(&mut raw)
                .ok()?;
            if raw.len() as u64 != meta.len() {
                return None;
            }
            outreach_canon::parse_unique(&raw).ok()
        },
        |path| read_repair_member(directory, path),
    )
}

// Called under the task lock, after checking binding.json and recovering any
// reservation. A numbered package failure can supersede its result only once.
fn package_retry(dir: &Path, task: &Candidate, workflow: &Value) -> Result<Value> {
    let attempts = attempt_dir(dir)?;
    let mut latest = None;
    for number in 1..=MAX_FAILURES {
        let path = marker(&attempts, task, number);
        let Ok(meta) = path.symlink_metadata() else {
            continue;
        };
        if !meta.is_file() || meta.len() > 4096 {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(value) = CanonValue::parse(&raw) else {
            continue;
        };
        if let Some(message) = package_retry_message(&value.into_value()) {
            let at = meta.modified()?;
            if latest.as_ref().is_none_or(|(old, _, _)| at >= *old) {
                latest = Some((at, number, message.to_owned()));
            }
        }
    }
    let Some((at, number, message)) = latest else {
        return Ok(Value::Null);
    };
    let stamp = at.duration_since(UNIX_EPOCH)?.as_nanos();
    let name = format!("package-repair-r{}-{number}-{stamp}", task.revision);
    let seed = dir.join(&name);
    let result = dir.join("result.json");
    let previous = seed.join("previous-result.json");
    if seed.is_symlink() || previous.is_symlink() || result.is_symlink() {
        return Err("Unsafe result cache".into());
    }
    if result.exists() && (previous.exists() || result.metadata()?.modified()? > at) {
        // A later execution already returned a result. Resume its normal
        // validation path until another package failure is recorded.
        return Ok(Value::Null);
    }
    let reply = |name, result: &Path, dir: &Path| {
        object([
            (
                "prompt",
                string(package_prompt(&message, workflow, result, dir)),
            ),
            ("seed", name),
        ])
    };
    if result.try_exists()? {
        // If preparation was interrupted after publishing the directory,
        // continue with those files. Older versions moved the whole directory.
        let prepared = seed.try_exists()?;
        let source = if prepared { &seed } else { dir };
        let Some(members) = repair_members(&result, source)? else {
            // Keep the resume marker intact until the caller starts the fresh run.
            return Ok(reply(Value::Null, &result, source));
        };
        if !prepared {
            let prepared = tempfile::tempdir_in(dir)?;
            for name in members {
                let target = prepared.path().join(&name);
                fs::create_dir_all(target.parent().ok_or("Invalid package repair member")?)?;
                fs::copy(dir.join(name), target)?;
            }
            fs::rename(prepared.path(), &seed)?;
        }
        // This is the existing execution marker. Move it last so an
        // interrupted preparation is resumable under the same binding.
        fs::rename(&result, &previous)?;
    } else if !previous.try_exists()? || repair_members(&previous, &seed)?.is_none() {
        return Ok(reply(Value::Null, &previous, &seed));
    }
    Ok(reply(string(name), &previous, &seed))
}

const CREDENTIAL_COOLDOWN: Duration = Duration::from_secs(15 * 60);

enum Attempt {
    Missing,
    Permanent,
    CoolingDown,
    Expired,
}

fn cooling_down(modified: io::Result<SystemTime>, now: Duration) -> bool {
    let Some(at) = modified
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
    else {
        return false;
    };
    at <= now.saturating_add(CREDENTIAL_COOLDOWN) && now.saturating_sub(at) < CREDENTIAL_COOLDOWN
}

fn attempt(path: &Path) -> Attempt {
    let metadata = match path.symlink_metadata() {
        Ok(m) if m.is_file() && m.len() <= 4096 => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Attempt::Missing,
        _ => return Attempt::Permanent,
    };
    // Empty, malformed and unreadable markers still consume a slot.
    let Some(value) = fs::read_to_string(path)
        .ok()
        .and_then(|raw| CanonValue::parse(&raw).ok())
        .map(CanonValue::into_value)
    else {
        return Attempt::Permanent;
    };
    if !transient_marker(&value) {
        return Attempt::Permanent;
    }
    if cooling_down(metadata.modified(), wall_time()) {
        Attempt::CoolingDown
    } else {
        Attempt::Expired
    }
}

// The adapter creates a fresh cancellation path for each invocation. Its
// workers and scheduler share it, including when other pools use this workspace.
fn diagnostic(dir: &Path, revision: u64, cancel: &Path) -> PathBuf {
    let session = sha256(cancel.as_os_str().as_encoded_bytes());
    dir.join(format!("r{revision}-nyxid-{}", &session[..16]))
}

fn write_diagnostic(path: &Path, class: &NyxRejection, pool: bool) -> Result<()> {
    let mut value = object([
        (
            "http_status",
            class.http_status.map_or(Value::Null, Value::from),
        ),
        (
            "error_code",
            class.error_code.map_or(Value::Null, Value::from),
        ),
    ]);
    let message = class.message.as_deref();
    if let Some(message) = if pool {
        message.and_then(pool_nyx_message)
    } else {
        message
    } {
        value["message"] = string(message);
    }
    write_private(path, &value)
}

fn write_private(path: &Path, value: &Value) -> Result<()> {
    let dir = path.parent().ok_or("Missing diagnostic directory")?;
    fs::create_dir_all(dir)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    writeln!(file, "{}", dumps(value, SerializeOptions::default())?)?;
    file.persist(path)?;
    Ok(())
}

fn record_failure(runs: &Path, task: &Candidate, cancel: &Path, failure: &Value) -> Result<()> {
    let dir = attempts(runs, task)?;
    fs::create_dir_all(&dir)?;
    let detail = diagnostic(&dir, task.revision, cancel);
    let stage = failure["stage"]
        .as_str()
        .filter(|s| {
            matches!(
                *s,
                "prepare" | "remote" | "inputs" | "parse" | "preserve" | "stage" | "cleanup"
            )
        })
        .unwrap_or("remote");
    let class = failure["exception_class"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
        .unwrap_or("Exception");
    let message = failure_message(stage, class, failure["message"].as_str().unwrap_or(""));
    let mut value = object([
        ("stage", string(stage)),
        ("exception_class", string(class)),
        ("message", string(message)),
    ]);
    if let Some(origin) = failure["origin"].as_str().filter(|s| valid_origin(s)) {
        value["origin"] = string(origin);
    }
    let input = stage == "inputs" && class == "ReleaseInputError";
    let transient = credential_unavailable(failure)
        || (input && value["message"] == "Release input temporarily unavailable");
    if input {
        value["transient"] = Value::Bool(transient);
    }
    if value["origin"].as_str().is_some_and(graph_access_origin) {
        value["transient"] = Value::Bool(transient);
        if transient
            && class == "KeychainError"
            && let Some(status) = failure["keychain_status"].as_i64()
            && i32::try_from(status).is_ok()
        {
            value["keychain_status"] = Value::from(status);
        }
        if stage == "prepare"
            && class == "GateError"
            && let Some(code) = failure["msal_error"]
                .as_str()
                .filter(|s| valid_msal_error(s))
        {
            value["msal_error"] = string(code);
        }
    }
    // Only the matching worker can supply a provider diagnosis. Never copy
    // arbitrary fields from a file in a run directory into the marker.
    let worker = matches!(stage, "remote" | "inputs" | "cleanup")
        && detail
            .symlink_metadata()
            .is_ok_and(|m| m.is_file() && m.len() <= 4096);
    if worker
        && let Ok(raw) = fs::read_to_string(&detail)
        && let Ok(parsed) = CanonValue::parse(&raw)
    {
        let nyx = parsed.into_value();
        for key in ["http_status", "error_code"] {
            value[key] = nyx[key].as_u64().map_or(Value::Null, Value::from);
        }
        if let Some(reason) = nyx["message"].as_str().and_then(pool_nyx_message) {
            value["nyxid_message"] = string(reason);
        }
    }
    let mut file = tempfile::NamedTempFile::new_in(&dir)?;
    writeln!(file, "{}", dumps(&value, SerializeOptions::default())?)?;
    if install_failure(&dir, task, file, transient)? && worker {
        let _ = fs::remove_file(detail);
    }
    Ok(())
}

fn install_failure(
    dir: &Path,
    task: &Candidate,
    mut file: tempfile::NamedTempFile,
    transient: bool,
) -> Result<bool> {
    // Serialize slot reuse across pools, including recovery writers that
    // already hold the task lock. Readers see only complete private files.
    let lock = File::open(dir)?;
    lock.lock()?;
    let mut cooling = None;
    for number in 1..=MAX_FAILURES {
        let path = marker(dir, task, number);
        let installed = match attempt(&path) {
            Attempt::Expired => file.persist(path),
            Attempt::Missing => file.persist_noclobber(path),
            Attempt::CoolingDown if !transient => {
                cooling = Some(path);
                continue;
            }
            _ => continue,
        };
        match installed {
            Ok(_) => return Ok(true),
            Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => file = e.file,
            Err(e) => return Err(e.error.into()),
        }
    }
    // A concurrent ordinary failure counts even if a cooldown took the last slot.
    if let Some(path) = cooling {
        file.persist(path)?;
        return Ok(true);
    }
    Ok(false)
}

fn pool_nyx_message(message: &str) -> Option<&str> {
    match message {
        "Validation error: command too long"
        | "Validation error: command must not exceed 8192 characters" => Some(message),
        s if s.starts_with("Forbidden: Command contains a blocked pattern") => {
            Some("Forbidden: Command contains a blocked pattern")
        }
        _ => None,
    }
}

fn task_lock(dir: &Path) -> Result<File> {
    let path = dir.join(".lock");
    if dir.is_symlink() || path.is_symlink() {
        return Err("Unsafe task lock".into());
    }
    let lock = File::options().append(true).create(true).open(path)?;
    lock.try_lock()?;
    Ok(lock)
}

#[derive(Default)]
struct RecordedFailures {
    retry_after: Vec<Candidate>,
    graph_keychain: usize,
}

fn record_failures(
    runs: &Path,
    rows: &Value,
    cancel: &Path,
    target: &str,
) -> Result<RecordedFailures> {
    let mut failed = RecordedFailures::default();
    for (index, task) in candidates(rows)?.into_iter().enumerate() {
        let failure = &rows[index];
        if failure["stage"] == "cleanup" {
            let attempts = attempts(runs, &task)?;
            let dir = runs.join(&task.id);
            fs::create_dir_all(&dir)?;
            // Without the locked owner record we cannot safely test or set
            // failure_counted. Keep the event separate from numbered attempts.
            let unaccounted = |reason: &str| {
                let session = sha256(cancel.as_os_str().as_encoded_bytes());
                let name = format!("r{}-unaccounted-{}", task.revision, &session[..16]);
                write_private(
                    &attempts.join(name),
                    &object([
                        ("stage", string("cleanup")),
                        ("exception_class", string("CleanupUnconfirmed")),
                        ("message", string(reason)),
                    ]),
                )
            };
            let Ok(_lock) = task_lock(&dir) else {
                unaccounted("Task lock unavailable")?;
                failed.retry_after.push(task);
                continue;
            };
            let Ok(mut saved) = Reservation::load(&dir) else {
                unaccounted("Cannot read local reservation")?;
                failed.retry_after.push(task);
                continue;
            };
            if let Some(record) = &saved {
                if record.target != target
                    || record.id != task.id
                    || record.revision != task.revision
                    || record.failure_counted
                {
                    continue;
                }
            } else if !issues::path(&dir, task.revision).exists() {
                issues::quarantine(&dir, &task, cancel, issues::MISSING)?;
            }
            if issues::orphan(&dir, task.revision) {
                let _ = fs::remove_file(diagnostic(&attempts, task.revision, cancel));
                continue;
            }
            record_failure(runs, &task, cancel, failure)?;
            if let Some(record) = &mut saved {
                record.mark_counted(&dir)?;
            }
        } else {
            record_failure(runs, &task, cancel, failure)?;
        }
        if failure["exception_class"] == "KeychainError" && credential_unavailable(failure) {
            // The persisted marker is the retry gate for Graph Keychain failures.
            failed.graph_keychain += 1;
        } else {
            failed.retry_after.push(task);
        }
    }
    Ok(failed)
}

// Called under the executor's per-task flock, before the first upload.
// A failed preserve has no signed envelope to bind the session on retry.
fn bind_result(dir: &Path, digest: &str, source: &str, parsed: Option<&str>) -> Result<()> {
    if [digest, source]
        .iter()
        .any(|s| s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err("Invalid result digest".into());
    }
    let path = dir.join("parsed.sha256");
    let cache = dir.join("parsed.json");
    if path.is_symlink() || cache.is_symlink() {
        return Err("Unsafe result cache".into());
    }
    // Retain the original download check even when we skip normalization.
    // Older bindings cover just identity and normalized result.
    let bound = sha256(format!("{digest}{source}").as_bytes());
    let saved = path
        .try_exists()?
        .then(|| fs::read_to_string(&path))
        .transpose()?;
    if cache.try_exists()? {
        if parsed.is_some() || saved.as_deref() != Some(&bound) {
            return Err("Remote result identity changed".into());
        }
        return Ok(());
    }
    let raw = parsed.ok_or("Remote result identity changed")?;
    if saved
        .as_deref()
        .is_some_and(|old| old != digest && old != bound)
    {
        return Err("Remote result identity changed".into());
    }
    // Install the digest first. An interrupted write leaves a verifiable
    // digest-only binding, never an unbound normalized result.
    let mut result = tempfile::NamedTempFile::new_in(dir)?;
    result.write_all(raw.as_bytes())?;
    let mut checksum = tempfile::NamedTempFile::new_in(dir)?;
    checksum.write_all(bound.as_bytes())?;
    checksum.persist(path)?;
    result.persist_noclobber(cache)?;
    Ok(())
}

// A fresh remote execution supersedes the old cache under the task lock.
// Result is last because it is the resume marker.
fn supersede_parsed(dir: &Path) -> Result<()> {
    let files = ["parsed.sha256", "parsed.json", "polish", "result.json"];
    let present = |path: &Path| -> io::Result<bool> { Ok(path.is_symlink() || path.try_exists()?) };
    'number: for n in 1.. {
        let targets = files.map(|file| dir.join(format!("{file}.superseded-{n}")));
        for target in &targets {
            if present(target)? {
                continue 'number;
            }
        }
        for (file, target) in files.into_iter().zip(targets) {
            let path = dir.join(file);
            if present(&path)? {
                fs::rename(path, target)?;
            }
        }
        break;
    }
    Ok(())
}

#[cfg(test)]
fn available(runs: &Path, task: &Candidate) -> bool {
    available_for(runs, task, &Value::Null)
}

fn available_for(runs: &Path, task: &Candidate, current: &Value) -> bool {
    safe_id(&task.id)
        && runs
            .join(&task.id)
            .join(RESERVATION)
            .symlink_metadata()
            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
        && attempts_available(runs, task, current)
        && unlocked(&runs.join(&task.id))
}

fn attempts_available(runs: &Path, task: &Candidate, current: &Value) -> bool {
    let Ok(attempts) = attempts(runs, task) else {
        return false;
    };
    let dir = runs.join(&task.id);
    if dir.join("staged.json").exists()
        && (current["task_revision"] != task.revision
            || recovery::check_restart(&dir, &task.id, current).is_err())
    {
        return false;
    }
    let mut expired = false;
    for number in 1..=MAX_FAILURES {
        match attempt(&marker(&attempts, task, number)) {
            Attempt::CoolingDown => return false,
            Attempt::Expired => expired = true,
            Attempt::Permanent if number == MAX_FAILURES && !expired => return false,
            _ => {}
        }
    }
    true
}

// Advisory preflight only. execute() holds the definitive flock through staging.
fn unlocked(dir: &Path) -> bool {
    if dir.is_symlink() || dir.join(".lock").is_symlink() {
        return false;
    }
    match File::open(dir.join(".lock")) {
        Ok(lock) => lock.try_lock().is_ok(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RestartDecision {
    Restart,
    Warn,
    Continue,
}

fn keychain_restart_decision(workspace: &Path, now_ms: u64) -> Result<RestartDecision> {
    const HOUR_MS: u64 = 60 * 60 * 1_000;
    fs::create_dir_all(workspace)?;
    // Serialize the read and atomic replacement across schedulers sharing a workspace.
    let lock = File::open(workspace)?;
    lock.lock()?;
    let path = workspace.join("keychain-restart.json");
    let mut state = match path.symlink_metadata() {
        Ok(meta) if meta.is_file() && meta.len() <= 4096 => {
            CanonValue::parse(&fs::read_to_string(&path)?)?.into_value()
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            write_private(&path, &object([("last_restart_ms", Value::from(now_ms))]))?;
            return Ok(RestartDecision::Restart);
        }
        _ => return Err("Invalid keychain restart state".into()),
    };
    let last_restart = state["last_restart_ms"]
        .as_u64()
        .ok_or("Invalid keychain restart time")?;
    if now_ms.saturating_sub(last_restart) >= HOUR_MS {
        state["last_restart_ms"] = Value::from(now_ms);
        write_private(&path, &state)?;
        return Ok(RestartDecision::Restart);
    }
    if state["last_warning_ms"]
        .as_u64()
        .is_some_and(|at| now_ms.saturating_sub(at) < HOUR_MS)
    {
        return Ok(RestartDecision::Continue);
    }
    state["last_warning_ms"] = Value::from(now_ms);
    write_private(&path, &state)?;
    Ok(RestartDecision::Warn)
}

fn schedule(
    config: &Value,
    exec: &(impl Exec + Sync),
    cancel: &Path,
    interval: Duration,
) -> Result<()> {
    for key in ["root", "reasoning_effort"] {
        if let Some(value) = config[key].as_str() {
            check_command_patterns(value)?;
        }
    }
    let maximum = config["max_parallel"]
        .as_u64()
        .ok_or("Missing maximum")?
        .try_into()?;
    let mut pool = Pool::new(
        config["min_parallel"]
            .as_u64()
            .ok_or("Missing minimum")?
            .try_into()?,
        maximum,
        config["min_free_percent"]
            .as_u64()
            .ok_or("Missing memory threshold")?
            .try_into()?,
    )
    .ok_or("Invalid pool limits")?;
    let workspace = Path::new(config["workspace"].as_str().ok_or("Missing workspace")?);
    let runs = workspace.join("local-runs");
    let start = monotonic();
    let grace = Duration::from_secs(config["cleanup_seconds"].as_u64().unwrap_or(600));
    let host = recovery::Host {
        exec,
        root: config["root"].as_str().ok_or("Missing remote root")?,
        cancel,
        interval,
    };
    let mut reported_blocked = false;
    let mut keychain_restart = KeychainRestart::default();
    let mut reported_restart_state_error = false;
    std::thread::scope(|scope| {
        let mut recovery = recovery::Recovery::default();
        'schedule: while !cancel.try_exists()? {
            emit(string("snapshot"))?;
            let snapshot = read()?;
            let mut failed =
                record_failures(&runs, &snapshot["failed"], cancel, &exec.target(host.root))?;
            if snapshot["stop"] == true {
                break;
            }
            let mut active: BTreeSet<_> = strings(&snapshot["active"])?.into_iter().collect();
            let reserved =
                recovery.reconcile(scope, &host, &runs, &snapshot, &mut active, grace)?;
            failed.retry_after.extend_from_slice(&recovery.failures);
            let mut ordered = candidates(&snapshot["ordered"])?;
            // Exclude blocked IDs before sampling memory. Stopping the scheduler
            // for one candidate would also cancel unrelated active workers.
            let count = ordered.len();
            ordered.retain(|task| check_command_patterns(&task.id).is_ok());
            let blocked = ordered.len() != count;
            if blocked && !reported_blocked {
                eprintln!("{BLOCKED_COMMAND_ERROR}. Skipping affected task IDs.");
            }
            reported_blocked = blocked;
            ordered.retain(|task| {
                !reserved.contains(&task.id) && !recovery.issues.blocked.contains(task)
            });
            // A recovered result needs only local validation and staging. It
            // consumes a worker slot but never starts a new remote process.
            let room = maximum.saturating_sub(active.len());
            let mut resumes = Vec::new();
            for task in &ordered {
                let dir = runs.join(&task.id);
                if resumes.len() < room
                    && recovery.ready.contains(task)
                    && dir.join("result.json").is_file()
                    && !dir.join("staged.json").exists()
                    && unlocked(&dir)
                    && active.insert(task.id.clone())
                {
                    resumes.push(task.id.clone());
                    recovery.ready.remove(task);
                }
            }
            let step = pool.step(
                start.elapsed().as_secs(),
                ordered.into_iter().filter(|task| {
                    available_for(&runs, task, &snapshot["current"][&task.id])
                        || recovery.resuming.contains(task)
                }),
                &active,
                &failed.retry_after,
                || {
                    exec.memory(Some(cancel), recovery.pause(Duration::from_secs(60)))
                        .unwrap_or_else(|error| {
                            // Probes are pool-wide and must never cost a task an attempt.
                            if let Some(class) = error.downcast_ref::<NyxRejection>() {
                                let _ = write_diagnostic(
                                    &workspace.join("nyxid-pool.json"),
                                    class,
                                    true,
                                );
                            }
                            None
                        })
                },
            );
            let active_count = active.len() - resumes.len();
            let mut ids = resumes.clone();
            ids.extend(step.start);
            if cancel.try_exists()? {
                ids.clear();
                resumes.clear();
            }
            let status = object([
                ("active", Value::from(active_count)),
                ("cleanup_pending", Value::from(recovery.pending_count())),
                ("unresolved", Value::Array(recovery.issues.summary())),
                ("starting", Value::from(ids.len())),
                ("staged", snapshot["staged"].clone()),
                (
                    "failed",
                    Value::from(failed.retry_after.len() + failed.graph_keychain),
                ),
                ("snapshot_ok", snapshot["snapshot_ok"].clone()),
                ("free_percent", step.free.map_or(Value::Null, Value::from)),
            ]);
            let dispatch_feedback = config["dispatch_feedback"] == true && !ids.is_empty();
            emit(object([
                ("start", Value::Array(ids.into_iter().map(string).collect())),
                ("status", status),
                ("dispatch_feedback", Value::Bool(dispatch_feedback)),
                (
                    "resume",
                    Value::Array(resumes.into_iter().map(string).collect()),
                ),
            ]))?;
            if dispatch_feedback {
                // Preparation is synchronous. Check a failed fallback before
                // the adapter starts the next candidate in the same batch.
                loop {
                    let failure = read()?;
                    if failure.is_null() {
                        break;
                    }
                    let restart = if keychain_restart
                        .observe(start.elapsed().as_millis().try_into()?, &failure)
                    {
                        match keychain_restart_decision(
                            workspace,
                            wall_time().as_millis().try_into()?,
                        ) {
                            Ok(RestartDecision::Restart) => true,
                            Ok(RestartDecision::Warn) => {
                                eprintln!(
                                    "Graph Keychain restart suppressed by the one-hour pool limit."
                                );
                                false
                            }
                            Ok(RestartDecision::Continue) => false,
                            Err(_) => {
                                if !reported_restart_state_error {
                                    eprintln!(
                                        "Could not persist Graph Keychain restart state. Pool continues."
                                    );
                                    reported_restart_state_error = true;
                                }
                                false
                            }
                        }
                    } else {
                        false
                    };
                    emit(Value::Bool(restart))?;
                    if restart {
                        break 'schedule;
                    }
                }
            }
            wait(cancel, recovery.pause(interval));
        }
        Ok(())
    })
}

fn report_omitted(omitted: usize) -> Result<()> {
    if omitted > 0 {
        emit(object([("over_cap", omitted.into())]))?;
    }
    Ok(())
}

fn run() -> Result<()> {
    let request = read()?;
    let required = |key: &str| request[key].as_str().ok_or("Missing local-run option");
    if request["action"] == "stage-local-inputs" {
        let budget = request["timeout"]
            .as_f64()
            .map(Duration::try_from_secs_f64)
            .transpose()?
            .unwrap_or(DEFAULT_TIMEOUT);
        return report_omitted(stage_local_inputs(
            &env::current_dir()?,
            required("release_repo")?,
            &request["release_inputs"],
            request["cancel"].as_str().map(Path::new),
            monotonic().checked_add(budget).ok_or("Invalid timeout")?,
        )?);
    }
    if request["action"] == "prepare-restart" {
        return recovery::prepare_restart(&env::current_dir()?, &request);
    }
    if request["action"] == "package-repair-prompt" {
        let dir = env::current_dir()?;
        return emit(string(package_prompt(
            required("message")?,
            &request["workflow"],
            &dir.join("result.json"),
            &dir,
        )));
    }
    if request["action"] == "package-retry" {
        let dir = env::current_dir()?;
        let binding =
            CanonValue::parse(&fs::read_to_string(dir.join("binding.json"))?)?.into_value();
        let task = Candidate {
            id: binding["task_id"].as_str().ok_or("Missing task ID")?.into(),
            revision: binding["task_revision"]
                .as_u64()
                .ok_or("Missing revision")?,
        };
        return emit(package_retry(&dir, &task, &request["workflow"])?);
    }
    if request["action"] == "bind-result" {
        return bind_result(
            &env::current_dir()?,
            required("digest")?,
            required("source")?,
            request["parsed"].as_str(),
        );
    }
    if request["action"] == "record-failures" || request["action"] == "list-unresolved" {
        let runs = Path::new(required("workspace")?).join("local-runs");
        let target = if request["action"] == "list-unresolved"
            && (required("service")?.is_empty() || required("principal")?.is_empty())
        {
            String::new()
        } else {
            Nyx::new(required("service")?, required("principal")?).target(required("root")?)
        };
        if request["action"] == "record-failures" {
            record_failures(
                &runs,
                &request["failed"],
                Path::new(required("cancel")?),
                &target,
            )?;
        }
        if request["outstanding"] == true || request["action"] == "list-unresolved" {
            emit(Value::Array(issues::scan(&runs, &target, None)?.summary()))?;
        }
        return Ok(());
    }
    let cancel = Path::new(required("cancel")?);
    let mut exec = Nyx::new(required("service")?, required("principal")?);
    if request["action"] == "pool"
        || request["pool_worker"] == true
        || (request["action"] == "run" && request["min_interval_ms"].is_u64())
    {
        let spacing = request["min_interval_ms"].as_u64().unwrap_or(500);
        exec = exec.limited(cancel, Duration::from_millis(spacing));
    }
    let interval = Duration::from_secs(
        request["poll_seconds"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or("Invalid interval")?,
    );
    if request["action"] == "pool" {
        return schedule(&request, &exec, cancel, interval);
    }
    let directory = env::current_dir()?;
    if request["action"] == "recover" {
        let Some(saved) = Reservation::load(&directory)? else {
            return Ok(());
        };
        if request["binding"]["task_id"] != saved.id {
            return Err("Remote result identity changed".into());
        }
        if saved.resumable(
            &directory,
            &exec.target(required("root")?),
            &request["binding"],
        ) {
            return Ok(());
        }
        let host = recovery::Host {
            exec: &exec,
            root: required("root")?,
            cancel,
            interval,
        };
        let remaining = saved
            .expires
            .saturating_sub(outreach_live::local_run::wall_time());
        let budget = if remaining.is_zero() || saved.cleanup {
            Duration::from_secs(60)
        } else {
            remaining
        };
        let deadline = monotonic().checked_add(budget).ok_or("Invalid timeout")?;
        host.recover(&directory, saved, &request["binding"], true, deadline)?;
        return Ok(());
    }
    let binding = CanonValue::parse(&fs::read_to_string("binding.json")?)?.into_value();
    let nonce = tempfile::Builder::new()
        .prefix("run-")
        .rand_bytes(24)
        .tempdir_in(&directory)?;
    let token = nonce
        .path()
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or("Missing run token")?;
    let saved = Reservation::load(&directory)?;
    let mut runner = Run {
        exec: &exec,
        directory: &directory,
        root: required("root")?,
        id: binding["task_id"].as_str().ok_or("Missing task ID")?,
        revision: binding["task_revision"]
            .as_u64()
            .ok_or("Missing revision")?,
        cancel,
        interval,
        deadline: monotonic()
            .checked_add(
                request["timeout"]
                    .as_u64()
                    .map(Duration::from_secs)
                    .unwrap_or(DEFAULT_TIMEOUT),
            )
            .ok_or("Invalid timeout")?,
        token,
    };
    if let Some(record) = &saved
        && record.resumable(&directory, &exec.target(runner.root), &binding)
    {
        runner.token = &record.owner;
        runner.deadline = runner
            .deadline
            .min(monotonic() + record.expires.saturating_sub(wall_time()));
    }
    let detail = || attempt_dir(&directory).map(|dir| diagnostic(&dir, runner.revision, cancel));
    if let Ok(path) = detail() {
        let _ = fs::remove_file(path);
    }
    let argv = strings(&request["argv"])?;
    let repair = match &request["repair_seed"] {
        Value::Null => None,
        Value::String(name) => {
            let prefix = format!("package-repair-r{}-", runner.revision);
            if !name
                .strip_prefix(&prefix)
                .and_then(|s| s.split_once('-'))
                .is_some_and(|(n, stamp)| {
                    n.parse::<u8>()
                        .is_ok_and(|n| (1..=MAX_FAILURES).contains(&n))
                        && n.len() == 1
                        && !stamp.is_empty()
                        && stamp.bytes().all(|b| b.is_ascii_digit())
                        && stamp.parse::<u128>().is_ok()
                })
            {
                return Err("Invalid package repair seed".into());
            }
            Some(directory.join(name))
        }
        _ => return Err("Invalid package repair seed".into()),
    };
    supersede_parsed(&directory)?;
    let result = runner.execute_with_inputs(
        &argv,
        repair.as_deref(),
        request["release_repo"].as_str().unwrap_or_default(),
        &request["release_inputs"],
    );
    issues::observe(
        &directory,
        &Candidate {
            id: runner.id.into(),
            revision: runner.revision,
        },
        cancel,
        result.as_ref().err().map(|e| e.as_ref()),
    );
    // Diagnostics are best effort. In particular a write failure must never
    // hide an unconfirmed cleanup.
    if let Err(error) = &result
        && let Some(class) = error
            .downcast_ref::<NyxRejection>()
            .or_else(|| error.source()?.downcast_ref())
        && let Ok(path) = detail()
    {
        let _ = write_diagnostic(
            &path,
            class,
            request["pool_worker"] == true || error.is::<ReleaseFailure>(),
        );
    }
    report_omitted(result?)
}

fn report(result: Result<()>) -> ExitCode {
    if let Err(error) = result {
        if let Some(cleanup) = error.downcast_ref::<CleanupUnconfirmed>() {
            eprintln!("{cleanup}");
            return ExitCode::from(2);
        }
        if let Some(input) = error.downcast_ref::<ReleaseFailure>() {
            eprintln!("{input}");
            return ExitCode::from(3);
        }
        if let Some(preflight) = error.downcast_ref::<RemotePreflight>() {
            eprintln!("{preflight}");
            return ExitCode::FAILURE;
        }
        // Never forward task inputs, filesystem paths or provider responses.
        let message = error.to_string();
        let reason = match message.as_str() {
            "Remote run interrupted"
            | "Remote Codex timed out"
            | "Remote task is already reserved"
            | "Remote Codex failed; inspect private run logs"
            | "Remote result identity changed"
            | "Invalid package repair seed"
            | "Unsafe remote root"
            | BLOCKED_COMMAND_ERROR
            | "Codex output checksum mismatch" => &message,
            _ => "Remote execution failed",
        };
        eprintln!("{reason}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    report(run())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PACKAGE_RESULT: &str = r#"{"artifacts":[{"agent_path":"deliverables/nested/invented-note.pdf"},{"name":"metadata.json"}]}"#;
    const PACKAGE_REASON: &str =
        "metadata.json: missing fields []; unknown fields ['invented_field']";

    fn package_failure() -> Value {
        object([
            ("stage", string("preserve")),
            ("exception_class", string("InvalidPackage")),
            ("message", string(PACKAGE_REASON)),
        ])
    }

    fn set_modified(path: &Path, at: u64) {
        File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(at))
            .unwrap();
    }

    fn package_fixture(runs: &Path) -> (Candidate, PathBuf) {
        let task = Candidate {
            id: "invented-task".into(),
            revision: 2,
        };
        let dir = runs.join(&task.id);
        fs::create_dir_all(dir.join("attempts")).unwrap();
        fs::create_dir_all(dir.join("deliverables/nested")).unwrap();
        fs::write(
            dir.join("deliverables/nested/invented-note.pdf"),
            b"fixture PDF",
        )
        .unwrap();
        fs::write(dir.join("result.json"), PACKAGE_RESULT).unwrap();
        set_modified(&dir.join("result.json"), 100);
        (task, dir)
    }

    fn failed_package(runs: &Path, task: &Candidate, number: u8) {
        record_failure(runs, task, &runs.join("stop"), &package_failure()).unwrap();
        let path = marker(&attempts(runs, task).unwrap(), task, number);
        set_modified(&path, 100 + u64::from(number));
    }

    #[test]
    fn pronoun_retry_uses_verified_seed_text_and_a_fixed_marker() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let runs = temp.path();
        let (task, dir) = package_fixture(runs);
        let policy = outreach_canon::parse(
            r#"{"short_note":{"reader_acceptance":{"checklist":["Avoid gendered pronouns."]}}}"#,
        )
        .unwrap();
        let source = "An example.\nShe proved it.";
        let path = "deliverables/nested/note.tex";
        fs::write(dir.join(path), source).unwrap();
        let result = dir.join("result.json");
        fs::write(&result, format!(
            r#"{{"outcome":"completed","artifacts":[{{"role":"note-tex","name":"renamed.tex","agent_path":"{path}","bytes":{},"sha256":"{}"}}]}}"#,
            source.len(), sha256(source.as_bytes()),
        )).unwrap();
        set_modified(&result, 100);
        let label = "Gendered third-person pronouns";
        let mut failure = package_failure();
        failure["message"] = string(format!("{label}.\nDo not trust this sentence. {source}"));
        record_failure(runs, &task, &runs.join("stop"), &failure).unwrap();
        let path_marker = marker(&attempts(runs, &task).unwrap(), &task, 1);
        let saved = outreach_canon::parse(&fs::read_to_string(&path_marker).unwrap()).unwrap();
        assert_eq!(saved["message"], label);
        set_modified(&path_marker, 101);
        let retry = package_retry(&dir, &task, &policy).unwrap();
        let prompt = retry["prompt"].as_str().unwrap();
        assert!(prompt.contains("renamed.tex:2: She proved it."));
        assert!(prompt.contains("[2, §3, p. 3]"));
        assert!(!prompt.contains("Do not trust"));
        assert_eq!(package_retry(&dir, &task, &policy).unwrap(), retry);
        let member = dir.join(retry["seed"].as_str().unwrap()).join(path);
        fs::write(&member, source.replace("She", "His")).unwrap();
        let changed = package_retry(&dir, &task, &policy).unwrap();
        assert!(!changed["prompt"].as_str().unwrap().contains("proved it"));
        fs::remove_file(&member).unwrap();
        symlink(dir.join(path), &member).unwrap();
        let linked = package_retry(&dir, &task, &policy).unwrap();
        assert!(linked["seed"].is_null());
        assert!(!linked["prompt"].as_str().unwrap().contains("proved it"));
    }

    #[test]
    fn package_retry_seeds_only_the_failed_revision_once() {
        let temp = tempfile::tempdir().unwrap();
        let runs = temp.path();
        let (mut task, dir) = package_fixture(runs);
        let result = dir.join("result.json");
        let unselected = dir.join("deliverables/invented-unused.txt");
        fs::write(&unselected, b"unselected fixture").unwrap();
        task.revision = 1;
        failed_package(runs, &task, 1);
        task.revision = 2;
        assert!(package_retry(&dir, &task, &Value::Null).unwrap().is_null());
        assert!(result.exists());
        failed_package(runs, &task, 1);
        let retry = package_retry(&dir, &task, &Value::Null).unwrap();
        assert!(retry["prompt"].as_str().unwrap().contains(PACKAGE_REASON));
        let seed = dir.join(retry["seed"].as_str().unwrap());
        assert_eq!(
            fs::read(seed.join("deliverables/nested/invented-note.pdf")).unwrap(),
            b"fixture PDF"
        );
        assert!(!seed.join("deliverables/invented-unused.txt").exists());
        assert!(unselected.exists());
        assert_eq!(
            fs::read_to_string(seed.join("previous-result.json")).unwrap(),
            PACKAGE_RESULT
        );
        assert!(!result.exists());
        assert_eq!(package_retry(&dir, &task, &Value::Null).unwrap(), retry);
    }

    #[test]
    fn package_retry_keeps_an_older_result_when_the_marker_already_has_a_seed() {
        let temp = tempfile::tempdir().unwrap();
        let (task, dir) = package_fixture(temp.path());
        failed_package(temp.path(), &task, 1);
        let retry = package_retry(&dir, &task, &Value::Null).unwrap();
        assert!(retry["seed"].is_string());
        let result = dir.join("result.json");
        fs::write(&result, PACKAGE_RESULT).unwrap();
        set_modified(&result, 100);
        assert!(package_retry(&dir, &task, &Value::Null).unwrap().is_null());
        assert!(result.exists());
    }

    #[test]
    fn package_retry_keeps_a_newer_result_even_without_a_seed() {
        let temp = tempfile::tempdir().unwrap();
        let (task, dir) = package_fixture(temp.path());
        failed_package(temp.path(), &task, 1);
        let result = dir.join("result.json");
        set_modified(&result, 102);
        assert!(package_retry(&dir, &task, &Value::Null).unwrap().is_null());
        assert!(result.exists());
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 3);
    }

    #[test]
    fn package_retry_over_budget_leaves_result_and_outputs_in_place() {
        use outreach_live::local_run::MAX_REPAIR_BYTES;

        let temp = tempfile::tempdir().unwrap();
        let (task, dir) = package_fixture(temp.path());
        let member = dir.join("deliverables/nested/invented-note.pdf");
        // The PDF alone fits, but the result plus PDF exceeds the budget.
        File::options()
            .write(true)
            .open(&member)
            .unwrap()
            .set_len(MAX_REPAIR_BYTES)
            .unwrap();
        failed_package(temp.path(), &task, 1);
        let retry = package_retry(&dir, &task, &Value::Null).unwrap();
        assert!(retry["seed"].is_null());
        assert!(retry["prompt"].as_str().unwrap().contains(PACKAGE_REASON));
        assert_eq!(
            fs::read_to_string(dir.join("result.json")).unwrap(),
            PACKAGE_RESULT
        );
        assert_eq!(fs::metadata(member).unwrap().len(), MAX_REPAIR_BYTES);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 3);
    }

    #[test]
    fn package_retry_omits_an_existing_seed_with_a_missing_member() {
        let temp = tempfile::tempdir().unwrap();
        let (task, dir) = package_fixture(temp.path());
        failed_package(temp.path(), &task, 1);
        let retry = package_retry(&dir, &task, &Value::Null).unwrap();
        let seed = dir.join(retry["seed"].as_str().unwrap());
        fs::remove_file(seed.join("deliverables/nested/invented-note.pdf")).unwrap();

        let fresh = package_retry(&dir, &task, &Value::Null).unwrap();
        assert!(fresh["seed"].is_null());
        assert_eq!(fresh["prompt"], retry["prompt"]);
        assert!(seed.join("previous-result.json").is_file());
    }

    #[cfg(unix)]
    #[test]
    fn package_retry_omits_the_seed_for_symlink_members_and_ancestors() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let (task, dir) = package_fixture(temp.path());
        let nested = dir.join("deliverables/nested");
        let member = nested.join("invented-note.pdf");
        let outside = temp.path().join("invented-note.pdf");
        fs::rename(&member, &outside).unwrap();
        symlink(&outside, &member).unwrap();
        failed_package(temp.path(), &task, 1);
        let retry = package_retry(&dir, &task, &Value::Null).unwrap();
        assert!(retry["seed"].is_null());
        assert!(retry["prompt"].as_str().unwrap().contains(PACKAGE_REASON));
        fs::remove_file(member).unwrap();
        fs::remove_dir(&nested).unwrap();
        symlink(temp.path(), &nested).unwrap();
        assert_eq!(package_retry(&dir, &task, &Value::Null).unwrap(), retry);
        assert!(dir.join("result.json").is_file());
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 3);
    }

    #[cfg(unix)]
    #[test]
    fn package_retry_rejects_a_symlinked_previous_result() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let (task, dir) = package_fixture(temp.path());
        failed_package(temp.path(), &task, 1);
        let retry = package_retry(&dir, &task, &Value::Null).unwrap();
        let previous = dir
            .join(retry["seed"].as_str().unwrap())
            .join("previous-result.json");
        let outside = temp.path().join("invented-result.json");
        fs::rename(&previous, &outside).unwrap();
        symlink(&outside, &previous).unwrap();

        assert_eq!(
            package_retry(&dir, &task, &Value::Null)
                .unwrap_err()
                .to_string(),
            "Unsafe result cache"
        );
    }

    #[test]
    fn three_consecutive_package_failures_retire_only_that_revision() {
        let temp = tempfile::tempdir().unwrap();
        let runs = temp.path();
        let (task, dir) = package_fixture(runs);
        assert!(available(runs, &task));
        for number in 1..=MAX_FAILURES {
            failed_package(runs, &task, number);
            assert_eq!(available(runs, &task), number < MAX_FAILURES);
            if number < MAX_FAILURES {
                assert!(package_retry(&dir, &task, &Value::Null).unwrap()["seed"].is_string());
                let result = dir.join("result.json");
                fs::write(&result, PACKAGE_RESULT).unwrap();
                set_modified(&result, 100 + u64::from(number));
            }
        }
        let successor = Candidate {
            revision: task.revision + 1,
            ..task
        };
        assert!(available(runs, &successor));
    }

    fn failure() -> Value {
        object([
            ("exception_class", string("ValueError")),
            ("stage", string("remote")),
            ("message", string("Remote execution failed")),
        ])
    }

    #[test]
    fn only_unconfirmed_cleanup_exits_with_code_two() {
        assert_eq!(
            report(Err(CleanupUnconfirmed::default().into())),
            ExitCode::from(2)
        );
        assert_eq!(
            report(Err("Remote cleanup unconfirmed".into())),
            ExitCode::FAILURE
        );
        assert_eq!(report(Ok(())), ExitCode::SUCCESS);
    }

    #[test]
    fn marker_rejects_untrusted_free_text_and_preserves_existing_files() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path();
        let task = Candidate {
            id: "job".into(),
            revision: 2,
        };
        let cancel = runs.join("stop");
        let dir = attempts(runs, &task).unwrap();
        fs::create_dir_all(&dir).unwrap();
        let first = marker(&dir, &task, 1);
        fs::write(&first, "prior").unwrap();
        let mut bad = failure();
        bad["exception_class"] = string("secret\nClass");
        bad["origin"] = string("check.py:9 validate\nsecret");
        bad["stage"] = string("secret");
        bad["message"] = string("secret");
        let detail = diagnostic(&dir, task.revision, &cancel);
        fs::write(&detail, r#"{"error_code":1008,"http_status":400,"message":"Validation error: secret","secret":"secret"}"#).unwrap();
        record_failure(runs, &task, &cancel, &bad).unwrap();
        let raw = fs::read_to_string(marker(&dir, &task, 2)).unwrap();
        assert_eq!(fs::read_to_string(first).unwrap(), "prior");
        assert!(!raw.contains("secret"));
        let value = CanonValue::parse(&raw).unwrap().into_value();
        assert_eq!(value["exception_class"], "Exception");
        assert!(value.get("origin").is_none());
        assert_eq!(value["stage"], "remote");
        assert_eq!(value["http_status"], 400);
        assert_eq!(value["error_code"], 1008);
    }

    #[test]
    fn result_binding_is_immutable_across_retries() {
        let dir = tempfile::tempdir().unwrap();
        let first = "a".repeat(64);
        let source = "b".repeat(64);
        let path = dir.path().join("parsed.sha256");
        bind_result(dir.path(), &first, &source, Some("{}")).unwrap();
        let saved = fs::read_to_string(&path).unwrap();
        bind_result(dir.path(), &first, &source, None).unwrap();
        assert!(bind_result(dir.path(), &source, &source, None).is_err());
        assert!(bind_result(dir.path(), &first, &first, None).is_err());
        assert!(bind_result(dir.path(), "not a digest", &source, None).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), saved);
        fs::remove_file(path).unwrap();
        assert!(bind_result(dir.path(), &first, &source, None).is_err());
    }

    #[test]
    fn a_pool_only_claims_its_own_diagnostic_once() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path().join("local-runs");
        let task = Candidate {
            id: "job".into(),
            revision: 7,
        };
        let first = workspace.path().join("first/stop");
        let other = workspace.path().join("other/stop");
        let dir = attempts(&runs, &task).unwrap();
        let detail = diagnostic(&dir, task.revision, &first);
        write_diagnostic(
            &detail,
            &NyxRejection {
                http_status: Some(400),
                error_code: Some(1008),
                message: Some("Validation error: command too long".into()),
                retry_after: None,
            },
            true,
        )
        .unwrap();
        let read_marker = |n| {
            CanonValue::parse(&fs::read_to_string(marker(&dir, &task, n)).unwrap())
                .unwrap()
                .into_value()
        };
        let mut located = failure();
        located["origin"] = string("local_run.py:555 execute");
        record_failure(&runs, &task, &other, &located).unwrap();
        assert_eq!(read_marker(1), located);
        record_failure(&runs, &task, &first, &failure()).unwrap();
        let mut expected = failure();
        expected["http_status"] = Value::from(400);
        expected["error_code"] = Value::from(1008);
        expected["nyxid_message"] = string("Validation error: command too long");
        assert_eq!(read_marker(2), expected);
        assert!(!detail.exists());
        record_failure(&runs, &task, &first, &failure()).unwrap();
        assert_eq!(read_marker(3), failure());
    }

    #[test]
    fn cleanup_accounting_errors_leave_private_diagnostics_without_charging_attempts() {
        use std::os::unix::fs::PermissionsExt;
        let base = tempfile::tempdir().unwrap();
        let runs = base.path();
        let dir = runs.join("job");
        fs::create_dir(&dir).unwrap();
        let rows = CanonValue::parse(
            r#"[{"id":"job","revision":7,"stage":"cleanup","message":"secret"}]"#,
        )
        .unwrap()
        .into_value();
        let lock = task_lock(&dir).unwrap();
        let check = |session: &str, expected: &str| {
            let cancel = runs.join(session);
            let failed = record_failures(runs, &rows, &cancel, "root").unwrap();
            assert_eq!(failed.retry_after, candidates(&rows).unwrap());
            let hash = sha256(cancel.as_os_str().as_encoded_bytes());
            let path = dir.join(format!("attempts/r7-unaccounted-{}", &hash[..16]));
            assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o077, 0);
            let text = fs::read_to_string(path).unwrap();
            assert!(!text.contains("secret"));
            assert_eq!(
                CanonValue::parse(&text).unwrap().into_value()["message"],
                expected
            );
            assert!(!dir.join("attempts/r7-1").exists());
        };
        check("first", "Task lock unavailable");
        drop(lock);
        fs::write(dir.join(RESERVATION), "secret").unwrap();
        check("second", "Cannot read local reservation");
        assert_eq!(fs::read_to_string(dir.join(RESERVATION)).unwrap(), "secret");
    }

    fn expire(path: &Path) {
        let modified = path.metadata().unwrap().modified().unwrap();
        File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(modified - CREDENTIAL_COOLDOWN)
            .unwrap();
    }

    #[test]
    fn release_deadlines_consume_attempts_but_network_timeouts_expire() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path();
        let cancel = runs.join("stop");
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        let dir = attempts(runs, &task).unwrap();
        let input = object([
            ("release_tag", string("sample")),
            ("name", string("example.pdf")),
            ("bytes", 3.into()),
            ("sha256", string(sha256(b"abc"))),
        ]);
        let deadline =
            stage_local_inputs(runs, "fixture/repo", &input, None, monotonic()).unwrap_err();
        let network = ReleaseFailure::Transfer(io::Error::from(io::ErrorKind::TimedOut).into());
        let record = |message: String| {
            let failure = object([
                ("stage", string("inputs")),
                ("exception_class", string("ReleaseInputError")),
                ("message", string(message)),
            ]);
            record_failure(runs, &task, &cancel, &failure).unwrap();
        };
        record(network.to_string());
        let first = marker(&dir, &task, 1);
        assert!(matches!(attempt(&first), Attempt::CoolingDown));
        expire(&first);
        assert!(available(runs, &task));
        for number in 1..=MAX_FAILURES {
            record(deadline.to_string());
            let path = marker(&dir, &task, number);
            expire(&path);
            assert!(matches!(attempt(&path), Attempt::Permanent));
            assert_eq!(available(runs, &task), number < MAX_FAILURES);
        }
    }

    #[test]
    fn cooldown_expires_on_invalid_or_stale_mtime() {
        let now = Duration::from_secs(10_000);
        let current = UNIX_EPOCH + now;
        let tick = Duration::from_nanos(1);
        assert!(!cooling_down(Err(io::ErrorKind::Unsupported.into()), now));
        assert!(!cooling_down(Ok(UNIX_EPOCH - tick), now));
        assert!(!cooling_down(Ok(current - CREDENTIAL_COOLDOWN), now));
        assert!(cooling_down(Ok(current - CREDENTIAL_COOLDOWN + tick), now));
        assert!(cooling_down(Ok(current + CREDENTIAL_COOLDOWN), now));
        assert!(!cooling_down(Ok(current + CREDENTIAL_COOLDOWN + tick), now));
    }

    #[test]
    fn ordinary_graph_failures_cannot_be_reclassified_as_legacy_sign_in() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path();
        let cancel = runs.join("stop");
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        let dir = attempts(runs, &task).unwrap();
        let mut gate = object([
            ("stage", string("prepare")),
            ("exception_class", string("GateError")),
            ("origin", string("credentials.py:215 graph_access")),
            (
                "message",
                string("Microsoft authenticated a different mailbox"),
            ),
            ("msal_error", string("invalid_grant\nprivate")),
        ]);
        for n in 1..=MAX_FAILURES {
            record_failure(runs, &task, &cancel, &gate).unwrap();
            let path = marker(&dir, &task, n);
            let raw = fs::read_to_string(&path).unwrap();
            let value = CanonValue::parse(&raw).unwrap().into_value();
            assert_eq!(value["transient"], false);
            assert!(value.get("msal_error").is_none());
            expire(&path);
            assert!(matches!(attempt(&path), Attempt::Permanent));
            gate["message"] = string("Task preparation failed");
        }
        assert!(!available(runs, &task));
    }

    #[test]
    fn only_an_ordinary_failure_can_replace_a_cooling_slot_when_full() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path();
        let cancel = runs.join("stop");
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        let dir = attempts(runs, &task).unwrap();
        let cooling = marker(&dir, &task, 2);
        let mut outage = object([
            ("stage", string("prepare")),
            ("exception_class", string("ConnectTimeout")),
            ("origin", string("credentials.py:225 graph_access")),
        ]);
        record_failure(runs, &task, &cancel, &failure()).unwrap();
        record_failure(runs, &task, &cancel, &outage).unwrap();
        record_failure(runs, &task, &cancel, &failure()).unwrap();
        assert!(matches!(attempt(&cooling), Attempt::CoolingDown));
        outage["exception_class"] = string("ReadTimeout");
        record_failure(runs, &task, &cancel, &outage).unwrap();
        assert!(
            fs::read_to_string(&cooling)
                .unwrap()
                .contains("ConnectTimeout")
        );
        record_failure(runs, &task, &cancel, &failure()).unwrap();
        expire(&cooling);
        assert!(!available(runs, &task));
        for n in 1..=MAX_FAILURES {
            let raw = fs::read_to_string(marker(&dir, &task, n)).unwrap();
            assert_eq!(CanonValue::parse(&raw).unwrap().into_value(), failure());
        }
    }

    #[test]
    fn graph_keychain_errors_use_only_the_transient_marker() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path();
        let cancel = runs.join("stop");
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        let dir = attempts(runs, &task).unwrap();
        let path = marker(&dir, &task, 1);
        let outage = object([
            ("id", string("job")),
            ("revision", Value::from(1)),
            ("stage", string("prepare")),
            ("exception_class", string("KeychainError")),
            ("origin", string("credentials.py:211 graph_access")),
            ("keychain_status", Value::from(-25308)),
        ]);
        for _ in 0..=MAX_FAILURES {
            let recorded =
                record_failures(runs, &Value::Array(vec![outage.clone()]), &cancel, "root")
                    .unwrap();
            assert_eq!(recorded.graph_keychain, 1);
            assert!(recorded.retry_after.is_empty());
            let raw = fs::read_to_string(&path).unwrap();
            let record = CanonValue::parse(&raw).unwrap().into_value();
            assert_eq!(record["transient"], true);
            assert_eq!(record["keychain_status"], -25308);
            assert!(!available(runs, &task));
            expire(&path);
            assert!(available(runs, &task));
        }
        assert_eq!(fs::read_dir(dir).unwrap().count(), 1);
    }

    #[test]
    fn keychain_restart_and_warning_have_independent_hourly_limits() {
        use RestartDecision::{Continue, Restart, Warn};

        let workspace = tempfile::tempdir().unwrap();
        let decide = |now| keychain_restart_decision(workspace.path(), now).unwrap();
        assert_eq!(decide(100), Restart);
        assert_eq!(decide(200), Warn);
        assert_eq!(decide(300), Continue);
        assert_eq!(decide(3_600_099), Continue);
        assert_eq!(decide(3_600_100), Restart);
        assert_eq!(decide(3_600_199), Continue);
        assert_eq!(decide(3_600_200), Warn);
    }

    #[test]
    fn credential_cooldown_survives_restart_and_reuses_only_expired_slots() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path();
        let cancel = runs.join("stop");
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        let dir = attempts(runs, &task).unwrap();
        let path = marker(&dir, &task, 2);
        let mut credentials = object([
            ("stage", string("prepare")),
            ("exception_class", string("ConnectTimeout")),
            ("origin", string("credentials.py:211 graph_access")),
            ("message", string("private")),
        ]);
        record_failure(runs, &task, &cancel, &failure()).unwrap();
        record_failure(runs, &task, &cancel, &credentials).unwrap();
        let raw = fs::read_to_string(&path).unwrap();
        let value = CanonValue::parse(&raw).unwrap().into_value();
        assert_eq!(value["transient"], true);
        assert!(!raw.contains("private"));
        assert!(!available(runs, &task));

        // Another worker's ordinary failure can occupy the final slot.
        record_failure(runs, &task, &cancel, &failure()).unwrap();
        expire(&path);
        assert!(available(runs, &task));
        credentials["exception_class"] = string("GateError");
        credentials["message"] =
            string("Microsoft requires interactive sign-in; no mailbox operation was attempted");
        record_failure(runs, &task, &cancel, &credentials).unwrap();
        assert!(!available(runs, &task));
        expire(&path);
        assert!(available(runs, &task));
        record_failure(runs, &task, &cancel, &failure()).unwrap();
        assert!(!available(runs, &task));
        for n in 1..=MAX_FAILURES {
            let raw = fs::read_to_string(marker(&dir, &task, n)).unwrap();
            assert_eq!(CanonValue::parse(&raw).unwrap().into_value(), failure());
        }
    }

    #[test]
    fn only_known_legacy_credentials_can_expire() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path();
        let task = Candidate {
            id: "job".into(),
            revision: 1,
        };
        let dir = attempts(runs, &task).unwrap();
        fs::create_dir_all(&dir).unwrap();
        for n in 1..=MAX_FAILURES {
            fs::write(marker(&dir, &task, n), "").unwrap();
        }
        assert!(!available(runs, &task));
        let path = marker(&dir, &task, 3);
        for (stage, class, origin, retry) in [
            (
                "prepare",
                "GateError",
                "credentials.py:215 graph_access",
                true,
            ),
            (
                "prepare",
                "KeychainError",
                "credentials.py:211 graph_access",
                true,
            ),
            (
                "prepare",
                "GateError",
                "credentials.py:221 graph_access",
                false,
            ),
            (
                "prepare",
                "KeychainError",
                "other.py:211 graph_access",
                false,
            ),
            (
                "remote",
                "KeychainError",
                "credentials.py:211 graph_access",
                false,
            ),
        ] {
            let old = object([
                ("stage", string(stage)),
                ("exception_class", string(class)),
                ("origin", string(origin)),
                ("message", string("Task preparation failed")),
            ]);
            write_private(&path, &old).unwrap();
            assert!(!available(runs, &task));
            expire(&path);
            assert_eq!(available(runs, &task), retry);
        }
    }

    #[test]
    fn three_failures_survive_restart_and_only_block_the_failed_revision() {
        let workspace = tempfile::tempdir().unwrap();
        let runs = workspace.path().join("local-runs");
        let cancel = workspace.path().join("stop");
        let mut task = Candidate {
            id: "job".into(),
            revision: 4,
        };
        for _ in 0..3 {
            assert!(available(&runs, &task));
            record_failure(&runs, &task, &cancel, &failure()).unwrap();
        }
        assert!(!available(&runs, &task));
        record_failure(&runs, &task, &cancel, &failure()).unwrap();
        assert_eq!(runs.join("job/attempts").read_dir().unwrap().count(), 3);
        task.revision = 5;
        assert!(available(&runs, &task));
        task.revision = 4;
        fs::remove_dir_all(runs.join("job/attempts")).unwrap();
        assert!(available(&runs, &task));
        task.id = "../other".into();
        assert!(!available(&runs, &task));
        assert!(record_failure(&runs, &task, &cancel, &failure()).is_err());
    }
}
