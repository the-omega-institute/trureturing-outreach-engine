//! Private local_run adapter. The pool asks the existing read-only operator
//! for ordered IDs and dispatches to the very same execute() as a single run.
use outreach_canon::{CanonValue, SerializeOptions, Value, dumps, sha256};
use outreach_core::{
    local_pool::{Candidate, MAX_FAILURES, Pool},
    object, string,
};
use outreach_live::local_run::{
    BLOCKED_COMMAND_ERROR, CleanupUnconfirmed, Exec, Nyx, NyxRejection, RemotePreflight, Result,
    Run, check_command_patterns, monotonic, safe_id, wait,
};
use std::{
    collections::BTreeSet,
    env,
    fs::{self, File},
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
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

// The adapter creates a fresh cancellation path for each invocation. Its
// workers and scheduler share it, including when other pools use this workspace.
fn diagnostic(dir: &Path, revision: u64, cancel: &Path) -> PathBuf {
    let session = sha256(cancel.as_os_str().as_encoded_bytes());
    dir.join(format!("r{revision}-nyxid-{}", &session[..16]))
}

fn write_diagnostic(path: &Path, class: &NyxRejection) -> Result<()> {
    let dir = path.parent().ok_or("Missing diagnostic directory")?;
    fs::create_dir_all(dir)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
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
    if let Some(message) = &class.message {
        value["message"] = string(message);
    }
    writeln!(file, "{}", dumps(&value, SerializeOptions::default())?)?;
    file.persist(path)?;
    Ok(())
}

fn record_failure(runs: &Path, task: &Candidate, cancel: &Path) -> Result<()> {
    let dir = attempts(runs, task)?;
    fs::create_dir_all(&dir)?;
    let detail = diagnostic(&dir, task.revision, cancel);
    // Exclusive creation counts concurrent reports without a read/modify/write race.
    for number in 1..=MAX_FAILURES {
        let path = marker(&dir, task, number);
        match File::create_new(&path) {
            Ok(_) => {
                if detail.symlink_metadata().is_ok_and(|m| m.is_file()) {
                    // If the move fails the marker still counts and the
                    // original private diagnostic remains available.
                    let _ = fs::rename(detail, path);
                }
                break;
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn available(runs: &Path, task: &Candidate) -> bool {
    let Ok(attempts) = attempts(runs, task) else {
        return false;
    };
    let dir = runs.join(&task.id);
    if dir.join("staged.json").exists()
        || marker(&attempts, task, MAX_FAILURES)
            .try_exists()
            .unwrap_or(true)
    {
        return false;
    }
    // Advisory preflight only. execute() holds the definitive flock through staging.
    match File::open(dir.join(".lock")) {
        Ok(lock) => lock.try_lock().is_ok(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    }
}

fn schedule(config: &Value, exec: &impl Exec, cancel: &Path, interval: Duration) -> Result<()> {
    for key in ["root", "reasoning_effort"] {
        if let Some(value) = config[key].as_str() {
            check_command_patterns(value)?;
        }
    }
    let mut pool = Pool::new(
        config["min_parallel"]
            .as_u64()
            .ok_or("Missing minimum")?
            .try_into()?,
        config["max_parallel"]
            .as_u64()
            .ok_or("Missing maximum")?
            .try_into()?,
        config["min_free_percent"]
            .as_u64()
            .ok_or("Missing memory threshold")?
            .try_into()?,
    )
    .ok_or("Invalid pool limits")?;
    let workspace = Path::new(config["workspace"].as_str().ok_or("Missing workspace")?);
    let runs = workspace.join("local-runs");
    let start = monotonic();
    let mut reported_blocked = false;
    while !cancel.try_exists()? {
        emit(string("snapshot"))?;
        let snapshot = read()?;
        let failed = candidates(&snapshot["failed"])?;
        for task in &failed {
            record_failure(&runs, task, cancel)?;
        }
        if snapshot["stop"] == true {
            break;
        }
        let active: BTreeSet<_> = strings(&snapshot["active"])?.into_iter().collect();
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
        let step = pool.step(
            start.elapsed().as_secs(),
            ordered.into_iter().filter(|task| available(&runs, task)),
            &active,
            &failed,
            || {
                exec.free_percent().unwrap_or_else(|error| {
                    // Probes are pool-wide and must never cost a task an attempt.
                    if let Some(class) = error.downcast_ref::<NyxRejection>() {
                        let _ = write_diagnostic(&workspace.join("nyxid-pool.json"), class);
                    }
                    None
                })
            },
        );
        let ids = if cancel.try_exists()? {
            vec![]
        } else {
            step.start
        };
        let status = object([
            ("active", Value::from(active.len())),
            ("starting", Value::from(ids.len())),
            ("staged", snapshot["staged"].clone()),
            ("failed", Value::from(failed.len())),
            ("snapshot_ok", snapshot["snapshot_ok"].clone()),
            ("free_percent", step.free.map_or(Value::Null, Value::from)),
        ]);
        emit(object([
            ("start", Value::Array(ids.into_iter().map(string).collect())),
            ("status", status),
        ]))?;
        wait(cancel, interval);
    }
    Ok(())
}

fn run() -> Result<()> {
    let request = read()?;
    let required = |key: &str| request[key].as_str().ok_or("Missing local-run option");
    let exec = Nyx::new(required("service")?, required("principal")?);
    let cancel = Path::new(required("cancel")?);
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
    let runner = Run {
        exec: &exec,
        directory: &directory,
        root: required("root")?,
        id: binding["task_id"].as_str().ok_or("Missing task ID")?,
        revision: binding["task_revision"]
            .as_u64()
            .ok_or("Missing revision")?,
        cancel,
        interval,
        timeout: request["timeout"].as_u64().map(Duration::from_secs),
        token,
    };
    let detail = || attempt_dir(&directory).map(|dir| diagnostic(&dir, runner.revision, cancel));
    if let Ok(path) = detail() {
        let _ = fs::remove_file(path);
    }
    let result = runner.execute(&strings(&request["argv"])?);
    // Diagnostics are best effort. In particular a write failure must never
    // hide an unconfirmed cleanup or change the scheduler's stop signal.
    if let Err(error) = &result
        && let Some(class) = error
            .downcast_ref::<NyxRejection>()
            .or_else(|| error.source()?.downcast_ref())
        && let Ok(path) = detail()
    {
        let _ = write_diagnostic(&path, class);
    }
    result
}

fn report(result: Result<()>) -> ExitCode {
    if let Err(error) = result {
        if let Some(cleanup) = error.downcast_ref::<CleanupUnconfirmed>() {
            eprintln!("{cleanup}");
            return ExitCode::from(2);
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
            },
        )
        .unwrap();
        let original = fs::read(&detail).unwrap();
        record_failure(&runs, &task, &other).unwrap();
        assert!(fs::read(marker(&dir, &task, 1)).unwrap().is_empty());
        record_failure(&runs, &task, &first).unwrap();
        assert_eq!(fs::read(marker(&dir, &task, 2)).unwrap(), original);
        assert!(!detail.exists());
        record_failure(&runs, &task, &first).unwrap();
        assert!(fs::read(marker(&dir, &task, 3)).unwrap().is_empty());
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
            record_failure(&runs, &task, &cancel).unwrap();
        }
        assert!(!available(&runs, &task));
        record_failure(&runs, &task, &cancel).unwrap();
        assert_eq!(runs.join("job/attempts").read_dir().unwrap().count(), 3);
        task.revision = 5;
        assert!(available(&runs, &task));
        task.revision = 4;
        fs::remove_dir_all(runs.join("job/attempts")).unwrap();
        assert!(available(&runs, &task));
        task.id = "../other".into();
        assert!(!available(&runs, &task));
        assert!(record_failure(&runs, &task, &cancel).is_err());
    }
}
