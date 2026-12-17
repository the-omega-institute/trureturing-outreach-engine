//! Private local_run adapter. The pool asks the existing read-only operator
//! for ordered IDs and dispatches to the very same execute() as a single run.
use outreach_canon::{CanonValue, SerializeOptions, Value, dumps};
use outreach_core::{
    local_pool::{Pool, free_percent},
    object, string,
};
use outreach_live::local_run::{Exec, Nyx, Result, Run, monotonic, safe_id, wait};
use std::{
    collections::BTreeSet,
    env,
    fs::{self, File},
    io::{self, BufRead, Write},
    path::Path,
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

fn available(runs: &Path, id: &str) -> bool {
    if !safe_id(id) {
        return false;
    }
    let dir = runs.join(id);
    if dir.is_symlink() || dir.join("staged.json").exists() {
        return false;
    }
    // Advisory preflight only. execute() holds the definitive flock through staging.
    match File::open(dir.join(".lock")) {
        Ok(lock) => lock.try_lock().is_ok(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    }
}

fn schedule(config: &Value, exec: &impl Exec, cancel: &Path, interval: Duration) -> Result<()> {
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
    let runs =
        Path::new(config["workspace"].as_str().ok_or("Missing workspace")?).join("local-runs");
    let start = monotonic();
    while !cancel.try_exists()? {
        emit(string("snapshot"))?;
        let snapshot = read()?;
        let active: BTreeSet<_> = strings(&snapshot["active"])?.into_iter().collect();
        let failed = strings(&snapshot["failed"])?;
        let ordered = strings(&snapshot["ordered"])?;
        let step = pool.step(
            start.elapsed().as_secs(),
            ordered.into_iter().filter(|id| available(&runs, id)),
            &active,
            &failed,
            || free_percent(&exec.execute("LC_ALL=C memory_pressure").ok()?),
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
    let exec = Nyx {
        service: required("service")?,
        principal: required("principal")?,
    };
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
    runner.execute(&strings(&request["argv"])?)
}

fn main() {
    if let Err(error) = run() {
        // Never forward task inputs, filesystem paths or provider responses.
        let message = error.to_string();
        let reason = match message.as_str() {
            "Remote cleanup unconfirmed"
            | "Remote run interrupted"
            | "Remote Codex timed out"
            | "Remote task is already reserved"
            | "Remote Codex failed; inspect private run logs"
            | "Unsafe remote root"
            | "Codex output checksum mismatch" => &message,
            _ => "Remote execution failed",
        };
        eprintln!("{reason}");
        std::process::exit(if reason == "Remote cleanup unconfirmed" {
            2
        } else {
            1
        });
    }
}
