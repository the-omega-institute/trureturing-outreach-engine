use crate::{Error, Result, json, optional_json, take};
use outreach_canon::{SerializeOptions, Value, dumps, sha256, workflow};
use outreach_cli::tick::{
    self, Options,
    transport::{LiveReads, Observations, Reads},
};
use outreach_core::{Environment, object, s};
use outreach_ledger::Ledger;
use std::{
    collections::BTreeMap,
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};

pub const HELP: &str = "Usage: outreach tick --shadow --snapshot PATH --root PRIVATE_DATA --now UNIX_SECONDS [--observations GETS.json | --live-reads] [--output NEW_PRIVATE_JSON]\n       outreach tick compare --report SHADOW.json --next-snapshot PATH [--output NEW_PRIVATE_JSON]\n  --seconds N              Tick budget (default OUTREACH_TICK_BUDGET_SECONDS or 540)\n  --engine-root PATH       Public source tree (default checkout discovery)\n  --revision COMMIT        Source pin (default current engine HEAD)\n  --policy-revision COMMIT Private policy pin\n  --key-file PATH          Explicit reviewer key for publication/Mathesis\n  --result-seconds N      Result collection window (default 120)\n  --result-unit-seconds N Per-result collection budget (default 240)\n  --generation N           Snapshot pointer generation (default 0)\n  --observations PATH      Exact GET observations; missing reads fail closed\n  --live-reads             Permit authenticated GET only; Agent file content remains disabled\n  --live-file-content-reads Permit Agent workspace content reads; never run during a production coordinator tick\n  No non-shadow tick, workflow switch or production writer is enabled.\n";
fn required(args: &mut Vec<String>, name: &str) -> Result<String> {
    take(args, name)?.ok_or_else(|| Error::Argument(format!("Missing {name}")))
}
fn number(args: &mut Vec<String>, flag: &str, key: &str, default: &str) -> Result<f64> {
    let v = take(args, flag)?
        .or_else(|| env::var(key).ok())
        .unwrap_or_else(|| default.into())
        .parse::<f64>()
        .map_err(|_| Error::Argument(format!("Invalid {flag}")))?;
    if !v.is_finite() || v < 0. {
        return Err(format!("Invalid {flag}").into());
    }
    Ok(v)
}
fn flag(args: &mut Vec<String>, name: &str) -> Result<bool> {
    if let Some(i) = args.iter().position(|v| v == name) {
        args.remove(i);
        if args.iter().any(|v| v == name) {
            return Err(format!("Duplicate {name}").into());
        }
        Ok(true)
    } else {
        Ok(false)
    }
}
fn emit(value: &Value, output: Option<String>) -> Result<()> {
    let raw = dumps(
        value,
        SerializeOptions {
            indent: Some("  "),
            sort_keys: true,
            ensure_ascii: false,
            ..Default::default()
        },
    )? + "\n";
    if let Some(path) = output {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(path)?.write_all(raw.as_bytes())?;
    } else {
        print!("{raw}");
    }
    Ok(())
}
pub fn run(mut args: Vec<String>) -> Result<()> {
    args.remove(0);
    if flag(&mut args, "--help")? {
        print!("{HELP}");
        return Ok(());
    }
    let output = take(&mut args, "--output")?;
    if args.first().map(String::as_str) == Some("compare") {
        args.remove(0);
        let report = json(Path::new(&required(&mut args, "--report")?))?;
        let next = PathBuf::from(required(&mut args, "--next-snapshot")?);
        if !args.is_empty() {
            return Err(HELP.into());
        }
        let tables = Ledger::open(&next)?.replay_snapshot()?;
        let mut result = tick::compare::compare(&report, &tables)?;
        result["next_snapshot_sha256"] = sha256(&fs::read(&next)?).into();
        return emit(&result, output);
    }
    if !flag(&mut args, "--shadow")? {
        return Err(
            "Only --shadow is implemented; production cutover is not authorized by this command"
                .into(),
        );
    }
    let snapshot = PathBuf::from(required(&mut args, "--snapshot")?);
    let engine = take(&mut args, "--engine-root")?
        .or_else(|| env::var("OUTREACH_ENGINE_ROOT").ok())
        .map(PathBuf::from)
        .or_else(|| {
            env::current_dir()
                .ok()?
                .ancestors()
                .find(|p| p.join("managed/control.py").is_file())
                .map(Path::to_path_buf)
        })
        .ok_or("Use --engine-root outside a checkout")?
        .canonicalize()?;
    let root = PathBuf::from(
        take(&mut args, "--root")?
            .or_else(|| env::var("OUTREACH_DATA_ROOT").ok())
            .ok_or("--root or OUTREACH_DATA_ROOT is required")?,
    )
    .canonicalize()?;
    let config_path = if root == engine
        && env::var("GITHUB_ACTIONS").as_deref() != Ok("true")
        && !root.join("config.json").is_file()
    {
        root.join("private-data/config.json")
    } else {
        root.join("config.json")
    };
    let config = json(&config_path)?;
    let now = required(&mut args, "--now")?
        .parse::<f64>()
        .map_err(|_| "Invalid --now")?;
    if !now.is_finite() || now < 0. {
        return Err("Invalid --now".into());
    }
    let seconds = number(
        &mut args,
        "--seconds",
        "OUTREACH_TICK_BUDGET_SECONDS",
        "540",
    )?;
    let grace = number(
        &mut args,
        "--reserve-grace",
        "OUTREACH_RESERVE_GRACE_SECONDS",
        "30",
    )?;
    let pool_idle_seconds = number(
        &mut args,
        "--pool-idle-seconds",
        "OUTREACH_POOL_IDLE_PAUSE_SECONDS",
        "600",
    )?;
    let result_seconds = number(
        &mut args,
        "--result-seconds",
        "OUTREACH_RESULT_BUDGET_SECONDS",
        "120",
    )?;
    let result_unit_seconds = number(
        &mut args,
        "--result-unit-seconds",
        "OUTREACH_RESULT_UNIT_BUDGET_SECONDS",
        "240",
    )?;
    if result_unit_seconds <= 0. {
        return Err("Invalid result unit budget seconds".into());
    }
    let mut caps = BTreeMap::new();
    for (stage, name) in [
        ("advance", "ADVANCE"),
        ("delivery", "DELIVERY"),
        ("delivery-backlog", "DELIVERY_BACKLOG"),
        ("mathesis", "MATHESIS"),
        ("sent-events", "SENT_EVENTS"),
        ("mailbox-intake", "INTAKE"),
        ("pipeline", "PIPELINE"),
    ] {
        if let Ok(v) = env::var(format!("OUTREACH_{name}_RESERVE_SECONDS")) {
            let v = v.parse::<f64>().map_err(|_| "Invalid reserve override")?;
            if !v.is_finite() || v < 0. {
                return Err("Invalid reserve override".into());
            }
            caps.insert(stage.into(), v);
        }
    }
    let live_reads = flag(&mut args, "--live-reads")?;
    let file_contents = flag(&mut args, "--live-file-content-reads")?;
    if file_contents && !live_reads {
        return Err("--live-file-content-reads requires --live-reads".into());
    }
    let observations = take(&mut args, "--observations")?;
    if live_reads && observations.is_some() {
        return Err("Choose --observations or --live-reads".into());
    }
    let revision = match take(&mut args, "--revision")? {
        Some(v) => v,
        None => {
            let v = Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&engine)
                .output()?;
            if !v.status.success() {
                return Err("Cannot resolve source revision".into());
            }
            String::from_utf8_lossy(&v.stdout).trim().into()
        }
    };
    let policy_revision = take(&mut args, "--policy-revision")?;
    let generation = take(&mut args, "--generation")?
        .unwrap_or_else(|| "0".into())
        .parse::<i64>()
        .map_err(|_| "Invalid --generation")?;
    if generation < 0 {
        return Err("Invalid --generation".into());
    }
    let secret = take(&mut args, "--key-file")?
        .map(|p| fs::read_to_string(p).map(|v| v.trim().as_bytes().to_vec()))
        .transpose()?
        .unwrap_or_default();
    if !args.is_empty() {
        return Err(format!("Unknown tick arguments; {HELP}").into());
    }
    let mut tables = object([]);
    for name in [
        "contacts",
        "refusals",
        "decisions",
        "threads",
        "submissions",
        "results",
        "operations",
        "publications",
        "positive",
    ] {
        tables[name] = optional_json(&root.join("tables").join(format!("{name}.json")))?;
    }
    for name in outreach_core::engagements::TABLES {
        let path = root.join("tables").join(format!("{name}.json"));
        if path.exists() {
            tables[name] = json(&path).unwrap_or(Value::Null);
        }
    }
    for (name, path) in [
        ("firstcontact_workflow", "firstcontact/workflow.json"),
        ("submission_workflow", "submission/workflow.json"),
        ("author_policy", "submission/author-policy.json"),
    ] {
        let overlay = root.join("policy/managed").join(path);
        tables[name] = json(&if overlay.is_file() {
            overlay
        } else {
            engine.join("managed").join(path)
        })?;
    }
    let workflow_source = |kind: &str| {
        workflow(kind, false, |path| {
            let overlay = root.join("policy/managed").join(path);
            let path = if !path.ends_with(".py") && overlay.is_file() {
                overlay
            } else {
                engine.join("managed").join(path)
            };
            fs::read_to_string(path)
                .map(Some)
                .map_err(|_| outreach_canon::Error::new("Workflow input unavailable"))
        })
        .map(Value::String)
    };
    let repo = env::var("OUTREACH_DATA_REPO")
        .unwrap_or_else(|_| s(&config["repositories"]["data"]).into());
    let branch = env::var("OUTREACH_DATA_BRANCH").unwrap_or_else(|_| "main".into());
    let source_hash = sha256(&fs::read(&snapshot)?);
    let initial = Ledger::open(&snapshot)?.replay_snapshot()?;
    crate::offline::firstcontact_pins(&root, &initial, &mut tables, &workflow_source);
    let baseline = tick::inventory(&initial)?;
    let options = Options {
        now,
        seconds,
        grace,
        pool_idle_seconds,
        result_seconds,
        result_unit_seconds,
        caps,
        live_reads,
        generation,
        engine: engine.clone(),
        root: root.clone(),
        revision,
        policy_revision,
        secret,
        repo,
        branch,
    };
    let env = Environment {
        config,
        tables,
        workflow: &workflow_source,
    };
    // Scratch exists only for live HTTP read bytes and is removed on drop.
    let scratch = Scratch::new()?;
    let reader = if live_reads {
        Reads::Live(LiveReads {
            http: outreach_github::transport::Http::new(&scratch.0, tick::Clock::new(now, false))
                .map_err(|_| "Cannot initialize live read transport")?,
            file_contents,
        })
    } else {
        Reads::Offline(Observations(
            observations
                .as_deref()
                .map(|p| json(Path::new(p)))
                .transpose()?
                .unwrap_or(Value::Array(vec![])),
        ))
    };
    let mut report = tick::run(initial, &env, reader, &options)
        .map_err(|e| Error::Argument(format!("Shadow setup failed: {}", s(&e.summary["type"]))))?;
    if sha256(&fs::read(&snapshot)?) != source_hash {
        return Err("Snapshot changed during shadow pass".into());
    }
    report["snapshot_sha256"] = source_hash.into();
    report["baseline"] = Value::Array(baseline);
    report["source_revision"] = options.revision.into();
    emit(&report, output)
}
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Result<Self> {
        let path = env::temp_dir().join(format!("outreach-shadow-{}", std::process::id()));
        let mut b = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            b.mode(0o700);
        }
        b.create(&path)?;
        Ok(Self(path))
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
