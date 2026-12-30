//! GitHub Release snapshot adapter. Mirrors managed/control.py Releases calls;
//! only the existing serialized coordinator may instantiate the hosted fence.
use outreach_canon::{Value, canonical, parse, sha256};
use outreach_ledger::{
    Error, Result,
    checkpoint::{Pointer, SnapshotStore},
};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

const RETRY_DELAYS: [u32; 2] = [2, 5];

/// managed.run_log.coordinator_run_id: all steps in the same Actions attempt
/// share this run identity. Local callers supply their own explicit run ID.
pub fn coordinator_run_id(run: &str, attempt: &str) -> String {
    sha256(format!("{run}:{attempt}").as_bytes())[..24].into()
}
pub trait Credential {
    fn token(&mut self) -> Result<String>;
}
pub struct EnvironmentCredential;
impl Credential for EnvironmentCredential {
    fn token(&mut self) -> Result<String> {
        std::env::var("GH_TOKEN")
            .or_else(|_| std::env::var("GITHUB_TOKEN"))
            .ok()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| Error::from("Missing GitHub credential"))
    }
}
/// Transport results are private; callers never print arguments, token or stderr.
pub struct GhOutput {
    pub success: bool,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}
pub trait GhTransport {
    fn run(&mut self, args: &[String], token: &str, timeout: Option<f64>) -> Result<GhOutput>;
}
/// Real process adapter. Its monotonic clock is supplied explicitly by the
/// coordinator; tests substitute the complete transport without spawning gh.
pub struct GhCommand<C> {
    pub clock: C,
}
impl<C: FnMut() -> f64> GhTransport for GhCommand<C> {
    fn run(&mut self, args: &[String], token: &str, timeout: Option<f64>) -> Result<GhOutput> {
        let mut command = Command::new("gh");
        command.args(args).env("GH_TOKEN", token);
        let Some(timeout) = timeout else {
            let out = command.output()?;
            return Ok(GhOutput {
                success: out.status.success(),
                stdout: out.stdout,
                stderr: out.stderr,
            });
        };
        if !timeout.is_finite() || timeout <= 0.0 {
            return Err("Artifact collection deadline reached".into());
        }
        let start = (self.clock)();
        if !start.is_finite() {
            return Err("Invalid monotonic clock".into());
        }
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut stdout = child.stdout.take().ok_or("Missing gh stdout")?;
        let mut stderr = child.stderr.take().ok_or("Missing gh stderr")?;
        // Drain both pipes while waiting so a full provider response cannot
        // deadlock the timeout loop. Output remains private and is never logged.
        let out = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            stdout.read_to_end(&mut bytes).map(|_| bytes)
        });
        let err = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            stderr.read_to_end(&mut bytes).map(|_| bytes)
        });
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) => {}
                Err(e) => break Err(Error::Io(e)),
            }
            let now = (self.clock)();
            if !now.is_finite() || now - start >= timeout {
                break Err("GitHub release operation timed out".into());
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        if status.is_err() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let stdout = out
            .join()
            .map_err(|_| Error::from("GitHub output reader failed"))??;
        let stderr = err
            .join()
            .map_err(|_| Error::from("GitHub output reader failed"))??;
        Ok(GhOutput {
            success: status?.success(),
            stdout,
            stderr,
        })
    }
}
pub trait Backoff {
    /// managed.tick.artifact_io_timeout: None outside an artifact deadline;
    /// otherwise min(remaining, default), refusing an exhausted budget.
    fn timeout(&mut self, default: Option<f64>) -> Result<Option<f64>> {
        Ok(default)
    }
    fn wait(&mut self, seconds: f64) -> Result<()>;
}
pub struct ThreadBackoff;
impl Backoff for ThreadBackoff {
    fn wait(&mut self, seconds: f64) -> Result<()> {
        let duration =
            Duration::try_from_secs_f64(seconds).map_err(|_| Error::from("Invalid retry delay"))?;
        std::thread::sleep(duration);
        Ok(())
    }
}
pub struct DeadlineBudget<C> {
    pub remaining: C,
}
impl<C: FnMut() -> f64> Backoff for DeadlineBudget<C> {
    fn timeout(&mut self, default: Option<f64>) -> Result<Option<f64>> {
        let remaining = (self.remaining)();
        if !remaining.is_finite() || remaining <= 0.0 {
            return Err("Artifact collection deadline reached".into());
        }
        Ok(Some(default.map_or(remaining, |n| n.min(remaining))))
    }
    fn wait(&mut self, seconds: f64) -> Result<()> {
        ThreadBackoff.wait(seconds)
    }
}
/// An explicit proof supplied by the composition root after entering the
/// workflow's existing job concurrency group. It is held for the adapter's
/// lifetime, including read+check+edit+readback. GitHub Releases has no CAS API.
/// It is invalid to create two such leases in independent workflows outside
/// outreach-control-single-writer; no local mutex can replace that hosted lock.
pub struct CoordinatorFence {
    _private: (),
}
impl CoordinatorFence {
    pub fn from_actions(group: &str) -> Result<Self> {
        if group != "outreach-control-single-writer"
            || std::env::var("GITHUB_ACTIONS").as_deref() != Ok("true")
        {
            return Err("Missing coordinator single-writer fence".into());
        }
        Ok(Self { _private: () })
    }
    #[cfg(test)]
    fn synthetic() -> Self {
        Self { _private: () }
    }
}
pub struct GitHubSnapshots<T, C, B> {
    pub transport: T,
    pub credential: C,
    pub backoff: B,
    /// Unix wall time for provider created_at comparisons, independent of the
    /// transport's monotonic deadline clock. Tests inject a fixed observation.
    pub wall_clock: fn() -> Result<f64>,
    incoming_log: String,
    repo: String,
    tag: String,
    scratch: PathBuf,
    // A failed edit may have taken effect. Keep its immutable asset until
    // Checkpoints has reconciled the pointer and asset and calls prune.
    pending_candidates: BTreeSet<String>,
    _fence: CoordinatorFence,
    _scratch_lock: File,
}
impl<T: GhTransport, C: Credential, B: Backoff> GitHubSnapshots<T, C, B> {
    // Keep time an explicit port alongside transport, credentials and backoff.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        transport: T,
        credential: C,
        backoff: B,
        wall_clock: fn() -> Result<f64>,
        incoming_log: String,
        repo: String,
        scratch: &Path,
        fence: CoordinatorFence,
    ) -> Result<Self> {
        if repo.split('/').count() != 2
            || repo.split('/').any(|s| {
                s.is_empty()
                    || !s
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            })
        {
            return Err("Invalid private data repository".into());
        }
        fs::create_dir_all(scratch)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(scratch.join("provider.lock"))?;
        lock.try_lock()
            .map_err(|_| Error::from("Snapshot adapter already active"))?;
        let mut adapter = Self {
            transport,
            credential,
            backoff,
            wall_clock,
            incoming_log,
            repo,
            tag: "outreach-control".into(),
            scratch: scratch.into(),
            pending_candidates: BTreeSet::new(),
            _fence: fence,
            _scratch_lock: lock,
        };
        let private = adapter
            .call(
                vec![
                    "api".into(),
                    format!("repos/{}", adapter.repo),
                    "--jq".into(),
                    ".private".into(),
                ],
                false,
            )?
            .ok_or("Missing repository identity")?;
        if private.as_slice().trim_ascii() != b"true" {
            return Err("Private data operations require a private repository".into());
        }
        Ok(adapter)
    }
    /// main prepares the release before restoring a ledger (control.py:219-224).
    /// The branch is the caller's managed.location data branch, never an engine
    /// checkout branch inferred by this adapter.
    pub fn ensure_release(&mut self, data_branch: &str) -> Result<()> {
        if self.release()?.is_null() {
            self.call(
                vec![
                    "release".into(),
                    "create".into(),
                    self.tag.clone(),
                    "--repo".into(),
                    self.repo.clone(),
                    "--title".into(),
                    "Private Outreach task ledger".into(),
                    "--notes".into(),
                    r#"{"schema_version":1,"snapshot":null}"#.into(),
                    "--target".into(),
                    data_branch.into(),
                    "--prerelease".into(),
                    "--latest=false".into(),
                ],
                false,
            )?;
        }
        Ok(())
    }
    fn output(&mut self, args: &[String]) -> Result<GhOutput> {
        // Generic retries remain read-only; commit reconciles pointer edits.
        let retry = read_only(args);
        let token = self.credential.token()?;
        let mut out = self
            .transport
            .run(args, &token, self.backoff.timeout(None)?)?;
        for delay in if retry { &RETRY_DELAYS[..] } else { &[] } {
            if out.success || !transient_failure(&out.stderr) {
                break;
            }
            let delay = self
                .backoff
                .timeout(Some(f64::from(*delay)))?
                .ok_or("Missing retry delay")?;
            self.backoff.wait(delay)?;
            out = self
                .transport
                .run(args, &token, self.backoff.timeout(None)?)?;
        }
        Ok(out)
    }
    fn call(&mut self, args: Vec<String>, missing: bool) -> Result<Option<Vec<u8>>> {
        let out = self.output(&args)?;
        Self::check_output(out, missing)
    }
    fn check_output(out: GhOutput, missing: bool) -> Result<Option<Vec<u8>>> {
        if out.success {
            return Ok(Some(out.stdout));
        }
        if missing && out.stderr.windows(10).any(|s| s == b"(HTTP 404)") {
            return Ok(None);
        }
        // Deliberately retain only safe classifications, never provider text.
        if out.stderr.windows(18).any(|s| s == b"file_count limited") {
            return Err("GitHub file_count limited".into());
        }
        Err("GitHub release operation failed".into())
    }
    fn edit_pointer(&mut self, args: &[String], previous: &Value, body: &str) -> Result<()> {
        let mut original = None;
        for delay in RETRY_DELAYS.into_iter().map(Some).chain([None]) {
            let out = self.output(args)?;
            let transient = transient_failure(&out.stderr);
            let failure = match Self::check_output(out, false) {
                Ok(_) => return Ok(()),
                Err(failure) if transient => failure,
                Err(failure) => return Err(failure),
            };
            original.get_or_insert(failure);
            // Never repeat an uncertain edit unless the exact previous body
            // is still present. Read failures also stop all further writes.
            let readback = match self.release() {
                Ok(value) if value["id"] == previous["id"] => value,
                _ => return Err(original.expect("failed edit")),
            };
            if readback["body"] == body {
                return Ok(());
            }
            if readback["body"] != previous["body"] {
                return Err(original.expect("failed edit"));
            }
            let Some(delay) = delay else {
                return Err(original.expect("failed edit"));
            };
            let delay = self
                .backoff
                .timeout(Some(f64::from(delay)))?
                .ok_or("Missing retry delay")?;
            self.backoff.wait(delay)?;
        }
        unreachable!("bounded pointer attempts always return")
    }
    fn release(&mut self) -> Result<Value> {
        let raw = self.call(
            vec![
                "api".into(),
                format!("repos/{}/releases/tags/{}", self.repo, self.tag),
            ],
            true,
        )?;
        raw.map(|raw| {
            std::str::from_utf8(&raw)
                .map_err(|_| Error::from("Invalid GitHub response"))
                .and_then(|s| Ok(parse(s)?))
        })
        .unwrap_or(Ok(Value::Null))
    }
    fn upload(&mut self, name: &str, path: &Path, bytes: &[u8]) -> Result<()> {
        let rel = self.release()?;
        if let Some(asset) = rel["assets"]
            .as_array()
            .and_then(|a| a.iter().find(|a| a["name"] == name))
        {
            if asset["digest"] != format!("sha256:{}", sha256(bytes)) {
                return Err("Existing immutable asset differs".into());
            }
            return Ok(());
        }
        self.call(
            vec![
                "release".into(),
                "upload".into(),
                self.tag.clone(),
                path.to_string_lossy().into(),
                "--repo".into(),
                self.repo.clone(),
            ],
            false,
        )?;
        Ok(())
    }
}
impl<T: GhTransport, C: Credential, B: Backoff> SnapshotStore for GitHubSnapshots<T, C, B> {
    fn pointer(&mut self) -> Result<Pointer> {
        release_pointer(&self.release()?)
    }
    fn read(&mut self, name: &str) -> Result<Vec<u8>> {
        if Path::new(name).file_name().and_then(|s| s.to_str()) != Some(name)
            || name == "."
            || name == ".."
        {
            return Err("Invalid snapshot name".into());
        }
        let folder = self.scratch.join("download");
        if folder.exists() {
            fs::remove_dir_all(&folder)?;
        }
        fs::create_dir(&folder)?;
        let result = (|| {
            self.call(
                vec![
                    "release".into(),
                    "download".into(),
                    self.tag.clone(),
                    "--repo".into(),
                    self.repo.clone(),
                    "--pattern".into(),
                    name.into(),
                    "--dir".into(),
                    folder.to_string_lossy().into(),
                ],
                false,
            )?;
            if outreach_core::cma_journal::asset_hash(name).is_some() {
                outreach_ledger::cma_journal::read_bounded(fs::File::open(folder.join(name))?)
            } else {
                Ok(fs::read(folder.join(name))?)
            }
        })();
        let _ = fs::remove_dir_all(folder);
        result
    }
    fn upload_retained(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        if name != format!("state-{}.sqlite3", sha256(bytes)) {
            return Err("Snapshot name/digest mismatch".into());
        }
        let path = self.scratch.join(name);
        if path.exists() {
            fs::remove_file(&path)?;
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        file.write_all(bytes)?;
        drop(file);
        let result = (|| {
            match self.upload(name, &path, bytes) {
                Ok(()) => return Ok(()),
                Err(e) if e.to_string() == "GitHub file_count limited" => {}
                Err(e) => return Err(e),
            }
            // At capacity, sacrifice read grace/obsolete snapshots first,
            // then excess tick/run logs, the oldest diagnostic, covered inputs.
            // Committed history and pending/explicit protection always survive.
            // Stop after the first cleanup that frees space.
            if self.prune_snapshots(&BTreeSet::from([name.to_owned()]), false)? == 0
                && self.prune_logs(true, None)? == 0
                && self.prune_logs(false, Some(&self.incoming_log.clone()))? == 0
                && self.evict_oldest_log(name)? == 0
            {
                self.prune_ingested()?;
            }
            self.upload(name, &path, bytes)
        })();
        let _ = fs::remove_file(path);
        result
    }
    fn commit(&mut self, expected: &Pointer, candidate: &Pointer) -> Result<()> {
        let release = self.release()?;
        if release_pointer(&release)? != *expected {
            return Err("Stale ledger generation/digest".into());
        }
        if candidate.generation()
            != expected
                .generation()
                .checked_add(1)
                .ok_or("Ledger generation out of range")?
        {
            return Err("Invalid next generation".into());
        }
        let name = candidate.value()["snapshot"]["name"]
            .as_str()
            .ok_or("Missing snapshot")?;
        let expected_digest = format!(
            "sha256:{}",
            candidate.digest().ok_or("Missing snapshot digest")?
        );
        if !release["assets"].as_array().is_some_and(|assets| {
            assets
                .iter()
                .any(|asset| asset["name"] == name && asset["digest"] == expected_digest)
        }) {
            return Err("Control snapshot mismatch".into());
        }
        let path = self.scratch.join("pointer.json");
        let body = canonical(candidate.value())?;
        fs::write(&path, &body)?;
        self.pending_candidates.insert(name.to_owned());
        let result = self.edit_pointer(
            &[
                "release".into(),
                "edit".into(),
                self.tag.clone(),
                "--repo".into(),
                self.repo.clone(),
                "--notes-file".into(),
                path.to_string_lossy().into(),
            ],
            &release,
            &body,
        );
        let _ = fs::remove_file(path);
        result?;
        // Checkpoints independently reads both pointer and asset after this call.
        Ok(())
    }
    fn prune(&mut self, pointer: &Pointer) -> Result<()> {
        let name = pointer.value()["snapshot"]["name"]
            .as_str()
            .ok_or("Missing saved snapshot")?;
        // Called only after Checkpoints independently verified both readbacks.
        self.pending_candidates.remove(name);
        self.prune_snapshots(&BTreeSet::from([name.to_owned()]), true)?;
        Ok(())
    }
}
fn release_pointer(release: &Value) -> Result<Pointer> {
    if release.is_null() {
        return Ok(Pointer::empty());
    }
    Pointer::parse(parse(
        release["body"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("{}"),
    )?)
}
fn read_only(args: &[String]) -> bool {
    if args.first().is_some_and(|s| s == "release") {
        return args.get(1).is_some_and(|s| s == "download" || s == "view");
    }
    if args.first().is_none_or(|s| s != "api") {
        return false;
    }
    let mut options = args.iter().skip(1);
    while let Some(arg) = options.next() {
        if arg.starts_with("-f")
            || arg.starts_with("-F")
            || matches!(
                arg.split('=').next(),
                Some("--field" | "--raw-field" | "--input")
            )
        {
            return false;
        }
        if matches!(arg.as_str(), "-X" | "--method") {
            if options.next().map(String::as_str) != Some("GET") {
                return false;
            }
        } else if let Some(method) = arg.strip_prefix("--method=") {
            if method != "GET" {
                return false;
            }
        } else if let Some(method) = arg.strip_prefix("-X")
            && method.strip_prefix('=').unwrap_or(method) != "GET"
        {
            return false;
        } else if arg.starts_with('-') && !arg.starts_with("--") && !arg.starts_with("-X") {
            // Do not let short clusters hide -XPOST or fields such as -if.
            if ["-H", "-p", "-q", "-t"]
                .iter()
                .any(|flag| arg.starts_with(flag))
            {
                if arg.len() == 2 {
                    options.next();
                }
            } else if !matches!(arg.as_str(), "-i" | "-s") {
                return false;
            }
        }
    }
    true
}
fn transient_failure(raw: &[u8]) -> bool {
    let lower = raw.to_ascii_lowercase();
    lower
        .windows(8)
        .any(|s| &s[..6] == b"http 5" && s[6].is_ascii_digit() && s[7].is_ascii_digit())
        || [
            "no server is currently available",
            "connection reset",
            "connection aborted",
            "unexpected eof",
            "tls handshake timeout",
            "i/o timeout",
        ]
        .iter()
        .any(|message| {
            lower
                .windows(message.len())
                .any(|s| s == message.as_bytes())
        })
}

impl<T: GhTransport, C: Credential, B: Backoff> GitHubSnapshots<T, C, B> {
    fn assets(&mut self, release: &Value, query: &str) -> Result<Vec<Vec<String>>> {
        let id = release["id"]
            .as_u64()
            .map(|v| v.to_string())
            .or_else(|| release["id"].as_str().map(str::to_owned))
            .ok_or("Invalid release ID")?;
        let raw = self
            .call(
                vec![
                    "api".into(),
                    "--paginate".into(),
                    format!("repos/{}/releases/{id}/assets", self.repo),
                    "--jq".into(),
                    query.into(),
                ],
                false,
            )?
            .ok_or("Missing asset listing")?;
        let text = std::str::from_utf8(&raw).map_err(|_| Error::from("Invalid asset listing"))?;
        Ok(text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|s| s.split('\t').map(str::to_owned).collect())
            .collect())
    }
    fn delete_asset(&mut self, id: &str) -> Result<()> {
        if !id.bytes().all(|c| c.is_ascii_digit()) || id.is_empty() {
            return Err("Invalid asset ID".into());
        }
        self.call(
            vec![
                "api".into(),
                "-X".into(),
                "DELETE".into(),
                format!("repos/{}/releases/assets/{id}", self.repo),
            ],
            false,
        )?;
        Ok(())
    }
    fn prune_snapshots(&mut self, protect: &BTreeSet<String>, read_grace: bool) -> Result<usize> {
        let release = self.release()?;
        if release.is_null() {
            return Ok(0);
        }
        let Ok(pointer) = parse(release["body"].as_str().unwrap_or("{}")) else {
            return Ok(0);
        };
        if outreach_core::cma_journal::assets(&pointer).is_err() || !pointer["snapshot"].is_object()
        {
            return Ok(0);
        }
        let Some(current) = pointer["snapshot"]["name"]
            .as_str()
            .filter(|s| !s.is_empty())
        else {
            return Ok(0);
        };
        let mut protected = protect.clone();
        protected.extend(self.pending_candidates.iter().cloned());
        protected.insert(current.to_owned());
        for item in pointer["run_history"]
            .as_array()
            .into_iter()
            .flatten()
            .take(2)
        {
            protected.insert(
                item["name"]
                    .as_str()
                    .ok_or("Invalid snapshot history")?
                    .into(),
            );
        }
        let rows = self.assets(
            &release,
            ".[]|select(.name|startswith(\"state-\"))|[.id,.name,.created_at]|@tsv",
        )?;
        if rows.iter().any(|row| !(2..=3).contains(&row.len())) {
            return Err("Invalid asset listing".into());
        }
        if read_grace {
            let grace = outreach_core::snapshot_retention::read_grace(
                rows.iter()
                    .map(|row| (row[1].as_str(), row.get(2).map(String::as_str))),
                &protected,
                (self.wall_clock)()?,
            );
            protected.extend(grace);
        }
        let mut count = 0;
        for row in rows {
            if !protected.contains(&row[1]) {
                self.delete_asset(&row[0])?;
                count += 1;
            }
        }
        Ok(count)
    }
    fn prune_logs(&mut self, tick: bool, incoming: Option<&str>) -> Result<usize> {
        use std::collections::{BTreeMap, BTreeSet};
        let release = self.release()?;
        if release.is_null() {
            return Ok(0);
        }
        let prefix = if tick { "tick-log-" } else { "run-log-" };
        let mut rows = self.assets(
            &release,
            &format!(".[]|select(.name|startswith(\"{prefix}\"))|[.id,.name]|@tsv"),
        )?;
        if rows.iter().any(|r| r.len() != 2) {
            return Err("Invalid asset listing".into());
        }
        rows.sort_by(|a, b| a[1].cmp(&b[1]));
        let mut names: Vec<_> = rows.iter().map(|r| r[1].as_str()).collect();
        if let Some(name) = incoming {
            names.push(name);
        }
        names.sort_by(|a, b| b.cmp(a));
        let pattern = outreach_core::regex(
            r"(?:run|tick)-log-\d{8}T\d{12}Z-(?:workflow-([a-f0-9]{24})-)?run-([a-f0-9]{24})-[a-f0-9]{12}\.log",
        )?;
        let identity = |name: &str| -> (Option<String>, String) {
            if tick {
                return (None, name.into());
            }
            if let Some(c) = pattern
                .captures(name)
                .filter(|c| c.get(0).is_some_and(|m| m.as_str() == name))
            {
                (c.get(1).map(|s| s.as_str().into()), c[2].into())
            } else {
                (None, name.into())
            }
        };
        let mut retained: BTreeMap<Option<String>, BTreeSet<String>> = BTreeMap::new();
        for name in names {
            let (workflow, group) = identity(name);
            let scopes = if workflow.is_some() {
                vec![workflow, None]
            } else {
                vec![None]
            };
            for scope in scopes {
                let groups = retained.entry(scope).or_default();
                if groups.len() < 3 {
                    groups.insert(group.clone());
                }
            }
        }
        let mut count = 0;
        for row in rows {
            let (workflow, group) = identity(&row[1]);
            if !retained.get(&workflow).is_some_and(|s| s.contains(&group)) {
                self.delete_asset(&row[0])?;
                count += 1;
            }
        }
        Ok(count)
    }
    fn evict_oldest_log(&mut self, protect: &str) -> Result<usize> {
        let release = self.release()?;
        if release.is_null() {
            return Ok(0);
        }
        let rows = self.assets(&release, ".[]|[.id,.name,.created_at]|@tsv")?;
        if rows.iter().any(|r| r.len() != 3) {
            return Err("Invalid asset listing".into());
        }
        let oldest = rows
            .iter()
            .filter(|r| {
                (r[1].starts_with("tick-log-") || r[1].starts_with("run-log-")) && r[1] != protect
            })
            .min_by(|a, b| (&a[2], &a[1]).cmp(&(&b[2], &b[1])));
        if let Some(row) = oldest {
            self.delete_asset(&row[0])?;
            Ok(1)
        } else {
            Ok(0)
        }
    }
    fn receipts(&mut self, snapshot: &Value) -> Result<std::collections::BTreeMap<String, i64>> {
        let bytes = self.read(snapshot["name"].as_str().ok_or("Invalid snapshot")?)?;
        if sha256(&bytes) != snapshot["sha256"] {
            return Err("Control snapshot mismatch".into());
        }
        let path = self.scratch.join("receipts.sqlite3");
        if path.exists() {
            fs::remove_file(&path)?;
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        file.write_all(&bytes)?;
        drop(file);
        let result = (|| {
            let ledger = outreach_ledger::Ledger::open(&path)?;
            Ok(ledger
                .optional_input_receipts()?
                .into_iter()
                .map(|r| (r.identity, r.generation))
                .collect())
        })();
        let _ = fs::remove_file(path);
        result
    }
    fn prune_ingested(&mut self) -> Result<usize> {
        let release = self.release()?;
        if release.is_null() {
            return Ok(0);
        }
        let pointer = parse(release["body"].as_str().unwrap_or("{}"))?;
        if pointer["snapshot"].is_null() {
            return Ok(0);
        }
        let Some(history) = pointer["run_history"].as_array().filter(|h| h.len() >= 2) else {
            return Ok(0);
        };
        let oldest = history.last().ok_or("Missing oldest snapshot")?;
        let mut receipts = self.receipts(&pointer["snapshot"])?;
        if receipts.is_empty() {
            return Ok(0);
        }
        if let Some(generation) = oldest["generation"].as_i64() {
            receipts.retain(|_, first| *first <= generation);
        }
        if receipts.is_empty() {
            return Ok(0);
        }
        let previous = self.receipts(oldest)?;
        receipts.retain(|id, first| previous.get(id) == Some(first));
        if receipts.is_empty() {
            return Ok(0);
        }
        let rows = self.assets(
            &release,
            ".[]|[.id,.name,.created_at,(.digest // \"\")]|@tsv",
        )?;
        let prefixes = [
            "request-",
            "local-result-",
            "submission-review-",
            "review-",
            "decision-",
            "draft-revision-",
            "mathesis-",
            "prompt-requeue-",
            "failed-requeue-",
            "staging-requeue-",
            "owner-draft-close-",
            "shortnote-reopen-",
            "firstcontact-rederive-",
            "pool-adopt-",
            "pool-clear-check-",
            "task-clear-check-",
            "independent-review-reset-",
            "formalization-backfill-",
            "prior-work-backfill-",
        ];
        let mut count = 0;
        for row in rows {
            if row.len() < 2 {
                return Err("Invalid asset listing".into());
            }
            let asset = outreach_core::object([
                ("id", row[0].clone().into()),
                ("name", row[1].clone().into()),
                ("digest", row.get(3).cloned().unwrap_or_default().into()),
            ]);
            let identity = outreach_canon::input_identity(&asset)?;
            if row[1].ends_with(".json")
                && prefixes.iter().any(|p| row[1].starts_with(p))
                && receipts.contains_key(&identity)
            {
                self.delete_asset(&row[0])?;
                count += 1;
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    struct Credentials;
    impl Credential for Credentials {
        fn token(&mut self) -> Result<String> {
            Ok("synthetic-not-a-credential".into())
        }
    }
    #[derive(Default)]
    struct Delay(Vec<f64>);
    impl Backoff for Delay {
        fn wait(&mut self, n: f64) -> Result<()> {
            self.0.push(n);
            Ok(())
        }
    }
    #[derive(Default)]
    struct Fake {
        outputs: VecDeque<GhOutput>,
        calls: Vec<Vec<String>>,
        download: Option<Vec<u8>>,
    }
    impl GhTransport for Fake {
        fn run(&mut self, args: &[String], _: &str, _: Option<f64>) -> Result<GhOutput> {
            self.calls.push(args.to_vec());
            if args.get(1).is_some_and(|s| s == "download") {
                let dir = &args[args.iter().position(|s| s == "--dir").unwrap() + 1];
                let name = &args[args.iter().position(|s| s == "--pattern").unwrap() + 1];
                if let Some(bytes) = &self.download {
                    fs::write(Path::new(dir).join(name), bytes)?;
                }
            }
            Ok(self
                .outputs
                .pop_front()
                .expect("Unexpected fake transport call"))
        }
    }
    fn ok(raw: &str) -> GhOutput {
        GhOutput {
            success: true,
            stdout: raw.as_bytes().into(),
            stderr: vec![],
        }
    }
    fn fail(raw: &str) -> GhOutput {
        GhOutput {
            success: false,
            stdout: vec![],
            stderr: raw.as_bytes().into(),
        }
    }
    fn fixture(name: &str, outputs: Vec<GhOutput>) -> GitHubSnapshots<Fake, Credentials, Delay> {
        let root =
            std::env::temp_dir().join(format!("github-ledger-{}-{name}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let mut adapter = GitHubSnapshots::new(
            Fake {
                outputs: std::iter::once(ok("true")).chain(outputs).collect(),
                ..Fake::default()
            },
            Credentials,
            Delay::default(),
            || Ok(0.0),
            "run-log-synthetic.log".into(),
            "example/private-data".into(),
            &root,
            CoordinatorFence::synthetic(),
        )
        .unwrap();
        adapter.transport.calls.clear();
        adapter
    }
    #[test]
    fn release_reads_and_writes_preserve_python_retry_classification() {
        let mut gh = fixture(
            "retry",
            vec![
                fail("HTTP 500 synthetic"),
                fail("HTTP 502 synthetic"),
                fail("HTTP 503 synthetic"),
            ],
        );
        assert!(gh.pointer().is_err());
        assert_eq!(gh.transport.calls.len(), 3);
        assert_eq!(gh.backoff.0, vec![2.0, 5.0]);
        gh.transport.calls.clear();
        gh.backoff.0.clear();
        gh.transport.outputs = vec![
            fail("HTTP 502 synthetic"),
            fail("HTTP 503 synthetic"),
            ok(""),
        ]
        .into();
        gh.transport.download = Some(b"fixture".to_vec());
        assert_eq!(gh.read("legacy.sqlite3").unwrap(), b"fixture");
        assert_eq!(gh.backoff.0, vec![2.0, 5.0]);
        let calls = &gh.transport.calls;
        assert_eq!(
            calls[0][..7],
            [
                "release",
                "download",
                "outreach-control",
                "--repo",
                "example/private-data",
                "--pattern",
                "legacy.sqlite3"
            ]
        );
        assert_eq!(calls[0], calls[1]);
        assert_eq!(calls[1], calls[2]);
        gh.transport.outputs = vec![fail("(HTTP 404)")].into();
        assert!(gh.pointer().unwrap().value()["snapshot"].is_null());
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn api_get_and_connection_failures_retry_original_arguments() {
        let mut gh = fixture("read-errors", vec![]);
        for message in [
            "HTTP 503",
            "No server is currently available",
            "read tcp: connection reset by peer",
            "CONNECTION RESET",
            "connection aborted",
            "unexpected EOF",
            "TLS handshake timeout",
            "i/o timeout",
        ] {
            for args in [
                vec!["api", "repos/example/private-data", "--jq", ".private"],
                vec!["release", "view", "outreach-control"],
            ] {
                gh.transport.calls.clear();
                gh.backoff.0.clear();
                gh.transport.outputs = vec![fail(message), ok("true")].into();
                assert_eq!(
                    gh.call(args.into_iter().map(str::to_owned).collect(), false)
                        .unwrap(),
                    Some(b"true".to_vec())
                );
                assert_eq!(gh.transport.calls.len(), 2);
                assert_eq!(gh.transport.calls[0], gh.transport.calls[1]);
                assert_eq!(gh.backoff.0, [2.0]);
            }
        }
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn api_methods_fields_and_release_writes_never_retry() {
        let mut gh = fixture("write-classification", vec![]);
        let mut writes = vec![];
        for method in ["POST", "PATCH", "PUT", "DELETE", "HEAD"] {
            writes.extend([
                vec![
                    "api".into(),
                    "repos/example/private-data".into(),
                    "-X".into(),
                    method.into(),
                ],
                vec![
                    "api".into(),
                    "repos/example/private-data".into(),
                    "--method".into(),
                    method.into(),
                ],
                vec![
                    "api".into(),
                    "repos/example/private-data".into(),
                    format!("--method={method}"),
                ],
                vec![
                    "api".into(),
                    "repos/example/private-data".into(),
                    format!("-X{method}"),
                ],
                vec![
                    "api".into(),
                    "repos/example/private-data".into(),
                    format!("-X={method}"),
                ],
                vec![
                    "api".into(),
                    "repos/example/private-data".into(),
                    "-X".into(),
                    method.into(),
                    "--method=GET".into(),
                ],
            ]);
        }
        for flag in ["-f", "-F", "--field", "--raw-field", "--input"] {
            writes.push(vec![
                "api".into(),
                "repos/example/private-data".into(),
                "--method=GET".into(),
                flag.into(),
                "key=value".into(),
            ]);
            writes.push(vec![
                "api".into(),
                "repos/example/private-data".into(),
                format!("{flag}=key=value"),
            ]);
        }
        for flag in ["-fkey=value", "-Fkey=value"] {
            writes.push(vec![
                "api".into(),
                "repos/example/private-data".into(),
                flag.into(),
            ]);
        }
        for options in [
            vec!["-iXPOST"],
            vec!["-iX", "PATCH"],
            vec!["-sXDELETE"],
            vec!["-if", "key=value"],
            vec!["-iFkey=value"],
            vec!["-sfkey=value"],
        ] {
            writes.push(
                [vec!["api", "repos/example/private-data"], options]
                    .concat()
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
            );
        }
        for operation in ["upload", "create", "edit", "delete"] {
            writes.push(vec![
                "release".into(),
                operation.into(),
                "outreach-control".into(),
            ]);
        }
        for args in writes {
            for message in ["HTTP 503", "connection reset"] {
                gh.transport.calls.clear();
                gh.transport.outputs = vec![fail(message)].into();
                assert!(gh.call(args.clone(), false).is_err());
                assert_eq!(gh.transport.calls.len(), 1);
                assert!(gh.backoff.0.is_empty());
            }
        }
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn api_get_classifier_accepts_explicit_get_options() {
        for options in [
            vec![],
            vec!["-X", "GET"],
            vec!["--method", "GET"],
            vec!["--method=GET"],
            vec!["-XGET"],
            vec!["-X=GET"],
            vec!["--method=GET", "-X", "GET"],
            vec!["--paginate", "--jq", ".private"],
        ] {
            let args = [vec!["api", "repos/example/private-data"], options].concat();
            assert!(read_only(
                &args.into_iter().map(str::to_owned).collect::<Vec<_>>()
            ));
        }
        for options in [
            vec!["-X"],
            vec!["--method"],
            vec!["--method="],
            vec!["-X", "get"],
        ] {
            let args = [vec!["api", "repos/example/private-data"], options].concat();
            assert!(!read_only(
                &args.into_iter().map(str::to_owned).collect::<Vec<_>>()
            ));
        }
    }
    #[test]
    fn private_guard_retries_before_constructing_snapshot_adapter() {
        let root =
            std::env::temp_dir().join(format!("github-private-retry-{}", std::process::id()));
        let gh = GitHubSnapshots::new(
            Fake {
                outputs: vec![fail("HTTP 503"), ok("true")].into(),
                ..Fake::default()
            },
            Credentials,
            Delay::default(),
            || Ok(0.0),
            "run-log-synthetic.log".into(),
            "example/private-data".into(),
            &root,
            CoordinatorFence::synthetic(),
        )
        .unwrap();
        assert_eq!(gh.transport.calls.len(), 2);
        assert_eq!(gh.transport.calls[0], gh.transport.calls[1]);
        assert_eq!(gh.backoff.0, [2.0]);
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn immutable_upload_checks_digest_and_write_errors_never_retry() {
        let bytes = b"synthetic bytes";
        let name = format!("state-{}.sqlite3", sha256(bytes));
        let raw = canonical(&outreach_core::object([(
            "assets",
            Value::Array(vec![outreach_core::object([
                ("name", name.clone().into()),
                ("digest", format!("sha256:{}", sha256(bytes)).into()),
            ])]),
        )]))
        .unwrap();
        let mut gh = fixture("immutable", vec![ok(&raw)]);
        gh.upload_retained(&name, bytes).unwrap();
        assert_eq!(gh.transport.calls.len(), 1);
        gh.transport.outputs = vec![ok(r#"{"assets":[]}"#), fail("HTTP 500 synthetic")].into();
        assert!(gh.upload_retained(&name, bytes).is_err());
        assert_eq!(gh.transport.calls.len(), 3);
        assert!(gh.backoff.0.is_empty());
        gh.transport.outputs = vec![
            ok(r#"{"assets":[]}"#),
            fail("file_count limited"),
            ok("null"),
            ok("null"),
            ok("null"),
            ok("null"),
            ok("null"),
            ok(r#"{"assets":[]}"#),
            ok(""),
        ]
        .into();
        gh.upload_retained(&name, bytes).unwrap();
        assert!(gh.transport.outputs.is_empty());
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn stale_generation_is_checked_before_pointer_edit_and_permanent_errors_do_not_retry() {
        let expected = Pointer::empty();
        let candidate = Pointer::parse(outreach_core::object([
            ("schema_version", 1.into()),
            ("generation", 1.into()),
            (
                "snapshot",
                outreach_core::object([
                    ("name", "state-fixture.sqlite3".into()),
                    ("sha256", "0".repeat(64).into()),
                ]),
            ),
        ]))
        .unwrap();
        let body = canonical(candidate.value()).unwrap();
        let release = canonical(&outreach_core::object([("body", body.into())])).unwrap();
        let mut gh = fixture("stale", vec![ok(&release)]);
        assert!(gh.commit(&expected, &candidate).is_err());
        assert_eq!(gh.transport.calls.len(), 1);
        let release = canonical(&outreach_core::object([
            ("body", canonical(expected.value()).unwrap().into()),
            (
                "assets",
                Value::Array(vec![outreach_core::object([
                    ("name", candidate.value()["snapshot"]["name"].clone()),
                    (
                        "digest",
                        format!("sha256:{}", candidate.digest().unwrap()).into(),
                    ),
                ])]),
            ),
        ]))
        .unwrap();
        gh.transport.outputs = vec![ok(&release), fail("HTTP 403")].into();
        assert!(gh.commit(&expected, &candidate).is_err());
        assert_eq!(gh.transport.calls.len(), 3);
        assert!(gh.backoff.0.is_empty());
        assert_eq!(
            gh.transport.calls[2][..5],
            [
                "release",
                "edit",
                "outreach-control",
                "--repo",
                "example/private-data"
            ]
        );
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    fn pointer_candidate() -> Pointer {
        Pointer::parse(outreach_core::object([
            ("schema_version", 1.into()),
            ("generation", 1.into()),
            (
                "snapshot",
                outreach_core::object([
                    ("name", "state-fixture.sqlite3".into()),
                    ("sha256", "0".repeat(64).into()),
                ]),
            ),
        ]))
        .unwrap()
    }
    fn pointer_release(body: &str) -> String {
        canonical(&outreach_core::object([
            ("id", 12.into()),
            ("body", body.into()),
            (
                "assets",
                Value::Array(vec![outreach_core::object([
                    ("name", "state-fixture.sqlite3".into()),
                    ("digest", format!("sha256:{}", "0".repeat(64)).into()),
                ])]),
            ),
        ]))
        .unwrap()
    }
    #[test]
    fn pointer_transient_failures_reconcile_before_retrying_the_exact_edit() {
        let candidate = pointer_candidate();
        let previous = pointer_release(&format!(
            "{}\n",
            canonical(Pointer::empty().value()).unwrap()
        ));
        let intended = pointer_release(&canonical(candidate.value()).unwrap());
        let mut gh = fixture("pointer-retry", vec![]);
        for message in [
            "HTTP 500",
            "HTTP 599",
            "No server is currently available",
            "CONNECTION RESET",
            "connection aborted",
            "unexpected EOF",
            "TLS handshake timeout",
            "i/o timeout",
        ] {
            for applied in [false, true] {
                gh.transport.calls.clear();
                gh.backoff.0.clear();
                gh.transport.outputs = vec![
                    ok(&previous),
                    fail(message),
                    ok(if applied { &intended } else { &previous }),
                ]
                .into();
                if !applied {
                    gh.transport.outputs.push_back(ok(""));
                }
                gh.commit(&Pointer::empty(), &candidate).unwrap();
                assert_eq!(gh.transport.calls.len(), if applied { 3 } else { 4 });
                assert_eq!(gh.backoff.0, if applied { vec![] } else { vec![2.0] });
                if !applied {
                    assert_eq!(gh.transport.calls[1], gh.transport.calls[3]);
                }
                assert!(gh.transport.outputs.is_empty());
                assert!(!gh.scratch.join("pointer.json").exists());
            }
        }
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn pointer_conflicts_stop_writes_even_after_an_unchanged_readback() {
        let candidate = pointer_candidate();
        let previous_body = canonical(Pointer::empty().value()).unwrap();
        let previous = pointer_release(&format!("{previous_body}\n"));
        let mut gh = fixture("pointer-conflict", vec![]);
        for changed in [
            pointer_release(&previous_body),
            pointer_release(r#"{"generation":2}"#),
            "null".into(),
        ] {
            for retry in [false, true] {
                gh.transport.calls.clear();
                gh.backoff.0.clear();
                gh.transport.outputs = vec![ok(&previous), fail("HTTP 500")].into();
                if retry {
                    gh.transport
                        .outputs
                        .extend([ok(&previous), fail("HTTP 502")]);
                }
                gh.transport.outputs.push_back(ok(&changed));
                assert_eq!(
                    gh.commit(&Pointer::empty(), &candidate)
                        .unwrap_err()
                        .to_string(),
                    "GitHub release operation failed"
                );
                assert_eq!(gh.transport.calls.len(), if retry { 5 } else { 3 });
                assert_eq!(gh.backoff.0, if retry { vec![2.0] } else { vec![] });
                assert!(gh.transport.outputs.is_empty());
            }
        }
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn pointer_retries_are_bounded_but_final_failure_can_confirm_success() {
        let candidate = pointer_candidate();
        let previous = pointer_release(&canonical(Pointer::empty().value()).unwrap());
        let intended = pointer_release(&canonical(candidate.value()).unwrap());
        let mut gh = fixture("pointer-exhaustion", vec![]);
        for applied in [false, true] {
            gh.transport.calls.clear();
            gh.backoff.0.clear();
            gh.transport.outputs = vec![
                ok(&previous),
                fail("HTTP 500"),
                ok(&previous),
                fail("HTTP 502"),
                ok(&previous),
                fail("HTTP 503"),
                ok(if applied { &intended } else { &previous }),
            ]
            .into();
            assert_eq!(gh.commit(&Pointer::empty(), &candidate).is_ok(), applied);
            assert_eq!(gh.transport.calls.len(), 7);
            assert_eq!(gh.transport.calls[1], gh.transport.calls[3]);
            assert_eq!(gh.transport.calls[1], gh.transport.calls[5]);
            assert_eq!(gh.backoff.0, [2.0, 5.0]);
            assert!(gh.transport.outputs.is_empty());
            assert!(gh.pending_candidates.contains("state-fixture.sqlite3"));
        }
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn pointer_permanent_failures_do_not_read_back() {
        let previous = pointer_release(&canonical(Pointer::empty().value()).unwrap());
        let mut gh = fixture("pointer-permanent", vec![]);
        for message in ["HTTP 403", "HTTP 404", "HTTP 429", "invalid notes"] {
            gh.transport.calls.clear();
            gh.transport.outputs = vec![ok(&previous), fail(message)].into();
            assert!(gh.commit(&Pointer::empty(), &pointer_candidate()).is_err());
            assert_eq!(gh.transport.calls.len(), 2);
            assert!(gh.backoff.0.is_empty());
        }
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn pointer_readbacks_keep_read_retries_and_fail_closed_if_unavailable() {
        let previous = pointer_release(&canonical(Pointer::empty().value()).unwrap());
        let mut gh = fixture("pointer-readback", vec![]);
        gh.transport.outputs = vec![
            fail("HTTP 503"),
            ok(&previous),
            fail("HTTP 500"),
            fail("HTTP 502"),
            ok(&previous),
            ok(""),
        ]
        .into();
        gh.commit(&Pointer::empty(), &pointer_candidate()).unwrap();
        assert_eq!(gh.transport.calls.len(), 6);
        assert_eq!(gh.backoff.0, [2.0, 2.0, 2.0]);
        for malformed in [false, true] {
            gh.transport.calls.clear();
            gh.backoff.0.clear();
            gh.transport.outputs = vec![ok(&previous), fail("HTTP 500")].into();
            if malformed {
                gh.transport.outputs.push_back(ok("invalid JSON"));
            } else {
                gh.transport
                    .outputs
                    .extend([fail("HTTP 502"), fail("HTTP 502"), fail("HTTP 502")]);
            }
            assert_eq!(
                gh.commit(&Pointer::empty(), &pointer_candidate())
                    .unwrap_err()
                    .to_string(),
                "GitHub release operation failed"
            );
            assert_eq!(gh.transport.calls.len(), if malformed { 3 } else { 5 });
            assert_eq!(
                gh.backoff.0,
                if malformed { vec![] } else { vec![2.0, 5.0] }
            );
            assert!(!gh.scratch.join("pointer.json").exists());
        }
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn pointer_edit_requires_the_candidate_digest_in_the_same_release_response() {
        let candidate = Pointer::parse(outreach_core::object([
            ("schema_version", 1.into()),
            ("generation", 1.into()),
            (
                "snapshot",
                outreach_core::object([
                    ("name", "state-candidate.sqlite3".into()),
                    ("sha256", "a".repeat(64).into()),
                ]),
            ),
        ]))
        .unwrap();
        let mut gh = fixture("candidate-readback", vec![]);
        for assets in [
            Value::Array(vec![]),
            Value::Array(vec![outreach_core::object([(
                "name",
                "state-candidate.sqlite3".into(),
            )])]),
            Value::Array(vec![outreach_core::object([
                ("name", "state-candidate.sqlite3".into()),
                ("digest", format!("sha256:{}", "b".repeat(64)).into()),
            ])]),
            Value::Array(vec![outreach_core::object([
                ("name", "state-other.sqlite3".into()),
                ("digest", format!("sha256:{}", "a".repeat(64)).into()),
            ])]),
        ] {
            let release = canonical(&outreach_core::object([
                ("body", canonical(Pointer::empty().value()).unwrap().into()),
                ("assets", assets),
            ]))
            .unwrap();
            gh.transport.outputs.push_back(ok(&release));
            assert_eq!(
                gh.commit(&Pointer::empty(), &candidate)
                    .unwrap_err()
                    .to_string(),
                "Control snapshot mismatch"
            );
        }
        assert_eq!(gh.transport.calls.len(), 4);
        assert!(gh.transport.calls.iter().all(|args| args[0] == "api"));
        assert!(gh.pending_candidates.is_empty());
        fs::remove_dir_all(gh.scratch).unwrap();
    }

    #[test]
    fn uncertain_candidate_survives_capacity_cleanup_and_the_next_save_reconciles() {
        use outreach_ledger::{checkpoint::Checkpoints, writer::Writer};
        use std::{cell::RefCell, collections::BTreeMap, rc::Rc};
        struct ReleaseFake {
            pointer: Value,
            assets: BTreeMap<String, (usize, Vec<u8>)>,
            next_id: usize,
            timeout_edit: bool,
            limit_upload: bool,
            edits: usize,
            deleted: Vec<String>,
        }
        impl GhTransport for ReleaseFake {
            fn run(&mut self, args: &[String], _: &str, _: Option<f64>) -> Result<GhOutput> {
                match (args[0].as_str(), args[1].as_str()) {
                    ("api", "repos/example/private-data") => Ok(ok("true")),
                    ("api", "repos/example/private-data/releases/tags/outreach-control") => {
                        Ok(ok(&canonical(&outreach_core::object([
                            ("id", 1.into()),
                            ("body", canonical(&self.pointer)?.into()),
                            (
                                "assets",
                                Value::Array(
                                    self.assets
                                        .iter()
                                        .map(|(name, (_, bytes))| {
                                            outreach_core::object([
                                                ("name", name.clone().into()),
                                                (
                                                    "digest",
                                                    format!("sha256:{}", sha256(bytes)).into(),
                                                ),
                                            ])
                                        })
                                        .collect(),
                                ),
                            ),
                        ]))?))
                    }
                    ("api", "--paginate") => {
                        let query = args.last().unwrap();
                        assert!(query.contains("startswith"));
                        let listing = self
                            .assets
                            .iter()
                            .filter(|(name, _)| {
                                query.contains("state-") && name.starts_with("state-")
                            })
                            .map(|(name, (id, _))| format!("{id}\t{name}\n"))
                            .collect::<String>();
                        Ok(ok(&listing))
                    }
                    ("api", "-X") => {
                        let id: usize = args
                            .last()
                            .unwrap()
                            .rsplit('/')
                            .next()
                            .unwrap()
                            .parse()
                            .unwrap();
                        let name = self
                            .assets
                            .iter()
                            .find(|(_, (asset_id, _))| *asset_id == id)
                            .unwrap()
                            .0
                            .clone();
                        self.assets.remove(&name);
                        self.deleted.push(name);
                        Ok(ok(""))
                    }
                    ("release", "download") => {
                        let name = &args[args.iter().position(|s| s == "--pattern").unwrap() + 1];
                        let dir = &args[args.iter().position(|s| s == "--dir").unwrap() + 1];
                        fs::write(
                            Path::new(dir).join(name),
                            &self.assets.get(name).ok_or("Missing fake asset")?.1,
                        )?;
                        Ok(ok(""))
                    }
                    ("release", "upload") => {
                        if self.limit_upload {
                            self.limit_upload = false;
                            return Ok(fail("file_count limited"));
                        }
                        let path = Path::new(&args[3]);
                        self.assets.insert(
                            path.file_name().unwrap().to_str().unwrap().into(),
                            (self.next_id, fs::read(path)?),
                        );
                        self.next_id += 1;
                        Ok(ok(""))
                    }
                    ("release", "edit") => {
                        self.edits += 1;
                        if self.timeout_edit {
                            self.timeout_edit = false;
                            self.limit_upload = true;
                            return Err("GitHub release operation timed out".into());
                        }
                        self.pointer = parse(&fs::read_to_string(args.last().unwrap())?)?;
                        Ok(ok(""))
                    }
                    _ => panic!("Unexpected fake call: {args:?}"),
                }
            }
        }
        struct Shared(Rc<RefCell<GitHubSnapshots<ReleaseFake, Credentials, Delay>>>);
        impl SnapshotStore for Shared {
            fn pointer(&mut self) -> Result<Pointer> {
                self.0.borrow_mut().pointer()
            }
            fn read(&mut self, name: &str) -> Result<Vec<u8>> {
                self.0.borrow_mut().read(name)
            }
            fn upload_retained(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
                self.0.borrow_mut().upload_retained(name, bytes)
            }
            fn commit(&mut self, expected: &Pointer, candidate: &Pointer) -> Result<()> {
                self.0.borrow_mut().commit(expected, candidate)
            }
            fn prune(&mut self, pointer: &Pointer) -> Result<()> {
                self.0.borrow_mut().prune(pointer)
            }
        }
        let root = std::env::temp_dir().join(format!(
            "github-ledger-{}-pending-capacity",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        let writer = Writer::open(
            &root.join("source.sqlite3"),
            outreach_core::ingest::event_summary,
        )
        .unwrap();
        let snapshot = writer.snapshot(&root).unwrap();
        let bytes = fs::read(snapshot.path).unwrap();
        drop(writer);
        let pointer = outreach_core::object([
            ("schema_version", 1.into()),
            ("generation", 1.into()),
            ("run_id", "previous-run".into()),
            (
                "snapshot",
                outreach_core::object([
                    ("name", snapshot.name.clone().into()),
                    ("sha256", snapshot.sha256.into()),
                ]),
            ),
        ]);
        let gh = Rc::new(RefCell::new(
            GitHubSnapshots::new(
                ReleaseFake {
                    pointer,
                    assets: BTreeMap::from([
                        (snapshot.name, (1, bytes)),
                        ("state-garbage.sqlite3".into(), (2, b"garbage".to_vec())),
                    ]),
                    next_id: 3,
                    timeout_edit: true,
                    limit_upload: false,
                    edits: 0,
                    deleted: vec![],
                },
                Credentials,
                Delay::default(),
                || Ok(0.0),
                "run-log-incoming.log".into(),
                "example/private-data".into(),
                &root.join("adapter"),
                CoordinatorFence::synthetic(),
            )
            .unwrap(),
        ));
        let mut saver = Checkpoints::restore(
            Shared(gh.clone()),
            &root.join("work"),
            "current-run".into(),
            outreach_core::ingest::event_summary,
        )
        .unwrap();
        let mut tables = saver.writer().tables().unwrap();
        tables["pipeline_state"]["rows"] = Value::Array(vec![outreach_core::object([
            ("key", "synthetic".into()),
            ("payload", "changed".into()),
        ])]);
        assert_eq!(
            saver.force(&tables, 1.0).unwrap_err().to_string(),
            "GitHub release operation timed out"
        );
        assert_eq!(saver.pointer().generation(), 1);
        let candidate = gh
            .borrow()
            .pending_candidates
            .iter()
            .next()
            .unwrap()
            .clone();
        let later = b"later synthetic upload";
        let later_name = format!("state-{}.sqlite3", sha256(later));
        gh.borrow_mut().upload_retained(&later_name, later).unwrap();
        assert!(gh.borrow().transport.assets.contains_key(&candidate));
        assert_eq!(gh.borrow().transport.deleted, vec!["state-garbage.sqlite3"]);
        let receipt = saver.force(&tables, 2.0).unwrap();
        assert_eq!(receipt.generation, 2);
        assert_eq!(saver.pointer().value()["snapshot"]["name"], candidate);
        assert_eq!(gh.borrow().transport.edits, 2);
        assert!(gh.borrow().pending_candidates.is_empty());
        assert!(gh.borrow().transport.assets.contains_key(&candidate));
        drop(saver);
        drop(gh);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn read_grace_uses_paginated_dates_and_capacity_sacrifices_it_before_logs() {
        let body = r#"{"schema_version":1,"snapshot":{"name":"state-current.sqlite3"},"run_history":[{"name":"state-previous.sqlite3"},{"name":"state-oldest.sqlite3"}]}"#;
        let release = canonical(&outreach_core::object([
            ("id", 1.into()),
            ("body", body.into()),
            ("assets", Value::Array(vec![])),
        ]))
        .unwrap();
        let retained = "1\tstate-current.sqlite3\t\n2\tstate-previous.sqlite3\t\n3\tstate-oldest.sqlite3\t\n4\tstate-in-run.sqlite3\t2026-12-08T00:59:15Z\n";
        let mut gh = fixture(
            "read-grace",
            vec![
                ok(&release),
                ok(&format!(
                    "{retained}5\tstate-expired.sqlite3\t2026-12-08T00:39:59Z\n6\tstate-missing.sqlite3\n"
                )),
                ok(""),
                ok(""),
            ],
        );
        gh.wall_clock = || Ok(outreach_core::gates::stamp(&"2026-12-08T01:00:00Z".into()).unwrap());
        assert_eq!(gh.prune_snapshots(&BTreeSet::new(), true).unwrap(), 2);
        assert!(
            gh.transport.calls[1]
                .last()
                .unwrap()
                .contains(".created_at")
        );
        assert_eq!(gh.transport.calls[1][1], "--paginate");
        assert!(gh.transport.calls[2].last().unwrap().ends_with("/5"));
        assert!(gh.transport.calls[3].last().unwrap().ends_with("/6"));
        gh.transport.outputs = vec![
            ok(&release),
            fail("file_count limited"),
            ok(&release),
            ok(retained),
            ok(""),
            ok(&release),
            ok(""),
        ]
        .into();
        let start = gh.transport.calls.len();
        let bytes = b"new synthetic checkpoint";
        gh.upload_retained(&format!("state-{}.sqlite3", sha256(bytes)), bytes)
            .unwrap();
        let calls = &gh.transport.calls[start..];
        assert_eq!(calls.len(), 7);
        assert!(calls[3].last().unwrap().contains("state-"));
        assert!(calls[4].last().unwrap().ends_with("/4"));
        assert_eq!(calls[6][..2], ["release", "upload"]);
        assert!(gh.transport.outputs.is_empty());
        fs::remove_dir_all(gh.scratch).unwrap();
    }

    #[test]
    fn prune_preserves_current_and_two_prior_run_finals() {
        let body = r#"{"schema_version":1,"snapshot":{"name":"state-current.sqlite3"},"run_history":[{"name":"state-previous.sqlite3"},{"name":"state-oldest.sqlite3"}]}"#;
        let release = canonical(&outreach_core::object([
            ("id", 1.into()),
            ("body", body.into()),
        ]))
        .unwrap();
        let mut gh = fixture(
            "prune",
            vec![
                ok(&release),
                ok(
                    "1\tstate-current.sqlite3\n2\tstate-previous.sqlite3\n3\tstate-oldest.sqlite3\n4\tstate-next.sqlite3\n5\tstate-garbage.sqlite3\n",
                ),
                ok(""),
            ],
        );
        assert_eq!(
            gh.prune_snapshots(&BTreeSet::from(["state-next.sqlite3".into()]), true)
                .unwrap(),
            1
        );
        assert_eq!(
            gh.transport.calls[2],
            [
                "api",
                "-X",
                "DELETE",
                "repos/example/private-data/releases/assets/5"
            ]
        );
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn input_pruning_checks_both_verified_snapshots_and_original_asset_identity() {
        let mut gh = fixture("input-prune", vec![]);
        let path = gh.scratch.join("source.sqlite3");
        let mut writer =
            outreach_ledger::writer::Writer::open(&path, outreach_core::ingest::event_summary)
                .unwrap();
        let asset = outreach_core::object([
            ("id", "5".into()),
            ("name", "request-synthetic.json".into()),
            ("digest", "sha256:synthetic".into()),
        ]);
        let identity = outreach_canon::input_identity(&asset).unwrap();
        let before = writer.tables().unwrap();
        let mut tables = before.clone();
        tables["input_asset_receipts"]["rows"] = Value::Array(vec![outreach_core::object([
            ("identity", identity.into()),
            ("generation", 1.into()),
        ])]);
        writer
            .apply(&outreach_canon::digest(&before).unwrap(), &tables)
            .unwrap();
        drop(writer);
        let bytes = fs::read(path).unwrap();
        let hash = sha256(&bytes);
        let snapshot = |name: &str, generation: i64| {
            outreach_core::object([
                ("name", name.into()),
                ("sha256", hash.clone().into()),
                ("generation", generation.into()),
            ])
        };
        let pointer = outreach_core::object([
            ("snapshot", snapshot("state-current.sqlite3", 10)),
            (
                "run_history",
                Value::Array(vec![
                    snapshot("state-previous.sqlite3", 9),
                    snapshot("state-oldest.sqlite3", 8),
                ]),
            ),
        ]);
        let release = canonical(&outreach_core::object([
            ("id", 1.into()),
            ("body", canonical(&pointer).unwrap().into()),
        ]))
        .unwrap();
        gh.transport.download = Some(bytes);
        gh.transport.outputs=vec![ok(&release),ok(""),ok(""),ok("5\trequest-synthetic.json\tdate\tsha256:synthetic\n6\trequest-uncovered.json\tdate\tsha256:other\n"),ok("")].into();
        assert_eq!(gh.prune_ingested().unwrap(), 1);
        assert_eq!(
            gh.transport.calls.last().unwrap(),
            &[
                "api",
                "-X",
                "DELETE",
                "repos/example/private-data/releases/assets/5"
            ]
        );
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn log_retention_preserves_workflow_scopes_and_bounds_legacy_logs() {
        let release = r#"{"id":1}"#;
        let name = |number: u32, workflow: char| {
            format!(
                "run-log-20261202T000000{number:06}Z-workflow-{}-run-{:024x}-000000000000.log",
                workflow.to_string().repeat(24),
                number
            )
        };
        let rows = (1..=5)
            .map(|n| format!("{n}\t{}\n", name(n, if n == 5 { 'b' } else { 'a' })))
            .collect::<String>()
            + "6\trun-log-20261101T000000000001Z-run-000000000000000000000006-000000000000.log\n";
        let mut gh = fixture("log-prune", vec![ok(release), ok(&rows), ok(""), ok("")]);
        assert_eq!(gh.prune_logs(false, None).unwrap(), 2);
        let deletes: Vec<_> = gh
            .transport
            .calls
            .iter()
            .filter(|a| a.get(2).is_some_and(|s| s == "DELETE"))
            .map(|a| a[3].as_str())
            .collect();
        assert_eq!(
            deletes,
            vec![
                "repos/example/private-data/releases/assets/6",
                "repos/example/private-data/releases/assets/1"
            ]
        );
        fs::remove_dir_all(gh.scratch).unwrap();
    }
    #[test]
    fn deadline_budget_uses_remaining_time_and_refuses_exhaustion() {
        let mut budget = DeadlineBudget { remaining: || 1.5 };
        assert_eq!(budget.timeout(None).unwrap(), Some(1.5));
        assert_eq!(budget.timeout(Some(2.0)).unwrap(), Some(1.5));
        assert_eq!(budget.timeout(Some(0.5)).unwrap(), Some(0.5));
        assert!(DeadlineBudget { remaining: || 0.0 }.timeout(None).is_err());
        assert_eq!(coordinator_run_id("123", "2"), sha256(b"123:2")[..24]);
    }
}
