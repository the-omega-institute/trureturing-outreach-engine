//! Existing private Release/Git boundaries; all orchestration is Rust. Commands
//! use argument arrays, inherit runtime credential custody, and never log stderr.
use crate::*;
use outreach_core::{
    delivery::MailRegistry,
    mailbox::attachments::{InputFile, Inputs},
    persistence::Persisted,
    sent_events::{ContactIntent, ContactTables},
};
use std::{
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
mod render;
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
pub(crate) struct PrivateDir {
    pub path: PathBuf,
}
impl PrivateDir {
    pub(crate) fn new() -> StageResult<Self> {
        for _ in 0..100 {
            let path = std::env::temp_dir().join(format!(
                "outreach-mail-{}-{}",
                std::process::id(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            ));
            let mut options = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                options.mode(0o700);
            }
            match options.create(&path) {
                Ok(()) => return Ok(Self { path }),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => {
                    return Err(error(
                        "OSError",
                        "Private temporary directory creation failed",
                    ));
                }
            }
        }
        Err(error(
            "OSError",
            "Private temporary directory creation failed",
        ))
    }
    fn file(&self, name: &str, raw: &[u8]) -> StageResult<PathBuf> {
        check(
            !name.is_empty() && !name.contains(['/', '\\']) && name != "." && name != "..",
            "Invalid immutable asset name",
        )?;
        let path = self.path.join(name);
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&path)
            .map_err(|_| error("OSError", "Private temporary file creation failed"))?;
        file.write_all(raw)
            .map_err(|_| error("OSError", "Private temporary file write failed"))?;
        Ok(path)
    }
}
impl Drop for PrivateDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}
pub(crate) struct PrivateFile {
    pub path: PathBuf,
    _directory: PrivateDir,
}
impl PrivateFile {
    pub fn new(raw: &[u8]) -> StageResult<Self> {
        let directory = PrivateDir::new()?;
        let path = directory.file("config", raw)?;
        Ok(Self {
            path,
            _directory: directory,
        })
    }
}
pub struct CommandOutput {
    pub success: bool,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}
pub trait Commands {
    fn run(
        &mut self,
        program: &str,
        args: &[String],
        cwd: Option<&Path>,
    ) -> StageResult<CommandOutput>;
    fn sleep(&mut self, seconds: u64);
}
/// One caller-owned monotonic deadline covers every command and retry in a run.
pub struct LiveCommands {
    deadline: Instant,
}
impl LiveCommands {
    pub fn new(deadline: Instant) -> Self {
        Self { deadline }
    }
}

#[cfg(unix)]
fn worker_group(id: u32) -> StageResult<rustix::process::Pid> {
    use rustix::process::{Pid, getpgrp};
    i32::try_from(id)
        .ok()
        .and_then(Pid::from_raw)
        .filter(|&group| group != Pid::INIT && group != getpgrp())
        .ok_or_else(|| error("ValueError", "Refusing to signal unsafe process group"))
}

// The live process adapter samples the caller's monotonic deadline. Pure core
// stages continue to receive time through their ports.
#[allow(clippy::disallowed_methods)]
impl Commands for LiveCommands {
    fn run(
        &mut self,
        program: &str,
        args: &[String],
        cwd: Option<&Path>,
    ) -> StageResult<CommandOutput> {
        if Instant::now() >= self.deadline {
            return Err(error(
                "TimeoutError",
                "Mailbox data command deadline exceeded",
            ));
        }
        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(cwd) = cwd {
            cmd.current_dir(cwd);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        let mut child = cmd
            .spawn()
            .map_err(|_| error("OSError", "Mailbox data command failed"))?;
        let read = |mut pipe: Box<dyn Read + Send>| {
            std::thread::spawn(move || {
                let mut out = vec![];
                pipe.read_to_end(&mut out).map(|_| out)
            })
        };
        let stdout = read(Box::new(child.stdout.take().expect("piped stdout")));
        let stderr = read(Box::new(child.stderr.take().expect("piped stderr")));
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) if stdout.is_finished() && stderr.is_finished() => {
                    break Ok(status);
                }
                Err(_) => break Err(error("OSError", "Mailbox data command failed")),
                _ if Instant::now() >= self.deadline => {
                    break Err(error(
                        "TimeoutError",
                        "Mailbox data command deadline exceeded",
                    ));
                }
                _ => std::thread::sleep(
                    self.deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(10)),
                ),
            }
        };
        if status.is_err() {
            // git/gh may spawn credential helpers; stop the entire task group so
            // inherited pipes cannot keep the readers or deadline wait alive.
            #[cfg(unix)]
            let group_cleanup = worker_group(child.id()).map(|pgid| {
                use rustix::process::{Signal, kill_process_group};
                let _ = kill_process_group(pgid, Signal::KILL);
            });
            let _ = child.kill();
            let _ = child.wait();
            #[cfg(unix)]
            group_cleanup?;
        }
        let stdout = stdout.join();
        let stderr = stderr.join();
        let status = status?;
        let bytes = |result: std::thread::Result<std::io::Result<Vec<u8>>>| {
            result
                .ok()
                .and_then(Result::ok)
                .ok_or_else(|| error("OSError", "Mailbox data command read failed"))
        };
        Ok(CommandOutput {
            success: status.success(),
            stdout: bytes(stdout)?,
            stderr: bytes(stderr)?,
        })
    }
    fn sleep(&mut self, seconds: u64) {
        std::thread::sleep(
            Duration::from_secs(seconds)
                .min(self.deadline.saturating_duration_since(Instant::now())),
        );
    }
}
fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|s| (*s).to_owned()).collect()
}
fn parsed(raw: &[u8]) -> StageResult<Value> {
    outreach_canon::parse(
        std::str::from_utf8(raw)
            .map_err(|_| error("ValueError", "Invalid data response encoding"))?,
    )
    .map_err(|_| error("ValueError", "Invalid data response JSON"))
}
fn read_json(path: &Path) -> StageResult<Value> {
    parsed(&fs::read(path).map_err(|_| error("OSError", "Private contact table read failed"))?)
}
fn write_json(path: &Path, v: &Value) -> StageResult<()> {
    let mut text = dumps(
        v,
        SerializeOptions {
            ensure_ascii: false,
            indent: Some("  "),
            ..Default::default()
        },
    )?;
    text.push('\n');
    fs::write(path, text).map_err(|_| error("OSError", "Private contact table write failed"))
}
pub struct ReleaseInputs<P> {
    commands: P,
    repository: String,
    branch: String,
}
impl<P: Commands> ReleaseInputs<P> {
    pub fn new(commands: P, repository: String, branch: String) -> StageResult<Self> {
        check(
            repository.split('/').count() == 2
                && !repository.starts_with('-')
                && !branch.is_empty(),
            "Configure private data repository and branch",
        )?;
        Ok(Self {
            commands,
            repository,
            branch,
        })
    }
    pub fn into_commands(self) -> P {
        self.commands
    }
    fn gh(&mut self, args: Vec<String>, missing: bool) -> StageResult<Option<Vec<u8>>> {
        let read_only = args.first().is_some_and(|a| a == "release")
            && args.get(1).is_some_and(|a| a == "download" || a == "view");
        let mut out = self.commands.run("gh", &args, None)?;
        let gateway = regex::bytes::Regex::new(r"HTTP 5\d\d").expect("constant regex");
        for delay in if read_only { vec![2, 5] } else { vec![] } {
            if out.success || !gateway.is_match(&out.stderr) {
                break;
            }
            self.commands.sleep(delay);
            out = self.commands.run("gh", &args, None)?;
        }
        if out.success {
            return Ok(Some(out.stdout));
        }
        if missing && out.stderr.windows(10).any(|b| b == b"(HTTP 404)") {
            return Ok(None);
        }
        Err(error("RuntimeError", "GitHub release operation failed"))
    }
}
impl<P: Commands> Inputs for ReleaseInputs<P> {
    fn assets(&mut self, tag: &str) -> StageResult<Value> {
        let repo = self.repository.clone();
        let raw = self.gh(
            strings(&[
                "api",
                &format!("repos/{repo}/releases/tags/{tag}"),
                "--jq",
                ".assets",
            ]),
            true,
        )?;
        let Some(raw) = raw else {
            return Ok(Value::Null);
        };
        let assets = parsed(&raw)?;
        check(assets.is_array(), "Invalid release asset listing")?;
        let mut out = object([]);
        for a in array(&assets) {
            check(!s(&a["name"]).is_empty(), "Invalid release asset name")?;
            out[s(&a["name"])] = a.clone();
        }
        Ok(out)
    }
    fn download(&mut self, tag: &str, name: &str) -> StageResult<Vec<u8>> {
        check(
            !name.contains(['/', '\\']) && !name.starts_with('-'),
            "Invalid immutable asset name",
        )?;
        let temp = PrivateDir::new()?;
        let repo = self.repository.clone();
        self.gh(
            strings(&[
                "release",
                "download",
                tag,
                "--repo",
                &repo,
                "--pattern",
                name,
                "--dir",
                &temp.path.to_string_lossy(),
            ]),
            false,
        )?;
        fs::read(temp.path.join(name))
            .map_err(|_| error("OSError", "Attachment input download failed"))
    }
    fn upload(
        &mut self,
        files: Vec<InputFile>,
        tag: &str,
        listings: &mut Value,
    ) -> StageResult<()> {
        if listings.get(tag).is_none() {
            let repo = self.repository.clone();
            let exists = self
                .gh(
                    strings(&[
                        "api",
                        &format!("repos/{repo}/releases/tags/{tag}"),
                        "--jq",
                        ".id",
                    ]),
                    true,
                )?
                .is_some();
            listings[tag] = if exists {
                self.assets(tag)?
            } else {
                Value::Null
            };
        }
        if listings[tag].is_null() {
            let repo = self.repository.clone();
            let branch = self.branch.clone();
            self.gh(
                strings(&[
                    "release",
                    "create",
                    tag,
                    "--repo",
                    &repo,
                    "--title",
                    tag,
                    "--notes",
                    "Private task deliverables; no scientific publication.",
                    "--target",
                    &branch,
                    "--prerelease",
                    "--latest=false",
                ]),
                false,
            )?;
        }
        let temp = PrivateDir::new()?;
        let mut paths = vec![];
        for f in files {
            check(
                f.reference["name"] == f.file.name
                    && f.reference["bytes"].as_u64() == Some(f.file.bytes.len() as u64)
                    && f.reference["sha256"] == outreach_canon::sha256(&f.file.bytes),
                "Attachment input descriptor differs",
            )?;
            if listings[tag].get(&f.file.name).is_none() {
                paths.push(temp.file(&f.file.name, &f.file.bytes)?);
            }
        }
        if !paths.is_empty() {
            listings
                .as_object_mut()
                .ok_or_else(|| error("GateError", "Invalid input listings"))?
                .shift_remove(tag);
            let mut args = strings(&["release", "upload", tag]);
            args.extend(paths.iter().map(|p| p.to_string_lossy().into_owned()));
            args.extend(strings(&["--repo", &self.repository]));
            self.gh(args, false)?;
            listings[tag] = self.assets(tag)?;
        }
        Ok(())
    }
}
/// Explicit resolved private checkout and policy inputs. No fallback to an engine
/// checkout. The future fenced coordinator owns construction and exclusive use.
pub struct ContactStore<P> {
    root: PathBuf,
    branch: String,
    repository: String,
    owner_labels: Vec<String>,
    commands: P,
    rendered_digest: Option<String>,
    hosted: bool,
}
impl<P: Commands> ContactStore<P> {
    pub fn new(
        root: PathBuf,
        engine_root: &Path,
        branch: String,
        repository: String,
        owner_labels: Vec<String>,
        commands: P,
        hosted: bool,
    ) -> StageResult<Self> {
        let root = root
            .canonicalize()
            .map_err(|_| error("OSError", "Missing private data checkout"))?;
        let engine = engine_root
            .canonicalize()
            .map_err(|_| error("OSError", "Missing engine checkout"))?;
        check(
            root != engine && !root.starts_with(&engine),
            "Keep private data outside the engine checkout",
        )?;
        check(!branch.is_empty(), "Configure the private data branch")?;
        Ok(Self {
            root,
            branch,
            repository,
            owner_labels,
            commands,
            rendered_digest: None,
            hosted,
        })
    }
    pub fn into_commands(self) -> P {
        self.commands
    }
    fn tables(&self) -> StageResult<Value> {
        Ok(object([
            (
                "contacts",
                read_json(&self.root.join("tables/contacts.json"))?,
            ),
            (
                "refusals",
                read_json(&self.root.join("tables/refusals.json"))?,
            ),
            (
                "positive",
                read_json(&self.root.join("tables/positive.json"))?,
            ),
        ]))
    }
    fn git(&mut self, args: &[&str]) -> StageResult<CommandOutput> {
        let mut full = strings(&[
            "-c",
            "user.name=Outreach automation",
            "-c",
            "user.email=automation@example.invalid",
        ]);
        full.extend(strings(args));
        self.commands.run("git", &full, Some(&self.root))
    }
    fn checked_git(&mut self, args: &[&str]) -> StageResult<Vec<u8>> {
        let out = self.git(args)?;
        check(out.success, "Contact table Git operation failed")?;
        Ok(out.stdout)
    }
    fn render_current(&mut self, tables: &Value) -> StageResult<()> {
        render::render(&self.root, tables, &self.repository, &self.owner_labels)
    }
}
const FILES: [&str; 4] = [
    "tables/contacts.json",
    "tables/CONTACTS.md",
    "tables/POSITIVE.md",
    "README.md",
];
impl<P: Commands> ContactTables for ContactStore<P> {
    fn render(&mut self, contacts: &Value) -> StageResult<()> {
        let path = self.root.join(FILES[0]);
        if read_json(&path)? != *contacts {
            write_json(&path, contacts)?;
        }
        let tables = self.tables()?;
        self.render_current(&tables)?;
        self.rendered_digest = Some(outreach_canon::digest(contacts)?);
        Ok(())
    }
    fn needs_push(&mut self) -> StageResult<bool> {
        let mut args = vec!["status", "--porcelain", "--"];
        args.extend(FILES);
        if !self.checked_git(&args)?.is_empty() {
            return Ok(true);
        }
        let range = format!("refs/remotes/origin/{}..HEAD", self.branch);
        let raw = self.checked_git(&["rev-list", "--count", &range])?;
        let count = std::str::from_utf8(&raw)
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .ok_or_else(|| error("ValueError", "Invalid local Git count"))?;
        Ok(count > 0)
    }
    fn commit_tables(&mut self, intent: Persisted<ContactIntent>) -> StageResult<()> {
        check(
            self.hosted,
            "Sent table push requires the serialized Actions writer",
        )?;
        let digest = outreach_canon::digest(&read_json(&self.root.join(FILES[0]))?)?;
        check(
            self.rendered_digest.as_ref() == Some(&digest)
                && digest == intent.intent().contacts_digest,
            "Contact table changed after the pending page was saved",
        )?;
        let mut status = vec!["status", "--porcelain", "--"];
        status.extend(FILES);
        if !self.checked_git(&status)?.is_empty() {
            for prefix in [
                vec!["add", "--"],
                vec!["diff", "--cached", "--check", "--"],
                vec![
                    "commit",
                    "--only",
                    "-m",
                    "Record actual Sent Items contact events",
                    "--",
                ],
            ] {
                let mut args = prefix;
                args.extend(FILES);
                self.checked_git(&args)?;
            }
        }
        let target = format!("HEAD:refs/heads/{}", self.branch);
        if self.git(&["push", "origin", &target])?.success {
            return Ok(());
        }
        self.checked_git(&["fetch", "origin", &format!("refs/heads/{}", self.branch)])?;
        if !self.git(&["rebase", "--autostash", "FETCH_HEAD"])?.success {
            let _ = self.git(&["rebase", "--abort"]);
            return Err(error("RuntimeError", "Contact table rebase failed"));
        }
        self.checked_git(&["push", "origin", &target])?;
        Ok(())
    }
}
impl<P: Commands> MailRegistry for ContactStore<P> {
    fn register(&mut self, evidence: &Value) -> StageResult<Option<Value>> {
        if array(evidence).is_empty() {
            return Ok(None);
        }
        let mut tables = self.tables()?;
        let persons = outreach_core::registry_people(&tables)?;
        let mut known: BTreeSet<String> = persons
            .iter()
            .flat_map(|p| array(&p["emails"]))
            .map(|v| s(v).to_owned())
            .collect();
        let mut changed = false;
        // Check every evidence row before saving the batch; no title inference.
        let email_pattern =
            regex::Regex::new(r"^[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+$").expect("constant regex");
        for contact in array(evidence) {
            let address = folded(s(&contact["email"]));
            if known.contains(&address) {
                continue;
            }
            check(email_pattern.is_match(&address), "Use a bare email address")?;
            check(
                !outreach_core::registry_reply_refusal(
                    &address,
                    s(&contact["name"]),
                    &tables,
                    &persons,
                )?,
                "Table 3 blocks mail-thread registration",
            )?;
            let e = &contact["evidence"];
            check(
                (!s(&e["message_id"]).is_empty() || !s(&e["internet_message_id"]).is_empty())
                    && !s(&e["thread_id"]).is_empty()
                    && ["from", "toRecipients", "ccRecipients", "body"].contains(&s(&e["field"]))
                    && !s(&contact["name"]).trim().is_empty(),
                "Invalid mail-thread identity evidence",
            )?;
            let row = object([
                (
                    "id",
                    format!(
                        "contact-{}",
                        &outreach_canon::sha256(address.as_bytes())[..16]
                    )
                    .into(),
                ),
                ("name", contact["name"].clone()),
                ("email", address.clone().into()),
                ("problem_ids", Value::Array(vec![])),
                ("policy_fresh", false.into()),
                (
                    "hub",
                    object([
                        ("threads", Value::Array(vec![])),
                        ("events", Value::Array(vec![])),
                        ("workspace_paths", Value::Array(vec![])),
                    ]),
                ),
                ("identity_evidence", "mail-thread".into()),
                ("mail_thread_evidence", e.clone()),
                (
                    "salutation",
                    object([("title", Value::Null), ("verified", false.into())]),
                ),
            ]);
            tables["contacts"]["contacts"]
                .as_array_mut()
                .ok_or_else(|| error("GateError", "Missing contacts list"))?
                .push(row);
            known.insert(address);
            changed = true;
        }
        if changed {
            tables["contacts"]["contacts"]
                .as_array_mut()
                .expect("validated contacts")
                .sort_by(|a, b| s(&a["email"]).cmp(s(&b["email"])));
            write_json(&self.root.join(FILES[0]), &tables["contacts"])?;
            render::render_all(&self.root, &tables, &self.repository, &self.owner_labels)?;
            return Ok(Some(tables["contacts"].clone()));
        }
        Ok(None)
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // Live deadline tests measure monotonic elapsed time.
mod tests {
    use super::*;
    #[cfg(unix)]
    #[test]
    fn refuses_reserved_and_own_worker_groups() {
        let own = rustix::process::getpgrp().as_raw_pid() as u32;
        for id in [0, 1, own, u32::MAX] {
            let err = worker_group(id).unwrap_err();
            assert_eq!(
                err.summary["message"],
                "Refusing to signal unsafe process group"
            );
        }
    }

    #[test]
    fn live_commands_drains_both_pipes_and_preserves_exit_status() {
        let mut commands = LiveCommands::new(Instant::now() + Duration::from_secs(10));
        let out = commands.run("/bin/sh", &strings(&["-c", "i=0; while [ $i -lt 5000 ]; do printf 'stdout\\n'; printf 'stderr\\n' >&2; i=$((i+1)); done; exit 7"]), None).expect("process output");
        assert!(!out.success);
        assert_eq!(out.stdout, b"stdout\n".repeat(5000));
        assert_eq!(out.stderr, b"stderr\n".repeat(5000));
    }

    #[cfg(unix)]
    #[test]
    fn live_commands_kills_gh_git_and_helpers_at_deadline() {
        use std::os::unix::fs::PermissionsExt;
        for program in ["gh", "git"] {
            let temp = PrivateDir::new().expect("temp");
            let script = temp.path.join(program);
            fs::write(&script, b"#!/bin/sh\nprintf '%s\\n' \"$$\" > parent-pid\n/bin/sleep 30 &\nprintf '%s\\n' \"$!\" > helper-pid\nwait\n").expect("fake command");
            fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).expect("executable");
            let started = Instant::now();
            let mut commands = LiveCommands::new(started + Duration::from_secs(2));
            let e = commands
                .run(script.to_str().expect("path"), &[], Some(&temp.path))
                .err()
                .expect("deadline");
            assert_eq!(e.summary["type"], "TimeoutError");
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "deadline must bound pipe draining too"
            );
            for file in ["parent-pid", "helper-pid"] {
                let pid = fs::read_to_string(temp.path.join(file)).expect("PID");
                assert!(pid.trim().parse::<u32>().expect("started process ID") > 0);
            }
            // Both the shell and its 30-second helper inherit the output
            // pipes. Bounded return after joining both readers proves EOF
            // arrived from the entire group; run also reaps the direct child.
            // The same absolute deadline also forbids starting a later retry.
            assert_eq!(
                commands
                    .run("/no-such-command", &[], None)
                    .err()
                    .expect("expired")
                    .summary["type"],
                "TimeoutError"
            );
        }
    }

    #[test]
    fn live_commands_retry_wait_stops_at_caller_deadline() {
        let started = Instant::now();
        let mut commands = LiveCommands::new(started + Duration::from_millis(30));
        commands.sleep(30);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(
            commands
                .run("/no-such-command", &[], None)
                .err()
                .expect("expired")
                .summary["type"],
            "TimeoutError"
        );
    }
    #[derive(Default)]
    struct Fake {
        calls: Vec<Vec<String>>,
        responses: std::collections::VecDeque<CommandOutput>,
        sleeps: Vec<u64>,
    }
    impl Commands for Fake {
        fn run(
            &mut self,
            program: &str,
            args: &[String],
            _: Option<&Path>,
        ) -> StageResult<CommandOutput> {
            let mut call = vec![program.to_owned()];
            call.extend_from_slice(args);
            self.calls.push(call);
            Ok(self.responses.pop_front().unwrap_or(CommandOutput {
                success: true,
                stdout: vec![],
                stderr: vec![],
            }))
        }
        fn sleep(&mut self, s: u64) {
            self.sleeps.push(s);
        }
    }
    fn parse(s: &str) -> Value {
        outreach_canon::parse(s).expect("fixture")
    }
    fn oracle(case: &Value) -> Value {
        let mut child = Command::new("python3.12")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/python_oracle.py"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("oracle");
        child
            .stdin
            .take()
            .expect("stdin")
            .write_all(&json(case).expect("JSON"))
            .expect("stdin");
        let out = child.wait_with_output().expect("oracle");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        parsed(&out.stdout).expect("oracle JSON")
    }
    fn fixture() -> Value {
        parse(
            r#"{"contacts":{"contacts":[{"id":"contact-a","name":"Dr. Example","email":"author@example.invalid","hub":{"events":[{"id":"event-a","kind":"sent","at":"2026-11-02T00:00:00Z","summary":"Verified Sent","evidence":"graph:sent:<a>"}],"threads":[],"workspace_paths":[]}}]},"refusals":{"refusals":[]},"positive":{"profiles":{},"entries":[]},"submissions":{"schema_version":1,"updated_on":"2026-11-01","scope":"independent-team","papers":[]}}"#,
        )
    }
    #[test]
    fn contact_views_and_registration_match_python_bytes() {
        let mut tables = fixture();
        tables["citations"] = parse(
            r#"{"schema_version":1,"citations":[{
            "id":"cit-synthetic","kind":"request","contact_ids":["contact-a"],
            "citing_party":"Synthetic correspondent","citing_work":"Synthetic work","cited_item":"result-synthetic",
            "status":"requested","ball":"us","waiting_since":"2026-12-07","deadline":null,
            "deadline_evidence":null,"evidence":["synthetic:inbound"],"next_action":"Provide address",
            "updated_at":"2026-12-10T00:00:00Z"}]}"#,
        );
        let positive = parse(
            r#"{"id":"positive-a","kind":"praise","date":"2026-11-03","contact_ids":["contact-a"],"quote":"Helpful | result","context":"Test <context>","story":"Concrete story","evidence":{"rowid":17}}"#,
        );
        tables["positive"]["entries"] = vec![positive].into();
        let evidence = parse(
            r#"[{"email":"new@example.invalid","name":"New Person","evidence":{"message_id":"inbound","internet_message_id":"<inbound>","thread_id":"thread","field":"ccRecipients"}}]"#,
        );
        for mode in ["absent", "present", "invalid"] {
            let mut tables = tables.clone();
            if mode == "absent" {
                tables.as_object_mut().unwrap().shift_remove("citations");
            } else if mode == "invalid" {
                tables["citations"]["citations"][0]["deadline"] = "2026-12-11".into();
            }
            for registration in [false, true] {
                let temp = PrivateDir::new().expect("temp");
                fs::create_dir(temp.path.join("tables")).expect("tables");
                for (k, v) in tables.as_object().expect("tables") {
                    write_json(&temp.path.join(format!("tables/{k}.json")), v).expect("table");
                }
                let homepage =
                    "# Synthetic registry\n$people people; ${sent} contacted; $$ literal\n";
                fs::write(temp.path.join("registry-homepage.md"), homepage).expect("template");
                let mut store = ContactStore::new(
                    temp.path.clone(),
                    Path::new(env!("CARGO_MANIFEST_DIR")),
                    "main".into(),
                    "owner/private-data".into(),
                    vec!["Owner".into()],
                    Fake::default(),
                    false,
                )
                .expect("store");
                if registration {
                    assert!(store.register(&evidence).expect("register").is_some());
                } else {
                    store.render(&tables["contacts"]).expect("render");
                    render::render_all(
                        &temp.path,
                        &tables,
                        "owner/private-data",
                        &["Owner".into()],
                    )
                    .expect("render all");
                }
                let mut case = object([
                    ("registry_render", true.into()),
                    ("tables", tables.clone()),
                    ("homepage", homepage.into()),
                ]);
                if registration {
                    case["evidence"] = evidence.clone();
                }
                let expected = oracle(&case);
                assert!(!temp.path.join("tables/COLLABORATIONS.md").exists());
                if mode != "present" {
                    assert!(!temp.path.join("tables/CITATIONS.md").exists());
                }
                for (name, content) in expected.as_object().expect("files") {
                    assert_eq!(
                        fs::read_to_string(temp.path.join(name)).expect("rendered file"),
                        s(content),
                        "byte parity: {name} registration={registration}"
                    );
                }
            }
        }
    }
    #[test]
    fn refusal_prevents_contact_registration_and_preserves_sources() {
        let temp = PrivateDir::new().expect("temp");
        fs::create_dir(temp.path.join("tables")).expect("tables");
        let mut tables = fixture();
        tables["refusals"]["refusals"] = parse(
            r#"[{"id":"refusal","name":"New Person","active":true,"emails":["new@example.invalid"]}]"#,
        );
        for (k, v) in tables.as_object().expect("tables") {
            write_json(&temp.path.join(format!("tables/{k}.json")), v).expect("table");
        }
        let before = fs::read(temp.path.join("tables/contacts.json")).expect("before");
        let mut store = ContactStore::new(
            temp.path.clone(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
            "main".into(),
            "owner/private-data".into(),
            vec![],
            Fake::default(),
            false,
        )
        .expect("store");
        let evidence = parse(
            r#"[{"email":"new@example.invalid","name":"New Person","evidence":{"message_id":"inbound","thread_id":"thread","field":"from"}}]"#,
        );
        assert!(store.register(&evidence).is_err());
        assert_eq!(
            before,
            fs::read(temp.path.join("tables/contacts.json")).expect("after")
        );
        assert!(store.commands.calls.is_empty());
    }
    #[test]
    fn release_upload_keeps_existing_assets_immutable_and_checks_descriptors() {
        let raw = b"synthetic attachment";
        let sha = outreach_canon::sha256(raw);
        let name = format!("attachment-{sha}");
        let tag = format!("outreach-input-{}", "a".repeat(32));
        let reference = object([
            ("name", name.clone().into()),
            ("bytes", raw.len().into()),
            ("sha256", sha.into()),
        ]);
        let mut service =
            ReleaseInputs::new(Fake::default(), "owner/private-data".into(), "main".into())
                .expect("release inputs");
        let mut listings = object([]);
        listings[&tag] = object([]);
        listings[&tag][&name] = object([("name", name.clone().into())]);
        service
            .upload(
                vec![InputFile {
                    file: outreach_core::mathesis_delivery::SourceFile {
                        name,
                        bytes: raw.to_vec(),
                    },
                    reference,
                }],
                &tag,
                &mut listings,
            )
            .expect("immutable existing file");
        assert!(service.commands.calls.is_empty());
        let mut commands = Fake::default();
        commands.responses.push_back(CommandOutput {
            success: false,
            stdout: vec![],
            stderr: b"HTTP 503 synthetic".to_vec(),
        });
        commands.responses.push_back(CommandOutput {
            success: true,
            stdout: vec![],
            stderr: vec![],
        });
        let mut service = ReleaseInputs::new(commands, "owner/private-data".into(), "main".into())
            .expect("release inputs");
        service
            .gh(strings(&["release", "view", "synthetic"]), false)
            .expect("retried read");
        assert_eq!(service.commands.sleeps, vec![2]);
        assert_eq!(service.commands.calls.len(), 2);
    }
    #[test]
    fn actual_sent_reconciler_preserves_pending_cursor_on_failed_data_push() {
        use outreach_core::{
            Environment,
            ingest::Replay,
            mathesis_delivery::{DeliveryServices, LinkIntent, SourceFile},
            persistence::{Ledger, SavedSnapshot},
            sent_events,
        };
        struct Saver;
        impl DeliveryServices for Saver {
            fn ledger_tag(&self) -> &str {
                "synthetic"
            }
            fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
                Ok(SavedSnapshot {
                    generation: 1,
                    digest: outreach_canon::digest(tables)?,
                })
            }
            fn save(&mut self, _: &Value) -> StageResult<()> {
                Ok(())
            }
            fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
                panic!("no source expected")
            }
            fn allow(&mut self, _: &str, _: &str) -> bool {
                true
            }
            fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
                panic!("no publication expected")
            }
        }
        struct Mail {
            settings: Value,
            untils: Vec<String>,
        }
        impl sent_events::Mailbox for Mail {
            fn settings(&self) -> &Value {
                &self.settings
            }
            fn verify_owner(&mut self) -> StageResult<String> {
                Ok("sender@example.invalid".into())
            }
            fn sent_events_page(
                &mut self,
                _: &str,
                until: &str,
                _: &Value,
            ) -> StageResult<sent_events::SentPage> {
                self.untils.push(until.into());
                Ok(sent_events::SentPage {
                    messages: vec![],
                    next_link: Value::Null,
                })
            }
        }
        let temp = PrivateDir::new().expect("temp");
        fs::create_dir(temp.path.join("tables")).expect("tables");
        let tables = fixture();
        for (k, v) in tables.as_object().expect("tables") {
            write_json(&temp.path.join(format!("tables/{k}.json")), v).expect("table");
        }
        let workflow = |_: &str| Ok(Value::Null);
        let env = Environment {
            config: object([]),
            tables: tables.clone(),
            workflow: &workflow,
        };
        let resource = |_: &Value| panic!("no resource expected");
        let mut replay = Replay::new(
            object([(
                "pipeline_state",
                object([
                    ("columns", vec!["key", "payload"].into()),
                    ("primary_key", vec!["key"].into()),
                    ("rows", Value::Array(vec![])),
                ]),
            )]),
            1,
            2_000_000_000.,
            &env,
            &resource,
        );
        let mut contacts = tables["contacts"].clone();
        let mut mail = Mail {
            settings: object([
                ("reconciled", true.into()),
                ("live_since", "2026-11-01T00:00:00Z".into()),
            ]),
            untils: vec![],
        };
        let ok = || CommandOutput {
            success: true,
            stdout: vec![],
            stderr: vec![],
        };
        let fail = || CommandOutput {
            success: false,
            stdout: vec![],
            stderr: vec![],
        };
        let dirty = || CommandOutput {
            success: true,
            stdout: b" M tables/contacts.json\n".to_vec(),
            stderr: vec![],
        };
        let mut commands = Fake::default();
        commands.responses.extend([
            dirty(),
            dirty(),
            ok(),
            ok(),
            ok(),
            fail(),
            ok(),
            fail(),
            ok(),
        ]);
        let mut store = ContactStore::new(
            temp.path.clone(),
            Path::new(env!("CARGO_MANIFEST_DIR")),
            "data-branch".into(),
            "owner/private-data".into(),
            vec![],
            commands,
            true,
        )
        .expect("store");
        let mut ledger = Ledger::new(Saver);
        assert!(
            sent_events::reconcile(
                &mut replay,
                &mut contacts,
                &mut mail,
                &mut store,
                &mut ledger,
                "2026-11-02T00:00:00Z",
                &sent_events::Options::default()
            )
            .is_err()
        );
        assert!(
            array(&replay.tables["pipeline_state"]["rows"])
                .iter()
                .any(|r| r["key"] == "sent-events-pending")
        );
        assert!(
            !array(&replay.tables["pipeline_state"]["rows"])
                .iter()
                .any(|r| r["key"] == "sent-events")
        );
        store
            .commands
            .responses
            .extend([dirty(), dirty(), ok(), ok(), ok(), ok()]);
        sent_events::reconcile(
            &mut replay,
            &mut contacts,
            &mut mail,
            &mut store,
            &mut ledger,
            "2026-11-03T00:00:00Z",
            &sent_events::Options::default(),
        )
        .expect("recover original frozen page");
        assert_eq!(
            mail.untils,
            vec!["2026-11-02T00:00:00Z", "2026-11-02T00:00:00Z"]
        );
        assert!(
            !array(&replay.tables["pipeline_state"]["rows"])
                .iter()
                .any(|r| r["key"] == "sent-events-pending")
        );
        for call in &store.commands.calls {
            if call.iter().any(|v| v == "push") {
                assert!(call.contains(&"HEAD:refs/heads/data-branch".into()));
            }
            if call.iter().any(|v| v == "commit") {
                assert!(call.contains(&"--only".into()));
                assert!(FILES.iter().all(|p| call.contains(&(*p).to_owned())));
            }
        }
        assert!(
            store
                .commands
                .calls
                .iter()
                .any(|c| c.ends_with(&strings(&["rebase", "--abort"])))
        );
    }
}
