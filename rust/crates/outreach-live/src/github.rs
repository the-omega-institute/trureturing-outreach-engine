//! Narrow Release storage for package reads and immutable reading-link requests.
//! Uses Python's existing gh CLI, private-data repo, and branch-independent tags.
use crate::{
    check, credentials::Credentials, error, http, io_error, local::Scratch, matches,
    shortnotes::QueuedLink,
};
use outreach_canon::Value;
use outreach_core::{
    array,
    mathesis_delivery::{LinkIntent, Persisted, SourceFile, StageResult},
    s, string,
};
use std::{
    io::Read,
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

pub trait ReleaseStore {
    fn release(&mut self, tag: &str) -> StageResult<Value>;
    fn download(&mut self, tag: &str, name: &str) -> StageResult<SourceFile>;
    /// The original core permit crosses the external write boundary unchanged.
    fn upload_link(
        &mut self,
        permit: Persisted<LinkIntent>,
        tag: &str,
        file: SourceFile,
    ) -> StageResult<()>;
    fn save_link_receipt(
        &mut self,
        request: QueuedLink,
        tag: &str,
        state: &Value,
    ) -> StageResult<()>;
}
pub(crate) enum InputReadError {
    Transient,
    Unavailable,
}

#[derive(Clone, Copy)]
struct ReceiptWindow {
    deadline: Instant,
    health: bool,
}

pub struct Gh<C> {
    pub repository: String,
    pub credentials: C,
    pub temporary_root: PathBuf,
    pub monotonic: fn() -> Instant,
}
impl<C: Credentials> Gh<C> {
    /// gh can leave partial files on error, or succeed with only some patterns
    /// matched. Only the committed content hashes establish completion.
    pub fn download_chain(
        &mut self,
        pointer: &Value,
        tag: &str,
        directory: &std::path::Path,
    ) -> StageResult<Value> {
        use outreach_core::cma_journal::{MAX_BYTES, asset_hash, assets};
        self.safe(tag, "journal")?;
        let repo = self.repository.clone();
        let dest = directory.to_string_lossy();
        let mut pending: Vec<_> = assets(pointer)?.iter().map(|a| s(&a["name"])).collect();
        for delay in [0, 2, 5] {
            if pending.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_secs(delay));
            let mut args = vec!["release", "download", tag, "--repo", &repo, "--dir", &dest];
            for name in &pending {
                args.extend(["--pattern", name]);
            }
            let window = ReceiptWindow {
                deadline: (self.monotonic)() + Duration::from_secs(120),
                health: false,
            };
            let _ = self.run_receipt(&args, window);
            pending.retain(|name| {
                let path = directory.join(name);
                let mut bytes = Vec::new();
                let valid = std::fs::File::open(&path)
                    .and_then(|file| file.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes))
                    .is_ok_and(|len| {
                        len <= MAX_BYTES
                            && asset_hash(name) == Some(outreach_canon::sha256(&bytes).as_str())
                    });
                if !valid {
                    let _ = std::fs::remove_file(path);
                }
                !valid
            });
        }
        check(
            pending.is_empty(),
            "GateError",
            "Incomplete journal download",
        )?;
        Ok(Value::Bool(true))
    }

    /// Constant-size immutable upload followed by an independent asset-ID GET.
    /// No Release inventory or mutable pointer is read at a send boundary.
    pub fn send_checkpoint(&mut self, release_id: &Value, receipt: &Value) -> StageResult<Value> {
        let name = outreach_core::send_journal::name(receipt)?;
        self.checkpoint(
            release_id,
            receipt,
            name,
            outreach_core::send_journal::RECEIPT_IO_SECONDS,
            None,
        )
    }
    pub fn cma_checkpoint(&mut self, release_id: &Value, receipt: &Value) -> StageResult<Value> {
        self.cma_checkpoint_until(release_id, receipt, None)
    }
    pub fn cma_checkpoint_until(
        &mut self,
        release_id: &Value,
        receipt: &Value,
        deadline: Option<Instant>,
    ) -> StageResult<Value> {
        let name = outreach_core::cma_journal::name(receipt)?;
        let io_seconds = outreach_core::send_journal::journal_receipt_io_seconds(
            outreach_canon::canonical(receipt)?.len(),
        );
        self.checkpoint(release_id, receipt, name, io_seconds, deadline)
    }
    fn checkpoint(
        &mut self,
        release_id: &Value,
        receipt: &Value,
        name: String,
        io_seconds: u64,
        health_deadline: Option<Instant>,
    ) -> StageResult<Value> {
        let deadline = (self.monotonic)() + Duration::from_secs(io_seconds);
        let window = ReceiptWindow {
            deadline: health_deadline.map_or(deadline, |limit| limit.min(deadline)),
            health: health_deadline.is_some(),
        };
        self.safe("outreach-control", &name)?;
        let id = release_id
            .as_u64()
            .filter(|v| *v > 0)
            .ok_or_else(|| error("GateError", "Invalid control Release ID"))?;
        let repo = self.repository.clone();
        let private = self.run_receipt(
            &["api", &format!("repos/{repo}"), "--jq", ".private"],
            window,
        )?;
        check(
            private.as_deref() == Some(b"true\n".as_slice()),
            "GateError",
            "Private control repository required",
        )?;
        let raw = outreach_canon::canonical(receipt)?;
        let scratch = Scratch::new(&self.temporary_root)?;
        let path = scratch.path().join(&name);
        std::fs::write(&path, raw.as_bytes()).map_err(io_error)?;
        let uploaded = self.run_receipt(
            &[
                "api",
                "--method",
                "POST",
                &format!(
                    "https://uploads.github.com/repos/{repo}/releases/{id}/assets?name={name}"
                ),
                "--header",
                "Content-Type: application/json",
                "--input",
                &path.to_string_lossy(),
            ],
            window,
        )?;
        let asset = http::json(uploaded.as_deref().unwrap_or_default())?;
        let asset_id = asset["id"]
            .as_u64()
            .filter(|v| *v > 0)
            .ok_or_else(|| error("GateError", "Missing journal asset identity"))?;
        check(
            asset["name"] == name
                && asset["state"] == "uploaded"
                && asset["size"].as_u64() == Some(raw.len() as u64),
            "GateError",
            "Journal upload identity mismatch",
        )?;
        check(
            asset["digest"].is_null()
                || asset["digest"] == format!("sha256:{}", outreach_canon::sha256(raw.as_bytes())),
            "GateError",
            "Journal upload digest mismatch",
        )?;
        let observed = self.run_receipt(
            &[
                "api",
                &format!("repos/{repo}/releases/assets/{asset_id}"),
                "--header",
                "Accept: application/octet-stream",
            ],
            window,
        )?;
        let observed = String::from_utf8(observed.unwrap_or_default())
            .map_err(|_| error("GateError", "Journal readback invalid"))?;
        check(observed == raw, "GateError", "Journal readback mismatch")?;
        Ok(outreach_core::object([
            ("readback", observed.into()),
            (
                "asset",
                outreach_core::object([
                    ("id", asset_id.into()),
                    ("name", name.into()),
                    ("digest", asset["digest"].clone()),
                ]),
            ),
        ]))
    }
    /// Enumerate every journal asset, including later pages. A corrupt or
    /// incomplete inventory never establishes absence of a send boundary.
    pub fn send_journal_assets(&mut self, release_id: &Value) -> StageResult<Value> {
        let id = release_id
            .as_u64()
            .filter(|v| *v > 0)
            .ok_or_else(|| error("GateError", "Invalid control Release ID"))?;
        self.safe("outreach-control", "journal")?;
        let repo = self.repository.clone();
        let raw = self.run(
            &[
                "api",
                "--paginate",
                "--slurp",
                &format!("repos/{repo}/releases/{id}/assets?per_page=100"),
            ],
            false,
        )?;
        let pages = http::json(raw.as_deref().unwrap_or_default())?;
        check(
            pages.is_array() && array(&pages).iter().all(Value::is_array),
            "GateError",
            "Incomplete journal inventory",
        )?;
        let mut rows = vec![];
        for page in array(&pages) {
            for asset in array(page) {
                if s(&asset["name"]).starts_with(outreach_core::send_journal::PREFIX) {
                    // Individual malformed assets are quarantined by replay.
                    // Inventory failure itself must still fail closed.
                    rows.push(asset.clone());
                }
            }
        }
        Ok(rows.into())
    }
    fn run(&mut self, args: &[&str], missing: bool) -> StageResult<Option<Vec<u8>>> {
        self.run_with(Command::new("gh"), args, missing)
    }
    fn run_receipt(
        &mut self,
        args: &[&str],
        window: ReceiptWindow,
    ) -> StageResult<Option<Vec<u8>>> {
        self.run_with_deadline(Command::new("gh"), args, false, Some(window))
    }

    /// Use the same authenticated child and deadline as journal reads. Never
    /// propagate provider text, including error responses with signed URLs.
    pub(crate) fn input_read(
        &mut self,
        args: &[&str],
        deadline: Instant,
        asset_bytes: Option<usize>,
    ) -> Result<Vec<u8>, InputReadError> {
        use outreach_core::inputs_bundle::{CAP, SAME_MACHINE_RELEASE_CAP};
        if asset_bytes.is_some_and(|size| size > SAME_MACHINE_RELEASE_CAP) {
            return Err(InputReadError::Unavailable);
        }
        let output = self
            .capture(Command::new("gh"), args, Some((deadline, CAP, asset_bytes)))
            .map_err(|error| {
                if error.summary["type"] == "TimeoutError" {
                    InputReadError::Transient
                } else {
                    InputReadError::Unavailable
                }
            })?;
        if output.status.success() {
            return Ok(output.stdout);
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr_failure(&stderr, args);
        if matches!(
            detail.as_str(),
            "gh api HTTP 408" | "gh api HTTP 429" | "gh api operation failed"
        ) || detail.starts_with("gh api HTTP 5")
            || (detail == "gh api HTTP 403" && stderr.to_ascii_lowercase().contains("rate limit"))
        {
            return Err(InputReadError::Transient);
        }
        Err(InputReadError::Unavailable)
    }

    fn run_with(
        &mut self,
        command: Command,
        args: &[&str],
        missing: bool,
    ) -> StageResult<Option<Vec<u8>>> {
        self.run_with_deadline(command, args, missing, None)
    }
    fn run_with_deadline(
        &mut self,
        command: Command,
        args: &[&str],
        missing: bool,
        window: Option<ReceiptWindow>,
    ) -> StageResult<Option<Vec<u8>>> {
        use outreach_core::cma_journal::MAX_BYTES;
        let output = self.capture(command, args, window.map(|w| (w.deadline, MAX_BYTES, None)))?;
        if window.is_some_and(|w| w.health && (self.monotonic)() >= w.deadline) {
            return Err(error("TimeoutError", "Journal I/O deadline"));
        }
        if output.status.success() {
            return Ok(Some(output.stdout));
        }
        // gh can return a transport timeout before the outer timer fires.
        // Health must defer instead of falling back to another publication.
        let stderr = String::from_utf8_lossy(&output.stderr);
        if window.is_some_and(|w| w.health)
            && matches(
                r"(?i)\b(?:http (?:408|504)|timeout|timed out|deadline exceeded)\b",
                &stderr,
            )
        {
            return Err(error("TimeoutError", "Journal I/O deadline"));
        }
        if window.is_some()
            && args.get(2) == Some(&"POST")
            && file_count_limited(&output.stdout, &output.stderr)
        {
            let mut failure = error("RuntimeError", "Release capacity reached");
            failure.summary["code"] = string("file_count limited");
            return Err(failure);
        }
        if missing && stderr.contains("(HTTP 404)") {
            return Ok(None);
        }
        Err(failure(&stderr, args))
    }

    fn capture(
        &mut self,
        mut command: Command,
        args: &[&str],
        bounds: Option<(Instant, usize, Option<usize>)>,
    ) -> StageResult<std::process::Output> {
        command
            .args(args)
            .env_remove("MATHESIS_ACCESS_TOKEN")
            .env_remove("CMA_ACCESS_TOKEN")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(Stdio::null());
        if let Some(secret) = self.credentials.github()? {
            command.env("GH_TOKEN", secret.expose());
        }
        // Never include argv/stdout/stderr in errors: gh can echo secret headers.
        let output = if let Some((deadline, limit, expected_stdout)) = bounds {
            if (self.monotonic)() >= deadline {
                return Err(error("TimeoutError", "Journal I/O deadline"));
            }
            let mut child = command.spawn().map_err(io_error)?;
            let stdout = child.stdout.take().expect("piped stdout");
            let stderr = child.stderr.take().expect("piped stderr");
            let read = |pipe: Box<dyn Read + Send>, expected: Option<usize>| {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let limit = limit.max(expected.unwrap_or(0));
                std::thread::spawn(move || {
                    // Reserve the verified asset size plus the oversize probe.
                    // Listings, journals and stderr grow only as data arrives.
                    let mut bytes = Vec::with_capacity(expected.map_or(0, |size| size + 1));
                    let result = pipe
                        .take(limit as u64 + 1)
                        .read_to_end(&mut bytes)
                        .map(|_| bytes);
                    let _ = tx.send(result);
                });
                rx
            };
            let out = read(Box::new(stdout), expected_stdout);
            let err = read(Box::new(stderr), None);
            let status = loop {
                if let Some(status) = child.try_wait().map_err(io_error)? {
                    break status;
                }
                if (self.monotonic)() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(error("TimeoutError", "Journal I/O deadline"));
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            std::process::Output {
                status,
                stdout: out
                    .recv_timeout(deadline.saturating_duration_since((self.monotonic)()))
                    .map_err(|_| error("TimeoutError", "Journal I/O deadline"))?
                    .map_err(io_error)?,
                stderr: err
                    .recv_timeout(deadline.saturating_duration_since((self.monotonic)()))
                    .map_err(|_| error("TimeoutError", "Journal I/O deadline"))?
                    .map_err(io_error)?,
            }
        } else {
            command.output().map_err(io_error)?
        };
        Ok(output)
    }
    fn safe(&self, tag: &str, name: &str) -> StageResult<()> {
        check(
            matches(r"\A[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\z", &self.repository)
                && matches(r"\A[A-Za-z0-9][A-Za-z0-9._-]*\z", tag)
                && matches(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,199}\z", name),
            "GateError",
            "Select a safe Release artifact",
        )
    }
}
impl<C: Credentials> ReleaseStore for Gh<C> {
    fn release(&mut self, tag: &str) -> StageResult<Value> {
        self.safe(tag, "release")?;
        let path = format!("repos/{}/releases/tags/{tag}", self.repository);
        self.run(&["api", &path], true)?
            .map_or(Ok(Value::Null), |raw| http::json(&raw))
    }
    fn download(&mut self, tag: &str, name: &str) -> StageResult<SourceFile> {
        self.safe(tag, name)?;
        let scratch = Scratch::new(&self.temporary_root)?;
        let dir = scratch.path().to_string_lossy().into_owned();
        let repo = self.repository.clone();
        self.run(
            &[
                "release",
                "download",
                tag,
                "--repo",
                &repo,
                "--pattern",
                name,
                "--dir",
                &dir,
            ],
            false,
        )?;
        let path = scratch.path().join(name);
        check(
            !std::fs::symlink_metadata(&path)
                .map_err(io_error)?
                .file_type()
                .is_symlink(),
            "GateError",
            "The preserved artifact differs from the exact PASS",
        )?;
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .map_err(io_error)?
            .take((crate::mathesis::MAX_FILE + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(io_error)?;
        check(
            bytes.len() <= crate::mathesis::MAX_FILE,
            "GateError",
            "Invalid scientific artifact size",
        )?;
        Ok(SourceFile {
            name: name.into(),
            bytes,
        })
    }
    fn upload_link(
        &mut self,
        _permit: Persisted<LinkIntent>,
        tag: &str,
        file: SourceFile,
    ) -> StageResult<()> {
        self.safe(tag, &file.name)?;
        let scratch = Scratch::new(&self.temporary_root)?;
        let path = scratch
            .write(&file.name, &file.bytes)?
            .to_string_lossy()
            .into_owned();
        let repo = self.repository.clone();
        self.run(&["release", "upload", tag, &path, "--repo", &repo], false)?;
        Ok(())
    }
    fn save_link_receipt(
        &mut self,
        request: QueuedLink,
        tag: &str,
        state: &Value,
    ) -> StageResult<()> {
        self.safe(tag, "state.json")?;
        check(
            state["id"] == request.request()["id"]
                && state["id"]
                    .as_str()
                    .is_some_and(|id| tag == format!("short-note-{id}")),
            "ValueError",
            "Private release receipt identity mismatch",
        )?;
        let raw = outreach_core::creation_diagnostics::receipt_bytes(state)?;
        let scratch = Scratch::new(&self.temporary_root)?;
        let path = scratch
            .write("state.json", &raw)?
            .to_string_lossy()
            .into_owned();
        let repo = self.repository.clone();
        self.run(
            &[
                "release",
                "edit",
                tag,
                "--repo",
                &repo,
                "--notes-file",
                &path,
            ],
            false,
        )?;
        Ok(())
    }
}

/// managed.github_diagnostics.stderr_failure: content-free, bounded facts only.
pub(crate) fn stderr_failure(stderr: &str, args: &[&str]) -> String {
    let stderr = stderr.to_lowercase();
    let status = [r"\(http ([1-5][0-9]{2})\)", r"\bhttp ([1-5][0-9]{2})\b"]
        .into_iter()
        .find_map(|pattern| {
            regex::Regex::new(pattern)
                .ok()?
                .captures(&stderr)
                .map(|c| c[1].to_owned())
        });
    let detail = status.map_or_else(
        || {
            ["already_exists", "release not found", "no assets match"]
                .into_iter()
                .find(|word| stderr.contains(word))
                .unwrap_or("operation failed")
                .to_owned()
        },
        |status| format!("HTTP {status}"),
    );
    if args.first() == Some(&"api") {
        format!("gh api {detail}")
    } else if args.first() == Some(&"release")
        && args.get(1).is_some_and(|action| {
            [
                "create",
                "delete-asset",
                "download",
                "edit",
                "upload",
                "view",
            ]
            .contains(action)
        })
    {
        format!("gh release {} {detail}", args[1])
    } else {
        format!("GitHub {detail}")
    }
}
fn file_count_limited(stdout: &[u8], stderr: &[u8]) -> bool {
    String::from_utf8_lossy(stderr).contains("file_count limited")
        || http::json(stdout).is_ok_and(|body| {
            array(&body["errors"])
                .iter()
                .any(|e| e["field"] == "file_count" && e["code"] == "limited")
        })
}

pub(crate) fn failure(stderr: &str, args: &[&str]) -> outreach_core::mathesis_delivery::StageError {
    let mut failure = error("RuntimeError", "GitHub operation failed");
    failure.summary["diagnostic"] = string(stderr_failure(stderr, args));
    failure
}

/// A descriptor's name/tag/size/hash are all reviewed identity, not hints.
pub fn source(store: &mut impl ReleaseStore, descriptor: &Value) -> StageResult<SourceFile> {
    let file = store.download(s(&descriptor["release_tag"]), s(&descriptor["name"]))?;
    check(
        file.name == descriptor["name"]
            && descriptor["bytes"].as_u64() == Some(file.bytes.len() as u64)
            && descriptor["sha256"] == outreach_canon::sha256(&file.bytes),
        "GateError",
        "Mathesis source readback differs from the reviewed artifact",
    )?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Identity;
    impl Credentials for Identity {
        fn mathesis(&mut self) -> StageResult<crate::credentials::Secret> {
            panic!("GitHub does not need the submitting identity")
        }
        fn github(&mut self) -> StageResult<Option<crate::credentials::Secret>> {
            Ok(Some(crate::credentials::Secret::new(
                "synthetic-github".into(),
            )?))
        }
    }
    #[test]
    fn gh_child_removes_submitting_credentials_and_returns_content_free_diagnostic() {
        let scratch = Scratch::new(&std::env::temp_dir()).unwrap();
        let script = scratch
            .write(
                "gh.py",
                br#"import os,sys
assert 'MATHESIS_ACCESS_TOKEN' not in os.environ
assert 'CMA_ACCESS_TOKEN' not in os.environ
assert os.environ['GH_TOKEN']=='synthetic-github'
sys.stderr.write('private header and path (HTTP 404)')
sys.exit(1)
"#,
            )
            .unwrap();
        let mut gh = Gh {
            repository: "example/outreach".into(),
            credentials: Identity,
            temporary_root: std::env::temp_dir(),
            monotonic: || panic!("Unbounded legacy CLI test does not read a clock"),
        };
        for missing in [false, true] {
            let mut command = Command::new("python3.12");
            command
                .arg("-P")
                .arg(&script)
                .env("MATHESIS_ACCESS_TOKEN", "synthetic-unused")
                .env("CMA_ACCESS_TOKEN", "synthetic-unused");
            let result = gh.run_with(command, &["release", "download"], missing);
            if missing {
                assert_eq!(result.unwrap(), None);
            } else {
                assert_eq!(
                    result.unwrap_err().summary,
                    outreach_core::object([
                        ("type", string("RuntimeError")),
                        ("diagnostic", string("gh release download HTTP 404")),
                    ])
                );
            }
        }
    }
}
