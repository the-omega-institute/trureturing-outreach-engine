//! Private data-branch adapter for the pure receipt publication transaction.
use outreach_canon::{CanonValue, Error, Result, SerializeOptions, Value, dumps};
use outreach_core::submission_sync::{self, PublicationStore};
use std::{
    io::Write,
    path::PathBuf,
    process::{Command, Stdio},
};

#[allow(clippy::disallowed_methods)]
fn monotonic() -> std::time::Instant {
    std::time::Instant::now()
}

struct GitStore {
    root: PathBuf,
    branch: String,
    index: PathBuf,
    head: String,
    push_seconds: f64,
    base: Option<Value>,
    prepared: Value,
    non_fast_forward: bool,
    parent: String,
}

impl GitStore {
    fn git(&self, args: &[&str], input: Option<&str>, isolated: bool) -> Result<String> {
        let mut command = Command::new("git");
        command
            .current_dir(&self.root)
            .args([
                "-c",
                "user.name=Outreach automation",
                "-c",
                "user.email=automation@example.invalid",
            ])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if isolated {
            command.env("GIT_INDEX_FILE", &self.index);
        }
        if input.is_some() {
            command.stdin(Stdio::piped());
        }
        let mut child = command
            .spawn()
            .map_err(|_| Error::new("Submission git command failed"))?;
        if let Some(raw) = input {
            child
                .stdin
                .take()
                .ok_or_else(|| Error::new("Missing git input"))?
                .write_all(raw.as_bytes())
                .map_err(|_| Error::new("Submission git input failed"))?;
        }
        let output = child
            .wait_with_output()
            .map_err(|_| Error::new("Submission git command failed"))?;
        if !output.status.success() {
            return Err(Error::new("Submission git command refused"));
        }
        String::from_utf8(output.stdout).map_err(|_| Error::new("Invalid submission git output"))
    }
}

impl PublicationStore for GitStore {
    fn prepare(&mut self, files: &Value) -> Result<Option<String>> {
        let entries = files
            .as_object()
            .ok_or_else(|| Error::new("Invalid submission files"))?;
        let mut status = vec!["status", "--porcelain", "--"];
        status.extend(entries.keys().map(String::as_str));
        if !self.git(&status, None, false)?.is_empty() {
            return Err(Error::new(
                "Submission publication requires clean target paths",
            ));
        }
        self.head = self.git(&["rev-parse", "HEAD"], None, false)?.trim().into();
        if self.base.is_none() {
            let mut base = outreach_core::object([]);
            for path in entries.keys() {
                let raw = std::fs::read_to_string(self.root.join(path)).unwrap_or_default();
                base[path] = raw.into();
            }
            self.base = Some(base);
        }
        self.git(
            &["check-ref-format", &format!("refs/heads/{}", self.branch)],
            None,
            false,
        )?;
        self.git(
            &[
                "fetch",
                "--quiet",
                "--no-tags",
                "origin",
                &format!("refs/heads/{}", self.branch),
            ],
            None,
            false,
        )?;
        let tip = self
            .git(&["rev-parse", "FETCH_HEAD"], None, false)?
            .trim()
            .to_owned();
        self.parent = tip.clone();
        self.git(&["read-tree", &tip], None, true)?;
        self.prepared = files.clone();
        for (path, content) in entries {
            let base = &self.base.as_ref().unwrap()[path];
            let remote = self
                .git(&["show", &format!("{tip}:{path}")], None, false)
                .unwrap_or_default();
            if remote != base.as_str().unwrap_or_default()
                && remote != content.as_str().unwrap_or_default()
            {
                if path != "tables/publications.json" {
                    return Err(Error::new(
                        "Concurrent submission publication conflict; reconcile again",
                    ));
                }
                let decode = |raw: &str| CanonValue::parse(raw).map(CanonValue::into_value);
                let merged = submission_sync::merge(
                    &decode(base.as_str().unwrap_or_default())?,
                    &decode(content.as_str().unwrap_or_default())?,
                    &decode(&remote)?,
                )?;
                self.prepared[path] = (dumps(
                    &merged,
                    SerializeOptions {
                        indent: Some("  "),
                        ensure_ascii: false,
                        sort_keys: true,
                        ..Default::default()
                    },
                )? + "\n")
                    .into();
            }
            let content = &self.prepared[path];
            let blob = self.git(&["hash-object", "-w", "--stdin"], content.as_str(), true)?;
            self.git(
                &[
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    "100644",
                    blob.trim(),
                    path,
                ],
                None,
                true,
            )?;
        }
        let tree = self.git(&["write-tree"], None, true)?;
        let old_tree = self.git(&["rev-parse", &format!("{tip}^{{tree}}")], None, false)?;
        if tree == old_tree {
            return Ok(None);
        }
        Ok(Some(
            self.git(
                &[
                    "commit-tree",
                    tree.trim(),
                    "-p",
                    &tip,
                    "-m",
                    "Reconcile public arXiv submission receipts",
                ],
                None,
                true,
            )?
            .trim()
            .into(),
        ))
    }

    fn push(&mut self, commit: &str) -> Result<()> {
        self.git(
            &["check-ref-format", &format!("refs/heads/{}", self.branch)],
            None,
            false,
        )?;
        let started = monotonic();
        let output = Command::new("git")
            .current_dir(&self.root)
            .args([
                "push",
                "--porcelain",
                "origin",
                &format!("{commit}:refs/heads/{}", self.branch),
            ])
            .output()
            .map_err(|_| Error::new("Submission push failed"))?;
        self.push_seconds += started.elapsed().as_secs_f64();
        let diagnostic = String::from_utf8_lossy(&output.stdout).to_string()
            + &String::from_utf8_lossy(&output.stderr);
        self.non_fast_forward =
            diagnostic.contains("non-fast-forward") || diagnostic.contains("fetch first");
        if !output.status.success() && !self.non_fast_forward {
            // A writer can win after receive-pack advertises its refs. Git then
            // reports a ref-lock rejection rather than "fetch first". Compare
            // the actual branch tip to the parent used for this transaction.
            if let Ok(remote) = self.git(
                &[
                    "ls-remote",
                    "--exit-code",
                    "origin",
                    &format!("refs/heads/{}", self.branch),
                ],
                None,
                false,
            ) {
                self.non_fast_forward = remote
                    .split_whitespace()
                    .next()
                    .is_some_and(|tip| tip != self.parent);
            }
        }
        if output.status.success() {
            Ok(())
        } else {
            Err(Error::new("Submission push refused"))
        }
    }
    fn retryable(&self) -> bool {
        self.non_fast_forward
    }

    fn activate(&mut self, commit: &str, files: &Value) -> Result<()> {
        // The pushed immutable commit is the recovery handle if local activation
        // is interrupted. No failed push leaves a cursor in HEAD or the checkout.
        // Two-tree checkout preserves unrelated working changes and installs
        // independent remote files as well as the exact merged publication.
        self.git(&["read-tree", "-m", "-u", &self.head, commit], None, false)?;
        self.git(&["update-ref", "HEAD", commit, &self.head], None, false)?;
        let _ = files;
        Ok(())
    }
}

fn health_history(request: &Value) -> Result<Value> {
    let repo = request["repository"]
        .as_str()
        .filter(|s| !s.starts_with('-') && s.split('/').count() == 2)
        .ok_or_else(|| Error::new("Missing private repository"))?;
    let get = |endpoint: &str, asset: bool, paginate: bool| -> Result<String> {
        let mut command = Command::new("gh");
        command.args(["api", endpoint]);
        if asset {
            command.args(["-H", "Accept: application/octet-stream"]);
        }
        if paginate {
            command.args(["--paginate", "--slurp"]);
        }
        let output = command
            .output()
            .map_err(|_| Error::new("Receipt health history unavailable"))?;
        if !output.status.success() {
            return Err(Error::new("Receipt health history unavailable"));
        }
        String::from_utf8(output.stdout).map_err(|_| Error::new("Invalid health history"))
    };
    let release = CanonValue::parse(&get(
        &format!("repos/{repo}/releases/tags/outreach-control"),
        false,
        false,
    )?)?
    .into_value();
    let release_id = release["id"]
        .as_u64()
        .ok_or_else(|| Error::new("Invalid control release"))?;
    let pages = CanonValue::parse(&get(
        &format!("repos/{repo}/releases/{release_id}/assets?per_page=100"),
        false,
        true,
    )?)?
    .into_value();
    let newest = pages
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_array)
        .flatten()
        .filter(|a| {
            a["name"]
                .as_str()
                .is_some_and(|n| n.starts_with("run-log-") && n.ends_with("-submissions.log"))
        })
        .max_by_key(|a| a["name"].as_str().unwrap_or_default());
    let Some(asset) = newest else {
        return Ok(outreach_core::object([]));
    };
    let id = asset["id"]
        .as_u64()
        .ok_or_else(|| Error::new("Invalid health asset"))?;
    let log = get(&format!("repos/{repo}/releases/assets/{id}"), true, false)?;
    let raw = log
        .lines()
        .rev()
        .find_map(|s| s.strip_prefix("receipts-health "))
        .ok_or_else(|| Error::new("Missing receipt health summary"))?;
    Ok(CanonValue::parse(raw)?.into_value())
}

pub fn request(request: &Value) -> Result<Value> {
    if request["operation"] == "health-history" {
        return health_history(request);
    }
    if request["operation"] != "persist" {
        return submission_sync::request(request);
    }
    let directory = tempfile::tempdir().map_err(|_| Error::new("Cannot stage submission index"))?;
    let mut store = GitStore {
        root: request["root"]
            .as_str()
            .ok_or_else(|| Error::new("Missing data root"))?
            .into(),
        branch: request["branch"]
            .as_str()
            .ok_or_else(|| Error::new("Missing data branch"))?
            .into(),
        index: directory.path().join("index"),
        head: String::new(),
        push_seconds: 0.0,
        base: None,
        prepared: Value::Null,
        non_fast_forward: false,
        parent: String::new(),
    };
    let mut result = match submission_sync::persist(&request["files"], &mut store) {
        Err(error)
            if error
                .to_string()
                .contains("Concurrent submission publication conflict") =>
        {
            outreach_core::object([
                ("committed", false.into()),
                ("reason", "conflict".into()),
                (
                    "error",
                    "Submission publication conflict; reconcile against the current data branch"
                        .into(),
                ),
            ])
        }
        result => result?,
    };
    result["push_seconds"] = outreach_canon::float(store.push_seconds)?;
    Ok(result)
}
