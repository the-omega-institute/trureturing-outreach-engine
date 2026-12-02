//! Narrow Release storage for package reads and immutable reading-link requests.
//! Uses Python's existing gh CLI, private-data repo, and branch-independent tags.
use crate::{check, credentials::Credentials, error, http, io_error, local::Scratch, matches};
use outreach_canon::Value;
use outreach_core::{
    mathesis_delivery::{LinkIntent, Persisted, SourceFile, StageResult},
    s,
};
use std::{
    io::Read,
    path::PathBuf,
    process::{Command, Stdio},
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
        permit: Persisted<LinkIntent>,
        tag: &str,
        state: &Value,
    ) -> StageResult<()>;
}
pub struct Gh<C> {
    pub repository: String,
    pub credentials: C,
    pub temporary_root: PathBuf,
}
impl<C: Credentials> Gh<C> {
    fn run(&mut self, args: &[&str], missing: bool) -> StageResult<Option<Vec<u8>>> {
        let mut command = Command::new("gh");
        command
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(Stdio::null());
        if let Some(secret) = self.credentials.github()? {
            command.env("GH_TOKEN", secret.expose());
        }
        // Never include argv/stdout/stderr in errors: gh can echo secret headers.
        let output = command.output().map_err(io_error)?;
        if output.status.success() {
            return Ok(Some(output.stdout));
        }
        if missing && String::from_utf8_lossy(&output.stderr).contains("(HTTP 404)") {
            return Ok(None);
        }
        Err(error("RuntimeError", "GitHub operation failed"))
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
        _permit: Persisted<LinkIntent>,
        tag: &str,
        state: &Value,
    ) -> StageResult<()> {
        self.safe(tag, "state.json")?;
        check(
            state["id"]
                .as_str()
                .is_some_and(|id| tag == format!("short-note-{id}")),
            "ValueError",
            "Private release receipt identity mismatch",
        )?;
        let raw = crate::encoded(state)?;
        check(
            raw.len() <= 50000,
            "ValueError",
            "Receipt exceeds the release description size budget",
        )?;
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

/// A descriptor's name/tag/size/hash are all reviewed identity, not hints.
pub(crate) fn source(store: &mut impl ReleaseStore, descriptor: &Value) -> StageResult<SourceFile> {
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
