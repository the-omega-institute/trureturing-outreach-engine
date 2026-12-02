use super::*;
use outreach_canon::{SerializeOptions, dumps, sha256};
use outreach_core::mathesis_delivery::SourceFile;
use outreach_core::persistence::Persisted;
use outreach_core::publication::{GitHubReleases, Registration, ReleaseIntent, UploadIntent};
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Asset {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub digest: Option<String>,
}
impl Asset {
    fn parse(value: &Value) -> StageResult<Self> {
        if value["state"] != "uploaded" {
            return Err(error("ValueError", "GitHub asset is not uploaded"));
        }
        let id = identifier(&value["id"])?;
        let name = value["name"]
            .as_str()
            .ok_or_else(|| error("ValueError", "Missing GitHub asset name"))?
            .to_owned();
        let size = value["size"]
            .as_u64()
            .ok_or_else(|| error("ValueError", "Missing GitHub asset size"))?;
        Ok(Self {
            id,
            name,
            size,
            digest: value["digest"].as_str().map(str::to_owned),
        })
    }
    fn verify(&self, name: &str, bytes: &[u8]) -> StageResult<()> {
        self.verify_metadata(name, bytes)?;
        if self.digest.as_deref() != Some(&format!("sha256:{}", sha256(bytes))) {
            return Err(error("ValueError", "Existing immutable asset differs"));
        }
        Ok(())
    }
    fn verify_metadata(&self, name: &str, bytes: &[u8]) -> StageResult<()> {
        if self.name != name || self.size != bytes.len() as u64 {
            return Err(error("ValueError", "Existing immutable asset differs"));
        }
        Ok(())
    }
}
fn identifier(value: &Value) -> StageResult<String> {
    let id = value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_u64().map(|n| n.to_string()));
    id.filter(|v| {
        !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) && v.bytes().any(|b| b != b'0')
    })
    .map(|v| v.trim_start_matches('0').to_owned())
    .ok_or_else(|| error("ValueError", "Invalid GitHub resource ID"))
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}
impl ByteRange {
    fn length(self) -> StageResult<u64> {
        self.end
            .checked_sub(self.start)
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| error("ValueError", "Invalid GitHub asset byte range"))
    }
}

pub struct Releases<T, C, R> {
    github: GitHub<T, C, R>,
    repo: String,
    branch: String,
    repository_id: Option<String>,
}
impl<T: Transport, C: Credentials, R: Runtime> Releases<T, C, R> {
    /// Branch is resolved by the host from OUTREACH_DATA_BRANCH (default main),
    /// matching managed.location. No engine-repo/private-data fallback here.
    pub fn new(
        transport: T,
        credentials: C,
        runtime: R,
        repo: &str,
        branch: &str,
    ) -> StageResult<Self> {
        if branch.is_empty() {
            return Err(error("ValueError", "Missing data branch"));
        }
        Ok(Self {
            github: GitHub::direct(transport, credentials, runtime),
            repo: repository(repo)?,
            branch: branch.into(),
            repository_id: None,
        })
    }
    pub fn into_parts(self) -> (T, C, R) {
        self.github.into_parts()
    }
    fn api(
        &mut self,
        method: &str,
        suffix: &str,
        body: Option<&Value>,
        missing: bool,
    ) -> StageResult<Value> {
        self.github.json(
            method,
            &format!("{}/{suffix}", self.repo),
            body,
            missing,
            "gh api",
        )
    }
    fn tag(&mut self, tag: &str) -> StageResult<Value> {
        self.tag_retry(tag, Retry::Never)
    }
    fn tag_retry(&mut self, tag: &str, retry: Retry) -> StageResult<Value> {
        self.github.json_retry(
            "GET",
            &format!("{}/releases/tags/{}", self.repo, segment(tag)),
            None,
            true,
            "gh api",
            retry,
        )
    }
    /// Do not trust the embedded release.assets window: use the same Link
    /// pagination as gh api --paginate, preserving server order and next query.
    /// The coordinator must hold its exclusive writer lease while reading and
    /// consuming inventories; pages are not an atomic snapshot.
    pub fn assets(&mut self, release_id: &str) -> StageResult<Vec<Value>> {
        self.assets_retry(release_id, Retry::Never)
    }
    fn assets_retry(&mut self, release_id: &str, retry: Retry) -> StageResult<Vec<Value>> {
        let id = identifier(&string(release_id))?;
        let path = format!("{}/releases/{id}/assets", self.repo);
        let mut next = format!("{path}?per_page=100");
        let mut visited = BTreeSet::new();
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        let mut assets = Vec::new();
        loop {
            if !visited.insert(next.clone()) {
                return Err(error("ValueError", "Repeated GitHub pagination link"));
            }
            let response =
                self.github
                    .request("GET", &next, Vec::new(), "", retry, false, None, None)?;
            let response = self.github.checked(response, "gh api")?;
            let batch = decode(&response.body)?;
            let batch = batch
                .as_array()
                .ok_or_else(|| error("ValueError", "Invalid GitHub asset listing"))?;
            for asset in batch {
                let asset = Asset::parse(asset)?;
                if !ids.insert(asset.id) || !names.insert(asset.name) {
                    return Err(error("ValueError", "Duplicate GitHub asset ID or name"));
                }
            }
            assets.extend(batch.iter().cloned());
            match next_page(response.header("link"), &path, &id)? {
                Some((link, repository_id)) => {
                    if let Some(repository_id) = repository_id {
                        if self.repository_id.is_none() {
                            let repo = self.repo.clone();
                            let value = self
                                .github
                                .json_retry("GET", &repo, None, false, "gh api", retry)?;
                            self.repository_id = Some(identifier(&value["id"])?);
                        }
                        if self.repository_id.as_deref() != Some(&repository_id) {
                            return Err(error(
                                "ValueError",
                                "Unexpected GitHub pagination repository",
                            ));
                        }
                    }
                    next = link;
                }
                None => return Ok(assets),
            }
        }
    }
    fn full_release(&mut self, tag: &str) -> StageResult<Value> {
        self.full_release_retry(tag, Retry::Never)
    }
    fn full_release_retry(&mut self, tag: &str, retry: Retry) -> StageResult<Value> {
        let mut release = self.tag_retry(tag, retry)?;
        if !release.is_null() {
            let id = identifier(&release["id"])?;
            release["assets"] = Value::Array(self.assets_retry(&id, retry)?);
        }
        Ok(release)
    }
    fn create_release(
        &mut self,
        tag: &str,
        title: &str,
        notes: &str,
        private: bool,
    ) -> StageResult<Value> {
        let mut body = object([
            ("tag_name", string(tag)),
            ("name", string(title)),
            ("body", string(notes)),
            ("target_commitish", string(&self.branch)),
            ("draft", false.into()),
            ("make_latest", string("false")),
        ]);
        if private {
            body["prerelease"] = true.into();
        }
        let response = self.github.request(
            "POST",
            &format!("{}/releases", self.repo),
            canonical(&body)?.into_bytes(),
            "application/json",
            Retry::Never,
            false,
            None,
            None,
        )?;
        let response = self.github.checked(response, "gh release create")?;
        let release = decode(&response.body)?;
        identifier(&release["id"])?;
        if release["tag_name"] != tag {
            return Err(error(
                "ValueError",
                "GitHub release creation receipt differs",
            ));
        }
        Ok(release)
    }
    fn upload_file(&mut self, tag: &str, file: &SourceFile, immutable: bool) -> StageResult<Asset> {
        asset_name(&file.name)?;
        let release = self.full_release(tag)?;
        self.upload_to_release(&release, file, immutable)
    }
    fn upload_to_release(
        &mut self,
        release: &Value,
        file: &SourceFile,
        immutable: bool,
    ) -> StageResult<Asset> {
        asset_name(&file.name)?;
        let release_id = identifier(&release["id"])?;
        let existing = release["assets"]
            .as_array()
            .and_then(|assets| assets.iter().find(|a| a["name"] == file.name));
        if let Some(existing) = existing
            && immutable
        {
            let asset = Asset::parse(existing)?;
            asset.verify(&file.name, &file.bytes)?;
            return Ok(asset);
        }
        // Publications.upload has no replay/clobber exception. Let GitHub
        // report 422 already_exists; never delete or silently acknowledge it.
        let response = self.github.request(
            "POST",
            &format!(
                "{}/releases/{release_id}/assets?name={}",
                self.repo,
                segment(&file.name)
            ),
            file.bytes.clone(),
            upload_content_type(&file.name),
            Retry::Never,
            true,
            None,
            None,
        )?;
        let response = self.github.checked(response, "gh release upload")?;
        let receipt = Asset::parse(&decode(&response.body)?)?;
        receipt.verify_metadata(&file.name, &file.bytes)?;
        // An accepted POST alone cannot prove that durable bytes match. Read
        // the exact returned handle, not a same-name replacement or listing.
        let readback = Asset::parse(&self.api(
            "GET",
            &format!("releases/assets/{}", receipt.id),
            None,
            false,
        )?)?;
        if readback.id != receipt.id {
            return Err(error("ValueError", "GitHub asset readback handle differs"));
        }
        readback.verify(&file.name, &file.bytes)?;
        Ok(readback)
    }
    fn download_bytes(
        &mut self,
        asset: &Asset,
        range: Option<ByteRange>,
        retry: Retry,
    ) -> StageResult<Vec<u8>> {
        let length = range
            .map(ByteRange::length)
            .transpose()?
            .unwrap_or(asset.size);
        if range.is_some_and(|r| r.end >= asset.size) {
            return Err(error("ValueError", "Asset byte range exceeds its size"));
        }
        let response = self.github.request(
            "GET",
            &format!(
                "{}/releases/assets/{}",
                self.repo,
                identifier(&string(&asset.id))?
            ),
            Vec::new(),
            "application/octet-stream",
            retry,
            false,
            Some(length),
            range,
        )?;
        let response = self.github.checked(response, "gh release download")?;
        if let Some(range) = range {
            let expected = format!("bytes {}-{}/{}", range.start, range.end, asset.size);
            if response.status != 206 || response.header("content-range") != Some(&expected) {
                return Err(error(
                    "ValueError",
                    "GitHub ranged download readback differs",
                ));
            }
        } else if response.status != 200 {
            return Err(error(
                "ValueError",
                "Expected complete GitHub asset download",
            ));
        }
        if response.body.len() as u64 != length {
            return Err(error("ValueError", "GitHub asset download size differs"));
        }
        if range.is_none() {
            asset.verify(&asset.name, &response.body)?;
        }
        Ok(response.body)
    }
    fn named(&mut self, tag: &str, name: &str) -> StageResult<Asset> {
        let release = self.full_release(tag)?;
        let asset = release["assets"]
            .as_array()
            .and_then(|v| v.iter().find(|a| a["name"] == name))
            .ok_or_else(|| error("RuntimeError", "No assets match"))?;
        Asset::parse(asset)
    }
    fn register(&mut self, metadata: &Value) -> StageResult<Value> {
        let endpoint = format!(
            "contents/tables/publications.json?ref={}",
            segment(&self.branch)
        );
        let current = self.api("GET", &endpoint, None, false)?;
        let content = current["content"]
            .as_str()
            .ok_or_else(|| error("ValueError", "Missing GitHub contents"))?;
        let raw = base64_decode(content)?;
        let original = decode(&raw)?;
        let updated = catalog::register(&original, metadata, self.github.runtime.today())?;
        if !outreach_canon::python_eq(&original, &updated) {
            let sha = current["sha"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| error("ValueError", "Missing GitHub contents sha"))?;
            let encoded = dumps(
                &updated,
                SerializeOptions {
                    indent: Some("  "),
                    sort_keys: true,
                    ensure_ascii: false,
                    ..Default::default()
                },
            )? + "\n";
            let body = object([
                (
                    "message",
                    string(format!(
                        "Register reviewed short note {}",
                        metadata["id"].as_str().unwrap_or("")
                    )),
                ),
                ("sha", string(sha)),
                ("branch", string(&self.branch)),
                ("content", string(base64_encode(encoded.as_bytes()))),
            ]);
            // Contents API sha is the concurrency fence. A 409/422 goes back to
            // the core for next-tick reconciliation; never retry this PUT here.
            self.api(
                "PUT",
                "contents/tables/publications.json",
                Some(&body),
                false,
            )?;
        }
        Ok(updated)
    }
}
impl<T: Transport, C: Credentials, R: Runtime> GitHubReleases for Releases<T, C, R> {
    fn register_note(&mut self, intent: Persisted<Registration>) -> StageResult<Value> {
        self.register(&intent.intent().metadata)
    }
    fn release(&mut self, tag: &str) -> StageResult<Value> {
        self.full_release(tag)
    }
    fn create(&mut self, intent: Persisted<ReleaseIntent>) -> StageResult<()> {
        let intent = intent.intent();
        self.create_release(
            &intent.tag,
            &intent.title,
            "Versioned short-note artifacts and publication receipts.",
            false,
        )?;
        Ok(())
    }
    fn upload(&mut self, intent: Persisted<UploadIntent>) -> StageResult<()> {
        self.upload_file(&intent.intent().tag, &intent.intent().file, false)?;
        Ok(())
    }
    fn download(&mut self, tag: &str, name: &str) -> StageResult<SourceFile> {
        let asset = self.named(tag, name)?;
        Ok(SourceFile {
            name: name.into(),
            bytes: self.download_bytes(&asset, None, Retry::Never)?,
        })
    }
}

/// Low-level Release storage for the future fenced ledger writer. These methods
/// do not acknowledge a snapshot or mint Persisted capabilities. The writer
/// must bind pointer publication to its exclusive lease and verify its readback.
/// All inventories and operations that consume them must run under that lease:
/// GitHub's paginated inventory is not an atomic snapshot of concurrent writes.
pub struct CoordinatorReleases<T, C, R> {
    releases: Releases<T, C, R>,
    tag: String,
    private_checked: bool,
}
impl<T: Transport, C: Credentials, R: Runtime> CoordinatorReleases<T, C, R> {
    pub fn new(releases: Releases<T, C, R>, tag: &str) -> Self {
        Self {
            releases,
            tag: tag.into(),
            private_checked: false,
        }
    }
    fn private(&mut self) -> StageResult<()> {
        if !self.private_checked {
            let repo = self.releases.repo.clone();
            let value = self
                .releases
                .github
                .json("GET", &repo, None, false, "gh api")?;
            if value["private"] != true {
                return Err(error(
                    "ValueError",
                    "Private data operations require a private repository",
                ));
            }
            self.releases.repository_id = Some(identifier(&value["id"])?);
            self.private_checked = true;
        }
        Ok(())
    }
    pub fn release(&mut self) -> StageResult<Value> {
        self.private()?;
        self.releases.full_release(&self.tag)
    }
    pub fn lookup_tag(&mut self, tag: &str) -> StageResult<Value> {
        self.private()?;
        self.releases.full_release(tag)
    }
    pub fn ensure(&mut self) -> StageResult<()> {
        self.private()?;
        if self.releases.tag(&self.tag)?.is_null() {
            self.releases.create_release(
                &self.tag,
                "Private Outreach task ledger",
                "{\"schema_version\":1,\"snapshot\":null}",
                true,
            )?;
        }
        Ok(())
    }
    pub fn create_task_release(&mut self, tag: &str) -> StageResult<Value> {
        self.private()?;
        self.releases.create_release(
            tag,
            tag,
            "Private task deliverables; no scientific publication.",
            true,
        )
    }
    pub fn upload(&mut self, file: &SourceFile) -> StageResult<Asset> {
        Ok(self.upload_batch(std::slice::from_ref(file))?.remove(0))
    }
    pub fn upload_batch(&mut self, files: &[SourceFile]) -> StageResult<Vec<Asset>> {
        validate_files(files)?;
        let release = self.release()?;
        self.upload_inventory(release, files)
    }
    pub fn preserve_task(&mut self, tag: &str, file: &SourceFile) -> StageResult<Asset> {
        Ok(self
            .preserve_task_batch(tag, std::slice::from_ref(file))?
            .remove(0))
    }
    pub fn preserve_task_batch(
        &mut self,
        tag: &str,
        files: &[SourceFile],
    ) -> StageResult<Vec<Asset>> {
        validate_files(files)?;
        let mut release = self.lookup_tag(tag)?;
        if release.is_null() {
            release = self.create_task_release(tag)?;
            release["assets"] = Value::Array(vec![]);
        }
        self.upload_inventory(release, files)
    }
    fn upload_inventory(
        &mut self,
        release: Value,
        files: &[SourceFile],
    ) -> StageResult<Vec<Asset>> {
        let mut receipts = Vec::new();
        for file in files {
            // File names are unique within a batch. The original inventory
            // suffices for replay checks under the exclusive writer lease.
            receipts.push(self.releases.upload_to_release(&release, file, true)?);
        }
        Ok(receipts)
    }
    pub fn download(&mut self, name: &str, range: Option<ByteRange>) -> StageResult<Vec<u8>> {
        self.download_task(&self.tag.clone(), name, range)
    }
    pub fn download_task(
        &mut self,
        tag: &str,
        name: &str,
        range: Option<ByteRange>,
    ) -> StageResult<Vec<u8>> {
        self.private()?;
        let release = self.releases.full_release_retry(tag, Retry::Download)?;
        let asset = release["assets"]
            .as_array()
            .and_then(|assets| assets.iter().find(|a| a["name"] == name))
            .ok_or_else(|| error("RuntimeError", "No assets match"))?;
        let asset = Asset::parse(asset)?;
        self.download_from_inventory(&release, &asset, range)
    }
    /// Download the original inventory handle; never retarget a same-name
    /// replacement. The caller's metadata and digest remain the authority.
    pub fn download_asset(
        &mut self,
        asset: &Asset,
        range: Option<ByteRange>,
    ) -> StageResult<Vec<u8>> {
        self.private()?;
        let release = self
            .releases
            .full_release_retry(&self.tag, Retry::Download)?;
        self.download_from_inventory(&release, asset, range)
    }
    fn download_from_inventory(
        &mut self,
        release: &Value,
        asset: &Asset,
        range: Option<ByteRange>,
    ) -> StageResult<Vec<u8>> {
        let current = release["assets"]
            .as_array()
            .and_then(|assets| {
                assets
                    .iter()
                    .find(|a| identifier(&a["id"]).is_ok_and(|id| id == asset.id))
            })
            .ok_or_else(|| error("ValueError", "Original GitHub asset is missing"))?;
        if Asset::parse(current)? != *asset {
            return Err(error(
                "ValueError",
                "Original GitHub asset metadata differs",
            ));
        }
        self.releases.download_bytes(asset, range, Retry::Download)
    }
    /// Caller supplies a verified listing/receipt and its retention decision.
    /// Deletion uses its original immutable ID; name reuse cannot retarget it.
    pub fn delete_disposable(&mut self, asset: &Asset) -> StageResult<()> {
        let id = identifier(&string(&asset.id))?;
        let release = self.release()?;
        let present = release["assets"].as_array().is_some_and(|assets| {
            assets.iter().any(|a| {
                identifier(&a["id"]).is_ok_and(|current| current == id) && a["name"] == asset.name
            })
        });
        if !present || !disposable(&asset.name) {
            return Err(error(
                "ValueError",
                "Asset is not a current disposable control asset",
            ));
        }
        let pointer = decode(
            release["body"]
                .as_str()
                .ok_or_else(|| error("ValueError", "Missing control pointer"))?
                .as_bytes(),
        )?;
        if pointer["schema_version"] != 1
            || !pointer.is_object()
            || !(pointer["snapshot"].is_object() || pointer.get("snapshot") == Some(&Value::Null))
        {
            return Err(error("ValueError", "Invalid control pointer"));
        }
        if !pointer["snapshot"].is_null() {
            let current = pointer["snapshot"]["name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .ok_or_else(|| error("ValueError", "Invalid current snapshot"))?;
            if current == asset.name {
                return Err(error("ValueError", "Cannot delete the current snapshot"));
            }
        }
        self.releases
            .api("DELETE", &format!("releases/assets/{id}"), None, false)?;
        Ok(())
    }
    pub fn pointer(&mut self, pointer: &Value) -> StageResult<()> {
        self.private()?;
        let release = self.releases.tag(&self.tag)?;
        let id = identifier(&release["id"])?;
        let body = canonical(pointer)?;
        let receipt = self.releases.api(
            "PATCH",
            &format!("releases/{id}"),
            Some(&object([("body", string(&body))])),
            false,
        )?;
        if identifier(&receipt["id"])? != id || receipt["body"] != body {
            return Err(error("ValueError", "Control pointer PATCH receipt differs"));
        }
        let readback = self
            .releases
            .api("GET", &format!("releases/{id}"), None, false)?;
        if identifier(&readback["id"])? != id || readback["body"] != body {
            return Err(error("ValueError", "Control pointer readback differs"));
        }
        Ok(())
    }
    /// Existing Pages dispatch: scripts/short_notes/workflow.py:1144-1146.
    /// Acceptance has no workflow-run receipt. Reconcile uncertain responses
    /// through the caller; do not dispatch again as an automatic retry.
    pub fn repository_dispatch(&mut self, repo: &str, event_type: &str) -> StageResult<()> {
        let path = format!("{}/dispatches", repository(repo)?);
        self.releases.github.json(
            "POST",
            &path,
            Some(&object([("event_type", string(event_type))])),
            false,
            "gh api",
        )?;
        Ok(())
    }
    pub fn into_parts(self) -> (T, C, R) {
        self.releases.into_parts()
    }
}

fn asset_name(name: &str) -> StageResult<()> {
    if name.is_empty()
        || name.starts_with('.')
        || name.ends_with('.')
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(error("ValueError", "Invalid GitHub asset name"));
    }
    Ok(())
}
fn validate_files(files: &[SourceFile]) -> StageResult<()> {
    let mut names = BTreeSet::new();
    for file in files {
        asset_name(&file.name)?;
        if !names.insert(&file.name) {
            return Err(error("ValueError", "Duplicate GitHub upload name"));
        }
    }
    Ok(())
}
// managed/control.py:413, including both imported backfill prefixes.
const INPUT_PREFIXES: &[&str] = &[
    "request-",
    "local-result-",
    "submission-review-",
    "review-",
    "decision-",
    "draft-revision-",
    "mathesis-",
    "prompt-requeue-",
    "failed-requeue-",
    "pool-adopt-",
    "pool-clear-check-",
    "task-clear-check-",
    "independent-review-reset-",
    "formalization-backfill-",
    "prior-work-backfill-",
];
fn disposable(name: &str) -> bool {
    ["tick-log-", "run-log-", "state-"]
        .iter()
        .chain(INPUT_PREFIXES)
        .any(|prefix| name.starts_with(prefix))
}

fn next_page(
    link: Option<&str>,
    path: &str,
    release_id: &str,
) -> StageResult<Option<(String, Option<String>)>> {
    let Some(link) = link else {
        return Ok(None);
    };
    let mut next = None;
    for entry in link.split(',') {
        let Some((url, attributes)) = entry.trim().split_once('>') else {
            return Err(error("ValueError", "Invalid GitHub pagination link"));
        };
        let is_next = attributes
            .split(';')
            .any(|a| a.trim() == "rel=\"next\"" || a.trim() == "rel=next");
        if !is_next {
            continue;
        }
        let url = url
            .strip_prefix('<')
            .ok_or_else(|| error("ValueError", "Invalid GitHub pagination URL"))?;
        let (host, tail) = https_parts(url)?;
        let (next_path, query) = tail.split_once('?').unwrap_or((tail, ""));
        let numeric_repository = next_path.strip_prefix("/repositories/").and_then(|p| {
            let (repo, rest) = p.split_once('/')?;
            (rest == format!("releases/{release_id}/assets"))
                .then(|| identifier(&string(repo)).ok())
                .flatten()
        });
        if host != "api.github.com"
            || tail.contains('#')
            || (next_path != format!("/{path}") && numeric_repository.is_none())
            || next.is_some()
        {
            return Err(error("ValueError", "Unexpected GitHub pagination target"));
        }
        next = Some((
            format!(
                "{}{}",
                next_path.trim_start_matches('/'),
                if query.is_empty() {
                    String::new()
                } else {
                    format!("?{query}")
                }
            ),
            numeric_repository,
        ));
    }
    Ok(next)
}

// gh release upload chooses MIME from the filename extension, with an octet
// stream fallback. These are the coordinator/publication artifact families;
// MIME affects the provider's saved content_type, never the digest identity.
fn upload_content_type(name: &str) -> &'static str {
    match name
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .as_deref()
    {
        Some("json") => "application/json",
        Some("pdf") => "application/pdf",
        Some("zip") => "application/zip",
        Some("gz") => "application/gzip",
        Some("txt" | "log") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
