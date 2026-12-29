use super::*;
use outreach_canon::{SerializeOptions, dumps, sha256};
use outreach_core::mathesis_delivery::SourceFile;
use outreach_core::persistence::Persisted;
use outreach_core::publication::{GitHubReleases, Registration, ReleaseIntent, UploadIntent};
use outreach_core::{array, s};
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Asset {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub digest: Option<String>,
}
impl Asset {
    /// Inventory handle for cleanup, including interrupted uploads. This does
    /// not certify uploaded state or complete byte metadata; download and
    /// immutable replay validate those against the current inventory.
    pub fn from_inventory(value: &Value) -> StageResult<Self> {
        let (id, name) = asset_identity(value)?;
        Ok(Self {
            id,
            name,
            size: value["size"].as_u64().unwrap_or(0),
            digest: value["digest"].as_str().map(str::to_owned),
        })
    }
    fn parse(value: &Value) -> StageResult<Self> {
        if value["state"] != "uploaded" {
            return Err(error("ValueError", "GitHub asset is not uploaded"));
        }
        let mut asset = Self::from_inventory(value)?;
        asset.size = value["size"]
            .as_u64()
            .ok_or_else(|| error("ValueError", "Missing GitHub asset size"))?;
        Ok(asset)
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
// Inventories include interrupted uploads (for example state == "starter").
// Only identity is needed for duplicate detection and cleanup; uploaded state,
// size and digest are checked when consuming the selected asset's bytes.
fn asset_identity(value: &Value) -> StageResult<(String, String)> {
    let id = identifier(&value["id"])?;
    let name = value["name"]
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| error("ValueError", "Missing GitHub asset name"))?;
    Ok((id, name.to_owned()))
}
fn named_asset(release: &Value, name: &str) -> StageResult<Asset> {
    let asset = release["assets"]
        .as_array()
        .and_then(|assets| {
            assets
                .iter()
                .find(|asset| asset["name"] == name && asset["state"] == "uploaded")
        })
        .ok_or_else(|| error("RuntimeError", "No uploaded assets match"))?;
    Asset::parse(asset)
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
    read_retry: Retry,
}
impl<T: Transport, C: Credentials, R: Runtime> Releases<T, C, R> {
    pub fn has_unseen_mail_journal(&mut self, known: &BTreeSet<String>) -> StageResult<bool> {
        let release = self.full_release("outreach-control")?;
        for asset in array(&release["assets"]) {
            if s(&asset["name"]).starts_with(outreach_core::send_journal::PREFIX)
                && !known.contains(&outreach_canon::input_identity(asset)?)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// One complete inventory per delivery pass. Receipt bytes are fetched by
    /// original asset ID and verified by their content-addressed name; they
    /// never trigger a second inventory for each letter.
    pub fn journal_receipts(&mut self, known: &BTreeSet<String>) -> StageResult<Vec<Value>> {
        let release = self.full_release("outreach-control")?;
        let mut receipts = vec![];
        for asset in array(&release["assets"]) {
            if !s(&asset["name"]).starts_with(outreach_core::send_journal::PREFIX)
                || known.contains(&outreach_canon::input_identity(asset)?)
            {
                continue;
            }
            let mut observed = object([("name", asset["name"].clone()), ("asset", asset.clone())]);
            let mut downloading = false;
            let result: StageResult<()> = (|| {
                let mut handle = Asset::parse(asset)?;
                if handle.size == 0 || handle.size > outreach_core::send_journal::MAX_RECEIPT as u64
                {
                    return Err(error("ValueError", "Invalid journal asset size"));
                }
                if handle.digest.is_none() {
                    let hash = handle
                        .name
                        .strip_prefix(outreach_core::send_journal::PREFIX)
                        .and_then(|n| n.strip_suffix(".json"))
                        .filter(|h| {
                            h.len() == 64
                                && h.bytes()
                                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                        })
                        .ok_or_else(|| error("ValueError", "Invalid journal asset name"))?;
                    handle.digest = Some(format!("sha256:{hash}"));
                }
                downloading = true;
                let raw = self.download_bytes(&handle, None, Retry::Never)?;
                downloading = false;
                let text = std::str::from_utf8(&raw)
                    .map_err(|_| error("ValueError", "Invalid journal bytes"))?;
                let receipt = outreach_canon::parse(text)?;
                observed["receipt"] = receipt.clone();
                handle.verify_metadata(&handle.name, &raw)?;
                outreach_core::send_journal::verify(&handle.name, &receipt, text)?;
                Ok(())
            })();
            if let Err(e) = result {
                if downloading {
                    return Err(e);
                }
                observed["invalid"] = true.into();
            }
            receipts.push(observed);
        }
        Ok(receipts)
    }
    /// Preserve a core-authorized reading-link request on its task Release.
    pub fn upload_reading_link(
        &mut self,
        permit: Persisted<outreach_core::mathesis_delivery::LinkIntent>,
        tag: &str,
        file: &SourceFile,
    ) -> StageResult<Asset> {
        let request = permit.intent().request()?;
        if tag != format!("short-note-{}", request["id"].as_str().unwrap_or(""))
            || decode(&file.bytes)? != request
            || file.name != format!("request-{}.json", &sha256(&file.bytes)[..24])
        {
            return Err(error(
                "ValueError",
                "Reading-link request differs from its permit",
            ));
        }
        self.upload_file(tag, file, true)
    }
    /// Bind a download to an original inventory handle, including on the
    /// read-only shadow path. Same-name replacement never adopts another ID.
    pub fn download_observed_asset(&mut self, tag: &str, original: &Asset) -> StageResult<Vec<u8>> {
        let current = self.named(tag, &original.name)?;
        if &current != original {
            return Err(error("ValueError", "Original asset handle changed"));
        }
        self.download_bytes(original, None, Retry::ReadOnly)
    }
    /// Task artifacts only. Control-Release writes belong to Checkpoints and
    /// GitHubSnapshots; this facade cannot publish its pointer or snapshots.
    pub fn preserve_task_files(
        &mut self,
        tag: &str,
        files: &[SourceFile],
    ) -> StageResult<Vec<Asset>> {
        if !(tag.starts_with("outreach-input-") || tag.starts_with("outreach-task-")) {
            return Err(error(
                "ValueError",
                "Expected an attachment-input or deliverable task Release",
            ));
        }
        validate_files(files)?;
        let mut release = self.full_release(tag)?;
        if release.is_null() {
            release = self.create_release(
                tag,
                tag,
                "Private task deliverables; no scientific publication.",
                true,
            )?;
            release["assets"] = Value::Array(vec![]);
        }
        files
            .iter()
            .map(|f| self.upload_to_release(&release, f, true))
            .collect()
    }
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
            read_retry: Retry::Never,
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
        self.github.json_retry(
            method,
            &format!("{}/{suffix}", self.repo),
            body,
            missing,
            "gh api",
            if method == "GET" && body.is_none() {
                self.read_retry
            } else {
                Retry::Never
            },
        )
    }
    fn tag(&mut self, tag: &str) -> StageResult<Value> {
        self.tag_retry(tag, self.read_retry)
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
        self.assets_retry(release_id, self.read_retry)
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
                let (id, name) = asset_identity(asset)?;
                if !ids.insert(id) || !names.insert(name) {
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
        self.full_release_retry(tag, self.read_retry)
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
        let release = if immutable {
            self.full_release(tag)?
        } else {
            self.tag(tag)?
        };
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
        // An interrupted same-name upload is deliberately excluded from replay
        // matching. The subsequent upload can reconcile it through GitHub's
        // ordinary already-exists response, while unrelated names continue.
        let existing = release["assets"].as_array().and_then(|assets| {
            assets
                .iter()
                .find(|a| a["name"] == file.name && a["state"] == "uploaded")
        });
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
        named_asset(&release, name)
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
    pub fn new(mut releases: Releases<T, C, R>, tag: &str) -> Self {
        releases.read_retry = Retry::ReadOnly;
        Self {
            releases,
            tag: tag.into(),
            private_checked: false,
        }
    }
    fn private(&mut self) -> StageResult<()> {
        if !self.private_checked {
            let repo = self.releases.repo.clone();
            let value = self.releases.github.json_retry(
                "GET",
                &repo,
                None,
                false,
                "gh api",
                Retry::ReadOnly,
            )?;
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
        Ok(self.download_batch(&[(name, range)])?.remove(0))
    }
    /// Resolve every name under one inventory, then fetch bytes in request order.
    pub fn download_batch(
        &mut self,
        requests: &[(&str, Option<ByteRange>)],
    ) -> StageResult<Vec<Vec<u8>>> {
        self.download_task_batch(&self.tag.clone(), requests)
    }
    pub fn download_task(
        &mut self,
        tag: &str,
        name: &str,
        range: Option<ByteRange>,
    ) -> StageResult<Vec<u8>> {
        Ok(self.download_task_batch(tag, &[(name, range)])?.remove(0))
    }
    pub fn download_task_batch(
        &mut self,
        tag: &str,
        requests: &[(&str, Option<ByteRange>)],
    ) -> StageResult<Vec<Vec<u8>>> {
        if requests.is_empty() {
            return Ok(vec![]);
        }
        self.private()?;
        let release = self.releases.full_release_retry(tag, Retry::ReadOnly)?;
        let assets = requests
            .iter()
            .map(|(name, range)| Ok((named_asset(&release, name)?, *range)))
            .collect::<StageResult<Vec<_>>>()?;
        self.download_inventory(&assets)
    }
    /// Download the original inventory handle; never retarget a same-name
    /// replacement. The caller's metadata and digest remain the authority.
    pub fn download_asset(
        &mut self,
        asset: &Asset,
        range: Option<ByteRange>,
    ) -> StageResult<Vec<u8>> {
        Ok(self.download_assets(&[(asset, range)])?.remove(0))
    }
    pub fn download_assets(
        &mut self,
        requests: &[(&Asset, Option<ByteRange>)],
    ) -> StageResult<Vec<Vec<u8>>> {
        self.download_task_assets(&self.tag.clone(), requests)
    }
    /// Task deliverables use the same original-handle and metadata checks as
    /// ledger assets; a same-name replacement is never a download substitute.
    pub fn download_task_asset(
        &mut self,
        tag: &str,
        asset: &Asset,
        range: Option<ByteRange>,
    ) -> StageResult<Vec<u8>> {
        Ok(self.download_task_assets(tag, &[(asset, range)])?.remove(0))
    }
    pub fn download_task_assets(
        &mut self,
        tag: &str,
        requests: &[(&Asset, Option<ByteRange>)],
    ) -> StageResult<Vec<Vec<u8>>> {
        if requests.is_empty() {
            return Ok(vec![]);
        }
        self.private()?;
        let release = self.releases.full_release_retry(tag, Retry::ReadOnly)?;
        let mut assets = Vec::new();
        for (asset, range) in requests {
            let current = release["assets"]
                .as_array()
                .and_then(|assets| {
                    assets
                        .iter()
                        .find(|a| identifier(&a["id"]).is_ok_and(|id| id == asset.id))
                })
                .ok_or_else(|| error("ValueError", "Original GitHub asset is missing"))?;
            if Asset::parse(current)? != **asset {
                return Err(error(
                    "ValueError",
                    "Original GitHub asset metadata differs",
                ));
            }
            assets.push(((*asset).clone(), *range));
        }
        self.download_inventory(&assets)
    }
    fn download_inventory(
        &mut self,
        assets: &[(Asset, Option<ByteRange>)],
    ) -> StageResult<Vec<Vec<u8>>> {
        assets
            .iter()
            .map(|(asset, range)| self.releases.download_bytes(asset, *range, Retry::ReadOnly))
            .collect()
    }
    /// Caller supplies a verified listing/receipt and its retention decision.
    /// Deletion uses its original immutable ID; name reuse cannot retarget it.
    /// Only ID/name are required, including for an interrupted upload.
    pub fn delete_disposable(&mut self, asset: &Asset) -> StageResult<()> {
        self.delete_disposable_batch(std::slice::from_ref(asset))
    }
    /// Validate the entire batch against one inventory and one control pointer
    /// before deleting by ID. A partial HTTP failure is reconciled by the caller.
    pub fn delete_disposable_batch(&mut self, assets: &[Asset]) -> StageResult<()> {
        if assets.is_empty() {
            return Ok(());
        }
        let ids = assets
            .iter()
            .map(|asset| identifier(&string(&asset.id)))
            .collect::<StageResult<Vec<_>>>()?;
        if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
            return Err(error("ValueError", "Duplicate GitHub deletion handle"));
        }
        let release = self.release()?;
        let pointer = decode(
            release["body"]
                .as_str()
                .ok_or_else(|| error("ValueError", "Missing control pointer"))?
                .as_bytes(),
        )?;
        if outreach_core::cma_journal::assets(&pointer).is_err()
            || !pointer.is_object()
            || !(pointer["snapshot"].is_object() || pointer.get("snapshot") == Some(&Value::Null))
        {
            return Err(error("ValueError", "Invalid control pointer"));
        }
        let mut protected = BTreeSet::new();
        let snapshot_missing = pointer["snapshot"].is_null();
        if !snapshot_missing {
            let current = pointer["snapshot"]["name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .ok_or_else(|| error("ValueError", "Invalid current snapshot"))?;
            protected.insert(current);
        }
        if let Some(history) = pointer.get("run_history") {
            let history = history
                .as_array()
                .ok_or_else(|| error("ValueError", "Invalid snapshot history"))?;
            for snapshot in history {
                let name = snapshot["name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| error("ValueError", "Invalid snapshot history"))?;
                protected.insert(name);
            }
        }
        for (asset, id) in assets.iter().zip(&ids) {
            let present = release["assets"].as_array().is_some_and(|inventory| {
                inventory.iter().any(|a| {
                    identifier(&a["id"]).is_ok_and(|current| current == *id)
                        && a["name"] == asset.name
                })
            });
            if !present || !disposable(&asset.name) {
                return Err(error(
                    "ValueError",
                    "Asset is not a current disposable control asset",
                ));
            }
            if protected.contains(asset.name.as_str())
                || (snapshot_missing && asset.name.starts_with("state-"))
            {
                return Err(error("ValueError", "Cannot delete a protected snapshot"));
            }
        }
        for id in ids {
            self.releases
                .api("DELETE", &format!("releases/assets/{id}"), None, false)?;
        }
        Ok(())
    }
    /// Control-Release pointer write. Crate-private until the cutover routes it
    /// through `Checkpoints` (fence, generation and uncertain-candidate checks);
    /// it must never be composed alongside `outreach-cli::GitHubSnapshots`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "unused until routed through Checkpoints at cutover"
        )
    )]
    pub(crate) fn pointer(&mut self, pointer: &Value) -> StageResult<()> {
        self.private()?;
        let release = self.releases.tag(&self.tag)?;
        let id = identifier(&release["id"])?;
        let body = canonical(pointer)?;
        let path = format!("releases/{id}");
        let payload = object([("body", string(&body))]);
        let mut original = None;
        for delay in RETRY_DELAYS.into_iter().map(Some).chain([None]) {
            let receipt = match self.releases.api("PATCH", &path, Some(&payload), false) {
                Ok(receipt) => receipt,
                Err(failure) => {
                    // These are the same HTTP/network classes used for reads;
                    // decode, deadline and client failures remain single-attempt.
                    let transient = failure.summary["status"]
                        .as_u64()
                        .is_some_and(|status| (500..600).contains(&status))
                        || failure.summary["reason"] == transport::Failure::Network.reason();
                    if !transient {
                        return Err(failure);
                    }
                    original.get_or_insert(failure);
                    let readback = match self.releases.api("GET", &path, None, false) {
                        Ok(value) if identifier(&value["id"]).is_ok_and(|v| v == id) => value,
                        _ => return Err(original.expect("failed pointer PATCH")),
                    };
                    if readback["body"] == body {
                        return Ok(());
                    }
                    if readback["body"] != release["body"] {
                        return Err(original.expect("failed pointer PATCH"));
                    }
                    let Some(delay) = delay else {
                        return Err(original.expect("failed pointer PATCH"));
                    };
                    let delay = self
                        .releases
                        .github
                        .runtime
                        .timeout(Some(Duration::from_secs(delay)))?
                        .unwrap_or(Duration::from_secs(delay));
                    self.releases.github.runtime.sleep(delay)?;
                    continue;
                }
            };
            if identifier(&receipt["id"])? != id || receipt["body"] != body {
                return Err(error("ValueError", "Control pointer PATCH receipt differs"));
            }
            let readback = self.releases.api("GET", &path, None, false)?;
            if identifier(&readback["id"])? != id || readback["body"] != body {
                return Err(error("ValueError", "Control pointer readback differs"));
            }
            return Ok(());
        }
        unreachable!("bounded pointer attempts always return")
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
fn disposable(name: &str) -> bool {
    ["tick-log-", "run-log-", "state-"]
        .iter()
        .any(|prefix| name.starts_with(prefix))
        || (name.ends_with(".json") && INPUT_PREFIXES.iter().any(|prefix| name.starts_with(prefix)))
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
