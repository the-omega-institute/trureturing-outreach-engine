//! Package extraction mirrors managed/publication.py:339–433. Python is used
//! only for existing local PDF/ZIP validators and ZIP member inspection.
use crate::{check, encoded, error, github::ReleaseStore, http, io_error, local::Scratch, matches};
use outreach_canon::{Value, decode_utf8, parse_unique, sha256};
use outreach_core::{
    array,
    mathesis_delivery::{LinkIntent, Persisted, SourceFile, StageResult},
    object,
    publication::{Package, ShortNoteService},
    s, shortnote_package as selection, string,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    process::{Command, Stdio},
};

pub trait Validators {
    /// Validate metadata, compiled PDF, ZIP safety/CRC/expansion; do not repack.
    /// Return whether the selected archive contains a case-sensitive .lean name.
    fn validate(
        &mut self,
        metadata: &Value,
        pdf: &SourceFile,
        source: &SourceFile,
    ) -> StageResult<bool>;
}
pub struct PythonValidators {
    pub engine_root: PathBuf,
    pub temporary_root: PathBuf,
    pub python: PathBuf,
}
impl Validators for PythonValidators {
    fn validate(
        &mut self,
        metadata: &Value,
        pdf: &SourceFile,
        source: &SourceFile,
    ) -> StageResult<bool> {
        let scratch = Scratch::new(&self.temporary_root)?;
        scratch.write("metadata.json", &encoded(metadata)?)?;
        scratch.write("note.pdf", &pdf.bytes)?;
        scratch.write("source.zip", &source.bytes)?;
        // This is the documented validation boundary, not Python orchestration:
        // no package selection, provider, queue, ledger, or publication calls.
        const VALIDATE: &str = "import sys,zipfile,zlib\nfrom pathlib import Path\nsys.path.insert(0,sys.argv[1])\nfrom scripts.short_notes import workflow as w\np=Path(sys.argv[2])\ntry:\n w.prepare(p/'metadata.json',p/'note.pdf',p/'source.zip',p/'prepared')\n with zipfile.ZipFile(p/'source.zip') as z: lean=any(n.endswith('.lean') for n in z.namelist())\n print('lean' if lean else 'plain')\nexcept (ValueError,TypeError,zipfile.BadZipFile,zlib.error,NotImplementedError,RuntimeError,EOFError) as e:\n sys.stdout.buffer.write(w.encode({'error':str(e)}))\n sys.exit(2)\n";
        let output = Command::new(&self.python)
            .args(["-c", VALIDATE])
            .arg(&self.engine_root)
            .arg(scratch.path())
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .output()
            .map_err(io_error)?;
        if !output.status.success() {
            let result = http::json(&output.stdout).unwrap_or(Value::Null);
            return Err(error(
                "InvalidPackage",
                result["error"]
                    .as_str()
                    .unwrap_or("Scientific PDF/source package validation failed"),
            ));
        }
        check(
            output.stdout == b"lean\n" || output.stdout == b"plain\n",
            "InvalidPackage",
            "Invalid scientific validator result",
        )?;
        Ok(output.stdout == b"lean\n")
    }
}
pub struct Notes<G, V> {
    pub releases: G,
    pub validators: V,
}
fn invalid(ok: bool, reason: &str) -> StageResult<()> {
    check(ok, "InvalidPackage", reason)
}
fn data_error(e: outreach_canon::Error) -> outreach_core::mathesis_delivery::StageError {
    error("InvalidPackage", &e.to_string())
}
fn reviewed_json(raw: &[u8]) -> StageResult<Value> {
    // Path.read_text normalizes universal newlines before reviewed JSON parsing.
    let raw = decode_utf8(raw)
        .map_err(data_error)?
        .replace("\r\n", "\n")
        .replace('\r', "\n");
    parse_unique(&raw).map_err(data_error)
}
impl<G: ReleaseStore, V: Validators> Notes<G, V> {
    fn download(&mut self, row: &Value, name: &str) -> StageResult<SourceFile> {
        invalid(
            matches(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,199}\z", name),
            "Select a safe reviewed artifact name",
        )?;
        let artifacts: Vec<_> = array(&row["data"]["result"]["artifacts"])
            .iter()
            .filter(|a| a["name"] == name)
            .collect();
        invalid(
            artifacts.len() == 1,
            "The package file is not an unambiguous reviewed artifact",
        )?;
        let artifact = artifacts[0];
        invalid(
            artifact["release_tag"] == format!("outreach-task-{}", s(&row["id"])),
            "Preserve the task source identity",
        )?;
        invalid(
            artifact["bytes"]
                .as_u64()
                .is_some_and(|n| n > 0 && n <= crate::mathesis::MAX_FILE as u64),
            "Invalid scientific artifact size",
        )?;
        let file = self.releases.download(s(&artifact["release_tag"]), name)?;
        check(
            file.name == name
                && artifact["bytes"].as_u64() == Some(file.bytes.len() as u64)
                && artifact["sha256"] == sha256(&file.bytes),
            "GateError",
            "The preserved artifact differs from the exact PASS",
        )?;
        Ok(file)
    }
}
impl<G: ReleaseStore, V: Validators> ShortNoteService for Notes<G, V> {
    fn boundary(&mut self, _: &str, _: Vec<Value>) -> StageResult<()> {
        Ok(())
    }
    fn package(&mut self, row: &Value) -> StageResult<Package> {
        let artifacts = &row["data"]["result"]["artifacts"];
        let names: BTreeSet<_> = array(artifacts).iter().map(|a| s(&a["name"])).collect();
        let handoff = names.contains("handoff.json");
        let mut diagnostic = object([]);
        let (metadata, files) = if handoff {
            let manifest = reviewed_json(&self.download(row, "handoff.json")?.bytes)?;
            invalid(manifest.is_object(), "handoff.json must contain an object")?;
            invalid(
                manifest["schema_version"] == "outreach-mathesis-handoff.v1"
                    && manifest["private_correspondence_included"] == false,
                "Select a scientific-only handoff",
            )?;
            (
                manifest["source_note"].clone(),
                Some(manifest["files"].clone()),
            )
        } else if selection::uses_legacy_metadata(&row["data"]["result"])? {
            let metadata = reviewed_json(&self.download(row, "metadata.json")?.bytes)?;
            let (metadata, dropped) =
                selection::reviewed_metadata(&metadata).map_err(data_error)?;
            if !array(&dropped).is_empty() {
                diagnostic["dropped_metadata_keys"] = dropped;
            }
            (metadata, None)
        } else {
            let manifests: Vec<_> = names
                .iter()
                .filter(|n| matches(r"\Anote-v[1-9][0-9]*\.json\z", n))
                .collect();
            invalid(
                manifests.len() == 1,
                "Select exactly one reviewed note revision",
            )?;
            let name = manifests[0];
            let manifest = reviewed_json(&self.download(row, name)?.bytes)?;
            invalid(
                manifest.is_object(),
                &format!("{name} must contain an object"),
            )?;
            invalid(
                manifest["schema_version"] == "short-note.v1",
                "Invalid reviewed note manifest",
            )?;
            invalid(
                manifest.get("metadata").is_some() && manifest.get("files").is_some(),
                &format!("{name} must include metadata and files"),
            )?;
            invalid(
                manifest["files"].is_object(),
                &format!("{name} files must contain a member/hash object"),
            )?;
            (
                manifest["metadata"].clone(),
                Some(manifest["files"].clone()),
            )
        };
        selection::validate_metadata(&metadata).map_err(data_error)?;
        let revision = outreach_core::py_str(&metadata["revision"]);
        let (pdf_name, source_name) = if handoff {
            selection::handoff_pair(artifacts, files.as_ref().unwrap_or(&Value::Null))
                .map_err(data_error)?
        } else if files.is_none() {
            let pdfs: Vec<_> = array(artifacts)
                .iter()
                .filter(|a| a["role"] == "note-pdf")
                .map(|a| s(&a["name"]))
                .collect();
            let archives: Vec<_> = array(artifacts)
                .iter()
                .filter(|a| a["role"] == "source-archive")
                .map(|a| s(&a["name"]))
                .collect();
            let sources: Vec<_> = archives
                .iter()
                .filter(|name| name.ends_with(".zip"))
                .collect();
            check(
                !(row["kind"] == "shortnote"
                    && pdfs.len() == 1
                    && archives.len() == 1
                    && pdfs[0].ends_with(".pdf")
                    && sources.is_empty()),
                "GateError",
                "Await the reviewed PDF/source ZIP package",
            )?;
            invalid(
                pdfs.len() == 1 && sources.len() == 1,
                "Await the reviewed PDF/source ZIP package",
            )?;
            (pdfs[0].into(), (*sources[0]).into())
        } else {
            let (pdf, source) = (
                format!("note-v{revision}.pdf"),
                format!("source-v{revision}.zip"),
            );
            let keys: BTreeSet<_> = files
                .as_ref()
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(k, _)| k.as_str())
                .collect();
            invalid(
                keys == BTreeSet::from([pdf.as_str(), source.as_str()]),
                "Await the canonical reviewed PDF/source ZIP package",
            )?;
            (pdf, source)
        };
        let mut selected = vec![];
        for name in [&pdf_name, &source_name] {
            if let Some(n) = name
                .strip_prefix("note-v")
                .and_then(|n| n.strip_suffix(".pdf"))
                .or_else(|| {
                    name.strip_prefix("source-v")
                        .and_then(|n| n.strip_suffix(".zip"))
                })
                .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            {
                invalid(
                    n.trim_start_matches('0') == revision,
                    &format!("{name} does not match metadata revision {revision}"),
                )?;
            }
            let file = self.download(row, name)?;
            if let Some(files) = &files {
                invalid(
                    files[name] == sha256(&file.bytes),
                    &format!(
                        "The {} package differs: sha256 mismatch for member {name}",
                        if handoff { "handoff" } else { "reviewed note" }
                    ),
                )?;
            }
            selected.push(file);
        }
        let has_lean = self
            .validators
            .validate(&metadata, &selected[0], &selected[1])?
            || matches(r"\.lean(?:$|[?#])", s(&metadata["evidence_url"]));
        let mut prepared = BTreeMap::new();
        let mut hashes = object([]);
        for (name, file) in [
            (format!("note-v{revision}.pdf"), selected.remove(0)),
            (format!("source-v{revision}.zip"), selected.remove(0)),
        ] {
            hashes[&name] = string(sha256(&file.bytes));
            prepared.insert(
                name.clone(),
                SourceFile {
                    name,
                    bytes: file.bytes,
                },
            );
        }
        let manifest = object([
            ("schema_version", string("short-note.v1")),
            ("metadata", metadata.clone()),
            ("files", hashes),
        ]);
        let name = format!("note-v{revision}.json");
        prepared.insert(
            name.clone(),
            SourceFile {
                name,
                bytes: encoded(&manifest)?,
            },
        );
        Ok(Package {
            metadata,
            files: prepared,
            source: source_name,
            has_lean,
            diagnostic,
        })
    }
}

fn catalog_note<'a>(catalog: &'a Value, id: &str, active: bool) -> StageResult<&'a Value> {
    let note = array(&catalog["notes"])
        .iter()
        .find(|n| n["id"] == id)
        .ok_or_else(|| {
            error(
                "ValueError",
                "Register this stable note ID in the publication catalog first",
            )
        })?;
    check(
        !active || note["paused"] != true,
        "ValueError",
        "This note is paused in the publication catalog",
    )?;
    Ok(note)
}
fn check_links(note: &Value, metadata: &Value) -> StageResult<()> {
    let problems = |value: &Value| {
        array(value)
            .iter()
            .map(|v| s(v).to_owned())
            .collect::<BTreeSet<_>>()
    };
    check(
        note["id"] == metadata["id"]
            && (problems(&note["problem_ids"]) == problems(&metadata["problem_ids"])
                || note.get("next_problem_ids").is_some()
                    && problems(&note["next_problem_ids"]) == problems(&metadata["problem_ids"])),
        "ValueError",
        "Note and catalog must have the same explicit result mapping",
    )
}
/// managed/pre_reviewed.py:296–314 and scripts/short_notes/service.py:344–372.
pub fn queue_public_link(
    store: &mut impl ReleaseStore,
    catalog: &Value,
    permit: Persisted<LinkIntent>,
) -> StageResult<Value> {
    let envelope = &permit.intent().envelope;
    let source = s(&envelope["source"]["name"]);
    let revision = source
        .strip_prefix("source-v")
        .and_then(|n| n.strip_suffix(".zip"))
        .filter(|n| matches(r"\A[1-9][0-9]*\z", n))
        .and_then(|n| n.parse::<u64>().ok());
    check(
        revision.is_some()
            && envelope["pdf"]["name"] == format!("note-v{}.pdf", revision.unwrap_or(0)),
        "GateError",
        "Select the canonical reviewed note revision for its public reading link",
    )?;
    let revision = revision.unwrap_or(0);
    let id = s(&envelope["metadata"]["work_id"]);
    collection_version(&permit.intent().receipt, id)?;
    let note = catalog_note(catalog, id, true)?;
    let request = object([
        ("schema_version", string("short-note-request.v1")),
        ("id", string(id)),
        ("action", string("link-mathesis")),
        ("revision", Value::from(revision)),
        ("receipt", permit.intent().receipt.clone()),
    ]);
    let tag = format!("short-note-{id}");
    let release = store.release(&tag)?;
    check(
        !release.is_null(),
        "ValueError",
        "Stage the note before enqueuing delivery",
    )?;
    check(
        [
            format!("note-v{revision}.json"),
            format!("note-v{revision}.pdf"),
            format!("source-v{revision}.zip"),
        ]
        .iter()
        .all(|n| array(&release["assets"]).iter().any(|a| a["name"] == *n)),
        "ValueError",
        "The selected note revision has not finished staging",
    )?;
    let package = http::json(
        &store
            .download(&tag, &format!("note-v{revision}.json"))?
            .bytes,
    )?;
    selection::validate_metadata(&package["metadata"])?;
    check_links(note, &package["metadata"])?;
    check(
        package["metadata"]["revision"] == revision,
        "ValueError",
        "Staged manifest revision differs from the request",
    )?;
    let bytes = encoded(&request)?;
    let name = format!("request-{}.json", &sha256(&bytes)[..24]);
    if array(&release["assets"]).iter().any(|a| a["name"] == name) {
        check(
            http::json(&store.download(&tag, &name)?.bytes)? == request,
            "ValueError",
            "Immutable request content differs",
        )?;
    } else {
        store.upload_link(
            permit,
            &tag,
            SourceFile {
                name: name.clone(),
                bytes,
            },
        )?;
    }
    check(
        http::json(&store.download(&tag, &name)?.bytes)? == request,
        "GateError",
        "Mathesis reading-link request readback differs",
    )?;
    Ok(object([
        ("phase", string("queued")),
        ("request", string(name)),
        ("revision", Value::from(revision)),
    ]))
}

fn collection_version(receipt: &Value, id: &str) -> StageResult<u64> {
    let version = receipt["version"]
        .as_u64()
        .filter(|n| *n > 0 && *n <= u32::MAX as u64);
    check(
        receipt["schema"] == "mathesis.pre-reviewed-receipt.v1"
            && receipt["status"] == "collected"
            && receipt["work_id"] == id
            && matches(r"\A[a-z0-9]+(?:-[a-z0-9]+)*\z", id)
            && version.is_some()
            && receipt["public_path"] == format!("/papers/{id}?version={}", version.unwrap_or(0))
            && ["pdf_sha256", "source_sha256"]
                .iter()
                .all(|k| matches(r"\A[0-9a-f]{64}\z", s(&receipt[k]))),
        "ValueError",
        "Mathesis collection receipt does not identify this public note version",
    )?;
    Ok(version.unwrap_or(0))
}

/// Public read transport for record_mathesis: service.py:536–543 intentionally
/// uses its own user agent, 30s timeout and public (credential-free) reads.
pub struct PublicMathesis<T> {
    pub transport: T,
    pub base: String,
}
impl<T: http::Transport> PublicMathesis<T> {
    fn fetch(&mut self, path: &str) -> StageResult<Vec<u8>> {
        check(
            self.base.starts_with("https://") && path.starts_with("/api/v1/collected-papers/"),
            "ValueError",
            "Use the public Mathesis collection endpoint",
        )?;
        let response = self.transport.send(http::Request {
            url: self.base.clone() + path,
            method: "GET",
            headers: BTreeMap::from([("User-Agent".into(), "trureturing-outreach/1.0".into())]),
            body: None,
            timeout_seconds: 30,
            follow_redirects: true,
            read_limit: Some(crate::mathesis::MAX_FILE),
        })?;
        let raw = http::success(response, None)?;
        check(
            !raw.is_empty() && raw.len() <= crate::mathesis::MAX_FILE,
            "ValueError",
            "Invalid or oversized Mathesis public response",
        )?;
        Ok(raw)
    }
}
fn same_authors(expected: &Value, observed: &Value) -> bool {
    fn normalized(author: &Value) -> Value {
        let mut author = author.clone();
        if author.is_object() {
            let name = s(&author["name"]);
            let name = name
                .split_once(',')
                .map_or_else(|| name.to_owned(), |(f, g)| format!("{g} {f}"));
            author["name"] = string(outreach_core::casefold(
                &name.split_whitespace().collect::<Vec<_>>().join(" "),
            ));
        }
        author
    }
    observed.is_array()
        && array(expected).len() == array(observed).len()
        && array(expected)
            .iter()
            .zip(array(observed))
            .all(|(a, b)| b["name"].is_string() && normalized(a) == normalized(b))
}

/// service.py:546–609. A supplied single-use reading-link permit fences the
/// Release-body write; verify public bibliography and BOTH files before saving.
/// Zenodo records/DOIs in the same receipt are preserved without issuing deposits.
pub fn record_mathesis(
    store: &mut impl ReleaseStore,
    catalog: &Value,
    public: &mut PublicMathesis<impl http::Transport>,
    permit: Persisted<LinkIntent>,
) -> StageResult<Value> {
    let receipt = &permit.intent().receipt;
    let envelope = &permit.intent().envelope;
    let id = s(&envelope["metadata"]["work_id"]);
    let collected = receipt["schema"] == "mathesis.pre-reviewed-receipt.v1";
    let version = if collected {
        collection_version(receipt, id)?
    } else {
        0
    };
    let selected = s(&envelope["source"]["name"])
        .strip_prefix("source-v")
        .and_then(|v| v.strip_suffix(".zip"))
        .and_then(|n| n.parse::<u64>().ok());
    let (revision, record, path) = if collected {
        (
            selected.unwrap_or(version),
            id.to_owned(),
            s(&receipt["public_path"]).to_owned(),
        )
    } else {
        check(
            receipt["schema"] == "mathesis.manuscript-receipt.v1"
                && receipt["producer"] == "trureturing-outreach"
                && receipt["work_id"] == id,
            "ValueError",
            "Mathesis receipt does not identify this Outreach note",
        )?;
        check(
            receipt["publication"]["public"] == true
                && receipt["publication"]["version"] == receipt["version"],
            "ValueError",
            "Mathesis has not returned a public publication for this version",
        )?;
        let revision = s(&receipt["upstream_version"])
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0 && n.to_string() == s(&receipt["upstream_version"]));
        check(
            revision.is_some() && selected.is_none_or(|n| Some(n) == revision),
            "ValueError",
            "Mathesis upstream revision must identify an immutable note",
        )?;
        let record = s(&receipt["publication"]["record"]).to_owned();
        (
            revision.unwrap_or(0),
            record.clone(),
            format!("/papers/{record}"),
        )
    };
    check(
        revision > 0,
        "ValueError",
        "Select the exact immutable Outreach note revision",
    )?;
    let note = catalog_note(catalog, id, false)?;
    let tag = format!("short-note-{id}");
    let package = http::json(
        &store
            .download(&tag, &format!("note-v{revision}.json"))?
            .bytes,
    )?;
    let meta = &package["metadata"];
    selection::validate_metadata(meta)?;
    check_links(note, meta)?;
    check(
        meta["revision"] == revision
            && package["files"][format!("source-v{revision}.zip")] == receipt["source_sha256"],
        "ValueError",
        "Mathesis did not publish the staged note source",
    )?;
    if collected {
        check(
            package["files"][format!("note-v{revision}.pdf")] == receipt["pdf_sha256"],
            "ValueError",
            "Mathesis did not publish the staged note PDF",
        )?;
        let endpoint = format!("/api/v1/collected-papers/{id}");
        let paper = http::json(&public.fetch(&format!("{endpoint}?version={version}"))?)?;
        check(
            paper.is_object()
                && paper["id"] == id
                && paper["revision"].as_str() == Some(version.to_string().as_str())
                && paper["title"] == meta["title"]
                && paper["abstract"] == meta["abstract"]
                && same_authors(&meta["creators"], &paper["authors"])
                && paper["license"] == "CC-BY-4.0",
            "ValueError",
            "Mathesis public bibliography differs from the staged note",
        )?;
        for kind in ["pdf", "source"] {
            let file = format!("{endpoint}/files/{kind}?version={version}");
            check(
                paper[kind]["url"] == file
                    && sha256(&public.fetch(&file)?) == receipt[format!("{kind}_sha256")],
                "ValueError",
                "Mathesis public files differ from the staged note",
            )?;
        }
    }
    let mut result = object([
        ("revision", Value::from(revision)),
        ("source_sha256", receipt["source_sha256"].clone()),
        ("record", string(record)),
        ("url", string(public.base.clone() + &path)),
    ]);
    // Public URL validation is part of existing Python metadata validation.
    check(
        if collected {
            path == format!("/papers/{id}?version={version}")
        } else {
            matches(r"\A/papers/WP-[0-9]{4}-[0-9]{4,}\z", &path)
        },
        "ValueError",
        "Use a public Mathesis paper page, never a private submission",
    )?;
    if collected {
        result["channel"] = string("collection");
        result["mathesis_version"] = version.into();
        result["pdf_sha256"] = receipt["pdf_sha256"].clone();
    }
    let release = store.release(&tag)?;
    check(
        !release.is_null(),
        "ValueError",
        "Missing private note release",
    )?;
    let body = s(&release["body"]).trim();
    let mut state = if body == "Versioned short-note artifacts and publication receipts." {
        object([
            ("schema_version", string("short-note-state.v1")),
            ("id", string(id)),
            ("zenodo_api", string("https://zenodo.org/api")),
            ("versions", object([])),
            ("preferred", string("note")),
        ])
    } else {
        http::json(body.as_bytes())?
    };
    check(
        state.is_object()
            && state["schema_version"] == "short-note-state.v1"
            && state["id"] == id
            && state["versions"].is_object(),
        "ValueError",
        "Private release receipt identity mismatch",
    )?;
    check(
        state["mathesis_publication"]["revision"]
            .as_u64()
            .unwrap_or(0)
            <= revision,
        "ValueError",
        "Do not replace a newer public Mathesis note with an older receipt",
    )?;
    check(
        !(collected
            && state["mathesis_publication"]["revision"] == revision
            && state["mathesis_publication"]["mathesis_version"]
                .as_u64()
                .unwrap_or(0)
                > version),
        "ValueError",
        "Do not replace a newer Mathesis collection version with an older receipt",
    )?;
    state["mathesis_publication"] = result.clone();
    store.save_link_receipt(permit, &tag, &state)?;
    Ok(result)
}
