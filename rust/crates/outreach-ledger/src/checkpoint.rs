//! Fenced snapshot publication. A store must serialize compare+commit with all
//! writers of its pointer (the hosted adapter must use Coordinator concurrency).
use crate::{
    Error, Result,
    writer::{Writer, ensure},
};
use outreach_canon::{Value, canonical, digest, sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

/// Opaque pointer keeps the Python run_history and legacy snapshot names intact.
/// Generation and digest, not just a process-local counter, fence every commit.
#[derive(Clone, Debug, PartialEq)]
pub struct Pointer(Value);
impl Pointer {
    pub fn empty() -> Self {
        Self(object([
            ("schema_version", 1.into()),
            ("snapshot", Value::Null),
        ]))
    }
    pub fn parse(value: Value) -> Result<Self> {
        outreach_model::cma_journal::assets(&value)?;
        if !value["snapshot"].is_null() {
            ensure(
                value["generation"].as_u64().is_some(),
                "Invalid ledger generation",
            )?;
            let hash = value["snapshot"]["sha256"]
                .as_str()
                .ok_or("Invalid snapshot digest")?;
            ensure(valid_digest(hash), "Invalid snapshot digest")?;
            let name = value["snapshot"]["name"]
                .as_str()
                .ok_or("Invalid snapshot name")?;
            ensure(
                Path::new(name).file_name().and_then(|s| s.to_str()) == Some(name)
                    && name != "."
                    && name != "..",
                "Invalid snapshot name",
            )?;
        }
        Ok(Self(value))
    }
    pub fn value(&self) -> &Value {
        &self.0
    }
    pub fn generation(&self) -> u64 {
        self.0["generation"].as_u64().unwrap_or(0)
    }
    pub fn digest(&self) -> Option<&str> {
        self.0["snapshot"]["sha256"].as_str()
    }
    fn name(&self) -> Option<&str> {
        self.0["snapshot"]["name"].as_str()
    }
    fn run(&self) -> Option<&str> {
        self.0["run_id"].as_str()
    }
    fn next(&self, run: &str, name: &str, sha: &str) -> Result<Self> {
        let generation = self
            .generation()
            .checked_add(1)
            .ok_or("Ledger generation out of range")?;
        let mut history = self.0["run_history"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if !self.0["snapshot"].is_null() && self.run() != Some(run) {
            let mut previous = self.0["snapshot"].clone();
            previous["generation"] = self.generation().into();
            previous["run_id"] = self.0["run_id"].clone();
            history.insert(0, previous);
        }
        history.truncate(2);
        Self::parse(object([
            ("schema_version", 1.into()),
            ("generation", generation.into()),
            (
                "snapshot",
                object([("name", name.into()), ("sha256", sha.into())]),
            ),
            ("run_id", run.into()),
            ("run_history", Value::Array(history)),
        ]))
    }
}
/// This is an adapter-side transport boundary, not an alternate permit minter.
/// Upload must be immutable/idempotent by name+SHA and verify provider readback.
/// commit must atomically compare expected generation/digest before replacing
/// the pointer, and verify that the candidate asset has its expected digest.
/// An unlocked read followed by a blind overwrite is invalid.
/// Writes are not retried here. An uncertain commit is reconciled by its exact
/// original candidate on the next save, never by creating another generation.
pub trait SnapshotStore {
    fn pointer(&mut self) -> Result<Pointer>;
    fn read(&mut self, name: &str) -> Result<Vec<u8>>;
    fn upload_retained(&mut self, name: &str, bytes: &[u8]) -> Result<()>;
    fn commit(&mut self, expected: &Pointer, candidate: &Pointer) -> Result<()>;
    fn prune(&mut self, _committed: &Pointer) -> Result<()> {
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct Receipt {
    pub generation: u64,
    pub digest: String,
}
struct Pending {
    base: Pointer,
    candidate: Pointer,
    logical: String,
    version: String,
}
pub struct Checkpoints<S> {
    writer: Writer,
    store: S,
    pointer: Pointer,
    run: String,
    directory: PathBuf,
    last_saved_at: Option<f64>,
    saved_version: Option<String>,
    input_base: String,
    restored: Option<(Receipt, String)>,
    pending: Option<Pending>,
    // Pruning is maintenance after the commit. It cannot invalidate a permit.
    pub prune_failed: bool,
}
impl<S: SnapshotStore> Checkpoints<S> {
    /// Restore only into a new local file. Verify closed snapshot bytes BEFORE
    /// running Tasks' migration, and retain the independently observed input.
    pub fn restore(
        mut store: S,
        directory: &Path,
        run: String,
        summarize: fn(&Value) -> Value,
    ) -> Result<Self> {
        ensure(!run.is_empty(), "Missing coordinator run ID")?;
        fs::create_dir_all(directory)?;
        let path = directory.join("state.sqlite3");
        let pointer = store.pointer()?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let restored = if let Some(name) = pointer.name() {
            let bytes = store.read(name)?;
            ensure(
                Some(sha256(&bytes).as_str()) == pointer.digest(),
                "Control snapshot mismatch",
            )?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            crate::cma_journal::restore(&path, pointer.value(), |name| store.read(name))?;
            let tables = crate::Ledger::open(&path)?.replay_snapshot()?;
            Some((
                Receipt {
                    generation: pointer.generation(),
                    digest: if pointer.value().get("cma_journal").is_some() {
                        digest(pointer.value())?
                    } else {
                        sha256(&bytes)
                    },
                },
                digest(&tables)?,
            ))
        } else {
            None
        };
        drop(file);
        let writer = Writer::open(&path, summarize)?;
        let input_base = digest(&writer.tables()?)?;
        Ok(Self {
            writer,
            store,
            pointer,
            run,
            directory: directory.into(),
            last_saved_at: None,
            saved_version: None,
            input_base,
            restored,
            pending: None,
            prune_failed: false,
        })
    }
    pub fn writer(&self) -> &Writer {
        &self.writer
    }
    pub fn writer_mut(&mut self) -> &mut Writer {
        &mut self.writer
    }
    pub fn restored(&self) -> Option<(Receipt, String)> {
        self.restored.clone()
    }
    pub fn pointer(&self) -> &Pointer {
        &self.pointer
    }
    /// Parity: ordinary saves debounce for 45 seconds; forced saves bypass only
    /// the debounce. Same-run identical bytes add no new generation. Time is an
    /// explicit monotonic observation; no wall clock is read by this adapter.
    pub fn save(&mut self, tables: &Value, force: bool, now: f64) -> Result<Option<Receipt>> {
        self.save_with_clock(tables, force, &mut || now)
    }
    /// The live adapter observes completion time separately, matching Python's
    /// last_saved_at after upload/edit/readback rather than before network I/O.
    pub fn save_with_clock(
        &mut self,
        tables: &Value,
        force: bool,
        clock: &mut impl FnMut() -> f64,
    ) -> Result<Option<Receipt>> {
        let now = clock();
        ensure(now.is_finite(), "Invalid checkpoint time")?;
        let logical = digest(tables)?;
        if self.pending.is_some() {
            // First reconcile a possibly completed effect using its original
            // handle. A newer logical state cannot mint a permit from it.
            self.finish_pending(clock)?;
        }
        let actual = self.writer.tables()?;
        let current = digest(&actual)?;
        if logical != current {
            self.writer.apply(&self.input_base, tables)?;
        }
        self.input_base = digest(&self.writer.tables()?)?;
        // Also catches external Queue connection writes and raw JSON changes.
        let version = self.writer.version()?;
        if self.saved_version.as_ref() == Some(&version) && self.pointer.run() == Some(&self.run) {
            if force {
                ensure(
                    self.store.pointer()? == self.pointer,
                    "Stale ledger generation/digest",
                )?;
            }
            return Ok(None);
        }
        if !force && self.last_saved_at.is_some_and(|last| now - last < 45.0) {
            return Ok(None);
        }
        ensure(
            self.store.pointer()? == self.pointer,
            "Stale ledger generation/digest",
        )?;
        let snapshot = self.writer.snapshot(&self.directory)?;
        if self.pointer.name() == Some(&snapshot.name) && self.pointer.run() == Some(&self.run) {
            fs::remove_file(snapshot.path)?;
            self.saved_version = Some(version);
            self.last_saved_at = Some(clock());
            return Ok(None);
        }
        let candidate = self
            .pointer
            .next(&self.run, &snapshot.name, &snapshot.sha256)?;
        let bytes = fs::read(&snapshot.path)?;
        self.store.upload_retained(&snapshot.name, &bytes)?;
        ensure(
            sha256(&self.store.read(&snapshot.name)?) == snapshot.sha256,
            "Snapshot upload readback mismatch",
        )?;
        self.pending = Some(Pending {
            base: self.pointer.clone(),
            candidate,
            logical,
            version,
        });
        let result = self.finish_pending(clock);
        if result.is_ok() {
            let _ = fs::remove_file(snapshot.path);
        }
        result
    }
    fn finish_pending(&mut self, clock: &mut impl FnMut() -> f64) -> Result<Option<Receipt>> {
        let pending = self.pending.as_ref().ok_or("Missing pending checkpoint")?;
        let observed = self.store.pointer()?;
        if observed != pending.candidate {
            ensure(observed == pending.base, "Stale ledger generation/digest")?;
            self.store.commit(&pending.base, &pending.candidate)?;
        }
        ensure(
            self.store.pointer()? == pending.candidate,
            "Snapshot pointer readback mismatch",
        )?;
        let name = pending.candidate.name().ok_or("Missing saved snapshot")?;
        ensure(
            Some(sha256(&self.store.read(name)?).as_str()) == pending.candidate.digest(),
            "Control snapshot mismatch",
        )?;
        let receipt = Receipt {
            generation: pending.candidate.generation(),
            digest: pending
                .candidate
                .digest()
                .ok_or("Missing saved digest")?
                .into(),
        };
        let logical = pending.logical.clone();
        self.pointer = pending.candidate.clone();
        let saved_version = pending.version.clone();
        self.pending = None;
        self.restored = Some((receipt.clone(), logical));
        self.last_saved_at = Some(clock());
        self.saved_version = Some(saved_version);
        self.prune_failed |= self.store.prune(&self.pointer).is_err();
        Ok(Some(receipt))
    }
    pub fn force(&mut self, tables: &Value, now: f64) -> Result<Receipt> {
        self.force_with_clock(tables, &mut || now)
    }
    pub fn force_with_clock(
        &mut self,
        tables: &Value,
        clock: &mut impl FnMut() -> f64,
    ) -> Result<Receipt> {
        let result = self.save_with_clock(tables, true, clock)?;
        if let Some(receipt) = result {
            return Ok(receipt);
        }
        let (receipt, logical) = self.restored.as_ref().ok_or("No saved snapshot")?;
        ensure(
            *logical == digest(tables)?,
            "Intent snapshot differs from the saved snapshot",
        )?;
        Ok(receipt.clone())
    }
}
fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
fn valid_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Durable local snapshot store, also useful for offline cutover acceptance.
/// Compare+rename is protected by an OS lock held on a stable, separate inode.
/// No SQLite schema extensions and no external service calls are needed.
pub struct DirectoryStore {
    root: PathBuf,
}
impl DirectoryStore {
    pub fn open(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)?;
        Ok(Self {
            root: root.canonicalize()?,
        })
    }
    fn lock(&self) -> Result<File> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.root.join("pointer.lock"))?;
        lock.try_lock()
            .map_err(|_| Error::Snapshot("Ledger pointer writer already active".into()))?;
        Ok(lock)
    }
    fn path(&self, name: &str) -> Result<PathBuf> {
        ensure(
            Path::new(name).file_name().and_then(|s| s.to_str()) == Some(name)
                && name != "."
                && name != "..",
            "Invalid snapshot name",
        )?;
        Ok(self.root.join(name))
    }
}
impl SnapshotStore for DirectoryStore {
    fn pointer(&mut self) -> Result<Pointer> {
        match fs::read_to_string(self.root.join("pointer.json")) {
            Ok(raw) => Pointer::parse(outreach_canon::parse(&raw)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Pointer::empty()),
            Err(e) => Err(e.into()),
        }
    }
    fn read(&mut self, name: &str) -> Result<Vec<u8>> {
        let path = self.path(name)?;
        if outreach_model::cma_journal::asset_hash(name).is_some() {
            crate::cma_journal::read_bounded(File::open(path)?)
        } else {
            Ok(fs::read(path)?)
        }
    }
    fn upload_retained(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        ensure(
            name == format!("state-{}.sqlite3", sha256(bytes)),
            "Snapshot name/digest mismatch",
        )?;
        let path = self.path(name)?;
        let _lock = self.lock()?;
        if path.exists() {
            return ensure(fs::read(path)? == bytes, "Existing immutable asset differs");
        }
        let pending = self.root.join("asset.next");
        if pending.exists() {
            fs::remove_file(&pending)?;
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&pending)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(pending, path)?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
    fn commit(&mut self, expected: &Pointer, candidate: &Pointer) -> Result<()> {
        let _lock = self.lock()?;
        ensure(
            self.pointer()? == *expected,
            "Stale ledger generation/digest",
        )?;
        ensure(
            candidate.generation()
                == expected
                    .generation()
                    .checked_add(1)
                    .ok_or("Ledger generation out of range")?,
            "Invalid next generation",
        )?;
        let name = candidate.name().ok_or("Missing snapshot")?;
        ensure(
            Some(sha256(&self.read(name)?).as_str()) == candidate.digest(),
            "Control snapshot mismatch",
        )?;
        let pending = self.root.join("pointer.next");
        // The stable lock proves this is an interrupted local replacement.
        if pending.exists() {
            fs::remove_file(&pending)?;
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&pending)?;
        file.write_all(canonical(candidate.value())?.as_bytes())?;
        file.sync_all()?;
        fs::rename(pending, self.root.join("pointer.json"))?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}
