//! Experimental local segmented checkpoints. No live composition or permit
//! minting: production remains on the existing checkpoint adapter until cutover.
pub mod format;
pub mod restore;
pub mod scan;
pub mod store;

use crate::{Result, writer::ensure};
use format::{
    Index, Pointer, REBASE_INDEX_BYTES, REBASE_LAYERS, REBASE_SEGMENTS, Reference, Root,
    decode_json, encode_diff, object,
};
use outreach_canon::{Value, canonical, sha256};
use scan::{Manifest, diff};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};
use store::Storage;

pub fn load_index(store: &mut impl Storage, root: &Root) -> Result<Index> {
    let bytes = store.read(&root.index.name)?;
    root.index.verify(&bytes)?;
    let index = Index::parse(&bytes)?;
    ensure(
        index.generation == root.generation && index.run == root.run,
        "Index/root identity mismatch",
    )?;
    Ok(index)
}
/// Fresh complete listing (paginated in future remote adapters), checked against
/// every exact reference, followed by byte verification. No index-only commit.
pub fn verify_pointer(store: &mut impl Storage, pointer: &Pointer) -> Result<()> {
    let index = load_index(store, &pointer.current)?;
    let assets = store.list()?;
    for r in std::iter::once(&pointer.current.index).chain(index.closure()) {
        let matching: Vec<_> = assets.iter().filter(|a| a.name == r.name).collect();
        ensure(matching.len() == 1, "Missing/duplicate closure material")?;
        let a = matching[0];
        ensure(
            a.complete && a.bytes == r.bytes && a.digest.as_ref() == Some(&r.sha256),
            "Incomplete/mismatched closure material",
        )?;
        r.verify(&store.read(&r.name)?)?;
    }
    Ok(())
}
#[derive(Clone)]
struct Pending {
    parent: Option<Vec<u8>>,
    candidate: Pointer,
    staged: Vec<Reference>,
}
impl Pending {
    fn value(&self) -> Result<Value> {
        Ok(object([
            ("format", "outreach-ledger-pending-v1".into()),
            (
                "parent",
                self.parent
                    .as_ref()
                    .map(|b| decode_json(b))
                    .transpose()?
                    .unwrap_or(Value::Null),
            ),
            ("candidate", decode_json(&self.candidate.bytes()?)?),
            (
                "staged",
                Value::Array(self.staged.iter().map(Reference::value).collect()),
            ),
        ]))
    }
    fn parse(v: &Value) -> Result<Self> {
        let o = v.as_object().ok_or("Invalid pending")?;
        ensure(
            o.len() == 4
                && ["format", "parent", "candidate", "staged"]
                    .iter()
                    .all(|k| o.contains_key(*k))
                && v["format"] == "outreach-ledger-pending-v1",
            "Unknown pending format",
        )?;
        let parent = if v["parent"].is_null() {
            None
        } else {
            let b = canonical(&v["parent"])?.into_bytes();
            Pointer::parse(&b)?;
            Some(b)
        };
        let candidate = Pointer::parse(canonical(&v["candidate"])?.as_bytes())?;
        let staged = v["staged"]
            .as_array()
            .ok_or("Invalid staged set")?
            .iter()
            .map(|r| {
                Reference::parse(
                    r,
                    r["name"]
                        .as_str()
                        .is_some_and(|s| s.starts_with("ledger-index-")),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let parent_gen = parent
            .as_deref()
            .map(Pointer::parse)
            .transpose()?
            .map_or(0, |p| p.current.generation);
        ensure(
            parent_gen.checked_add(1) == Some(candidate.current.generation),
            "Invalid pending generation",
        )?;
        Ok(Self {
            parent,
            candidate,
            staged,
        })
    }
}
fn spool(directory: &Path, r: &Reference, b: &[u8]) -> Result<()> {
    r.verify(b)?;
    let path = directory.join(&r.name);
    if path.exists() {
        return r.verify(&fs::read(path)?);
    }
    let next = directory.join("spool.next");
    if next.exists() {
        fs::remove_file(&next)?;
    }
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&next)?;
    f.write_all(b)?;
    f.sync_all()?;
    fs::rename(next, path)?;
    File::open(directory)?.sync_all()?;
    Ok(())
}
/// Reconcile original handle. This never invents a new generation. Spool files
/// are local immutable material persisted before the durable pending record.
pub fn reconcile(store: &mut impl Storage, directory: &Path) -> Result<Option<Pointer>> {
    let Some(v) = store.pending()? else {
        return Ok(None);
    };
    let p = Pending::parse(&v)?;
    let candidate = p.candidate.bytes()?;
    let observed = store.pointer()?;
    ensure(
        observed.as_deref() == Some(candidate.as_slice()) || observed == p.parent,
        "Fenced pending candidate",
    )?;
    if observed.as_deref() != Some(candidate.as_slice()) {
        for r in &p.staged {
            let assets = store.list()?;
            let found: Vec<_> = assets.iter().filter(|a| a.name == r.name).collect();
            ensure(found.len() <= 1, "Duplicate asset name")?;
            let valid = found.first().is_some_and(|a| {
                a.complete && a.bytes == r.bytes && a.digest.as_ref() == Some(&r.sha256)
            }) && r.verify(&store.read(&r.name)?).is_ok();
            if !valid {
                // Repair a lost/incomplete upload occupying this address while
                // the same writer lease protects both repair and publication.
                let b = fs::read(directory.join(&r.name))?;
                r.verify(&b)?;
                if !found.is_empty() {
                    store.delete(&r.name)?;
                }
                store.create(&r.name, &b)?;
            }
            r.verify(&store.read(&r.name)?)?;
            store.reuse(&r.name)?;
        }
        // Validate reconstruction before editing any visible pointer.
        let validation = load_index(store, &p.candidate.current)?;
        restore::restore(store, &validation, &directory.join("validation"))?;
        verify_pointer(store, &p.candidate)?;
        // Parent digest is bound into the immutable index as well as CAS.
        let index = load_index(store, &p.candidate.current)?;
        ensure(
            index.parent == sha256(p.parent.as_deref().unwrap_or_default()),
            "Candidate parent mismatch",
        )?;
        store.cas(p.parent.as_deref(), &candidate)?;
    }
    ensure(
        store.pointer()?.as_deref() == Some(candidate.as_slice()),
        "Pointer readback mismatch",
    )?;
    verify_pointer(store, &p.candidate)?;
    // A lost response here is also safe: pointer is already durable and open()
    // reloads it. No external-effect permission is minted by this adapter.
    store.set_pending(None)?;
    Ok(Some(p.candidate))
}

pub struct Checkpoints<S> {
    pub store: S,
    directory: PathBuf,
    pointer: Option<Pointer>,
    index: Option<Index>,
    manifest: Option<Manifest>,
}
impl<S: Storage> Checkpoints<S> {
    pub fn open(mut store: S, directory: &Path) -> Result<Self> {
        fs::create_dir_all(directory)?;
        reconcile(&mut store, directory)?;
        let mut c = Self {
            store,
            directory: directory.canonicalize()?,
            pointer: None,
            index: None,
            manifest: None,
        };
        c.refresh()?;
        Ok(c)
    }
    pub fn manifest(&self) -> Option<&Manifest> {
        self.manifest.as_ref()
    }
    pub fn pointer(&self) -> Option<&Pointer> {
        self.pointer.as_ref()
    }
    fn refresh(&mut self) -> Result<()> {
        let raw = self.store.pointer()?;
        let pointer = raw.as_deref().map(Pointer::parse).transpose()?;
        if pointer == self.pointer {
            return Ok(());
        }
        if let Some(p) = &pointer {
            let index = load_index(&mut self.store, &p.current)?;
            let manifest = restore::restore(&mut self.store, &index, &self.directory)?;
            self.manifest = Some(manifest);
            self.index = Some(index);
        } else {
            self.manifest = None;
            self.index = None;
        }
        self.pointer = pointer;
        Ok(())
    }
    /// Full re-diff sees writes from every connection. Each successful return
    /// binds generation/index/root; core intent/force permits remain elsewhere.
    /// `directory` is a reserved spool/validation workspace. Source connections
    /// must live outside it so atomic validation installs cannot replace a live
    /// writer's inode while that writer still holds its SQLite connection.
    pub fn save(&mut self, db: &mut rusqlite::Connection, run: &str) -> Result<Pointer> {
        ensure(!run.is_empty(), "Missing run identity")?;
        if let Some(path) = db.path().filter(|p| !p.is_empty()) {
            ensure(
                !Path::new(path).canonicalize()?.starts_with(&self.directory),
                "Source database aliases the checkpoint workspace",
            )?;
        }
        reconcile(&mut self.store, &self.directory)?;
        self.refresh()?;
        let mut d = diff(db, self.manifest.as_ref())?;
        if let Some(p) = &self.pointer
            && p.current.run == run
            && self.manifest.as_ref() == Some(&d.manifest)
        {
            verify_pointer(&mut self.store, p)?;
            return Ok(p.clone());
        }
        let parent = self.store.pointer()?;
        ensure(
            parent.as_deref().map(Pointer::parse).transpose()? == self.pointer,
            "Stale checkpoint parent",
        )?;
        let before = if d.reset {
            None
        } else {
            self.manifest.as_ref().map(|m| m.root.clone())
        };
        let (layer, mut assets) = encode_diff(&d, before)?;
        let mut layers = self
            .index
            .as_ref()
            .filter(|_| !d.reset)
            .map(|i| i.layers.clone())
            .unwrap_or_default();
        layers.push(layer);
        let generation = self
            .pointer
            .as_ref()
            .map_or(0, |p| p.current.generation)
            .checked_add(1)
            .ok_or("Generation overflow")?;
        let mut index = Index {
            generation,
            run: run.into(),
            parent: sha256(parent.as_deref().unwrap_or_default()),
            layers,
        };
        if !d.reset
            && (index.layers.len() >= REBASE_LAYERS
                || index.closure().count() >= REBASE_SEGMENTS
                || index.encoded()?.len() >= REBASE_INDEX_BYTES)
        {
            // Freeze a fresh complete snapshot. It may include newer source
            // writes than the first scan; all candidate fields use this scan.
            d = diff(db, None)?;
            let (base, full) = encode_diff(&d, None)?;
            index.layers = vec![base];
            assets = full;
        }
        let bytes = index.bytes()?;
        let reference = Reference::new(&bytes, true);
        assets.push((reference.clone(), bytes));
        let history = self
            .pointer
            .as_ref()
            .map(|p| p.history_for(run))
            .unwrap_or_default();
        let candidate = Pointer {
            current: Root {
                generation,
                run: run.into(),
                index: reference,
            },
            history,
        };
        candidate.bytes()?;
        // Persist frozen material first, then exact handle + complete staged set,
        // then any remote upload. Crashes leave the parent authoritative.
        for (r, b) in &assets {
            spool(&self.directory, r, b)?;
            self.store.boundary("save:spool-synced")?;
        }
        let staged = assets.iter().map(|(r, _)| r.name.clone()).collect();
        let accepted = restore::validate_staged(
            &mut self.store,
            &index,
            &self.directory.join("validation"),
            &self.directory,
            &staged,
        )?;
        ensure(accepted == d.manifest, "Candidate manifest mismatch")?;
        self.store.boundary("save:candidate-validated")?;
        let pending = Pending {
            parent,
            candidate,
            staged: assets.iter().map(|(r, _)| r.clone()).collect(),
        };
        self.store.set_pending(Some(&pending.value()?))?;
        let committed =
            reconcile(&mut self.store, &self.directory)?.ok_or("Missing pending commit")?;
        // Use an independent reconstruction as acceptance, as on fresh open.
        self.refresh()?;
        ensure(
            self.manifest.as_ref() == Some(&d.manifest),
            "Committed manifest mismatch",
        )?;
        Ok(committed)
    }
}

/// Mark all retained closures before any sweep. The durable pending staged set
/// is protected even when its index has not been uploaded. `staged` also covers
/// candidate work before the durable handle, e.g. capacity cleanup during create.
/// Unknown/invalid pointers or missing retained indices fail closed.
/// `now` is a conservative lower bound on actual store time; each asset's age
/// origin includes durable reuse. A future/skewed timestamp delays collection.
pub fn gc(
    store: &mut impl Storage,
    staged: &BTreeSet<String>,
    now: u64,
    timeout_plus_margin: u64,
) -> Result<usize> {
    let original = store.pointer()?;
    let mut marks = staged.clone();
    if let Some(raw) = &original {
        let pointer = Pointer::parse(raw)?;
        for root in std::iter::once(&pointer.current).chain(&pointer.history) {
            let index = load_index(store, root)?;
            marks.insert(root.index.name.clone());
            for r in index.closure() {
                r.verify(&store.read(&r.name)?)?;
                marks.insert(r.name.clone());
            }
        }
    }
    let pending = store.pending()?;
    if let Some(v) = &pending {
        let p = Pending::parse(v)?;
        for r in &p.staged {
            marks.insert(r.name.clone());
        }
        // Reused closure material is already retained through the exact parent.
        // The candidate index may not yet exist; staged names remain protected.
    }
    let assets = store.list()?;
    ensure(
        store.pointer()? == original && store.pending()? == pending,
        "GC fencing changed",
    )?;
    let mut count = 0;
    for asset in assets {
        if !marks.contains(&asset.name)
            && now
                .checked_sub(asset.created)
                .is_some_and(|age| age > timeout_plus_margin)
        {
            store.delete(&asset.name)?;
            count += 1;
        }
    }
    Ok(count)
}
