//! Experimental local segmented checkpoints. No live composition or permit
//! minting: production remains on the existing checkpoint adapter until cutover.
mod codec;
pub mod format;
mod material;
pub mod mock_transport;
pub mod restore;
pub mod routing;
pub mod scan;
pub mod spool;
pub mod store;

use crate::{Result, writer::ensure};
use format::{Index, Pointer, Reference, Root, decode_json, object};
use outreach_canon::{Value, canonical, sha256};
use scan::Manifest;
use spool::{Capture, Options};
use std::{
    collections::BTreeSet,
    fs,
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
/// Fresh complete listing checked against the byte-verified index. Reused
/// immutable segments rely on recorded digest/length metadata between audits;
/// new staged uploads are always read back in full by reconcile.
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
    }
    Ok(())
}
#[derive(Clone)]
struct Pending {
    parent: Option<Vec<u8>>,
    candidate: Pointer,
    staged: Vec<Reference>,
    options: Options,
}
impl Pending {
    fn value(&self) -> Result<Value> {
        Ok(object([
            ("format", "outreach-ledger-pending-v2".into()),
            ("admission", self.options.admission().value()),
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
            o.len() == 5
                && ["format", "parent", "candidate", "staged", "admission"]
                    .iter()
                    .all(|k| o.contains_key(*k))
                && v["format"] == "outreach-ledger-pending-v2",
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
        let options = format::Admission::parse(&v["admission"])?.options();
        Ok(Self {
            parent,
            candidate,
            staged,
            options,
        })
    }
}
fn load_pending_index(store: &mut impl Storage, p: &Pending, directory: &Path) -> Result<Index> {
    let root = &p.candidate.current;
    let bytes =
        if let Some(b) = material::local_read(&directory.join(&root.index.name), &root.index)? {
            b
        } else {
            store.read(&root.index.name)?
        };
    root.index.verify(&bytes)?;
    let index = Index::parse(&bytes)?;
    ensure(
        index.run == root.run && index.generation == root.generation,
        "Index/root identity mismatch",
    )?;
    Ok(index)
}
fn retained_material(store: &mut impl Storage, pointer: &Pointer) -> Result<Vec<Reference>> {
    let mut refs = Vec::new();
    for root in std::iter::once(&pointer.current).chain(&pointer.history) {
        let index = load_index(store, root)?;
        refs.extend(index.closure().cloned());
        refs.push(root.index.clone());
    }
    refs.sort_by(|a, b| a.name.cmp(&b.name));
    for pair in refs.windows(2) {
        ensure(
            pair[0].name != pair[1].name || pair[0] == pair[1],
            "Inconsistent retained reference",
        )?;
    }
    refs.dedup();
    Ok(refs)
}
fn audit_pointer(
    store: &mut impl Storage,
    pointer: &Pointer,
    directory: &Path,
    verified: &BTreeSet<String>,
) -> Result<()> {
    let mut refs = retained_material(store, pointer)?;
    // Index bytes are read on every verification, independently of the audit.
    refs.retain(|r| r.name.starts_with("ledger-segment-"));
    material::audit(store, &refs, directory, verified)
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
    // Reused references must come verbatim from the byte-verified parent index.
    let index = load_pending_index(store, &p, directory)?;
    ensure(
        index.admission == p.options.admission(),
        "Pending/index admission mismatch",
    )?;
    let parent_index = p
        .parent
        .as_deref()
        .map(Pointer::parse)
        .transpose()?
        .map(|parent| load_index(store, &parent.current))
        .transpose()?;
    for r in index.closure().filter(|r| !p.staged.contains(r)) {
        ensure(
            parent_index
                .as_ref()
                .is_some_and(|i| i.closure().any(|old| old == r)),
            "Unproven reused reference",
        )?;
    }
    if observed.as_deref() != Some(candidate.as_slice()) {
        // Pin one complete inventory for this immutable upload batch. Readback
        // verifies every upload; a separate fresh inventory fences the commit.
        let assets = store.list()?;
        for r in &p.staged {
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
                r.verify(&store.read(&r.name)?)?;
            }
            store.reuse(&r.name)?;
        }
        // Validate reconstruction before editing any visible pointer.
        let validation = load_index(store, &p.candidate.current)?;
        restore::restore_cached(
            store,
            &validation,
            &directory.join("validation"),
            &directory.join("cache"),
            &p.options,
        )?;
        verify_pointer(store, &p.candidate)?;
        // Parent digest is bound into the immutable index as well as CAS.
        let index = load_index(store, &p.candidate.current)?;
        ensure(
            index.parent == sha256(p.parent.as_deref().unwrap_or_default()),
            "Candidate parent mismatch",
        )?;
        store.boundary("save:before-cas")?;
        store.cas(p.parent.as_deref(), &candidate)?;
        store.boundary("save:after-cas")?;
    } else {
        // A restart after an uncertain CAS must still check the new material
        // in full, even if a valid local validation cache survived the crash.
        for r in &p.staged {
            r.verify(&store.read(&r.name)?)?;
        }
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
    options: Options,
    utilisation: Option<spool::Utilisation>,
    verified: BTreeSet<String>,
}
impl<S: Storage> Checkpoints<S> {
    pub fn open(store: S, directory: &Path) -> Result<Self> {
        Self::open_with_options(store, directory, Options::default())
    }
    pub fn open_with_options(mut store: S, directory: &Path, options: Options) -> Result<Self> {
        fs::create_dir_all(directory)?;
        let mut verified = BTreeSet::new();
        reconcile(
            &mut material::TrackingStore {
                inner: &mut store,
                verified: &mut verified,
            },
            directory,
        )?;
        let mut c = Self {
            store,
            directory: directory.canonicalize()?,
            pointer: None,
            index: None,
            manifest: None,
            options,
            utilisation: None,
            verified,
        };
        c.refresh()?;
        Ok(c)
    }
    pub fn utilisation(&self) -> Option<&spool::Utilisation> {
        self.utilisation.as_ref()
    }
    pub fn manifest(&self) -> Option<&Manifest> {
        self.manifest.as_ref()
    }
    pub fn pointer(&self) -> Option<&Pointer> {
        self.pointer.as_ref()
    }
    /// Delete at most 256 obsolete material files per save, across all three
    /// local material directories. Root and pending references are always pinned.
    fn prune_workspace(&mut self) -> Result<()> {
        let mut keep = BTreeSet::new();
        if let Some(p) = &self.pointer {
            keep.extend(
                retained_material(&mut self.store, p)?
                    .into_iter()
                    .map(|r| r.name),
            );
        }
        if let Some(v) = self.store.pending()? {
            keep.extend(Pending::parse(&v)?.staged.into_iter().map(|r| r.name));
        }
        let mut removed = 0;
        for directory in [
            self.directory.clone(),
            self.directory.join("cache"),
            self.directory.join("validation/cache"),
        ] {
            if !directory.exists() {
                continue;
            }
            for entry in fs::read_dir(&directory)? {
                let entry = entry?;
                let name = entry.file_name().to_string_lossy().into_owned();
                if removed < 256
                    && (name.starts_with("ledger-segment-") || name.starts_with("ledger-index-"))
                    && !keep.contains(&name)
                    && entry.file_type()?.is_file()
                {
                    fs::remove_file(entry.path())?;
                    removed += 1;
                }
            }
        }
        Ok(())
    }
    fn refresh(&mut self) -> Result<()> {
        let raw = self.store.pointer()?;
        let pointer = raw.as_deref().map(Pointer::parse).transpose()?;
        if pointer == self.pointer && (pointer.is_none() || self.manifest.is_some()) {
            return Ok(());
        }
        if let Some(p) = &pointer {
            let index = load_index(&mut self.store, &p.current)?;
            let manifest = restore::restore_with_options(
                &mut material::TrackingStore {
                    inner: &mut self.store,
                    verified: &mut self.verified,
                },
                &index,
                &self.directory,
                &self.options,
            )?;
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
        reconcile(
            &mut material::TrackingStore {
                inner: &mut self.store,
                verified: &mut self.verified,
            },
            &self.directory,
        )?;
        self.refresh()?;
        if let Some(p) = &self.pointer {
            // Audit the entire retained parent set before there is a durable
            // retry obligation. A failed audit cannot wedge open/reconcile.
            audit_pointer(&mut self.store, p, &self.directory, &self.verified)?;
            self.verified.clear();
            verify_pointer(&mut self.store, p)?;
        }
        self.prune_workspace()?;
        let mut capture = Capture::new(db, &self.directory, &self.options)?;
        self.utilisation = Some(capture.utilisation.clone());
        if let Some(p) = &self.pointer
            && p.current.run == run
            && self.manifest.as_ref() == Some(&capture.manifest)
        {
            if let Some(index) = &self.index {
                self.utilisation
                    .as_mut()
                    .ok_or("Missing utilisation")?
                    .record_index(index)?;
            }
            return Ok(p.clone());
        }
        let parent = self.store.pointer()?;
        ensure(
            parent.as_deref().map(Pointer::parse).transpose()? == self.pointer,
            "Stale checkpoint parent",
        )?;
        let generation = self
            .pointer
            .as_ref()
            .map_or(0, |p| p.current.generation)
            .checked_add(1)
            .ok_or("Generation overflow")?;
        let (partitions, mut assets) = capture.build(
            &mut self.store,
            self.index.as_ref(),
            &self.directory,
            &self.options.extra_tables,
        )?;
        let mut index = Index {
            generation,
            run: run.into(),
            parent: sha256(parent.as_deref().unwrap_or_default()),
            schema: capture.manifest.schema.clone(),
            logical_root: capture.manifest.root.clone(),
            extra_tables: self.options.extra_tables.clone(),
            admission: self.options.admission(),
            partitions,
        };
        assets.extend(capture.rebase_to_fit(&mut index, &self.directory, &mut self.store)?);
        capture.utilisation.record_index(&index)?;
        self.utilisation = Some(capture.utilisation.clone());
        let reachable: BTreeSet<_> = index.closure().map(|r| &r.name).collect();
        assets.retain(|r| reachable.contains(&r.name));
        assets.sort_by(|a, b| a.name.cmp(&b.name));
        assets.dedup_by(|a, b| a.name == b.name);
        let bytes = index.bytes()?;
        let reference = Reference::new(&bytes, true);
        self.store.boundary("save:index-before-write")?;
        material::replace(&self.directory, &reference.name, &bytes)?;
        self.store.boundary("save:index-written")?;
        assets.push(reference.clone());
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
        // Every segment/index write above is individually fsynced before its
        // post-write hook. Frozen material precedes pending and any upload.
        let staged = assets.iter().map(|r| r.name.clone()).collect();
        // The frozen capture supersedes the acknowledged scan for validation;
        // release it before creating a second independent candidate manifest.
        self.manifest = None;
        let accepted = restore::validate_staged(
            &mut self.store,
            &index,
            &self.directory.join("validation"),
            &self.directory,
            &staged,
            &self.options,
        )?;
        ensure(accepted == capture.manifest, "Candidate manifest mismatch")?;
        drop(accepted);
        self.store.boundary("save:candidate-validated")?;
        let pending = Pending {
            parent,
            candidate,
            staged: assets,
            options: self.options.clone(),
        };
        self.store.admit(&pending.staged)?;
        self.store.set_pending(Some(&pending.value()?))?;
        let committed = reconcile(
            &mut material::TrackingStore {
                inner: &mut self.store,
                verified: &mut self.verified,
            },
            &self.directory,
        )?
        .ok_or("Missing pending commit")?;
        // Release the acknowledged manifest before independent reconstruction.
        self.manifest = None;
        self.refresh()?;
        ensure(
            self.manifest.as_ref() == Some(&capture.manifest),
            "Committed manifest mismatch",
        )?;
        self.prune_workspace()?;
        let mut refs = retained_material(&mut self.store, &committed)?;
        refs.retain(|r| r.name.starts_with("ledger-segment-"));
        material::retain(&refs, &self.directory)?;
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
    ensure(
        timeout_plus_margin >= store.max_writer_lifetime(),
        "GC grace shorter than writer lifetime",
    )?;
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
        if let Some(raw) = &p.parent {
            let parent = Pointer::parse(raw)?;
            // Provenance checks need this index even after a same-run CAS has
            // replaced its pointer entry. Reused bytes are pinned by the current
            // closure; only the original parent index needs an additional pin.
            load_index(store, &parent.current)?;
            marks.insert(parent.current.index.name);
        }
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
