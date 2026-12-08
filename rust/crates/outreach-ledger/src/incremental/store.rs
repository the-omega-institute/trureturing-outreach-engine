//! Typed local material port. No provider, network, workflow or permit ownership.
use super::format::{Pointer, Reference, decode_json};
use crate::{Result, writer::ensure};
use outreach_canon::{Value, canonical, sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Debug)]
pub struct Asset {
    pub name: String,
    pub bytes: u64,
    pub digest: Option<String>,
    pub complete: bool,
    /// Conservative age origin on the provider clock (real ports: epoch seconds;
    /// the mock: explicit synthetic seconds): no earlier than creation or
    /// last reuse. Remote ports use provider creation time plus a durable reuse
    /// timestamp; the directory port refreshes the file mtime under its lease.
    pub created: u64,
}
/// Implementations must serialize publication, pending state and GC with the
/// same writer lease. DirectoryStore holds it for its complete lifetime.
/// Remote listings must supply provider creation times, never client download
/// times. GC's `now` must be a lower bound on actual provider time; clock skew
/// must delay deletion. Reuse must durably refresh the conservative age origin
/// before returning, including reuse by create-if-absent and reconciliation.
/// Listing digests must be provider-computed from the stored bytes, never
/// inferred from asset names or client-supplied intended hashes. Replacement
/// must change the advertised digest to match the replacement bytes. Caching
/// under the lease cannot hide a provider-observed replacement.
pub trait Storage {
    /// Admission is called after complete local validation and before pending.
    /// Any capacity sweep must protect all staged names as well as retained and
    /// pending closures, including the pending parent index needed for provenance
    /// after a same-run CAS. Rejection must precede uploads or pointer effects.
    fn admit(&mut self, staged: &[Reference]) -> Result<()>;
    fn max_writer_lifetime(&self) -> u64;
    fn pointer(&mut self) -> Result<Option<Vec<u8>>>;
    fn read(&mut self, name: &str) -> Result<Vec<u8>>;
    fn create(&mut self, name: &str, bytes: &[u8]) -> Result<()>;
    fn reuse(&mut self, name: &str) -> Result<()>;
    fn list(&mut self) -> Result<Vec<Asset>>;
    fn delete(&mut self, name: &str) -> Result<()>;
    fn cas(&mut self, expected: Option<&[u8]>, candidate: &[u8]) -> Result<()>;
    fn pending(&mut self) -> Result<Option<Value>>;
    fn set_pending(&mut self, pending: Option<&Value>) -> Result<()>;
    /// Fault/acceptance hook, also used at restore and local spool boundaries.
    fn boundary(&mut self, _label: &str) -> Result<()> {
        Ok(())
    }
}
pub struct DirectoryStore {
    root: PathBuf,
    _lease: File,
    // Advertised checksums, like provider metadata. Closure acceptance and
    // pending repair still verify actual bytes on read. Existing assets are
    // hashed lazily on first listing; create records the stored bytes' digest
    // and delete invalidates it. Out-of-band disk corruption is caught by audits.
    digests: BTreeMap<String, String>,
}
impl DirectoryStore {
    pub fn open(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)?;
        let lease = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("pointer.lock"))?;
        lease
            .try_lock()
            .map_err(|_| "Ledger storage writer already active")?;
        Ok(Self {
            root: root.canonicalize()?,
            _lease: lease,
            digests: BTreeMap::new(),
        })
    }
    fn asset(&self, name: &str) -> Result<PathBuf> {
        let valid = [("ledger-segment-", ".bin"), ("ledger-index-", ".json")]
            .iter()
            .any(|(prefix, suffix)| {
                name.strip_prefix(prefix)
                    .and_then(|n| n.strip_suffix(suffix))
                    .is_some_and(|s| {
                        s.len() == 64
                            && s.bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    })
            });
        ensure(valid, "Unsafe asset name")?;
        let path = self.root.join(name);
        if let Ok(m) = fs::symlink_metadata(&path) {
            ensure(
                m.is_file() && !m.file_type().is_symlink(),
                "Unsafe asset file",
            )?;
        }
        Ok(path)
    }
    fn optional(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match fs::read(self.root.join(name)) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let next = self.root.join(format!("{name}.next"));
        if next.exists() {
            fs::remove_file(&next)?;
        }
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&next)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        fs::rename(next, self.root.join(name))?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}
impl Storage for DirectoryStore {
    // Local disk capacity is enforced by the filesystem; a lifetime-long OS
    // lease serializes this port, so it has no expired concurrent writer.
    fn admit(&mut self, _staged: &[Reference]) -> Result<()> {
        Ok(())
    }
    fn max_writer_lifetime(&self) -> u64 {
        0
    }

    fn pointer(&mut self) -> Result<Option<Vec<u8>>> {
        self.optional("pointer.json")
    }
    fn read(&mut self, name: &str) -> Result<Vec<u8>> {
        Ok(fs::read(self.asset(name)?)?)
    }
    fn create(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        let reference = Reference::new(bytes, name.starts_with("ledger-index-"));
        ensure(reference.name == name, "Content address mismatch")?;
        let path = self.asset(name)?;
        if path.exists() {
            ensure(fs::read(path)? == bytes, "Immutable asset differs")?;
            self.reuse(name)?;
        } else {
            // Stable writer lease permits recovery of the reserved temporary file.
            self.replace(name, bytes)?;
        }
        self.digests.insert(name.to_owned(), reference.sha256);
        Ok(())
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "Directory storage clock adapter for durable local reuse timestamps"
    )]
    fn reuse(&mut self, name: &str) -> Result<()> {
        let file = File::open(self.asset(name)?)?;
        // Never move the age origin backwards when the local clock steps back.
        file.set_modified(file.metadata()?.modified()?.max(SystemTime::now()))?;
        file.sync_all()?;
        Ok(())
    }
    fn list(&mut self) -> Result<Vec<Asset>> {
        let mut assets = Vec::new();
        for e in fs::read_dir(&self.root)? {
            let e = e?;
            let name = e
                .file_name()
                .to_str()
                .ok_or("Invalid asset name")?
                .to_owned();
            if !(name.starts_with("ledger-segment-") || name.starts_with("ledger-index-"))
                || name.ends_with(".next")
            {
                continue;
            }
            let path = self.asset(&name)?;
            let m = fs::metadata(&path)?;
            let digest = if let Some(digest) = self.digests.get(&name) {
                digest.clone()
            } else {
                let digest = sha256(&fs::read(path)?);
                self.digests.insert(name.clone(), digest.clone());
                digest
            };
            assets.push(Asset {
                name,
                bytes: m.len(),
                digest: Some(digest),
                complete: true,
                created: m
                    .modified()?
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| "Asset time before epoch")?
                    .as_secs(),
            });
        }
        Ok(assets)
    }
    fn delete(&mut self, name: &str) -> Result<()> {
        fs::remove_file(self.asset(name)?)?;
        self.digests.remove(name);
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
    fn cas(&mut self, expected: Option<&[u8]>, candidate: &[u8]) -> Result<()> {
        ensure(self.pointer()?.as_deref() == expected, "Stale pointer")?;
        let p = Pointer::parse(candidate)?;
        let generation = expected
            .map(Pointer::parse)
            .transpose()?
            .map_or(0, |p| p.current.generation);
        ensure(
            generation.checked_add(1) == Some(p.current.generation),
            "Invalid next generation",
        )?;
        super::verify_pointer(self, &p)?;
        let index = super::load_index(self, &p.current)?;
        ensure(
            index.parent == sha256(expected.unwrap_or_default()),
            "Index parent mismatch",
        )?;
        let previous = expected.map(Pointer::parse).transpose()?;
        let history = previous
            .as_ref()
            .map(|previous| previous.history_for(&p.current.run))
            .unwrap_or_default();
        ensure(p.history == history, "Invalid retained history transition")?;
        self.replace("pointer.json", candidate)
    }
    fn pending(&mut self) -> Result<Option<Value>> {
        self.optional("pending.json")?
            .map(|b| decode_json(&b))
            .transpose()
    }
    fn set_pending(&mut self, pending: Option<&Value>) -> Result<()> {
        if let Some(p) = pending {
            self.replace("pending.json", canonical(p)?.as_bytes())
        } else {
            if self.root.join("pending.json").exists() {
                fs::remove_file(self.root.join("pending.json"))?;
                File::open(&self.root)?.sync_all()?;
            }
            Ok(())
        }
    }
}
/// Fails once before or after any port call, then allows the original handle to
/// be reconciled. `calls` records the exact boundary reached by a crash test.
pub struct FaultStore<S> {
    pub inner: S,
    pub fail_at: Option<usize>,
    pub calls: Vec<String>,
    pub fail_on: Option<String>,
}
impl<S> FaultStore<S> {
    pub fn new(inner: S, fail_at: Option<usize>) -> Self {
        Self {
            inner,
            fail_at,
            calls: Vec::new(),
            fail_on: None,
        }
    }
    fn hit(&mut self, label: String) -> Result<()> {
        let n = self.calls.len();
        let fail = self.fail_on.as_ref() == Some(&label);
        self.calls.push(label);
        if self.fail_at == Some(n) || fail {
            self.fail_at = None;
            self.fail_on = None;
            Err("Injected storage failure".into())
        } else {
            Ok(())
        }
    }
}
macro_rules! fault {
    ($self:ident,$label:literal,$call:expr) => {{
        $self.hit(concat!($label, ":before").into())?;
        let result = $call?;
        $self.hit(concat!($label, ":after").into())?;
        Ok(result)
    }};
}
impl<S: Storage> Storage for FaultStore<S> {
    fn admit(&mut self, staged: &[Reference]) -> Result<()> {
        fault!(self, "admit", self.inner.admit(staged))
    }
    fn max_writer_lifetime(&self) -> u64 {
        self.inner.max_writer_lifetime()
    }

    fn pointer(&mut self) -> Result<Option<Vec<u8>>> {
        fault!(self, "pointer", self.inner.pointer())
    }
    fn read(&mut self, n: &str) -> Result<Vec<u8>> {
        fault!(self, "read", self.inner.read(n))
    }
    fn create(&mut self, n: &str, b: &[u8]) -> Result<()> {
        fault!(self, "create", self.inner.create(n, b))
    }
    fn reuse(&mut self, n: &str) -> Result<()> {
        fault!(self, "reuse", self.inner.reuse(n))
    }
    fn list(&mut self) -> Result<Vec<Asset>> {
        fault!(self, "list", self.inner.list())
    }
    fn delete(&mut self, n: &str) -> Result<()> {
        fault!(self, "delete", self.inner.delete(n))
    }
    fn cas(&mut self, e: Option<&[u8]>, c: &[u8]) -> Result<()> {
        fault!(self, "cas", self.inner.cas(e, c))
    }
    fn pending(&mut self) -> Result<Option<Value>> {
        fault!(self, "pending", self.inner.pending())
    }
    fn set_pending(&mut self, p: Option<&Value>) -> Result<()> {
        fault!(self, "set_pending", self.inner.set_pending(p))
    }
    fn boundary(&mut self, label: &str) -> Result<()> {
        self.hit(label.into())
    }
}
