//! Byte-verified local material and atomic disposable workspace writes.
use super::{
    format::Reference,
    store::{Asset, Storage},
};
use crate::{Result, writer::ensure};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{Read, Write},
    path::Path,
};

/// Ephemeral evidence from actual store reads, never from a local cache hit.
/// It is used only to avoid repeating those reads during audit bootstrap.
pub(crate) struct TrackingStore<'a, S> {
    pub inner: &'a mut S,
    pub verified: &'a mut BTreeSet<String>,
}
impl<S: Storage> Storage for TrackingStore<'_, S> {
    fn read(&mut self, name: &str) -> Result<Vec<u8>> {
        let b = self.inner.read(name)?;
        let r = Reference::new(&b, name.starts_with("ledger-index-"));
        if r.name == name {
            self.verified.insert(name.to_owned());
        } else {
            self.verified.remove(name);
        }
        Ok(b)
    }
    fn admit(&mut self, staged: &[Reference]) -> Result<()> {
        self.inner.admit(staged)
    }
    fn max_writer_lifetime(&self) -> u64 {
        self.inner.max_writer_lifetime()
    }
    fn pointer(&mut self) -> Result<Option<Vec<u8>>> {
        self.inner.pointer()
    }
    fn create(&mut self, name: &str, b: &[u8]) -> Result<()> {
        self.inner.create(name, b)
    }
    fn reuse(&mut self, name: &str) -> Result<()> {
        self.inner.reuse(name)
    }
    fn list(&mut self) -> Result<Vec<Asset>> {
        self.inner.list()
    }
    fn delete(&mut self, name: &str) -> Result<()> {
        self.verified.remove(name);
        self.inner.delete(name)
    }
    fn cas(&mut self, expected: Option<&[u8]>, candidate: &[u8]) -> Result<()> {
        self.inner.cas(expected, candidate)
    }
    fn pending(&mut self) -> Result<Option<outreach_canon::Value>> {
        self.inner.pending()
    }
    fn set_pending(&mut self, pending: Option<&outreach_canon::Value>) -> Result<()> {
        self.inner.set_pending(pending)
    }
    fn boundary(&mut self, label: &str) -> Result<()> {
        self.inner.boundary(label)
    }
}

/// Check the opened file's length before allocating. Limit the actual read too,
/// so a concurrent size change cannot turn an invalid cache hit into a large read.
pub(crate) fn local_read(path: &Path, r: &Reference) -> Result<Option<Vec<u8>>> {
    let Ok(mut file) = File::open(path) else {
        return Ok(None);
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() != r.bytes {
        return Ok(None);
    }
    let mut b = Vec::new();
    (&mut file).take(r.bytes + 1).read_to_end(&mut b)?;
    Ok(r.verify(&b).is_ok().then_some(b))
}
pub(crate) fn replace(directory: &Path, name: &str, b: &[u8]) -> Result<()> {
    fs::create_dir_all(directory)?;
    let next = directory.join("material.next");
    let mut file = File::create(&next)?;
    file.write_all(b)?;
    file.sync_all()?;
    fs::rename(next, directory.join(name))?;
    File::open(directory)?.sync_all()?;
    Ok(())
}
pub(crate) fn read(
    store: &mut impl Storage,
    r: &Reference,
    cache: &Path,
    staged: Option<(&Path, &BTreeSet<String>)>,
) -> Result<Vec<u8>> {
    fs::create_dir_all(cache)?;
    if let Some((spool, names)) = staged
        && names.contains(&r.name)
    {
        let b = local_read(&spool.join(&r.name), r)?.ok_or("Invalid staged material")?;
        replace(cache, &r.name, &b)?;
        return Ok(b);
    }
    if let Some(b) = local_read(&cache.join(&r.name), r)? {
        return Ok(b);
    }
    let b = store.read(&r.name)?;
    r.verify(&b)?;
    replace(cache, &r.name, &b)?;
    Ok(b)
}

pub const AUDIT_BATCH: usize = 4;
/// FIFO audits cover the union of three retained closures (<=480 segments) in
/// <=120 successful writer checks. New arrivals join behind existing entries;
/// removals cannot delay them. Losing the durable queue triggers a full audit.
fn audit_queue(refs: &[Reference], directory: &Path) -> Result<(Vec<String>, bool)> {
    let path = directory.join("audit.json");
    let names: BTreeSet<_> = refs.iter().map(|r| r.name.clone()).collect();
    let prior = match fs::read(&path) {
        Ok(bytes) => Some(super::format::decode_json(&bytes)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let mut queue = Vec::new();
    if let Some(v) = &prior {
        for name in v.as_array().ok_or("Invalid audit queue")? {
            let name = name.as_str().ok_or("Invalid audit name")?;
            ensure(!queue.iter().any(|s| s == name), "Duplicate audit name")?;
            if names.contains(name) {
                queue.push(name.to_owned());
            }
        }
    }
    for name in names {
        if !queue.contains(&name) {
            queue.push(name);
        }
    }
    Ok((queue, prior.is_none()))
}
fn write_queue(directory: &Path, queue: Vec<String>) -> Result<()> {
    replace(
        directory,
        "audit.json",
        outreach_canon::canonical(&outreach_canon::Value::Array(
            queue.into_iter().map(Into::into).collect(),
        ))?
        .as_bytes(),
    )
}
/// Update membership after commit without advancing the audit rotation. The
/// parent's retained set was audited before pending; new uploads were read back.
pub(crate) fn retain(refs: &[Reference], directory: &Path) -> Result<()> {
    write_queue(directory, audit_queue(refs, directory)?.0)
}
pub(crate) fn audit(
    store: &mut impl Storage,
    refs: &[Reference],
    directory: &Path,
    verified: &BTreeSet<String>,
) -> Result<()> {
    let (mut queue, bootstrap) = audit_queue(refs, directory)?;
    let count = if bootstrap {
        queue.len()
    } else {
        AUDIT_BATCH.min(queue.len())
    };
    let assets = store.list()?;
    for name in queue.iter().take(count) {
        if bootstrap && verified.contains(name) {
            continue;
        }
        let r = refs
            .iter()
            .find(|r| &r.name == name)
            .ok_or("Missing audit reference")?;
        let found: Vec<_> = assets.iter().filter(|a| &a.name == name).collect();
        ensure(found.len() <= 1, "Duplicate audit asset")?;
        let b = if found.is_empty() {
            None
        } else {
            Some(store.read(name)?)
        };
        if b.as_ref().is_none_or(|b| r.verify(b).is_err()) {
            // Check every candidate before deleting the bad occupant. The port's
            // writer lease covers delete/create/readback and any interrupted retry.
            let mut good = None;
            for local in [
                directory.join("cache"),
                directory.to_owned(),
                directory.join("validation/cache"),
            ] {
                if let Some(b) = local_read(&local.join(name), r)? {
                    good = Some(b);
                    break;
                }
            }
            let good = good.ok_or("Retained material corrupt; no verified local repair copy")?;
            if !found.is_empty() {
                store.delete(name)?;
            }
            store.create(name, &good)?;
            r.verify(&store.read(name)?)?;
        } else {
            replace(
                &directory.join("cache"),
                name,
                &b.ok_or("Missing audit bytes")?,
            )?;
        }
    }
    queue.rotate_left(count);
    write_queue(directory, queue)
}
