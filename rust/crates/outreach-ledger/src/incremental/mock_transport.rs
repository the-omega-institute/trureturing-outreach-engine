//! Synthetic paginated asset-id adapter. No GitHub implementation or network.
//! Provider time, inventory capacity and lease lifetime are explicit test inputs.
use super::{
    format::Reference,
    store::{Asset, Storage},
};
use crate::{Result, writer::ensure};
use outreach_canon::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug)]
pub struct IdentifiedAsset {
    pub id: u64,
    pub asset: Asset,
}
#[derive(Default, Clone, Debug)]
pub struct Counters {
    pub pages: u64,
    pub downloads: u64,
    pub downloaded_bytes: u64,
    pub uploads: u64,
    pub uploaded_bytes: u64,
}
pub struct MockTransport<S> {
    pub inner: S,
    pub counters: Counters,
    pub now: u64,
    pub expire_at_boundary: Option<String>,
    started: u64,
    lifetime: u64,
    page_size: usize,
    max_assets: usize,
    reserve: usize,
    /// Synthetic unrelated assets count toward admission but are never GC targets.
    foreign_assets: usize,
    ids: BTreeMap<String, u64>,
    next_id: u64,
    created: BTreeMap<String, u64>,
}
impl<S: Storage> MockTransport<S> {
    pub fn new(
        inner: S,
        page_size: usize,
        max_assets: usize,
        reserve: usize,
        foreign_assets: usize,
        lifetime: u64,
    ) -> Result<Self> {
        ensure(
            page_size > 0 && lifetime > 0,
            "Invalid mock transport bounds",
        )?;
        Ok(Self {
            inner,
            counters: Counters::default(),
            now: 1,
            started: 1,
            lifetime,
            page_size,
            max_assets,
            reserve,
            foreign_assets,
            ids: BTreeMap::new(),
            next_id: 1,
            created: BTreeMap::new(),
            expire_at_boundary: None,
        })
    }
    fn lease(&self) -> Result<()> {
        ensure(
            self.now
                .checked_sub(self.started)
                .is_some_and(|age| age < self.lifetime),
            "Writer lease expired",
        )
    }
    /// Simulate a new serialized writer after the prior writer has terminated.
    pub fn renew(&mut self) {
        self.started = self.now;
    }
    fn inventory(&mut self) -> Result<Vec<IdentifiedAsset>> {
        self.lease()?;
        let mut assets = self.inner.list()?;
        for a in &mut assets {
            a.created = *self.created.entry(a.name.clone()).or_insert(self.now);
        }
        let names: BTreeSet<_> = assets.iter().map(|a| a.name.clone()).collect();
        self.ids.retain(|name, _| names.contains(name));
        for name in names {
            if !self.ids.contains_key(&name) {
                let id = self.next_id;
                self.next_id += 1;
                self.ids.insert(name, id);
            }
        }
        Ok(assets
            .into_iter()
            .map(|asset| IdentifiedAsset {
                id: self.ids[&asset.name],
                asset,
            })
            .collect())
    }
    /// Opaque cursor is an inventory offset in this deterministic mock. A real
    /// adapter must pin provider inventory, detect inconsistent pages and retry.
    pub fn page(&mut self, cursor: usize) -> Result<(Vec<IdentifiedAsset>, Option<usize>)> {
        let inventory = self.inventory()?;
        ensure(cursor <= inventory.len(), "Invalid inventory cursor")?;
        self.counters.pages += 1;
        let end = (cursor + self.page_size).min(inventory.len());
        Ok((
            inventory[cursor..end].to_vec(),
            (end < inventory.len()).then_some(end),
        ))
    }
    pub fn read_id(&mut self, id: u64) -> Result<Vec<u8>> {
        self.lease()?;
        let name = self
            .ids
            .iter()
            .find(|(_, v)| **v == id)
            .map(|(n, _)| n.clone())
            .ok_or("Unknown asset id")?;
        let bytes = self.inner.read(&name)?;
        self.counters.downloads += 1;
        self.counters.downloaded_bytes += bytes.len() as u64;
        Ok(bytes)
    }
    pub fn delete_id(&mut self, id: u64) -> Result<()> {
        self.lease()?;
        let name = self
            .ids
            .iter()
            .find(|(_, v)| **v == id)
            .map(|(n, _)| n.clone())
            .ok_or("Unknown asset id")?;
        self.inner.delete(&name)?;
        self.ids.remove(&name);
        self.created.remove(&name);
        Ok(())
    }
}
impl<S: Storage> Storage for MockTransport<S> {
    fn admit(&mut self, staged: &[Reference]) -> Result<()> {
        let mut names: BTreeSet<_> = self.list()?.into_iter().map(|a| a.name).collect();
        names.extend(staged.iter().map(|r| r.name.clone()));
        ensure(
            names.len() + self.foreign_assets + self.reserve <= self.max_assets,
            "Asset capacity admission failed",
        )
    }
    fn max_writer_lifetime(&self) -> u64 {
        self.lifetime
    }
    fn pointer(&mut self) -> Result<Option<Vec<u8>>> {
        self.lease()?;
        self.inner.pointer()
    }
    fn read(&mut self, name: &str) -> Result<Vec<u8>> {
        self.lease()?;
        if !self.ids.contains_key(name) {
            self.list()?;
        }
        let id = *self.ids.get(name).ok_or("Missing asset id")?;
        self.read_id(id)
    }
    fn create(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        self.lease()?;
        self.admit(&[Reference::new(bytes, name.starts_with("ledger-index-"))])?;
        self.inner.create(name, bytes)?;
        self.created.insert(name.into(), self.now);
        self.counters.uploads += 1;
        self.counters.uploaded_bytes += bytes.len() as u64;
        // Upload responses supply asset IDs without re-resolving the store.
        if !self.ids.contains_key(name) {
            let id = self.next_id;
            self.next_id += 1;
            self.ids.insert(name.into(), id);
        }
        Ok(())
    }
    fn reuse(&mut self, name: &str) -> Result<()> {
        self.lease()?;
        self.inner.reuse(name)?;
        self.created.insert(name.into(), self.now);
        Ok(())
    }
    fn list(&mut self) -> Result<Vec<Asset>> {
        let mut cursor = 0;
        let mut assets = Vec::new();
        let mut names = BTreeSet::new();
        let mut ids = BTreeSet::new();
        loop {
            let (page, next) = self.page(cursor)?;
            for a in page {
                ensure(
                    names.insert(a.asset.name.clone()) && ids.insert(a.id),
                    "Duplicate paginated asset",
                )?;
                assets.push(a.asset);
            }
            match next {
                Some(n) => {
                    ensure(n > cursor, "Non-progressing cursor")?;
                    cursor = n;
                }
                None => break,
            }
        }
        Ok(assets)
    }
    fn delete(&mut self, name: &str) -> Result<()> {
        self.lease()?;
        if !self.ids.contains_key(name) {
            self.list()?;
        }
        self.delete_id(*self.ids.get(name).ok_or("Missing asset id")?)
    }
    fn cas(&mut self, expected: Option<&[u8]>, candidate: &[u8]) -> Result<()> {
        self.lease()?;
        self.inner.cas(expected, candidate)
    }
    fn pending(&mut self) -> Result<Option<Value>> {
        self.lease()?;
        self.inner.pending()
    }
    fn set_pending(&mut self, pending: Option<&Value>) -> Result<()> {
        self.lease()?;
        self.inner.set_pending(pending)
    }
    fn boundary(&mut self, label: &str) -> Result<()> {
        if self.expire_at_boundary.as_deref() == Some(label) {
            self.now = self.started + self.lifetime;
            self.expire_at_boundary = None;
        }
        self.lease()?;
        self.inner.boundary(label)
    }
}
