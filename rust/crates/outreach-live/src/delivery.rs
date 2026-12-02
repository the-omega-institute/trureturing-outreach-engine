//! DeliveryServices composes live artifact/queue I/O with the coordinator's
//! existing admission and separately supplied fenced persistence authority.
use crate::{
    github::{self, ReleaseStore},
    shortnotes,
};
use outreach_canon::Value;
use outreach_core::mathesis_delivery::{
    DeliveryServices, LinkIntent, Persisted, SavedSnapshot, SourceFile, StageResult,
};

/// This slice cannot grant production write authority. The composition root
/// must supply the single fenced writer; no in-memory acknowledgement is used.
pub trait Persistence {
    fn restored_snapshot(&mut self) -> StageResult<Option<(SavedSnapshot, String)>>;
    fn ledger_tag(&self) -> &str;
    fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot>;
    fn save(&mut self, tables: &Value) -> StageResult<()>;
}
pub trait Admission {
    fn allow(&mut self, lane: &str, key: &str) -> bool;
    fn previous(&self, lane: &str) -> Vec<String>;
}
/// Read at the queue boundary, matching queue_public_link's current table read.
/// The path is resolved by the composition root from managed.location.
pub trait Catalog {
    fn load(&mut self) -> StageResult<Value>;
}
impl Catalog for Value {
    fn load(&mut self) -> StageResult<Value> {
        Ok(self.clone())
    }
}
pub struct FileCatalog {
    pub path: std::path::PathBuf,
}
impl Catalog for FileCatalog {
    fn load(&mut self) -> StageResult<Value> {
        crate::http::json(&std::fs::read(&self.path).map_err(crate::io_error)?)
    }
}
pub struct Services<P, A, G, C = FileCatalog> {
    pub persistence: P,
    pub admission: A,
    pub releases: G,
    /// Current catalog from the configured private data checkout.
    pub catalog: C,
}
impl<P: Persistence, A: Admission, G: ReleaseStore, C: Catalog> DeliveryServices
    for Services<P, A, G, C>
{
    fn restored_snapshot(&mut self) -> StageResult<Option<(SavedSnapshot, String)>> {
        self.persistence.restored_snapshot()
    }
    fn ledger_tag(&self) -> &str {
        self.persistence.ledger_tag()
    }
    fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
        self.persistence.save_forced(tables)
    }
    fn save(&mut self, tables: &Value) -> StageResult<()> {
        self.persistence.save(tables)
    }
    fn source(&mut self, descriptor: &Value) -> StageResult<SourceFile> {
        github::source(&mut self.releases, descriptor)
    }
    fn allow(&mut self, lane: &str, key: &str) -> bool {
        self.admission.allow(lane, key)
    }
    fn previous(&self, lane: &str) -> Vec<String> {
        self.admission.previous(lane)
    }
    fn queue_public_link(&mut self, permit: Persisted<LinkIntent>) -> StageResult<Value> {
        shortnotes::queue_public_link(&mut self.releases, &self.catalog.load()?, permit)
    }
}
