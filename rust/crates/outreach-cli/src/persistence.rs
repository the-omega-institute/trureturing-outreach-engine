//! Composition of SQLite with the existing sealed persistence port.
//! No production entry point instantiates this service in this slice.
use outreach_canon::Value;
use outreach_core::{
    mathesis_delivery::{DeliveryServices, LinkIntent, SourceFile, StageError, StageResult},
    persistence::{Persisted, SavedSnapshot},
};
use outreach_ledger::checkpoint::{Checkpoints, SnapshotStore};

/// Other services remain supplied by their typed adapters. Time comes from the
/// coordinator's monotonic clock port; no clock is read inside persistence.
pub struct SqliteServices<S, D, C> {
    pub checkpoints: Checkpoints<S>,
    pub delegates: D,
    pub clock: C,
}
fn error(error: outreach_ledger::Error) -> StageError {
    // Preserve exception ancestry without exposing SQL cells, credentials or
    // private filesystem paths through the structured stage-error surface.
    use outreach_ledger::Error;
    let (kind, reason) = match error {
        Error::Io(_) => ("OSError", "Ledger IO failed"),
        Error::Sql(error) => {
            let kind = match error.sqlite_error().map(|e| e.extended_code & 255) {
                Some(19) => "IntegrityError",
                Some(18) => "DataError",
                Some(21 | 25) => "ProgrammingError",
                Some(11 | 12 | 20 | 24 | 26) => "DatabaseError",
                _ => "OperationalError",
            };
            (kind, "Ledger SQLite operation failed")
        }
        Error::Data(_) => ("ValueError", "Invalid ledger data"),
        Error::Snapshot(ref message) if message == "Stale task writer" => {
            ("GateError", "Stale task writer")
        }
        Error::Snapshot(ref message) if message == "Stale ledger generation/digest" => {
            ("GateError", "Stale ledger generation/digest")
        }
        Error::Snapshot(ref message)
            if message == "GitHub release operation timed out"
                || message == "Artifact collection deadline reached" =>
        {
            ("TimeoutError", "Ledger persistence timed out")
        }
        Error::Snapshot(_) => ("RuntimeError", "Ledger persistence failed"),
    };
    let mut summary = outreach_core::object([("type", kind.into()), ("reason", reason.into())]);
    if [
        "IntegrityError",
        "DataError",
        "ProgrammingError",
        "DatabaseError",
        "OperationalError",
    ]
    .contains(&kind)
    {
        summary["bases"] = Value::Array(
            [kind, "DatabaseError", "Error", "Exception", "BaseException"]
                .into_iter()
                .map(Value::from)
                .collect(),
        );
    }
    StageError { summary }
}
impl<S: SnapshotStore, D: DeliveryServices, C: FnMut() -> f64> DeliveryServices
    for SqliteServices<S, D, C>
{
    fn restored_snapshot(&mut self) -> StageResult<Option<(SavedSnapshot, String)>> {
        Ok(self.checkpoints.restored().map(|(r, d)| {
            (
                SavedSnapshot {
                    generation: r.generation,
                    digest: r.digest,
                },
                d,
            )
        }))
    }
    fn ledger_tag(&self) -> &str {
        self.delegates.ledger_tag()
    }
    fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
        let r = self
            .checkpoints
            .force_with_clock(tables, &mut self.clock)
            .map_err(error)?;
        Ok(SavedSnapshot {
            generation: r.generation,
            digest: r.digest,
        })
    }
    fn save(&mut self, tables: &Value) -> StageResult<()> {
        self.checkpoints
            .save_with_clock(tables, false, &mut self.clock)
            .map_err(error)?;
        Ok(())
    }
    fn source(&mut self, v: &Value) -> StageResult<SourceFile> {
        self.delegates.source(v)
    }
    fn allow(&mut self, lane: &str, key: &str) -> bool {
        self.delegates.allow(lane, key)
    }
    fn previous(&self, lane: &str) -> Vec<String> {
        self.delegates.previous(lane)
    }
    fn queue_public_link(&mut self, intent: Persisted<LinkIntent>) -> StageResult<Value> {
        self.delegates.queue_public_link(intent)
    }
}
