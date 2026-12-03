//! Restore the existing sealed permit from the coordinator's forced-save
//! acknowledgement. This port can acknowledge only the supplied closed snapshot;
//! it cannot perform a save or any provider operation.
use crate::{mathesis_delivery::*, object, s, string, validation::require};
use outreach_canon::{Result, Value, digest};

struct Acknowledgement {
    receipt: SavedSnapshot,
    logical_digest: String,
}
fn unavailable<T>() -> StageResult<T> {
    Err(outreach_canon::Error::new("Native bridge requires an observed forced save").into())
}
impl DeliveryServices for Acknowledgement {
    fn restored_snapshot(&mut self) -> StageResult<Option<(SavedSnapshot, String)>> {
        Ok(Some((self.receipt.clone(), self.logical_digest.clone())))
    }
    fn ledger_tag(&self) -> &str {
        "note-chain"
    }
    fn save_forced(&mut self, _: &Value) -> StageResult<SavedSnapshot> {
        unavailable()
    }
    fn save(&mut self, _: &Value) -> StageResult<()> {
        unavailable()
    }
    fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
        unavailable()
    }
    fn allow(&mut self, _: &str, _: &str) -> bool {
        false
    }
    fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
        unavailable()
    }
}
/// Consume a single-use persisted permit to serialize the next external write.
/// No changes to the core's persistence seals or delivery ports are needed.
pub(super) fn authorize(input: &Value, kind: &str, intent: Value) -> Result<Value> {
    let ack = &input["saved"];
    require(
        ack["snapshot_hash"] == digest(&input["snapshot"])?
            && ack["generation"].as_u64().is_some()
            && crate::validation::hex(&ack["sha256"], 64),
        "Await forced saved-snapshot acknowledgement",
    )?;
    let services = Acknowledgement {
        receipt: SavedSnapshot {
            generation: ack["generation"].as_u64().unwrap_or(0),
            digest: s(&ack["sha256"]).into(),
        },
        logical_digest: s(&ack["snapshot_hash"]).into(),
    };
    let mut ledger = Ledger::new(services);
    ledger
        .restore()
        .map_err(|e| outreach_canon::Error::new(s(&e.summary["reason"])))?;
    let permit = Persisted::saved(intent, &ledger, &input["snapshot"])
        .map_err(|e| outreach_canon::Error::new(s(&e.summary["reason"])))?;
    Ok(consume(kind, permit))
}
fn consume(kind: &str, permit: Persisted<Value>) -> Value {
    object([("kind", string(kind)), ("payload", permit.intent().clone())])
}
