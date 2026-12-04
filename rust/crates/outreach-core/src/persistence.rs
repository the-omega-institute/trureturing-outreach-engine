//! Snapshot-bound, single-use permits. Services own the persistence adapter;
//! only this sealed wrapper can mint a permit after its acknowledgement.
//! The SQLite composition lives outside this pure core in outreach-cli.
use crate::mathesis_delivery::{
    DeliveryPorts, DeliveryServices, LinkIntent, SourceFile, StageResult,
};
use outreach_canon::{Value, digest};

pub(crate) mod sealed {
    pub trait Sealed {}
}

#[derive(Clone, Debug)]
pub struct SavedSnapshot {
    pub generation: u64,
    pub digest: String,
}

/// Neither constructible, cloneable nor deserializable by an adapter.
/// ```compile_fail
/// use outreach_core::persistence::Persisted;
/// let permit = Persisted { intent: (), generation: 1, snapshot_digest: String::new() };
/// ```
/// A write consumes the permit, including when its outcome is uncertain.
/// ```compile_fail
/// use outreach_core::mathesis_delivery::{MathesisClient, ManuscriptIntent, Persisted};
/// fn reuse(client: &mut impl MathesisClient, permit: Persisted<ManuscriptIntent>) {
///     client.deliver(permit);
///     client.deliver(permit);
/// }
/// ```
pub struct Persisted<I> {
    intent: I,
    generation: u64,
    snapshot_digest: String,
}
impl<I> Persisted<I> {
    pub(crate) fn journal(
        intent: I,
        receipt: &Value,
        ledger: &mut impl DeliveryPorts,
        tables: &Value,
    ) -> StageResult<Self> {
        let receipt_digest = ledger.journal_checkpoint(receipt, tables)?;
        Ok(Self {
            intent,
            generation: 0,
            snapshot_digest: receipt_digest,
        })
    }
    pub fn intent(&self) -> &I {
        &self.intent
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn snapshot_digest(&self) -> &str {
        &self.snapshot_digest
    }
    pub(crate) fn saved(
        intent: I,
        ledger: &impl DeliveryPorts,
        tables: &Value,
    ) -> StageResult<Self> {
        let snapshot_digest = digest(tables)?;
        let (saved, logical_digest) = ledger
            .saved_snapshot()
            .ok_or_else(|| outreach_canon::Error::new("No saved snapshot"))?;
        crate::validation::require(
            logical_digest == snapshot_digest,
            "Intent snapshot differs from the saved snapshot",
        )?;
        Ok(Self {
            intent,
            generation: saved.generation,
            snapshot_digest: saved.digest.clone(),
        })
    }
    pub(crate) fn save(
        intent: I,
        ledger: &mut impl DeliveryPorts,
        tables: &Value,
    ) -> StageResult<Self> {
        ledger.save_forced(tables)?;
        Self::saved(intent, ledger, tables)
    }
}

pub struct Ledger<S> {
    services: S,
    saved: Option<(SavedSnapshot, String)>,
    journal_base: bool,
    journal_forced: u64,
    journal_active: bool,
    journal_receipts: u64,
}
impl<S> Ledger<S> {
    pub fn new(services: S) -> Self {
        Self {
            services,
            saved: None,
            journal_base: false,
            journal_forced: 0,
            journal_active: false,
            journal_receipts: 0,
        }
    }
    pub fn saved_snapshot(&self) -> Option<(&SavedSnapshot, &str)> {
        self.saved
            .as_ref()
            .map(|(receipt, logical)| (receipt, logical.as_str()))
    }
    pub fn services(&self) -> &S {
        &self.services
    }
    pub fn services_mut(&mut self) -> &mut S {
        &mut self.services
    }
}
impl<S: DeliveryServices> Ledger<S> {
    pub(crate) fn mail_tick(&mut self, active: bool) {
        if active {
            self.journal_base = false;
            self.journal_forced = 0;
            self.journal_receipts = 0;
        }
        self.journal_active = active;
    }
    pub(crate) fn journal_checkpoint(
        &mut self,
        receipt: &Value,
        tables: &Value,
    ) -> StageResult<String> {
        crate::send_journal::validate(receipt)?;
        crate::validation::require(self.journal_base, "Journal base was not admitted")?;
        let _ = tables;
        let raw = self.services.send_checkpoint(receipt)?;
        let name = crate::send_journal::name(receipt)?;
        crate::send_journal::verify(&name, receipt, &raw)?;
        Ok(outreach_canon::sha256(raw.as_bytes()))
    }
    pub(crate) fn journal_admit(&mut self, tables: &Value, base: bool) -> StageResult<bool> {
        if !self.send_journal_enabled() {
            return Ok(true);
        }
        if base && self.journal_receipts.saturating_add(2) > crate::send_journal::RECEIPT_LIMIT {
            return Ok(false);
        }
        if base && self.journal_base {
            self.journal_receipts += 2;
            return Ok(true);
        }
        let reserve = u64::from(!base && !self.journal_base);
        if !crate::send_journal::capacity(self.journal_forced, 1, reserve) {
            return Ok(false);
        }
        if base {
            self.journal_base = true;
            if let Err(e) = self.save_forced(tables) {
                self.journal_base = false;
                return Err(e);
            }
            self.journal_receipts += 2;
        }
        Ok(true)
    }
    /// Restore the sealed capability from a verified saved snapshot observation.
    /// The saved input digest is retained separately: subsequent mutations are
    /// refused by Persisted::saved until another forced save acknowledges them.
    pub fn restore(&mut self) -> StageResult<()> {
        let saved = self.services.restored_snapshot()?;
        if let Some((receipt, logical)) = &saved {
            crate::validation::require(
                [receipt.digest.as_str(), logical.as_str()]
                    .iter()
                    .all(|digest| {
                        digest.len() == 64
                            && digest
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    }),
                "Invalid restored snapshot digest",
            )?;
        }
        self.saved = saved;
        Ok(())
    }
}
impl<S> sealed::Sealed for Ledger<S> {}
impl<S: DeliveryServices> DeliveryServices for Ledger<S> {
    fn send_journal_enabled(&self) -> bool {
        self.services.send_journal_enabled()
    }
    fn send_checkpoint(&mut self, receipt: &Value) -> StageResult<String> {
        self.services.send_checkpoint(receipt)
    }
    fn ledger_tag(&self) -> &str {
        self.services.ledger_tag()
    }
    fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
        if self.journal_active && self.send_journal_enabled() {
            crate::validation::require(
                crate::send_journal::capacity(
                    self.journal_forced,
                    1,
                    u64::from(!self.journal_base),
                ),
                "Delivery checkpoint budget exhausted; defer safely",
            )?;
            self.journal_forced += 1;
        }
        let digest = digest(tables)?;
        let receipt = self.services.save_forced(tables)?;
        crate::validation::require(
            receipt.digest.len() == 64
                && receipt
                    .digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "Invalid saved snapshot digest",
        )?;
        self.saved = Some((receipt.clone(), digest));
        Ok(receipt)
    }
    fn save(&mut self, tables: &Value) -> StageResult<()> {
        self.services.save(tables)
    }
    fn save_with_force(&mut self, tables: &Value, force: bool) -> StageResult<()> {
        if force {
            self.save_forced(tables)?;
        } else {
            self.services.save_with_force(tables, false)?;
        }
        Ok(())
    }
    fn source(&mut self, descriptor: &Value) -> StageResult<SourceFile> {
        self.services.source(descriptor)
    }
    fn allow(&mut self, lane: &str, key: &str) -> bool {
        self.services.allow(lane, key)
    }
    fn previous(&self, lane: &str) -> Vec<String> {
        self.services.previous(lane)
    }
    fn queue_public_link(&mut self, intent: Persisted<LinkIntent>) -> StageResult<Value> {
        self.services.queue_public_link(intent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mathesis_delivery::StageError;
    use crate::{object, string};
    struct Saver {
        fail: bool,
        restored: Option<String>,
    }
    struct JournalSaver {
        saves: usize,
        mode: u8,
    }
    impl DeliveryServices for JournalSaver {
        fn send_journal_enabled(&self) -> bool {
            true
        }
        fn send_checkpoint(&mut self, r: &Value) -> StageResult<String> {
            match self.mode {
                1 => Err(outreach_canon::Error::new("Synthetic upload failure").into()),
                2 => Ok("mismatch".into()),
                _ => Ok(outreach_canon::canonical(r)?),
            }
        }
        fn ledger_tag(&self) -> &str {
            "synthetic"
        }
        fn save_forced(&mut self, t: &Value) -> StageResult<SavedSnapshot> {
            self.saves += 1;
            Ok(SavedSnapshot {
                generation: self.saves as u64,
                digest: digest(t)?,
            })
        }
        fn save(&mut self, _: &Value) -> StageResult<()> {
            Ok(())
        }
        fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
            unreachable!()
        }
        fn allow(&mut self, _: &str, _: &str) -> bool {
            true
        }
        fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
            unreachable!()
        }
    }
    #[test]
    fn journal_permits_require_remote_readback_and_three_sends_need_one_base() {
        let (_, mut receipt) = crate::send_journal::fixture();
        let mut ledger = Ledger::new(JournalSaver { saves: 0, mode: 0 });
        ledger.mail_tick(true);
        for _ in 0..3 {
            assert!(ledger.journal_admit(&object([]), true).unwrap());
            receipt["phase"] = "intent".into();
            assert!(Persisted::journal((), &receipt, &mut ledger, &object([])).is_ok());
            receipt["phase"] = "send-call".into();
            assert!(ledger.journal_checkpoint(&receipt, &object([])).is_ok());
        }
        assert_eq!(ledger.services().saves, 1);
        ledger.services_mut().mode = 1;
        assert!(Persisted::journal((), &receipt, &mut ledger, &object([])).is_err());
        ledger.services_mut().mode = 2;
        assert!(Persisted::journal((), &receipt, &mut ledger, &object([])).is_err());
        ledger.save_forced(&object([])).unwrap();
        assert!(ledger.save_forced(&object([])).is_err());
        ledger.mail_tick(false);
        assert!(ledger.save_forced(&object([])).is_ok());
    }
    #[test]
    fn ancillary_saves_reserve_base_and_receipt_admission_is_bounded() {
        let mut ledger = Ledger::new(JournalSaver { saves: 0, mode: 0 });
        ledger.mail_tick(true);
        assert!(ledger.journal_admit(&object([]), false).unwrap());
        ledger.save_forced(&object([])).unwrap();
        assert!(!ledger.journal_admit(&object([]), false).unwrap());
        assert!(ledger.save_forced(&object([])).is_err());
        for _ in 0..crate::send_journal::RECEIPT_LIMIT / 2 {
            assert!(ledger.journal_admit(&object([]), true).unwrap());
        }
        assert!(!ledger.journal_admit(&object([]), true).unwrap());
        assert_eq!(ledger.services().saves, 2);
    }
    impl DeliveryServices for Saver {
        fn restored_snapshot(&mut self) -> StageResult<Option<(SavedSnapshot, String)>> {
            Ok(self.restored.take().map(|logical| {
                (
                    SavedSnapshot {
                        generation: 7,
                        digest: logical.clone(),
                    },
                    logical,
                )
            }))
        }
        fn ledger_tag(&self) -> &str {
            "synthetic"
        }
        fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
            if self.fail {
                Err(StageError {
                    summary: object([("type", string("TimeoutError"))]),
                })
            } else {
                Ok(SavedSnapshot {
                    generation: 7,
                    digest: outreach_canon::digest(tables)?,
                })
            }
        }
        fn save(&mut self, _: &Value) -> StageResult<()> {
            Ok(())
        }
        fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
            unreachable!()
        }
        fn allow(&mut self, _: &str, _: &str) -> bool {
            true
        }
        fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
            unreachable!()
        }
    }
    #[test]
    fn acknowledged_snapshot_is_bound_and_changed_state_is_refused() {
        let mut ledger = Ledger::new(Saver {
            fail: false,
            restored: None,
        });
        let snapshot = object([("intent", string("synthetic-write"))]);
        assert!(Persisted::saved((), &ledger, &snapshot).is_err());
        let permit = Persisted::save((), &mut ledger, &snapshot).expect("save acknowledged");
        assert_eq!(permit.generation(), 7);
        assert_eq!(
            permit.snapshot_digest(),
            digest(&snapshot).expect("canonical snapshot")
        );
        let changed = object([("intent", string("changed-write"))]);
        assert!(Persisted::saved((), &ledger, &changed).is_err());
        ledger.services_mut().fail = true;
        assert!(Persisted::save((), &mut ledger, &changed).is_err());
        assert_eq!(
            ledger.saved_snapshot().expect("previous snapshot").0.digest,
            permit.snapshot_digest()
        );
    }
    #[test]
    fn restored_receipt_permits_only_its_committed_logical_input() {
        let input = object([("intent", string("synthetic-restored"))]);
        let mut ledger = Ledger::new(Saver {
            fail: false,
            restored: Some(digest(&input).expect("digest")),
        });
        ledger.restore().expect("verified restore");
        assert!(Persisted::saved((), &ledger, &input).is_ok());
        let changed = object([("intent", string("unsaved-change"))]);
        assert!(Persisted::saved((), &ledger, &changed).is_err());
    }
}
