//! Retain the core's original attempt identity when Graph carries it in MIME
//! rather than an HTTP header. The live adapter still builds every request.
use super::{error, transport::Recorder};
use outreach_canon::Value;
use outreach_core::{
    delivery as d, mailbox as m, mathesis_delivery::StageResult, persistence::Persisted,
    sent_events as sent,
};
pub struct Mailbox<B> {
    pub inner: B,
    pub recorder: Recorder,
}
impl<B> Mailbox<B> {
    fn write<R>(
        &mut self,
        key: Option<&str>,
        action: impl FnOnce(&mut B) -> StageResult<R>,
    ) -> StageResult<R> {
        let count = self.recorder.actions().len();
        self.recorder.operation(key);
        let result = action(&mut self.inner);
        self.recorder.operation(None);
        if self.recorder.actions().len() > count {
            Err(error("Stopped"))
        } else {
            result
        }
    }
}
impl<B: m::Mailbox> m::Mailbox for Mailbox<B> {
    fn settings(&self) -> &Value {
        self.inner.settings()
    }
    fn supports(&self, name: &str) -> bool {
        self.inner.supports(name)
    }
    fn read(&mut self, read: m::Read) -> StageResult<Value> {
        self.inner.read(read)
    }
}
impl<B: sent::Mailbox> sent::Mailbox for Mailbox<B> {
    fn settings(&self) -> &Value {
        self.inner.settings()
    }
    fn verify_owner(&mut self) -> StageResult<String> {
        self.inner.verify_owner()
    }
    fn sent_events_page(
        &mut self,
        since: &str,
        until: &str,
        next: &Value,
    ) -> StageResult<sent::SentPage> {
        self.inner.sent_events_page(since, until, next)
    }
}
impl<B: d::Mailbox> d::Mailbox for Mailbox<B> {
    fn supports(&self, feature: d::MailboxFeature) -> bool {
        self.inner.supports(feature)
    }
    fn attempt_started(&mut self, at: f64) {
        self.inner.attempt_started(at);
    }
    fn observe(&mut self, read: d::MailboxRead) -> StageResult<Value> {
        self.inner.observe(read)
    }
    fn save_draft(&mut self, intent: Persisted<d::DraftIntent>) -> StageResult<Value> {
        let key = intent.intent().key.clone();
        self.write(Some(&key), |b| b.save_draft(intent))
    }
    fn submit(
        &mut self,
        intent: Persisted<d::SendIntent>,
        boundary: &mut dyn d::SendBoundary,
    ) -> StageResult<Value> {
        let key = intent.intent().key.clone();
        self.write(Some(&key), |b| b.submit(intent, boundary))
    }
    fn discard_draft(&mut self, intent: Persisted<d::DraftAttempt>) -> StageResult<Value> {
        let key = intent.intent().key.clone();
        self.write(Some(&key), |b| b.discard_draft(intent))
    }
    fn create_draft(&mut self, intent: Persisted<d::ReplacementIntent>) -> StageResult<Value> {
        let key = intent.intent().key.clone();
        self.write(Some(&key), |b| b.create_draft(intent))
    }
    fn delete_draft(&mut self, intent: Persisted<d::DraftId>) -> StageResult<Value> {
        self.write(None, |b| b.delete_draft(intent))
    }
    fn move_draft(&mut self, intent: Persisted<d::DraftId>) -> StageResult<Value> {
        self.write(None, |b| b.move_draft(intent))
    }
}
