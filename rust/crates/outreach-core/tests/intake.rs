use outreach_canon::{Value, parse};
use outreach_core::{
    Environment, array,
    ingest::Replay,
    mailbox::{Mailbox, Options, Read, advance, attachments},
    mathesis_delivery::{
        DeliveryServices, Ledger, LinkIntent, Persisted, SavedSnapshot, SourceFile, StageResult,
    },
    object, string,
};

struct Inbox(Value);
impl Mailbox for Inbox {
    fn settings(&self) -> &Value {
        &self.0
    }
    fn supports(&self, _: &str) -> bool {
        false
    }
    fn read(&mut self, read: Read) -> StageResult<Value> {
        match read {
            Read::VerifyOwner => Ok(string("owner@example.invalid")),
            Read::Inbox { since, through } => {
                assert_eq!(since, "2026-11-11T08:00:00Z");
                assert_eq!(through, "2026-11-11T10:00:00Z");
                Ok(Value::Array(vec![]))
            }
            _ => unreachable!(),
        }
    }
}

struct NoAttachments;
impl attachments::Inputs for NoAttachments {
    fn assets(&mut self, _: &str) -> StageResult<Value> {
        unreachable!()
    }
    fn download(&mut self, _: &str, _: &str) -> StageResult<Vec<u8>> {
        unreachable!()
    }
    fn upload(
        &mut self,
        _: Vec<attachments::InputFile>,
        _: &str,
        _: &mut Value,
    ) -> StageResult<()> {
        unreachable!()
    }
}

struct Saved(Value);
impl DeliveryServices for Saved {
    fn ledger_tag(&self) -> &str {
        "synthetic"
    }
    fn save(&mut self, tables: &Value) -> StageResult<()> {
        self.0 = tables["pipeline_state"]["rows"][0]["payload"].clone();
        Ok(())
    }
    fn save_forced(&mut self, _: &Value) -> StageResult<SavedSnapshot> {
        unreachable!()
    }
    fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
        unreachable!()
    }
    fn allow(&mut self, _: &str, _: &str) -> bool {
        unreachable!()
    }
    fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
        unreachable!()
    }
}

#[test]
fn null_retained_bounce_saves_cursor_and_notice() -> StageResult<()> {
    let env = Environment {
        config: parse(r#"{"kinds":{"reply":true}}"#)?,
        tables: parse(r#"{"contacts":{"contacts":[]},"refusals":{"refusals":[]}}"#)?,
        workflow: &|_| unreachable!(),
    };
    let tables = parse(
        r#"{"pipeline_state":{"rows":[{"key":"mailbox","payload":{
            "through":"2026-11-11T08:00:00Z","intake_audited":true,
            "bounces":[{"id":"lost-date","conversationId":"thread-lost","receivedDateTime":null,
                        "internetMessageId":null,"subject":null,"sentDateTime":null,
                        "recipient":null,"original_recipient":null,"toRecipients":[],"ccRecipients":[]}],
            "machine_notice_count":3,"machine_notices":[
                {"id":"z","receivedDateTime":"2026-11-11T07:00:00Z"},
                {"id":"a","receivedDateTime":"2026-11-11T07:00:00Z"},{"conversationId":"no-id"}]
        }}]}}"#,
    )?;
    let mut replay = Replay::new(tables, 0, 0., &env, &|_| unreachable!());
    let mut ledger = Ledger::new(Saved(Value::Null));
    advance(
        &mut replay,
        &mut Inbox(parse(
            r#"{"reconciled":true,"live_since":"2026-11-10T00:00:00Z"}"#,
        )?),
        &mut NoAttachments,
        &mut ledger,
        &Options {
            absent: false,
            datetime: "2026-11-11T10:00:00+00:00".into(),
            binding: object([]),
            previous: vec![],
        },
    )?;
    let saved = &ledger.services().0;
    assert_eq!(saved["through"], "2026-11-11T10:00:00Z");
    assert_eq!(saved["bounces"], Value::Array(vec![]));
    assert_eq!(saved["machine_notice_count"], 4);
    let notices = array(&saved["machine_notices"]);
    assert_eq!(
        notices.iter().map(|m| m["id"].as_str()).collect::<Vec<_>>(),
        [Some("lost-date"), None, Some("a"), Some("z")]
    );
    assert_eq!(
        notices[0],
        parse(
            r#"{"id":"lost-date","conversationId":"thread-lost","intake_reason":"machine_notice"}"#
        )?
    );
    Ok(())
}
