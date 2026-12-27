//! Exercise the native intake loop across checkpoints without the Python recorder.
use super::*;
use crate::mathesis_delivery::{
    DeliveryServices, Ledger, LinkIntent, Persisted, SavedSnapshot, SourceFile,
};
use outreach_canon::parse;
use std::cell::Cell;
use std::rc::Rc;

const OWNER: &str = "desk@example.org";
const WRITER: &str = "quill@example.org";
const OTHER: &str = "orin.vale@example.org";
const UNKNOWN: &str = "visitor@example.org";
const ALIAS: &str = "quill.alias@example.org";
const WAITING: &str = "superseded; awaiting selected message";
const FIRST: &str = "2026-10-20T10:00:00Z";
const LATER: &str = "2026-10-20T11:00:00Z";

fn message(id: &str, thread: &str, sender: &str, at: &str) -> Value {
    let mut row = object([
        ("id", string(id)),
        ("conversationId", string(thread)),
        ("internetMessageId", string(format!("<{id}@example.org>"))),
        ("receivedDateTime", string(at)),
        ("subject", string("A question about the blue tiles")),
    ]);
    row["from"]["emailAddress"]["address"] = string(sender);
    if sender == OWNER {
        row["sentDateTime"] = string(at);
    }
    row
}

struct Mail {
    settings: Value,
    inbox: Vec<Value>,
    sent: Vec<Value>,
    threads: BTreeMap<String, Vec<Value>>,
    thread_error: Option<Value>,
    failures: BTreeMap<String, i64>,
    attachment_status: i64,
    reads: Vec<String>,
    staged: Vec<String>,
    remaining: Rc<Cell<usize>>,
    fetches: usize,
    state: Value,
    controlled: bool,
}

impl Mailbox for Mail {
    fn settings(&self) -> &Value {
        &self.settings
    }
    fn supports(&self, name: &str) -> bool {
        matches!(
            name,
            "research_thread" | "attachment_content" | "match_inbound_sent"
        ) || (name == "sent_snapshot" && !self.sent.is_empty())
    }
    fn read(&mut self, read: Read) -> StageResult<Value> {
        match read {
            Read::VerifyOwner => Ok(string(OWNER)),
            Read::Inbox { .. } => Ok(Value::Array(std::mem::take(&mut self.inbox))),
            Read::SentSnapshot => Ok(Value::Array(self.sent.clone())),
            Read::Thread {
                conversation: id,
                bounce_context: None,
            } => {
                self.remaining.set(self.remaining.get() - 1);
                self.reads.push(id.clone());
                if let Some(&status) = self.failures.get(&id) {
                    return Err(StageError {
                        summary: object([
                            ("type", string("HTTPError")),
                            ("http_status", status.into()),
                        ]),
                    });
                }
                if let Some(summary) = &self.thread_error {
                    return Err(StageError {
                        summary: summary.clone(),
                    });
                }
                Ok(Value::Array(self.threads[&id].clone()))
            }
            Read::MatchSent { .. } => Ok(Value::Null),
            Read::Attachment { .. } => {
                self.fetches += 1;
                Err(StageError {
                    summary: object([
                        ("type", string("HTTPError")),
                        ("http_status", self.attachment_status.into()),
                    ]),
                })
            }
            _ => panic!("unexpected mailbox read"),
        }
    }
}

struct Budget<'a>(&'a Cell<usize>);
impl DeliveryServices for Budget<'_> {
    fn ledger_tag(&self) -> &str {
        "fixture"
    }
    fn allow(&mut self, _: &str, _: &str) -> bool {
        self.0.get() > 0
    }
    fn save(&mut self, _: &Value) -> StageResult<()> {
        Ok(())
    }
    fn save_forced(&mut self, _: &Value) -> StageResult<SavedSnapshot> {
        unreachable!()
    }
    fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
        unreachable!()
    }
    fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
        unreachable!()
    }
}

struct Inputs;
impl attachments::Inputs for Inputs {
    fn assets(&mut self, _: &str) -> StageResult<Value> {
        Ok(object([]))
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

fn clock(minute: i64) -> i64 {
    1_792_497_600 + minute * 60
}

impl Mail {
    fn new() -> Self {
        Self {
            settings: parse(r#"{"reconciled":true,"live_since":"2026-09-01T00:00:00Z"}"#).unwrap(),
            inbox: vec![],
            sent: vec![],
            threads: BTreeMap::new(),
            thread_error: None,
            failures: BTreeMap::new(),
            attachment_status: 404,
            reads: vec![],
            staged: vec![],
            remaining: Rc::default(),
            fetches: 0,
            state: parse(r#"{"unmapped":[],"intake_audited":true}"#).unwrap(),
            controlled: false,
        }
    }
    fn seed(&mut self, mut m: Value, reason: &str, age_minutes: i64) {
        m["intake_reason"] = string(reason);
        if age_minutes > 0 {
            m["checked_at"] = clock(-age_minutes).into();
        }
        self.state["unmapped"].as_array_mut().unwrap().push(m);
    }
    fn row(&self, id: &str) -> &Value {
        array(&self.state["unmapped"])
            .iter()
            .find(|m| m["id"] == id)
            .unwrap()
    }
    fn pair(&mut self, thread: &str, reason: &str, age_minutes: i64) -> Value {
        let first = message(thread, thread, WRITER, FIRST);
        let sender = if self.controlled { WRITER } else { ALIAS };
        let later = message(&format!("next-{thread}"), thread, sender, LATER);
        self.seed(first.clone(), reason, age_minutes);
        self.threads.insert(
            thread.into(),
            vec![
                message(
                    &format!("sent-{thread}"),
                    thread,
                    OWNER,
                    "2026-10-20T09:00:00Z",
                ),
                first,
                later.clone(),
            ],
        );
        later
    }
    fn tick(&mut self, minute: i64, limit: usize) -> StageResult<()> {
        self.tick_at(clock(minute), limit)
    }
    fn tick_at(&mut self, now: i64, limit: usize) -> StageResult<()> {
        self.reads.clear();
        let mut tables = parse(
            r#"{
            "contacts":{"contacts":[{"id":"quill","name":"Nira Quill","email":"quill@example.org"},
                                    {"id":"vale","name":"Orin Vale","email":"orin.vale@example.org"}]},
            "refusals":{"refusals":[]}, "submissions":{"papers":[]}
        }"#,
        )?;
        if self.controlled {
            tables["decisions"]["owner_controlled_threads"] =
                Value::Array(vec![string("Nira Quill")]);
        }
        let env = crate::Environment {
            tables,
            config: parse(r#"{"kinds":{"reply":true}}"#)?,
            workflow: &|_| Ok(string("e".repeat(64))),
        };
        let mut r = Replay::new(object([]), 0, now as f64, &env, &|_| unreachable!());
        r.restore()?;
        r.set_state("mailbox", self.state.clone())?;
        let options = Options {
            absent: false,
            datetime: subjects::stamp(now * 1_000_000),
            binding: object([
                ("source_revision", string("b".repeat(40))),
                ("workflow_hash", string("e".repeat(64))),
                ("policy_revision", string("b".repeat(40))),
            ]),
            previous: vec![],
        };
        let remaining = Rc::clone(&self.remaining);
        self.remaining.set(limit);
        let mut ports = Ledger::new(Budget(&remaining));
        let result = advance(&mut r, self, &mut Inputs, &mut ports, &options);
        self.state = r.state("mailbox");
        self.staged = r
            .rows("tasks")
            .iter()
            .map(|t| s(&t["request"]["inputs"]["latest_inbound_message_id"]).to_owned())
            .collect();
        result
    }
}

#[test]
fn covered_checkpoint_keeps_first_position_and_last_value() {
    let mut mail = Mail::new();
    let row = |id, task| object([("id", string(id)), ("task_id", string(task))]);
    mail.state["covered"] = Value::Array(vec![row("z", "old"), row("a", "other"), row("z", "new")]);
    mail.tick(0, 4).unwrap();
    assert_eq!(
        array(&mail.state["covered"]),
        [row("z", "new"), row("a", "other")]
    );
}

fn check_undated_retained(mail: &mut Mail, saved: Value, reason: &str) {
    mail.state["through"] = string(FIRST);
    mail.seed(saved, reason, 1);
    mail.arrival("fresh", OTHER, clock(-5));
    mail.tick(0, 4).unwrap();
    assert_eq!(mail.state["through"], subjects::stamp(clock(0) * 1_000_000));
    assert!(array(&mail.state["unmapped"]).is_empty());
    assert!(array(&mail.state["exit_audit"]).is_empty());
    assert!(mail.staged.iter().any(|id| id == "<fresh@example.org>"));
}

#[test]
fn undated_retained_owner_with_sent_snapshot() {
    let mut mail = Mail::new();
    mail.controlled = true;
    let mut held = message("held", "held", WRITER, FIRST);
    held["receivedDateTime"] = Value::Null;
    mail.sent.push(message("prior", "held", OWNER, FIRST));
    check_undated_retained(&mut mail, held, "owner-controlled");
    assert_eq!(mail.reads, ["fresh"]);
}

#[test]
fn undated_retained_superseded_relisted_with_answer() {
    let mut mail = Mail::new();
    let incoming = message("question", "question", WRITER, FIRST);
    let answer = message("answer", "question", OWNER, LATER);
    mail.sent.push(answer.clone());
    mail.inbox.push(incoming.clone());
    mail.threads
        .insert("question".into(), vec![incoming.clone(), answer]);
    let mut saved = incoming;
    remove(&mut saved, "receivedDateTime");
    check_undated_retained(&mut mail, saved, SUPERSEDED);
    assert_eq!(mail.staged, ["<fresh@example.org>"]);
    let record = &mail.state["no_task"][digest(&string("<question@example.org>")).unwrap()];
    assert_eq!(record["reason"], ANSWERED);
    assert_eq!(record["receivedDateTime"], FIRST);
    assert_eq!(record["sent"], "<answer@example.org>");
}

#[test]
fn undated_retained_denials_relisted_during_cooldown() {
    for status in [401, 403] {
        let mut mail = Mail::new();
        mail.arrival("retry", WRITER, clock(-10));
        let mut saved = mail.inbox[0].clone();
        saved["receivedDateTime"] = Value::Null;
        saved["read_failure_status"] = status.into();
        saved["read_failure_cooldown"] = 900.into();
        check_undated_retained(&mut mail, saved, READ_FAILED);
        assert_eq!(mail.staged, ["<retry@example.org>", "<fresh@example.org>"]);
    }
}

#[test]
fn undated_retained_non_string_cannot_hold_attachments() {
    let mut mail = Mail::new();
    let mut held = message("held", "fresh", OTHER, FIRST);
    held["receivedDateTime"] = 42.into();
    held["attachment_issues"] = Value::Array(vec![]);
    check_undated_retained(&mut mail, held, ATTACHMENTS);
}

fn check_pair(mail: &mut Mail, selected: &str) {
    for minute in [0, 10, 20, 40, 359] {
        mail.tick(minute, 1).unwrap();
        assert_eq!(mail.reads.len(), usize::from(minute == 0));
        let first = mail.row("conv");
        assert_eq!(first["intake_reason"], WAITING);
        assert_eq!(first["checked_at"].as_f64(), Some(clock(0) as f64));
        assert_eq!(first["thread_has_sent"], true);
        assert_eq!(first["sender_registered"], true);
        assert!(first.get("read_failed_at").is_none());
        assert_eq!(mail.row("next-conv")["intake_reason"], selected);
    }
}

#[test]
fn p1_retained_reply_superseded_by_alias() {
    let mut mail = Mail::new();
    let next = mail.pair("conv", BUDGET_REASONS[0], 0);
    mail.inbox.push(next);
    check_pair(&mut mail, UNREGISTERED);
    mail.tick(360, 1).unwrap();
    assert_eq!(mail.reads, ["conv"]);
}

#[test]
fn p2b_retained_reply_behind_owner_hold() {
    let mut mail = Mail::new();
    mail.controlled = true;
    let mut next = mail.pair("conv", BUDGET_REASONS[0], 0);
    next["owner_ids"] = Value::Array(vec![string("quill")]);
    mail.seed(next, "owner-controlled", 5);
    check_pair(&mut mail, "owner-controlled");
}

#[test]
fn p3_manual_reply_to_old_owner_hold_leaves_audit() {
    let mut mail = Mail::new();
    mail.controlled = true;
    let first = message("old", "conv", WRITER, "2026-09-30T12:00:00Z");
    mail.seed(first.clone(), "owner-controlled", 420);
    mail.threads.insert(
        "conv".into(),
        vec![
            message("earlier", "conv", OWNER, "2026-09-29T12:00:00Z"),
            first,
            message("answer", "conv", OWNER, LATER),
        ],
    );
    mail.tick(0, 1).unwrap();
    assert!(array(&mail.state["unmapped"]).is_empty());
    let record = &mail.state["exit_audit"][0];
    assert_eq!(record["id"], "old");
    assert_eq!(record["sent"], "<answer@example.org>");
    assert_eq!(record.as_object().unwrap().len(), 6);
}

#[test]
fn p4_attachment_404_checkpoints_and_cools_down() {
    let mut mail = Mail::new();
    let mut inbound = message("att", "conv", WRITER, LATER);
    mail.inbox.push(inbound.clone());
    inbound["attachments"] = parse(r#"[{"id":"sample","name":"tile.txt"}]"#).unwrap();
    mail.threads.insert(
        "conv".into(),
        vec![message("sent", "conv", OWNER, FIRST), inbound],
    );
    let error = mail.tick(0, 2).unwrap_err();
    assert_eq!(mail.fetches, 1);
    assert_eq!(error.status(), Some(404));
    assert_eq!(
        mail.row("att")["read_failed_at"].as_f64(),
        Some(clock(0) as f64)
    );
    for minute in [10, 20, 359, 360] {
        mail.tick(minute, 2).unwrap();
        assert_eq!(mail.reads.len(), usize::from(minute == 360));
        assert_eq!(mail.fetches, 1 + usize::from(minute == 360));
    }
}

#[test]
fn p6_success_clears_prior_failure() {
    let mut mail = Mail::new();
    let next = mail.pair("conv", READ_FAILED, 60);
    mail.seed(next, UNREGISTERED, 30);
    check_pair(&mut mail, UNREGISTERED);
    assert_eq!(mail.row("next-conv")["sender_registered"], false);
}

#[test]
fn p7_superseded_rows_yield_to_new_alias_on_second_tick() {
    let mut mail = Mail::new();
    let count = 3;
    for i in 0..count {
        let mut next = mail.pair(&format!("conv-{i}"), BUDGET_REASONS[0], 0);
        next["sender_registered"] = false.into();
        next["evidence_checked"] = true.into();
        mail.seed(next, UNREGISTERED, 5);
    }
    let fresh = message("fresh", "fresh", "colleague@example.org", LATER);
    mail.inbox.push(fresh.clone());
    mail.threads.insert(
        "fresh".into(),
        vec![message("earlier", "fresh", OWNER, FIRST), fresh],
    );
    mail.tick(0, count).unwrap();
    assert_eq!(mail.reads, ["conv-0", "conv-1", "conv-2"]);
    assert_eq!(mail.row("fresh")["intake_reason"], BUDGET_REASONS[0]);
    mail.tick(10, count).unwrap();
    assert_eq!(mail.reads, ["fresh"]);
    assert_eq!(mail.row("fresh")["intake_reason"], UNREGISTERED);
    for minute in [20, 359] {
        mail.tick(minute, count).unwrap();
        assert!(mail.reads.is_empty());
    }
}

#[test]
fn p8_legacy_unregistered_sender_wakes_once() {
    let mut mail = Mail::new();
    let latest = mail.pair("conv", UNREGISTERED, 30);
    mail.inbox.push(latest);
    check_pair(&mut mail, UNREGISTERED);
}

impl Mail {
    fn arrival(&mut self, id: &str, sender: &str, at: i64) {
        let row = message(id, id, sender, &subjects::stamp(at * 1_000_000));
        self.inbox.push(row.clone());
        self.threads.insert(
            id.to_owned(),
            vec![message(&format!("sent-{id}"), id, OWNER, FIRST), row],
        );
    }

    fn auth_arrivals() -> Self {
        let mut mail = Self::new();
        mail.arrival("x", WRITER, clock(-10));
        mail.arrival("y", OTHER, clock(-9));
        mail.arrival("u", UNKNOWN, clock(-8));
        mail
    }

    fn prior_denial(visitor: bool) -> Self {
        let mut mail = Self::auth_arrivals();
        if !visitor {
            mail.inbox.pop();
        }
        mail.failures.insert("x".into(), 403);
        assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
        mail.tick(16, 10).unwrap();
        assert_eq!(mail.row("x")["read_denial_continued"], true);
        mail.arrival("z", WRITER, clock(20));
        mail.tick(32, 10).unwrap();
        assert_eq!(mail.reads, ["z", "x"]);
        assert_eq!(mail.row("x")["read_failure_cooldown"], 21600);
        mail
    }

    fn due_recheck() -> Self {
        let mut mail = Self::new();
        let mut g = message("g", "g", UNKNOWN, "2026-10-19T12:00:00Z");
        g["category"] = string("person");
        mail.seed(g.clone(), UNREGISTERED, 420);
        mail.threads.insert("g".into(), vec![g]);
        mail
    }

    fn aged_registered(&mut self) {
        let mut row = message("l", "l", WRITER, "2026-09-30T12:00:00Z");
        row["aged_from"] = string(BUDGET_REASONS[0]);
        row["category"] = string("known-contact");
        row["sender_registered"] = true.into();
        row["evidence_checked"] = true.into();
        self.seed(row, AGED, 1440);
    }

    fn two_bounces() -> Self {
        let mut mail = Self::new();
        for id in ["b1", "b2"] {
            let mut ndr = message(id, id, "mailer-daemon@example.org", LATER);
            ndr["subject"] = string("Undeliverable: A question about the blue tiles");
            mail.inbox.push(ndr.clone());
            ndr["body"]["content"] = string("Final-Recipient: rfc822; lost@example.org");
            mail.threads.insert(id.into(), vec![ndr]);
        }
        mail.failures.insert("b1".into(), 403);
        mail
    }

    fn later_pair(&mut self) {
        self.arrival("z", WRITER, clock(20));
        self.arrival("v", UNKNOWN, clock(21));
        self.tick(32, 10).unwrap();
        assert_eq!(self.reads, ["z", "x", "v"]);
        assert_eq!(self.row("x")["read_failure_cooldown"], 21600);
        assert_eq!(self.staged, ["<z@example.org>"]);
        assert_eq!(self.row("v")["intake_reason"], UNREGISTERED);
        self.tick(48, 10).unwrap();
        assert!(self.reads.is_empty());
    }
}

#[test]
fn incomplete_notice_waits_for_reply_then_retries_exact_read() {
    let mut mail = Mail::new();
    mail.state["machine_notices"] = parse(
        r#"[{"id":"receipt","conversationId":"notice","internetMessageId":null,
             "receivedDateTime":null,"subject":"Retained subject"}]"#,
    )
    .unwrap();
    mail.state["machine_notice_count"] = 1.into();
    mail.arrival("reply", WRITER, clock(-1));
    mail.tick(0, 1).unwrap();
    assert_eq!(mail.reads, ["reply"]);
    assert_eq!(mail.staged, ["<reply@example.org>"]);
    mail.failures.insert("notice".into(), 429);
    assert_eq!(mail.tick(1, 1).unwrap_err().status(), Some(429));
    assert_eq!(mail.reads, ["notice"]);
    mail.tick_at(clock(16) - 1, 1).unwrap();
    assert!(mail.reads.is_empty());
    let notice = &mail.state["machine_notices"][0];
    assert_eq!(notice["read_failure_status"], 429);
    assert!(notice.get("receivedDateTime").is_none());
    mail.failures.clear();
    let mut exact = message("receipt", "notice", "noreply@example.org", LATER);
    exact["subject"] = Value::Null;
    exact["body"]["content"] = string("Final-Recipient: rfc822; lost@example.org");
    mail.threads.insert(
        "notice".into(),
        vec![
            message("other", "notice", "postmaster@example.org", FIRST),
            exact,
        ],
    );
    mail.tick(16, 1).unwrap();
    assert_eq!(mail.reads, ["notice"]);
    assert_eq!(mail.state["machine_notice_count"], 1);
    assert!(array(&mail.state["machine_notices"]).is_empty());
    assert_eq!(mail.state["bounce_count"], 1);
    let bounce = &mail.state["bounces"][0];
    assert_eq!(bounce["id"], "receipt");
    assert_eq!(bounce["subject"], "Retained subject");
    assert_eq!(bounce["recipient"], "lost@example.org");
    assert!(bounce.get("body").is_none());
    assert!(bounce.get("read_failed_at").is_none());
}

#[test]
fn j1_and_j4_registered_retry_precedes_due_rechecks() {
    for controlled in [false, true] {
        let mut mail = Mail::new();
        mail.controlled = controlled;
        for i in 0..6 {
            let id = format!("old{i}");
            let sender = if controlled { WRITER } else { UNKNOWN };
            let reason = if controlled {
                "owner-controlled"
            } else {
                UNREGISTERED
            };
            let row = message(&id, &id, sender, LATER);
            mail.seed(row.clone(), reason, 420);
            mail.threads.insert(id, vec![row]);
        }
        mail.arrival("r", OTHER, clock(-1));
        mail.failures.insert("r".into(), 401);
        assert_eq!(mail.tick(0, 3).unwrap_err().status(), Some(401));
        assert_eq!(mail.reads, ["r"]);
        mail.failures.clear();
        mail.tick(16, 3).unwrap();
        assert_eq!(mail.reads, ["r", "old0", "old1"]);
        assert_eq!(mail.staged, ["<r@example.org>"]);
    }
}

#[test]
fn j2_registered_retry_under_continuous_arrivals() {
    for status in [401, 403] {
        let mut mail = Mail::new();
        mail.arrival("r", WRITER, clock(-1));
        mail.failures.insert("r".into(), status);
        assert_eq!(mail.tick(0, 4).unwrap_err().status(), Some(status));
        mail.failures.clear();
        for tick in 1..=8 {
            for i in 0..3 {
                mail.arrival(&format!("v{tick}x{i}"), UNKNOWN, clock(16 * tick - 3 + i));
            }
            mail.arrival(&format!("n{tick}"), OTHER, clock(16 * tick - 1));
            mail.tick(16 * tick, 4).unwrap();
            assert_eq!(mail.reads.len(), 4);
            assert_eq!(mail.reads[0], format!("n{tick}"));
            assert!(mail.staged.contains(&format!("<n{tick}@example.org>")));
            if tick == 1 {
                assert_eq!(mail.reads[1], "r");
                assert!(mail.staged.contains(&"<r@example.org>".to_owned()));
            }
        }
    }
}

#[test]
fn h3_and_h3b_intermittent_outage() {
    for status in [403, 401] {
        let mut mail = Mail::new();
        for tick in 0..3 {
            let id = format!("x{tick}");
            mail.arrival(&id, WRITER, clock(16 * tick - 1));
            mail.failures.insert(id.clone(), status);
            assert_eq!(mail.tick(16 * tick, 10).unwrap_err().status(), Some(status));
            assert_eq!(mail.reads, [id]);
        }
        mail.arrival("y", OTHER, clock(47));
        mail.tick(48, 10).unwrap();
        assert_eq!(mail.reads, ["y", "x0", "x1"]);
        for id in ["x2", "x1", "x0"] {
            assert_eq!(mail.row(id)["read_failure_cooldown"], 900);
        }
        mail.failures.clear();
        mail.tick(64, 10).unwrap();
        mail.staged.sort();
        assert_eq!(
            mail.staged,
            ["<x0@example.org>", "<x1@example.org>", "<x2@example.org>"]
        );
        assert!(array(&mail.state["unmapped"]).is_empty());
    }
}

#[test]
fn l1_quiet_outage_recovers_after_three_denials() {
    for status in [401, 403] {
        let mut mail = Mail::new();
        mail.arrival("r", WRITER, clock(-1));
        mail.thread_error = Some(object([
            ("type", string("HTTPError")),
            ("http_status", status.into()),
        ]));
        for tick in 0..3 {
            let alarm = mail.tick(tick * 16, 10).err();
            assert_eq!(
                alarm.as_ref().and_then(StageError::status),
                (tick < 2).then_some(status)
            );
            assert!(mail.staged.is_empty());
        }
        mail.thread_error = None;
        mail.tick(48, 10).unwrap();
        assert_eq!(mail.reads, ["r"]);
        assert_eq!(mail.staged, ["<r@example.org>"]);
        assert!(array(&mail.state["unmapped"]).is_empty());
    }
}

#[test]
fn l3_mid_tick_outage_lasts_one_more_tick() {
    for status in [401, 403] {
        let mut mail = Mail::new();
        mail.arrival("y", OTHER, clock(-3));
        mail.arrival("x", WRITER, clock(-2));
        mail.arrival("u", UNKNOWN, clock(-1));
        mail.failures
            .extend([("x".into(), status), ("u".into(), status)]);
        assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(status));
        assert_eq!(mail.reads, ["y", "x", "u"]);
        assert_eq!(mail.staged, ["<y@example.org>"]);
        assert_eq!(mail.row("x")["read_denial_continued"], true);
        mail.failures.clear();
        mail.thread_error = Some(object([
            ("type", string("HTTPError")),
            ("http_status", status.into()),
        ]));
        assert_eq!(mail.tick(16, 10).unwrap_err().status(), Some(status));
        assert!(mail.staged.is_empty());
        mail.thread_error = None;
        mail.tick(32, 10).unwrap();
        assert_eq!(mail.staged, ["<x@example.org>"]);
        assert_eq!(mail.row("u")["intake_reason"], UNREGISTERED);
        assert_eq!(mail.reads.len(), 2);
    }
}

impl Mail {
    fn quiet_tick(&mut self, tick: i64, alarms: &mut usize, status: i64) {
        if let Err(error) = self.tick(16 * tick, 20) {
            assert_eq!(error.status(), Some(status));
            *alarms += 1;
        }
        assert_eq!(
            self.state["through"],
            subjects::stamp(clock(16 * tick) * 1_000_000)
        );
    }
}

fn quiet_recovery(mail: &mut Mail, id: &str, sender: &str, heal: i64) -> (i64, usize) {
    for (key, from, minute) in [("r1", WRITER, -9), ("r2", OTHER, -8), (id, sender, -1)] {
        mail.arrival(key, from, clock(minute));
        mail.failures.insert(key.into(), 403);
    }
    let mut alarms = 0;
    let mut recovered = vec![];
    let mut total = 0;
    for tick in 0..12 {
        if tick == heal {
            mail.failures.remove(id);
        }
        mail.quiet_tick(tick, &mut alarms, 403);
        total += mail.reads.len();
        if tick >= heal && mail.reads.iter().any(|key| key == id) {
            recovered.push(tick);
            assert!(mail.reads.len() <= 3);
            if sender == UNKNOWN {
                assert_eq!(mail.row(id)["intake_reason"], UNREGISTERED);
                assert!(mail.staged.is_empty());
            } else {
                assert_eq!(mail.staged, ["<h@example.org>"]);
            }
        } else {
            assert!(mail.reads.len() <= 2);
        }
    }
    assert_eq!(recovered.len(), 1);
    assert!(recovered[0] <= heal + 4);
    assert!(alarms <= 6);
    (recovered[0], total)
}

#[test]
fn n1_two_denials_registered_heals_at_four() {
    quiet_recovery(&mut Mail::new(), "h", WRITER, 4);
}

#[test]
fn n2_two_denials_guest_heals_at_six() {
    let mut mail = Mail::new();
    let (recovered, mut total) = quiet_recovery(&mut mail, "v", UNKNOWN, 6);
    // Waking both retries at recovery puts them on the six-hour clock.
    for tick in 12..40 {
        mail.tick(tick * 16, 20).unwrap();
        total += mail.reads.len();
        assert!(mail.staged.is_empty());
    }
    assert_eq!((recovered, total), (7, 14));
    assert_eq!(mail.row("v")["intake_reason"], UNREGISTERED);
}

#[test]
fn q9_eight_permanent_401s_rotate_with_recovering_guest() {
    let mut mail = Mail::new();
    for i in 0..8 {
        let key = format!("p{i}");
        mail.arrival(&key, WRITER, clock(i - 30));
        mail.failures.insert(key, 401);
    }
    mail.arrival("v", UNKNOWN, clock(-1));
    mail.failures.insert("v".into(), 403);
    let mut attempts = vec![];
    let mut total = 0;
    for tick in 0..26 {
        if tick == 20 {
            mail.failures.remove("v");
        }
        let alarm = match tick {
            8 => Some(403),
            0..17 => Some(401),
            _ => None,
        };
        let result = mail.tick(16 * tick, 3);
        if let Some(status) = alarm {
            assert_eq!(result.unwrap_err().status(), Some(status));
        } else {
            result.unwrap();
        }
        assert_eq!(
            mail.state["through"],
            subjects::stamp(clock(16 * tick) * 1_000_000)
        );
        total += mail.reads.len();
        assert!(mail.reads.len() <= if tick == 25 { 3 } else { 2 });
        if mail.reads.iter().any(|key| key == "v") {
            attempts.push(tick);
        }
        assert_eq!(
            mail.row("v")["intake_reason"] == UNREGISTERED,
            tick == 25,
            "tick {tick}"
        );
        assert!(mail.staged.is_empty());
    }
    assert_eq!(attempts, [8, 17, 25]);
    assert_eq!(total, 29);
}

#[test]
fn older_backoff_precedes_younger_guest_retry() {
    // Both are due. Group 3 must compare their clocks across retry kinds.
    let mut mail = Mail::new();
    for (key, sender, delay) in [("v", UNKNOWN, 900), ("r", WRITER, 1800)] {
        let mut row = message(key, key, sender, LATER);
        row["read_failure_status"] = 401.into();
        row["read_failure_cooldown"] = delay.into();
        row["checked_at"] = (clock(0) - delay).into();
        row["read_denial_continued"] = true.into();
        mail.seed(row, READ_FAILED, 0);
        mail.failures.insert(key.into(), 401);
    }
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(401));
    assert_eq!(mail.reads, ["r"]);
}

#[test]
fn n11_confirmed_quarantine_due_behind_two_denials() {
    let mut mail = Mail::prior_denial(false);
    assert_eq!(mail.row("x")["read_isolation_confirmed"], true);
    mail.failures = BTreeMap::from([("r1".into(), 403), ("r2".into(), 403)]);
    mail.arrival("r1", WRITER, clock(47));
    mail.arrival("r2", OTHER, clock(47) + 30);
    let mut alarms = 0;
    for tick in 3..26 {
        mail.quiet_tick(tick, &mut alarms, 403);
        assert!(mail.reads.len() <= if tick == 25 { 3 } else { 2 });
        assert_eq!(mail.reads.iter().any(|key| key == "x"), tick == 25);
    }
    assert!(alarms <= 4);
    assert_eq!(mail.staged, ["<x@example.org>"]);
}

#[test]
fn n4_four_denials_rotate_and_back_off() {
    let mut mail = Mail::new();
    let keys = ["p0", "p1", "p2", "p3"];
    for (i, key) in keys.iter().enumerate() {
        mail.arrival(key, WRITER, clock(i as i64 - 9));
        mail.failures.insert((*key).into(), 401);
    }
    let mut alarms = 0;
    let mut attempts = vec![];
    for tick in 0..36 {
        mail.quiet_tick(tick, &mut alarms, 401);
        assert!(mail.reads.len() <= 2);
        attempts.append(&mut mail.reads);
    }
    assert_eq!(attempts[4..8], keys);
    assert!(attempts.len() <= 36);
    assert!(alarms <= 8);
    for key in keys {
        assert_eq!(mail.row(key)["read_failure_cooldown"], 3600);
        assert!(attempts.iter().filter(|id| *id == key).count() >= 5);
    }
}

#[test]
fn n5b_denied_thread_and_bounce_share_backoff() {
    let mut mail = Mail::new();
    mail.arrival("r", WRITER, clock(-1));
    mail.failures = BTreeMap::from([("r".into(), 403), ("b1".into(), 403)]);
    let mut alarms = 0;
    let mut attempts = vec![];
    for tick in 0..60 {
        if tick == 3 {
            mail.inbox
                .push(message("b1", "b1", "postmaster@example.org", LATER));
        }
        mail.quiet_tick(tick, &mut alarms, 403);
        assert!(mail.reads.len() <= 2);
        attempts.append(&mut mail.reads);
    }
    assert!(attempts.len() <= 16, "{attempts:?}");
    assert!(alarms <= 4);
    for key in ["r", "b1"] {
        assert!(attempts.iter().filter(|id| *id == key).count() >= 3);
    }
}

#[test]
fn nbounce_repeat_after_last_due_nonrepeat() {
    let mut mail = Mail::new();
    for i in 0..4 {
        let id = format!("p{i}");
        let mut row = message(&id, &id, WRITER, LATER);
        row["checked_at"] = (clock(0) - 4000 + i).into();
        row["read_failure_status"] = 401.into();
        row["read_failure_cooldown"] = 3600.into();
        row["read_quiet_retry"] = true.into();
        row["read_denial_continued"] = true.into();
        mail.seed(row, READ_FAILED, 0);
        mail.failures.insert(id, 401);
    }
    let mut old = message("old", "old", "postmaster@example.org", LATER);
    old["read_failure_status"] = 401.into();
    old["read_failed_at"] = (clock(0) - 5000).into();
    old["read_quiet_retry"] = true.into();
    let mut other = message("other", "other", "postmaster@example.org", LATER);
    other["read_failure_status"] = 500.into();
    other["read_failed_at"] = (clock(0) - 3000).into();
    mail.state["bounces"] = Value::Array(vec![old.clone(), other]);
    old["body"]["content"] = string("Final-Recipient: rfc822; lost@example.org");
    mail.threads.insert("old".into(), vec![old]);
    mail.failures.insert("other".into(), 500);
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(401));
    assert_eq!(mail.reads, ["p0", "other"]);
    assert_eq!(
        mail.tick_at(clock(0) + 899, 10).unwrap_err().status(),
        Some(401)
    );
    assert_eq!(mail.reads, ["p1", "old"]);
    assert!(
        array(&mail.state["bounces"])
            .iter()
            .any(|b| b["id"] == "old" && b["recipient"] == "lost@example.org")
    );
}

#[test]
fn nprobe_skips_repeat_for_due_quarantine() {
    let mut mail = Mail::new();
    for (key, age) in [("newer", 990), ("older", 1200), ("x", 21600)] {
        mail.arrival(key, WRITER, clock(-60));
        let mut row = mail.inbox.pop().unwrap();
        row["checked_at"] = (clock(0) - age).into();
        row["read_failure_status"] = 403.into();
        if key == "x" {
            row["read_failure_cooldown"] = 21600.into();
            row["read_isolation_confirmed"] = true.into();
        } else {
            mail.failures.insert(key.into(), 403);
            row["read_failure_cooldown"] = 900.into();
            row["read_quiet_retry"] = true.into();
            row["read_denial_continued"] = false.into();
        }
        mail.seed(row, READ_FAILED, 0);
    }
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["older", "x"]);
    assert_eq!(mail.staged, ["<x@example.org>"]);
}

#[test]
fn quiet_isolation_rechecks_once_on_next_success() {
    let mut mail = Mail::prior_denial(false);
    mail.tick(400, 10).unwrap();
    assert_eq!(mail.reads, ["x"]);
    mail.tick(416, 10).unwrap();
    assert!(mail.reads.is_empty());
    mail.arrival("a", OTHER, clock(431));
    mail.tick(432, 10).unwrap();
    assert_eq!(mail.reads, ["a", "x"]);
    mail.arrival("b", OTHER, clock(447));
    mail.tick(448, 10).unwrap();
    assert_eq!(mail.reads, ["b"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 21600);
}

#[test]
fn legacy_quiet_backoff_wakes_after_historical_read() {
    let mut mail = Mail::new();
    mail.arrival("r", WRITER, clock(-60));
    let mut r = mail.inbox.pop().unwrap();
    r["read_failure_status"] = 403.into();
    r["read_failure_cooldown"] = 21600.into();
    mail.seed(r, READ_FAILED, 16);
    let notice = message("notice", "notice", "postmaster@example.org", LATER);
    mail.state["bounces"] = Value::Array(vec![notice.clone()]);
    mail.threads.insert("notice".into(), vec![notice]);
    mail.tick(0, 10).unwrap();
    assert_eq!(mail.reads, ["notice", "r"]);
    assert_eq!(mail.staged, ["<r@example.org>"]);
}

#[test]
fn failed_quiet_probe_keeps_pause_and_short_retry() {
    let mut mail = Mail::new();
    mail.state["bounces"] = Value::Array(
        ["n1", "n2"]
            .into_iter()
            .map(|id| message(id, id, "postmaster@example.org", LATER))
            .collect(),
    );
    mail.arrival("r", WRITER, clock(-1));
    mail.failures
        .extend([("r".into(), 403), ("n1".into(), 500)]);
    for minute in [0, 16] {
        assert_eq!(mail.tick(minute, 10).unwrap_err().status(), Some(403));
        assert_eq!(mail.reads, ["r"]);
    }
    mail.tick(32, 10).unwrap();
    assert_eq!(mail.reads, ["r", "n1"]);
    assert_eq!(mail.row("r")["read_failure_cooldown"], 900);
}

fn quiet_rechecks(local: bool, young: bool) {
    let mut mail = Mail::due_recheck();
    if young {
        mail.seed(message("n", "n", UNKNOWN, LATER), UNREGISTERED, 1);
        mail.state["unmapped"].as_array_mut().unwrap().swap(0, 1);
    }
    mail.controlled = true;
    let mut owner = message("o", "o", WRITER, LATER);
    owner["owner_ids"] = Value::Array(vec![string("quill")]);
    mail.seed(owner.clone(), "owner-controlled", 420);
    mail.threads
        .insert("o".into(), vec![message("so", "o", OWNER, FIRST), owner]);
    if local {
        mail.aged_registered();
    }
    mail.arrival("r", OTHER, clock(-1));
    mail.failures.insert("r".into(), 403);
    for tick in 0..10 {
        let error = mail.tick(tick * 16, 10).err();
        assert_eq!(
            error.as_ref().and_then(StageError::status),
            (tick < 2).then_some(403)
        );
        match tick {
            0 | 1 => assert_eq!(mail.reads, ["r"]),
            2 if young => assert_eq!(mail.reads, ["r", "g", "o"]),
            2 => assert_eq!(mail.reads, ["g", "r", "o"]),
            _ => assert!(mail.reads.is_empty()),
        }
        for id in ["g", "o"] {
            assert_eq!(
                number(&mail.row(id)["checked_at"]),
                clock(if tick < 2 { -420 } else { 32 }) as f64
            );
        }
        if local {
            assert_eq!(number(&mail.row("l")["checked_at"]), clock(-1440) as f64);
        }
        assert_eq!(
            mail.row("r")["read_failure_cooldown"],
            if tick < 2 { 900 } else { 21600 }
        );
        assert_eq!(
            number(&mail.row("r")["read_error_reported_at"]),
            clock(if tick == 0 { 0 } else { 16 }) as f64
        );
    }
}

#[test]
fn k1_quiet_repeat_behind_local_registered_row() {
    quiet_rechecks(true, false);
}

#[test]
fn k1c_quiet_repeat_without_local_row() {
    quiet_rechecks(false, false);
}

#[test]
fn k1n_lead_is_not_due() {
    quiet_rechecks(false, true);
}

#[test]
fn k4_isolated_thread_stays_isolated_on_quiet_retry() {
    let mut mail = Mail::prior_denial(true);
    for tick in 0..12 {
        mail.tick(361 + tick * 16, 10).unwrap();
        match tick {
            1 => assert_eq!(mail.reads, ["u"]),
            2 => assert_eq!(mail.reads, ["x"]),
            _ => assert!(mail.reads.is_empty()),
        }
        assert_eq!(mail.row("x")["read_failure_cooldown"], 21600);
        assert_eq!(
            number(&mail.row("x")["read_error_reported_at"]),
            clock(0) as f64
        );
    }
}

#[test]
fn quiet_401_repeat_stays_due_and_reports_again_at_one_day() {
    let mut mail = Mail::new();
    mail.arrival("r", WRITER, clock(-1));
    mail.failures.insert("r".into(), 401);
    for minute in [0, 16] {
        assert_eq!(mail.tick(minute, 10).unwrap_err().status(), Some(401));
    }
    for minute in [32, 392, 752] {
        mail.tick(minute, 10).unwrap();
        assert_eq!(mail.reads, ["r"]);
        assert_eq!(mail.row("r")["read_failure_cooldown"], 900);
        assert_eq!(
            number(&mail.row("r")["read_error_reported_at"]),
            clock(16) as f64
        );
    }
    assert_eq!(mail.tick(1456, 10).unwrap_err().status(), Some(401));
    mail.failures.insert("r".into(), 403);
    assert_eq!(mail.tick(1816, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.row("r")["read_failure_cooldown"], 900);
}

#[test]
fn h1_bounce_only_outage_reports_each_first_denial() {
    let mut mail = Mail::two_bounces();
    mail.failures.insert("b2".into(), 403);
    mail.arrival("y", OTHER, clock(-5));
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["y", "b1", "b2"]);
    for minute in [16, 32, 48, 64, 80, 96] {
        let status = if minute < 48 { 403 } else { 401 };
        mail.failures.values_mut().for_each(|s| *s = status);
        assert_eq!(mail.tick(minute, 10).unwrap_err().status(), Some(status));
        assert_eq!(mail.reads, [if minute % 32 == 0 { "b2" } else { "b1" }]);
        let row = array(&mail.state["bounces"])
            .iter()
            .find(|b| b["id"] == mail.reads[0])
            .unwrap();
        assert_eq!(row["read_failure_status"], status);
        assert_eq!(row["read_failure_cooldown"], 900);
        assert_eq!(
            row["read_error_reported_at"].as_f64(),
            Some(clock(minute) as f64)
        );
    }
}

#[test]
fn h2_bounces_share_the_thread_denial_limit() {
    let mut mail = Mail::new();
    for i in 0..5 {
        let id = format!("b{i}");
        let mut row = message(&id, &id, "mailer-daemon@example.org", LATER);
        mail.inbox.push(row.clone());
        row["body"]["content"] = string("Final-Recipient: rfc822; lost@example.org");
        mail.threads.insert(id.clone(), vec![row]);
        mail.failures.insert(id, 403);
    }
    mail.state["bounces"] = Value::Array(std::mem::take(&mut mail.inbox));
    mail.arrival("y", OTHER, clock(-3));
    mail.arrival("u", UNKNOWN, clock(-2));
    mail.failures.insert("u".into(), 403);
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["y", "u", "b0"]);
    assert_eq!(mail.tick(16, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["u"]);
    mail.failures.clear();
    mail.tick(32, 10).unwrap();
    assert_eq!(mail.reads, ["u", "b1", "b2", "b3", "b4", "b0"]);
    assert!(
        array(&mail.state["bounces"])
            .iter()
            .all(|row| row["recipient"] == "lost@example.org")
    );
}

#[test]
fn g6_persistent_bounce_403_over_91_ticks() {
    let mut mail = Mail::two_bounces();
    mail.inbox.pop();
    mail.arrival("y", OTHER, clock(-5));
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["y", "b1"]);
    let gaps = parse(include_str!("../../../../../parity/intake_tick_gaps.json")).unwrap();
    let mut now = clock(0);
    let mut due = now + 900;
    let mut attempts = 1;
    for gap in array(&gaps) {
        now += gap.as_i64().unwrap();
        let result = mail.tick_at(now, 10);
        if now < due {
            result.unwrap();
            assert!(mail.reads.is_empty());
        } else {
            if attempts == 1 {
                assert_eq!(result.unwrap_err().status(), Some(403));
            } else {
                result.unwrap();
            }
            assert_eq!(mail.reads, ["b1"]);
            assert_eq!(mail.state["bounces"][0]["read_failure_cooldown"], 21600);
            assert_eq!(
                number(&mail.state["bounces"][0]["read_error_reported_at"]),
                (clock(0) + gaps[0].as_i64().unwrap()) as f64
            );
            due = now + 21600;
            attempts += 1;
        }
    }
    assert_eq!(attempts, 5);
}

fn persistent_bounces(busy: bool) {
    let mut mail = Mail::two_bounces();
    mail.failures.insert("b2".into(), 403);
    mail.arrival("y", OTHER, clock(-5));
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["y", "b1", "b2"]);
    let gaps = parse(include_str!("../../../../../parity/intake_tick_gaps.json")).unwrap();
    let mut now = clock(0);
    let mut attempts = [1; 2];
    let mut due = [now + 900; 2];
    for (index, gap) in array(&gaps).iter().enumerate() {
        now += gap.as_i64().unwrap();
        let id = format!("a{}", index + 1);
        if busy {
            mail.arrival(&id, UNKNOWN, now - 30);
        }
        let result = mail.tick_at(now, 200);
        if index == 0 || (!busy && index == 1) {
            assert_eq!(result.unwrap_err().status(), Some(403));
        } else {
            result.unwrap();
        }
        if busy {
            assert_eq!(mail.reads[0], id);
        }
        for row in array(&mail.state["bounces"]) {
            let i = usize::from(row["id"] == "b2");
            assert!(row["recipient"].is_null());
            if mail.reads.iter().any(|id| row["id"] == id.as_str()) {
                assert!(now >= due[i]);
                attempts[i] += 1;
                due[i] = now + row["read_failure_cooldown"].as_i64().unwrap();
            }
            if attempts[i] >= 4 {
                assert_eq!(row["read_failure_cooldown"], 21600);
            }
        }
    }
    assert!(attempts.iter().all(|count| (5..=7).contains(count)));
}

#[test]
fn k3_two_bounces_quiet() {
    persistent_bounces(false);
}

#[test]
fn k3b_two_bounces_busy() {
    persistent_bounces(true);
}

#[test]
fn alternating_visitor_transition_alarm() {
    let mut mail = Mail::new();
    mail.arrival("v", UNKNOWN, clock(-6));
    mail.failures.insert("v".into(), 403);
    mail.arrival("y", OTHER, clock(-5));
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["y", "v"]);
    for tick in 1..8 {
        if tick % 2 == 0 {
            mail.arrival(&format!("a{tick}"), OTHER, clock(16 * tick - 1));
        }
        let alarm = mail.tick(tick * 16, 10).err();
        assert_eq!(
            alarm.as_ref().and_then(StageError::status),
            (tick == 1).then_some(403)
        );
    }
    assert_eq!(
        number(&mail.row("v")["read_transition_reported_at"]),
        clock(16) as f64
    );
    mail.arrival("z", OTHER, clock(1439));
    mail.tick(1440, 10).unwrap();
    assert_eq!(mail.reads, ["z", "v"]);
    assert_eq!(mail.tick(1456, 10).unwrap_err().status(), Some(403));
    assert_eq!(
        number(&mail.row("v")["read_transition_reported_at"]),
        clock(1456) as f64
    );
}

#[test]
fn alternating_bounce_transition_alarms() {
    let mut mail = Mail::two_bounces();
    mail.failures.insert("b2".into(), 403);
    mail.arrival("y", OTHER, clock(-5));
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    for tick in 1..10 {
        if tick % 2 == 0 {
            mail.arrival(&format!("a{tick}"), UNKNOWN, clock(16 * tick - 1));
        }
        let alarm = mail.tick(tick * 16, 10).err();
        assert_eq!(
            alarm.as_ref().and_then(StageError::status),
            (tick <= 3).then_some(403)
        );
    }
    for row in array(&mail.state["bounces"]) {
        let minute = if row["id"] == "b1" { 16 } else { 48 };
        assert_eq!(
            number(&row["read_transition_reported_at"]),
            clock(minute) as f64
        );
    }
}

#[test]
fn b3_failed_first_read_cannot_establish_item_denial() {
    let mut mail = Mail::prior_denial(false);
    let notice = message("notice", "notice", "postmaster@example.org", LATER);
    mail.state["bounces"] = Value::Array(vec![notice.clone()]);
    mail.threads.insert("notice".into(), vec![notice]);
    mail.failures.extend([("f".into(), 500), ("x".into(), 401)]);
    mail.arrival("f", WRITER, clock(360));
    assert_eq!(mail.tick(400, 10).unwrap_err().status(), Some(500));
    assert_eq!(mail.reads, ["f", "x"]);
    assert_eq!(mail.row("x")["read_failure_status"], 401);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    assert_eq!(mail.row("x")["read_denial_continued"], false);
    mail.failures.clear();
    mail.tick(415, 10).unwrap();
    assert_eq!(mail.reads, ["f", "x", "notice"]);
    assert!(mail.staged.iter().any(|id| id == "<x@example.org>"));
}

#[test]
fn matching_403_after_500_still_needs_a_success_this_tick() {
    let mut mail = Mail::prior_denial(false);
    mail.failures.insert("f".into(), 500);
    mail.arrival("f", WRITER, clock(360));
    assert_eq!(mail.tick(400, 10).unwrap_err().status(), Some(500));
    assert_eq!(mail.reads, ["f", "x"]);
    assert_eq!(mail.row("x")["read_failure_status"], 403);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    assert_eq!(mail.row("x")["read_denial_continued"], false);
}

#[test]
fn changed_status_needs_same_tick_corroboration_before_backoff() {
    let mut mail = Mail::prior_denial(false);
    mail.failures.extend([("f".into(), 500), ("x".into(), 401)]);
    mail.arrival("f", WRITER, clock(360));
    assert_eq!(mail.tick(400, 10).unwrap_err().status(), Some(500));
    mail.failures = BTreeMap::from([("x".into(), 403)]);
    assert_eq!(mail.tick(416, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["f", "x"]);
    assert_eq!(mail.tick(780, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    mail.tick(796, 10).unwrap();
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
}

#[test]
fn c3_changed_status_after_success_is_a_mailbox_failure() {
    let mut mail = Mail::prior_denial(false);
    mail.failures.insert("x".into(), 401);
    mail.arrival("a", WRITER, clock(360));
    assert_eq!(mail.tick(400, 10).unwrap_err().status(), Some(401));
    assert_eq!(mail.reads, ["a", "x"]);
    assert_eq!(mail.row("x")["read_failure_status"], 401);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    assert_eq!(
        mail.row("x")["read_error_reported_at"].as_f64(),
        Some(clock(400) as f64)
    );
    mail.failures.clear();
    mail.tick_at(clock(415) - 1, 10).unwrap();
    assert!(mail.reads.is_empty());
    mail.tick(415, 10).unwrap();
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.staged, ["<x@example.org>"]);
}

#[test]
fn a2_quiet_mailbox_reports_each_first_read_denial() {
    let mut mail = Mail::prior_denial(true);
    mail.failures.insert("u".into(), 401);
    for minute in [400, 416] {
        assert_eq!(mail.tick(minute, 10).unwrap_err().status(), Some(401));
        assert_eq!(mail.reads, ["u"]);
        assert_eq!(
            mail.row("u")["read_error_reported_at"].as_f64(),
            Some(clock(minute) as f64)
        );
    }
    mail.failures.remove("u");
    mail.tick(432, 10).unwrap();
    assert_eq!(mail.reads, ["u", "x"]);
    mail.tick(448, 10).unwrap();
    assert!(mail.reads.is_empty());
}

#[test]
fn d_burst_of_denied_arrivals() {
    let mut mail = Mail::due_recheck();
    for i in 0..4 {
        let id = format!("d{i}");
        mail.arrival(&id, UNKNOWN, clock(i - 10));
        mail.failures.insert(id, 403);
    }
    for i in 0..2 {
        mail.arrival(&format!("h{i}"), UNKNOWN, clock(i - 5));
    }
    for tick in 0..8 {
        mail.arrival(&format!("r{tick}"), OTHER, clock(16 * tick - 1));
        let result = mail.tick(16 * tick, 20);
        if tick <= 3 {
            assert_eq!(result.unwrap_err().status(), Some(403));
        } else {
            result.unwrap();
        }
        if tick < 2 {
            assert_eq!(
                mail.reads[1..],
                [format!("d{}", 2 * tick), format!("d{}", 2 * tick + 1)]
            );
            assert_eq!(mail.row(&mail.reads[1])["read_failure_cooldown"], 900);
        } else if tick == 2 {
            assert_eq!(mail.reads[1..4], ["h0", "h1", "g"]);
            assert_eq!(mail.reads[4..], ["d0", "d1", "d2", "d3"]);
            assert_eq!(
                mail.row("d1")["read_error_reported_at"].as_f64(),
                Some(clock(32) as f64)
            );
        } else if tick == 3 {
            assert_eq!(
                mail.row("d3")["read_error_reported_at"].as_f64(),
                Some(clock(48) as f64)
            );
        }
        assert_eq!(mail.reads[0], format!("r{tick}"));
        assert_eq!(mail.staged, [format!("<r{tick}@example.org>")]);
    }
}

#[test]
fn e_stream_of_denied_arrivals() {
    let mut mail = Mail::due_recheck();
    let mut waiting = BTreeMap::from([("g".to_owned(), 0)]);
    for tick in 0..10 {
        let d = format!("d{tick}");
        let h = format!("h{tick}");
        mail.arrival(&d, UNKNOWN, clock(16 * tick - 2));
        mail.arrival(&h, UNKNOWN, clock(16 * tick - 1));
        mail.failures.insert(d, 403);
        waiting.insert(h, tick);
        assert_eq!(mail.tick(16 * tick, 30).unwrap_err().status(), Some(403));
        for id in &mail.reads {
            waiting.remove(id);
        }
        assert!(
            waiting.values().all(|&arrival| arrival == tick),
            "{tick}: {waiting:?}"
        );
        if tick == 1 {
            assert_eq!(mail.reads, ["h0", "d1", "h1", "g", "d0"]);
            assert_eq!(mail.row("d1")["read_failure_cooldown"], 900);
            assert_eq!(mail.row("d0")["read_failure_cooldown"], 900);
            assert_eq!(mail.row("d0")["read_denial_continued"], false);
        }
    }
    assert!(waiting.is_empty());
}

#[test]
fn s1_persistent_403_on_one_thread() {
    let mut mail = Mail::auth_arrivals();
    mail.failures.insert("x".into(), 403);
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["x"]);
    mail.tick(16, 10).unwrap();
    assert_eq!(mail.reads, ["y", "u", "x"]);
    assert_eq!(mail.staged, ["<y@example.org>"]);
    assert_eq!(mail.row("u")["intake_reason"], UNREGISTERED);
    assert_eq!(mail.row("x")["read_failure_status"], 403);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    assert_eq!(mail.row("x")["read_denial_continued"], true);
    mail.later_pair();
    mail.tick(361, 10).unwrap();
    assert!(mail.reads.is_empty());
    assert_eq!(mail.tick(1442, 10).unwrap_err().status(), Some(403));
    assert!(mail.reads.iter().any(|id| id == "x"));
    mail.tick(15 * 1440, 10).unwrap();
    assert!(mail.reads.is_empty());
    assert_eq!(mail.row("x")["aged_from"], READ_FAILED);
    for id in ["u", "v"] {
        assert_eq!(mail.row(id)["aged_from"], UNREGISTERED);
    }
}

#[test]
fn s2_persistent_403_on_one_attachment() {
    let mut mail = Mail::auth_arrivals();
    mail.attachment_status = 403;
    mail.threads.get_mut("x").unwrap()[1]["attachments"] =
        parse(r#"[{"id":"blocked","name":"tile.txt"}]"#).unwrap();
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["x", "y"]);
    assert_eq!(mail.staged, ["<y@example.org>"]);
    mail.tick(16, 10).unwrap();
    assert_eq!(mail.reads, ["u", "x"]);
    assert_eq!(mail.row("u")["intake_reason"], UNREGISTERED);
    assert_eq!(mail.row("x")["intake_reason"], ATTACHMENT_FAILED);
    assert_eq!(mail.row("x")["read_failure_status"], 403);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    assert_eq!(mail.row("x")["read_denial_continued"], true);
    mail.later_pair();
    assert_eq!(mail.fetches, 3);
}

#[test]
fn g_denied_bounce_does_not_block_recipient_or_registry_evidence() {
    let mut mail = Mail::two_bounces();
    mail.arrival("y", OTHER, clock(-5));
    for minute in [0, 16, 32, 48, 1500] {
        let result = mail.tick(minute, 10);
        if matches!(minute, 0 | 16 | 1500) {
            assert_eq!(result.unwrap_err().status(), Some(403));
        } else {
            result.unwrap();
        }
        if minute == 0 {
            assert_eq!(mail.reads, ["y", "b1", "b2"]);
            assert_eq!(mail.staged, ["<y@example.org>"]);
        } else if matches!(minute, 16 | 1500) {
            assert_eq!(mail.reads, ["b1"]);
        } else {
            assert!(mail.reads.is_empty());
        }
        let bounces = array(&mail.state["bounces"]);
        assert_eq!(bounces.len(), 2);
        let failed = bounces.iter().find(|b| b["id"] == "b1").unwrap();
        let delivered = bounces.iter().find(|b| b["id"] == "b2").unwrap();
        assert_eq!(delivered["recipient"], "lost@example.org");
        assert_eq!(delivered["original_recipient"], "lost@example.org");
        assert_eq!(
            delivered["dsn_fields"]["final-recipient"],
            "rfc822; lost@example.org"
        );
        assert_eq!(failed["read_failure_status"], 403);
        let last = if matches!(minute, 32 | 48) {
            16
        } else {
            minute
        };
        assert_eq!(
            failed["read_failure_cooldown"],
            if minute == 0 { 900 } else { 21600 }
        );
        assert_eq!(failed["read_failed_at"].as_f64(), Some(clock(last) as f64));
        assert_eq!(
            failed["read_error_reported_at"].as_f64(),
            Some(clock(last) as f64)
        );
    }
}

#[test]
fn bounce_retry_follows_untried_bounce_even_on_boundary_replay() {
    let mut mail = Mail::two_bounces();
    for bounce in &mut mail.inbox {
        bounce["receivedDateTime"] = string(subjects::stamp(clock(0) * 1_000_000));
    }
    let replay = mail.inbox[0].clone();
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["b1"]);
    mail.inbox.push(replay);
    mail.tick(15, 10).unwrap();
    assert_eq!(mail.reads, ["b2", "b1"]);
    assert_eq!(array(&mail.state["bounces"]).len(), 2);
}

#[test]
fn bounce_429_pauses_even_after_a_success() {
    let mut mail = Mail::two_bounces();
    mail.failures.insert("b1".into(), 429);
    mail.arrival("y", OTHER, clock(-5));
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(429));
    assert_eq!(mail.reads, ["y", "b1"]);
    assert_eq!(mail.state["bounces"][0]["read_failure_status"], 429);
    mail.tick_at(clock(15) - 1, 10).unwrap();
    assert_eq!(mail.reads, ["b2"]);
}

#[test]
fn legacy_bounce_report_sorts_after_untried_and_allows_inline_recovery() {
    let mut mail = Mail::two_bounces();
    let mut previous = std::mem::take(&mut mail.inbox);
    previous[0]["receivedDateTime"] = string(subjects::stamp(clock(0) * 1_000_000));
    let mut replay = previous[0].clone();
    previous[0]["read_error_reported_at"] = clock(-30).into();
    mail.state["bounces"] = Value::Array(previous);
    mail.inbox.push(replay.clone());
    mail.tick(0, 10).unwrap();
    assert_eq!(mail.reads, ["b2", "b1"]);
    replay["body"]["content"] = string("Final-Recipient: rfc822; gone@example.org");
    mail.inbox.push(replay);
    mail.tick(1, 10).unwrap();
    assert!(mail.reads.is_empty());
    let bounces = array(&mail.state["bounces"]);
    assert_eq!(bounces.len(), 2);
    assert_eq!(bounces[0]["recipient"], "lost@example.org");
    assert_eq!(bounces[1]["recipient"], "gone@example.org");
    assert!(bounces[1].get("read_failed_at").is_none());
}

#[test]
fn first_bounce_alert_pauses_and_moves_behind_older_failures() {
    let mut mail = Mail::two_bounces();
    for row in &mut mail.inbox {
        row["intake_reason"] = string("bounce");
        row["read_failure_status"] = 403.into();
        row["read_failure_cooldown"] = 900.into();
        row["read_failed_at"] = clock(-15).into();
        row["read_error_reported_at"] = clock(-15).into();
    }
    mail.state["bounces"] = Value::Array(std::mem::take(&mut mail.inbox));
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["b1"]);
    mail.tick(15, 10).unwrap();
    assert_eq!(mail.reads, ["b2", "b1"]);
    let recovered = &mail.state["bounces"][0];
    assert_eq!(recovered["recipient"], "lost@example.org");
    assert!(recovered.get("read_failed_at").is_none());
}

#[test]
fn s6_persistent_403_on_bounce_enrichment() {
    let mut mail = Mail::new();
    let mut ndr = message("ndr", "ndr", "mailer-daemon@example.org", LATER);
    ndr["subject"] = string("Undeliverable: A question about the blue tiles");
    mail.inbox.push(ndr);
    mail.failures.insert("ndr".into(), 403);
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["ndr"]);
    mail.arrival("y", OTHER, clock(5));
    mail.tick(16, 10).unwrap();
    assert_eq!(mail.reads, ["y", "ndr"]);
    assert_eq!(mail.staged, ["<y@example.org>"]);
    assert_eq!(mail.tick(32, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["ndr"]);
    let bounce = &mail.state["bounces"][0];
    assert!(bounce["recipient"].is_null());
    assert_eq!(
        bounce["read_error_reported_at"].as_f64(),
        Some(clock(32) as f64)
    );
    assert_eq!(mail.tick(1500, 10).unwrap_err().status(), Some(403));
    assert_eq!(
        mail.state["bounces"][0]["read_error_reported_at"].as_f64(),
        Some(clock(1500) as f64)
    );
}

fn check_auth_cadence(second: bool, local: bool) {
    let gaps = parse(include_str!("../../../../../parity/intake_tick_gaps.json")).unwrap();
    assert_eq!(array(&gaps).len(), 90);
    let mut mail = Mail::auth_arrivals();
    if local {
        mail.aged_registered();
    }
    mail.failures.extend([("x".into(), 403), ("w".into(), 403)]);
    let mut waiting = BTreeMap::from([("y".to_owned(), 0), ("u".to_owned(), 0)]);
    let mut now = clock(0);
    let mut staged = 0;
    let mut attempts = 0;
    for tick in 0..=array(&gaps).len() {
        if tick > 0 {
            now += gaps[tick - 1].as_i64().unwrap();
            let id = format!("a{tick}");
            mail.arrival(&id, UNKNOWN, now - 30);
            waiting.insert(id, tick);
            if tick % 4 == 0 {
                let id = format!("r{tick}");
                mail.arrival(&id, OTHER, now - 20);
                waiting.insert(id, tick);
            }
            if second && tick == 1 {
                mail.arrival("w", WRITER, now - 10);
            }
        }
        let result = mail.tick_at(now, 200);
        if tick == 0 || (second && tick == 1) {
            assert_eq!(result.unwrap_err().status(), Some(403));
        } else {
            result.unwrap();
        }
        staged += mail.staged.len();
        if !second {
            assert!(!mail.reads.iter().any(|key| key == "l"));
            attempts += mail.reads.iter().filter(|key| *key == "x").count();
            assert_eq!(
                mail.row("x")["read_failure_cooldown"],
                if tick < 3 { 900 } else { 21600 }
            );
        }
        for id in &mail.reads {
            waiting.remove(id);
        }
        assert!(
            waiting.values().all(|&arrival| arrival == tick),
            "tick {tick}: {waiting:?}"
        );
    }
    assert!(waiting.is_empty());
    assert_eq!(staged, 1 + 90 / 4);
    if !second {
        assert_eq!(attempts, 6);
    }
}

#[test]
fn c1_one_persistent_403() {
    check_auth_cadence(false, false);
}

#[test]
fn c2_two_persistent_403s() {
    check_auth_cadence(true, false);
}

#[test]
fn k2_cadence_with_local_registered_row() {
    check_auth_cadence(false, true);
}

#[test]
fn k2c_cadence_without_local_row() {
    check_auth_cadence(false, false);
}

#[test]
fn first_denial_pauses_even_after_an_intervening_healthy_tick() {
    let mut mail = Mail::new();
    mail.arrival("x", WRITER, clock(-5));
    mail.failures.insert("x".into(), 403);
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    mail.arrival("healthy", WRITER, clock(5));
    mail.tick(10, 10).unwrap();
    assert_eq!(mail.reads, ["healthy"]);
    assert!(mail.row("x").get("read_denial_continued").is_none());
    let ndr = message("notice", "notice", "postmaster@example.org", LATER);
    mail.state["bounces"] = Value::Array(vec![ndr.clone()]);
    mail.threads.insert("notice".into(), vec![ndr]);
    assert_eq!(mail.tick(15, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    assert_eq!(mail.row("x")["read_denial_continued"], false);
    mail.tick(30, 10).unwrap();
    assert_eq!(mail.reads, ["x", "notice"]);
    assert_eq!(mail.row("x")["read_isolation_confirmed"], true);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 21600);
    assert_eq!(
        number(&mail.row("x")["read_error_reported_at"]),
        clock(15) as f64
    );
    mail.tick(45, 10).unwrap();
    assert_eq!(mail.reads, ["notice"]);
}

#[test]
fn repeat_attachment_denial_needs_other_thread_success_in_this_tick() {
    let mut mail = Mail::new();
    mail.arrival("x", WRITER, clock(-5));
    mail.attachment_status = 401;
    mail.threads.get_mut("x").unwrap()[1]["attachments"] =
        parse(r#"[{"id":"blocked","name":"tile.txt"}]"#).unwrap();
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(401));
    mail.tick(15, 10).unwrap();
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    mail.arrival("healthy", WRITER, clock(18));
    mail.tick(20, 10).unwrap();
    assert_eq!(mail.reads, ["healthy"]);
    mail.tick(30, 10).unwrap();
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    mail.arrival("fresh", WRITER, clock(40));
    mail.tick(45, 10).unwrap();
    assert_eq!(mail.reads, ["fresh", "x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
    mail.arrival("another", WRITER, clock(50));
    mail.tick(60, 10).unwrap();
    assert_eq!(mail.reads, ["another", "x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 21600);
    mail.tick_at(clock(420) - 1, 10).unwrap();
    assert!(mail.reads.is_empty());
    mail.tick(420, 10).unwrap();
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.row("x")["read_failure_cooldown"], 900);
}

#[test]
fn denied_attachment_keeps_status_when_upload_pass_runs_out_of_time() {
    let mut mail = Mail::new();
    mail.arrival("x", WRITER, clock(-5));
    mail.attachment_status = 403;
    mail.threads.get_mut("x").unwrap()[1]["attachments"] =
        parse(r#"[{"id":"blocked","name":"tile.txt"}]"#).unwrap();
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    let failed = mail.row("x").clone();
    mail.tick(15, 1).unwrap();
    assert_eq!(mail.reads, ["x"]);
    assert_eq!(mail.fetches, 1);
    assert_eq!(mail.row("x"), &failed);
}

#[test]
fn inclusive_bounce_replay_respects_cooldown_and_report_clock() {
    let mut mail = Mail::new();
    let mut ndr = message(
        "notice",
        "notice",
        "postmaster@example.org",
        &subjects::stamp(clock(0) * 1_000_000),
    );
    mail.failures.insert("notice".into(), 403);
    mail.inbox.push(ndr.clone());
    assert_eq!(mail.tick(0, 10).unwrap_err().status(), Some(403));
    mail.inbox.push(ndr.clone());
    mail.arrival("visitor", UNKNOWN, clock(5));
    mail.tick(10, 10).unwrap();
    assert_eq!(mail.reads, ["visitor"]);
    mail.tick_at(clock(15) - 1, 10).unwrap();
    assert!(mail.reads.is_empty());
    assert_eq!(mail.tick(15, 10).unwrap_err().status(), Some(403));
    assert_eq!(mail.reads, ["notice"]);
    mail.tick(1425, 10).unwrap();
    assert_eq!(mail.reads, ["visitor", "notice"]);
    mail.tick_at(clock(1440) - 1, 10).unwrap();
    assert!(mail.reads.is_empty());
    mail.tick(1440, 10).unwrap();
    assert_eq!(mail.reads, ["notice"]);
    assert_eq!(
        number(&mail.state["bounces"][0]["read_transition_reported_at"]),
        clock(15) as f64
    );
    mail.failures.clear();
    ndr["body"]["content"] = string("Final-Recipient: rfc822; lost@example.org");
    mail.threads.insert("notice".into(), vec![ndr]);
    mail.tick(1441, 10).unwrap();
    assert!(mail.reads.is_empty());
    mail.tick_at(clock(1800) - 1, 10).unwrap();
    assert_eq!(mail.reads, ["visitor"]);
    mail.tick(1800, 10).unwrap();
    assert_eq!(mail.reads, ["notice"]);
    let bounces = array(&mail.state["bounces"]);
    assert_eq!(bounces.len(), 1);
    assert_eq!(bounces[0]["recipient"], "lost@example.org");
    assert!(
        !bounces[0]
            .as_object()
            .unwrap()
            .keys()
            .any(|k| k.starts_with("read_"))
    );
}

fn q1_replies() -> Mail {
    let mut mail = Mail::new();
    for id in ["reply-0", "reply-1", "reply-2"] {
        let reply = message(id, id, WRITER, LATER);
        mail.inbox.push(reply.clone());
        mail.threads.insert(
            id.into(),
            vec![message(&format!("sent-{id}"), id, OWNER, FIRST), reply],
        );
    }
    mail
}

fn assert_q1_recovery(mail: &mut Mail, order: [&str; 3]) {
    mail.thread_error = None;
    mail.tick(15, 3).unwrap();
    assert_eq!(mail.reads, order);
    assert!(array(&mail.state["unmapped"]).is_empty());
    assert_eq!(mail.staged, order.map(|id| format!("<{id}@example.org>")));
}

#[test]
fn q1_auth_failure_stops_reads_until_next_tick() {
    for status in [401, 403] {
        let mut mail = q1_replies();
        mail.thread_error = Some(object([
            ("type", string("HTTPError")),
            ("http_status", status.into()),
        ]));
        assert_eq!(mail.tick(0, 3).unwrap_err().status(), Some(status));
        assert_eq!(mail.reads, ["reply-0"]);
        assert!(mail.staged.is_empty());
        assert_eq!(mail.row("reply-0")["intake_reason"], READ_FAILED);
        assert_eq!(
            mail.row("reply-0")["checked_at"].as_f64(),
            Some(clock(0) as f64)
        );
        for id in ["reply-1", "reply-2"] {
            assert_eq!(mail.row(id)["intake_reason"], BUDGET_REASONS[0]);
            assert_eq!(
                mail.row(id)["category_reason"],
                format!("Thread reads paused after HTTP {status}")
            );
        }
        assert_eq!(mail.row("reply-0")["read_failure_status"], status);
        assert_q1_recovery(&mut mail, ["reply-1", "reply-2", "reply-0"]);
    }
}

#[test]
fn q1_json_decode_retries_at_fifteen_minutes() {
    let mut mail = q1_replies();
    mail.thread_error = Some(object([("type", string("JSONDecodeError"))]));
    assert!(mail.tick(0, 3).unwrap_err().is_a("JSONDecodeError"));
    assert_eq!(mail.reads.len(), 3);
    assert!(mail.staged.is_empty());
    mail.thread_error = None;
    mail.tick(14, 3).unwrap();
    assert!(mail.reads.is_empty());
    assert_q1_recovery(&mut mail, ["reply-0", "reply-1", "reply-2"]);
}

#[test]
fn q1_only_message_specific_failures_wait_six_hours() {
    for code in [400, 401, 403, 404, 408, 409, 410, 429, 503] {
        let error = StageError {
            summary: object([("type", string("HTTPError")), ("http_status", code.into())]),
        };
        assert_eq!(
            mailbox_failure(&error).is_some(),
            matches!(code, 401 | 403 | 429)
        );
        let delay = if matches!(code, 400 | 404 | 410) {
            RECHECK
        } else {
            FAILURE_RECHECK
        };
        assert_eq!(failure_cooldown(&error, false), delay);
        assert_eq!(failure_cooldown(&error, true), delay);
    }
    for field in ["reason", "message"] {
        let error = StageError {
            summary: object([
                ("type", string("ValueError")),
                (field, string(PAGINATION_LIMIT)),
            ]),
        };
        assert_eq!(failure_cooldown(&error, false), RECHECK);
    }
    for kind in [
        "GateError",
        "JSONDecodeError",
        "UnicodeDecodeError",
        "ValueError",
    ] {
        let error = StageError {
            summary: object([
                ("type", string(kind)),
                ("message", string("invalid response")),
            ]),
        };
        assert_eq!(
            failure_cooldown(&error, false),
            if kind == "GateError" {
                RECHECK
            } else {
                FAILURE_RECHECK
            }
        );
    }
}

#[test]
fn q1_attachment_decode_distinguishes_content_from_response_encoding() {
    for (text, reason) in [
        ("!!!!", "Only base64 data is allowed"),
        ("=AAA", "Leading padding not allowed"),
        ("AAAA=", "Excess padding not allowed"),
        ("AA=Z", "Discontinuous padding not allowed"),
        ("AA==Z", "Excess data after padding"),
        ("AA=", "Incorrect padding"),
        (
            "A",
            "Invalid base64-encoded string: number of data characters (1) cannot be 1 more than a multiple of 4",
        ),
    ] {
        let error = attachments::decode(text).unwrap_err();
        assert_eq!(error.summary["message"], reason);
        assert_eq!(failure_cooldown(&error, true), RECHECK);
        assert_eq!(failure_cooldown(&error, false), FAILURE_RECHECK);
    }
    let error = attachments::decode("\u{fffd}").unwrap_err();
    assert_eq!(failure_cooldown(&error, true), FAILURE_RECHECK);
    assert_eq!(attachments::decode("YQ==").unwrap(), b"a");
    assert_eq!(attachments::decode("YWI=").unwrap(), b"ab");
    assert_eq!(attachments::decode("YWJj").unwrap(), b"abc");
}

#[test]
fn q2f_same_tick_registered_predecessor_stays_in_attention() {
    let mut mail = Mail::new();
    let first = message("conv", "conv", WRITER, FIRST);
    let latest = message("next-conv", "conv", ALIAS, LATER);
    mail.inbox = vec![first.clone(), latest.clone()];
    mail.threads.insert(
        "conv".into(),
        vec![
            message("sent", "conv", OWNER, "2026-10-20T09:00:00Z"),
            first,
            latest,
        ],
    );
    check_pair(&mut mail, UNREGISTERED);
    assert_eq!(mail.row("conv")["category"], "known-contact");
    assert_eq!(mail.row("conv")["contact_id"], "quill");
    assert_eq!(mail.row("next-conv")["superseded_registered"], true);
    assert!(!truth(&mail.state["no_task"]));
    assert!(mail.staged.is_empty());
    // A due alias missing from the thread must not trigger a second read
    // or make the earlier registered message eligible for an automatic reply.
    mail.threads.get_mut("conv").unwrap().pop();
    mail.tick(360, 1).unwrap();
    assert_eq!(mail.reads, ["conv"]);
    assert_eq!(mail.row("conv")["intake_reason"], WAITING);
    assert_eq!(mail.row("next-conv")["intake_reason"], MISSING_READBACK);
    assert!(mail.staged.is_empty());
    mail.tick(370, 1).unwrap();
    assert!(mail.reads.is_empty());
}

#[test]
fn q8_old_no_task_exits_preserve_reason_and_selection() {
    let mut mail = Mail::new();
    let old = "2026-10-06T11:59:59Z";
    let boundary = "2026-10-06T12:00:00Z";
    let first = message("alias", "alias", ALIAS, old);
    let latest = message("later", "alias", "visitor@example.org", boundary);
    mail.inbox = vec![
        message("own", "own", OWNER, old),
        message("boundary", "boundary", OWNER, boundary),
        first.clone(),
        latest.clone(),
    ];
    mail.threads.insert("alias".into(), vec![first, latest]);
    mail.tick(0, 1).unwrap();
    let exits = array(&mail.state["exit_audit"]);
    assert_eq!(exits.len(), 2);
    assert_eq!(exits[0]["id"], "own");
    assert_eq!(exits[0]["reason"], "mailbox owner is the sender");
    assert_eq!(exits[1]["id"], "alias");
    assert_eq!(exits[1]["selected"], "<later@example.org>");
    let recent = mail.state["no_task"].as_object().unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent.values().next().unwrap()["remote_id"], "boundary");
}

#[test]
fn q6_due_superseded_rechecks_follow_fresh_alias() {
    let mut mail = Mail::new();
    for i in 0..3 {
        let mut next = mail.pair(&format!("due-{i}"), WAITING, 420);
        let first = mail.state["unmapped"]
            .as_array_mut()
            .unwrap()
            .last_mut()
            .unwrap();
        first["sender_registered"] = true.into();
        first["thread_has_sent"] = true.into();
        next["sender_registered"] = false.into();
        next["evidence_checked"] = true.into();
        next["thread_has_sent"] = true.into();
        next["superseded_registered"] = true.into();
        mail.seed(next, UNREGISTERED, 60);
    }
    let fresh = message("fresh", "fresh", "colleague@example.org", LATER);
    mail.inbox.push(fresh.clone());
    mail.threads.insert(
        "fresh".into(),
        vec![message("earlier", "fresh", OWNER, FIRST), fresh],
    );
    mail.tick(0, 3).unwrap();
    assert_eq!(mail.reads, ["fresh", "due-0", "due-1"]);
    assert_eq!(mail.row("fresh")["intake_reason"], UNREGISTERED);
    mail.tick(15, 3).unwrap();
    assert_eq!(mail.reads, ["due-2"]);
    for i in 0..3 {
        assert_eq!(mail.row(&format!("due-{i}"))["intake_reason"], WAITING);
    }
}

#[test]
fn selected_attachment_hold_preserves_superseded_evidence() {
    let mut mail = Mail::new();
    let mut latest = mail.pair("conv", WAITING, 5);
    let first = &mut mail.state["unmapped"][0];
    first["sender_registered"] = true.into();
    first["evidence_checked"] = true.into();
    latest["checked_at"] = clock(0).into();
    latest["attachment_issues"] = parse(r#"[{"name":"tile.txt"}]"#).unwrap();
    mail.seed(latest, ATTACHMENTS, 0);
    for minute in [0, 355] {
        mail.tick(minute, 1).unwrap();
        assert!(mail.reads.is_empty());
        let row = mail.row("conv");
        assert_eq!(row["intake_reason"], WAITING);
        assert_eq!(row["checked_at"].as_i64(), Some(clock(-5)));
        assert_eq!(row["sender_registered"], true);
        assert_eq!(row["evidence_checked"], true);
        assert_eq!(mail.row("next-conv")["intake_reason"], ATTACHMENTS);
    }
    mail.tick(360, 1).unwrap();
    assert_eq!(mail.reads, ["conv"]);
    assert_eq!(mail.row("conv")["intake_reason"], WAITING);
    assert_eq!(mail.row("next-conv")["intake_reason"], UNREGISTERED);
}
