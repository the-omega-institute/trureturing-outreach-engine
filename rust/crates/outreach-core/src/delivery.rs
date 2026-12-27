//! Offline reviewed mail delivery. Python is the sole production writer.
//! The mailbox preflight port owns fresh Graph evidence (including the
//! once-per-correspondent Mathesis check); core owns routing and durable intent.
mod drafts;
pub mod mathesis;
pub mod owner_drafts;
mod queue;
use crate::sandbox_pool::{error_text, remove};
use crate::{
    ingest::Replay,
    mathesis_delivery::{DeliveryPorts, StageError, StageResult},
    persistence::Persisted,
    *,
};
use outreach_canon::digest;
pub(crate) use queue::journal_entries;
use std::collections::BTreeSet;

pub const SEND_GUARD_REASON: &str =
    "Unsent owner draft to the same recipient exists; consolidate before sending";
pub enum MailboxFeature {
    TrackedSend,
    BatchReadback,
    DraftsFor,
    RecipientHistory,
    Message,
    SentItems,
    DraftsFolder,
    DeletedFolder,
    VerifyOwner,
    Matches,
    OwnDraft,
    Thread,
    ConversationMessages,
    Find,
    Messages,
    CreateDraft,
    DeleteDraft,
    MoveDraft,
}
impl MailboxFeature {
    pub fn name(&self) -> &'static str {
        match self {
            Self::TrackedSend => "submit_tracked",
            Self::BatchReadback => "prepare_sent_readback",
            Self::DraftsFor => "drafts_for",
            Self::RecipientHistory => "recipient_history",
            Self::Message => "message",
            Self::SentItems => "sent_items",
            Self::DraftsFolder => "drafts_folder_id",
            Self::DeletedFolder => "deleted_items_folder_id",
            Self::VerifyOwner => "verify_owner",
            Self::Matches => "matches",
            Self::OwnDraft => "own_draft",
            Self::Thread => "thread",
            Self::ConversationMessages => "conversation_messages",
            Self::Find => "find",
            Self::Messages => "messages",
            Self::CreateDraft => "create_draft",
            Self::DeleteDraft => "delete_draft",
            Self::MoveDraft => "move_draft_to_deleted",
        }
    }
}
pub enum MailboxRead {
    PrepareSentReadback(Value),
    Preflight {
        packet: Value,
        request: Value,
        allow_draft: Option<String>,
    },
    Lookup {
        packet: Value,
        key: String,
    },
    LegacyNotSent {
        packet: Value,
        key: String,
    },
    Find {
        folder: String,
        key: String,
    },
    DraftsFor(String),
    RecipientHistory(String),
    Thread(String),
    /// Complete, fully paginated conversation inventory across all folders.
    ConversationMessages(String),
    Message(String),
    SentItems(Option<f64>),
    DraftsFolder,
    DeletedFolder,
    VerifyOwner,
    Matches {
        draft: Value,
        packet: Value,
    },
    OwnDraft {
        draft: Value,
        packet: Value,
        key: String,
    },
    Messages(String),
}
pub struct SendIntent {
    pub packet: Value,
    pub key: String,
}
pub struct DraftAttempt {
    pub packet: Value,
    pub key: String,
}
pub struct DraftIntent {
    pub packet: Value,
    pub key: String,
    pub recovery: bool,
}
pub struct ReplacementIntent {
    pub packet: Value,
    pub key: String,
    pub replacing: String,
}
pub struct DraftId {
    pub remote_id: String,
}
pub trait SendBoundary {
    fn before_send(&mut self, draft: &str) -> StageResult<()>;
}
/// Draft writes and automatic sends have separate capabilities. All writes
/// consume a durable permit (snapshot or verified send journal); reads cannot
/// authorize an automatic retry.
/// ```compile_fail
/// use outreach_core::{delivery::{Mailbox,DraftIntent,SendBoundary},persistence::Persisted};
/// fn owner_cannot_send(box_:&mut impl Mailbox,draft:Persisted<DraftIntent>,boundary:&mut dyn SendBoundary) {
///     box_.submit(draft,boundary);
/// }
/// ```
pub trait Mailbox {
    fn supports(&self, feature: MailboxFeature) -> bool;
    fn attempt_started(&mut self, at: f64);
    /// Instrumentation only: the adapter supplies time and owns log output.
    fn readback_clock(&mut self) -> f64 {
        0.
    }
    fn record_readback(&mut self, _task: &str, _seconds: f64) {}
    fn observe(&mut self, read: MailboxRead) -> StageResult<Value>;
    fn save_draft(&mut self, intent: Persisted<DraftIntent>) -> StageResult<Value>;
    fn submit(
        &mut self,
        intent: Persisted<SendIntent>,
        boundary: &mut dyn SendBoundary,
    ) -> StageResult<Value>;
    fn discard_draft(&mut self, intent: Persisted<DraftAttempt>) -> StageResult<Value>;
    fn create_draft(&mut self, intent: Persisted<ReplacementIntent>) -> StageResult<Value>;
    fn delete_draft(&mut self, intent: Persisted<DraftId>) -> StageResult<Value>;
    fn move_draft(&mut self, intent: Persisted<DraftId>) -> StageResult<Value>;
}
/// Contact registration/rendering stays at its existing data-repository boundary.
/// A successful call returns today's contact table, after checking the supplied
/// fresh mailbox evidence; it never supplies task or queue rows.
pub trait MailRegistry {
    fn register(&mut self, evidence: &Value) -> StageResult<Option<Value>>;
}
#[derive(Default)]
pub struct Options {
    pub absent: bool,
    pub previous: Vec<String>,
    pub queue_now: f64,
    pub journal_receipts: Vec<Value>,
}
fn num(v: &Value) -> f64 {
    v.as_f64().unwrap_or(0.)
}
fn check(ok: bool, reason: &str) -> StageResult<()> {
    Ok(validation::require(ok, reason)?)
}
fn packet_ref(row: &Value) -> &Value {
    fallback(&[
        &row["data"]["packet_override"],
        &row["data"]["result"]["packet"],
    ])
}
fn packet(row: &Value) -> Value {
    packet_ref(row).clone()
}
fn addresses(packet: &Value) -> BTreeSet<String> {
    array(&packet["to"])
        .iter()
        .chain(array(&packet["cc"]))
        .map(|v| casefold(s(v).trim()))
        .filter(|s| !s.is_empty())
        .collect()
}
fn address(v: &Value) -> String {
    if v.is_string() {
        casefold(s(v).trim())
    } else {
        casefold(s(fallback(&[&v["emailAddress"]["address"], &v["address"]])).trim())
    }
}
fn attempt_key(m: &Value) -> Value {
    if truth(&m["attempt_key"]) {
        return m["attempt_key"].clone();
    }
    array(&m["internetMessageHeaders"])
        .iter()
        .find(|h| {
            casefold(s(&h["name"])) == "x-outreach-attempt"
                && h["value"].is_string()
                && truth(&h["value"])
        })
        .map(|h| h["value"].clone())
        .unwrap_or(Value::Null)
}
fn binding(row: &Value) -> Value {
    let d = &row["data"];
    object([
        ("task_revision", row["revision"].clone()),
        ("result", d["result"].clone()),
        ("packet", packet(row)),
        ("review", d["review"].clone()),
        ("request_inputs", row["request"]["inputs"].clone()),
        ("thread_inputs", d["thread_inputs"].clone()),
        ("mailbox_history", d["mailbox_history"].clone()),
        (
            "draft_revision_requests",
            d["draft_revision_requests"].clone(),
        ),
        ("draft_revision_intent", d["draft_revision_intent"].clone()),
        (
            "reason",
            fallback(&[&d["last_error"], &d["reason"]]).clone(),
        ),
    ])
}
fn blocker_binding(row: &Value, workflow: &Value, tables: &Value) -> StageResult<Value> {
    let ownership = Value::Array(
        array(&tables["contacts"]["contacts"])
            .iter()
            .map(|r| {
                object([
                    ("id", r["id"].clone()),
                    ("name", r["name"].clone()),
                    ("email", r["email"].clone()),
                    ("relationship", r["relationship"].clone()),
                    ("owner_controlled", r["owner_controlled"].clone()),
                    ("hub_owner_controlled", r["hub"]["owner_controlled"].clone()),
                ])
            })
            .collect(),
    );
    let mut binding = object([
        ("task_revision", row["revision"].clone()),
        ("packet_hash", string(digest(&packet(row))?)),
        ("review_hash", string(digest(&row["data"]["review"])?)),
        ("workflow", workflow.clone()),
        ("decisions_hash", string(digest(&tables["decisions"])?)),
        ("contacts_hash", string(digest(&ownership)?)),
        ("refusals_hash", string(digest(&tables["refusals"])?)),
        (
            "mailbox_observation",
            results::effective_inputs(row)["mailbox_observation"].clone(),
        ),
        (
            "mailbox_history_hash",
            string(digest(&row["data"]["mailbox_history"])?),
        ),
    ]);
    let inputs = &row["request"]["inputs"];
    if !inputs["converted_firstcontact"].is_null() {
        let thread = array(&tables["threads"]["lines"])
            .iter()
            .find(|line| line["id"] == inputs["thread_record"]["id"])
            .unwrap_or(&Value::Null);
        binding["thread_hash"] = string(digest(thread)?);
    }
    Ok(binding)
}
fn deterministic_blocker(e: &StageError) -> bool {
    if e.summary["type"] != "GateError" {
        return false;
    }
    let reason = error_text(e);
    ["Mail workflow changed; re-review the current version",
     "Mail review no longer binds the exact result; re-review",
     "Mail requires exact independent review",
     "Mail ownership or decision route changed",
     "Recipient has an active table-3 boundary",
     REFUSAL_INVITATION_BLOCKER,
     "Historical thread is closed or declined",
     "Owner-controlled line: register incoming facts only; preserve user work",
     "Owner-controlled participant in thread: register incoming facts only; preserve user work"].contains(&reason.as_str())
     || reason.starts_with("Current conversation has an active table-3 refusal: ")
     || reason.starts_with("Historical thread blocked by active table-3 refusal: ")
     || (reason.starts_with("Actual Sent to ") && reason.ends_with(" after the latest incoming message in another conversation; re-check whether this reply is still needed"))
}
fn due(r: &Replay<'_>, lane: &str, id: &Value, b: &Value) -> StageResult<bool> {
    let saved = r.state(&format!("recheck:{lane}:{}", s(id)));
    Ok(saved["binding"] != digest(b)? || r.now >= num(&saved["next_at"]))
}
fn defer(r: &mut Replay<'_>, lane: &str, id: &Value, b: &Value, seconds: f64) -> StageResult<()> {
    r.set_state(
        &format!("recheck:{lane}:{}", s(id)),
        object([
            ("binding", string(digest(b)?)),
            ("checked_at", r.clock_value.clone()),
            ("next_at", outreach_canon::float(r.now + seconds)?),
        ]),
    )?;
    Ok(())
}
fn failed(
    r: &mut Replay<'_>,
    ports: &mut impl DeliveryPorts,
    id: &Value,
    e: &StageError,
    terminal: bool,
) -> StageResult<()> {
    let row = r.task(id)?;
    let mut d = row["data"].clone();
    let text = error_text(e);
    let text = if text.is_empty() {
        s(&e.summary["type"]).into()
    } else {
        text
    };
    d["last_error"] = string(text.chars().take(300).collect::<String>());
    remove(&mut d, "delivery_blocker");
    r.clear_state(&format!("recheck:delivery-blocker:{}", s(id)))?;
    if terminal {
        d["hold_reason"] = string(&text);
        d["hold_kind"] = string("delivery-terminal");
    }
    if terminal || d != row["data"] || !text.starts_with(paper_held::RECIPIENT_BLOCK) {
        r.update(&row, if terminal { "held" } else { s(&row["state"]) }, d)?;
    }
    let row = r.task(id)?;
    if row["state"] == "owner-draft"
        && !truth(&row["data"]["draft_receipt"])
        && !truth(&row["data"]["sent_receipt"])
    {
        defer(r, "owner-draft", id, &binding(&row), 1800.)?;
    }
    if !terminal && deterministic_blocker(e) {
        let hash = (r.environment.workflow)(s(&row["kind"]))?;
        let mut b = blocker_binding(&row, &hash, &r.environment.tables)?;
        b["task_revision"] = (row["revision"].as_i64().unwrap_or(0) + 1).into();
        let mut d = row["data"].clone();
        d["delivery_blocker"] = object([("reason", string(&text)), ("binding", b.clone())]);
        r.update(&row, s(&row["state"]), d)?;
        defer(r, "delivery-blocker", id, &b, 21600.)?;
    }
    if owner_drafts::held_candidate(&row) {
        defer_held_owner(r, &row)?;
    }
    ports.save(&r.tables)
}
fn terminal(
    e: &StageError,
    r: &Replay<'_>,
    box_: &mut impl Mailbox,
    row: &Value,
    p: &Value,
) -> bool {
    if e.summary["type"] != "GateError" {
        return false;
    }
    let d = &row["data"];
    if row["state"] == "owner-draft" {
        if [
            "draft_receipt",
            "draft_intent",
            "draft_revision_intent",
            "stale_draft_conflict",
        ]
        .iter()
        .any(|k| truth(&d[*k]))
            || !queue::attempt(r, &row["id"]).is_null()
        {
            return false;
        }
    } else if row["state"] != "awaiting-mailbox" {
        return false;
    }
    let text = error_text(e);
    if text.starts_with(paper_held::RECIPIENT_BLOCK) || text == paper_held::THREAD_DISENGAGED {
        return true;
    }
    if [
        "A newer incoming message requires a new reply/review",
        "Reply-all recipients differ from the latest incoming message",
        "Actual Sent changed or its source identity was not captured",
    ]
    .contains(&text.as_str())
        || text.starts_with("Current conversation has an active table-3 refusal: ")
        || text == REFUSAL_INVITATION_BLOCKER
        || text.starts_with("Mathesis was already introduced to this correspondent")
        || owner_drafts::newer_elsewhere(&text)
    {
        return true;
    }
    if text == "A server draft already exists; preserve the user draft" {
        let (ids, keys) = own_refs(r, row);
        return box_
            .observe(MailboxRead::Thread(s(&p["thread_id"]).into()))
            .ok()
            .is_some_and(|rows| {
                array(&rows).iter().any(|m| {
                    truth(&m["isDraft"])
                        && truth(&m["id"])
                        && !ids.contains(s(&m["id"]))
                        && !keys.contains(s(&attempt_key(m)))
                })
            });
    }
    false
}
fn own_refs(r: &Replay<'_>, row: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut ids = BTreeSet::new();
    let mut keys = BTreeSet::new();
    let a = queue::attempt(r, &row["id"]);
    if truth(&a["key"]) {
        keys.insert(s(&a["key"]).into());
    }
    if truth(&row["data"]["draft_receipt"]["remote_id"]) {
        ids.insert(s(&row["data"]["draft_receipt"]["remote_id"]).into());
    }
    for e in queue::events(r, &row["id"]) {
        if e["action"] == "send-call" && truth(&e["data"]["draft_id"]) {
            ids.insert(s(&e["data"]["draft_id"]).into());
        }
    }
    (ids, keys)
}
fn conflicts(
    r: &Replay<'_>,
    box_: &mut impl Mailbox,
    row: &Value,
    p: &Value,
) -> StageResult<Value> {
    let addresses = addresses(p);
    let (ids, keys) = own_refs(r, row);
    let mut seen = BTreeSet::new();
    let mut drafts = BTreeSet::new();
    let mut tasks = BTreeSet::new();
    for recipient in &addresses {
        let found = if box_.supports(MailboxFeature::DraftsFor) {
            box_.observe(MailboxRead::DraftsFor(recipient.clone()))?
        } else if box_.supports(MailboxFeature::RecipientHistory) {
            box_.observe(MailboxRead::RecipientHistory(recipient.clone()))?
        } else {
            Value::Array(vec![])
        };
        for d in array(&found) {
            if d["isDraft"] != true && casefold(s(&d["folder"])) != "drafts" {
                continue;
            }
            let id = s(&d["id"]);
            if id.is_empty()
                || seen.contains(id)
                || ids.contains(id)
                || keys.contains(s(&attempt_key(d)))
            {
                continue;
            }
            let participants: BTreeSet<_> = std::iter::once(&d["from"])
                .chain(array(&d["toRecipients"]))
                .chain(array(&d["ccRecipients"]))
                .map(address)
                .collect();
            if !participants.contains(recipient) {
                continue;
            }
            seen.insert(id.to_owned());
            drafts.insert(id.to_owned());
        }
    }
    for candidate in r.rows("tasks") {
        if candidate["id"] == row["id"]
            || candidate["state"] != "owner-draft"
            || addresses.is_disjoint(&self::addresses(&packet(candidate)))
        {
            continue;
        }
        let saved = &candidate["data"]["draft_receipt"]["remote_id"];
        if !truth(saved) || seen.contains(s(saved)) {
            tasks.insert(s(&candidate["id"]).to_owned());
        }
    }
    Ok(object([
        (
            "task_ids",
            Value::Array(tasks.into_iter().map(string).collect()),
        ),
        (
            "draft_ids",
            Value::Array(drafts.into_iter().map(string).collect()),
        ),
    ]))
}
const REFUSAL_INVITATION_BLOCKER: &str =
    "A recipient declined collaboration; remove the Mathesis invitation";
fn recipient(tables: &Value, a: &str, automatic: bool, kind: &str) -> StageResult<(Value, bool)> {
    let people = crate::registry::people(tables)?;
    let person = people.iter().find(|p| {
        array(&p["emails"])
            .iter()
            .any(|v| s(v) == casefold(a.trim()))
    });
    check(
        person.is_some(),
        "Mail recipient is not registered in table 1",
    )?;
    let refused = crate::registry::preflight(a, "", tables, &people)?
        .iter()
        .any(|x| x == "table-3-refusal-or-stop-boundary");
    // A reviewed collaboration-only refusal never blocks a reply; first
    // contacts honour every active refusal (mirrors Python _recipient_refusals).
    let blocked = if kind == "reply" {
        crate::registry::reply_refusal(a, "", tables, &people)?
    } else {
        refused
    };
    if automatic {
        check(!blocked, "Recipient has an active table-3 boundary")?;
    }
    Ok((
        person.map(|p| p["id"].clone()).unwrap_or(Value::Null),
        refused,
    ))
}
/// Revision recipient checks: mirror Python `_revision_recipient_preflight`
/// (reviewed collaboration-only refusals never block a reply; invitations to a
/// refuser are refused).
fn revision_recipients(
    tables: &Value,
    packet: &Value,
    kind: &str,
    base_url: &str,
) -> StageResult<()> {
    let mut any_refused = false;
    for a in array(&packet["to"]).iter().chain(array(&packet["cc"])) {
        let (_, refused) = recipient(tables, s(a), true, kind)?;
        any_refused |= refused;
    }
    if kind == "reply" && any_refused {
        check(
            !mathesis::contains_invitation(s(&packet["body"]), base_url),
            REFUSAL_INVITATION_BLOCKER,
        )?;
    }
    Ok(())
}
fn register(
    registry: &mut impl MailRegistry,
    tables: &mut Value,
    policy: &Value,
) -> StageResult<()> {
    if let Some(contacts) = registry.register(&policy["mail_thread_contacts"])? {
        tables["contacts"] = contacts;
    }
    Ok(())
}
fn expired(box_: &mut impl Mailbox, row: &Value) -> StageResult<()> {
    for intent in array(&row["data"]["draft_intent_expired"]) {
        box_.attempt_started(num(&intent["at"]));
        let found = box_.observe(MailboxRead::Find {
            folder: "drafts".into(),
            key: s(&intent["key"]).into(),
        })?;
        check(
            found.is_null(),
            &format!(
                "Expired draft attempt reappeared; reconcile manually: {}",
                s(fallback(&[&found["id"], &intent["key"]]))
            ),
        )?;
    }
    Ok(())
}
pub(crate) fn home_recipient(address: &str, config: &Value) -> bool {
    let domains = config
        .get("home_domains")
        .unwrap_or(&config["mailbox"]["home_domains"]);
    let domain = casefold(
        address
            .rsplit('@')
            .next()
            .unwrap_or("")
            .trim_end_matches('.'),
    );
    array(domains).iter().any(|suffix| {
        let suffix = casefold(s(suffix).trim().trim_end_matches('.'));
        domain == suffix || domain.ends_with(&format!(".{suffix}"))
    })
}
fn override_home(p: &Value, config: &Value) -> Value {
    let found: Vec<_> = array(&p["to"])
        .iter()
        .chain(array(&p["cc"]))
        .filter(|a| home_recipient(s(a), config))
        .cloned()
        .collect();
    if found.is_empty() {
        Value::Null
    } else {
        object([
            ("reason", string("home-institution recipient")),
            ("addresses", Value::Array(found)),
        ])
    }
}
pub(crate) fn route(row: &Value) -> &str {
    let result = &row["data"]["result"];
    let route = &result["routing"];
    if truth(&route["questions"]) {
        "awaiting-user"
    } else if result["outcome"] == "no-reply" || route["mail"] == "none" {
        "no-reply"
    } else if route["mail"] == "owner" || !row["data"]["routing_override"].is_null() {
        "owner-draft"
    } else {
        "awaiting-mailbox"
    }
}

/// Only rows eligible for a new automatic submission keep the backlog slice.
pub fn sendable_backlog(r: &Replay<'_>) -> StageResult<bool> {
    let config = &r.environment.config;
    if truth(&config["paused"]) || config["automation"]["automatic_mail"] != true {
        return Ok(false);
    }
    for row in r.rows("tasks") {
        if row["state"] != "awaiting-mailbox"
            || !["reply", "firstcontact"].contains(&s(&row["kind"]))
            || !truth(&config["kinds"][s(&row["kind"])])
            || r.rows("attempts").iter().any(|a| {
                a["item"] == row["id"] && !["not-sent", "rejected"].contains(&s(&a["status"]))
            })
        {
            continue;
        }
        if !s(&queue::budget(r, &row["id"], r.now)?["reason"]).is_empty() {
            continue;
        }
        if r.rows("attempts").iter().any(|a| {
            a["item"] == row["id"]
                && a["status"] == "not-sent"
                && !r.rows("events").iter().any(|e| {
                    e["item"] == row["id"]
                        && e["action"] == "draft-cleaned"
                        && e["data"]["calls"] == a["calls"]
                })
        }) {
            continue;
        }
        if truth(&row["data"]["delivery_blocker"]) {
            let hash = (r.environment.workflow)(s(&row["kind"]))?;
            if !due(
                r,
                "delivery-blocker",
                &row["id"],
                &blocker_binding(row, &hash, &r.environment.tables)?,
            )? {
                continue;
            }
        }
        return Ok(true);
    }
    Ok(false)
}

pub fn advance(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    registry: &mut impl MailRegistry,
    ports: &mut impl DeliveryPorts,
    options: &Options,
) -> StageResult<()> {
    ports.mail_tick(true);
    let result = advance_inner(r, box_, registry, ports, options);
    ports.mail_tick(false);
    result
}
/// Restore-only entry point for adapters and exact SQLite/model replay parity.
/// It performs no mailbox work. Each receipt either commits atomically or
/// retains its evidence in quarantine while independent receipts continue.
pub fn restore_journal(tables: Value, receipts: &[Value]) -> StageResult<Value> {
    let workflow = |_: &str| Ok(Value::Null);
    let resource = |_: &Value| Ok(vec![]);
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &workflow,
    };
    let mut replay = Replay::new(tables, 0, 0., &env, &resource);
    queue::initialize(&mut replay);
    queue::fold_journal(&mut replay, receipts)?;
    Ok(replay.tables)
}
fn converted_keys(
    r: &Replay<'_>,
    row: &Value,
    packet: &Value,
    policy: &Value,
    tables: &Value,
    config: &Value,
) -> StageResult<Vec<String>> {
    let converted = &row["request"]["inputs"]["converted_firstcontact"];
    if converted.is_null() {
        return Ok(vec![]);
    }
    let pending = r
        .rows("attempts")
        .iter()
        .filter(|a| {
            a["item"] != row["id"] && ["sending", "unknown", "accepted"].contains(&s(&a["status"]))
        })
        .filter_map(|a| r.rows("items").iter().find(|p| p["id"] == a["item"]))
        .filter_map(|item| {
            r.rows("versions")
                .iter()
                .find(|v| v["item"] == item["id"] && v["version"] == item["version"])
        })
        .map(|v| v["packet"].clone())
        .collect();
    let exception = &policy["recipient_exception"];
    Ok(paper_held::delivery_keys(
        converted,
        &exception["added"],
        &exception["superseded_to"],
        &packet["problem_ids"],
        tables,
        config,
        &Value::Array(pending),
    )?)
}

/// No provider observations. These checks precede batching and row admission.
fn deterministic_gates(row: &Value, env: &Environment<'_>) -> StageResult<()> {
    check(
        crate::results::paper_contact_hold(row, &env.tables)?.is_none(),
        crate::results::PAPER_CONTACT_REASON,
    )?;
    gates::owner(&row["request"], env)?;
    let hash = (env.workflow)(s(&row["kind"]))?;
    check(
        row["data"]["review"]["verdict"] == "PASS",
        "Mail requires exact independent review",
    )?;
    check(
        crate::reviews::matches_workflow(row, &hash),
        "Mail workflow changed; re-review the current version",
    )?;
    check(
        crate::transitions::review_current(row, &hash)?,
        "Mail review no longer binds the exact result; re-review",
    )?;
    gates::thread(&row["request"], row["data"].get("thread_inputs"), env)?;
    check(
        route(row) == s(&row["state"]),
        "Mail ownership or decision route changed",
    )?;
    if ["awaiting-mailbox", "owner-draft"].contains(&s(&row["state"])) {
        let p = packet(row);
        let converted = &row["request"]["inputs"]["converted_firstcontact"];
        let mut refused = false;
        let people = crate::registry::people(&env.tables)?;
        for a in array(&p["to"]).iter().chain(array(&p["cc"])) {
            if array(&converted["to"]).contains(a) || array(&converted["cc"]).contains(a) {
                continue;
            }
            let blocked = if row["kind"] == "reply" {
                crate::registry::reply_refusal(s(a), "", &env.tables, &people)?
            } else {
                crate::registry::preflight(s(a), "", &env.tables, &people)?
                    .iter()
                    .any(|v| v == "table-3-refusal-or-stop-boundary")
            };
            check(!blocked, "Recipient has an active table-3 boundary")?;
            refused |= crate::registry::preflight(s(a), "", &env.tables, &people)?
                .iter()
                .any(|v| v == "table-3-refusal-or-stop-boundary");
        }
        if row["kind"] == "reply" && refused {
            check(
                !mathesis::contains_invitation(s(&p["body"]), mathesis::base_url(&env.config)),
                REFUSAL_INVITATION_BLOCKER,
            )?;
        }
    }
    Ok(())
}
fn preflight_request(row: &Value, r: &Replay<'_>, tables: &Value) -> outreach_canon::Result<Value> {
    let rows = r.rows("tasks");
    let mut request = row["request"].clone();
    request["inputs"] = results::effective_inputs(row);
    remove(&mut request, "owner_draft");
    remove(&mut request, "handled_inbound");
    remove(&mut request, "blocked_inbound");
    remove(&mut request, "unresolved_reply_recipients");
    remove(&mut request, "to_predecessors");
    remove(&mut request, "bounce_context");
    let converted = &row["request"]["inputs"]["converted_firstcontact"];
    if !converted.is_null() {
        let mut context = paper_held::preflight_context(converted, tables)?;
        request["to_predecessors"] = context["to_predecessors"].take();
        request["bounce_context"] = context["bounce_context"].take();
    }
    if row["state"] == "owner-draft" {
        let projected = rows
            .iter()
            .map(owner_drafts::project)
            .collect::<outreach_canon::Result<Vec<_>>>()?;
        request["owner_draft"] =
            owner_drafts::context(&projected.into_iter().flatten().collect::<Vec<_>>())?;
        let introductions = rows
            .iter()
            .map(owner_drafts::project_introduction)
            .collect::<outreach_canon::Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        if !introductions.is_empty() {
            request["owner_draft"]["introduction_drafts"] =
                owner_drafts::context(&introductions)?["saved_replies"].clone();
        }
    } else if row["kind"] == "reply" {
        let (handled, pending) =
            owner_drafts::handled_inbound(rows, &(r.environment.workflow)("reply")?)?;
        if truth(&pending.blocked) {
            request["blocked_inbound"] = pending.blocked;
        }
        if truth(&handled) {
            request["handled_inbound"] = handled;
            // Keep unrelated historical participants out of this mailbox call.
            let fallback = pending.unaddressed_owners.get(s(&request["owner"]));
            for recipient in addresses(packet_ref(row)) {
                if let Some(task) = pending.recipients.get(&recipient).or(fallback) {
                    request["unresolved_reply_recipients"][&recipient] = string(task);
                }
            }
        }
    }
    Ok(request)
}
fn expected_cost(row: &Value, r: &Replay<'_>) -> (bool, bool, usize) {
    let inputs = results::effective_inputs(row);
    let history = &row["data"]["mailbox_history"];
    let count = array(&inputs["thread"]).len()
        + array(if history.is_object() {
            &history["messages"]
        } else {
            history
        })
        .len();
    (
        !queue::attempt(r, &row["id"]).is_null(),
        row["kind"] == "reply",
        count,
    )
}
fn observe_saved_owner(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    ports: &mut impl DeliveryPorts,
    row: &Value,
    config: &Value,
) -> StageResult<bool> {
    let mut row = row.clone();
    let id = &row["id"].clone();
    let mut data = row["data"].clone();
    let b = Value::Array(vec![
        data["draft_receipt"].clone(),
        packet(&row),
        data["draft_revision_requests"].clone(),
        data["draft_revision_intent"].clone(),
    ]);
    let revising = truth(&data["draft_revision_requests"]) || truth(&data["draft_revision_intent"]);
    let missing =
        ["draft-missing-not-sent", "sent-ambiguous"].contains(&s(&data["owner_draft_status"]));
    if !due(r, "owner-sent", id, &b)? && (!revising || missing) {
        return Ok(true);
    }
    if !ports.allow("delivery", s(id)) {
        return Ok(true);
    }
    let result = (|| -> StageResult<bool> {
        expired(box_, &row)?;
        if truth(&data["draft_intent_expired"]) && truth(&data["last_error"]) {
            remove(&mut data, "last_error");
            r.update(&row, s(&row["state"]), data.clone())?;
            row = r.task(id)?;
        }
        let gone = drafts::reconcile_owner(r, box_, ports, &row, config)?;
        if gone || !revising {
            defer(r, "owner-sent", id, &b, 1800.)?;
            ports.save(&r.tables)?;
        }
        Ok(gone)
    })();
    match result {
        Ok(true) => return Ok(true),
        Ok(false) => {}
        Err(e) => {
            if terminal_error(&e) {
                return Err(e);
            }
            let current = r.task(id)?;
            let mut data = current["data"].clone();
            let text = error_text(&e);
            data["last_error"] = string(if text.is_empty() {
                s(&e.summary["type"]).to_owned()
            } else {
                text.chars().take(300).collect()
            });
            r.update(&current, s(&current["state"]), data)?;
            ports.save(&r.tables)?;
            return Ok(true);
        }
    }
    Ok(false)
}
fn batch_readback(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    ports: &mut impl DeliveryPorts,
    options: &Options,
    original_pending: &[Value],
    quarantined: &BTreeSet<String>,
    blocked: bool,
) -> StageResult<()> {
    let batch = ports.send_journal_enabled() && box_.supports(MailboxFeature::BatchReadback);
    if blocked || batch {
        if batch {
            let _ = box_.observe(MailboxRead::PrepareSentReadback(Value::Array(vec![])));
        }
        let pending: Vec<_> = original_pending
            .iter()
            .filter(|a| {
                !quarantined.contains(s(&a["item"]))
                    && r.task(&a["item"])
                        .is_ok_and(|row| !truth(&row["data"]["draft_receipt"]))
            })
            .cloned()
            .collect();
        if !pending.is_empty() && ports.allow("delivery", "sent-readback-batch") {
            let started = box_.readback_clock();
            if batch {
                let _ = box_.observe(MailboxRead::PrepareSentReadback(Value::Array(
                    pending.clone(),
                )));
            }
            let shared_seconds = (box_.readback_clock() - started).max(0.);
            for attempt in pending {
                let id = &attempt["item"];
                let Ok(row) = r.task(id) else {
                    continue;
                };
                if truth(&row["data"]["send_journal_quarantine"]) || quarantined.contains(s(id)) {
                    continue;
                }
                if truth(&row["data"]["draft_receipt"]) {
                    continue;
                }
                box_.attempt_started(num(&attempt["started"]));
                let started = box_.readback_clock();
                let result = queue::reconcile(r, box_, ports, id, options.queue_now);
                let seconds = shared_seconds + (box_.readback_clock() - started).max(0.);
                box_.record_readback(s(id), seconds);
                let mut data = row["data"].clone();
                match result {
                    Ok(current) if current["state"] == "verified" => {
                        remove(&mut data, "last_error");
                        remove(&mut data, "delivery_blocker");
                        r.clear_state(&format!("recheck:delivery-blocker:{}", s(id)))?;
                        data["sent_receipt"] = queue::attempt(r, id)["readback"].clone();
                        r.update(&row, "verified", data)?;
                    }
                    Err(e) if !terminal_error(&e) => {
                        data["last_error"] =
                            string(error_text(&e).chars().take(300).collect::<String>());
                        r.update(&row, s(&row["state"]), data)?;
                    }
                    Err(e) => return Err(e),
                    _ => (),
                }
            }
            ports.save(&r.tables)?;
        }
    }
    Ok(())
}
fn observe_blocked(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    ports: &mut impl DeliveryPorts,
    options: &Options,
    original_pending: &[Value],
    gated: &BTreeSet<String>,
    quarantined: &BTreeSet<String>,
) -> StageResult<()> {
    if gated.is_empty() {
        return Ok(());
    }
    let pending: Vec<_> = original_pending
        .iter()
        .filter(|a| gated.contains(s(&a["item"])))
        .cloned()
        .collect();
    batch_readback(r, box_, ports, options, &pending, quarantined, true)?;
    let config = r.environment.config.clone();
    for row in r.rows("tasks").to_vec() {
        if gated.contains(s(&row["id"]))
            && row["state"] == "owner-draft"
            && truth(&row["data"]["draft_receipt"])
            && !truth(&config["paused"])
            && truth(&config["kinds"][s(&row["kind"])])
            && !quarantined.contains(s(&row["id"]))
            && !truth(&row["data"]["send_journal_quarantine"])
        {
            observe_saved_owner(r, box_, ports, &row, &config)?;
        }
    }
    Ok(())
}
fn defer_held_owner(r: &mut Replay<'_>, row: &Value) -> StageResult<()> {
    let key = format!("recheck:held-owner-draft:{}", s(&row["id"]));
    r.set_state(&key, owner_drafts::deferred(row, &r.state(&key), r.now)?)?;
    Ok(())
}
fn recover_held_owner_drafts(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    ports: &mut impl DeliveryPorts,
    barrier: &Value,
    quarantined: &BTreeSet<String>,
) -> StageResult<()> {
    if truth(&barrier["block_all"])
        || truth(&r.environment.config["paused"])
        || !truth(&r.environment.config["kinds"]["reply"])
    {
        return Ok(());
    }
    let mut rows = vec![];
    let mut candidates: Vec<_> = r.rows("tasks").iter().collect();
    let urgency = crate::engagements::task_keys(r.rows("tasks"), &r.environment.tables, r.now);
    candidates.sort_by_cached_key(|row| {
        urgency
            .get(s(&row["id"]))
            .copied()
            .unwrap_or(crate::engagements::NEUTRAL)
    });
    for row in candidates {
        if !owner_drafts::held_candidate(row)
            || quarantined.contains(s(&row["id"]))
            || !due(
                r,
                "held-owner-draft",
                &row["id"],
                &owner_drafts::recovery_binding(row),
            )?
        {
            continue;
        }
        rows.push(row.clone());
        if rows.len() == owner_drafts::RECOVERY_LIMIT {
            break;
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    for row in &rows {
        defer_held_owner(r, row)?;
    }
    ports.save(&r.tables)?;
    let peers: Vec<_> = r.rows("tasks").iter().map(owner_drafts::peer).collect();
    let workflow = (r.environment.workflow)("reply")?;
    let selected = owner_drafts::request(&object([
        ("operation", string("recover")),
        ("rows", rows.clone().into()),
        ("config", r.environment.config.clone()),
        ("peers", peers.into()),
        ("attempts", r.rows("attempts").to_vec().into()),
        ("workflows", object([("reply", workflow)])),
    ]))?;
    for fault in array(&selected["faults"]) {
        recovery_fault(&fault["id"], s(&fault["type"]));
    }
    for edit in array(&selected["edits"]) {
        let row = rows
            .iter()
            .find(|row| row["id"] == edit["id"])
            .unwrap()
            .clone();
        let data = edit["data"].clone();
        let observed: StageResult<bool> = (|| {
            let current = r.task(&row["id"])?;
            check(current["revision"] == row["revision"], "Stale task writer")?;
            let mut candidate = current;
            candidate["state"] = edit["state"].clone();
            candidate["data"] = data.clone();
            deterministic_gates(&candidate, r.environment)?;
            if !ports.allow("delivery", s(&row["id"])) {
                return Ok(false);
            }
            box_.observe(MailboxRead::Preflight {
                packet: packet(&candidate),
                request: preflight_request(&candidate, r, &r.environment.tables)?,
                allow_draft: None,
            })?;
            r.update(&row, s(&edit["state"]), data)?;
            r.clear_state(&format!("recheck:held-owner-draft:{}", s(&row["id"])))?;
            Ok(true)
        })();
        match observed {
            Ok(true) => ports.save(&r.tables)?,
            Ok(false) => (),
            Err(e) => {
                if terminal_error(&e) {
                    return Err(e);
                }
                let reason = error_text(&e);
                if e.summary["type"] != "GateError" {
                    recovery_fault(&row["id"], s(&e.summary["type"]));
                } else if edit["state"] == "awaiting-mailbox"
                    && owner_drafts::changed_claim(&row, &reason)
                {
                    let mut held = row["data"].clone();
                    held["hold_reason"] = string(reason);
                    held["last_error"] = held["hold_reason"].clone();
                    r.update(&row, "held", held)?;
                    let updated = r.task(&row["id"])?;
                    defer_held_owner(r, &updated)?;
                    ports.save(&r.tables)?;
                }
            }
        }
    }
    Ok(())
}
fn recovery_fault(id: &Value, kind: &str) {
    eprintln!(
        "Owner-draft recovery {} {}",
        outreach_canon::canonical(id).unwrap_or_default(),
        kind
    );
}
fn advance_inner(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    registry: &mut impl MailRegistry,
    ports: &mut impl DeliveryPorts,
    options: &Options,
) -> StageResult<()> {
    if options.absent {
        return Ok(());
    }
    for state in r.rows("pipeline_state").to_vec() {
        if let Some(id) = s(&state["key"]).strip_prefix("recheck:held-owner-draft:")
            && !r
                .rows("tasks")
                .iter()
                .any(|row| row["id"] == id && row["state"] == "held")
        {
            r.clear_state(s(&state["key"]))?;
        }
    }
    queue::initialize(r);
    queue::fold_journal(r, &options.journal_receipts)?;
    let barrier = crate::send_journal::barrier(&queue::journal_entries(r), false);
    let quarantined: BTreeSet<_> = array(&barrier["blocked_tasks"])
        .iter()
        .map(|v| s(v).to_owned())
        .collect();
    let mut gated = BTreeSet::new();
    for mut row in r.rows("tasks").to_vec() {
        if row["kind"] == "reply"
            && truth(&r.environment.config["kinds"]["reply"])
            && !truth(&r.environment.config["paused"])
            && paper_held::thread_reply(&r.environment.config)
            && !row["request"]["inputs"]["converted_firstcontact"].is_null()
            && row["data"]["hold_reason"] == paper_held::MODE_HOLD
            && ["held", "awaiting-mailbox", "owner-draft"].contains(&s(&row["state"]))
        {
            let mut data = row["data"].clone();
            for key in ["hold_reason", "reason", "hold_kind"] {
                remove(&mut data, key);
            }
            r.update(&row, route(&row), data)?;
            row = r.task(&row["id"])?;
            ports.save(&r.tables)?;
        }
        if !["firstcontact", "reply"].contains(&s(&row["kind"]))
            || !["awaiting-mailbox", "owner-draft"].contains(&s(&row["state"]))
        {
            continue;
        }
        if let Some(hold) = crate::results::paper_contact_hold(&row, &r.environment.tables)? {
            // Preserve original effect handles for read-only reconciliation.
            let effects = truth(&row["data"]["draft_receipt"])
                || truth(&row["data"]["draft_intent"])
                || r.rows("attempts").iter().any(|a| a["item"] == row["id"]);
            let mut data = row["data"].clone();
            for (key, value) in hold.as_object().expect("paper hold") {
                data[key] = value.clone();
            }
            let state = if effects { s(&row["state"]) } else { "held" };
            if state != s(&row["state"]) || data != row["data"] {
                r.update(&row, state, data)?;
                ports.save(&r.tables)?;
            }
            gated.insert(s(&row["id"]).to_owned());
            continue;
        }
        if !row["request"]["inputs"]["converted_firstcontact"].is_null()
            && !paper_held::thread_reply(&r.environment.config)
        {
            let attempt = queue::attempt(r, &row["id"]);
            if attempt["status"] == "verified" {
                let mut data = row["data"].clone();
                data["sent_receipt"] = attempt["readback"].clone();
                r.update(&row, "verified", data)?;
                ports.save(&r.tables)?;
                continue;
            }
            let effects = ["sending", "unknown", "accepted"].contains(&s(&attempt["status"]))
                || truth(&row["data"]["draft_receipt"])
                || truth(&row["data"]["draft_intent"]);
            let state = if effects { s(&row["state"]) } else { "held" };
            let reason = paper_held::MODE_HOLD;
            if row["data"]["hold_reason"] != reason || row["state"] != state {
                let mut data = row["data"].clone();
                data["hold_reason"] = string(reason);
                data["reason"] = string(reason);
                data["hold_kind"] = string("delivery-terminal");
                r.update(&row, state, data)?;
                ports.save(&r.tables)?;
            }
            gated.insert(s(&row["id"]).to_owned());
            continue;
        }
        // Conflict observations unblock review rebinding; they grant no mail permit.
        if truth(&row["data"]["stale_draft_conflict"]) {
            continue;
        }
        let hash = (r.environment.workflow)(s(&row["kind"]))?;
        if truth(&row["data"]["delivery_blocker"])
            && !due(
                r,
                "delivery-blocker",
                &row["id"],
                &blocker_binding(&row, &hash, &r.environment.tables)?,
            )?
        {
            gated.insert(s(&row["id"]).to_owned());
            continue;
        }
        if let Err(e) = deterministic_gates(&row, r.environment) {
            if terminal_error(&e) {
                return Err(e);
            }
            let reason = error_text(&e);
            let hold = (reason.starts_with("Current conversation has an active table-3 refusal: ")
                || reason == paper_held::THREAD_DISENGAGED)
                && terminal(&e, r, box_, &row, &Value::Null);
            failed(r, ports, &row["id"], &e, hold)?;
            gated.insert(s(&row["id"]).to_owned());
        }
    }
    let original_pending =
        crate::send_journal::pending(r.rows("attempts"), r.rows("events"), true)?;
    let sendable_pending: Vec<_> = original_pending
        .iter()
        .filter(|a| !gated.contains(s(&a["item"])) && a["status"] != "not-sent")
        .cloned()
        .collect();
    let mut batch_done = false;
    let config = r.environment.config.clone();
    if barrier["block_all"] == true {
        batch_readback(
            r,
            box_,
            ports,
            options,
            &sendable_pending,
            &quarantined,
            false,
        )?;
        observe_blocked(
            r,
            box_,
            ports,
            options,
            &original_pending,
            &gated,
            &quarantined,
        )?;
        return Ok(());
    }
    let mut tables = r.environment.tables.clone();
    let group = |row: &Value| {
        if row["state"] == "awaiting-mailbox" {
            1
        } else if truth(&row["data"]["draft_receipt"]) {
            3
        } else if truth(&row["data"]["delivery_blocker"]) {
            2
        } else {
            0
        }
    };
    let mut rows: Vec<_> = r
        .rows("tasks")
        .iter()
        .filter(|row| {
            ["firstcontact", "reply"].contains(&s(&row["kind"]))
                && ["awaiting-mailbox", "owner-draft"].contains(&s(&row["state"]))
                && !truth(&row["data"]["send_journal_quarantine"])
                && !truth(&row["data"]["send_journal_retired"])
                && !quarantined.contains(s(&row["id"]))
                && !gated.contains(s(&row["id"]))
        })
        .cloned()
        .collect();
    let urgency = crate::engagements::task_keys(&rows, &r.environment.tables, r.now);
    rows.sort_by_key(|row| {
        (
            group(row),
            urgency
                .get(s(&row["id"]))
                .copied()
                .unwrap_or(crate::engagements::NEUTRAL),
            expected_cost(row, r),
            options
                .previous
                .iter()
                .position(|id| row["id"] == id.as_str())
                .unwrap_or(options.previous.len()),
        )
    });
    let mut admitted = vec![];
    for row in rows {
        if truth(&row["data"]["delivery_blocker"]) {
            let hash = (r.environment.workflow)(s(&row["kind"]))?;
            if due(
                r,
                "delivery-blocker",
                &row["id"],
                &blocker_binding(&row, &hash, &r.environment.tables)?,
            )? {
                admitted.push(row);
            }
        } else if group(&row) != 0
            || truth(&row["data"]["stale_draft_conflict"])
            || due(r, "owner-draft", &row["id"], &binding(&row))?
        {
            admitted.push(row);
        }
    }
    for original in admitted {
        if !batch_done && expected_cost(&original, r).0 {
            batch_readback(
                r,
                box_,
                ports,
                options,
                &sendable_pending,
                &quarantined,
                false,
            )?;
            batch_done = true;
        }
        let id = &original["id"];
        if !ports.allow("delivery", s(id)) {
            continue;
        }
        let mut row = r.task(id)?;
        if !["awaiting-mailbox", "owner-draft"].contains(&s(&row["state"])) {
            continue;
        }
        let mut data = row["data"].clone();
        if row["state"] == "owner-draft" && truth(&data["stale_draft_conflict"]) {
            if !ports.allow("delivery", s(id)) {
                continue;
            }
            match drafts::reconcile_conflict(r, box_, ports, &row) {
                Ok(updated) => {
                    row = updated;
                    data = row["data"].clone();
                }
                Err(e) => {
                    if terminal_error(&e) {
                        return Err(e);
                    }
                    let current = r.task(id)?;
                    if !truth(&current["data"]["stale_draft_conflict"]) {
                        // Resolution already updated the task; preserve the save error.
                        return Err(e);
                    }
                    let text = error_text(&e);
                    let text = if text.is_empty() {
                        s(&e.summary["type"]).to_owned()
                    } else {
                        text.chars().take(300).collect()
                    };
                    drafts::block_conflict(
                        r,
                        ports,
                        &current,
                        &format!("reconciliation-read-failed: {text}"),
                        true,
                    )?;
                    continue;
                }
            }
            if truth(&data["stale_draft_conflict"]) && !due(r, "owner-draft", id, &binding(&row))? {
                continue;
            }
        }
        if row["state"] == "owner-draft"
            && truth(&data["draft_receipt"])
            && !truth(&config["paused"])
            && truth(&config["kinds"][s(&row["kind"])])
        {
            if observe_saved_owner(r, box_, ports, &row, &config)? {
                continue;
            }
            row = r.task(id)?;
            data = row["data"].clone();
        }
        if row["state"] == "owner-draft"
            && (truth(&data["draft_revision_requests"]) || truth(&data["draft_revision_intent"]))
        {
            if !ports.allow("delivery", s(id)) {
                continue;
            }
            match drafts::revision(r, box_, registry, ports, &row, &config, &mut tables) {
                Ok(updated) => {
                    row = updated;
                    data = row["data"].clone();
                }
                Err(e) => {
                    if terminal_error(&e) {
                        return Err(e);
                    }
                    failed(r, ports, id, &e, false)?;
                    continue;
                }
            }
        }
        if !ports.allow("delivery", s(id)) {
            continue;
        }
        let p = packet(&row);
        if !truth(&p) {
            continue;
        }
        let mut checking = false;
        let result = (|| -> StageResult<()> {
            if row["state"] == "owner-draft" && !truth(&data["draft_receipt"]) {
                expired(box_, &row)?;
            }
            let existing = !queue::attempt(r, id).is_null();
            let original_attempt = queue::attempt(r, id);
            if existing
                && row["state"] == "awaiting-mailbox"
                && (original_attempt["status"] == "rejected"
                    || original_attempt["status"] == "not-sent"
                        && queue::cleaned(r, id, &original_attempt["calls"]))
                && let Err(e) = queue::check_budget(r, id, r.now)
            {
                gated.insert(s(id).to_owned());
                return Err(e);
            }
            if existing && !truth(&data["draft_receipt"]) {
                let mut current = queue::get(r, id)?;
                let started = queue::events(r, id)
                    .find(|e| e["action"] == "send-intent")
                    .map(|e| num(&e["at"]))
                    .unwrap_or(0.);
                box_.attempt_started(started);
                if ["sending", "send-unknown", "sent", "not-sent"].contains(&s(&current["state"])) {
                    let started = box_.readback_clock();
                    let result = queue::reconcile(r, box_, ports, id, options.queue_now);
                    let seconds = (box_.readback_clock() - started).max(0.);
                    box_.record_readback(s(id), seconds);
                    current = result?;
                }
                if current["state"] == "verified" {
                    remove(&mut data, "last_error");
                    remove(&mut data, "delivery_blocker");
                    r.clear_state(&format!("recheck:delivery-blocker:{}", s(id)))?;
                    data["sent_receipt"] = queue::attempt(r, id)["readback"].clone();
                    r.update(&row, "verified", data.clone())?;
                }
                if current["state"] == "not-sent" {
                    data["last_error"] =
                        string(s(&current["reason"]).chars().take(300).collect::<String>());
                    r.update(&row, s(&row["state"]), data.clone())?;
                    row = r.task(id)?;
                }
                ports.save(&r.tables)?;
                if current["state"] != "not-sent" {
                    return Ok(());
                }
            }
            if truth(&config["paused"]) || !truth(&config["kinds"][s(&row["kind"])]) {
                return Ok(());
            }
            check(
                data["review"]["verdict"] == "PASS",
                "Mail requires exact independent review",
            )?;
            let hash = (r.environment.workflow)(s(&row["kind"]))?;
            check(
                crate::reviews::matches_workflow(&row, &hash),
                "Mail workflow changed; re-review the current version",
            )?;
            check(
                crate::transitions::review_current(&row, &hash)?,
                "Mail review no longer binds the exact result; re-review",
            )?;
            let mut queue_hash = hash.clone();
            if data["workflow_binding"]["workflow_hash"] == hash
                && r.rows("items").iter().any(|v| v["id"] == *id)
                && queue::get(r, id)?["workflow_hash"] == data["workflow_binding"]["legacy_hash"]
            {
                queue_hash = data["workflow_binding"]["legacy_hash"].clone();
            }
            let env = Environment {
                config: config.clone(),
                tables: tables.clone(),
                workflow: r.environment.workflow,
            };
            gates::pipeline(&row["request"], r.rows("tasks"), &env)?;
            gates::parent(&row["request"], r.rows("tasks"), &env)?;
            gates::paper(&row["request"], &env)?;
            transitions::source_gate(&row["request"], &data["result"], r.rows("tasks"))?;
            crate::shortnote_reopen::attachment_gate(
                &p,
                r.rows("pipeline_state"),
                r.rows("tasks"),
            )?;
            gates::owner(&row["request"], &env)?;
            checking = true;
            gates::thread(&row["request"], data.get("thread_inputs"), &env)?;
            checking = false;
            let route = route(&row).to_owned();
            check(
                route == s(&row["state"]),
                "Mail ownership or decision route changed",
            )?;
            if route == "owner-draft" && truth(&data["draft_receipt"]) {
                return Ok(());
            }
            let mut expired_intent = Value::Null;
            if route == "owner-draft" && truth(&data["draft_intent"]) {
                let intent = data["draft_intent"].clone();
                box_.attempt_started(num(&intent["at"]));
                if !ports.send_journal_enabled() {
                    ports.save_forced(&r.tables)?;
                }
                let sent = box_.observe(MailboxRead::Lookup {
                    packet: p.clone(),
                    key: s(&intent["key"]).into(),
                })?;
                if !sent.is_null() {
                    check(
                        sent["content_hash"] == digest(&p)?,
                        "Actual Sent differs from reviewed packet",
                    )?;
                    remove(&mut data, "last_error");
                    let mut sent = sent;
                    remove(&mut sent, "$type");
                    data["sent_receipt"] = sent;
                    r.update(&row, "verified", data.clone())?;
                    ports.save(&r.tables)?;
                    return Ok(());
                }
                if r.now - num(&intent["at"]) > 7200.
                    && box_
                        .observe(MailboxRead::Find {
                            folder: "drafts".into(),
                            key: s(&intent["key"]).into(),
                        })?
                        .is_null()
                {
                    expired_intent = intent.clone();
                    expired_intent["confirmed_at"] = r.clock_value.clone();
                }
                if expired_intent.is_null() {
                    if !ports.journal_admit(&r.tables, false)? {
                        return Ok(());
                    }
                    let draft = DraftIntent {
                        packet: p.clone(),
                        key: s(&intent["key"]).into(),
                        recovery: true,
                    };
                    let permit = if ports.send_journal_enabled() {
                        Persisted::save(draft, ports, &r.tables)?
                    } else {
                        Persisted::saved(draft, ports, &r.tables)?
                    };
                    let receipt = box_.save_draft(permit)?;
                    check(
                        receipt["content_hash"] == digest(&p)?,
                        "Saved draft differs from reviewed packet",
                    )?;
                    remove(&mut data, "last_error");
                    data["draft_receipt"] = receipt;
                    r.update(&row, "owner-draft", data.clone())?;
                    ports.save(&r.tables)?;
                    return Ok(());
                }
            }
            if existing {
                check(
                    route == "awaiting-mailbox" || truth(&data["routing_override"]),
                    "Automatic attempt cannot become an owner draft",
                )?;
                queue::cleanup(r, box_, ports, id, options.queue_now)?;
                if route == "awaiting-mailbox"
                    && let Err(e) = queue::check_budget(r, id, r.now)
                {
                    gated.insert(s(id).to_owned());
                    return Err(e);
                }
            }
            if route == "owner-draft" {
                if !ports.allow("delivery", s(id)) {
                    return Ok(());
                }
                row = drafts::retire_stale(r, box_, registry, ports, &row, &p, &mut tables)?;
                check(
                    !truth(&row["data"]["stale_draft_conflict"]),
                    "Stale user draft remains unresolved; preserve the draft",
                )?;
                data = row["data"].clone();
            }
            checking = true;
            let mut refreshed = false;
            let read = |row: &Value, r: &Replay<'_>, tables: &Value| -> StageResult<_> {
                Ok(MailboxRead::Preflight {
                    packet: p.clone(),
                    request: preflight_request(row, r, tables)?,
                    allow_draft: None,
                })
            };
            let mut policy = match box_.observe(read(&row, r, &tables)?) {
                Err(e)
                    if e.summary["type"] == "GateError"
                        && error_text(&e) == "Mailbox preflight expired; repeat fresh checks" =>
                {
                    if !ports.allow("delivery", s(id)) {
                        return Ok(());
                    }
                    refreshed = true;
                    box_.observe(read(&row, r, &tables)?)?
                }
                result => result?,
            };
            if !ports.allow("delivery", s(id)) {
                return Ok(());
            }
            let mut keys = converted_keys(r, &row, &p, &policy, &tables, &config)?;
            checking = false;
            register(registry, &mut tables, &policy)?;
            remove(&mut policy, "mail_thread_contacts");
            let exception = policy["recipient_exception"].clone();
            remove(&mut policy, "recipient_exception");
            if truth(&exception) {
                data["recipient_exception"] = exception;
                r.update(&row, s(&row["state"]), data.clone())?;
                row = r.task(id)?;
            }
            let mut any_refused = false;
            for a in array(&p["to"]).iter().chain(array(&p["cc"])) {
                let automatic = route == "awaiting-mailbox"
                    || !row["request"]["inputs"]["converted_firstcontact"].is_null();
                let (contact, refused) = recipient(&tables, s(a), automatic, s(&row["kind"]))?;
                any_refused |= refused;
                if row["kind"] == "firstcontact" {
                    keys.push(digest(&Value::Array(vec![
                        string("firstcontact-scholar"),
                        contact,
                    ]))?);
                }
            }
            if row["kind"] == "reply" && any_refused {
                // Someone who declined collaboration may be answered, never invited.
                check(
                    !mathesis::contains_invitation(
                        s(&p["body"]),
                        mathesis::base_url(&r.environment.config),
                    ),
                    REFUSAL_INVITATION_BLOCKER,
                )?;
            }
            remove(&mut data, "last_error");
            remove(&mut data, "delivery_blocker");
            r.clear_state(&format!("recheck:delivery-blocker:{}", s(id)))?;
            if route == "owner-draft" {
                if !ports.journal_admit(&r.tables, false)? {
                    return Ok(());
                }
                let mut intent = data["draft_intent"].clone();
                let recovery = !intent.is_null() && expired_intent.is_null();
                if intent.is_null() || !expired_intent.is_null() {
                    let key = if !expired_intent.is_null() {
                        digest(&Value::Array(vec![
                            string("owner-draft-retry"),
                            intent["key"].clone(),
                        ]))?
                    } else {
                        digest(&Value::Array(vec![
                            string("owner-draft"),
                            id.clone(),
                            string(digest(&p)?),
                        ]))?
                    };
                    if !expired_intent.is_null() {
                        let mut expired = list(&data["draft_intent_expired"]);
                        expired_intent["replacement_key"] = string(&key);
                        expired.push(expired_intent);
                        data["draft_intent_expired"] = Value::Array(expired);
                    }
                    intent = object([("key", string(key)), ("at", r.clock_value.clone())]);
                    data["draft_intent"] = intent.clone();
                    r.update(&row, "owner-draft", data.clone())?;
                    row = r.task(id)?;
                }
                box_.attempt_started(num(&intent["at"]));
                let receipt = box_.save_draft(Persisted::save(
                    DraftIntent {
                        packet: p.clone(),
                        key: s(&intent["key"]).into(),
                        recovery,
                    },
                    ports,
                    &r.tables,
                )?)?;
                check(
                    receipt["content_hash"] == digest(&p)?,
                    "Saved draft differs from reviewed packet",
                )?;
                data["draft_receipt"] = receipt;
                r.update(&row, "owner-draft", data.clone())?;
                ports.save(&r.tables)?;
                return Ok(());
            }
            let home = override_home(&p, &config);
            if !home.is_null() {
                data["routing_override"] = home;
                r.update(&row, "owner-draft", data.clone())?;
                ports.save(&r.tables)?;
                return Ok(());
            }
            check(
                config["automation"]["automatic_mail"] == true,
                "Automatic mail has not been activated after live acceptance",
            )?;
            let conflicts = conflicts(r, box_, &row, &p)?;
            if truth(&conflicts["task_ids"]) || truth(&conflicts["draft_ids"]) {
                data["reason"] = string(SEND_GUARD_REASON);
                data["delivery_conflicts"] = conflicts.clone();
                data["conflicting_task_ids"] = conflicts["task_ids"].clone();
                data["conflicting_draft_ids"] = conflicts["draft_ids"].clone();
                r.update(&row, "held", data.clone())?;
                ports.save(&r.tables)?;
                return Ok(());
            }
            queue::prepare(r, &row, &p, &queue_hash, options.queue_now)?;
            if !ports.journal_admit(&r.tables, true)? {
                return Ok(());
            }
            let margin_now = r
                .queue_clock_values
                .pop_front()
                .unwrap_or(options.queue_now);
            if num(&policy["expires_at"]) - margin_now < 30. && !refreshed {
                if !ports.allow("delivery", s(id)) {
                    return Ok(());
                }
                deterministic_gates(
                    &row,
                    &Environment {
                        config: config.clone(),
                        tables: tables.clone(),
                        workflow: r.environment.workflow,
                    },
                )?;
                checking = !row["request"]["inputs"]["converted_firstcontact"].is_null();
                policy = box_.observe(read(&row, r, &tables)?)?;
                if !ports.allow("delivery", s(id)) {
                    return Ok(());
                }
                if row["kind"] == "reply" {
                    keys = converted_keys(r, &row, &p, &policy, &tables, &config)?;
                }
                checking = false;
                register(registry, &mut tables, &policy)?;
                remove(&mut policy, "mail_thread_contacts");
                let exception = policy["recipient_exception"].clone();
                remove(&mut policy, "recipient_exception");
                if truth(&exception) {
                    data["recipient_exception"] = exception;
                    r.update(&row, s(&row["state"]), data.clone())?;
                    row = r.task(id)?;
                }
            }
            let revision = queue::policy(r, &row["kind"], policy.clone(), options.queue_now)?;
            if !existing {
                box_.attempt_started(r.now);
            }
            let current = queue::dispatch(
                r,
                box_,
                ports,
                queue::Dispatch {
                    row: &row,
                    workflow: &queue_hash,
                    keys,
                    policy: &policy,
                    revision,
                    admitted: true,
                    now: options.queue_now,
                },
            )?;
            if ["not-sent", "send-unknown"].contains(&s(&current["state"])) {
                data["last_error"] =
                    string(s(&current["reason"]).chars().take(300).collect::<String>());
                r.update(&row, s(&row["state"]), data.clone())?;
                row = r.task(id)?;
            }
            if current["state"] == "not-sent" {
                ports.save(&r.tables)?;
                queue::cleanup(r, box_, ports, id, options.queue_now)?;
            }
            ports.save(&r.tables)?;
            Ok(())
        })();
        if let Err(e) = result {
            if terminal_error(&e) {
                return Err(e);
            }
            let row = r.task(id)?;
            let hold = checking && terminal(&e, r, box_, &row, &p);
            failed(r, ports, id, &e, hold)?;
        }
    }
    if !batch_done {
        batch_readback(
            r,
            box_,
            ports,
            options,
            &sendable_pending,
            &quarantined,
            false,
        )?;
    }
    observe_blocked(
        r,
        box_,
        ports,
        options,
        &original_pending,
        &gated,
        &quarantined,
    )?;
    recover_held_owner_drafts(r, box_, ports, &barrier, &quarantined)?;
    Ok(())
}
fn terminal_error(e: &StageError) -> bool {
    e.is_interruption()
}

fn list(v: &Value) -> Vec<Value> {
    array(v).to_vec()
}

#[cfg(test)]
mod throughput_tests {
    use super::*;
    use crate::mathesis_delivery::{
        DeliveryServices, Ledger, LinkIntent, SavedSnapshot, SourceFile,
    };

    #[derive(Default)]
    struct PreflightOnly {
        packets: Vec<Value>,
        delivery_budget: usize,
    }

    impl Mailbox for PreflightOnly {
        fn supports(&self, _: MailboxFeature) -> bool {
            false
        }
        fn attempt_started(&mut self, _: f64) {
            panic!("Unexpected attempt")
        }
        fn observe(&mut self, read: MailboxRead) -> StageResult<Value> {
            let MailboxRead::Preflight { packet, .. } = read else {
                panic!("Unexpected mailbox read");
            };
            self.packets.push(packet);
            Ok(object([]))
        }
        fn save_draft(&mut self, _: Persisted<DraftIntent>) -> StageResult<Value> {
            panic!("Unexpected draft save")
        }
        fn submit(
            &mut self,
            _: Persisted<SendIntent>,
            _: &mut dyn SendBoundary,
        ) -> StageResult<Value> {
            panic!("Unexpected send")
        }
        fn discard_draft(&mut self, _: Persisted<DraftAttempt>) -> StageResult<Value> {
            panic!("Unexpected draft discard")
        }
        fn create_draft(&mut self, _: Persisted<ReplacementIntent>) -> StageResult<Value> {
            panic!("Unexpected replacement draft")
        }
        fn delete_draft(&mut self, _: Persisted<DraftId>) -> StageResult<Value> {
            panic!("Unexpected draft deletion")
        }
        fn move_draft(&mut self, _: Persisted<DraftId>) -> StageResult<Value> {
            panic!("Unexpected draft move")
        }
    }

    impl MailRegistry for PreflightOnly {
        fn register(&mut self, _: &Value) -> StageResult<Option<Value>> {
            panic!("Unexpected contact registration")
        }
    }

    impl DeliveryServices for PreflightOnly {
        fn ledger_tag(&self) -> &str {
            "invented-ledger"
        }
        fn save_forced(&mut self, _: &Value) -> StageResult<SavedSnapshot> {
            panic!("Unexpected forced save")
        }
        fn save(&mut self, _: &Value) -> StageResult<()> {
            Ok(())
        }
        fn source(&mut self, _: &Value) -> StageResult<SourceFile> {
            panic!("Unexpected source read")
        }
        fn allow(&mut self, lane: &str, _: &str) -> bool {
            if lane != "delivery" || self.delivery_budget == 0 {
                return false;
            }
            self.delivery_budget -= 1;
            true
        }
        fn queue_public_link(&mut self, _: Persisted<LinkIntent>) -> StageResult<Value> {
            panic!("Unexpected link request")
        }
    }

    #[test]
    fn repeated_recipient_block_preserves_the_draft_and_revision() -> StageResult<()> {
        let tables = outreach_canon::parse(
            r#"{"tasks":{"rows":[{"id":"invented-reply","state":"owner-draft","revision":3,
                   "kind":"reply","request":{"inputs":{"converted_firstcontact":{"to":["old@example.invalid"]}}},
                   "data":{"draft_receipt":{"remote_id":"invented-draft"}}}]}}"#,
        )?;
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| unreachable!(),
        };
        let mut replay = Replay::new(tables, 0, 1.0, &env, &|_| unreachable!());
        replay.restore()?;
        let id = string("invented-reply");
        let text = "Paper-held recipient old@example.invalid: superseded-address";
        let error = Error::new(text).into();
        let mut ports = Ledger::new(PreflightOnly::default());
        for _ in 0..2 {
            failed(&mut replay, &mut ports, &id, &error, false)?;
            let row = replay.task(&id)?;
            assert_eq!(row["state"], "owner-draft");
            assert_eq!(row["revision"], 4);
            assert_eq!(row["data"]["draft_receipt"]["remote_id"], "invented-draft");
            assert_eq!(row["data"]["last_error"], text);
        }
        Ok(())
    }

    #[test]
    fn converted_delivery_resumes_the_same_reviewed_packet() -> StageResult<()> {
        let fixture =
            outreach_canon::parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        let mut env = Environment {
            config: fixture["config"].clone(),
            tables: fixture["tables"].clone(),
            workflow: &|_| Ok(string("b".repeat(64))),
        };
        env.config["firstcontact"]["paper_held"]["mode"] = string("hold");
        env.config["automation"]["automatic_mail"] = true.into();
        let mut row = outreach_canon::parse(
            r#"{
            "id":"invented-converted","kind":"reply","state":"awaiting-mailbox","revision":2,
            "request":{"id":"invented-converted","kind":"reply","owner":"invented-alden","inputs":{
                "converted_firstcontact":{"task_id":"invented-held","to":["alden@example.org"],"cc":[]}}},
            "data":{"result":{"outcome":"completed","routing":{"mail":"auto"},
                "packet":{"schema_version":1,"kind":"reply","sender":"sender@example.org","to":["alden@example.org"],
                   "cc":[],"subject":"An invented identity","body":"An invented proof.","attachments":[],
                   "thread_id":"invented-conversation","latest_inbound_message_id":"<invented-anchor@example.org>",
                   "problem_ids":["invented-problem"],"user_decision_ever":false}},
                "review":{"verdict":"PASS","binding":{"task_id":"invented-converted"}}}
        }"#,
        )?;
        row["request"]["inputs"]["thread_record"] = env.tables["threads"]["lines"][0].clone();
        row["request"]["workflow_hash"] = string("b".repeat(64));
        row["data"]["review"]["binding"]["workflow_hash"] = row["request"]["workflow_hash"].clone();
        row["data"]["review"]["binding"]["result_hash"] = string(digest(&row["data"]["result"])?);
        let tables = object([("tasks", object([("rows", vec![row.clone()].into())]))]);
        let mut replay = Replay::new(tables, 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore()?;
        let mut mailbox = PreflightOnly::default();
        let mut registry = PreflightOnly::default();
        let mut ports = Ledger::new(PreflightOnly {
            delivery_budget: 2,
            ..Default::default()
        });
        advance(
            &mut replay,
            &mut mailbox,
            &mut registry,
            &mut ports,
            &Options::default(),
        )?;
        let held = replay.task(&row["id"])?;
        assert_eq!(held["state"], "held");
        assert_eq!(held["data"]["hold_reason"], paper_held::MODE_HOLD);
        assert!(mailbox.packets.is_empty());

        let tables = replay.tables;
        env.config["firstcontact"]["paper_held"]["mode"] = string("thread-reply");
        let mut replay = Replay::new(tables, 0, 2.0, &env, &|_| Ok(vec![]));
        advance(
            &mut replay,
            &mut mailbox,
            &mut registry,
            &mut ports,
            &Options::default(),
        )?;
        let resumed = replay.task(&row["id"])?;
        assert_eq!(resumed["state"], "awaiting-mailbox");
        assert_eq!(resumed["data"], row["data"]);
        assert_eq!(mailbox.packets, vec![packet(&row)]);
        failed(
            &mut replay,
            &mut ports,
            &row["id"],
            &Error::new("Historical thread is closed or declined").into(),
            false,
        )?;
        let snapshot = replay.tables;

        for case in array(&fixture["cases"]).iter().filter(|case| {
            case["outcome"] == paper_held::THREAD_DISENGAGED && case["linked"].is_null()
        }) {
            let mut changed = env.tables["threads"]["lines"][0].clone();
            changed
                .as_object_mut()
                .unwrap()
                .extend(case["thread_patch"].as_object().unwrap().clone());
            env.tables["threads"]["lines"][0] = changed;
            let mut blocked = Replay::new(snapshot.clone(), 0, 3.0, &env, &|_| Ok(vec![]));
            let mut ports = Ledger::new(PreflightOnly {
                delivery_budget: 2,
                ..Default::default()
            });
            let mut mailbox = PreflightOnly::default();
            advance(
                &mut blocked,
                &mut mailbox,
                &mut registry,
                &mut ports,
                &Options::default(),
            )?;
            let held = blocked.task(&row["id"])?;
            assert_eq!(held["state"], "held", "{}", case["name"]);
            assert_eq!(held["data"]["hold_reason"], case["outcome"]);
            assert!(mailbox.packets.is_empty());
            env.tables = fixture["tables"].clone();
        }
        Ok(())
    }

    #[test]
    fn refusal_boundary_allows_note_citations_but_refuses_invitations() {
        let tables = outreach_canon::parse(r#"{
            "contacts":{"contacts":[{"id":"synthetic-contact","name":"Professor Example","email":"author@example.org"}]},
            "refusals":{"refusals":[{"id":"synthetic-refusal","active":true,"name":"Professor Example","emails":["author@example.org"],"allows_replies":true}]}
        }"#).unwrap();
        let mut packet = object([
            ("to", vec![string("author@example.org")].into()),
            ("cc", Value::Array(vec![])),
            (
                "body",
                string("See https://mathesis.example.org/papers/invented-note?version=3."),
            ),
        ]);
        let base = "https://mathesis.example.org/";
        assert!(revision_recipients(&tables, &packet, "reply", base).is_ok());
        for body in [
            base,
            "https://mathesis.example.org",
            "You may submit a short note or a conjecture bothering you.",
        ] {
            packet["body"] = body.into();
            let error = revision_recipients(&tables, &packet, "reply", base).unwrap_err();
            assert_eq!(error.summary["reason"], REFUSAL_INVITATION_BLOCKER);
        }
    }

    #[test]
    fn converted_delivery_blocks_collaboration_refusal_on_baseline_addressee() {
        let fixture =
            outreach_canon::parse(include_str!("../../../parity/paper_held_conversion.json"))
                .unwrap();
        let mut tables = fixture["tables"].clone();
        let packet = outreach_canon::parse(r#"{"to":["alden@example.org"],"cc":[]}"#).unwrap();
        let row = object([(
            "request",
            object([(
                "inputs",
                object([("converted_firstcontact", packet.clone())]),
            )]),
        )]);
        let env = Environment {
            config: fixture["config"].clone(),
            tables: tables.clone(),
            workflow: &|_| Ok(Value::Null),
        };
        let replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        let policy = object([]);
        assert!(converted_keys(&replay, &row, &packet, &policy, &tables, &env.config).is_ok());
        tables["refusals"]["refusals"] = outreach_canon::parse(
            r#"[{"id":"invented-refusal","active":true,"emails":["alden@example.org"],
                "scope":"collaboration","allows_replies":true}]"#,
        )
        .unwrap();
        let error =
            converted_keys(&replay, &row, &packet, &policy, &tables, &env.config).unwrap_err();
        assert_eq!(
            error_text(&error),
            "Paper-held recipient alden@example.org: table-3-refusal-or-stop-boundary"
        );
        assert!(recipient(&tables, "alden@example.org", true, "reply").is_ok());
    }

    #[test]
    fn backlog_excludes_uncertain_disabled_and_deferred_rows_and_releases_owner_hold() {
        let workflow = |_: &str| Ok(string("current"));
        let resource = |_: &Value| Ok(vec![]);
        let mut env = Environment {
            config: object([
                ("paused", false.into()),
                ("automation", object([("automatic_mail", true.into())])),
                ("kinds", object([("reply", true.into())])),
            ]),
            tables: object([(
                "decisions",
                object([("owner_controlled_threads", vec![string("Example")].into())]),
            )]),
            workflow: &workflow,
        };
        let row = object([
            ("id", string("waiting")),
            ("kind", string("reply")),
            ("state", string("awaiting-mailbox")),
            ("revision", 3.into()),
            (
                "data",
                object([(
                    "delivery_blocker",
                    object([("reason", string("owner hold"))]),
                )]),
            ),
        ]);
        let tables = object([
            ("tasks", object([("rows", vec![row.clone()].into())])),
            ("pipeline_state", object([("rows", Value::Array(vec![]))])),
        ]);
        let mut r = Replay::new(tables.clone(), 1, 1000., &env, &resource);
        let binding = blocker_binding(&row, &string("current"), &env.tables).unwrap();
        defer(&mut r, "delivery-blocker", &row["id"], &binding, 21600.).unwrap();
        assert!(!sendable_backlog(&r).unwrap());
        let tables = r.tables.clone();
        env.tables["decisions"]["owner_controlled_threads"] = Value::Array(vec![]);
        let mut r = Replay::new(tables, 1, 1001., &env, &resource);
        assert!(sendable_backlog(&r).unwrap());
        r.tables["attempts"] = object([(
            "rows",
            vec![object([
                ("item", row["id"].clone()),
                ("status", string("unknown")),
            ])]
            .into(),
        )]);
        assert!(!sendable_backlog(&r).unwrap());
        r.tables["attempts"]["rows"] = Value::Array(vec![]);
        let tables = r.tables.clone();
        env.config["automation"]["automatic_mail"] = false.into();
        assert!(
            !sendable_backlog(&Replay::new(tables.clone(), 1, 1001., &env, &resource)).unwrap()
        );
        env.config["automation"]["automatic_mail"] = true.into();
        env.config["kinds"]["reply"] = false.into();
        assert!(!sendable_backlog(&Replay::new(tables, 1, 1001., &env, &resource)).unwrap());
    }
}
