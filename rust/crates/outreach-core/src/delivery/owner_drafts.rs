//! Saved engine replies cover separate exchanges only while preparing an owner
//! draft. Receipt evidence always needs a fresh live Drafts observation.
use super::*;
use crate::ingest::message_id;
use crate::validation::{nonempty, require};
use outreach_canon::{EnvelopeKind, verify_typed_envelope};
use std::collections::{BTreeMap, btree_map::Entry};

pub const RECOVERY_LIMIT: usize = 4;
pub const RECHECK_SECONDS: f64 = 1800.;
pub const MAX_RECHECK_SECONDS: f64 = 86400.;
pub const RECEIPT_READ_LIMIT: usize = 8;

const CLAIM_PREFIX: &str = "A newer incoming message claimed by task ";
const HOLD_SUFFIX: &str = " in another conversation requires a new reply/review";

pub fn newer_elsewhere(reason: &str) -> bool {
    (reason.starts_with("A newer incoming message from ") || reason.starts_with(CLAIM_PREFIX))
        && reason.ends_with(HOLD_SUFFIX)
}
pub fn held_candidate(row: &Value) -> bool {
    row["kind"] == "reply"
        && row["state"] == "held"
        && row["data"]["hold_kind"] == "delivery-terminal"
        && newer_elsewhere(s(&row["data"]["hold_reason"]))
}

/// Keep the previous reason on an inconclusive read. Only a change to or
/// from a named claim warrants rebinding the held letter's recheck.
pub(super) fn changed_claim(row: &Value, reason: &str) -> bool {
    let old = s(&row["data"]["hold_reason"]);
    old != reason
        && newer_elsewhere(reason)
        && (reason.starts_with(CLAIM_PREFIX) || old.starts_with(CLAIM_PREFIX))
}

// Match effective_inputs without copying potentially large thread bodies.
fn input<'a>(row: &'a Value, key: &str) -> &'a Value {
    row["data"]["thread_inputs"]
        .get(key)
        .unwrap_or(&row["request"]["inputs"][key])
}

fn referenced_ids(row: &Value) -> impl Iterator<Item = String> {
    array(&row["request"]["inputs"]["thread_ref"]["internetMessageIds"])
        .iter()
        .filter_map(message_id)
}

#[derive(Default)]
pub(super) struct PendingReplies<'a> {
    ids: BTreeMap<String, Vec<&'a Value>>,
    pub(super) recipients: BTreeMap<String, String>,
    pub(super) unaddressed_owners: BTreeMap<String, String>,
    pub(super) blocked: Value,
}

impl<'a> PendingReplies<'a> {
    fn add_open(&mut self, row: &'a Value) {
        let latest = message_id(input(row, "latest_inbound_message_id"));
        for id in referenced_ids(row).chain(latest).collect::<BTreeSet<_>>() {
            self.ids.entry(id).or_default().push(row);
        }
    }
}

/// Visit replies newest first. Even a resolved or terminal replacement retires
/// an older failure, while every unfinished selection protects its participants.
fn unresolved_selection<'a>(
    row: &'a Value,
    open: bool,
    history: &mut BTreeSet<(&'a str, &'a str)>,
) -> Option<(&'a Value, &'a Value)> {
    let request = &row["request"];
    let inputs = &request["inputs"];
    let record = &inputs["thread_record"];
    let registry = fallback(&[&inputs["thread_ref"]["thread_id"], &record["id"]]);
    let owner = &request["owner"];
    let newest = !nonempty(owner) || !nonempty(registry) || history.insert((s(owner), s(registry)));
    (record.is_object()
        && !nonempty(input(row, "thread_id"))
        && (open || (row["state"] == "failed" && newest)))
        .then_some((owner, registry))
}

/// Offline inventory of persistent participant holds, before live Inbox/Sent checks.
pub fn restage_counts(rows: &[Value]) -> Value {
    let mut history = BTreeSet::new();
    let mut counts = BTreeMap::<_, (usize, usize, usize)>::new();
    for row in rows.iter().rev().filter(|r| r["kind"] == "reply") {
        let open = crate::mailbox::inbound_task_state(row, false);
        let Some((owner, registry)) = unresolved_selection(row, open, &mut history) else {
            continue;
        };
        let key = (owner.as_str(), registry.as_str());
        let (failed, held, other_open) = counts.entry(key).or_default();
        match s(&row["state"]) {
            "failed" => *failed += 1,
            "held" => *held += 1,
            _ => *other_open += 1,
        }
    }
    let groups = counts
        .into_iter()
        .map(|((owner, registry), (failed, held, other_open))| {
            object([
                ("owner", owner.into()),
                ("registry_thread", registry.into()),
                ("newest_failed", failed.into()),
                ("held", held.into()),
                ("other_open", other_open.into()),
            ])
        });
    object([
        ("read_only", true.into()),
        ("coverage_checked", false.into()),
        ("rows", groups.collect()),
    ])
}

/// Index every open claimant, even if a different task owns the exact ID.
fn pending_replies(rows: &[Value]) -> PendingReplies<'_> {
    let mut pending = PendingReplies::default();
    let mut history = BTreeSet::new();
    for row in rows.iter().rev().filter(|r| r["kind"] == "reply") {
        let open = crate::mailbox::inbound_task_state(row, false);
        if open {
            pending.add_open(row);
        }
        let Some((owner, _)) = unresolved_selection(row, open, &mut history) else {
            continue;
        };
        // Registry IDs cannot be compared to Graph conversation IDs.
        let record = &row["request"]["inputs"]["thread_record"];
        let mut addresses = crate::builders::thread_addresses(record)
            .filter_map(|a| crate::registry::email(a).ok())
            .peekable();
        let task = || s(&row["id"]).to_owned();
        if addresses.peek().is_none() && nonempty(owner) {
            pending
                .unaddressed_owners
                .entry(s(owner).to_owned())
                .or_insert_with(task);
        }
        for address in addresses {
            pending.recipients.entry(address).or_insert_with(task);
        }
    }
    pending
}

pub(super) fn handled_inbound<'a>(
    rows: &'a [Value],
    workflow: &Value,
) -> Result<(Value, PendingReplies<'a>)> {
    let mut pending = pending_replies(rows);
    let handled = handled_batch(rows, &mut Claims::new(), &mut pending, |row| {
        transitions::review_current(row, workflow)
    })?;
    Ok((handled, pending))
}

// A normalized ID is claimed exactly once. A no-reply decision consumes
// the ID without attributing a restage to it, including across batches.
type Claims = BTreeMap<String, Option<String>>;

// An earlier task can reach the owner after the newer no-reply has routed.
// A later source message cannot resolve an owner question, answer or draft.
fn snapshot_supersedes(review: &Value, claimant: &Value) -> bool {
    !matches!(
        s(&claimant["state"]),
        "awaiting-user" | "decision-recorded" | "owner-draft"
    ) && ingest::newer_reply(review, claimant)
}

/// Walk physical arrival order backwards. A staged selection owns its IDs
/// before hydration, even if resolution failed before learning a conversation.
fn handled_batch(
    rows: &[Value],
    seen: &mut Claims,
    pending: &mut PendingReplies<'_>,
    reviewed: impl Fn(&Value) -> Result<bool>,
) -> Result<Value> {
    let mut handled = object([]);
    // Match the projection's one review per normalized target. A restage
    // can hide that review, but cannot revive an even older one.
    let mut decisions = BTreeSet::new();
    for row in rows.iter().rev().filter(|r| r["kind"] == "reply") {
        let thread = input(row, "thread_id");
        let task = || s(&row["id"]).to_owned();
        if crate::mailbox::inbound_task_state(row, false)
            || (row["state"] == "failed" && !nonempty(thread))
        {
            for id in referenced_ids(row) {
                seen.entry(id).or_insert_with(|| Some(task()));
            }
        }
        let Some(message) = message_id(input(row, "latest_inbound_message_id")) else {
            continue;
        };
        let claimant = match seen.entry(message.clone()) {
            Entry::Occupied(entry) => {
                let Some(id) = entry.get() else { continue };
                Some(id.clone())
            }
            Entry::Vacant(entry) => {
                entry.insert((row["state"] != "no-reply").then(task));
                None
            }
        };
        if row["state"] != "no-reply"
            || !decisions.insert(message.clone())
            || !nonempty(thread)
            || input(row, "reply_source_direction") == "outgoing"
            || row["data"]["result"]["outcome"] != "no-reply"
            || !reviewed(row)?
        {
            continue;
        }
        if let Some(id) = &claimant {
            pending.blocked[s(thread)][&message] = string(id);
        } else {
            handled[s(thread)][&message] = true.into();
        }

        // Intake selects one latest inbound per conversation. Only extend
        // that decision to dated messages actually in this task's snapshot.
        let snapshot = array(input(row, "thread")).iter().filter(|m| {
            m["conversationId"] == *thread
                && !truth(&m["isDraft"])
                && (m["folder"].is_null() || m["folder"] == "inbox")
        });
        let Some(cutoff) = snapshot
            .clone()
            .filter(|m| message_id(&m["internetMessageId"]).as_ref() == Some(&message))
            .filter_map(|m| gates::instant_micros(&m["receivedDateTime"]))
            .min()
        else {
            continue;
        };
        for item in snapshot {
            let Some(id) = message_id(&item["internetMessageId"]) else {
                continue;
            };
            if id == message
                || gates::instant_micros(&item["receivedDateTime"]).is_none_or(|at| at > cutoff)
            {
                continue;
            }
            // An unseen ID has no later claimant. Every older open task
            // must be superseded by this review's dated conversation.
            let blocker = match seen.get(&id) {
                Some(None) => continue,
                Some(Some(task)) => Some(task.as_str()),
                None => claimant.as_deref().or_else(|| {
                    pending
                        .ids
                        .get(&id)
                        .into_iter()
                        .flatten()
                        .find(|other| !snapshot_supersedes(row, other))
                        .map(|other| s(&other["id"]))
                }),
            };
            if let Some(task) = blocker {
                pending.blocked[s(thread)][&id] = string(task);
                continue;
            }
            seen.insert(id.clone(), None);
            // Graph thread reads include Sent mail and may omit the folder.
            handled[s(thread)][&id] = object([
                ("receivedDateTime", item["receivedDateTime"].clone()),
                ("sender", string(address(&item["from"]))),
            ]);
        }
    }
    Ok(handled)
}

pub fn inbound_claim<'a>(blocked: &'a Value, incoming: &Value) -> Option<&'a Value> {
    let id = message_id(&incoming["internetMessageId"])?;
    blocked[s(&incoming["conversationId"])].get(&id)
}

pub fn hold_reason(recipient: &str, claimant: Option<&Value>) -> String {
    match claimant.and_then(Value::as_str) {
        Some(id) => format!("{CLAIM_PREFIX}{id}{HOLD_SUFFIX}"),
        None => format!("A newer incoming message from {recipient}{HOLD_SUFFIX}"),
    }
}

/// Exact decisions need the conversation and normalized ID. For earlier
/// messages also bind the live Inbox row to its snapshot evidence.
pub fn handles_inbound(handled: &Value, incoming: &Value, received: i64) -> bool {
    let Some(id) = message_id(&incoming["internetMessageId"]) else {
        return false;
    };
    let evidence = &handled[s(&incoming["conversationId"])][&id];
    evidence == true
        || (gates::instant_micros(&evidence["receivedDateTime"]) == Some(received)
            && (evidence["sender"] == "" || evidence["sender"] == address(&incoming["from"])))
}

pub fn recovery_binding(row: &Value) -> Value {
    object([
        ("revision", row["revision"].clone()),
        ("hold_reason", row["data"]["hold_reason"].clone()),
    ])
}
pub fn deferred(row: &Value, saved: &Value, now: f64) -> outreach_canon::Result<Value> {
    let binding = digest(&recovery_binding(row))?;
    let interval = if saved["binding"] == binding {
        ((num(&saved["next_at"]) - num(&saved["checked_at"])) * 2.)
            .clamp(RECHECK_SECONDS, MAX_RECHECK_SECONDS)
    } else {
        RECHECK_SECONDS
    };
    Ok(object([
        ("binding", string(binding)),
        ("checked_at", outreach_canon::float(now)?),
        ("next_at", outreach_canon::float(now + interval)?),
    ]))
}
/// Small relationship evidence includes children of every kind and state.
pub fn peer(row: &Value) -> Value {
    let inputs = results::effective_inputs(row);
    object([
        ("id", row["id"].clone()),
        ("kind", row["kind"].clone()),
        ("state", row["state"].clone()),
        (
            "thread_id",
            fallback(&[&inputs["thread_id"], &packet(row)["thread_id"]]).clone(),
        ),
        (
            "automation_parent",
            inputs["automation_parent"]["task_id"].clone(),
        ),
    ])
}
pub fn conflict(row: &Value, peers: &[Value]) -> bool {
    let target = peer(row);
    let parents: BTreeMap<_, _> = peers
        .iter()
        .map(|p| (s(&p["id"]), s(&p["automation_parent"])))
        .collect();
    let continued: BTreeSet<_> = parents
        .values()
        .copied()
        .filter(|id| !id.is_empty())
        .collect();
    let mut ancestors = BTreeSet::new();
    let mut parent = s(&target["automation_parent"]);
    // A continuation carries its ancestors' work. Bound malformed cycles too.
    while !parent.is_empty() && ancestors.insert(parent) {
        parent = parents.get(parent).copied().unwrap_or("");
    }
    // Both adapters supply physical insertion order, independent of inherited
    // dispatch priority. Completed restages still supersede the older letter.
    let arrival = peers.iter().position(|p| p["id"] == row["id"]);
    peers.iter().enumerate().any(|(index, p)| {
        let inactive = [
            "held",
            "failed",
            "verified",
            "no-reply",
            "answered-by-mail",
            "question-closed",
            "owner-discarded",
            "superseded",
            "round-complete",
            "submission-ready",
        ]
        .contains(&s(&p["state"]))
            // Revising parents persist after their children finish;
            // evaluate the children themselves as active replies.
            || (p["state"] == "revising" && continued.contains(s(&p["id"])));
        !ancestors.contains(s(&p["id"]))
            && (p["automation_parent"] == row["id"]
                || (p["id"] != row["id"]
                    && p["kind"] == "reply"
                    && (arrival.is_some_and(|at| index > at) || !inactive)
                    && !s(&target["thread_id"]).is_empty()
                    && p["thread_id"] == target["thread_id"]))
    })
}
/// Select only untouched letters with the original exact PASS and a mail route.
pub fn recover(
    row: &Value,
    attempts: &[Value],
    workflow: &Value,
) -> outreach_canon::Result<Option<Value>> {
    let d = &row["data"];
    if !held_candidate(row)
        || !matches!(route(row), "owner-draft" | "awaiting-mailbox")
        || [
            "draft_receipt",
            "draft_intent",
            "draft_intent_expired",
            "draft_revision_intent",
            "draft_revision_requests",
            "stale_draft_conflict",
            "sent_receipt",
            "send_journal_quarantine",
            "send_journal_retired",
        ]
        .iter()
        .any(|key| truth(&d[*key]))
        || attempts.iter().any(|a| a["item"] == row["id"])
        || d["review"]["verdict"] != "PASS"
        || !crate::reviews::matches_workflow(row, workflow)
        || !crate::transitions::review_current(row, workflow)?
    {
        return Ok(None);
    }
    let mut data = d.clone();
    for key in ["hold_kind", "hold_reason", "last_error", "delivery_blocker"] {
        remove(&mut data, key);
    }
    Ok(Some(data))
}
/// Match the SQL/Python adapter projection; no bodies or other task inputs cross
/// the native context boundary. Packet hashes are computed before projection.
pub fn project(row: &Value) -> outreach_canon::Result<Option<Value>> {
    project_kind(row, "reply")
}
pub fn project_introduction(row: &Value) -> outreach_canon::Result<Option<Value>> {
    project_kind(row, "firstcontact")
}
fn project_kind(row: &Value, kind: &str) -> outreach_canon::Result<Option<Value>> {
    let d = &row["data"];
    let receipt = &d["draft_receipt"];
    if row["kind"] != kind
        || row["state"] != "owner-draft"
        || truth(&d["sent_receipt"])
        || truth(&d["stale_draft_conflict"])
        || s(&receipt["remote_id"]).is_empty()
        || s(&receipt["conversationId"]).is_empty()
    {
        return Ok(None);
    }
    let p = packet(row);
    if !p.is_object() {
        return Ok(None);
    }
    let fields = [
        "remote_id",
        "conversationId",
        "content_hash",
        "saved_at",
        "createdDateTime",
        "sentDateTime",
    ];
    let receipt = Value::Object(
        fields
            .into_iter()
            .filter_map(|key| receipt.get(key).map(|v| (key.to_owned(), v.clone())))
            .collect(),
    );
    Ok(Some(object([
        ("receipt", receipt),
        ("packet_hash", string(digest(&p)?)),
        ("sender", p["sender"].clone()),
        (
            "recipients",
            addresses(&p)
                .into_iter()
                .map(string)
                .collect::<Vec<_>>()
                .into(),
        ),
    ])))
}
pub fn context(rows: &[Value]) -> outreach_canon::Result<Value> {
    let mut saved = vec![];
    for row in rows {
        let receipt = &row["receipt"];
        if s(&receipt["remote_id"]).is_empty()
            || s(&receipt["conversationId"]).is_empty()
            || s(&row["sender"]).is_empty()
            || !row["packet_hash"].is_string()
            || receipt["content_hash"] != row["packet_hash"]
        {
            continue;
        }
        let mut entry = object([
            ("remote_id", receipt["remote_id"].clone()),
            ("conversationId", receipt["conversationId"].clone()),
            ("sender", row["sender"].clone()),
            ("recipients", row["recipients"].clone()),
        ]);
        // Observation time and intent time never prove draft creation.
        let created = fallback(&[
            &receipt["saved_at"],
            &receipt["createdDateTime"],
            &receipt["sentDateTime"],
        ]);
        if let Some(at) = created
            .as_f64()
            .or_else(|| gates::stamp(created))
            .filter(|t| t.is_finite())
        {
            entry["saved_at"] = outreach_canon::float(at)?;
        }
        saved.push(entry);
    }
    Ok(object([("saved_replies", saved.into())]))
}
fn address(value: &Value) -> String {
    casefold(s(&value["emailAddress"]["address"]).trim())
}
pub fn receipts(
    context: &Value,
    account: &str,
    recipient: &str,
    conversation: &Value,
) -> Vec<Value> {
    array(&context["saved_replies"])
        .iter()
        .filter(|r| {
            !s(&r["remote_id"]).is_empty()
                && casefold(s(&r["sender"])) == casefold(account)
                && array(&r["recipients"])
                    .iter()
                    .any(|a| casefold(s(a)) == casefold(recipient))
                && (conversation.is_null() || r["conversationId"] == *conversation)
        })
        .cloned()
        .collect()
}
/// Search metadata only identifies candidates. Adapters must replace every
/// candidate with a bounded live point read before asking `covered`.
pub fn coverage_receipts(
    context: &Value,
    rows: &[Value],
    incoming: &Value,
    account: &str,
    recipient: &str,
) -> Vec<Value> {
    let mut candidates = receipts(context, account, recipient, &incoming["conversationId"]);
    let mut ids: BTreeSet<String> = candidates
        .iter()
        .map(|r| s(&r["remote_id"]).into())
        .collect();
    for draft in rows {
        if draft["folder"] == "drafts"
            && draft["isDraft"] == true
            && draft["conversationId"] == incoming["conversationId"]
            && !s(&draft["id"]).is_empty()
            && array(&draft["internetMessageHeaders"]).iter().any(|h| {
                casefold(s(&h["name"])) == "x-outreach-attempt" && !s(&h["value"]).is_empty()
            })
            && ids.insert(s(&draft["id"]).into())
        {
            candidates.push(object([
                ("remote_id", draft["id"].clone()),
                ("conversationId", incoming["conversationId"].clone()),
                ("sender", string(account)),
                ("recipients", vec![string(recipient)].into()),
            ]));
        }
    }
    candidates
}
/// Only engine-owned drafts in fresh Drafts evidence can cover an incoming row.
/// Ledger receipts alone are never coverage; adapters confirm them by message id.
pub fn covered(
    context: &Value,
    rows: &[Value],
    incoming: &Value,
    account: &str,
    recipient: &str,
) -> bool {
    if !context.is_object() || s(&incoming["conversationId"]).is_empty() {
        return false;
    }
    let Some(at) = gates::instant_micros(&incoming["receivedDateTime"]) else {
        return false;
    };
    let account = casefold(account);
    let recipient = casefold(recipient);
    rows.iter().any(|draft| {
        let receipt = array(&context["saved_replies"])
            .iter()
            .find(|r| r["remote_id"] == draft["id"]);
        let ours = receipt.is_some()
            || array(&draft["internetMessageHeaders"]).iter().any(|h| {
                casefold(s(&h["name"])) == "x-outreach-attempt" && !s(&h["value"]).is_empty()
            });
        let created = if draft["createdDateTime"].is_null() || draft["createdDateTime"] == "" {
            receipt
                .and_then(|r| r["saved_at"].as_f64())
                .map(|t| t * 1_000_000.)
        } else {
            gates::instant_micros(&draft["createdDateTime"]).map(|t| t as f64)
        };
        ours && draft["folder"] == "drafts"
            && draft["isDraft"] == true
            && !s(&draft["id"]).is_empty()
            && draft["conversationId"] == incoming["conversationId"]
            && address(&draft["from"]) == account
            && array(&draft["toRecipients"])
                .iter()
                .chain(array(&draft["ccRecipients"]))
                .any(|a| address(a) == recipient)
            && created.is_some_and(|created| created > at as f64)
    })
}
pub(crate) fn authorize_close(v: &Value, key: &[u8]) -> Result<String> {
    require(
        !key.is_empty(),
        "Owner-draft verification key is not configured",
    )?;
    require(
        verify_typed_envelope(v, key, EnvelopeKind::OwnerDraftClose)?,
        "Invalid owner-draft close request or signature",
    )?;
    require(nonempty(&v["reason"]), "Owner-draft close needs a reason")?;
    require(
        nonempty(&v["superseded_by"]),
        "Missing Sent Internet Message-ID",
    )?;
    digest(v)
}

/// Pin the original handles before asking the writer for fresh observations.
pub(crate) fn close_target<'a>(row: &'a Value, v: &Value) -> Result<&'a str> {
    let data = &row["data"];
    require(
        row["id"] == v["task_id"] && row["request_hash"] == v["request_hash"],
        "Owner-draft request hash changed",
    )?;
    require(row["state"] == "owner-draft", "Task is not an owner draft")?;
    require(
        v["revision"].is_i64() && row["revision"] == v["revision"],
        "Owner-draft revision changed",
    )?;
    require(
        data["sent_receipt"].is_null(),
        "Owner draft already has a sent receipt",
    )?;
    require(
        matches!(
            s(&data["owner_draft_status"]),
            "draft-missing-not-sent" | "sent-ambiguous"
        ),
        "Owner draft is not missing or ambiguous",
    )?;
    let id = &data["draft_receipt"]["remote_id"];
    require(nonempty(id), "Missing draft remote ID")?;
    Ok(s(id))
}

pub(crate) fn receipt_time(receipt: &Value) -> &Value {
    fallback(&[
        &receipt["at"],
        &receipt["saved_at"],
        &receipt["createdDateTime"],
    ])
}

/// Only the writer's ledger can supply a missing timestamp. The coordinator
/// records the receipt in the same tick that saves the draft, after the save,
/// so the first matching revision is a conservative upper bound on save time.
pub(crate) fn close_time(
    row: &Value,
    draft_observation: &Value,
    attempts: &[Value],
    events: &[Value],
    task_events: &[Value],
) -> Option<f64> {
    let receipt = &row["data"]["draft_receipt"];
    let saved = receipt_time(receipt);
    if !saved.is_null() {
        return saved.as_f64().or_else(|| gates::stamp(saved));
    }
    let id = &row["id"];
    let remote = &receipt["remote_id"];
    // The serialized writer (draft_status.refresh) prefers createdDateTime from
    // its own mailbox read while the draft existed and retains it for that ID.
    // A replacement on the same task must never inherit the old save time.
    if draft_observation["remote_id"] == *remote
        && let Some(at) = gates::stamp(&draft_observation["draft_saved_at"])
    {
        return Some(at);
    }
    // Attempts carry identity, events carry time. A send-call follows draft
    // creation, whereas a send-intent can precede it by an arbitrary interval.
    let key = &receipt["attempt_key"];
    let linked = nonempty(key)
        && attempts
            .iter()
            .any(|a| a["item"] == *id && a["key"] == *key);
    let attempt_time = events.iter().filter(|e| e["item"] == *id).find_map(|e| {
        let data = &e["data"];
        let by_key = linked && data["key"] == *key;
        match s(&e["action"]) {
            "send-call" if data["draft_id"].is_null() && by_key => e["at"].as_f64(),
            // A send can also abort after creation. Require its actual draft ID.
            "send-call" | "send-aborted"
                if data["draft_id"] == *remote && (!nonempty(key) || by_key) =>
            {
                e["at"].as_f64()
            }
            _ => None,
        }
    });
    attempt_time.or_else(|| {
        let current = row["revision"].as_i64()?;
        task_events
            .iter()
            .filter(|e| e["id"] == *id && e["data"]["draft_receipt"]["remote_id"] == *remote)
            .filter(|e| e["revision"].as_i64().is_some_and(|rev| rev <= current))
            .min_by_key(|e| e["revision"].as_i64())
            .and_then(|e| e["at"].as_f64())
    })
}

/// The observations come only from the writer's mailbox and ledger, never the asset.
pub(crate) fn close_edit(
    row: &Value,
    v: &Value,
    event: &str,
    observed: &Value,
    saved: Option<f64>,
    now: &Value,
) -> Result<Value> {
    let sent = &observed["sent"];
    require(observed["absent"] == true, "Saved draft is still present")?;
    require(
        sent["internetMessageId"] == v["superseded_by"] && sent["isDraft"] == false,
        "No unique matching message in Sent Items",
    )?;
    let p = packet(row);
    let sender = super::address(&p["sender"]);
    require(
        !sender.is_empty()
            && super::address(&observed["owner"]) == sender
            && super::address(&sent["from"]) == sender,
        "Sent message sender is not the owner",
    )?;
    let receipt = &row["data"]["draft_receipt"];
    let at = &sent["sentDateTime"];
    require(
        gates::stamp(at)
            .zip(saved)
            .is_some_and(|(sent, saved)| sent > saved),
        "Sent message must be later than the draft receipt",
    )?;
    let thread = &sent["conversationId"];
    let recipients = addresses(&p);
    require(
        (nonempty(thread) && (thread == &p["thread_id"] || thread == &receipt["conversationId"]))
            || array(&sent["toRecipients"])
                .iter()
                .chain(array(&sent["ccRecipients"]))
                .any(|a| recipients.contains(&super::address(a))),
        "Sent message is unrelated to the owner draft",
    )?;
    Ok(object([
        (
            "superseded_by",
            object([
                (
                    "evidence_ref",
                    string(format!("graph:sent:{}", s(&v["superseded_by"]))),
                ),
                ("at", at.clone()),
            ]),
        ),
        (
            "owner_draft_close",
            object([
                ("reason", v["reason"].clone()),
                ("event_id", string(event)),
                ("observed_at", now.clone()),
            ]),
        ),
    ]))
}

fn close(q: &Value) -> Result<Value> {
    let v = &q["envelope"];
    let event = authorize_close(v, s(&q["key"]).as_bytes())?;
    if q["seen"] == true {
        return Ok(object([("replay", true.into())]));
    }
    let row = &q["row"];
    let id = close_target(row, v)?;
    if let Some(observed) = q.get("observed") {
        let saved = close_time(
            row,
            &observed["draft_observation"],
            array(&observed["attempts"]),
            array(&observed["events"]),
            array(&observed["task_events"]),
        );
        let edit = close_edit(row, v, &event, observed, saved, &q["now"])?;
        return Ok(object([("state", string("superseded")), ("edit", edit)]));
    }
    Ok(object([
        ("remote_id", string(id)),
        ("internet_id", v["superseded_by"].clone()),
        (
            "needs_history",
            receipt_time(&row["data"]["draft_receipt"]).is_null().into(),
        ),
    ]))
}

fn inbound_claims(claims: &Value) -> Result<Claims> {
    let values = claims
        .as_object()
        .ok_or_else(|| outreach_canon::Error::new("Invalid newer inbound claims"))?;
    values
        .iter()
        .map(|(id, task)| {
            require(
                id.contains('@') && id.starts_with('<') && (task.is_null() || nonempty(task)),
                "Invalid newer inbound claim",
            )?;
            Ok((id.clone(), task.as_str().map(str::to_owned)))
        })
        .collect()
}

pub fn request(q: &Value) -> outreach_canon::Result<Value> {
    match s(&q["operation"]) {
        "close" => Ok(close(q).unwrap_or_else(|e| object([("error", string(e.to_string()))]))),
        "defer" => deferred(&q["row"], &q["saved"], num(&q["now"])),
        "handled-inbound" => Ok(handled_inbound(array(&q["rows"]), &q["workflow"])?.0),
        "handled-inbound-batch" => {
            // Carry the owner of a claim across projection boundaries. Only
            // open rows targeting candidates in this batch need to be repeated.
            let mut seen = inbound_claims(&q["newer"])?;
            let rows = array(&q["rows"]);
            let mut pending = pending_replies(rows);
            require(q["open"].is_array(), "Invalid open inbound claims")?;
            for row in array(&q["open"]) {
                require(
                    row["kind"] == "reply"
                        && nonempty(&row["id"])
                        && crate::mailbox::inbound_task_state(row, false)
                        && (message_id(input(row, "latest_inbound_message_id")).is_some()
                            || referenced_ids(row).next().is_some()),
                    "Invalid open inbound claim",
                )?;
                pending.add_open(row);
            }
            let handled = handled_batch(rows, &mut seen, &mut pending, |row| {
                transitions::review_current_with_digest(row, &q["workflow"], || {
                    let hash = &row["result_digest"];
                    require(
                        crate::validation::hex(hash, 64),
                        "Missing projected result digest",
                    )?;
                    Ok(s(hash).to_owned())
                })
            })?;
            Ok(object([
                ("handled", handled),
                ("claimed", seen.into_iter().collect()),
                ("blocked", pending.blocked),
                ("recipients", pending.recipients.into_iter().collect()),
                (
                    "unaddressed_owners",
                    pending.unaddressed_owners.into_iter().collect(),
                ),
            ]))
        }
        "context" => context(array(&q["rows"])),
        "coverage-receipts" => Ok(coverage_receipts(
            &q["context"],
            array(&q["rows"]),
            &q["incoming"],
            s(&q["account"]),
            s(&q["recipient"]),
        )
        .into()),
        "receipts" => Ok(receipts(
            &q["context"],
            s(&q["account"]),
            s(&q["recipient"]),
            &q["conversation"],
        )
        .into()),
        "covered" => Ok(covered(
            &q["context"],
            array(&q["rows"]),
            &q["incoming"],
            s(&q["account"]),
            s(&q["recipient"]),
        )
        .into()),
        "recover" => {
            let mut edits = vec![];
            let mut faults = vec![];
            let mut peers = array(&q["peers"]).to_vec();
            if !truth(&q["config"]["paused"]) && truth(&q["config"]["kinds"]["reply"]) {
                for row in array(&q["rows"]) {
                    if conflict(row, &peers) {
                        continue;
                    }
                    match recover(row, array(&q["attempts"]), &q["workflows"][s(&row["kind"])]) {
                        Ok(Some(data)) => {
                            let state = route(row);
                            let mut reserved = peer(row);
                            reserved["state"] = string(state);
                            if let Some(p) = peers.iter_mut().find(|p| p["id"] == row["id"]) {
                                *p = reserved;
                            } else {
                                peers.push(reserved);
                            }
                            edits.push(object([
                                ("id", row["id"].clone()),
                                ("revision", row["revision"].clone()),
                                ("state", string(state)),
                                ("data", data),
                            ]));
                        }
                        Ok(None) => (),
                        Err(_) => faults.push(object([
                            ("id", row["id"].clone()),
                            ("type", string("ValueError")),
                        ])),
                    }
                }
            }
            Ok(object([("edits", edits.into()), ("faults", faults.into())]))
        }
        _ => Err(outreach_canon::Error::new("Unknown owner-draft operation")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restage_counts_include_older_open_selections_but_only_the_newest_failure() {
        let selection = outreach_canon::parse(
            r#"{"kind":"reply","request":{"owner":"contact-a",
                "inputs":{"thread_record":{"id":"history"}}}}"#,
        )
        .unwrap();
        let rows = [
            "failed",
            "credit-wait",
            "held",
            "queued",
            "running",
            "verified",
            "failed",
        ]
        .map(|state| {
            let mut row = selection.clone();
            row["state"] = string(state);
            row
        });
        assert_eq!(
            restage_counts(&rows)["rows"],
            outreach_canon::parse(
                r#"[{"owner":"contact-a","registry_thread":"history",
                    "newest_failed":1,"held":1,"other_open":3}]"#
            )
            .unwrap()
        );
    }

    #[test]
    fn open_claims_include_the_effective_target_and_staged_ids() {
        let mut row = outreach_canon::parse(
            r#"{
            "kind":"reply","state":"held",
            "request":{"inputs":{"latest_inbound_message_id":"obsolete@example.invalid",
                "thread_ref":{"internetMessageIds":[" ref@example.invalid ","ROWID"]}}},
            "data":{"thread_inputs":{"latest_inbound_message_id":"earlier@example.invalid"}}
        }"#,
        )
        .unwrap();
        for state in ["held", "awaiting-mailbox"] {
            row["state"] = string(state);
            let pending = pending_replies(std::slice::from_ref(&row));
            assert_eq!(
                pending.ids.into_keys().collect::<BTreeSet<_>>(),
                BTreeSet::from([
                    "<earlier@example.invalid>".into(),
                    "<ref@example.invalid>".into()
                ])
            );
        }
        row["state"] = string("failed");
        assert!(pending_replies(&[row]).ids.is_empty());
    }

    #[test]
    fn projected_claims_reject_unusable_message_ids() {
        let mut q = object([
            ("operation", string("handled-inbound-batch")),
            ("newer", object([])),
            ("open", Value::Array(vec![])),
        ]);
        assert!(request(&q).is_ok());
        q["newer"]["ROWID"] = string("newer");
        assert!(request(&q).is_err());
        q["newer"] = object([]);
        q["open"] = vec![string("ROWID")].into();
        assert!(request(&q).is_err());
    }

    fn fixture() -> (Value, Value, Value) {
        let p = object([
            ("sender", string("sender@example.invalid")),
            ("to", vec![string("author@example.invalid")].into()),
        ]);
        let row = object([
            ("kind", string("reply")),
            ("state", string("owner-draft")),
            (
                "data",
                object([
                    ("result", object([("packet", p.clone())])),
                    (
                        "draft_receipt",
                        object([
                            ("remote_id", string("ours")),
                            ("conversationId", string("other")),
                            ("content_hash", string(digest(&p).unwrap())),
                            ("at", string("2026-11-03T02:00:00Z")),
                        ]),
                    ),
                    (
                        "draft_intent",
                        object([("at", string("2026-11-03T02:00:00Z"))]),
                    ),
                ]),
            ),
        ]);
        let incoming = object([
            ("conversationId", string("other")),
            ("receivedDateTime", string("2026-11-03T01:00:00Z")),
        ]);
        let address = |a| object([("emailAddress", object([("address", string(a))]))]);
        let draft = object([
            ("id", string("ours")),
            ("conversationId", string("other")),
            ("isDraft", true.into()),
            ("folder", string("drafts")),
            ("from", address("sender@example.invalid")),
            (
                "toRecipients",
                vec![address("author@example.invalid")].into(),
            ),
        ]);
        (row, incoming, draft)
    }
    fn ctx(row: &Value) -> Value {
        context(&[project(row).unwrap().unwrap()]).unwrap()
    }
    fn covers(context: &Value, draft: Value, incoming: &Value) -> bool {
        covered(
            context,
            &[draft],
            incoming,
            "sender@example.invalid",
            "author@example.invalid",
        )
    }
    #[test]
    fn observation_and_intent_never_prove_creation() {
        let (mut row, incoming, mut draft) = fixture();
        assert!(!covers(&ctx(&row), draft.clone(), &incoming));
        for created in ["2026-11-03T00:59:00Z", "2026-11-03T01:00:00Z"] {
            row["data"]["draft_receipt"]["saved_at"] = string(created);
            assert!(!covers(&ctx(&row), draft.clone(), &incoming));
        }
        row["data"]["draft_receipt"]["saved_at"] = string("2026-11-03T02:00:00Z");
        assert!(covers(&ctx(&row), draft.clone(), &incoming));
        draft["createdDateTime"] = string("2026-11-03T00:59:00Z");
        assert!(!covers(&ctx(&row), draft, &incoming));
    }
    #[test]
    fn receipt_needs_live_draft_and_manual_metadata_does_not_cover() {
        let (row, incoming, mut draft) = fixture();
        draft["createdDateTime"] = string("2026-11-03T02:00:00Z");
        let context = ctx(&row);
        assert!(!covered(
            &context,
            &[],
            &incoming,
            "sender@example.invalid",
            "author@example.invalid"
        ));
        assert!(covers(&context, draft.clone(), &incoming));
        let empty = object([("saved_replies", Value::Array(vec![]))]);
        assert!(!covers(&empty, draft.clone(), &incoming));
        draft["internetMessageHeaders"] = vec![object([
            ("name", string("x-OUTREACH-attempt")),
            ("value", string("synthetic")),
        ])]
        .into();
        assert!(covers(&empty, draft.clone(), &incoming));
        draft["folder"] = string("deleteditems");
        assert!(!covers(&context, draft, &incoming));
    }
    #[test]
    fn context_checks_packet_hash_and_projects_only_receipt_identity() {
        let (mut row, _, _) = fixture();
        row["kind"] = string("firstcontact");
        assert!(project(&row).unwrap().is_none());
        assert!(project_introduction(&row).unwrap().is_some());
        row["kind"] = string("reply");
        let projected = project(&row).unwrap().unwrap();
        assert_eq!(
            array(&context(&[projected]).unwrap()["saved_replies"]).len(),
            1
        );
        row["data"]["draft_receipt"]["content_hash"] = string("wrong");
        assert!(array(&ctx(&row)["saved_replies"]).is_empty());
    }
    #[test]
    fn continuation_conflicts_even_when_child_is_terminal_or_not_a_reply() {
        let (mut row, _, _) = fixture();
        row["id"] = string("held-parent");
        row["data"]["result"]["packet"]["thread_id"] = string("thread");
        let mut other = object([
            ("id", string("continuation")),
            ("kind", string("reply")),
            ("state", string("queued")),
            ("thread_id", string("thread")),
        ]);
        assert!(conflict(&row, &[other.clone()]));
        other["state"] = string("verified");
        assert!(!conflict(&row, &[other.clone(), peer(&row)]));
        other["automation_parent"] = string("triage-task");
        for state in [
            "no-reply",
            "owner-discarded",
            "question-closed",
            "held",
            "verified",
        ] {
            other["state"] = string(state);
            assert!(conflict(&row, &[peer(&row), other.clone()]));
        }
        other["kind"] = string("research");
        other["automation_parent"] = row["id"].clone();
        assert!(conflict(&row, &[other]));
    }
    #[test]
    fn own_ancestors_are_not_conflicts_even_when_active_or_later() {
        let (mut row, _, _) = fixture();
        row["id"] = string("held-continuation");
        row["data"]["result"]["packet"]["thread_id"] = string("thread");
        for purpose in ["revision", "guard-continuation"] {
            row["request"] = object([(
                "inputs",
                object([(
                    "automation_parent",
                    object([("task_id", string("parent")), ("purpose", string(purpose))]),
                )]),
            )]);
            let parent = object([
                ("id", string("parent")),
                ("kind", string("reply")),
                ("state", string("revising")),
                ("thread_id", string("thread")),
                ("automation_parent", string("ancestor")),
            ]);
            let mut ancestor = object([
                ("id", string("ancestor")),
                ("kind", string("reply")),
                ("state", string("awaiting-review")),
                ("thread_id", string("thread")),
                ("automation_parent", string("missing-ancestor")),
            ]);
            assert!(!conflict(
                &row,
                &[parent.clone(), peer(&row), ancestor.clone()]
            ));
            // Malformed cycles must also terminate the ancestry walk.
            ancestor["automation_parent"] = string("parent");
            assert!(!conflict(&row, &[parent, peer(&row), ancestor]));
        }
    }
    #[test]
    fn revising_peers_defer_to_children_but_keep_later_reply_exclusion() {
        let (mut row, _, _) = fixture();
        row["id"] = string("held");
        row["data"]["result"]["packet"]["thread_id"] = string("thread");
        let parent = object([
            ("id", string("other-parent")),
            ("kind", string("reply")),
            ("state", string("revising")),
            ("thread_id", string("thread")),
        ]);
        assert!(conflict(&row, &[parent.clone(), peer(&row)]));
        let mut child = object([
            ("id", string("other-continuation")),
            ("kind", string("reply")),
            ("state", string("verified")),
            ("thread_id", string("thread")),
            ("automation_parent", string("other-parent")),
        ]);
        assert!(!conflict(
            &row,
            &[parent.clone(), child.clone(), peer(&row)]
        ));
        child["state"] = string("awaiting-review");
        assert!(conflict(&row, &[parent.clone(), child.clone(), peer(&row)]));
        child["state"] = string("verified");
        assert!(conflict(&row, &[parent.clone(), peer(&row), child.clone()]));
        assert!(conflict(&row, &[child, peer(&row), parent]));
    }
    #[test]
    fn held_backoff_doubles_caps_and_resets_for_changed_binding() {
        let row = object([
            ("revision", 4.into()),
            ("data", object([("hold_reason", string("synthetic hold"))])),
        ]);
        let mut saved = Value::Null;
        let mut now = 1000.;
        for interval in [1800., 3600., 7200., 14400., 28800., 57600., 86400., 86400.] {
            saved = deferred(&row, &saved, now).unwrap();
            assert_eq!(num(&saved["next_at"]) - num(&saved["checked_at"]), interval);
            now = num(&saved["next_at"]);
        }
        let mut changed = row;
        changed["revision"] = 5.into();
        let reset = deferred(&changed, &saved, now).unwrap();
        assert_eq!(num(&reset["next_at"]) - now, RECHECK_SECONDS);
    }
}
