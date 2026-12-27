//! Offline Inbox intake and inbound hydration. Mailbox reads are explicit and
//! scripted; production Python retains the ledger and Graph adapters.
pub mod attachments;
mod inbound;
mod intake;
mod subjects;
pub use subjects::{
    requirement as sent_subject_requirement, sent_match as match_sent_subject,
    stamp as utc_stamp_micros,
};
pub mod triage;
use crate::mathesis_delivery::StageResult;
use crate::{array, casefold, object, s, string, truth};
pub use inbound::resolve;
pub use intake::{Options, ReadPriority, advance, intake_order};
use outreach_canon::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;
pub const PAGINATION_LIMIT: &str =
    "Mailbox scan incomplete; preserve the cursor and inspect pagination";
/// Read-only mailbox observations. Inbound matching is the existing Graph
/// adapter's bounded message/header/subject lookup, never a write permission.
pub enum Read {
    VerifyOwner,
    Inbox {
        since: String,
        through: String,
    },
    Thread {
        conversation: String,
        bounce_context: Option<Value>,
    },
    SentSnapshot,
    MatchSent {
        message: Value,
        persons: Vec<Value>,
        datetime: String,
        subjects: Value,
    },
    SentTo(String),
    Locate(Value),
    SentById(String),
    SentSubjects {
        start: i64,
        end: i64,
        incremental: bool,
    },
    Attachment {
        message: Value,
        attachment: Value,
    },
}
pub trait Mailbox {
    fn settings(&self) -> &Value;
    fn supports(&self, name: &str) -> bool;
    fn read(&mut self, read: Read) -> StageResult<Value>;
}
pub(crate) fn address(v: &Value) -> String {
    crate::registry::address(&v["emailAddress"]["address"])
}
pub(crate) fn instant(v: &Value) -> i64 {
    crate::gates::instant_micros(v).unwrap_or(i64::MIN)
}
/// The existing packet source field binds the message being followed up.
pub fn reply_source<'a>(
    incoming: Option<&'a Value>,
    sent: Option<&'a Value>,
    converted: bool,
) -> Option<(&'a Value, &'static str)> {
    if converted
        && let Some(sent) = sent
        && incoming.is_none_or(|m| instant(&sent["sentDateTime"]) > instant(&m["receivedDateTime"]))
    {
        return Some((sent, "sentDateTime"));
    }
    incoming.map(|m| (m, "receivedDateTime"))
}
pub(crate) fn headers(v: &Value) -> BTreeMap<String, String> {
    array(&v["internetMessageHeaders"])
        .iter()
        .filter(|v| truth(&v["name"]))
        .map(|v| (casefold(s(&v["name"])), s(&v["value"]).trim().to_owned()))
        .collect()
}
pub(crate) fn recipients(v: &Value) -> BTreeSet<String> {
    ["toRecipients", "ccRecipients"]
        .into_iter()
        .flat_map(|k| array(&v[k]))
        .map(address)
        .filter(|a| !a.is_empty())
        .collect()
}
pub(crate) fn contacts(rows: &[Value], account: &str) -> BTreeSet<String> {
    rows.iter()
        .flat_map(|m| std::iter::once(address(&m["from"])).chain(recipients(m)))
        .filter(|a| a != account)
        .collect()
}
pub(crate) fn machine(address: &str) -> bool {
    [
        "no-reply",
        "noreply",
        "postmaster",
        "mailer-daemon",
        "mail delivery subsystem",
    ]
    .contains(&casefold(address.trim().rsplit('@').next_back().unwrap_or("")).as_str())
}
pub(crate) fn failure(m: &Value) -> bool {
    static SUBJECT: LazyLock<regex::Regex> = LazyLock::new(|| {
        crate::regex(r"(?i)^\s*(?:Undeliverable|Delivery Status Notification|Mail delivery failed|Returned mail|Delivery has failed)\b").expect("delivery failure subject")
    });
    static RECIPIENT: LazyLock<regex::Regex> = LazyLock::new(|| {
        crate::regex(r"(?im)^\s*(?:Final-Recipient|X-Failed-Recipients)\s*:")
            .expect("delivery failure recipient")
    });
    let local = address(&m["from"])
        .split('@')
        .next()
        .unwrap_or("")
        .to_owned();
    let ndr = ["postmaster", "mailer-daemon", "mail delivery subsystem"];
    ndr.contains(&local.as_str())
        || ndr.contains(&casefold(s(&m["from"]["emailAddress"]["name"]).trim()).as_str())
        || SUBJECT.is_match(s(&m["subject"]))
        || ["final-recipient", "x-failed-recipients"]
            .into_iter()
            .any(|k| headers(m).contains_key(k) || m["dsn_fields"].get(k).is_some())
        || RECIPIENT.is_match(s(&m["body"]["content"]))
}
pub(crate) fn daemon_address(address: &str) -> bool {
    address.trim().split_once('@').is_some_and(|(local, _)| {
        local.eq_ignore_ascii_case("postmaster") || local.eq_ignore_ascii_case("mailer-daemon")
    })
}

/// Check fresh participants before dropping any delivery notices. The
/// hydration snapshot can predate both a refusal and a newly copied address.
pub fn check_reply_refusals(
    messages: &[Value],
    account: &str,
    context: &Value,
) -> outreach_canon::Result<()> {
    let refused = context["reply_refusals"]
        .as_array()
        .filter(|addresses| addresses.iter().all(Value::is_string))
        .ok_or_else(|| {
            outreach_canon::Error::new("Missing or invalid reply_refusals list for converted reply")
        })?;
    if !refused.is_empty()
        && let Some(a) = contacts(messages, account)
            .into_iter()
            .find(|a| refused.iter().any(|r| r == a))
    {
        return Err(outreach_canon::Error::new(format!(
            "Current conversation has an active table-3 refusal: {a}"
        )));
    }
    Ok(())
}

/// Inbox triage hints are not grounds to omit mail from a converted reply.
/// Keep the message unless the writer supplies a complete registry and plan.
pub fn inbound_delivery_failure(m: &Value, account: &str, context: &Value) -> bool {
    let from = &m["from"]["emailAddress"]["address"];
    if truth(&m["isDraft"]) || !daemon_address(s(from)) {
        return false;
    }
    let (Ok(sender), Some(registered), Some(unavailable), Some(planned)) = (
        crate::registry::email(from),
        context["registered_senders"].as_array(),
        context["unavailable"].as_array(),
        context["planned"].as_array(),
    ) else {
        return false;
    };
    sender != casefold(account)
        && !registered.iter().any(|a| a == &sender)
        && !unavailable.is_empty()
        && !planned.is_empty()
        && intake::unique_bounce_recipient(m, account)
            .is_some_and(|recipient| unavailable.iter().any(|a| a == &recipient))
        && !intake::mentions_planned_recipient(m, planned)
}
pub(crate) fn message_key(m: &Value) -> Value {
    crate::ingest::message_id(&m["internetMessageId"])
        .map(string)
        .unwrap_or_else(|| crate::fallback(&[&m["internetMessageId"], &m["id"]]).clone())
        .pipe_if_null(|| {
            Value::Array(vec![
                m["conversationId"].clone(),
                m["receivedDateTime"].clone(),
            ])
        })
}
trait NullFallback {
    fn pipe_if_null(self, f: impl FnOnce() -> Value) -> Value;
}
impl NullFallback for Value {
    fn pipe_if_null(self, f: impl FnOnce() -> Value) -> Value {
        if self.is_null() { f() } else { self }
    }
}
pub(crate) fn fields(m: &Value, keys: &[&str]) -> Value {
    let mut out = object([]);
    for k in keys {
        if let Some(v) = m.get(k) {
            out[*k] = v.clone();
        }
    }
    out
}
pub(crate) const META: [&str; 11] = [
    "id",
    "internetMessageId",
    "conversationId",
    "from",
    "toRecipients",
    "ccRecipients",
    "subject",
    "receivedDateTime",
    "sentDateTime",
    "internetMessageHeaders",
    "dsn_fields",
];
pub(crate) fn merge(a: &mut Value, b: &Value) {
    for (k, v) in b.as_object().into_iter().flatten() {
        a[k] = v.clone();
    }
}
pub(crate) fn coverage(rows: &[Value], finished: bool) -> BTreeMap<String, Vec<Value>> {
    let mut out: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for row in rows.iter().filter(|row| row["kind"] == "reply") {
        for id in inbound_ids(row, finished) {
            out.entry(id).or_default().push(object([
                ("task_id", row["id"].clone()),
                ("state", row["state"].clone()),
            ]));
        }
    }
    out
}

fn finished_inbound(state: &str) -> bool {
    [
        "verified",
        "no-reply",
        "answered-by-mail",
        "question-closed",
        "owner-discarded",
    ]
    .contains(&state)
}

pub(crate) fn inbound_task_state(row: &Value, finished: bool) -> bool {
    let state = s(&row["state"]);
    if finished_inbound(state) {
        return finished;
    }
    // Keep the positive list in sync with managed.thread_staging.INBOUND_STATES.
    crate::collection::active(&row["state"])
        || matches!(
            state,
            "queued"
                | "awaiting-review"
                | "approved"
                | "bounced"
                | "held"
                | "awaiting-mailbox"
                | "owner-draft"
                | "awaiting-user"
                | "decision-recorded"
        )
}

pub(crate) fn inbound_ids(row: &Value, finished: bool) -> BTreeSet<String> {
    if !inbound_task_state(row, finished) {
        return BTreeSet::new();
    }
    let done = finished_inbound(s(&row["state"]));
    let i = &row["request"]["inputs"];
    let mut ids = vec![
        i["latest_inbound_message_id"].clone(),
        row["data"]["thread_inputs"]["latest_inbound_message_id"].clone(),
    ];
    if done {
        let p = crate::fallback(&[
            &row["data"]["packet_override"],
            &row["data"]["result"]["packet"],
        ]);
        ids.push(p["latest_inbound_message_id"].clone());
    } else {
        ids.extend_from_slice(array(&i["thread_ref"]["internetMessageIds"]));
    }
    ids.iter().filter_map(crate::ingest::message_id).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(state: &str) -> Value {
        object([
            ("state", string(state)),
            ("kind", string("reply")),
            ("request", object([("inputs", object([]))])),
            ("data", object([])),
        ])
    }

    #[test]
    fn unlisted_inbound_state_does_not_cover_rows() {
        for state in [
            "unlisted",
            "failed",
            "superseded",
            "revising",
            "submission-ready",
        ] {
            assert!(!inbound_task_state(&task(state), true), "{state}");
        }
        for state in [
            "queued",
            "running",
            "held",
            "awaiting-user",
            "decision-recorded",
        ] {
            assert!(inbound_task_state(&task(state), true), "{state}");
        }
        for state in [
            "verified",
            "no-reply",
            "answered-by-mail",
            "question-closed",
            "owner-discarded",
        ] {
            assert!(inbound_task_state(&task(state), true), "{state}");
            assert!(!inbound_task_state(&task(state), false), "{state}");
        }
    }
}
