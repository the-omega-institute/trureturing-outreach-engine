//! Selection policy for replacing a held cold letter with a historical reply.
use crate::{registry, results, validation::require, *};
use std::collections::{BTreeMap, BTreeSet};

pub const SCHEMA: &str = "outreach.paper-held.v1";
pub(crate) const MESSAGE_ID_KEYS: [&str; 4] =
    ["internetMessageId", "message_id", "Message-ID", "messageId"];
const INDEX_REASON: &str = "already-contacted-use-the-existing-thread";
const ABSENT_TO: &str = "plan includes a To author who is absent from the conversation";
const STALE_PLAN: &str = "planned-address-superseded";
const RECIPIENT_HISTORY: &str = "planned-recipient-history";
const SENT_HISTORY: &str = "already-contacted-in-sent";
const INBOX_HISTORY: &str = "already-contacted-in-inbox";

fn index_contact(reason: &str) -> Option<&str> {
    let (address, reasons) = reason
        .strip_prefix("First-contact index gate refused ")?
        .split_once(": ")?;
    reasons
        .split(", ")
        .any(|r| r == INDEX_REASON)
        .then_some(address)
}

pub const MODE_HOLD: &str = "paper-held-mode-hold";
pub const RECIPIENT_BLOCK: &str = "Paper-held recipient ";
pub const THREAD_DISENGAGED: &str = "thread-disengaged";

fn disengaged(thread: &Value) -> bool {
    [
        "disengagement",
        "no_follow_up_by_email",
        "reply_only_if_new_inbound_from",
        "collaboration_decline",
        "no_follow_up",
    ]
    .iter()
    .any(|key| truth(&thread[*key]))
}

pub(crate) fn thread_gate(thread: &Value) -> Result<()> {
    require(!disengaged(thread), THREAD_DISENGAGED)
}

pub fn packet_recipients(plan: &Value, packet: &Value) -> Result<()> {
    fn addresses(field: &Value) -> BTreeSet<&str> {
        array(field).iter().map(s).collect()
    }
    require(
        ["to", "cc"]
            .into_iter()
            .all(|key| addresses(&plan[key]) == addresses(&packet[key])),
        format!(
            "{RECIPIENT_BLOCK}To/Cc differ from the converted author plan. Use the planned To and Cc."
        ),
    )
}

pub fn thread_reply(config: &Value) -> bool {
    config["firstcontact"]["paper_held"]["mode"] == "thread-reply"
}

fn eligible(row: &Value, superseded: &BTreeSet<&str>) -> bool {
    let data = &row["data"];
    let reason = s(&data["reason"]);
    row["kind"] == "firstcontact"
        && ((row["state"] == "held" && !truth(&data["successor"]))
            || (row["state"] == "superseded" && superseded.contains(s(&data["successor"]))))
        && (reason == results::PAPER_CONTACT_REASON || index_contact(reason).is_some())
}

pub(crate) fn unsent_superseded(reply: &Value) -> bool {
    let data = &reply["data"];
    reply["state"] == "superseded"
        && !truth(&data["sent_receipt"])
        && data["owner_draft_close"].is_null()
        && (data["draft_receipt"].is_null()
            || data["stale_draft_replacement"]["verified_absent"] == true)
}

type ThreadKeys<'a> = BTreeSet<(&'static str, &'a str)>;

fn record_keys(record: &Value) -> ThreadKeys<'_> {
    let mut keys = ThreadKeys::new();
    keys.insert(("thread", s(&record["id"])));
    for event in [
        record,
        &record["mail_match"],
        &record["last_in"],
        &record["last_out"],
    ] {
        keys.insert(("conversation", s(&event["conversationId"])));
        for field in MESSAGE_ID_KEYS {
            keys.insert(("message", message_id(&event[field])));
        }
    }
    keys.retain(|(_, id)| !id.is_empty());
    keys
}

fn reply_keys(reply: &Value) -> ThreadKeys<'_> {
    let inputs = &reply["request"]["inputs"];
    let data = &reply["data"];
    let mut keys = record_keys(&inputs["thread_record"]);
    keys.insert(("thread", s(&inputs["thread_ref"]["thread_id"])));
    if let Some(conversation) = data["draft_receipt"]
        .get("conversationId")
        .and_then(Value::as_str)
    {
        keys.insert(("conversation", conversation));
    }
    for target in [
        inputs,
        &data["thread_inputs"],
        &data["packet_override"],
        &data["result"]["packet"],
    ] {
        keys.insert(("conversation", s(&target["thread_id"])));
        keys.insert(("message", message_id(&target["latest_inbound_message_id"])));
        keys.insert(("message", message_id(&target["latest_sent_message_id"])));
        keys.extend(
            array(&target["thread_ref"]["internetMessageIds"])
                .iter()
                .map(|id| ("message", message_id(id))),
        );
        keys.extend(
            array(&target["thread"])
                .iter()
                .filter_map(|m| m.get("internetMessageId"))
                .map(|id| ("message", message_id(id))),
        );
    }
    keys.retain(|(_, id)| !id.is_empty());
    keys
}

fn busy_reply_keys<'a>(replies: &'a [Value], converted: &'a [Value]) -> ThreadKeys<'a> {
    let open: BTreeSet<_> = replies
        .iter()
        .chain(converted)
        .filter(|reply| {
            ![
                "verified",
                "no-reply",
                "failed",
                "superseded",
                "owner-discarded",
                "answered-by-mail",
                "question-closed",
            ]
            .contains(&s(&reply["state"]))
        })
        .map(|reply| s(&reply["id"]))
        .collect();
    replies
        .iter()
        .chain(converted)
        .filter(|reply| {
            open.contains(s(&reply["id"]))
                || (reply["state"] == "superseded"
                    && open.contains(s(&reply["data"]["superseded_by"])))
        })
        .flat_map(reply_keys)
        .collect()
}

fn source_keys(inputs: &Value) -> BTreeSet<(&str, &str)> {
    [
        ("note", &inputs["pipeline"]["note_task_id"]),
        ("identity", &inputs["pipeline"]["source_identity"]),
        ("identity", &inputs["source_result"]["source_identity"]),
        ("result", &inputs["pipeline"]["result_id"]),
        ("result", &inputs["result_id"]),
        ("result", &inputs["result"]["id"]),
        ("result", &inputs["source_result"]["id"]),
        ("result", &inputs["source_result"]["result_id"]),
    ]
    .into_iter()
    .filter_map(|(kind, v)| {
        truth(v)
            .then_some((kind, s(v)))
            .filter(|(_, id)| !id.is_empty())
    })
    .collect()
}

// A key is an unusable address. An NDR alone supplies no replacement.
type AddressChanges = BTreeMap<String, BTreeSet<String>>;

fn address_changes(people: &[Value]) -> AddressChanges {
    let mut changes = AddressChanges::new();
    for person in people {
        let aliases = array(&person["emails"]);
        for row in array(&person["records"]) {
            for entry in array(&row["hub"]["undeliverable_addresses"]) {
                let old = registry::address(&entry["email"]);
                if aliases.iter().any(|a| a == &old) {
                    changes.entry(old).or_default();
                }
            }
            for entry in array(&row["hub"]["superseded_addresses"]) {
                let old = registry::address(&entry["email"]);
                // Match registry preflight's person boundary. Only the old
                // address's own registered row can also supply a link.
                if !aliases.iter().any(|a| a == &old) {
                    continue;
                }
                let targets = changes.entry(old.clone()).or_default();
                if old == registry::address(&row["email"]) {
                    targets.insert(registry::address(&entry["current"]));
                }
            }
        }
    }
    changes
}

// Follow only explicit supersessions to a unique registered address of this author.
fn current_address<'a>(
    address: &'a str,
    person: &Value,
    changes: &'a AddressChanges,
) -> Option<&'a str> {
    if !changes.contains_key(address) {
        return Some(address);
    }
    let mut pending = vec![(address, false)];
    let mut visiting = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut current = None;
    while let Some((a, leaving)) = pending.pop() {
        if leaving {
            visiting.remove(a);
            continue;
        }
        // A cycle cannot grant participation, even if it also has an exit.
        if visiting.contains(a) {
            return None;
        }
        if !seen.insert(a) {
            continue;
        }
        // Every hop, including an intermediate address, must be registered
        // on this person. A path through another contact is never evidence.
        if !array(&person["records"])
            .iter()
            .any(|r| registry::address(&r["email"]) == a)
        {
            return None;
        }
        if let Some(next) = changes.get(a) {
            visiting.insert(a);
            pending.push((a, true));
            pending.extend(next.iter().map(|target| (target.as_str(), false)));
        } else if current.is_some() {
            return None;
        } else {
            current = Some(a);
        }
    }
    current
}

/// Project only the explicit predecessors of the reviewed To addresses.
/// Recompute from the writer's registry, never from staged or hydrated inputs.
fn to_predecessors(plan: &Value, people: &[Value], changes: &AddressChanges) -> Result<Value> {
    let mut sources = object([]);
    for value in array(&plan["to"]) {
        let address = registry::email(value)?;
        if let Some(next) = changes.get(&address) {
            let reason = if next.is_empty() {
                "undeliverable-address"
            } else {
                "superseded-address"
            };
            return Err(Error::new(format!("{RECIPIENT_BLOCK}{address}: {reason}")));
        }
        let Some(person) = person_at(people, &address) else {
            continue;
        };
        let prior: Vec<_> = array(&person["records"])
            .iter()
            .map(|r| registry::address(&r["email"]))
            .filter(|old| {
                old != &address && current_address(old, person, changes) == Some(address.as_str())
            })
            .map(string)
            .collect();
        if !prior.is_empty() {
            sources[&address] = prior.into();
        }
    }
    Ok(sources)
}

/// Use the same live registry projection for hydration and mailbox writes.
pub(crate) fn bounce_context(plan: &Value, people: &[Value], tables: &Value) -> Result<Value> {
    off_plan_bounces(plan, people, tables, address_changes(people))
}

fn off_plan_bounces(
    plan: &Value,
    people: &[Value],
    tables: &Value,
    mut unavailable: AddressChanges,
) -> Result<Value> {
    let mut planned = Vec::new();
    for key in ["to", "cc"] {
        let values = plan[key]
            .as_array()
            .ok_or_else(|| Error::new("Missing converted recipient plan"))?;
        for value in values {
            let address = registry::email(value)?;
            unavailable.remove(&address);
            planned.push(string(address));
        }
    }
    // A table-3 sender need not have a table-1 contact. Registration is
    // independent of whether the refusal currently blocks replies.
    let registered_senders = people
        .iter()
        .chain(array(&tables["refusals"]["refusals"]))
        .flat_map(|row| array(&row["emails"]))
        .filter(|email| mailbox::daemon_address(s(email)))
        .map(registry::address)
        .collect::<BTreeSet<_>>();
    Ok(object([
        ("planned", Value::Array(planned)),
        (
            "registered_senders",
            Value::Array(registered_senders.into_iter().map(string).collect()),
        ),
        (
            "unavailable",
            Value::Array(unavailable.into_keys().map(string).collect()),
        ),
    ]))
}

pub(crate) fn preflight_context(plan: &Value, tables: &Value) -> Result<Value> {
    let people = registry::people(tables)?;
    let changes = address_changes(&people);
    let predecessors = to_predecessors(plan, &people, &changes)?;
    let mut context = off_plan_bounces(plan, &people, tables, changes)?;
    context["reply_refusals"] = registry::reply_refusal_addresses(tables, &people);
    Ok(object([
        ("to_predecessors", predecessors),
        ("bounce_context", context),
    ]))
}

/// Keep the observed addresses separate from the replacements. In particular,
/// these matches confer no permission to quote an individual message.
fn participating_predecessors(
    plan: &Value,
    actual: &BTreeSet<String>,
    predecessors: &Value,
) -> Result<Value> {
    let mut matched = object([]);
    for address in array(&plan["to"])
        .iter()
        .map(s)
        .filter(|a| !actual.contains(*a))
    {
        let prior: Vec<_> = array(&predecessors[address])
            .iter()
            .filter(|old| actual.contains(s(old)))
            .cloned()
            .collect();
        require(!prior.is_empty(), format!("{RECIPIENT_BLOCK}{ABSENT_TO}"))?;
        matched[address] = prior.into();
    }
    Ok(matched)
}

/// Both Graph adapters provide the non-draft participants and the anchor's
/// recipients. A replacement is new to the mailbox even on an existing thread.
pub fn recipient_exception(
    plan: &Value,
    packet: &Value,
    anchor: &BTreeSet<String>,
    participants: &BTreeSet<String>,
    predecessors: &Value,
) -> Result<Value> {
    packet_recipients(plan, packet)?;
    let matched = participating_predecessors(plan, participants, predecessors)?;
    let recipients: BTreeSet<_> = array(&plan["to"])
        .iter()
        .chain(array(&plan["cc"]))
        .map(s)
        .collect();
    // Only actual earlier To participants are exempt from first-contact checks.
    let added: BTreeSet<_> = array(&plan["cc"])
        .iter()
        .map(s)
        .filter(|a| !anchor.contains(*a))
        .chain(
            array(&plan["to"])
                .iter()
                .map(s)
                .filter(|a| !participants.contains(*a)),
        )
        .collect();
    let removed: Vec<_> = anchor
        .iter()
        .filter(|a| !recipients.contains(a.as_str()))
        .map(string)
        .collect();
    if added.is_empty() && removed.is_empty() {
        return Ok(Value::Null);
    }
    let mut exception = object([
        ("basis", string("converted-firstcontact")),
        (
            "added",
            Value::Array(added.into_iter().map(string).collect()),
        ),
        ("replaced", removed.into()),
    ]);
    if truth(&matched) {
        exception["superseded_to"] = matched;
    }
    Ok(exception)
}

fn conversion_enabled(config: &Value) -> bool {
    thread_reply(config)
        && !truth(&config["paused"])
        && config["kinds"]["reply"] == true
        && config["kinds"]["firstcontact"] == true
}

// Never parse last_error, which may be truncated or describe a transient failure.
fn history_block(data: &Value) -> Option<(String, &'static str)> {
    let (raw, reason) = s(&data["hold_reason"])
        .strip_prefix(RECIPIENT_BLOCK)?
        .split_once(": ")?;
    let reason = [SENT_HISTORY, INBOX_HISTORY]
        .into_iter()
        .find(|r| *r == reason)?;
    if raw != raw.trim() {
        return None;
    }
    Some((registry::email(&string(raw)).ok()?, reason))
}

/// Retire stale held replies before the writer rereads first-contact revisions.
/// This operation never selects or stages a first contact.
pub fn supersessions(input: &Value) -> Result<Value> {
    if !conversion_enabled(&input["config"]) {
        return Ok(Value::Array(vec![]));
    }
    let changes = address_changes(&registry::people(&input["tables"])?);
    let barrier = send_journal::barrier(array(&input["journal_entries"]), false);
    let mut edits = Vec::new();
    for reply in array(&input["converted_replies"]) {
        let data = &reply["data"];
        if reply["state"] != "held"
            // Only a direct first-contact link can recover this request
            // after retirement. A registered continuation belongs to its parent.
            || reply["has_predecessor"] != true
            || reply["delivery_attempted"] != false
            || truth(&reply["send_pending"])
            || barrier["block_all"] == true
            || array(&barrier["blocked_tasks"]).contains(&reply["id"])
            || data["hold_kind"] == "send-journal"
            || [
                "draft_intent",
                "draft_revision_intent",
                "stale_draft_conflict",
                "packet_override",
                "draft_receipt",
                "sent_receipt",
                "owner_draft_close",
                "send_journal_quarantine",
                "send_journal_retired",
            ]
            .iter()
            .any(|key| data.get(*key).is_some())
        {
            continue;
        }
        let plan = &reply["request"]["inputs"]["converted_firstcontact"];
        let (reason, affected) = if data["hold_kind"] == "delivery-terminal"
            && let Some((address, _)) = history_block(data)
        {
            // A To history block is permanent, even if a different address
            // has since gone stale. Require unambiguous Cc-only membership.
            let recipients = |key: &str| {
                array(&plan[key])
                    .iter()
                    .map(registry::email)
                    .collect::<Result<BTreeSet<_>>>()
            };
            let (Ok(to), Ok(cc)) = (recipients("to"), recipients("cc")) else {
                continue;
            };
            if to.is_empty() || to.contains(&address) || !cc.contains(&address) {
                continue;
            }
            (RECIPIENT_HISTORY, BTreeSet::from([address]))
        } else {
            let stale = array(&plan["to"])
                .iter()
                .chain(array(&plan["cc"]))
                .filter_map(|v| registry::email(v).ok())
                .filter(|a| changes.contains_key(a))
                .collect();
            (STALE_PLAN, stale)
        };
        if !affected.is_empty() {
            edits.push(object([
                ("id", reply["id"].clone()),
                ("revision", reply["revision"].clone()),
                (
                    "supersede",
                    object([
                        ("reason", string(reason)),
                        (
                            "affected_addresses",
                            Value::Array(affected.into_iter().map(string).collect()),
                        ),
                    ]),
                ),
            ]));
        }
    }
    Ok(Value::Array(edits))
}

/// Select only first-contact rows from the post-supersession snapshot.
pub fn plan(input: &Value) -> Result<Value> {
    let config = &input["config"];
    if !conversion_enabled(config) || array(&input["rows"]).is_empty() {
        return Ok(Value::Array(vec![]));
    }
    let tables = &input["tables"];
    let people = registry::people(tables)?;
    let changes = address_changes(&people);
    let budget = input["budget"]
        .as_u64()
        .or_else(|| config["automation"]["max_new_tasks_per_tick"].as_u64())
        .unwrap_or(4);
    let pending = pending_addresses(&input["pending_packets"], &people);
    let replies = array(&input["converted_replies"]);
    let mut busy = busy_reply_keys(array(&input["replies"]), replies);
    busy.extend(
        array(&input["busy_threads"])
            .iter()
            .map(|id| ("thread", s(id)))
            .filter(|(_, id)| !id.is_empty()),
    );
    let records = array(&tables["threads"]["lines"]);
    let superseded: BTreeSet<_> = replies
        .iter()
        .filter(|reply| unsent_superseded(reply) && !truth(&reply["send_pending"]))
        .map(|reply| s(&reply["id"]))
        .collect();
    let history = CcHistory::new(records, replies, &superseded);
    let rows: Vec<_> = array(&input["rows"])
        .iter()
        .filter(|row| eligible(row, &superseded))
        .collect();
    let existing: Vec<_> = replies
        .iter()
        .filter(|reply| reply["state"] != "failed" && !superseded.contains(s(&reply["id"])))
        .map(|reply| {
            (
                source_keys(&reply["request"]["inputs"]["converted_firstcontact"]),
                &reply["id"],
            )
        })
        .collect();
    let mut covered = BTreeSet::new();
    let mut edits = Vec::new();
    let mut staged = 0;
    for row in &rows {
        if covered.contains(s(&row["id"])) {
            continue;
        }
        let keys = source_keys(&row["request"]["inputs"]);
        let mut selection =
            if let Some((_, id)) = existing.iter().find(|(other, _)| !keys.is_disjoint(other)) {
                object([("successor", (*id).clone())])
            } else if truth(&row["staging_blocked"]) {
                continue;
            } else {
                select(row, tables, config, &people, &history, &pending, &changes)
                    .unwrap_or_else(|err| string(format!("row-error: {err}")))
            };
        if selection.is_string() && selection == row["data"]["paper_held_conversion"] {
            continue;
        }
        if let Some(record) = records
            .iter()
            .find(|record| record["id"] == selection["thread_id"] && truth(&selection["thread_id"]))
        {
            let mut keys = record_keys(record);
            if let Some(previous) = replies
                .iter()
                .find(|reply| reply["id"] == row["data"]["successor"])
            {
                let previous_keys = reply_keys(previous);
                if !keys.is_disjoint(&previous_keys) {
                    keys.extend(previous_keys);
                }
            }
            for message in array(&row["data"]["mailbox_history"]["messages"]) {
                if keys.contains(&("message", message_id(&message["internetMessageId"]))) {
                    let conversation = s(&message["conversationId"]);
                    if !conversation.is_empty() {
                        keys.insert(("conversation", conversation));
                    }
                }
            }
            if staged >= budget || !busy.is_disjoint(&keys) {
                continue;
            }
            busy.extend(keys);
            staged += 1;
        }
        if selection.is_object() {
            let mut previous = BTreeSet::new();
            let predecessors = rows
                .iter()
                .filter(|other| {
                    !covered.contains(s(&other["id"]))
                        && (row["id"] == other["id"]
                            || !keys.is_disjoint(&source_keys(&other["request"]["inputs"])))
                })
                .map(|other| {
                    if other["state"] == "superseded" {
                        previous.insert(s(&other["data"]["successor"]));
                    }
                    object([
                        ("id", other["id"].clone()),
                        ("revision", other["revision"].clone()),
                    ])
                })
                .collect::<Vec<_>>();
            // A reply slot can become available several ticks after retirement.
            // Follow the durable predecessor links, including grouped duplicates.
            // The writer reads the actual answers only inside the staging transaction.
            if selection.get("successor").is_none() && !previous.is_empty() {
                let mut sources = Vec::new();
                for reply in replies.iter().filter(|reply| {
                    previous.contains(s(&reply["id"]))
                        && matches!(s(&reply["data"]["reason"]), STALE_PLAN | RECIPIENT_HISTORY)
                }) {
                    sources.push(object([
                        ("id", reply["id"].clone()),
                        ("revision", reply["revision"].clone()),
                    ]));
                    if truth(&reply["request"]["inputs"]["user_decision_ever"])
                        || truth(&reply["data"]["thread_inputs"]["user_decision_ever"])
                        || truth(&reply["data"]["result"]["packet"]["user_decision_ever"])
                    {
                        selection["user_decision_ever"] = true.into();
                    }
                }
                if !sources.is_empty() {
                    selection["carry_from"] = Value::Array(sources);
                }
            }
            covered.extend(predecessors.iter().map(|r| s(&r["id"]).to_owned()));
            selection["predecessors"] = Value::Array(predecessors);
        }
        edits.push(object([
            ("id", row["id"].clone()),
            ("revision", row["revision"].clone()),
            ("selection", selection),
        ]));
    }
    Ok(Value::Array(edits))
}

fn person_at<'a>(people: &'a [Value], address: &str) -> Option<&'a Value> {
    people
        .iter()
        .find(|p| array(&p["emails"]).iter().any(|a| a == address))
}

fn pending_addresses(packets: &Value, people: &[Value]) -> BTreeSet<String> {
    let mut addresses = BTreeSet::new();
    for a in array(packets)
        .iter()
        .flat_map(|p| array(&p["to"]).iter().chain(array(&p["cc"])))
    {
        let address = registry::address(a);
        if let Some(person) = person_at(people, &address) {
            addresses.extend(array(&person["emails"]).iter().map(s).map(str::to_owned));
        }
        addresses.insert(address);
    }
    addresses
}

fn owner_controlled(person: &Value, tables: &Value) -> bool {
    let matches = |value: &str| {
        let value = casefold(value.trim());
        !value.is_empty()
            && (value == casefold(s(&person["name"]))
                || array(&person["emails"]).iter().any(|a| s(a) == value)
                || array(&person["records"])
                    .iter()
                    .any(|r| casefold(s(&r["id"])) == value))
    };
    let entry_matches = |entry: &Value| {
        let value = s(entry).trim();
        matches(value)
            || value
                .strip_suffix(')')
                .and_then(|value| value.rsplit_once('('))
                .or_else(|| {
                    value
                        .strip_suffix('>')
                        .and_then(|value| value.rsplit_once('<'))
                })
                .is_some_and(|(name, address)| {
                    matches(name) || (registry::email(&string(address)).is_ok() && matches(address))
                })
    };
    gates::controlled(person, tables)
        || array(&tables["threads"]["ownership"]["excluded_people"])
            .iter()
            .any(|v| {
                entry_matches(v)
                    || ["id", "contact_id", "name", "email"]
                        .iter()
                        .any(|k| entry_matches(&v[*k]))
            })
}

/// Shared owner check for historical hydration and fresh delivery.
pub(crate) fn owner_participant_gate<'a>(
    addresses: impl IntoIterator<Item = &'a Value>,
    tables: &Value,
    people: &[Value],
) -> Result<()> {
    for value in addresses {
        let address = registry::email(value)?;
        require(
            !person_at(people, &address).is_some_and(|p| owner_controlled(p, tables)),
            format!("{RECIPIENT_BLOCK}{address}: owner-controlled"),
        )?;
    }
    Ok(())
}

pub(crate) fn hydration_recipients(
    plan: &Value,
    added: &Value,
    actual: &BTreeSet<String>,
    source_recipients: &Value,
    tables: &Value,
    people: &[Value],
) -> Result<()> {
    let to = array(&plan["to"]);
    owner_participant_gate(
        to.iter().chain(array(&plan["cc"])).chain(array(added)),
        tables,
        people,
    )?;
    // Look at the predecessor when an older plan records only planned addresses.
    let author_emails = array(plan.get("author_emails").unwrap_or(source_recipients));
    let omitted = |address: &String| {
        let person = person_at(people, address);
        let matches = |value: &Value| {
            let candidate = registry::address(value);
            &candidate == address
                || person
                    .is_some_and(|p| array(&p["emails"]).iter().any(|email| email == &candidate))
        };
        !to.iter().any(matches) && author_emails.iter().chain(array(&plan["cc"])).any(matches)
    };
    require(
        !actual.iter().any(omitted),
        format!(
            "{RECIPIENT_BLOCK}plan omits a participating paper author from To. Update the thread record and stage a new conversion."
        ),
    )?;
    let predecessors = to_predecessors(plan, people, &address_changes(people))?;
    participating_predecessors(plan, actual, &predecessors)?;
    Ok(())
}

pub fn delivery_keys(
    inputs: &Value,
    added: &Value,
    superseded_to: &Value,
    reviewed_problems: &Value,
    tables: &Value,
    config: &Value,
    pending: &Value,
) -> Result<Vec<String>> {
    let people = registry::people(tables)?;
    let predecessors = to_predecessors(inputs, &people, &address_changes(&people))?;
    let planned = || array(&inputs["to"]).iter().chain(array(&inputs["cc"]));
    owner_participant_gate(planned().chain(array(added)), tables, &people)?;
    let pending = pending_addresses(pending, &people);
    let mut problems = gates::field_ids(&[
        &inputs["pipeline"],
        &inputs["result"],
        &inputs["source_result"],
    ]);
    problems.extend(
        array(&inputs["problem_ids"])
            .iter()
            .chain(array(reviewed_problems))
            .filter_map(Value::as_str)
            .map(str::to_owned),
    );
    problems.extend(
        [&inputs["problem_id"], &inputs["result_id"]]
            .into_iter()
            .filter_map(Value::as_str)
            .map(str::to_owned),
    );
    let mut keys = BTreeSet::new();
    for value in array(added) {
        let address = registry::email(value)?;
        let blocked = |reason: &str| Error::new(format!("{RECIPIENT_BLOCK}{address}: {reason}"));
        let person =
            person_at(&people, &address).ok_or_else(|| blocked("unregistered-recipient"))?;
        if delivery::home_recipient(&address, config) {
            return Err(blocked("home-domain"));
        }
        if pending.contains(&address) {
            return Err(blocked("pending-send"));
        }
        // Only an added To with fresh mailbox evidence may carry the old
        // conversation forward. Cc additions always use the full person.
        let prior = if array(&inputs["to"]).contains(value) {
            let prior = array(&superseded_to[&address]);
            require(
                !prior.is_empty()
                    && prior
                        .iter()
                        .all(|a| array(&predecessors[&address]).contains(a)),
                format!("{RECIPIENT_BLOCK}{ABSENT_TO}"),
            )?;
            prior
        } else {
            &[]
        };
        let reasons = registry::preflight_except_history(
            &address,
            s(&person["name"]),
            tables,
            &people,
            prior,
        )?;
        if let Some(reason) = reasons.first() {
            return Err(blocked(reason));
        }
        if registry::active_thread_except(person, tables, prior)? {
            return Err(blocked(INDEX_REASON));
        }
        // A verified replacement To continues the same scholar's original
        // contact. Its permanent scholar reservation belongs to that letter.
        if prior.is_empty() {
            keys.insert(outreach_canon::digest(&Value::Array(vec![
                string("firstcontact-scholar"),
                person["id"].clone(),
            ]))?);
        }
        for problem in &problems {
            keys.insert(outreach_canon::digest(&Value::Array(vec![
                string("firstcontact"),
                value.clone(),
                string(problem),
            ]))?);
        }
    }
    for value in planned() {
        let address = registry::email(value)?;
        let name = person_at(&people, &address).map_or("", |person| s(&person["name"]));
        require(
            !refused(&registry::preflight(&address, name, tables, &people)?),
            format!("{RECIPIENT_BLOCK}{address}: table-3-refusal-or-stop-boundary"),
        )?;
    }
    Ok(keys.into_iter().collect())
}

pub fn recipient_check(input: &Value) -> Value {
    let tables = &input["tables"];
    let addresses = |key: &str| {
        array(&input[key])
            .iter()
            .map(s)
            .map(str::to_owned)
            .collect()
    };
    let answer = |result: Result<Value>, key: &str| match result {
        Ok(value) => object([(key, value)]),
        Err(err) => object([("error", string(err.to_string()))]),
    };
    let result = match s(&input["phase"]) {
        "predecessors" => {
            return answer(
                registry::people(tables).and_then(|people| {
                    to_predecessors(&input["converted"], &people, &address_changes(&people))
                }),
                "predecessors",
            );
        }
        "bounce-context" => {
            return answer(
                registry::people(tables)
                    .and_then(|people| bounce_context(&input["converted"], &people, tables)),
                "context",
            );
        }
        "mailbox-context" => {
            return answer(preflight_context(&input["converted"], tables), "context");
        }
        phase @ ("delivery-failures" | "hydration-failures") => {
            let messages = array(&input["messages"]);
            let account = s(&input["account"]);
            let context = &input["bounce_context"];
            // Hydration checks the complete conversation against the registry
            // directly. Fresh reads for writes must use the writer's projection.
            let checked = if phase == "hydration-failures" {
                Ok(())
            } else {
                mailbox::check_reply_refusals(messages, account, context)
            };
            return answer(
                checked.map(|()| {
                    Value::Array(
                        messages
                            .iter()
                            .map(|message| {
                                mailbox::inbound_delivery_failure(message, account, context).into()
                            })
                            .collect(),
                    )
                }),
                "failures",
            );
        }
        "preflight" => {
            return answer(
                recipient_exception(
                    &input["converted"],
                    &input["packet"],
                    &addresses("anchor"),
                    &addresses("participants"),
                    &input["predecessors"],
                ),
                "exception",
            );
        }
        "thread" => thread_gate(&input["thread"]).map(|()| Vec::new()),
        "hydration" => registry::people(tables)
            .and_then(|people| {
                hydration_recipients(
                    &input["converted"],
                    &input["added"],
                    &addresses("participants"),
                    &input["source_recipients"],
                    tables,
                    &people,
                )
            })
            .map(|()| Vec::new()),
        "delivery" => delivery_keys(
            &input["converted"],
            &input["added"],
            &input["superseded_to"],
            &input["problem_ids"],
            tables,
            &input["config"],
            &input["pending_packets"],
        ),
        _ => Err(Error::new("Unknown paper-held recipient check")),
    };
    answer(
        result.map(|keys| Value::Array(keys.into_iter().map(string).collect())),
        "keys",
    )
}

// Index thread evidence once for the batch. Only mailbox observations and
// earlier history blocks depend on the particular first-contact source.
struct CcHistory<'a> {
    threaded: BTreeSet<String>,
    retired: Vec<&'a Value>,
}

impl<'a> CcHistory<'a> {
    fn new(threads: &[Value], replies: &'a [Value], superseded: &BTreeSet<&str>) -> Self {
        // A closed thread need not appear in the active-thread gate.
        let threaded = threads
            .iter()
            .filter(|t| truth(&t["last_in"]) || truth(&t["last_out"]))
            .flat_map(|t| builders::thread_addresses(t).chain(t.get("correspondent_email")))
            .map(registry::address)
            .collect();
        let retired = replies
            .iter()
            .filter(|r| {
                r["data"]["reason"] == RECIPIENT_HISTORY && superseded.contains(s(&r["id"]))
            })
            .collect();
        Self { threaded, retired }
    }

    fn observations(&self, row: &Value) -> BTreeMap<String, &'static str> {
        let mut history = BTreeMap::new();
        for message in array(&row["data"]["mailbox_history"]["messages"]) {
            if truth(&message["isDraft"]) || message["direction"] == "draft" {
                continue;
            }
            let addresses = array(&message["addresses"]);
            match (s(&message["folder"]), s(&message["direction"])) {
                ("sentitems", _) | ("", "outgoing") => {
                    for address in addresses {
                        history.insert(registry::address(address), SENT_HISTORY);
                    }
                }
                ("inbox", _) | ("", "incoming") => {
                    // The participant search also matches To and Cc. Preflight
                    // checks Sent first and only counts Inbox for the sender.
                    let sender = &message["sender"];
                    if addresses.contains(sender) {
                        history
                            .entry(registry::address(sender))
                            .or_insert(INBOX_HISTORY);
                    }
                }
                _ => continue,
            }
        }
        // A second Cc may fail after the first-contact link has moved on.
        // Use the same source keys that group duplicate first contacts.
        let keys = source_keys(&row["request"]["inputs"]);
        for reply in &self.retired {
            let prior = &reply["request"]["inputs"]["converted_firstcontact"];
            if reply["id"] != row["data"]["successor"]
                && prior["task_id"] != row["id"]
                && keys.is_disjoint(&source_keys(prior))
            {
                continue;
            }
            let block = history_block(&reply["data"]);
            for value in array(&reply["data"]["affected_addresses"]) {
                let address = registry::address(value);
                let reason = block
                    .as_ref()
                    .filter(|(a, _)| *a == address)
                    .map_or(RECIPIENT_HISTORY, |(_, reason)| *reason);
                history.insert(address, reason);
            }
        }
        history
    }

    fn reason(
        &self,
        person: &Value,
        observed: &BTreeMap<String, &'static str>,
    ) -> Option<&'static str> {
        let aliases = array(&person["emails"]);
        if let Some(reason) = aliases.iter().find_map(|a| observed.get(s(a))) {
            return Some(*reason);
        }
        // A relationship date or a hub thread is enough for Cc even without
        // the message ID or receipt required by ordinary registry preflight.
        for record in array(&person["records"]) {
            if truth(&record["relationship"]["last_sent"]) {
                return Some("registry-last-sent");
            }
            if truth(&record["relationship"]["last_reply"]) {
                return Some("registry-last-reply");
            }
            if array(&record["hub"]["threads"])
                .iter()
                .any(|thread| registry::owns_hub_thread(aliases, record, thread))
            {
                return Some("registry-hub-thread");
            }
        }
        aliases
            .iter()
            .any(|a| self.threaded.contains(s(a)))
            .then_some("registry-thread-history")
    }
}

fn select(
    row: &Value,
    tables: &Value,
    config: &Value,
    people: &[Value],
    history: &CcHistory<'_>,
    pending: &BTreeSet<String>,
    changes: &AddressChanges,
) -> Result<Value> {
    let frozen = &row["request"]["inputs"];
    let effective = results::effective_inputs(row);
    let person = |address: &str| person_at(people, address);
    let source_ids = gates::problem_ids(row);
    let mut contacted = BTreeSet::new();
    let mut preferred = BTreeSet::new();
    let mut recipients = Vec::new();
    for address in array(&frozen["recipient_emails"]) {
        recipients.push(registry::email(address)?);
    }
    for id in array(&row["data"]["excluded_contact_ids"]) {
        contacted.insert(s(id));
        if let Some(p) = people.iter().find(|p| {
            p["id"] == *id
                || array(&p["records"])
                    .iter()
                    .any(|record| record["id"] == *id)
        }) {
            contacted.insert(s(&p["id"]));
            // Registry-only holds can name an author omitted from the request.
            if !recipients
                .iter()
                .any(|a| array(&p["emails"]).iter().any(|alias| alias == a.as_str()))
            {
                recipients.push(s(&p["email"]).to_owned());
            }
        }
    }
    if let Some(a) = index_contact(s(&row["data"]["reason"])) {
        let address = registry::email(&string(a))?;
        if let Some(p) = person(&address) {
            contacted.insert(s(&p["id"]));
        }
    }
    for ex in array(&effective["excluded_recipients"]) {
        let a = if truth(&ex["email"]) {
            registry::email(&ex["email"])?
        } else {
            String::new()
        };
        let p = person(&a).or_else(|| {
            people.iter().find(|p| {
                p["id"] == ex["contact_id"]
                    || array(&p["records"])
                        .iter()
                        .any(|record| record["id"] == ex["contact_id"])
            })
        });
        if let Some(p) = p {
            if results::correspondence_exclusion(s(&ex["reason"])) {
                contacted.insert(s(&p["id"]));
                preferred.extend(array(&ex["thread_ids"]).iter().map(s));
            }
            recipients.push(if a.is_empty() {
                s(&p["email"]).to_owned()
            } else {
                a
            });
        }
    }

    let authors: BTreeSet<_> = recipients
        .iter()
        .filter_map(|address| person(address))
        .map(|p| s(&p["id"]))
        .collect();
    let mut threads = Vec::new();
    for thread in array(&tables["threads"]["lines"]) {
        let sent = &thread["last_out"];
        let disengaged = disengaged(thread);
        // A recorded disengagement still takes precedence over a merely linked thread.
        if !disengaged
            && (!research_exchange(thread, &tables["threads"]["stage_aliases"])
                || administrative(thread)
                || !MESSAGE_ID_KEYS.iter().any(|k| s(&sent[*k]).contains('@'))
                || clock(&sent["date"]) == i64::MIN)
        {
            continue;
        }
        let primary = registry::address(&thread["correspondent"]["email"]);
        if person(&primary).is_none() {
            continue;
        }
        let to: Vec<_> = std::iter::once(&thread["correspondent"])
            .chain(array(&thread["co_correspondents"]))
            .map(|p| registry::address(&p["email"]))
            .filter(|a| person(a).is_some_and(|p| authors.contains(s(&p["id"]))))
            .collect();
        if !to
            .iter()
            .any(|a| person(a).is_some_and(|p| contacted.contains(s(&p["id"]))))
        {
            continue;
        }
        let recorded = std::iter::once(&thread["id"])
            .chain([
                &thread["conversationId"],
                &thread["mail_match"]["conversationId"],
                &sent["conversationId"],
                &thread["last_in"]["conversationId"],
            ])
            .any(|v| truth(v) && preferred.contains(s(v)))
            || array(&row["data"]["mailbox_history"]["messages"])
                .iter()
                .any(|m| {
                    let id = message_id(&m["internetMessageId"]);
                    preferred.contains(s(&m["conversationId"]))
                        && !id.is_empty()
                        && [sent, &thread["last_in"]].iter().any(|event| {
                            MESSAGE_ID_KEYS
                                .iter()
                                .any(|key| message_id(&event[*key]) == id)
                        })
                });
        let links = gates::field_ids(&[
            thread,
            &thread["source"],
            &thread["pipeline"],
            &thread["result"],
            &thread["links"],
        ]);
        let linked = !source_ids.is_disjoint(&links)
            || source_keys(frozen).iter().any(|(_, id)| {
                [
                    "source_id",
                    "source_identity",
                    "note_task_id",
                    "linked_source_id",
                    "linked_problem_id",
                    "linked_result_id",
                ]
                .iter()
                .any(|key| thread[*key] == *id)
                    || [
                        "source_ids",
                        "linked_source_ids",
                        "linked_problem_ids",
                        "linked_result_ids",
                    ]
                    .iter()
                    .any(|key| array(&thread[*key]).iter().any(|value| value == *id))
            });
        if linked || recorded {
            threads.push((recorded, disengaged, s(&thread["id"]), to));
        }
    }
    if threads.iter().any(|(recorded, ..)| *recorded) {
        threads.retain(|(recorded, ..)| *recorded);
    }
    let has_disengaged = threads.iter().any(|(_, disengaged, ..)| *disengaged);
    threads.retain(|(_, disengaged, ..)| !disengaged);
    let (_, _, thread, to) = match threads.len() {
        0 if has_disengaged => return Ok(string(THREAD_DISENGAGED)),
        0 => return Ok(string("no-research-thread")),
        1 => threads.pop().expect("one candidate"),
        _ => return Ok(string("thread-ambiguous")),
    };
    let mut to_ids = BTreeSet::new();
    let mut to_addresses = Vec::new();
    for a in to {
        let p = person(&a).expect("selected registered correspondent");
        let Some(a) = current_address(&a, p, changes) else {
            return Ok(string("planned-address-unavailable"));
        };
        if owner_controlled(p, tables) {
            return Ok(string("owner-controlled-addressee"));
        }
        if pending.contains(a) {
            return Ok(string("pending-send"));
        }
        let reasons = registry::preflight(a, s(&p["name"]), tables, people)?;
        if refused(&reasons) {
            return Ok(string("refused-addressee"));
        }
        if to_ids.insert(s(&p["id"])) {
            to_addresses.push(string(a));
        }
    }
    let observed = history.observations(row);
    let mut cc = Vec::new();
    let mut excluded_cc = Vec::new();
    let mut pending_coauthor = false;
    let mut seen = to_ids;
    for a in &recipients {
        let Some(p) = person(a) else { continue };
        let Some(a) = current_address(a, p, changes) else {
            continue;
        };
        if seen.contains(s(&p["id"]))
            || delivery::home_recipient(a, config)
            || owner_controlled(p, tables)
        {
            continue;
        }
        let reasons = registry::preflight(a, s(&p["name"]), tables, people)?;
        if reasons.iter().any(|reason| reason != INDEX_REASON) {
            continue;
        }
        let exclusion = match history.reason(p, &observed) {
            Some(reason) => Some(reason),
            None if !reasons.is_empty() => Some(INDEX_REASON),
            None => registry::active_thread(p, tables)?.then_some("registry-active-thread"),
        };
        seen.insert(s(&p["id"]));
        if let Some(reason) = exclusion {
            excluded_cc.push(object([
                ("email", string(a)),
                ("name", p["name"].clone()),
                ("reason", string(reason)),
            ]));
        } else if pending.contains(a) {
            pending_coauthor = true;
        } else {
            cc.push(string(a));
        }
    }
    if pending_coauthor {
        return Ok(string("pending-send"));
    }
    let mut converted = object([
        ("task_id", row["id"].clone()),
        ("to", Value::Array(to_addresses)),
        ("cc", Value::Array(cc)),
        (
            "author_emails",
            Value::Array(
                recipients
                    .into_iter()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(string)
                    .collect(),
            ),
        ),
    ]);
    if !excluded_cc.is_empty() {
        converted["excluded_cc"] = Value::Array(excluded_cc);
    }
    for field in [
        "pipeline",
        "result_id",
        "problem_id",
        "problem_ids",
        "result",
        "note",
        "source_paper",
        "source_result",
    ] {
        if let Some(value) = frozen.get(field) {
            converted[field] = value.clone();
        }
    }
    Ok(object([
        ("thread_id", string(thread)),
        ("converted_firstcontact", converted),
    ]))
}

fn research_exchange(thread: &Value, aliases: &Value) -> bool {
    let mut stage = s(&thread["stage"]).trim();
    let mut seen = BTreeSet::new();
    let stage = loop {
        let normalized = lower(stage);
        if matches!(
            normalized.as_str(),
            "first-contact-waiting"
                | "waiting-reply"
                | "closed"
                | "declined"
                | "independent-submission"
                | "stopped"
        ) {
            return false;
        }
        let Some(alias) = aliases[stage]
            .as_str()
            .map(str::trim)
            .filter(|a| *a != stage)
        else {
            break normalized;
        };
        if !seen.insert(stage) {
            return false;
        }
        stage = alias;
    };
    if let Some(explicit) = thread.get("research_exchange") {
        return explicit == true;
    }
    matches!(
        stage.as_str(),
        "exchange" | "joint-paper" | "joint_paper" | "joint_writing" | "collaboration" | "oeis"
    )
}

fn administrative(thread: &Value) -> bool {
    [
        "kind", "type", "category", "purpose", "stage", "tags", "markers",
    ]
    .iter()
    .any(|k| {
        std::iter::once(&thread[*k])
            .chain(array(&thread[*k]))
            .any(|v| {
                lower(s(v))
                    .split(|c: char| !c.is_alphanumeric())
                    .any(|word| {
                        [
                            "journal",
                            "submission",
                            "administrative",
                            "administration",
                            "editorial",
                            "acceptance",
                            "decision",
                            "manuscript",
                            "proofs",
                            "invoice",
                            "review",
                        ]
                        .contains(&word)
                    })
            })
    }) || ["subject", "topic"].iter().any(|k| {
        let text = lower(s(&thread[*k]));
        let words = text
            .split(|c: char| !c.is_alphanumeric())
            .filter(|word| !word.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        let subject = format!(" {words} ");
        [
            " journal acceptance ",
            " acceptance notice ",
            " acceptance of your paper ",
            " decision on ",
            " editorial decision ",
            " manuscript decision ",
            " submission confirmation ",
            " manuscript submission ",
            " submission received ",
            " referee report ",
            " copyright transfer ",
            " page proof ",
            " page proofs ",
            " galley proof ",
            " galley proofs ",
            " author proof ",
            " author proofs ",
            " production proof ",
            " production proofs ",
            " proof corrections ",
            " proofs for ",
            " publication invoice ",
            " invoice for ",
            " invitation to review ",
            " review request ",
            " review invitation ",
            " request to review ",
            " referee request ",
            " reviewer invitation ",
            " your submission ",
            " revision requested ",
            " revise and resubmit ",
            " major revision ",
            " minor revision ",
            " revised manuscript ",
            " invitation to speak ",
            " seminar invitation ",
            " conference invitation ",
            " talk invitation ",
            " invitation to give a talk ",
            " invitation to a seminar ",
            " call for papers ",
            " meeting request ",
            " schedule a meeting ",
            " zoom call ",
            " zoom meeting ",
            " schedule a call ",
            " request for a meeting ",
            " recommendation letter ",
            " letter of recommendation ",
            " reference letter ",
        ]
        .iter()
        .any(|phrase| subject.contains(phrase))
    }) || [
        "journal",
        "target_journal",
        "submission",
        "submission_id",
        "administrative",
    ]
    .iter()
    .any(|k| truth(&thread[*k]))
}

fn refused(reasons: &[String]) -> bool {
    reasons
        .iter()
        .any(|r| r == "table-3-refusal-or-stop-boundary")
}

fn message_id(value: &Value) -> &str {
    s(value).trim().trim_matches(['<', '>'])
}

fn clock(value: &Value) -> i64 {
    let date = s(value);
    crate::gates::instant_micros(value)
        .or_else(|| {
            (date.len() == 10)
                .then(|| crate::gates::instant_micros(&string(format!("{date}T00:00:00Z"))))
                .flatten()
        })
        .unwrap_or(i64::MIN)
}

#[cfg(test)]
mod cc_history_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn supersession_chain() -> Result<Value> {
        outreach_canon::parse(
            r#"{
            "converted":{"to":["new@example.invalid"],"cc":[]},
            "participants":["old@example.invalid"],
            "tables":{"refusals":{"refusals":[]},"contacts":{"contacts":[
                {"id":"old","email":"old@example.invalid","name":"Alden Rowan",
                 "relationship":{"aliases":["new@example.invalid","mid@example.invalid"]},
                 "hub":{"undeliverable_addresses":[{"email":"old@example.invalid"}],
                    "superseded_addresses":[{"email":"old@example.invalid","current":"mid@example.invalid"}]}},
                {"id":"mid","email":"mid@example.invalid","name":"Alden Rowan",
                 "hub":{"superseded_addresses":[{"email":"mid@example.invalid","current":"new@example.invalid"}]}},
                {"id":"new","email":"new@example.invalid","name":"Alden Rowan"}
            ]}}
        }"#,
        )
    }

    #[test]
    fn only_known_off_plan_failures_can_be_omitted() -> Result<()> {
        let mut input = supersession_chain()?;
        let account = "sender@example.invalid";
        let mut notice = outreach_canon::parse(
            r#"{
                "from":{"emailAddress":{"address":"Mailer-Daemon@example.invalid"}},
                "internetMessageHeaders":[{"name":"X-Failed-Recipients","value":"OLD@example.invalid"}]
            }"#,
        )?;
        let omitted = |message: &Value, context: &Value| {
            mailbox::inbound_delivery_failure(message, account, context)
        };
        for keep in ["undeliverable_addresses", "superseded_addresses"] {
            let mut tables = input["tables"].clone();
            let hub = &mut tables["contacts"]["contacts"][0]["hub"];
            *hub = object([(keep, hub[keep].clone())]);
            let people = registry::people(&tables)?;
            let context = bounce_context(&input["converted"], &people, &tables)?;
            assert!(omitted(&notice, &context), "{keep}");
            for key in ["to", "cc"] {
                let mut plan = input["converted"].clone();
                plan[key] = vec![string("OLD@example.invalid")].into();
                assert!(
                    !omitted(&notice, &bounce_context(&plan, &people, &tables)?),
                    "{key}"
                );
            }
        }
        let context = preflight_context(&input["converted"], &input["tables"])?;
        let context = &context["bounce_context"];
        assert!(!omitted(&notice, &Value::Null));
        let mut incomplete = context.clone();
        incomplete["planned"] = Value::Null;
        assert!(!omitted(&notice, &incomplete));
        assert!(!mailbox::inbound_delivery_failure(
            &notice,
            "mailer-daemon@example.invalid",
            context
        ));
        notice["isDraft"] = true.into();
        assert!(!omitted(&notice, context));
        notice["isDraft"] = false.into();
        notice["from"]["emailAddress"]["address"] = string("postmaster+news@example.invalid");
        assert!(!omitted(&notice, context));
        notice["from"]["emailAddress"]["address"] = string("postmaster@example.invalid");
        input["tables"]["contacts"]["contacts"][0]["relationship"]["aliases"]
            .as_array_mut()
            .unwrap()
            .push(string("postmaster@example.invalid"));
        let registered = preflight_context(&input["converted"], &input["tables"])?;
        assert!(!omitted(&notice, &registered["bounce_context"]));
        Ok(())
    }

    #[test]
    fn planned_addresses_must_be_whole_tokens_outside_echoed_headers() -> Result<()> {
        let mut input = supersession_chain()?;
        input["converted"]["cc"] = vec![string("Briar+Note@example.invalid")].into();
        let context = preflight_context(&input["converted"], &input["tables"])?;
        let context = &context["bounce_context"];
        let mut notice = outreach_canon::parse(
            r#"{
            "from":{"emailAddress":{"address":"postmaster@example.invalid"}},
            "internetMessageHeaders":[{"name":"X-Failed-Recipients","value":"old@example.invalid"},
                                      {"name":"Cc","value":"new@example.invalid"}]
        }"#,
        )?;
        for (body, omit) in [
            (
                "To: new@example.invalid\r\nCc: Briar+Note@example.invalid",
                true,
            ),
            (
                "From: new@example.invalid\nReceived: for <new@example.invalid>",
                true,
            ),
            (
                "anew@example.invalid fin'new@example.invalid note+new@example.invalid",
                true,
            ),
            (
                "x.briar@example.invalid x_briar@example.invalid x-briar@example.invalid x+briar@example.invalid",
                true,
            ),
            ("x.briar+other@example.invalid", true),
            ("briar+other@example.invalid.example.invalid", true),
            ("Cc: briar+other@example.invalid", true),
            ("Cc: briar@example.invalid\r\n\t<new@example.invalid>", true),
            (">Cc: briar@example.invalid,\n> <new@example.invalid>", true),
            (
                "Received: by mx.example.invalid\r for <new@example.invalid>",
                true,
            ),
            (
                "Cc: briar@example.invalid\nSubject: 552 new@example.invalid",
                false,
            ),
            (
                "Cc: new@example.invalid\nDiagnostic-Code: smtp;\n\t552 briar@example.invalid",
                false,
            ),
            (
                "\tTo: old@example.invalid\n\tnew@example.invalid: 552 mailbox full",
                false,
            ),
            (
                ">   To: old@example.invalid\r\n>   new@example.invalid: 552 mailbox full",
                false,
            ),
            (
                ">\tCc: old@example.invalid\n>\tnew@example.invalid: 552 mailbox full",
                false,
            ),
            ("briar+other@example.invalid", false),
            ("Unknown user: 'briar@example.invalid'", false),
            ("Quota exceeded: [BRIAR+NOTE@example.invalid]", false),
            ("Mailbox 'new@example.invalid' has been disabled", false),
            ("Rejected: new@example.invalid.", false),
            ("552: <new@example.invalid>: Mailbox full", false),
        ] {
            notice["body"]["content"] = string(body);
            assert_eq!(
                mailbox::inbound_delivery_failure(&notice, "sender@example.invalid", context),
                omit,
                "{body}"
            );
        }
        Ok(())
    }

    #[test]
    fn folded_original_cc_matches_the_same_unfolded_header() -> Result<()> {
        let mut input = supersession_chain()?;
        input["converted"]["cc"] =
            outreach_canon::parse(r#"["briar@example.invalid","corin@example.invalid"]"#)?;
        let context = preflight_context(&input["converted"], &input["tables"])?;
        let mut notice = outreach_canon::parse(
            r#"{
            "from":{"emailAddress":{"address":"postmaster@example.invalid"}},
            "dsn_fields":{"final-recipient":"rfc822; old@example.invalid"}
        }"#,
        )?;
        for fold in [" ", "\r\n\t", "\n ", "\r\t"] {
            notice["body"]["content"] = string(format!(
                r#"CC: "briar@example.invalid" <briar@example.invalid>, "corin@example.invalid"{fold}<corin@example.invalid>"#
            ));
            assert!(mailbox::inbound_delivery_failure(
                &notice,
                "sender@example.invalid",
                &context["bounce_context"]
            ));
        }
        Ok(())
    }

    #[test]
    fn table_three_alone_registers_daemon_senders_even_when_replies_are_allowed() -> Result<()> {
        let mut input = supersession_chain()?;
        input["tables"]["refusals"]["refusals"] = outreach_canon::parse(
            r#"[
            {"id":"invented-stop","active":true,"allows_replies":true,
             "emails":["dara@example.invalid","postmaster@example.invalid"]}
        ]"#,
        )?;
        let notice = outreach_canon::parse(
            r#"{
            "from":{"emailAddress":{"address":"Postmaster@example.invalid"}},
            "dsn_fields":{"final-recipient":"rfc822; old@example.invalid"}
        }"#,
        )?;
        for phase in ["bounce-context", "mailbox-context"] {
            input["phase"] = string(phase);
            let result = recipient_check(&input);
            let context = &result["context"];
            let context = context.get("bounce_context").unwrap_or(context);
            assert_eq!(
                array(&context["registered_senders"]),
                ["postmaster@example.invalid"]
            );
            assert!(array(&context["reply_refusals"]).is_empty());
            assert!(!mailbox::inbound_delivery_failure(
                &notice,
                "sender@example.invalid",
                context
            ));
        }
        Ok(())
    }

    #[test]
    fn undeliverable_records_only_affect_their_own_person() -> Result<()> {
        let mut input = supersession_chain()?;
        let old = string("old@example.invalid");
        let records = input["tables"]["contacts"]["contacts"]
            .as_array_mut()
            .unwrap();
        let mut other = object([
            ("id", string("other")),
            ("name", string("Briar Vale")),
            ("email", string("other@example.invalid")),
        ]);
        other["hub"] = records[0]["hub"].take();
        records.push(other);
        let people = registry::people(&input["tables"])?;
        assert!(!address_changes(&people).contains_key(s(&old)));
        assert!(registry::preflight(s(&old), "", &input["tables"], &people)?.is_empty());

        // The registry can legitimately store a bounce on another alias row.
        input["tables"]["contacts"]["contacts"][1]["hub"]["undeliverable_addresses"] =
            vec![object([("email", old.clone())])].into();
        let people = registry::people(&input["tables"])?;
        assert!(address_changes(&people).contains_key(s(&old)));
        assert_eq!(
            registry::preflight(s(&old), "", &input["tables"], &people)?,
            ["undeliverable-address"]
        );
        Ok(())
    }

    #[test]
    fn hydration_requires_an_unambiguous_same_person_chain_of_registered_rows() -> Result<()> {
        let mut input = supersession_chain()?;
        input["phase"] = string("hydration");
        assert_eq!(recipient_check(&input)["keys"], Value::Array(vec![]));
        for invalid in [
            "foreign-hop",
            "missing-row",
            "misplaced",
            "cycle",
            "ambiguous",
        ] {
            let mut candidate = input.clone();
            let rows = candidate["tables"]["contacts"]["contacts"]
                .as_array_mut()
                .unwrap();
            match invalid {
                "foreign-hop" => {
                    rows[0]["relationship"]["aliases"] = vec![string("new@example.invalid")].into()
                }
                "missing-row" => {
                    rows.pop();
                }
                "misplaced" => {
                    rows[2]["hub"] = rows[1]["hub"].take();
                }
                "cycle" => rows[1]["hub"]["superseded_addresses"]
                    .as_array_mut()
                    .unwrap()
                    .push(object([
                        ("email", string("mid@example.invalid")),
                        ("current", string("old@example.invalid")),
                    ])),
                "ambiguous" => {
                    rows[0]["relationship"]["aliases"]
                        .as_array_mut()
                        .unwrap()
                        .push(string("other@example.invalid"));
                    rows[0]["hub"]["superseded_addresses"]
                        .as_array_mut()
                        .unwrap()
                        .push(object([
                            ("email", string("old@example.invalid")),
                            ("current", string("other@example.invalid")),
                        ]));
                    rows.push(object([
                        ("email", string("other@example.invalid")),
                        ("id", string("other")),
                        ("name", string("Alden Rowan")),
                    ]));
                }
                _ => unreachable!(),
            }
            assert_eq!(
                recipient_check(&candidate)["error"],
                format!("{RECIPIENT_BLOCK}{ABSENT_TO}"),
                "{invalid}"
            );
        }
        Ok(())
    }

    #[test]
    fn delivery_rechecks_participating_links_and_all_aliases_for_owner_and_pending() -> Result<()> {
        let mut input = supersession_chain()?;
        input["phase"] = string("delivery");
        input["added"] = input["converted"]["to"].clone();
        input["superseded_to"]["new@example.invalid"] = input["participants"].clone();
        assert_eq!(recipient_check(&input)["keys"], Value::Array(vec![]));
        input["problem_ids"] = vec![string("invented-result")].into();
        assert_eq!(
            array(&recipient_check(&input)["keys"]),
            [outreach_canon::digest(&outreach_canon::parse(
                r#"["firstcontact","new@example.invalid","invented-result"]"#
            )?)?]
        );
        input["pending_packets"] = outreach_canon::parse(r#"[{"cc":["mid@example.invalid"]}]"#)?;
        assert!(s(&recipient_check(&input)["error"]).ends_with("pending-send"));
        input["pending_packets"] = Value::Null;
        input["tables"]["contacts"]["contacts"][0]["owner_controlled"] = true.into();
        assert!(s(&recipient_check(&input)["error"]).ends_with("owner-controlled"));
        input["tables"]["contacts"]["contacts"][0]["owner_controlled"] = false.into();
        input["tables"]["contacts"]["contacts"][0]["hub"]["superseded_addresses"] = Value::Null;
        assert!(s(&recipient_check(&input)["error"]).ends_with(ABSENT_TO));
        Ok(())
    }

    fn held_conversion() -> Result<Value> {
        let mut input =
            outreach_canon::parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        let mut prior = outreach_canon::parse(
            r#"{"id":"invented-held","kind":"firstcontact","state":"held","revision":2,
                "data":{"reason":"paper-author-already-contacted"}}"#,
        )?;
        prior["request"]["inputs"] = input["inputs"].clone();
        input["rows"] = vec![prior].into();
        let mut reply = outreach_canon::parse(
            r#"{"id":"invented-reply","kind":"reply","state":"held","revision":3,
                "data":{},"delivery_attempted":false,"has_predecessor":true}"#,
        )?;
        reply["request"]["inputs"]["converted_firstcontact"] =
            plan(&input)?[0]["selection"]["converted_firstcontact"].clone();
        input["rows"][0]["state"] = string("superseded");
        input["rows"][0]["data"]["successor"] = reply["id"].clone();
        input["converted_replies"] = vec![reply].into();
        Ok(input)
    }

    #[test]
    fn held_conversion_replans_only_stale_recipients_once() -> Result<()> {
        for field in ["to", "cc"] {
            let mut input = held_conversion()?;
            let plan_before =
                input["converted_replies"][0]["request"]["inputs"]["converted_firstcontact"]
                    .clone();
            let old = plan_before[field][0].clone();
            let contacts = input["tables"]["contacts"]["contacts"]
                .as_array_mut()
                .unwrap();
            let current = string("replacement@example.invalid");
            if field == "to" {
                contacts[0]["relationship"]["aliases"] = vec![current.clone()].into();
                contacts[0]["hub"]["superseded_addresses"] = vec![object([
                    ("email", old.clone()),
                    ("current", current.clone()),
                ])]
                .into();
                contacts.push(object([
                    ("id", string("invented-current")),
                    ("name", contacts[0]["name"].clone()),
                    ("email", current.clone()),
                ]));
            } else {
                contacts[1]["hub"]["undeliverable_addresses"] =
                    vec![object([("email", old.clone())])].into();
            }
            // Even a complete supersession projection must never change the
            // shape of staging results or bypass the reply budget.
            assert!(array(&plan(&input)?).is_empty());
            let edits = supersessions(&input)?;
            assert_eq!(array(&edits).len(), 1);
            assert_eq!(edits[0]["id"], "invented-reply");
            assert_eq!(edits[0]["revision"], 3);
            assert_eq!(
                edits[0]["supersede"]["reason"],
                "planned-address-superseded"
            );
            assert_eq!(array(&edits[0]["supersede"]["affected_addresses"]), [old]);

            input["converted_replies"][0]["state"] = string("superseded");
            input["converted_replies"][0]["data"]["reason"] =
                edits[0]["supersede"]["reason"].clone();
            input["converted_replies"][0]["request"]["inputs"]["user_decision_ever"] = true.into();
            input["rows"][0]["revision"] = 4.into();
            assert!(array(&supersessions(&input)?).is_empty());
            let edits = plan(&input)?;
            let selection = &edits[0]["selection"];
            assert_eq!(selection["predecessors"][0]["id"], "invented-held");
            assert_eq!(selection["predecessors"][0]["revision"], 4);
            assert_eq!(selection["carry_from"][0]["id"], "invented-reply");
            assert_eq!(selection["carry_from"][0]["revision"], 3);
            assert_eq!(selection["user_decision_ever"], true);
            let fresh = &selection["converted_firstcontact"];
            if field == "to" {
                assert_eq!(array(&fresh["to"]), [current]);
                assert_eq!(fresh["cc"], plan_before["cc"]);
            } else {
                assert_eq!(fresh["to"], plan_before["to"]);
                assert_eq!(array(&fresh["cc"]), &array(&plan_before["cc"])[1..]);
            }
            let mut next = input["converted_replies"][0].clone();
            next["state"] = string("held");
            next["id"] = string("invented-replacement");
            next["request"]["inputs"]["converted_firstcontact"] = fresh.clone();
            input["rows"][0]["data"]["successor"] = next["id"].clone();
            input["converted_replies"]
                .as_array_mut()
                .unwrap()
                .push(next);
            assert!(array(&plan(&input)?).is_empty());
            assert!(array(&supersessions(&input)?).is_empty());
        }
        Ok(())
    }

    #[test]
    fn held_conversion_preserves_current_addresses_and_mailbox_effects() -> Result<()> {
        let mut input = held_conversion()?;
        assert!(array(&supersessions(&input)?).is_empty());
        let contacts = &mut input["tables"]["contacts"]["contacts"];
        contacts[0]["hub"]["undeliverable_addresses"] =
            vec![object([("email", contacts[0]["email"].clone())])].into();
        for key in [
            "draft_intent",
            "draft_revision_intent",
            "stale_draft_conflict",
            "packet_override",
            "draft_receipt",
            "sent_receipt",
            "owner_draft_close",
            "send_journal_quarantine",
            "send_journal_retired",
        ] {
            let mut protected = input.clone();
            protected["converted_replies"][0]["data"][key] = Value::Null;
            assert!(array(&supersessions(&protected)?).is_empty(), "{key}");
        }
        for key in ["delivery_attempted", "send_pending"] {
            let mut protected = input.clone();
            protected["converted_replies"][0][key] = true.into();
            assert!(array(&supersessions(&protected)?).is_empty(), "{key}");
        }
        let mut unlinked = input.clone();
        unlinked["converted_replies"][0]["has_predecessor"] = false.into();
        assert!(array(&supersessions(&unlinked)?).is_empty());
        for state in ["queued", "owner-draft", "verified", "awaiting-mailbox"] {
            input["converted_replies"][0]["state"] = string(state);
            assert!(array(&supersessions(&input)?).is_empty(), "{state}");
        }
        Ok(())
    }

    #[test]
    fn conversion_waits_for_open_ordinary_reply_by_thread_or_conversation() -> Result<()> {
        let mut input =
            outreach_canon::parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        input["tables"]["threads"]["lines"][0]["mail_match"] =
            object([("conversationId", string("invented-conversation"))]);
        let mut row = outreach_canon::parse(
            r#"{"id":"invented-held","kind":"firstcontact","state":"held",
            "revision":2,"request":{},"data":{"reason":"paper-author-already-contacted",
            "excluded_contact_ids":["invented-alden"]}}"#,
        )?;
        row["request"]["inputs"] = input["inputs"].clone();
        input["rows"] = vec![row].into();
        for target in [
            object([(
                "thread_ref",
                object([("thread_id", string("invented-older"))]),
            )]),
            object([("thread_id", string("invented-conversation"))]),
        ] {
            let mut reply = object([
                ("id", string("invented-ordinary")),
                ("state", string("queued")),
                ("request", object([("inputs", target)])),
            ]);
            input["replies"] = vec![reply.clone()].into();
            assert!(array(&plan(&input)?).is_empty());
            reply["state"] = string("no-reply");
            input["replies"] = vec![reply].into();
            assert_eq!(plan(&input)?[0]["selection"]["thread_id"], "invented-older");
        }
        Ok(())
    }

    #[test]
    fn malformed_legacy_reply_fields_do_not_supply_thread_keys() -> Result<()> {
        let mut reply = outreach_canon::parse(
            r#"{"id":"invented-legacy","state":"queued",
                "request":{"inputs":{"thread":[null,"invented-legacy",17]}},
                "data":{"draft_receipt":"invented-draft"}}"#,
        )?;
        assert!(busy_reply_keys(std::slice::from_ref(&reply), &[]).is_empty());
        reply["request"]["inputs"]["thread"]
            .as_array_mut()
            .unwrap()
            .push(object([(
                "internetMessageId",
                string("<invented-older@example.org>"),
            )]));
        assert!(
            busy_reply_keys(&[reply], &[]).contains(&("message", "invented-older@example.org"))
        );
        Ok(())
    }

    #[test]
    fn shared_conversion_cases() -> Result<()> {
        let fixture =
            outreach_canon::parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        for case in array(&fixture["cases"]) {
            let mut input = fixture.clone();
            let mut inputs = fixture["inputs"].clone();
            let mut reason = string(results::PAPER_CONTACT_REASON);
            let mut ids = vec![string("invented-alden")];
            if case["index"] == true {
                reason = string(
                    "First-contact index gate refused alden@example.org: already-contacted-use-the-existing-thread",
                );
                ids.clear();
                inputs["excluded_recipients"] = Value::Array(vec![]);
                inputs["recipient_emails"]
                    .as_array_mut()
                    .unwrap()
                    .push(string("alden@example.org"));
            }
            if truth(&case["recorded_thread"]) {
                inputs["excluded_recipients"][0]["thread_ids"] =
                    Value::Array(vec![case["recorded_thread"].clone()]);
            }
            let mut row = object([
                ("id", string("invented-held")),
                ("kind", string("firstcontact")),
                ("state", string("held")),
                ("revision", 2.into()),
                ("request", object([("inputs", inputs.clone())])),
                (
                    "data",
                    object([
                        ("reason", reason),
                        ("excluded_contact_ids", Value::Array(ids)),
                    ]),
                ),
            ]);
            if case["administrative_only"] == true {
                let mut thread = fixture["administrative"].clone();
                for field in ["topic", "subject"] {
                    if let Some(value) = case.get(field) {
                        thread[field] = value.clone();
                    }
                }
                input["tables"]["threads"]["lines"] = Value::Array(vec![thread]);
            }
            if let Some(patch) = case["thread_patch"].as_object() {
                for (field, value) in patch {
                    input["tables"]["threads"]["lines"][0][field] = value.clone();
                }
            }
            if case["derive_stage"] == true {
                input["tables"]["threads"]["lines"][0]
                    .as_object_mut()
                    .unwrap()
                    .shift_remove("research_exchange");
            }
            if let Some(aliases) = case.get("stage_aliases") {
                input["tables"]["threads"]["stage_aliases"] = aliases.clone();
            }
            if let Some(threads) = input["tables"]["threads"]["lines"].as_array_mut() {
                for thread in threads {
                    if array(&case["linked"]).contains(&thread["id"]) {
                        thread["result_id"] = fixture["inputs"]["result"]["id"].clone();
                    }
                }
            }
            let tables = &mut input["tables"];
            match s(&case["ownership"]) {
                "contact" => tables["contacts"]["contacts"][2]["owner_controlled"] = true.into(),
                "hub" => {
                    tables["contacts"]["contacts"][2]["hub"] =
                        object([("owner_controlled", true.into())])
                }
                "decisions" => {
                    tables["decisions"] = object([(
                        "owner_controlled_threads",
                        vec![string("Celyn Rowan")].into(),
                    )])
                }
                "threads" => {
                    tables["threads"]["ownership"] =
                        object([("excluded_people", vec![string("invented-celyn")].into())])
                }
                _ => (),
            }
            if truth(&case["excluded_people"]) {
                tables["threads"]["ownership"] =
                    object([("excluded_people", case["excluded_people"].clone())]);
            }
            if truth(&case["refused"]) || truth(&case["refuse_all"]) {
                let emails = if truth(&case["refuse_all"]) {
                    inputs["recipient_emails"].clone()
                } else {
                    Value::Array(vec![case["refused"].clone()])
                };
                tables["refusals"]["refusals"] =
                    Value::Array(vec![object([("active", true.into()), ("emails", emails)])]);
            }
            if truth(&case["disable"]) {
                input["config"]["kinds"][s(&case["disable"])] = false.into();
            } else if !truth(&case["thread"]) && !truth(&case["outcome"]) {
                input["config"]["firstcontact"]["paper_held"] = case
                    .get("mode")
                    .map_or_else(|| object([]), |v| object([("mode", v.clone())]));
            }
            input["rows"] = Value::Array(vec![row.clone()]);
            let edits = plan(&input)?;
            if truth(&case["thread"]) {
                let selected = &edits[0]["selection"];
                assert_eq!(selected["thread_id"], case["thread"], "{}", case["name"]);
                let converted = &selected["converted_firstcontact"];
                assert_eq!(converted["task_id"], row["id"]);
                let default_to = Value::Array(vec![string("alden@example.org")]);
                assert_eq!(&converted["to"], case.get("to").unwrap_or(&default_to));
                assert_eq!(converted["cc"], case["cc"]);
                assert_eq!(
                    converted["author_emails"],
                    outreach_canon::parse(
                        r#"["alden@example.org","briar@example.org","celyn@example.org"]"#
                    )?
                );
                assert_eq!(converted["pipeline"], inputs["pipeline"]);
                assert_eq!(converted["result"], inputs["result"]);
                row["state"] = "superseded".into();
            } else if truth(&case["outcome"]) {
                assert_eq!(edits[0]["selection"], case["outcome"]);
                row["data"]["paper_held_conversion"] = case["outcome"].clone();
            }
            input["rows"] = Value::Array(vec![row]);
            assert!(array(&plan(&input)?).is_empty(), "{}", case["name"]);
        }
        Ok(())
    }

    #[test]
    fn participating_author_excluded_from_cc_still_requires_to_at_hydration() -> Result<()> {
        let fixture =
            outreach_canon::parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        let case = &fixture["omitted_to_author"];
        let mut input = outreach_canon::parse(
            r#"{
            "phase":"hydration", "converted":{"to":["alden@example.org"],
            "cc":["celyn@example.org"], "author_emails":["alden@example.org","briar@example.org","celyn@example.org"]}
        }"#,
        )?;
        input["tables"] = fixture["tables"].clone();
        input["participants"] = case["participants"].clone();
        assert_eq!(recipient_check(&input)["error"], case["error"]);
        input["source_recipients"] = input["converted"]
            .as_object_mut()
            .unwrap()
            .shift_remove("author_emails")
            .unwrap();
        assert_eq!(recipient_check(&input)["error"], case["error"]);
        Ok(())
    }
}
