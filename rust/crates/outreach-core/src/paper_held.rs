//! Selection policy for replacing a held cold letter with a historical reply.
use crate::{registry, results, validation::require, *};
use std::collections::BTreeSet;

pub const SCHEMA: &str = "outreach.paper-held.v1";
pub(crate) const MESSAGE_ID_KEYS: [&str; 4] =
    ["internetMessageId", "message_id", "Message-ID", "messageId"];
const INDEX_REASON: &str = "already-contacted-use-the-existing-thread";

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
pub const RECIPIENT_BLOCK: &str = "Paper-held added recipient ";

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
    reply["state"] == "superseded" && !truth(&reply["data"]["sent_receipt"])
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

pub fn plan(input: &Value) -> Result<Value> {
    let config = &input["config"];
    if !thread_reply(config)
        || truth(&config["paused"])
        || config["kinds"]["reply"] != true
        || config["kinds"]["firstcontact"] != true
    {
        return Ok(Value::Array(vec![]));
    }
    let tables = &input["tables"];
    let people = registry::people(tables)?;
    let budget = input["budget"]
        .as_u64()
        .or_else(|| config["automation"]["max_new_tasks_per_tick"].as_u64())
        .unwrap_or(4);
    let mut busy_threads: BTreeSet<_> = array(&input["busy_threads"])
        .iter()
        .map(s)
        .map(str::to_owned)
        .collect();
    let pending = pending_addresses(&input["pending_packets"], &people);
    let replies = array(&input["converted_replies"]);
    let superseded = replies
        .iter()
        .filter(|reply| unsent_superseded(reply) && !truth(&reply["send_pending"]))
        .map(|reply| s(&reply["id"]))
        .collect();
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
                select(
                    row,
                    tables,
                    config,
                    &people,
                    index_contact(s(&row["data"]["reason"])),
                    &pending,
                )
                .unwrap_or_else(|err| string(format!("row-error: {err}")))
            };
        if selection.is_string() && selection == row["data"]["paper_held_conversion"] {
            continue;
        }
        if truth(&selection["thread_id"]) {
            if staged >= budget || !busy_threads.insert(s(&selection["thread_id"]).to_owned()) {
                continue;
            }
            staged += 1;
        }
        if selection.is_object() {
            let predecessors = rows
                .iter()
                .filter(|other| {
                    !covered.contains(s(&other["id"]))
                        && (row["id"] == other["id"]
                            || !keys.is_disjoint(&source_keys(&other["request"]["inputs"])))
                })
                .map(|other| {
                    object([
                        ("id", other["id"].clone()),
                        ("revision", other["revision"].clone()),
                    ])
                })
                .collect::<Vec<_>>();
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
                .is_some_and(|(name, address)| {
                    registry::email(&string(address.trim())).is_ok()
                        && (matches(name) || matches(address))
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

pub fn delivery_keys(
    inputs: &Value,
    added: &Value,
    reviewed_problems: &Value,
    tables: &Value,
    config: &Value,
    pending: &Value,
) -> Result<Vec<String>> {
    let people = registry::people(tables)?;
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
        if let Some(reason) =
            registry::preflight(&address, s(&person["name"]), tables, &people)?.first()
        {
            return Err(blocked(reason));
        }
        if registry::active_thread(person, tables)? {
            return Err(blocked(INDEX_REASON));
        }
        keys.insert(outreach_canon::digest(&Value::Array(vec![
            string("firstcontact-scholar"),
            person["id"].clone(),
        ]))?);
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
    let result = if input["phase"] == "hydration" {
        registry::people(tables)
            .and_then(|people| {
                let plan = &input["converted"];
                owner_participant_gate(
                    array(&plan["to"])
                        .iter()
                        .chain(array(&plan["cc"]))
                        .chain(array(&input["added"])),
                    tables,
                    &people,
                )
            })
            .map(|()| Vec::new())
    } else {
        delivery_keys(
            &input["converted"],
            &input["added"],
            &input["problem_ids"],
            tables,
            &input["config"],
            &input["pending_packets"],
        )
    };
    match result {
        Ok(keys) => object([("keys", Value::Array(keys.into_iter().map(string).collect()))]),
        Err(err) => object([("error", string(err.to_string()))]),
    }
}

fn select(
    row: &Value,
    tables: &Value,
    config: &Value,
    people: &[Value],
    index: Option<&str>,
    pending: &BTreeSet<String>,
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
    if let Some(a) = index {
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

    let mut threads = Vec::new();
    for thread in array(&tables["threads"]["lines"]) {
        let sent = &thread["last_out"];
        if lower(s(&thread["stage"])) != "exchange"
            || administrative(thread)
            || !MESSAGE_ID_KEYS.iter().any(|k| s(&sent[*k]).contains('@'))
            || clock(&sent["date"]) == i64::MIN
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
            .filter(|a| person(a).is_some_and(|p| contacted.contains(s(&p["id"]))))
            .collect();
        if to.is_empty() {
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
        if linked || (recorded && thread["research_exchange"] == true) {
            threads.push((recorded, s(&thread["id"]), to));
        }
    }
    if threads.iter().any(|(recorded, _, _)| *recorded) {
        threads.retain(|(recorded, _, _)| *recorded);
    }
    let (_, thread, to) = match threads.len() {
        0 => return Ok(string("no-research-thread")),
        1 => threads.pop().expect("one candidate"),
        _ => return Ok(string("thread-ambiguous")),
    };
    let mut to_ids = BTreeSet::new();
    let mut to_addresses = Vec::new();
    for a in to {
        let p = person(&a).expect("selected registered correspondent");
        if owner_controlled(p, tables) {
            return Ok(string("owner-controlled-addressee"));
        }
        if pending.contains(&a) {
            return Ok(string("pending-send"));
        }
        let reasons = registry::preflight(&a, s(&p["name"]), tables, people)?;
        if refused(&reasons) {
            return Ok(string("refused-addressee"));
        }
        if to_ids.insert(s(&p["id"])) {
            to_addresses.push(string(a));
        }
    }
    let mut cc = Vec::new();
    let mut pending_coauthor = false;
    let mut seen = to_ids;
    for a in recipients {
        let Some(p) = person(&a) else { continue };
        if seen.contains(s(&p["id"]))
            || delivery::home_recipient(&a, config)
            || owner_controlled(p, tables)
        {
            continue;
        }
        let reasons = registry::preflight(&a, s(&p["name"]), tables, people)?;
        if reasons.is_empty() && !registry::active_thread(p, tables)? {
            if pending.contains(&a) {
                pending_coauthor = true;
                continue;
            }
            seen.insert(s(&p["id"]));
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
    ]);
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

fn administrative(thread: &Value) -> bool {
    [
        "topic", "subject", "kind", "type", "category", "purpose", "stage", "tags", "markers",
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
        let words: Vec<_> = lower(s(&thread[*k]))
            .split(|c: char| !c.is_alphanumeric())
            .filter(|word| !word.is_empty())
            .map(str::to_owned)
            .collect();
        words.windows(2).any(|pair| {
            matches!(
                (pair[0].as_str(), pair[1].as_str()),
                ("page" | "galley" | "author" | "production", "proof") | ("proof", "corrections")
            )
        }) || words == ["proof"]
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
mod tests {
    use super::*;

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
                assert_eq!(
                    converted["to"],
                    Value::Array(vec![string("alden@example.org")])
                );
                assert_eq!(converted["cc"], case["cc"]);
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
}
