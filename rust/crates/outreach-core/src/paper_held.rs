//! Selection policy for replacing a held cold letter with a historical reply.
use crate::{registry, results, *};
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

pub fn plan(input: &Value) -> Result<Value> {
    let config = &input["config"];
    if config["firstcontact"]["paper_held"]["mode"] != "thread-reply" {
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
    let mut edits = Vec::new();
    for row in array(&input["rows"]) {
        if edits.len() as u64 >= budget {
            break;
        }
        let data = &row["data"];
        let reason = s(&data["reason"]);
        let index = index_contact(reason);
        if row["kind"] != "firstcontact"
            || row["state"] != "held"
            || truth(&data["successor"])
            || (reason != results::PAPER_CONTACT_REASON && index.is_none())
        {
            continue;
        }
        let selection = select(row, tables, config, &people, index)?;
        // Stable outcomes do not use a slot or rewrite the row.
        if selection.is_string() && selection == data["paper_held_conversion"] {
            continue;
        }
        // Each follow-up must get a fresh delivery anchor after the preceding
        // converted letter on this conversation completes.
        if selection.is_object() && !busy_threads.insert(s(&selection["thread_id"]).to_owned()) {
            continue;
        }
        edits.push(object([
            ("id", row["id"].clone()),
            ("revision", row["revision"].clone()),
            ("selection", selection),
        ]));
    }
    Ok(Value::Array(edits))
}

fn select(
    row: &Value,
    tables: &Value,
    config: &Value,
    people: &[Value],
    index: Option<&str>,
) -> Result<Value> {
    let frozen = &row["request"]["inputs"];
    let effective = results::effective_inputs(row);
    let person = |address: &str| {
        people
            .iter()
            .find(|p| array(&p["emails"]).iter().any(|a| a == address))
    };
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
        let a = registry::address(&ex["email"]);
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
            || s(&thread["topic"]).trim().is_empty()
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
        let latest = clock(&sent["date"]).max(clock(&thread["last_in"]["date"]));
        threads.push((recorded, latest, s(&thread["id"]), to));
    }
    let Some((_, _, thread, to)) = threads
        .into_iter()
        .max_by(|a, b| (a.0, a.1, a.2).cmp(&(b.0, b.1, b.2)))
    else {
        return Ok(string("no-research-thread"));
    };
    let mut to_ids = BTreeSet::new();
    let mut to_addresses = Vec::new();
    for a in to {
        let p = person(&a).expect("selected registered correspondent");
        let reasons = registry::preflight(&a, s(&p["name"]), tables, people)?;
        if refused(&reasons) {
            return Ok(string("refused-addressee"));
        }
        if to_ids.insert(s(&p["id"])) {
            to_addresses.push(string(a));
        }
    }
    let mut cc = Vec::new();
    let mut seen = to_ids;
    for a in recipients {
        let Some(p) = person(&a) else { continue };
        if seen.contains(s(&p["id"])) || crate::delivery::home_recipient(&a, config) {
            continue;
        }
        let reasons = registry::preflight(&a, s(&p["name"]), tables, people)?;
        if reasons.iter().all(|r| r == INDEX_REASON) {
            seen.insert(s(&p["id"]));
            cc.push(string(a));
        }
    }
    let mut converted = object([
        ("task_id", row["id"].clone()),
        ("to", Value::Array(to_addresses)),
        ("cc", Value::Array(cc)),
    ]);
    for field in [
        "pipeline",
        "result_id",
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
                input["tables"]["threads"]["lines"] =
                    Value::Array(vec![fixture["administrative"].clone()]);
            }
            if truth(&case["refused"]) {
                input["tables"]["refusals"]["refusals"] = Value::Array(vec![object([
                    ("active", true.into()),
                    ("emails", Value::Array(vec![case["refused"].clone()])),
                ])]);
            }
            if !truth(&case["thread"]) && !truth(&case["outcome"]) {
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
