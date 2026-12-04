//! Select once per coordinator tick, before per-note byte observations. Retain
//! the dependency closure for gates, sent revisions, cutover and predecessors.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

fn links(row: &Value) -> BTreeSet<String> {
    let i = &row["request"]["inputs"];
    array(&i["note_sources"])
        .iter()
        .chain(array(&row["data"]["result"]["note_sources"]))
        .map(|l| s(&l["task_id"]))
        .chain([
            s(&i["pipeline"]["note_task_id"]),
            s(&i["automation_parent"]["task_id"]),
        ])
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .collect()
}
pub(super) fn identities(row: &Value, snapshot: &Value) -> BTreeSet<String> {
    let mut ids = gates::problem_ids(row);
    // Share publication's exact identities, including publication_loop.note_id.
    // Those identities also find related rows carrying joint-work decisions.
    ids.extend(publication::identities(row, &Value::Null));
    for state in array(&snapshot["ledger_tables"]["pipeline_state"]["rows"]) {
        if state["key"] == format!("note-coverage:{}", s(&row["id"]))
            && crate::note_chain::result_hash(row)
                .is_ok_and(|h| state["payload"]["result_hash"] == h)
        {
            ids.extend(
                array(&state["payload"]["problem_ids"])
                    .iter()
                    .map(|v| s(v).to_owned()),
            );
            ids.insert(s(&state["payload"]["note_id"]).to_owned());
        }
    }
    ids.extend(
        array(&row["data"]["result"]["packet"]["problem_ids"])
            .iter()
            .map(|v| s(v).to_owned()),
    );
    ids.extend(
        array(&row["data"]["packet_override"]["problem_ids"])
            .iter()
            .map(|v| s(v).to_owned()),
    );
    ids.remove("");
    ids
}
fn fields(value: &Value, keys: &[&str]) -> Value {
    Value::Object(
        keys.iter()
            .filter_map(|key| value.get(*key).map(|v| ((*key).to_owned(), v.clone())))
            .collect(),
    )
}
fn owner_contact(record: &Value) -> Value {
    let mut value = fields(record, &["id", "name", "email", "owner_controlled"]);
    for (key, keys) in [
        (
            "relationship",
            &["aliases", "alias_of", "canonical_email"][..],
        ),
        ("salutation", &["verified", "emails"][..]),
        ("hub", &["owner_controlled"][..]),
    ] {
        if record[key].is_object() {
            value[key] = fields(&record[key], keys);
        }
    }
    value
}

pub fn plan(snapshot: &Value, secret: &[u8]) -> Result<Value> {
    select(snapshot, secret, None)
}

pub fn rescope(snapshot: &Value, secret: &[u8], requested: &Value) -> Result<Value> {
    require(
        requested["id"].as_str().is_some_and(|id| !id.is_empty())
            && requested["identifiers"].as_array().is_some_and(|ids| {
                ids.iter()
                    .all(|id| id.as_str().is_some_and(|s| !s.is_empty()))
            }),
        "Invalid note-chain rescope request",
    )?;
    let value = select(snapshot, secret, Some(requested))?;
    require(
        array(&value["plans"]).len() == 1,
        "Note-chain rescope unavailable",
    )?;
    Ok(value)
}

/// A projection certifies only the identity closure used to select its rows.
/// Metadata is observed later, so request another full-ledger projection before
/// any reservation or POST when it introduces an uncovered family identity.
pub(super) fn after_metadata(snapshot: &Value, row: &Value, metadata: &Value) -> Option<Value> {
    let scope = snapshot.get("scope")?;
    let mut covered: BTreeSet<_> = array(&scope["identifiers"])
        .iter()
        .map(|id| s(id).to_owned())
        .collect();
    let mut required = identities(row, snapshot);
    required.extend(publication::identities(row, metadata));
    if required.is_subset(&covered) && scope["work_id"] == metadata["id"] {
        return None;
    }
    covered.extend(required);
    Some(object([
        ("id", row["id"].clone()),
        ("work_id", metadata["id"].clone()),
        (
            "identifiers",
            Value::Array(covered.into_iter().map(string).collect()),
        ),
    ]))
}

fn select(snapshot: &Value, secret: &[u8], requested: Option<&Value>) -> Result<Value> {
    validate_config(&snapshot["config"])?;
    if !enabled(&snapshot["config"]) {
        return Ok(object([
            ("schema", string(SCHEMA)),
            ("plans", Value::Array(vec![])),
            ("completed", 0.into()),
        ]));
    }
    let rows = array(&snapshot["rows"]);
    let indexed: BTreeMap<_, _> = rows
        .iter()
        .map(|r| (s(&r["id"]), identities(r, snapshot)))
        .collect();
    let mut parents: BTreeMap<_, _> = rows.iter().map(|r| (s(&r["id"]), links(r))).collect();
    let mut files = BTreeMap::<&str, BTreeSet<String>>::new();
    for note in rows.iter().filter(|r| r["kind"] == "shortnote") {
        for artifact in array(&note["data"]["result"]["artifacts"]) {
            files
                .entry(s(&artifact["sha256"]))
                .or_default()
                .insert(s(&note["id"]).to_owned());
        }
    }
    for reply in rows
        .iter()
        .filter(|r| r["kind"] == "reply" && r["state"] == "verified")
    {
        let refs = parents.get_mut(s(&reply["id"])).expect("indexed reply");
        for artifact in array(&reply["request"]["inputs"]["selected_inputs"])
            .iter()
            .chain(array(&reply["data"]["thread_inputs"]["selected_inputs"]))
        {
            if let Some(id) = s(&artifact["release_tag"]).strip_prefix("outreach-task-") {
                refs.insert(id.to_owned());
            }
            refs.extend(
                files
                    .get(s(&artifact["sha256"]))
                    .into_iter()
                    .flatten()
                    .cloned(),
            );
        }
        let packet = if truth(&reply["data"]["packet_override"]) {
            &reply["data"]["packet_override"]
        } else {
            &reply["data"]["result"]["packet"]
        };
        for artifact in array(&packet["attachments"]) {
            let hash = gates::attachment_hash(artifact)?;
            refs.extend(files.get(hash.as_str()).into_iter().flatten().cloned());
        }
    }
    let people = crate::registry::people(&snapshot["tables"])?;
    let mut plans = vec![];
    let mut completed = 0_u64;
    for row in rows.iter().filter(|r| {
        r["kind"] == "shortnote" && requested.is_none_or(|scope| scope["id"] == r["id"])
    }) {
        let old = &row["data"]["note_chain"];
        let delivery = &row["data"]["mathesis_delivery"];
        if shadow(&snapshot["config"])
            && delivery["phase"] == "delivered"
            && delivery["public_link"]["phase"] == "queued"
        {
            // Completed handles contribute one aggregate count, never a
            // repeated candidate/envelope or a dependency projection.
            completed += 1;
            continue;
        }
        let claimed_shadow =
            shadow(&snapshot["config"]) && (owns(row) || truth(&row["data"]["mathesis_delivery"]));
        let children: Vec<_> = rows
            .iter()
            .filter(|r| legacy_source(r, row) && r["state"] != "superseded")
            .collect();
        let changed = truth(old) && !owns(row);
        if claimed_shadow {
            // Retain handles that still have delivery or reading-link work.
        } else if changed {
            if truth(&old["hold_reason"]) {
                continue;
            }
        } else if (owns(row)
            && old["phase"] == "delivered"
            && row["data"]["mathesis_delivery"]["public_link"]["phase"] == "queued"
            && children.is_empty())
            || old["phase"] == "conflict"
            || exact(row, secret).is_err()
            || (!owns(row) && truth(&row["data"]["mathesis_delivery"]))
            || children.iter().any(|r| {
                !legacy_exact(r, row)
                    || r["state"] != "queued"
                    || !ingest::unstarted(r)
                    || truth(&r["data"]["mathesis_delivery"])
            })
        {
            continue;
        }
        let mut selected = BTreeSet::from([s(&row["id"]).to_owned()]);
        let mut ids = indexed[s(&row["id"])].clone();
        let cached = &snapshot["blocked"][s(&row["id"])];
        ids.extend(
            array(&cached["identifiers"])
                .iter()
                .map(|id| s(id).to_owned()),
        );
        if let Some(scope) = requested {
            ids.extend(
                array(&scope["identifiers"])
                    .iter()
                    .map(|id| s(id).to_owned()),
            );
        }
        // Unknown metadata triggers rescope before selection. Cached metadata
        // lets later ticks select only this work's predecessor handles.
        let work = [
            &row["data"]["mathesis_delivery"]["envelope"]["metadata"]["work_id"],
            &requested.unwrap_or(&Value::Null)["work_id"],
            &cached["shadow"]["work_id"],
        ]
        .into_iter()
        .find(|v| truth(v))
        .cloned()
        .unwrap_or(Value::Null);
        for other in rows {
            let d = &other["data"]["mathesis_delivery"];
            let m = &d.get("collection_envelope").unwrap_or(&d["envelope"])["metadata"];
            if truth(&work) && truth(d) && m["work_id"] == work {
                selected.insert(s(&other["id"]).to_owned());
            }
        }
        loop {
            let before = (selected.len(), ids.len());
            for other in rows {
                let other_ids = &indexed[s(&other["id"])];
                let parents = &parents[s(&other["id"])];
                if selected.contains(s(&other["id"]))
                    || !ids.is_disjoint(other_ids)
                    || !selected.is_disjoint(parents)
                {
                    selected.insert(s(&other["id"]).to_owned());
                    selected.extend(parents.iter().cloned());
                    ids.extend(other_ids.iter().cloned());
                }
            }
            if (selected.len(), ids.len()) == before {
                break;
            }
        }
        let mut tables = object([
            (
                "decisions",
                fields(
                    &snapshot["tables"]["decisions"],
                    &[
                        "short_note_publication",
                        "holds",
                        "owner_controlled_threads",
                    ],
                ),
            ),
            ("author_policy", snapshot["tables"]["author_policy"].clone()),
        ]);
        let owners: Vec<_> = array(&row["request"]["inputs"]["owner_ids"])
            .iter()
            .chain(std::iter::once(&row["request"]["owner"]))
            .cloned()
            .collect();
        let people: Vec<_> = people
            .iter()
            .filter(|p| {
                owners.contains(&p["id"])
                    || array(&p["records"])
                        .iter()
                        .any(|r| owners.contains(&r["id"]))
            })
            .collect();
        let contacts = people
            .iter()
            .flat_map(|p| array(&p["records"]).iter().map(owner_contact))
            .collect();
        let emails: BTreeSet<_> = people
            .iter()
            .flat_map(|p| array(&p["emails"]).iter().map(s))
            .collect();
        let refusals = array(&snapshot["tables"]["refusals"]["refusals"])
            .iter()
            .filter(|r| array(&r["emails"]).iter().any(|e| emails.contains(s(e))))
            .map(|r| fields(r, &["emails"]))
            .collect();
        tables["contacts"] = object([("contacts", Value::Array(contacts))]);
        tables["refusals"] = object([("refusals", Value::Array(refusals))]);
        let results = array(&snapshot["tables"]["results"]["results"])
            .iter()
            .filter(|r| ids.contains(s(&r["id"])))
            .cloned()
            .collect();
        tables["results"] = object([("results", Value::Array(results))]);
        let state_keys = array(&snapshot["ledger_tables"]["pipeline_state"]["rows"])
            .iter()
            .filter(|r| {
                s(&r["key"])
                    .strip_prefix("note-coverage:")
                    .is_some_and(|id| selected.contains(id))
            })
            .map(|r| r["key"].clone())
            .collect();
        plans.push(object([
            ("id", row["id"].clone()),
            (
                "identifiers",
                Value::Array(ids.into_iter().map(string).collect()),
            ),
            ("work_id", work),
            (
                "rows",
                Value::Array(
                    rows.iter()
                        .filter(|r| selected.contains(s(&r["id"])))
                        .map(|r| r["id"].clone())
                        .collect(),
                ),
            ),
            ("state_keys", Value::Array(state_keys)),
            ("tables", tables),
        ]));
    }
    Ok(object([
        ("schema", string(SCHEMA)),
        ("plans", Value::Array(plans)),
        ("completed", completed.into()),
    ]))
}
