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
    let coverage = array(&snapshot["ledger_tables"]["pipeline_state"]["rows"])
        .iter()
        .find(|state| state["key"] == format!("note-coverage:{}", s(&row["id"])));
    identities_with_coverage(row, coverage)
}
fn identities_with_coverage(row: &Value, coverage: Option<&Value>) -> BTreeSet<String> {
    let mut ids = gates::problem_ids(row);
    // Share publication's exact identities, including publication_loop.note_id.
    // Those identities also find related rows carrying joint-work decisions.
    ids.extend(publication::identities(row, &Value::Null));
    if let Some(state) = coverage
        && crate::note_chain::result_hash(row).is_ok_and(|h| state["payload"]["result_hash"] == h)
    {
        ids.extend(
            array(&state["payload"]["problem_ids"])
                .iter()
                .map(|v| s(v).to_owned()),
        );
        ids.insert(s(&state["payload"]["note_id"]).to_owned());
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
    let coverage: BTreeMap<_, _> = array(&snapshot["ledger_tables"]["pipeline_state"]["rows"])
        .iter()
        .enumerate()
        .filter_map(|(index, state)| {
            s(&state["key"])
                .strip_prefix("note-coverage:")
                .map(|id| (id, (index, state)))
        })
        .collect();
    let by_id: BTreeMap<_, _> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| (s(&r["id"]), i))
        .collect();
    let indexed: BTreeMap<_, _> = rows
        .iter()
        .map(|r| {
            (
                s(&r["id"]),
                identities_with_coverage(r, coverage.get(s(&r["id"])).map(|(_, state)| *state)),
            )
        })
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
    // Build reverse edges once. A candidate then visits only its dependency
    // closure, including backward source links and forward dependent links.
    let mut dependents = BTreeMap::<&str, BTreeSet<&str>>::new();
    let mut by_identity = BTreeMap::<&str, BTreeSet<&str>>::new();
    let mut by_work = BTreeMap::<&str, Vec<&str>>::new();
    for row in rows {
        let id = s(&row["id"]);
        for parent in &parents[id] {
            dependents.entry(parent).or_default().insert(id);
        }
        for identity in &indexed[id] {
            by_identity.entry(identity).or_default().insert(id);
        }
        let delivery = &row["data"]["mathesis_delivery"];
        let metadata = &delivery
            .get("collection_envelope")
            .unwrap_or(&delivery["envelope"])["metadata"];
        if truth(delivery) && truth(&metadata["work_id"]) {
            by_work.entry(s(&metadata["work_id"])).or_default().push(id);
        }
    }
    let people = crate::registry::people(&snapshot["tables"])?;
    let mut by_owner = BTreeMap::<&str, BTreeSet<usize>>::new();
    for (index, person) in people.iter().enumerate() {
        by_owner.entry(s(&person["id"])).or_default().insert(index);
        for record in array(&person["records"]) {
            by_owner.entry(s(&record["id"])).or_default().insert(index);
        }
    }
    let all_refusals = array(&snapshot["tables"]["refusals"]["refusals"]);
    let mut by_email = BTreeMap::<&str, BTreeSet<usize>>::new();
    for (index, refusal) in all_refusals.iter().enumerate() {
        for email in array(&refusal["emails"]) {
            by_email.entry(s(email)).or_default().insert(index);
        }
    }
    let all_results = array(&snapshot["tables"]["results"]["results"]);
    let mut by_result = BTreeMap::<&str, Vec<usize>>::new();
    for (index, result) in all_results.iter().enumerate() {
        by_result.entry(s(&result["id"])).or_default().push(index);
    }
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
        let changed = truth(old) && !owns(row);
        if !claimed_shadow {
            if changed {
                if truth(&old["hold_reason"]) {
                    continue;
                }
            } else if old["phase"] == "conflict"
                || exact(row, secret).is_err()
                || (!owns(row) && truth(delivery))
            {
                // Reject ineligible notes before looking for any children.
                continue;
            }
        }
        let children: Vec<_> = dependents
            .get(s(&row["id"]))
            .into_iter()
            .flatten()
            .map(|id| &rows[by_id[id]])
            .filter(|r| legacy_source(r, row) && r["state"] != "superseded")
            .collect();
        if !claimed_shadow
            && !changed
            && ((owns(row)
                && old["phase"] == "delivered"
                && delivery["public_link"]["phase"] == "queued"
                && children.is_empty())
                || children.iter().any(|r| {
                    !legacy_exact(r, row)
                        || r["state"] != "queued"
                        || !ingest::unstarted(r)
                        || truth(&r["data"]["mathesis_delivery"])
                }))
        {
            continue;
        }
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
        let mut selected = BTreeSet::new();
        let mut pending = vec![s(&row["id"]).to_owned()];
        pending.extend(
            by_work
                .get(s(&work))
                .into_iter()
                .flatten()
                .map(|id| (*id).to_owned()),
        );
        let mut pending_ids: Vec<_> = ids.iter().cloned().collect();
        while !pending.is_empty() || !pending_ids.is_empty() {
            while let Some(identity) = pending_ids.pop() {
                pending.extend(
                    by_identity
                        .get(identity.as_str())
                        .into_iter()
                        .flatten()
                        .map(|id| (*id).to_owned()),
                );
            }
            while let Some(id) = pending.pop() {
                if !selected.insert(id.clone()) {
                    continue;
                }
                if let Some(links) = parents.get(id.as_str()) {
                    pending.extend(links.iter().cloned());
                }
                pending.extend(
                    dependents
                        .get(id.as_str())
                        .into_iter()
                        .flatten()
                        .map(|id| (*id).to_owned()),
                );
                if let Some(identities) = indexed.get(id.as_str()) {
                    for identity in identities {
                        if ids.insert(identity.clone()) {
                            pending_ids.push(identity.clone());
                        }
                    }
                }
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
        let owners = array(&row["request"]["inputs"]["owner_ids"])
            .iter()
            .chain(std::iter::once(&row["request"]["owner"]));
        let selected_people: BTreeSet<_> = owners
            .flat_map(|id| by_owner.get(s(id)).into_iter().flatten().copied())
            .collect();
        let contacts = selected_people
            .iter()
            .flat_map(|i| array(&people[*i]["records"]).iter().map(owner_contact))
            .collect();
        let selected_refusals: BTreeSet<_> = selected_people
            .iter()
            .flat_map(|i| array(&people[*i]["emails"]).iter())
            .flat_map(|email| by_email.get(s(email)).into_iter().flatten().copied())
            .collect();
        let refusals = selected_refusals
            .into_iter()
            .map(|i| fields(&all_refusals[i], &["emails"]))
            .collect();
        tables["contacts"] = object([("contacts", Value::Array(contacts))]);
        tables["refusals"] = object([("refusals", Value::Array(refusals))]);
        let selected_results: BTreeSet<_> = ids
            .iter()
            .flat_map(|id| by_result.get(id.as_str()).into_iter().flatten().copied())
            .collect();
        tables["results"] = object([(
            "results",
            Value::Array(
                selected_results
                    .into_iter()
                    .map(|i| all_results[i].clone())
                    .collect(),
            ),
        )]);
        let mut selected_states: Vec<_> = selected
            .iter()
            .filter_map(|id| coverage.get(id.as_str()))
            .collect();
        selected_states.sort_by_key(|(index, _)| *index);
        let state_keys = selected_states
            .into_iter()
            .map(|(_, state)| state["key"].clone())
            .collect();
        let selected_rows: BTreeSet<_> = selected
            .iter()
            .filter_map(|id| by_id.get(id.as_str()).copied())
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
                    selected_rows
                        .into_iter()
                        .map(|i| rows[i]["id"].clone())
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
