//! Exact reviewed note versions for a correspondent's mail and handoffs.
//! The adapter projects ledger evidence; this module alone selects the notes.
use super::siblings::own_problem_ids;
use crate::{array, gates, note_chain::result_hash, object, s, string, transitions, validation};
use outreach_canon::{Result, Value};
use std::collections::BTreeSet;

pub const SCHEMA: &str = "outreach.note-bindings.v1";
const LIMIT: usize = 30;

pub struct Request<'a> {
    pub task: &'a Value,
    pub tasks: &'a [Value],
    pub skipped: u64,
}

pub fn resolve(input: &Value) -> Result<Value> {
    select(Request {
        task: &input["task"],
        tasks: array(&input["tasks"]),
        skipped: input["skipped"].as_u64().unwrap_or_default(),
    })
}

pub fn select(request: Request<'_>) -> Result<Value> {
    validation::require(
        ["reply", "firstcontact", "mathesis"].contains(&s(&request.task["kind"]))
            && validation::nonempty(&request.task["owner"]),
        "Missing note bindings task",
    )?;
    let mut entries = Vec::new();
    let mut pinned = BTreeSet::new();
    let mut skipped = request.skipped;
    let historical = firstcontact_sources(&request);
    let converted = if request.task["kind"] == "reply" {
        input_sources(&request.task["request"]["inputs"]["converted_firstcontact"])
    } else {
        Vec::new()
    };
    let mut related_notes = BTreeSet::new();
    for (link, historical) in array(&request.task["sources"])
        .iter()
        .map(|link| (link, false))
        .chain(converted.iter().chain(&historical).map(|link| (link, true)))
    {
        if !link.is_object() || !validation::nonempty(&link["task_id"]) {
            validation::require(historical, "Malformed explicit note source")?;
            skipped += 1;
            continue;
        }
        if historical {
            related_notes.insert(s(&link["task_id"]));
        }
        let row = request
            .tasks
            .iter()
            .find(|row| row["id"] == link["task_id"]);
        // source_links also returns reply/publication automation parents. Only
        // short-note parents are pinned note sources.
        let malformed = array(&request.task["malformed_source_ids"]).contains(&link["task_id"]);
        if link["automation_parent"] == true
            && !malformed
            && row.is_none_or(|r| r["kind"] != "shortnote")
        {
            continue;
        }
        let key = (s(&link["task_id"]), s(&link["result_hash"]));
        if pinned.contains(&key) || (historical && pinned.iter().any(|(id, _)| *id == key.0)) {
            continue;
        }
        let reason = match row {
            None if malformed => Some("source-malformed"),
            None => Some("source-missing"),
            Some(row) => match rejection(row) {
                Err(_) => {
                    if !historical {
                        skipped += 1;
                    }
                    Some("source-malformed")
                }
                Ok(Some(reason)) => Some(reason),
                Ok(None) if result_hash(row)? != s(&link["result_hash"]) => Some("source-changed"),
                Ok(None) => None,
            },
        };
        // Historical citations establish relevance, not an immutable request
        // constraint. A revised exact-PASS head remains a normal candidate.
        if historical && reason.is_some() {
            continue;
        }
        pinned.insert(key);
        let mut entry = match (row, reason) {
            (Some(row), None) => entry(row, request.tasks)?,
            _ => object([
                ("task_id", link["task_id"].clone()),
                ("result_hash", link["result_hash"].clone()),
                ("reason", string(reason.unwrap_or("source-missing"))),
            ]),
        };
        entry["pinned"] = true.into();
        entries.push(entry);
    }
    let problems = problem_ids(request.task);
    let mut notes = Vec::new();
    for row in request.tasks {
        if pinned.iter().any(|(id, _)| *id == s(&row["id"]))
            || !related(row, request.task, &problems, &related_notes)
        {
            continue;
        }
        match rejection(row) {
            Ok(None) => notes.push(row),
            Ok(Some(_)) => (),
            Err(_) => skipped += 1,
        }
    }
    // Equal timestamps use full task IDs, independent of projection order.
    notes.sort_by(|a, b| {
        b["updated"]
            .as_f64()
            .unwrap_or_default()
            .total_cmp(&a["updated"].as_f64().unwrap_or_default())
            .then_with(|| s(&a["id"]).cmp(s(&b["id"])))
    });
    let omitted = skipped + notes.len().saturating_sub(LIMIT) as u64;
    for row in notes.into_iter().take(LIMIT) {
        entries.push(entry(row, request.tasks)?);
    }
    let mut inventory = object([
        ("scope", string("pinned and correspondent exact PASS")),
        ("entries", Value::Array(entries)),
        ("omitted", omitted.into()),
    ]);
    if skipped > 0 {
        inventory["skipped"] = skipped.into();
    }
    Ok(inventory)
}

fn input_sources(inputs: &Value) -> Vec<Value> {
    let mut links = array(&inputs["note_sources"]).to_vec();
    let pipeline = &inputs["pipeline"];
    if validation::nonempty(&pipeline["note_task_id"]) {
        links.push(object([
            ("task_id", pipeline["note_task_id"].clone()),
            ("result_hash", pipeline["note_result_hash"].clone()),
        ]));
    }
    links
}

fn firstcontact_sources(request: &Request<'_>) -> Vec<Value> {
    let mut links = Vec::new();
    // Reply revisions and guard continuations retain their correspondent.
    // Their automation parent can be a reply with no note links.
    if request.task["kind"] != "reply" {
        return links;
    }
    for row in request.tasks {
        let inputs = &row["request"]["inputs"];
        let receipt = &row["data"]["sent_receipt"];
        // These are the Readback fields persisted after delivery/Sent
        // reconciliation, including owner-sent drafts. State or an accepted
        // send attempt alone does not establish delivery. Converted replies'
        // owner_ids are thread participants, so only their owner can match.
        if (row["kind"] != "firstcontact"
            && !(row["kind"] == "reply" && inputs["converted_firstcontact"].is_object()))
            || !validation::nonempty(&receipt["remote_id"])
            || !validation::nonempty(&receipt["evidence_ref"])
            || (row["owner"] != request.task["owner"]
                && !(row["kind"] == "firstcontact"
                    && array(&inputs["owner_ids"]).contains(&request.task["owner"])))
        {
            continue;
        }
        links.extend(input_sources(inputs));
        links.extend_from_slice(array(&row["data"]["result"]["note_sources"]));
        links.extend(input_sources(&inputs["converted_firstcontact"]));
    }
    // Keep explicit request-link order, but sort historical pins here rather
    // than depending on the adapter's ledger projection order.
    links.sort_by(|a, b| {
        s(&a["task_id"])
            .cmp(s(&b["task_id"]))
            .then_with(|| s(&a["result_hash"]).cmp(s(&b["result_hash"])))
    });
    links
}

// Reuse the sibling input-ID relation, plus the publication/delivery IDs used
// by managed.correspondence.problem_ids. No prose or source-title matching.
fn problem_ids(row: &Value) -> BTreeSet<String> {
    let mut ids = own_problem_ids(row);
    ids.extend(gates::problem_ids(row));
    ids
}

fn related(
    row: &Value,
    task: &Value,
    problems: &BTreeSet<String>,
    related_notes: &BTreeSet<&str>,
) -> bool {
    related_notes.contains(s(&row["id"]))
        || row["owner"] == task["owner"]
        || (s(&row["owner"]).starts_with("result-")
            && array(&row["request"]["inputs"]["owner_ids"]).contains(&task["owner"]))
        || !problems.is_disjoint(&problem_ids(row))
}

fn rejection(row: &Value) -> Result<Option<&'static str>> {
    Ok(if !transitions::eligible(row) {
        Some("kind-or-round-not-eligible")
    } else if !["approved", "handoff-ready", "verified"].contains(&s(&row["state"])) {
        Some("state-not-eligible")
    } else if row["data"]["result"]["outcome"] != "completed" {
        Some("result-not-completed")
    } else if !validation::independent_reviewer(&row["data"]["review"]["reviewer"])? {
        Some("review-not-independent")
    } else if !transitions::review_current_with_digest(
        row,
        &row["request"]["workflow_hash"],
        || result_hash(row),
    )? {
        Some("review-not-current-pass")
    } else {
        None
    })
}

fn entry(row: &Value, tasks: &[Value]) -> Result<Value> {
    let hash = result_hash(row)?;
    let mut entry = object([
        ("task_id", row["id"].clone()),
        ("result_hash", string(&hash)),
        ("state", row["state"].clone()),
        ("revision", row["revision"].clone()),
        (
            "headline",
            string(
                s(&row["data"]["result"]["headline"])
                    .chars()
                    .take(200)
                    .collect::<String>(),
            ),
        ),
    ]);
    // Direct note delivery has priority. A separate Mathesis task must name
    // this exact source version; shared ownership alone is insufficient.
    metadata(&mut entry, row, &hash);
    let mut children: Vec<_> = tasks
        .iter()
        .filter(|child| {
            child["kind"] == "mathesis"
                && child["owner"] == row["owner"]
                && child["state"] != "superseded"
                && array(&child["sources"])
                    .iter()
                    .any(|link| link["task_id"] == row["id"] && link["result_hash"] == hash)
        })
        .collect();
    children.sort_by(|a, b| {
        b["updated"]
            .as_f64()
            .unwrap_or_default()
            .total_cmp(&a["updated"].as_f64().unwrap_or_default())
            .then_with(|| s(&a["id"]).cmp(s(&b["id"])))
    });
    for child in children {
        metadata(&mut entry, child, &result_hash(child)?);
    }
    Ok(entry)
}

fn metadata(entry: &mut Value, row: &Value, hash: &str) {
    fn copy(entry: &mut Value, record: &Value) {
        for key in ["doi", "title"] {
            if entry.get(key).is_none() && validation::nonempty(&record[key]) {
                entry[key] = record[key].clone();
            }
        }
    }
    let publication = &row["publication"];
    if publication["result_hash"] == hash {
        copy(entry, publication);
    }
    let delivery = &row["delivery"];
    let envelope = &delivery["envelope"];
    if envelope["result_hash"] != hash {
        return;
    }
    copy(entry, &envelope["metadata"]);
    copy(entry, &envelope["metadata"]["paper"]);
    if delivery["phase"] == "delivered" {
        copy(entry, &delivery["collected_paper"]);
        copy(entry, &delivery["receipt"]["publication"]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::{canonical, digest, parse};

    fn note(id: &str, updated: u64) -> Value {
        let mut row = parse(
            r#"{"id":"note","kind":"shortnote","owner":"contact-fixture",
            "state":"handoff-ready","revision":7,"updated":0,
            "request":{"workflow_hash":"workflow-fixture","inputs":{}},
            "data":{"result":{"outcome":"completed","headline":"Synthetic note"},
            "review":{"verdict":"PASS","reviewer":"local-claude-loop","binding":{
            "task_id":"note","workflow_hash":"workflow-fixture","result_hash":""}}}}"#,
        )
        .unwrap();
        row["id"] = string(id);
        row["updated"] = updated.into();
        row["data"]["review"]["binding"]["task_id"] = string(id);
        row["data"]["review"]["binding"]["result_hash"] =
            string(digest(&row["data"]["result"]).unwrap());
        row
    }

    fn inventory(rows: &[Value]) -> Result<Value> {
        select(Request {
            task: &object([
                ("kind", "reply".into()),
                ("owner", "contact-fixture".into()),
            ]),
            tasks: rows,
            skipped: 0,
        })
    }

    fn firstcontact(note: &Value) -> Value {
        let mut row = parse(
            r#"{"id":"firstcontact","kind":"firstcontact","owner":"contact-fixture",
            "state":"verified","request":{"inputs":{"owner_ids":[],"pipeline":{}}},
            "data":{"sent_receipt":{"remote_id":"sent-fixture","evidence_ref":"fixture:sent"}}}"#,
        )
        .unwrap();
        row["request"]["inputs"]["pipeline"] = object([
            ("note_task_id", note["id"].clone()),
            ("note_result_hash", string(result_hash(note).unwrap())),
        ]);
        row
    }

    #[test]
    fn sent_firstcontacts_pin_request_sources_and_pipeline_for_reply_successors() -> Result<()> {
        let mut row = note("result-note", 1);
        row["owner"] = "result-fixture".into();
        row["request"]["inputs"]["owner_ids"] = Vec::<Value>::new().into();
        let fc = firstcontact(&row);
        let mut explicit = fc.clone();
        explicit["id"] = "other-firstcontact".into();
        explicit["request"]["inputs"] = object([(
            "note_sources",
            vec![object([
                ("task_id", row["id"].clone()),
                ("result_hash", string(result_hash(&row)?)),
            ])]
            .into(),
        )]);
        let task = parse(
            r#"{"kind":"reply","owner":"contact-fixture","request":{"inputs":{
            "automation_parent":{"task_id":"previous-reply","result_hash":"fixture-hold","purpose":"revision"}}},
            "sources":[{"task_id":"previous-reply","result_hash":"fixture-hold","automation_parent":true}]}"#,
        )?;
        for rows in [
            vec![row.clone(), fc.clone()],
            vec![row.clone(), explicit.clone()],
            vec![row.clone(), fc, explicit],
        ] {
            let selected = select(Request {
                task: &task,
                tasks: &rows,
                skipped: 0,
            })?;
            assert_eq!(array(&selected["entries"]).len(), 1);
            assert_eq!(selected["entries"][0]["task_id"], row["id"]);
            assert_eq!(selected["entries"][0]["result_hash"], result_hash(&row)?);
            assert_eq!(selected["entries"][0]["pinned"], true);
            assert!(selected["entries"][0].get("reason").is_none());
        }
        Ok(())
    }

    #[test]
    fn shared_cc_never_substitutes_for_reply_correspondent() -> Result<()> {
        let mut p1 = note("note-p1", 1);
        p1["owner"] = "result-p1".into();
        let mut p2 = note("note-p2", 2);
        p2["owner"] = "result-p2".into();
        let mut fc1 = firstcontact(&p1);
        fc1["id"] = "fc-1".into();
        fc1["owner"] = "contact-a".into();
        fc1["request"]["inputs"]["owner_ids"] = vec!["contact-a", "contact-b"].into();
        let mut fc2 = firstcontact(&p2);
        fc2["id"] = "fc-2".into();
        fc2["owner"] = "contact-c".into();
        fc2["request"]["inputs"]["owner_ids"] = vec!["contact-b", "contact-c"].into();
        let task = parse(
            r#"{"kind":"reply","owner":"contact-c","request":{"inputs":{
            "owner_ids":["contact-b","contact-c"]}},
            "data":{"thread_inputs":{"owner_ids":["contact-b","contact-c"]}}}"#,
        )?;
        let selected = select(Request {
            task: &task,
            tasks: &[p1, p2, fc1, fc2],
            skipped: 0,
        })?;
        assert_eq!(array(&selected["entries"]).len(), 1);
        assert_eq!(selected["entries"][0]["task_id"], "note-p2");
        assert_eq!(selected["entries"][0]["pinned"], true);
        Ok(())
    }

    #[test]
    fn firstcontact_matches_recipient_owner_only_and_never_registry_threads() -> Result<()> {
        let mut row = note("result-note", 1);
        row["owner"] = "result-fixture".into();
        let mut fc = firstcontact(&row);
        fc["data"]["draft_receipt"]["conversationId"] = "registry-fixture".into();
        let mut task = parse(
            r#"{"kind":"reply","owner":"other-contact","request":{"inputs":{
            "owner_ids":["contact-fixture"],"thread_id":"registry-fixture",
            "thread_ref":{"thread_id":"registry-fixture"},"thread_record":{"id":"registry-fixture"}}},
            "data":{"thread_inputs":{"owner_ids":["contact-fixture"],"thread_id":"registry-fixture"}}}"#,
        )?;
        let selected = select(Request {
            task: &task,
            tasks: &[row.clone(), fc.clone()],
            skipped: 0,
        })?;
        assert!(array(&selected["entries"]).is_empty());
        fc["request"]["inputs"]["owner_ids"] = vec!["other-contact"].into();
        let selected = select(Request {
            task: &task,
            tasks: &[row.clone(), fc.clone()],
            skipped: 0,
        })?;
        assert_eq!(selected["entries"][0]["pinned"], true);
        for kind in ["firstcontact", "mathesis"] {
            task["kind"] = kind.into();
            let selected = select(Request {
                task: &task,
                tasks: &[row.clone(), fc.clone()],
                skipped: 0,
            })?;
            assert!(array(&selected["entries"]).is_empty());
        }
        Ok(())
    }

    #[test]
    fn historical_hash_pins_only_unchanged_heads_and_revised_passes_remain_related() -> Result<()> {
        for owner in ["contact-fixture", "result-fixture"] {
            let mut row = note("note", 1);
            row["owner"] = owner.into();
            let fc = firstcontact(&row);
            let selected = inventory(&[row.clone(), fc.clone()])?;
            assert_eq!(selected["entries"][0]["pinned"], true);
            row["data"]["result"]["headline"] = "Revised synthetic result".into();
            row["data"]["review"]["binding"]["result_hash"] = string(result_hash(&row)?);
            let selected = inventory(&[row.clone(), fc])?;
            assert_eq!(array(&selected["entries"]).len(), 1);
            assert_eq!(selected["entries"][0]["result_hash"], result_hash(&row)?);
            assert!(selected["entries"][0].get("pinned").is_none());
            assert!(selected["entries"][0].get("reason").is_none());
        }
        Ok(())
    }

    #[test]
    fn sent_conversion_matches_owner_without_broadening_to_thread_participants() -> Result<()> {
        let mut row = note("result-note", 1);
        row["owner"] = "result-fixture".into();
        let mut converted = firstcontact(&row);
        converted["kind"] = "reply".into();
        converted["request"]["inputs"] = object([
            ("owner_ids", vec!["contact-fixture", "other-contact"].into()),
            (
                "converted_firstcontact",
                converted["request"]["inputs"].clone(),
            ),
        ]);
        for owner in ["contact-fixture", "other-contact"] {
            let task = object([("kind", "reply".into()), ("owner", owner.into())]);
            let selected = select(Request {
                task: &task,
                tasks: &[row.clone(), converted.clone()],
                skipped: 0,
            })?;
            if owner == "contact-fixture" {
                assert_eq!(array(&selected["entries"]).len(), 1);
                assert_eq!(selected["entries"][0]["pinned"], true);
            } else {
                assert!(array(&selected["entries"]).is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn current_conversion_keeps_unchanged_pin_and_revised_eligible_head() -> Result<()> {
        for owner in ["contact-fixture", "result-fixture"] {
            for pipeline in [true, false] {
                let mut row = note("note", 1);
                row["owner"] = owner.into();
                let fc = firstcontact(&row);
                let links = if pipeline {
                    fc["request"]["inputs"].clone()
                } else {
                    object([(
                        "note_sources",
                        input_sources(&fc["request"]["inputs"]).into(),
                    )])
                };
                let task = object([
                    ("kind", "reply".into()),
                    ("owner", "contact-fixture".into()),
                    (
                        "request",
                        object([("inputs", object([("converted_firstcontact", links)]))]),
                    ),
                ]);
                let inventory = |row| {
                    select(Request {
                        task: &task,
                        tasks: &[row],
                        skipped: 0,
                    })
                };
                let selected = inventory(row.clone())?;
                assert_eq!(array(&selected["entries"]).len(), 1);
                assert_eq!(selected["entries"][0]["pinned"], true);
                assert!(selected["entries"][0].get("reason").is_none());
                row["data"]["result"]["headline"] = "Revised synthetic result".into();
                row["data"]["review"]["binding"]["result_hash"] = string(result_hash(&row)?);
                let selected = inventory(row.clone())?;
                assert_eq!(array(&selected["entries"]).len(), 1);
                assert_eq!(selected["entries"][0]["result_hash"], result_hash(&row)?);
                assert!(selected["entries"][0].get("pinned").is_none());
                assert!(selected["entries"][0].get("reason").is_none());
                row["data"]["review"]["binding"]["result_hash"] = "stale-review".into();
                assert!(array(&inventory(row.clone())?["entries"]).is_empty());
                row["data"]["review"]["binding"]["result_hash"] = string(result_hash(&row)?);
                row["state"] = "superseded".into();
                assert!(array(&inventory(row)?["entries"]).is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn cited_result_and_converted_firstcontacts_survive_bad_links_and_projection_order()
    -> Result<()> {
        let mut rows = Vec::new();
        for id in ["note-z", "note-a"] {
            let mut row = note(id, 1);
            row["owner"] = "result-fixture".into();
            let mut fc = firstcontact(&row);
            fc["id"] = string(format!("fc-{id}"));
            let links = vec![
                Value::Null,
                17.into(),
                object([
                    ("task_id", row["id"].clone()),
                    ("result_hash", string(result_hash(&row)?)),
                ]),
            ];
            fc["request"]["inputs"] = object([]);
            if id == "note-z" {
                fc["data"]["result"]["note_sources"] = links.into();
            } else {
                fc["kind"] = "reply".into();
                fc["request"]["inputs"]["converted_firstcontact"]["note_sources"] = links.into();
            }
            rows.extend([row, fc]);
        }
        let selected = inventory(&rows)?;
        rows.reverse();
        assert_eq!(canonical(&selected)?, canonical(&inventory(&rows)?)?);
        assert_eq!(selected["entries"][0]["task_id"], "note-a");
        assert_eq!(selected["entries"][1]["task_id"], "note-z");
        assert_eq!(selected["omitted"], 4);
        assert_eq!(selected["skipped"], 4);
        Ok(())
    }

    #[test]
    fn sent_firstcontact_candidates_preserve_delivery_and_note_eligibility_gates() -> Result<()> {
        let mut row = note("result-note", 1);
        row["owner"] = "result-fixture".into();
        let fc = firstcontact(&row);
        for state in ["queued", "failed", "verified", "owner-draft"] {
            let mut unsent = fc.clone();
            unsent["state"] = state.into();
            unsent["data"]["sent_receipt"] = Value::Null;
            assert!(array(&inventory(&[row.clone(), unsent])?["entries"]).is_empty());
        }
        for (path, value, reason) in [
            (
                vec!["data", "review", "binding", "result_hash"],
                "different-result".into(),
                "review-not-current-pass",
            ),
            (vec!["state"], "superseded".into(), "state-not-eligible"),
            (
                vec!["request", "inputs", "note_round"],
                "draft".into(),
                "kind-or-round-not-eligible",
            ),
        ] {
            let mut ineligible = row.clone();
            let mut target = &mut ineligible;
            for key in path {
                target = &mut target[key];
            }
            *target = value;
            let selected = inventory(&[ineligible, fc.clone()])?;
            assert!(array(&selected["entries"]).is_empty(), "{reason}");
        }
        let mut stale = fc.clone();
        stale["request"]["inputs"]["pipeline"]["note_result_hash"] = "different-result".into();
        let selected = inventory(&[row, stale])?;
        assert_eq!(array(&selected["entries"]).len(), 1);
        assert!(selected["entries"][0].get("pinned").is_none());
        assert!(selected["entries"][0].get("reason").is_none());
        Ok(())
    }

    #[test]
    fn only_same_owner_exact_independent_final_completed_passes() -> Result<()> {
        let valid = note("valid", 1);
        let mut cases = Vec::new();
        for (path, value) in [
            (vec!["owner"], string("other-contact")),
            (vec!["kind"], string("mathesis")),
            (vec!["state"], string("awaiting-review")),
            (vec!["data", "review", "verdict"], string("BOUNCE")),
            (vec!["data", "review", "reviewer"], string("local-codex")),
            (
                vec!["data", "review", "binding", "task_id"],
                string("other"),
            ),
            (
                vec!["data", "review", "binding", "workflow_hash"],
                string("stale"),
            ),
            (
                vec!["data", "review", "binding", "result_hash"],
                string("0".repeat(64)),
            ),
            (vec!["request", "inputs", "note_round"], string("draft")),
            (
                vec!["data", "result", "value_assessment"],
                object([("verdict", "trivial".into())]),
            ),
            (vec!["data", "result", "outcome"], string("hold")),
        ] {
            let changes_result = path.starts_with(&["data", "result"]);
            let mut row = valid.clone();
            let mut target = &mut row;
            for key in path {
                target = &mut target[key];
            }
            *target = value;
            if changes_result {
                row["data"]["review"]["binding"]["result_hash"] =
                    string(digest(&row["data"]["result"])?);
            }
            assert!(
                array(&inventory(&[row.clone()])?["entries"]).is_empty(),
                "{row:?}"
            );
            cases.push(row);
        }
        cases.push(valid);
        assert_eq!(array(&inventory(&cases)?["entries"]).len(), 1);
        Ok(())
    }

    #[test]
    fn bound_newest_first_deterministic_and_truncated() -> Result<()> {
        let mut rows: Vec<_> = (0..34)
            .map(|i| note(&format!("note-{i:02}"), i / 2))
            .collect();
        let full = "界".repeat(210);
        rows[32]["data"]["result"]["headline"] = string(full);
        rows[32]["data"]["review"]["binding"]["result_hash"] =
            string(digest(&rows[32]["data"]["result"])?);
        let selected = inventory(&rows)?;
        rows.reverse();
        assert_eq!(canonical(&selected)?, canonical(&inventory(&rows)?)?);
        assert_eq!(selected["omitted"], 4);
        let entries = array(&selected["entries"]);
        assert_eq!(entries.len(), 30);
        assert_eq!(entries[0]["task_id"], "note-32");
        assert_eq!(entries[1]["task_id"], "note-33");
        assert_eq!(entries[29]["task_id"], "note-05");
        assert_eq!(s(&entries[0]["headline"]).chars().count(), 200);
        assert_eq!(entries[0]["revision"], 7);
        Ok(())
    }

    #[test]
    fn pins_precede_candidates_survive_cap_and_report_failed_predicates() -> Result<()> {
        let mut rows: Vec<_> = (0..32).map(|i| note(&format!("n{i:02}"), i)).collect();
        rows[0]["owner"] = "result-rx".into();
        rows[1]["data"]["review"]["binding"]["result_hash"] = "stale".into();
        let task = object([
            ("kind", "firstcontact".into()),
            ("owner", "contact-fixture".into()),
            (
                "sources",
                vec![
                    object([
                        ("task_id", "n00".into()),
                        ("result_hash", string(result_hash(&rows[0])?)),
                    ]),
                    object([
                        ("task_id", "n01".into()),
                        ("result_hash", string(result_hash(&rows[1])?)),
                    ]),
                    object([
                        ("task_id", "missing".into()),
                        ("result_hash", "stale".into()),
                    ]),
                ]
                .into(),
            ),
        ]);
        let selected = select(Request {
            task: &task,
            tasks: &rows,
            skipped: 0,
        })?;
        assert_eq!(selected["entries"][0]["task_id"], "n00");
        assert_eq!(selected["entries"][0]["pinned"], true);
        assert!(selected["entries"][0].get("reason").is_none());
        assert_eq!(selected["entries"][1]["reason"], "review-not-current-pass");
        assert_eq!(selected["entries"][2]["reason"], "source-missing");
        assert_eq!(array(&selected["entries"]).len(), 33);
        assert_eq!(selected["omitted"], 0);
        Ok(())
    }

    #[test]
    fn correspondent_links_reuse_input_publication_and_delivery_problem_ids() -> Result<()> {
        let task = object([
            ("kind", "reply".into()),
            ("owner", "contact-fixture".into()),
            (
                "request",
                object([("inputs", object([("problem_ids", vec!["shared"].into())]))]),
            ),
        ]);
        let mut rows = Vec::new();
        for (i, path, fields) in [
            (
                0,
                vec!["request", "inputs"],
                object([("owner_ids", vec!["contact-fixture"].into())]),
            ),
            (
                1,
                vec!["request", "inputs", "result", "problem"],
                object([("problem_id", "shared".into())]),
            ),
            (
                2,
                vec!["data", "publication_loop"],
                object([("problem_ids", vec!["shared"].into())]),
            ),
            (
                3,
                vec![
                    "data",
                    "mathesis_delivery",
                    "envelope",
                    "metadata",
                    "origin",
                ],
                object([("result_id", "shared".into())]),
            ),
            (
                4,
                vec![
                    "data",
                    "mathesis_delivery",
                    "envelope",
                    "metadata",
                    "review",
                    "record",
                ],
                object([("id", "shared".into())]),
            ),
        ] {
            let mut row = note(&format!("linked-{i}"), i);
            row["owner"] = string(format!("result-r{i}"));
            let mut target = &mut row;
            for key in path {
                target = &mut target[key];
            }
            *target = fields;
            rows.push(row);
        }
        let mut unrelated = note("unrelated", 10);
        unrelated["owner"] = "other-contact".into();
        unrelated["request"]["inputs"]["owner_ids"] = vec!["contact-fixture"].into();
        rows.push(unrelated);
        let selected = select(Request {
            task: &task,
            tasks: &rows,
            skipped: 0,
        })?;
        assert_eq!(array(&selected["entries"]).len(), 5);
        assert_eq!(selected["entries"][0]["task_id"], "linked-4");
        Ok(())
    }

    #[test]
    fn malformed_candidate_counts_as_one_omission_without_hiding_valid_notes() -> Result<()> {
        let mut bad = note("bad", 2);
        bad["data"]["review"]["reviewer"] = vec!["invalid"].into();
        let selected = inventory(&[note("good", 1), bad])?;
        assert_eq!(selected["entries"][0]["task_id"], "good");
        assert_eq!(selected["omitted"], 1);
        assert_eq!(selected["skipped"], 1);
        Ok(())
    }

    #[test]
    fn projected_digest_binds_untrimmed_result_and_delivery_metadata() -> Result<()> {
        let mut row = note("note", 1);
        let hash = result_hash(&row)?;
        row["_note_chain_projection"] = object([("result_hash", string(&hash))]);
        row["data"]["result"]["headline"] = "Projected headline".into();
        row["publication"] = object([
            ("result_hash", string(&hash)),
            ("doi", "10.9999/fixture".into()),
        ]);
        row["delivery"] = parse(
            r#"{"envelope":{"result_hash":"","metadata":{"paper":{"title":"Synthetic title"}}}}"#,
        )?;
        row["delivery"]["envelope"]["result_hash"] = string(&hash);
        let selected = inventory(&[row.clone()])?;
        assert_eq!(selected["entries"][0]["result_hash"], hash);
        assert_eq!(selected["entries"][0]["doi"], "10.9999/fixture");
        assert_eq!(selected["entries"][0]["title"], "Synthetic title");
        row["_note_chain_projection"]["result_hash"] = string("0".repeat(64));
        assert!(array(&inventory(&[row])?["entries"]).is_empty());
        Ok(())
    }

    #[test]
    fn mathesis_metadata_needs_exact_source_and_current_delivery_binding() -> Result<()> {
        let row = note("note", 1);
        let mut child = note("handoff", 2);
        child["kind"] = "mathesis".into();
        child["sources"] = vec![object([
            ("task_id", "note".into()),
            ("result_hash", string(result_hash(&row)?)),
        ])]
        .into();
        child["delivery"] = parse(
            r#"{"phase":"delivered","envelope":{"result_hash":"","metadata":{}},
            "collected_paper":{"doi":"10.9999/handoff","title":"Collected synthetic note"}}"#,
        )?;
        child["delivery"]["envelope"]["result_hash"] = string(result_hash(&child)?);
        let selected = inventory(&[row.clone(), child.clone()])?;
        assert_eq!(selected["entries"][0]["doi"], "10.9999/handoff");
        child["sources"][0]["result_hash"] = "stale".into();
        assert!(
            inventory(&[row.clone(), child.clone()])?["entries"][0]
                .get("doi")
                .is_none()
        );
        child["sources"][0]["result_hash"] = string(result_hash(&row)?);
        child["delivery"]["envelope"]["result_hash"] = "stale".into();
        assert!(inventory(&[row, child])?["entries"][0].get("doi").is_none());
        Ok(())
    }
}
