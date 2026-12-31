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
    for link in array(&request.task["sources"]) {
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
        if !pinned.insert(key) {
            continue;
        }
        let reason = match row {
            None if malformed => Some("source-malformed"),
            None => Some("source-missing"),
            Some(row) => match rejection(row) {
                Err(_) => {
                    skipped += 1;
                    Some("source-malformed")
                }
                Ok(Some(reason)) => Some(reason),
                Ok(None) if result_hash(row)? != s(&link["result_hash"]) => Some("source-changed"),
                Ok(None) => None,
            },
        };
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
            || !related(row, request.task, &problems)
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

// Reuse the sibling input-ID relation, plus the publication/delivery IDs used
// by managed.correspondence.problem_ids. No prose or source-title matching.
fn problem_ids(row: &Value) -> BTreeSet<String> {
    let mut ids = own_problem_ids(row);
    ids.extend(gates::problem_ids(row));
    ids
}

fn related(row: &Value, task: &Value, problems: &BTreeSet<String>) -> bool {
    row["owner"] == task["owner"]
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
