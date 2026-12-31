//! Exact reviewed note versions for a correspondent's mail and handoffs.
//! The adapter projects ledger evidence; this module alone selects the notes.
use crate::{array, note_chain::result_hash, object, s, string, transitions, validation};
use outreach_canon::{Result, Value};

pub const SCHEMA: &str = "outreach.note-bindings.v1";
const LIMIT: usize = 30;

pub struct Request<'a> {
    pub task: &'a Value,
    pub tasks: &'a [Value],
}

pub fn resolve(input: &Value) -> Result<Value> {
    select(Request {
        task: &input["task"],
        tasks: array(&input["tasks"]),
    })
}

pub fn select(request: Request<'_>) -> Result<Value> {
    validation::require(
        ["reply", "firstcontact", "mathesis"].contains(&s(&request.task["kind"]))
            && validation::nonempty(&request.task["owner"]),
        "Missing note bindings task",
    )?;
    let mut notes = Vec::new();
    for row in request.tasks {
        if row["owner"] != request.task["owner"]
            || !["approved", "handoff-ready", "verified"].contains(&s(&row["state"]))
            || !transitions::eligible(row)
            || row["data"]["result"]["outcome"] != "completed"
            || !validation::independent_reviewer(&row["data"]["review"]["reviewer"])?
            || !transitions::review_current_with_digest(
                row,
                &row["request"]["workflow_hash"],
                || result_hash(row),
            )?
        {
            continue;
        }
        notes.push(row);
    }
    // Equal timestamps use full task IDs, independent of projection order.
    notes.sort_by(|a, b| {
        b["updated"]
            .as_f64()
            .unwrap_or_default()
            .total_cmp(&a["updated"].as_f64().unwrap_or_default())
            .then_with(|| s(&a["id"]).cmp(s(&b["id"])))
    });
    let omitted = notes.len().saturating_sub(LIMIT);
    let mut entries = Vec::new();
    for row in notes.into_iter().take(LIMIT) {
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
        let mut children: Vec<_> = request
            .tasks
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
        entries.push(entry);
    }
    Ok(object([
        ("scope", string("same owner exact PASS")),
        ("entries", Value::Array(entries)),
        ("omitted", omitted.into()),
    ]))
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
