//! Reconcile immutable scenario-3 drafts against the last observed source.
//! The serialized writer applies each result's edits with its source pointer.
use crate::{
    array, ingest::unstarted, object, s, string, task_writes::WORKFLOW_CHANGED, validation::require,
};
use outreach_canon::{Result, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const SCHEMA: &str = "outreach.source-notes.v1";
const SUPERSEDED: &str = "Superseded by the current upstream short note";

fn preflight(row: &Value) -> bool {
    // Unknown evidence, even an empty receipt or intent, is not disposable.
    matches!(s(&row["state"]), "queued" | "held")
        && row["data"].as_object().is_some_and(|data| {
            data.keys()
                .all(|k| matches!(k.as_str(), "reason" | "queue_order" | "workflow_binding"))
        })
}

fn independent(row: &Value) -> bool {
    let inputs = &row["request"]["inputs"];
    preflight(row)
        && inputs.is_object()
        && (inputs["note_round"].is_null() || inputs["note_round"] == "draft")
        && [
            "automation_parent",
            "note_sources",
            "sent_revision_result_id",
            "previous_result",
        ]
        .iter()
        .all(|key| inputs.get(*key).is_none())
}

fn link(row: &Value) -> &Value {
    &row["request"]["inputs"]["pipeline"]
}

pub(crate) fn history<'a>(
    events: &'a [Value],
    tasks: &'a [Value],
    items: &'a [Value],
) -> BTreeSet<&'a str> {
    events
        .iter()
        .filter(|e| !preflight(e))
        .map(|e| s(&e["id"]))
        .chain(
            tasks
                .iter()
                .filter_map(|r| r["data"]["continuation_id"].as_str()),
        )
        .chain(items.iter().filter_map(|r| r["id"].as_str()))
        .collect()
}

pub(crate) fn workflow_hold(
    row: &Value,
    protected: &BTreeSet<&str>,
    sources: &[Value],
    items: &[Value],
) -> bool {
    if row["state"] != "held" || row["data"]["reason"] != WORKFLOW_CHANGED {
        return false;
    }
    // Existing correspondence restarts preserve their history and answers.
    // A delivery item is authoritative even before a receipt reaches task data.
    if matches!(s(&row["kind"]), "reply" | "research") {
        return unstarted(row)
            && !items.iter().any(|item| item["id"] == row["id"])
            && crate::task_writes::preflight_reason(row) == Some(WORKFLOW_CHANGED);
    }
    let source = link(row);
    independent(row)
        && !protected.contains(s(&row["id"]))
        && (source.is_null()
            || source["scenario"] == 5
            || sources.iter().any(|current| {
                current["result_id"] == source["result_id"]
                    && current["identity"] == source["source_identity"]
            }))
}

pub fn plan(input: &Value) -> Result<Value> {
    require(
        ["tasks", "sources", "events", "items"]
            .iter()
            .all(|k| input[*k].is_array())
            && input["covered"].is_object(),
        "Missing source inventory",
    )?;
    let tasks = array(&input["tasks"]);
    let sources = array(&input["sources"]);
    let events = array(&input["events"]);
    let items = array(&input["items"]);
    let protected = history(events, tasks, items);
    let safe = |row: &Value| independent(row) && !protected.contains(s(&row["id"]));
    let mut groups = BTreeMap::<&str, Vec<&Value>>::new();
    let mut holds = BTreeSet::new();
    let mut workflow_total = 0;
    for row in tasks {
        if row["state"] == "held" && row["data"]["reason"] == WORKFLOW_CHANGED {
            workflow_total += 1;
            if workflow_hold(row, &protected, sources, items) {
                holds.insert(s(&row["id"]));
            }
        }
        let source = link(row);
        if row["kind"] == "shortnote"
            && source["scenario"] == 3
            && !s(&source["result_id"]).is_empty()
            && !s(&source["source_identity"]).is_empty()
        {
            groups.entry(s(&source["result_id"])).or_default().push(row);
        }
    }

    let mut plans = object([]);
    let (mut queued, mut held, mut retained, mut stage, mut relink, mut replaced_holds) =
        (0, 0, 0, 0, 0, 0);
    for record in sources {
        let rid = s(&record["result_id"]);
        let Some(rows) = groups.get(rid) else {
            continue;
        };
        let current = |row: &Value| link(row)["source_identity"] == record["identity"];
        // Prefer a live chain, including a repinned child. The source pointer
        // breaks ties, then ledger arrival order (last wins).
        let best = rows
            .iter()
            .copied()
            .filter(|row| current(row) && row["state"] != "superseded")
            .max_by_key(|row| {
                (
                    !safe(row),
                    row["id"] == record["task_id"],
                    row["state"] == "queued",
                )
            });
        // A PASS for an earlier identity of this result cannot establish
        // coverage of changed declarations. Retain independent family coverage.
        let covering = array(&input["covered"][rid])
            .iter()
            .filter_map(Value::as_str)
            .find(|id| !rows.iter().any(|r| r["id"] == *id && !current(r)));
        let successor = best
            .filter(|r| !safe(r))
            .map(|r| s(&r["id"]))
            .or(covering)
            .or_else(|| best.map(|r| s(&r["id"])));
        let mut retire = Vec::new();
        for row in rows {
            let id = s(&row["id"]);
            if row["state"] == "superseded" || successor == Some(id) {
                continue;
            }
            if !safe(row) {
                retained += 1;
                continue;
            }
            holds.remove(id);
            if row["state"] == "held" && row["data"]["reason"] == WORKFLOW_CHANGED {
                replaced_holds += 1;
            }
            if row["state"] == "held" {
                held += 1;
            } else {
                queued += 1;
            }
            retire.push(object([
                ("id", string(id)),
                ("revision", row["revision"].clone()),
            ]));
        }
        // Reappearing identities must not point back to a superseded request.
        let previous = rows
            .iter()
            .rev()
            .find(|r| current(r) && r["state"] == "superseded");
        if retire.is_empty() && successor.is_some() && successor == record["task_id"].as_str() {
            continue;
        }
        if successor.is_none() {
            stage += 1;
        } else if successor != record["task_id"].as_str() {
            relink += 1;
        }
        plans[rid] = object([
            ("successor", successor.map_or(Value::Null, string)),
            (
                "previous",
                previous.map_or(Value::Null, |r| r["id"].clone()),
            ),
            (
                "covered",
                (covering.is_some() && successor == covering).into(),
            ),
            ("retire", Value::Array(retire)),
            ("reason", string(SUPERSEDED)),
        ]);
    }
    let counts = object([
        ("supersede_queued", Value::from(queued)),
        ("supersede_held", Value::from(held)),
        ("protected_notes", Value::from(retained)),
        ("stage_current", Value::from(stage)),
        ("relink_current", Value::from(relink)),
        ("workflow_changed_eligible", Value::from(holds.len())),
        ("workflow_changed_superseded", Value::from(replaced_holds)),
        (
            "workflow_changed_retained",
            Value::from(workflow_total - holds.len() - replaced_holds),
        ),
    ]);
    Ok(object([
        ("counts", counts),
        ("plans", plans),
        (
            "workflow_holds",
            Value::Array(holds.into_iter().map(string).collect()),
        ),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draft(id: &str, identity: &str) -> Value {
        let link = object([
            ("scenario", 3.into()),
            ("result_id", "fixture".into()),
            ("source_identity", string(identity)),
        ]);
        object([
            ("id", string(id)),
            ("kind", "shortnote".into()),
            ("revision", 1.into()),
            ("state", "queued".into()),
            (
                "request",
                object([("inputs", object([("pipeline", link)]))]),
            ),
            ("data", object([])),
        ])
    }

    fn inventory(rows: Vec<Value>) -> Value {
        object([
            ("tasks", Value::Array(rows)),
            (
                "sources",
                Value::Array(vec![object([
                    ("result_id", "fixture".into()),
                    ("identity", "new".into()),
                    ("task_id", Value::Null),
                ])]),
            ),
            ("items", Value::Array(vec![])),
            ("events", Value::Array(vec![])),
            ("covered", object([])),
        ])
    }

    #[test]
    fn prefer_current_chain_to_replayed_drafts() -> Result<()> {
        let mut chain = draft("current", "new");
        chain["request"]["inputs"]["note_round"] = "uplift".into();
        let mut input = inventory(vec![draft("old", "old"), chain, draft("duplicate", "new")]);
        input["sources"][0]["task_id"] = "duplicate".into();
        let output = plan(&input)?;
        assert_eq!(output["plans"]["fixture"]["successor"], "current");
        assert_eq!(output["counts"]["supersede_queued"], 2);
        assert_eq!(output["counts"]["stage_current"], 0);
        Ok(())
    }

    #[test]
    fn historical_execution_and_delivery_are_not_preflight_holds() -> Result<()> {
        let held = |id: &str, identity: &str| {
            let mut row = draft(id, identity);
            row["state"] = "held".into();
            row["data"]["reason"] = WORKFLOW_CHANGED.into();
            row
        };
        let mut input = inventory(vec![
            held("obsolete", "old"),
            held("receipt", "old"),
            held("started", "old"),
            held("ready", "new"),
        ]);
        input["events"] = Value::Array(vec![object([
            ("id", "started".into()),
            ("state", "admitting".into()),
            ("data", object([])),
        ])]);
        input["items"] = Value::Array(vec![object([("id", "receipt".into())])]);
        let output = plan(&input)?;
        assert_eq!(output["workflow_holds"], Value::Array(vec!["ready".into()]));
        assert_eq!(output["counts"]["workflow_changed_retained"], 2);
        assert_eq!(output["counts"]["workflow_changed_superseded"], 1);
        assert_eq!(output["plans"]["fixture"]["retire"][0]["id"], "obsolete");
        Ok(())
    }
}
