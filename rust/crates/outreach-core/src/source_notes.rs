//! Reconcile immutable scenario-3 drafts against the last observed source.
//! The serialized writer applies each result's edits with its source pointer.
use crate::{array, object, s, string, task_writes::WORKFLOW_CHANGED, validation::require};
use outreach_canon::{Result, Value};
use std::collections::{BTreeMap, BTreeSet};
pub(crate) mod workflow;
use workflow::{Decision, Inventory};

pub const SCHEMA: &str = "outreach.source-notes.v2";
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
    standalone(row) && row["request"]["inputs"].get("note_sources").is_none()
}

fn standalone(row: &Value) -> bool {
    let inputs = &row["request"]["inputs"];
    preflight(row)
        && inputs.is_object()
        && (inputs["note_round"].is_null() || inputs["note_round"] == "draft")
        && [
            "automation_parent",
            "sent_revision_result_id",
            "previous_result",
        ]
        .iter()
        .all(|key| inputs.get(*key).is_none())
}

fn link(row: &Value) -> &Value {
    &row["request"]["inputs"]["pipeline"]
}

pub fn plan(input: &Value) -> Result<Value> {
    require(
        ["tasks", "sources", "events", "items", "attempts"]
            .iter()
            .all(|k| input[*k].is_array())
            && input["covered"].is_object(),
        "Missing source inventory",
    )?;
    let tasks = array(&input["tasks"]);
    let sources = array(&input["sources"]);
    let events = array(&input["events"]);
    let items = array(&input["items"]);
    let ledger = Inventory::new(tasks, sources, events, items, array(&input["attempts"]));
    let mut groups = BTreeMap::<&str, Vec<&Value>>::new();
    let mut decisions = BTreeMap::new();
    let mut successors = BTreeSet::new();
    for row in tasks {
        if workflow::changed(row) {
            let decision = ledger.decide(row);
            if let Decision::Supersede(id) = decision {
                successors.insert(id);
            }
            decisions.insert(s(&row["id"]), decision);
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

    // Never retire the live target of a pending bounded edit in the source pass.
    let safe = |row: &Value| !successors.contains(s(&row["id"])) && ledger.disposable(row);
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
            .filter(|row| {
                current(row)
                    && row["state"] != "superseded"
                    && !matches!(decisions.get(s(&row["id"])), Some(Decision::Supersede(_)))
            })
            .max_by_key(|row| {
                (
                    !safe(row),
                    successors.contains(s(&row["id"])),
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
            // The bounded held-work pass owns newer-line closures, even when
            // the old row was the preferred source pointer.
            if matches!(decisions.get(id), Some(Decision::Supersede(_))) {
                continue;
            }
            if !safe(row) {
                retained += 1;
                continue;
            }
            if decisions.remove(id).is_some() {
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
    let mut holds = Vec::new();
    let mut newer = object([]);
    let mut reasons = BTreeMap::new();
    for (id, decision) in decisions {
        match decision {
            Decision::Repin => holds.push(string(id)),
            Decision::Supersede(successor) => newer[id] = string(successor),
            Decision::Retain(reason) => *reasons.entry(reason).or_insert(0usize) += 1,
        }
    }
    let supersessions = newer.as_object().expect("workflow successors").len();
    let counts = object([
        ("supersede_queued", Value::from(queued)),
        ("supersede_held", Value::from(held)),
        ("protected_notes", Value::from(retained)),
        ("stage_current", Value::from(stage)),
        ("relink_current", Value::from(relink)),
        ("workflow_changed_eligible", Value::from(holds.len())),
        (
            "workflow_changed_superseded",
            Value::from(replaced_holds + supersessions),
        ),
        (
            "workflow_changed_superseded_by_newer",
            Value::from(supersessions),
        ),
        (
            "workflow_changed_retained",
            Value::from(reasons.values().sum::<usize>()),
        ),
        (
            "workflow_changed_retained_reasons",
            Value::Object(
                reasons
                    .into_iter()
                    .map(|(k, n)| (k.to_owned(), n.into()))
                    .collect(),
            ),
        ),
    ]);
    Ok(object([
        ("counts", counts),
        ("plans", plans),
        ("workflow_holds", Value::Array(holds)),
        ("workflow_successors", newer),
        ("workflow_reason", string(workflow::COVERED)),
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
            ("attempts", Value::Array(vec![])),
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
        assert_eq!(
            output["counts"]["workflow_changed_retained_reasons"],
            object([("task-history", 1.into()), ("delivery-evidence", 1.into())])
        );
        assert_eq!(output["counts"]["workflow_changed_superseded"], 1);
        assert_eq!(output["plans"]["fixture"]["retire"][0]["id"], "obsolete");
        Ok(())
    }

    #[test]
    fn workflow_reasons_are_closed_and_disjoint() -> Result<()> {
        let held = |id: &str, identity: &str| {
            let mut row = draft(id, identity);
            row["state"] = "held".into();
            row["kind"] = "mathesis".into();
            row["data"]["reason"] = WORKFLOW_CHANGED.into();
            row["request"]["inputs"]["pipeline"]["scenario"] = 4.into();
            row
        };
        let mut unknown = held("private-task", "new");
        unknown["kind"] = "private-kind".into();
        let mut started = held("command", "new");
        started["data"]["create_key"] = Value::Null;
        let mut input = inventory(vec![
            unknown,
            started,
            held("stale", "old"),
            held("unapproved", "new"),
            held("attempt", "new"),
        ]);
        input["attempts"] = Value::Array(vec![object([("item", "attempt".into())])]);
        let result = plan(&input)?;
        let counts = &result["counts"];
        assert_eq!(counts["workflow_changed_retained"], 5);
        assert_eq!(counts["workflow_changed_eligible"], 0);
        assert_eq!(counts["workflow_changed_superseded"], 0);
        assert_eq!(
            counts["workflow_changed_retained_reasons"],
            object([
                ("kind-not-eligible", 1.into()),
                ("started", 1.into()),
                ("source-changed", 1.into()),
                ("parent-state", 1.into()),
                ("delivery-evidence", 1.into()),
            ])
        );
        Ok(())
    }

    #[test]
    fn only_a_later_current_sibling_can_close_a_hold() -> Result<()> {
        let mut old = draft("old", "old");
        old["state"] = "held".into();
        old["data"]["reason"] = WORKFLOW_CHANGED.into();
        let mut rows = vec![
            draft("earlier", "new"),
            old,
            draft("later", "new"),
            draft("wrong-source", "old"),
            draft("failed", "new"),
        ];
        for row in &mut rows {
            row["owner"] = "result-fixture".into();
        }
        rows[4]["state"] = "failed".into();
        let input = inventory(rows);
        let result = plan(&input)?;
        assert_eq!(result["workflow_successors"]["old"], "later");
        assert_eq!(result["counts"]["workflow_changed_superseded_by_newer"], 1);
        assert_eq!(result["counts"]["workflow_changed_superseded"], 1);
        assert_eq!(result["counts"]["workflow_changed_retained"], 0);
        assert_eq!(result["plans"]["fixture"]["successor"], "later");
        assert!(
            array(&result["plans"]["fixture"]["retire"])
                .iter()
                .all(|r| r["id"] != "old" && r["id"] != "later")
        );
        Ok(())
    }
}
