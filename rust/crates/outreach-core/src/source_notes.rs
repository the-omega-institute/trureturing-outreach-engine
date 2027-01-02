//! Reconcile immutable scenario-3 drafts against the last observed source.
//! The serialized writer applies each result's edits with its source pointer.
use crate::{array, object, s, string, task_writes::WORKFLOW_CHANGED, validation::require};
use outreach_canon::{Result, Value};
use std::collections::{BTreeMap, BTreeSet};
pub mod bindings;
pub mod siblings;
pub(crate) mod workflow;
use workflow::{Decision, Inventory};

pub const SCHEMA: &str = "outreach.source-notes.v2";
const SUPERSEDED: &str = "Superseded by the current upstream short note";
const SOURCE_EDIT_LIMIT: usize = 8;

#[derive(Default)]
struct SourceBudget {
    used: usize,
    deferred: usize,
}

impl SourceBudget {
    /// A pointer and its queued coverage edit must move together. Large groups
    /// of sibling drafts can instead retire in batches against one successor.
    fn take(&mut self, edits: usize, atomic: bool) -> usize {
        let available = SOURCE_EDIT_LIMIT - self.used;
        let granted = if atomic && edits > available {
            0
        } else {
            edits.min(available)
        };
        self.used += granted;
        self.deferred += edits - granted;
        granted
    }

    // The adapter checks reviewed metadata and both directions of note ancestry.
    // A draft can outlive both its upstream result and its pipeline_sources row.
    fn coverage(&mut self, input: &Value, safe: impl Fn(&Value) -> bool) -> Vec<Value> {
        let candidates = array(&input["covered_tasks"]);
        if candidates.is_empty() {
            return vec![];
        }
        let tasks: BTreeMap<_, _> = array(&input["tasks"])
            .iter()
            .map(|r| (s(&r["id"]), r))
            .collect();
        let sources: BTreeMap<_, _> = array(&input["sources"])
            .iter()
            .map(|r| (s(&r["result_id"]), r))
            .collect();
        let mut selected = Vec::new();
        let mut linked = BTreeSet::new();
        for candidate in candidates {
            let id = &candidate["id"];
            let rid = s(&candidate["result_id"]);
            let Some(&row) = tasks.get(s(id)) else {
                continue;
            };
            let source = sources.get(rid);
            if row["kind"] != "shortnote"
                || row["state"] != "queued"
                || !array(&input["covered"][rid]).contains(&candidate["successor"])
                || (link(row)["scenario"] == 3
                    && (!safe(row)
                        || link(row)["result_id"] != rid
                        || source.is_some_and(|r| r["resolved"] == true)))
            {
                continue;
            }
            let relink = !linked.contains(rid)
                && source.is_some_and(|r| r["task_id"].is_null() || r["task_id"] == *id);
            if self.take(1 + usize::from(relink), true) != 0 {
                selected.push(id.clone());
                if relink {
                    linked.insert(rid);
                }
            }
        }
        selected
    }
}

pub(crate) fn preflight(row: &Value) -> bool {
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

struct Drafts<'a> {
    ledger: Inventory<'a>,
    decisions: BTreeMap<&'a str, Decision<'a>>,
    successors: BTreeSet<&'a str>,
}

impl<'a> Drafts<'a> {
    fn new(input: &'a Value) -> Self {
        let tasks = array(&input["tasks"]);
        let ledger = Inventory::new(
            tasks,
            array(&input["sources"]),
            array(&input["events"]),
            array(&input["items"]),
            array(&input["attempts"]),
        );
        let mut decisions = BTreeMap::new();
        let mut successors = BTreeSet::new();
        for row in tasks.iter().filter(|row| workflow::changed(row)) {
            let decision = ledger.decide(row);
            if let Decision::Supersede(id) = decision {
                successors.insert(id);
            }
            decisions.insert(s(&row["id"]), decision);
        }
        Self {
            ledger,
            decisions,
            successors,
        }
    }

    fn disposable(&self, row: &Value) -> bool {
        // Never retire the live target of a pending bounded workflow edit.
        !self.successors.contains(s(&row["id"])) && self.ledger.disposable(row)
    }

    fn active(&self, row: &Value) -> bool {
        row["state"] != "superseded"
            && !matches!(
                self.decisions.get(s(&row["id"])),
                Some(Decision::Supersede(_))
            )
    }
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
    let mut drafts = Drafts::new(input);
    let mut groups = BTreeMap::<&str, Vec<&Value>>::new();
    for row in tasks {
        let source = link(row);
        if row["kind"] == "shortnote"
            && source["scenario"] == 3
            && !s(&source["result_id"]).is_empty()
            && !s(&source["source_identity"]).is_empty()
        {
            groups.entry(s(&source["result_id"])).or_default().push(row);
        }
    }

    let mut budget = SourceBudget::default();
    let covered_tasks = budget.coverage(input, |row| drafts.disposable(row));
    let mut plans = object([]);
    let (mut queued, mut held, mut retained, mut stage, mut relink, mut replaced_holds) =
        (0, 0, 0, 0, 0, 0);
    for record in sources {
        let rid = s(&record["result_id"]);
        if record["resolved"] == false {
            continue;
        }
        let live = record["resolved"] == true;
        let rows = groups.get(rid).map(Vec::as_slice).unwrap_or_default();
        // An unlinked family member can reuse coverage without a draft of its own.
        if rows.is_empty()
            && !(live
                && record["backfill"] == true
                && record["task_id"].is_null()
                && !array(&input["covered"][rid]).is_empty())
        {
            continue;
        }
        let current = |row: &Value| link(row)["source_identity"] == record["identity"];
        // Prefer a live chain, including a repinned child. The source pointer
        // breaks ties, then ledger arrival order (last wins).
        let best = rows
            .iter()
            .copied()
            .filter(|row| current(row) && drafts.active(row))
            .max_by_key(|row| {
                (
                    !drafts.disposable(row),
                    drafts.successors.contains(s(&row["id"])),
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
            .filter(|r| !drafts.disposable(r))
            .map(|r| s(&r["id"]))
            .or(covering)
            .or_else(|| best.map(|r| s(&r["id"])));
        let mut retire = Vec::new();
        for row in rows {
            let id = s(&row["id"]);
            // The bounded held-work pass owns newer-line closures, even when
            // the old row was the preferred source pointer.
            if !drafts.active(row) || successor == Some(id) {
                continue;
            }
            if !drafts.disposable(row) {
                retained += 1;
                continue;
            }
            if drafts.decisions.remove(id).is_some() {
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
        let move_link = successor.is_some() && successor != record["task_id"].as_str();
        if successor.is_none() {
            if live && record["backfill"] != true {
                continue;
            }
            stage += 1;
        } else if move_link {
            relink += 1;
        }
        // Offline counts describe the whole snapshot. A live pass charges one
        // edit per moved link and per predecessor, even for a single large group.
        // A new request and its initial link use the separate creation budget.
        if live {
            let edits = usize::from(move_link) + retire.len();
            let granted = budget.take(edits, false);
            if edits != 0 && granted == 0 {
                plans[rid] = object([("deferred", true.into())]);
                continue;
            }
            retire.truncate(granted - usize::from(move_link));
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
    for (id, decision) in drafts.decisions {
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
        ("covered_tasks", Value::Array(covered_tasks)),
        ("deferred", budget.deferred.into()),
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
    fn inventory_predicts_which_resolved_drafts_yield_to_coverage() -> Result<()> {
        let mut rows = Vec::new();
        let mut sources = Vec::new();
        for rid in ["A", "B", "C", "D", "E"] {
            let mut row = draft(rid, "current");
            row["replaceable"] = true.into();
            let inputs = &mut row["request"]["inputs"];
            inputs["pipeline"]["result_id"] = string(rid);
            inputs["paper_id"] = "shared".into();
            inputs["note_round"] = "draft".into();
            match rid {
                "A" => row["state"] = "provisioning".into(),
                "B" => {
                    row["data"]["capacity_retries"] = 1.into();
                    row["data"]["previous_operations"] = Value::Array(vec![object([])]);
                }
                "D" => {
                    inputs["note_round"] = "uplift".into();
                    inputs["automation_parent"] = object([("task_id", "prior".into())]);
                }
                "E" => row["data"]["admission_rejections"] = 1.into(),
                _ => (),
            }
            sources.push(object([
                ("result_id", string(rid)),
                ("task_id", string(rid)),
                ("identity", "current".into()),
                ("resolved", true.into()),
            ]));
            rows.push(row);
        }
        let mut input = inventory(rows);
        input["sources"] = Value::Array(sources);
        input["task_id"] = "A".into();
        let snapshot = siblings::resolve(&input)?;
        let entries = array(&snapshot["entries"]);
        assert_eq!(entries.len(), 4);
        for entry in entries {
            assert_eq!(entry["replaceable"], entry["result_id"] == "C");
        }
        input["tasks"][0]["state"] = "handoff-ready".into();
        for rid in ["A", "B", "C", "D", "E"] {
            input["covered"][rid] = Value::Array(vec!["A".into()]);
        }
        let result = plan(&input)?;
        assert_eq!(result["counts"]["supersede_queued"], 1);
        assert_eq!(result["plans"]["C"]["successor"], "A");
        assert_eq!(result["plans"]["C"]["retire"][0]["id"], "C");
        Ok(())
    }

    #[test]
    fn sibling_cannot_claim_a_disposable_copy_of_an_active_result() -> Result<()> {
        let mut current = draft("mine", "new");
        current["request"]["inputs"] = object([("paper_id", "shared".into())]);
        let mut copy = draft("copy", "new");
        copy["request"]["inputs"]["paper_id"] = "shared".into();
        copy["replaceable"] = true.into();
        let mut owner = draft("owner", "new");
        owner["state"] = "running".into();
        let mut input = inventory(vec![current, copy, owner]);
        input["task_id"] = "mine".into();
        input["covered"]["fixture"] = Value::Array(vec!["mine".into()]);
        let snapshot = siblings::resolve(&input)?;
        assert_eq!(array(&snapshot["entries"]).len(), 1);
        assert_eq!(snapshot["entries"][0]["task_id_prefix"], "owner");
        assert_eq!(snapshot["entries"][0]["state"], "running");
        assert!(
            array(&snapshot["entries"])
                .iter()
                .all(|e| e["replaceable"] == false)
        );
        assert_eq!(plan(&input)?["plans"]["fixture"]["successor"], "owner");
        Ok(())
    }

    #[test]
    fn replan_after_coverage_moves_the_pointer() -> Result<()> {
        let mut note = draft("approved", "new");
        note["state"] = "approved".into();
        let mut other = draft("unlinked", "new");
        other["request"]["inputs"] = object([("result_id", "fixture".into())]);
        let mut input = inventory(vec![note, draft("obsolete", "old"), other]);
        input["covered"]["fixture"] = Value::Array(vec!["approved".into()]);
        input["covered_tasks"] = Value::Array(vec![object([
            ("id", "unlinked".into()),
            ("result_id", "fixture".into()),
            ("successor", "approved".into()),
        ])]);
        input["sources"][0]["resolved"] = true.into();
        for (pointer, relinks) in [(Value::Null, 1), ("approved".into(), 0)] {
            input["sources"][0]["task_id"] = pointer;
            let result = plan(&input)?;
            if relinks == 1 {
                assert_eq!(
                    result["covered_tasks"],
                    Value::Array(vec!["unlinked".into()])
                );
                input["tasks"][2]["state"] = "superseded".into();
            } else {
                assert!(array(&result["covered_tasks"]).is_empty());
            }
            let repair = &result["plans"]["fixture"];
            assert_eq!(repair["successor"], "approved");
            assert_eq!(array(&repair["retire"]).len(), 1);
            assert_eq!(repair["retire"][0]["id"], "obsolete");
            assert_eq!(result["counts"]["relink_current"], relinks);
        }
        Ok(())
    }

    #[test]
    fn live_source_budget_counts_links_and_each_retirement() -> Result<()> {
        let mut rows = vec![draft("current", "new")];
        rows.extend((0..11).map(|i| draft(&format!("old-{i}"), "old")));
        let mut input = inventory(rows);
        let full = plan(&input)?;
        assert_eq!(full["counts"]["supersede_queued"], 11);
        assert_eq!(array(&full["plans"]["fixture"]["retire"]).len(), 11);
        input["sources"][0]["resolved"] = true.into();
        let live = plan(&input)?;
        assert_eq!(live["deferred"], 4);
        assert_eq!(array(&live["plans"]["fixture"]["retire"]).len(), 7);
        input["sources"][0]["task_id"] = "current".into();
        let linked = plan(&input)?;
        assert_eq!(linked["deferred"], 3);
        assert_eq!(array(&linked["plans"]["fixture"]["retire"]).len(), 8);
        Ok(())
    }

    #[test]
    fn live_family_links_share_a_limit_and_respect_backfill() -> Result<()> {
        let mut input = inventory(vec![]);
        let mut sources = vec![];
        for i in 0..12 {
            let id = format!("result-{i}");
            input["covered"][&id] = Value::Array(vec!["family".into()]);
            sources.push(object([
                ("result_id", string(id)),
                ("identity", "current".into()),
                ("task_id", Value::Null),
                ("resolved", (i != 0).into()),
                ("backfill", (i != 1).into()),
            ]));
        }
        input["sources"] = Value::Array(sources);
        let result = plan(&input)?;
        assert_eq!(result["deferred"], 2);
        assert!(result["plans"]["result-0"].is_null());
        assert!(result["plans"]["result-1"].is_null());
        assert_eq!(result["plans"]["result-9"]["successor"], "family");
        assert_eq!(result["plans"]["result-10"]["deferred"], true);
        Ok(())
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
