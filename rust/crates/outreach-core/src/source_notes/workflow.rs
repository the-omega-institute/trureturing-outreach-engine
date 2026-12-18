//! One decision for each exact workflow hold, shared by planning and the writers.
use super::{WORKFLOW_CHANGED, independent, link, preflight, standalone};
use crate::{gates, ingest::unstarted, s, task_writes::preflight_reason};
use outreach_canon::Value;
use std::collections::BTreeSet;

pub(crate) const COVERED: &str = "Superseded by newer work for the same owner and result";

#[derive(Debug, PartialEq)]
pub(crate) enum Decision<'a> {
    Repin,
    Supersede(&'a str),
    Retain(&'static str),
}

pub(crate) struct Inventory<'a> {
    tasks: &'a [Value],
    sources: &'a [Value],
    events: &'a [Value],
    history: BTreeSet<&'a str>,
    registered: BTreeSet<&'a str>,
    delivery: BTreeSet<&'a str>,
}

pub(crate) fn changed(row: &Value) -> bool {
    row["state"] == "held" && row["data"]["reason"] == WORKFLOW_CHANGED
}

// A contact or a family of problems alone is never a result identity.
fn result_id(row: &Value) -> Option<String> {
    let inputs = &row["request"]["inputs"];
    let mut ids = gates::field_ids(&[inputs, &inputs["pipeline"], &inputs["result"]]);
    if let Some(id) = s(&row["owner"]).strip_prefix("result-") {
        ids.insert(id.to_owned());
    }
    if ids.len() != 1 {
        return None;
    }
    ids.pop_first().filter(|id| !id.trim().is_empty())
}

impl<'a> Inventory<'a> {
    pub(crate) fn new(
        tasks: &'a [Value],
        sources: &'a [Value],
        events: &'a [Value],
        items: &'a [Value],
        attempts: &'a [Value],
    ) -> Self {
        Self {
            tasks,
            sources,
            events,
            history: events
                .iter()
                .filter(|event| !preflight(event))
                .map(|e| s(&e["id"]))
                .collect(),
            registered: tasks
                .iter()
                .filter_map(|r| r["data"]["continuation_id"].as_str())
                .collect(),
            delivery: items
                .iter()
                .filter_map(|r| r["id"].as_str())
                .chain(attempts.iter().filter_map(|r| r["item"].as_str()))
                .collect(),
        }
    }

    pub(super) fn disposable(&self, row: &Value) -> bool {
        let id = s(&row["id"]);
        independent(row)
            && !self.registered.contains(id)
            && !self.history.contains(id)
            && !self.delivery.contains(id)
    }

    fn current_source(&self, row: &Value) -> Result<(), &'static str> {
        let source = link(row);
        if source.is_null() {
            return Ok(());
        }
        match (s(&row["kind"]), source["scenario"].as_i64()) {
            ("daily", Some(5)) => return Ok(()),
            ("firstcontact", Some(2)) | ("shortnote", Some(3)) | ("mathesis", Some(4)) => (),
            _ => return Err("kind-not-eligible"),
        }
        let current = self
            .sources
            .iter()
            .find(|r| r["result_id"] == source["result_id"])
            .ok_or("source-missing")?;
        if s(&source["source_identity"]).is_empty()
            || current["identity"] != source["source_identity"]
        {
            return Err("source-changed");
        }
        Ok(())
    }

    fn newer(&self, row: &Value) -> Option<&'a str> {
        let id = result_id(row)?;
        let owner = row["owner"].as_str().filter(|s| !s.trim().is_empty())?;
        // Physical ledger order, never updated timestamps or inherited queue order.
        let index = self.tasks.iter().position(|r| r["id"] == row["id"])?;
        self.tasks[index + 1..]
            .iter()
            .rev()
            .find(|other| {
                other["kind"] == row["kind"]
                    && other["owner"] == owner
                    && result_id(other).as_ref() == Some(&id)
                    && matches!(
                        s(&other["state"]),
                        "queued"
                            | "provisioning"
                            | "admitting"
                            | "running"
                            | "awaiting-review"
                            | "round-complete"
                            | "revising"
                            | "approved"
                            | "handoff-ready"
                            | "verified"
                    )
                    && (link(row).is_null() || link(other)["scenario"] == link(row)["scenario"])
                    && self.current_source(other).is_ok()
            })
            .and_then(|other| other["id"].as_str())
    }

    fn downstream(&self, request: &Value) -> outreach_canon::Result<()> {
        let inputs = &request["inputs"];
        let check = |id: &Value, expected: &Value, explicit| {
            let parent = self
                .tasks
                .iter()
                .find(|r| r["id"] == *id)
                .ok_or_else(|| outreach_canon::Error::new("Missing source parent"))?;
            crate::transitions::reviewed_source(
                request,
                parent,
                expected,
                explicit,
                &crate::note_chain::result_hash(parent)?,
            )
        };
        if let Some(links) = inputs.get("note_sources") {
            crate::validation::sources(links)?;
            for item in crate::array(links) {
                check(&item["task_id"], &item["result_hash"], true)?;
            }
        }
        if let Some(id) = inputs["note"].get("task_id") {
            let hash = match request["_note_chain_projection"].get("note_hash") {
                Some(hash) => hash.clone(),
                None => crate::string(outreach_canon::digest(&inputs["note"])?),
            };
            check(id, &hash, false)?;
        }
        let source = &inputs["pipeline"];
        if !source.is_null() {
            gates::pipeline_parent(request, self.tasks)?;
            check(&source["note_task_id"], &source["note_result_hash"], false)?;
        }
        Ok(())
    }

    pub(crate) fn decide(&self, row: &Value) -> Decision<'a> {
        match self.classify(row) {
            Ok(decision) => decision,
            Err(reason) => Decision::Retain(reason),
        }
    }

    fn classify(&self, row: &Value) -> Result<Decision<'a>, &'static str> {
        if !changed(row) {
            return Err("kind-not-eligible");
        }
        let id = s(&row["id"]);
        let data = &row["data"];
        let kind = s(&row["kind"]);
        if self.delivery.contains(id)
            || [
                "sent_receipt",
                "draft_receipt",
                "delivery_attempt",
                "mathesis_delivery",
                "publication_loop",
            ]
            .iter()
            .any(|k| data.get(*k).is_some())
        {
            return Err("delivery-evidence");
        }
        if data.get("review").is_some() || data.get("result").is_some() {
            return Err("result-or-review");
        }
        if !unstarted(row) {
            return Err("started");
        }
        // Existing correspondence restarts preserve their history and answers.
        if matches!(kind, "reply" | "research") && preflight_reason(row) == Some(WORKFLOW_CHANGED) {
            return Ok(Decision::Repin);
        }
        if !matches!(
            kind,
            "shortnote" | "mathesis" | "firstcontact" | "submission" | "daily"
        ) {
            return Err("kind-not-eligible");
        }
        if data.get("continuation_id").is_some() {
            return Err("parent-state");
        }
        if !preflight(row) {
            return Err("execution-evidence");
        }
        if self.history.contains(id) {
            return Err("task-history");
        }
        let request = &row["request"];
        let i = &request["inputs"];
        let parent = &i["automation_parent"];
        if self.registered.contains(id) {
            // A registered uplift can move only with its own completed parent.
            let mut parents = self
                .tasks
                .iter()
                .filter(|p| p["data"]["continuation_id"] == id);
            let p = parents.next().ok_or("parent-state")?;
            if parents.next().is_some()
                || p["id"] != parent["task_id"]
                || !gates::uplift_purpose(s(&parent["purpose"]))
                || (p["state"] == "revising"
                    && !crate::admission::revising_completed_round(p, self.events))
            {
                return Err("parent-state");
            }
            let env = crate::Environment {
                config: crate::object([]),
                tables: crate::object([]),
                workflow: &|_| Err(outreach_canon::Error::new("No workflow observation")),
            };
            gates::parent(request, self.tasks, &env).map_err(|_| "parent-state")?;
        } else if matches!(kind, "mathesis" | "shortnote")
            && let Some(successor) = self.newer(row)
        {
            return Ok(Decision::Supersede(successor));
        } else if i.get("automation_parent").is_some() {
            return Err("parent-state");
        } else if !standalone(row)
            || (i.get("note_sources").is_some() && !matches!(kind, "firstcontact" | "mathesis"))
        {
            return Err("lineage");
        }
        self.current_source(row)?;
        if matches!(kind, "firstcontact" | "mathesis") {
            self.downstream(request).map_err(|_| "parent-state")?;
        }
        Ok(Decision::Repin)
    }
}

impl crate::ingest::Replay<'_> {
    pub(crate) fn workflow_inventory(&self) -> Inventory<'_> {
        Inventory::new(
            self.rows("tasks"),
            self.rows("pipeline_sources"),
            self.rows("task_events"),
            self.rows("items"),
            self.rows("attempts"),
        )
    }

    pub(crate) fn supersede_workflow(&mut self, row: &Value) -> outreach_canon::Result<()> {
        self.transaction(|writer| {
            let current = writer.task(&row["id"])?;
            crate::validation::require(
                current["revision"] == row["revision"],
                "Stale task writer",
            )?;
            let Decision::Supersede(id) = writer.workflow_inventory().decide(&current) else {
                return Err(outreach_canon::Error::new("Stale workflow successor"));
            };
            let successor = crate::string(id);
            let mut data = current["data"].clone();
            data["reason"] = COVERED.into();
            data["successor"] = successor.clone();
            writer.update(&current, "superseded", data)?;
            for (index, mut source) in writer
                .rows("pipeline_sources")
                .to_vec()
                .into_iter()
                .enumerate()
            {
                if source["task_id"] == current["id"] {
                    source["task_id"] = successor.clone();
                    writer.replace_row("pipeline_sources", index, source)?;
                }
            }
            Ok(())
        })
    }
}
