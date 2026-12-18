//! One-way migration from single-repository short notes to split source pins.
use super::Workflows;
use crate::{
    gates::UPLIFT_HOLD,
    ingest::Replay,
    object, s, string,
    task_writes::{Edit, PIN_MISMATCH, WORKFLOW_CHANGED},
    validation::keys,
};
use outreach_canon::{Result, Value};
use outreach_model::TaskState;

pub const SCHEMA: &str = "outreach.legacy-source-pin.v3";
pub const PREDICATE_VERSION: u64 = 1;
pub const REASON: &str = "Rebound legacy shortnote source pin";
pub const RECOVERED: &str = "legacy_source_pin_recovered";
pub const LIMIT: usize = 8;
const STAGING_REPORT: &str =
    "Source staging incomplete: missing required path managed/config.example.json";

fn staging_report(data: &Value) -> bool {
    let report = s(&data["result"]["report"]);
    // Only the local executor appends an explanation. Require a sentence
    // boundary so a different path such as config.example.json.bak never matches.
    report == STAGING_REPORT
        || (data["executor"] == "local-codex"
            && report
                .strip_prefix(STAGING_REPORT)
                .and_then(|rest| rest.strip_prefix('.'))
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace)))
}

pub(crate) fn candidate(row: &Value) -> bool {
    row["kind"] == "shortnote"
        && row["request"].get("policy_revision").is_none()
        && (matches!(s(&row["state"]), "queued" | "credit-wait")
            || (row["state"] == "held" && staging_report(&row["data"])))
}

impl Replay<'_> {
    pub(super) fn prune_legacy_pin_status(&mut self) -> Result<()> {
        let mut stale = vec![];
        for entry in self.rows("pipeline_state") {
            let key = s(&entry["key"]);
            if let Some(id) = key.strip_prefix("legacy-pin-status:")
                && !self.rows("tasks").iter().any(|row| {
                    row["id"] == id
                        && row["kind"] == "shortnote"
                        && row["request"].get("policy_revision").is_none()
                        && matches!(s(&row["state"]), "queued" | "credit-wait" | "held")
                })
            {
                stale.push(key.to_owned());
            }
        }
        for key in stale {
            self.clear_state(&key)?;
        }
        Ok(())
    }

    fn legacy_delivery(&self, id: &Value) -> bool {
        self.rows("items").iter().any(|i| i["id"] == *id)
            || self.rows("attempts").iter().any(|a| a["item"] == *id)
    }

    fn legacy_successors(&self, row: &Value) -> Value {
        let mut successors = object([]);
        for event in self
            .rows("task_events")
            .iter()
            .filter(|e| e["id"] == row["id"] && e["state"] == "superseded")
        {
            let id = &event["data"]["successor"];
            if s(id).is_empty() || successors.get(s(id)).is_some() {
                continue;
            }
            let task = self.rows("tasks").iter().find(|r| r["id"] == *id);
            let linked = self
                .rows("pipeline_sources")
                .iter()
                .any(|r| r["task_id"] == *id);
            let events = self
                .rows("task_events")
                .iter()
                .filter(|e| e["id"] == *id)
                .map(|e| object([("state", e["state"].clone()), ("data", e["data"].clone())]))
                .collect();
            successors[s(id)] = object([
                ("state", task.map_or(Value::Null, |r| r["state"].clone())),
                ("data", task.map_or(Value::Null, |r| r["data"].clone())),
                ("events", Value::Array(events)),
                ("linked", linked.into()),
                ("delivery_evidence", self.legacy_delivery(id).into()),
            ]);
        }
        successors
    }

    pub(crate) fn legacy_source_pin_status(&self, row: &Value) -> &'static str {
        classify(
            row,
            self.rows("task_events"),
            self.legacy_delivery(&row["id"]),
            &self.legacy_successors(row),
        )
    }

    // Mirror the adapter's fingerprint for unchanged refusals and deferrals.
    // The transaction that writes a successor always classifies the live row.
    fn remember_legacy_status(&mut self, row: &Value, status: &str) -> Result<()> {
        let task = object(
            ["id", "kind", "state", "revision", "request", "data"]
                .map(|key| (key, row[key].clone())),
        );
        let events = self
            .rows("task_events")
            .iter()
            .filter(|e| e["id"] == row["id"])
            .map(|e| object(["id", "state", "revision", "data"].map(|key| (key, e[key].clone()))))
            .collect();
        let hash = outreach_canon::digest(&object([
            ("schema", string(SCHEMA)),
            ("predicate_version", PREDICATE_VERSION.into()),
            ("task", task),
            ("events", Value::Array(events)),
            ("delivery_evidence", self.legacy_delivery(&row["id"]).into()),
            ("successors", self.legacy_successors(row)),
        ]))?;
        let key = format!("legacy-pin-status:{}", s(&row["id"]));
        let record = object([("hash", string(hash)), ("status", string(status))]);
        if self.state(&key) != record {
            self.set_state(&key, record)?;
        }
        Ok(())
    }
}

/// Only a repairable request can wait for the migration budget or binding.
pub(super) fn prepare(
    replay: &mut Replay<'_>,
    row: Value,
    workflows: &mut impl Workflows,
    repaired: &mut usize,
    mut skipped: impl FnMut(&Value, &str),
) -> Result<Option<Value>> {
    if !candidate(&row)
        || workflows.single_checkout()
        || (row["state"] != "held" && !crate::ingest::unstarted(&row))
    {
        return Ok(Some(row));
    }
    let status = replay.legacy_source_pin_status(&row);
    if !matches!(
        status,
        "eligible-queued" | "eligible-held" | "task-history" | "successor-live"
    ) {
        replay.remember_legacy_status(&row, status)?;
        skipped(&row, &format!("legacy-pin-{status}"));
        return Ok(Some(row));
    }
    let mut park = |reason| {
        replay.remember_legacy_status(&row, status)?;
        skipped(&row, reason);
        let mut block = replay.state("credit_block");
        if block["probe_task"] == row["id"] {
            block["probe_task"] = Value::Null;
            replay.set_state("credit_block", block)?;
        }
        Ok(None)
    };
    if matches!(status, "task-history" | "successor-live") {
        return park(&format!("legacy-pin-{status}"));
    }
    if *repaired >= LIMIT {
        return park("legacy-pin-limit");
    }
    let Ok(binding) = workflows.binding("shortnote") else {
        return park("legacy-pin-workflow-binding");
    };
    let Some(policy) = binding.policy.as_deref() else {
        return Ok(Some(row));
    };
    if workflows.current("shortnote").ok().as_ref() != Some(&binding.workflow) {
        return park("legacy-pin-workflow-binding");
    }
    let successor = replay.write_task(Edit::Repin {
        id: s(&row["id"]),
        expected: row["revision"].as_i64().unwrap_or(0),
        source: &binding.source,
        policy: Some(policy),
        workflow: &binding.workflow,
        reason: REASON,
    })?;
    *repaired += 1;
    let mut block = replay.state("credit_block");
    if block["probe_task"] == row["id"] {
        block["probe_task"] = successor["id"].clone();
        replay.set_state("credit_block", block)?;
    }
    // Recoveries rejoin the queue on the next snapshot.
    Ok((row["state"] == "queued").then_some(successor))
}

// Only a credit wait with no execution evidence may return to the queue
// through pin repair. Active CMA continuations retain their original handles.
fn preflight(row: &Value) -> bool {
    crate::source_notes::preflight(row)
        || (row["state"] == "credit-wait"
            && row["data"].as_object().is_some_and(|data| {
                data.keys().all(|k| {
                    matches!(
                        k.as_str(),
                        "reason"
                            | "queue_order"
                            | "workflow_binding"
                            | "credit_waiting"
                            | "credit_wait_since"
                    )
                })
            }))
}

fn delivery(data: &Value) -> bool {
    data.as_object().is_some_and(|fields| {
        fields.keys().any(|key| {
            key.starts_with("delivery")
                || key.ends_with("_receipt")
                || key.ends_with("_delivery")
                || key.starts_with("publication")
                || matches!(
                    key.as_str(),
                    "handoff"
                        | "sent"
                        | "packet"
                        | "packet_override"
                        | "send_intent"
                        | "note_chain"
                        | "published"
                        | "zenodo"
                )
        })
    })
}

fn reviewed(data: &Value) -> bool {
    ["review", "review_history", "verdict"]
        .iter()
        .any(|key| data.get(*key).is_some())
}

// A missing lookup is not proof that the successor is absent. The adapter
// records an explicit null state for an absent task.
fn successor_retired(successor: &Value) -> bool {
    if successor["linked"] != false || successor["delivery_evidence"] != false {
        return false;
    }
    if successor["state"] == "superseded" {
        return true;
    }
    if successor.get("state").is_some_and(Value::is_null) {
        return true;
    }
    // Failed is the only terminal short-note state that can be empty.
    // A prior held event may conceal output lost from the current row.
    let empty = |data: &Value| {
        data.as_object().is_some_and(|fields| {
            fields
                .keys()
                .all(|k| matches!(k.as_str(), "reason" | "queue_order" | "workflow_binding"))
        })
    };
    successor["state"] == "failed"
        && empty(&successor["data"])
        && successor["events"].as_array().is_some_and(|events| {
            events.iter().all(|e| {
                matches!(s(&e["state"]), "queued" | "provisioning" | "failed") && empty(&e["data"])
            })
        })
}

/// A local staging hold can follow an abandoned CMA attempt. A clean
/// provisioning claim alone can also return to the queue before execution.
pub fn classify(
    row: &Value,
    events: &[Value],
    delivery_evidence: bool,
    successors: &Value,
) -> &'static str {
    let request = &row["request"];
    let data = &row["data"];
    let held = row["state"] == "held";
    if row["kind"] != "shortnote"
        || request["kind"] != "shortnote"
        || request["id"] != row["id"]
        || (!held && !matches!(s(&row["state"]), "queued" | "credit-wait"))
    {
        return "out-of-scope";
    }
    if request.get("policy_revision").is_some() {
        return "split-binding";
    }
    if data.get(RECOVERED).is_some() {
        return "already-recovered";
    }
    if delivery_evidence || delivery(data) {
        return "delivery-evidence";
    }
    if reviewed(data) {
        return if held && staging_report(data) {
            "review-staging"
        } else {
            "review"
        };
    }
    if held {
        let result = &data["result"];
        let report = s(&result["report"]);
        if result["outcome"] != "hold"
            || !staging_report(data)
            || data.get("reason").is_some_and(|r| r != report)
        {
            return "other-hold";
        }
        if !keys(
            result,
            &["outcome", "report", "packet", "artifacts"],
            &["schema_version", "task_id", "headline", "self_audit"],
        ) || !result["packet"].is_null()
            || !result["artifacts"].as_array().is_some_and(Vec::is_empty)
            || result.get("task_id").is_some_and(|id| *id != row["id"])
            || result.get("schema_version").is_some_and(|v| v != 1)
            || result.get("headline").is_some_and(|v| !v.is_string())
            || result.get("self_audit").is_some_and(|v| !v.is_array())
            || data.get("artifacts").is_some()
            || data.get("execution_history").is_some()
        {
            return "result-evidence";
        }
    } else if !preflight(row) {
        return "task-evidence";
    }
    let local = held && data["executor"] == "local-codex";
    let mut revision = 0;
    let mut state = "";
    for event in events.iter().filter(|e| e["id"] == row["id"]) {
        revision += 1;
        let previous = state;
        state = s(&event["state"]);
        let summary = &event["data"];
        let claim = row["state"] == "queued"
            && state == "provisioning"
            && summary.as_object().is_some_and(|m| m.is_empty());
        // Event summaries omit packets and results. Only a known gate
        // reached before execution can explain a non-final hold.
        let earlier_hold = state == "held" && row["revision"].as_u64() != Some(revision);
        if earlier_hold
            && (previous != "queued"
                || !matches!(
                    s(&summary["reason"]),
                    UPLIFT_HOLD | WORKFLOW_CHANGED | PIN_MISMATCH
                ))
        {
            return "task-history";
        }
        let allowed = matches!(state, "queued" | "held")
            || (row["state"] == "credit-wait" && state == "credit-wait")
            || (local && state == "superseded" && previous == "queued")
            || (held && state.parse::<TaskState>().is_ok_and(TaskState::active));
        // A historical supersession must have been undone. The local
        // executor writes its hold directly from queued, never from CMA.
        if event["revision"].as_u64() != Some(revision)
            || (revision == 1 && state != "queued")
            || (!allowed && !claim)
            || (previous == "superseded" && state != "queued")
            || (local && state == "held" && previous != "queued")
            || (!held && !claim && !preflight(event))
            || reviewed(summary)
            || summary.get("result").is_some()
            || summary.get("artifacts").is_some()
            || summary.get(RECOVERED).is_some()
            || delivery(summary)
        {
            return "task-history";
        }
        if state == "superseded" {
            let id = s(&summary["successor"]);
            if id.is_empty() {
                return "task-history";
            }
            if !successor_retired(&successors[id]) {
                return "successor-live";
            }
        }
    }
    if row["revision"].as_u64() != Some(revision) || row["state"] != state {
        return "task-history";
    }
    if held {
        "eligible-held"
    } else {
        "eligible-queued"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Environment, array, object, string};
    use outreach_canon::parse;

    fn request() -> Value {
        object([
            ("schema_version", 1.into()),
            ("id", string("synthetic-note")),
            ("owner", string("synthetic-owner")),
            ("kind", string("shortnote")),
            ("workflow_hash", string("d".repeat(64))),
            ("source_revision", string("a".repeat(40))),
            ("inputs", object([])),
        ])
    }

    fn staging() -> Value {
        object([
            ("outcome", string("hold")),
            ("packet", Value::Null),
            ("artifacts", Value::Array(vec![])),
            ("report", string(STAGING_REPORT)),
        ])
    }

    #[test]
    fn transient_failures_release_the_probe_and_leave_other_work_admissible() -> Result<()> {
        use crate::admission::{Binding, Gates, admit};
        use outreach_canon::Error;
        struct Pins(&'static str);
        impl Workflows for Pins {
            fn current(&mut self, kind: &str) -> Result<String> {
                if kind == "shortnote" && self.0 == "current" {
                    return Err(Error::new("synthetic current error"));
                }
                Ok("d".repeat(64))
            }
            fn pinned(&mut self, _: &Value) -> Result<Option<String>> {
                Ok(Some("d".repeat(64)))
            }
            fn legacy(&mut self, _: &str, _: &str) -> Result<Option<String>> {
                unreachable!()
            }
            fn binding(&mut self, _: &str) -> Result<Binding> {
                match self.0 {
                    "limit" => panic!("binding read after cap"),
                    "binding" => Err(Error::new("synthetic binding error")),
                    _ => Ok(Binding {
                        source: "b".repeat(40),
                        policy: Some("c".repeat(40)),
                        workflow: "d".repeat(64),
                    }),
                }
            }
        }
        #[derive(Default)]
        struct Slots(Vec<String>);
        impl Gates for Slots {
            fn skipped(&mut self, _: &Value, reason: &str) {
                self.0.push(reason.to_owned());
            }
            fn slot(&mut self, _: &Value, _: &[Value]) -> Result<bool> {
                Ok(true)
            }
            fn queued(&mut self, _: &Value, _: &[Value]) -> Result<()> {
                Ok(())
            }
        }
        let env = Environment {
            config: parse(r#"{"kinds":{"shortnote":true,"research":true},"max_active":2}"#)?,
            tables: object([]),
            workflow: &|_| Ok(string("d".repeat(64))),
        };
        for error in ["binding", "current", "limit"] {
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
            replay.restore()?;
            let row = replay.write_task(Edit::Add(&request()))?;
            let mut other = request();
            other["id"] = string("synthetic-research");
            other["kind"] = string("research");
            replay.write_task(Edit::Add(&other))?;
            replay.set_state("credit_block", object([("probe_task", row["id"].clone())]))?;
            let mut slots = Slots::default();
            let mut pins = Pins(error);
            if error == "limit" {
                let mut repaired = LIMIT;
                assert!(
                    prepare(
                        &mut replay,
                        row.clone(),
                        &mut pins,
                        &mut repaired,
                        |r, reason| slots.skipped(r, reason)
                    )?
                    .is_none()
                );
                assert_eq!(slots.0, ["legacy-pin-limit"]);
            } else {
                let claims = admit(
                    &mut replay,
                    &mut pins,
                    &mut slots,
                    &Default::default(),
                    &Default::default(),
                )?;
                assert_eq!(claims, [other]);
                assert_eq!(slots.0, ["legacy-pin-workflow-binding"]);
            }
            assert_eq!(replay.task(&row["id"])?, row);
            assert!(replay.state("credit_block")["probe_task"].is_null());
        }
        Ok(())
    }

    #[test]
    fn shared_legacy_source_pin_cases() -> Result<()> {
        let cases = parse(include_str!("../../../../parity/legacy_source_pins.json"))?;
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(string("d".repeat(64))),
        };
        for case in array(&cases) {
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
            replay.restore()?;
            let mut request = request();
            if let Some(kind) = case.get("kind") {
                request["kind"] = kind.clone();
            }
            if case["split"] == true {
                request["policy_revision"] = string("e".repeat(40));
            }
            let mut row = replay.write_task(Edit::Add(&request))?;
            if let Some(id) = case.get("live_successor") {
                let mut live = request.clone();
                live["id"] = id.clone();
                live["policy_revision"] = string("c".repeat(40));
                replay.write_task(Edit::Add(&live))?;
            }
            for event in array(&case["history"]) {
                let state = event.get("state").unwrap_or(event);
                let data = event.get("data").cloned().unwrap_or_else(|| object([]));
                replay.update(&row, s(state), data)?;
                row = replay.task(&request["id"])?;
            }
            let mut data = case.get("data").cloned().unwrap_or_else(|| object([]));
            if case["state"] == "held" {
                let mut result = staging();
                result["task_id"] = row["id"].clone();
                result["schema_version"] = 1.into();
                if let Some(fields) = case["result"].as_object() {
                    for (key, value) in fields {
                        result[key] = value.clone();
                    }
                }
                data["result"] = result;
            }
            if data != object([]) {
                replay.update(&row, s(&case["state"]), data)?;
                row = replay.task(&request["id"])?;
            }
            if case["attempted"] == true {
                replay.tables["attempts"] = object([(
                    "rows",
                    Value::Array(vec![object([("item", row["id"].clone())])]),
                )]);
            }
            if case["item"] == true {
                replay.tables["items"] = object([(
                    "rows",
                    Value::Array(vec![object([("id", row["id"].clone())])]),
                )]);
            }
            let status = replay.legacy_source_pin_status(&row);
            assert_eq!(status, s(&case["expect"]), "{}", s(&case["name"]));
        }
        Ok(())
    }

    #[test]
    fn writer_rechecks_attempt_and_marks_one_time_recovery() -> Result<()> {
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(string("d".repeat(64))),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore()?;
        let request = request();
        let original = replay.write_task(Edit::Add(&request))?;
        let data = object([
            ("result", staging()),
            ("agent_id", string("synthetic-agent")),
        ]);
        replay.update(&original, "held", data)?;
        let held = replay.task(&request["id"])?;
        let source = "b".repeat(40);
        let policy = "c".repeat(40);
        let workflow = "d".repeat(64);
        let edit = || Edit::Repin {
            id: s(&request["id"]),
            expected: 2,
            workflow: &workflow,
            source: &source,
            policy: Some(&policy),
            reason: REASON,
        };
        assert_eq!(
            classify(&held, replay.rows("task_events"), false, &object([])),
            "eligible-held"
        );
        assert_eq!(
            classify(&held, &replay.rows("task_events")[1..], false, &object([])),
            "task-history"
        );
        let attempt = object([("item", request["id"].clone())]);
        let other = object([("item", string("synthetic-other"))]);
        replay.tables["attempts"] = object([("rows", Value::Array(vec![other.clone()]))]);
        assert!(
            replay
                .write_task_after(edit(), |writer| {
                    writer.replace_row("attempts", 0, attempt)
                })
                .is_err()
        );
        assert_eq!(replay.task(&request["id"])?, held);
        assert_eq!(replay.rows("attempts"), [other]);
        let new = replay.write_task(edit())?;
        assert_eq!(new["state"], "queued");
        assert!(new["data"].get(RECOVERED).is_none());
        assert!(crate::source_notes::preflight(&new));
        assert!(new["data"].get("agent_id").is_none());
        let old = replay.task(&request["id"])?;
        assert_eq!(old["data"][RECOVERED], true);
        assert_eq!(old["data"]["result"], staging());
        assert_eq!(old["data"]["agent_id"], "synthetic-agent");
        assert!(replay.write_task(edit()).is_err());
        assert_eq!(replay.rows("tasks").len(), 2);
        Ok(())
    }
}
