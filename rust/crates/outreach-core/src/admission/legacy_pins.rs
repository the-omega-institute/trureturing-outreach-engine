//! One-way migration from single-repository short notes to split source pins.
use super::Workflows;
use crate::{ingest::Replay, s, task_writes::Edit, validation::keys};
use outreach_canon::{Result, Value};
use outreach_model::TaskState;

pub const SCHEMA: &str = "outreach.legacy-source-pin.v1";
pub const REASON: &str = "Rebound legacy shortnote source pin";
pub const RECOVERED: &str = "legacy_source_pin_recovered";
pub const LIMIT: usize = 8;
const MISSING_PATH: &str = "Source staging incomplete: missing required path";

pub(crate) fn candidate(row: &Value) -> bool {
    row["kind"] == "shortnote"
        && row["request"].get("policy_revision").is_none()
        && (row["state"] == "queued"
            || (row["state"] == "held"
                && s(&row["data"]["result"]["report"]).starts_with(MISSING_PATH)))
}

impl Replay<'_> {
    pub(crate) fn legacy_source_pin_status(&self, row: &Value) -> &'static str {
        let delivery = self.rows("items").iter().any(|i| i["id"] == row["id"])
            || self.rows("attempts").iter().any(|a| a["item"] == row["id"]);
        classify(row, self.rows("task_events"), delivery)
    }
}

/// Leave single-checkout installations on their original workflow path.
/// When a split checkout is available, never admit an unrepaired candidate.
pub(super) fn prepare(
    replay: &mut Replay<'_>,
    row: Value,
    workflows: &mut impl Workflows,
    repaired: &mut usize,
) -> Result<Option<Value>> {
    if !candidate(&row) || (row["state"] == "queued" && !crate::ingest::unstarted(&row)) {
        return Ok(Some(row));
    }
    let binding = match workflows.binding("shortnote") {
        Err(_) if crate::sandbox_pool::local_queued(&row, &replay.environment.config) => {
            return Ok(None);
        }
        binding => binding?,
    };
    let Some(policy) = binding.policy.as_deref() else {
        return Ok(Some(row));
    };
    if *repaired >= LIMIT || binding.workflow != workflows.current("shortnote")? {
        return Ok(None);
    }
    let status = replay.legacy_source_pin_status(&row);
    if !matches!(status, "eligible-queued" | "eligible-held") {
        return Ok(None);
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
    // Staging holds rejoin the queue on the next snapshot.
    Ok((row["state"] == "queued").then_some(successor))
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

/// Only the current staging hold may have Agent handles. A later requeue
/// that discarded the handles cannot turn previously executed work into a
/// fresh request. Compacted events still carry the state and revision.
pub fn classify(row: &Value, events: &[Value], delivery_evidence: bool) -> &'static str {
    let request = &row["request"];
    let data = &row["data"];
    let held = row["state"] == "held";
    if row["kind"] != "shortnote"
        || request["kind"] != "shortnote"
        || request["id"] != row["id"]
        || (!held && row["state"] != "queued")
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
    if data.get("review").is_some() && !(held && data["review"]["verdict"] == "HOLD")
        || data.get("review_history").is_some()
        || data["verdict"] == "PASS"
    {
        return "review";
    }
    if held {
        let result = &data["result"];
        let report = s(&result["report"]);
        if result["outcome"] != "hold"
            || !report.starts_with(MISSING_PATH)
            || data.get("reason").is_some_and(|r| r != report)
        {
            return "other-hold";
        }
        if !keys(
            result,
            &["outcome", "report", "packet", "artifacts"],
            &["schema_version", "task_id"],
        ) || !result["packet"].is_null()
            || !result["artifacts"].as_array().is_some_and(Vec::is_empty)
            || result.get("task_id").is_some_and(|id| *id != row["id"])
            || result.get("schema_version").is_some_and(|v| v != 1)
            || data.get("artifacts").is_some()
            || data.get("execution_history").is_some()
        {
            return "result-evidence";
        }
    } else if !crate::source_notes::preflight(row) {
        return "task-evidence";
    }
    let mut revision = 0;
    let mut state = "";
    for event in events.iter().filter(|e| e["id"] == row["id"]) {
        revision += 1;
        state = s(&event["state"]);
        let summary = &event["data"];
        let allowed = matches!(state, "queued" | "held")
            || (held && state.parse::<TaskState>().is_ok_and(TaskState::active));
        if event["revision"].as_u64() != Some(revision)
            || (revision == 1 && state != "queued")
            || !allowed
            || (!held && !crate::source_notes::preflight(event))
            || summary["verdict"] == "PASS"
            || summary["review"]["verdict"] == "PASS"
            || summary.get(RECOVERED).is_some()
            || delivery(summary)
        {
            return "task-history";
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
            (
                "report",
                string(format!("{MISSING_PATH} managed/config.example.json")),
            ),
        ])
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
            for state in array(&case["history"]) {
                replay.update(&row, s(state), object([]))?;
                row = replay.task(&request["id"])?;
            }
            let mut data = case.get("data").cloned().unwrap_or_else(|| object([]));
            if case["state"] == "held" {
                let mut result = staging();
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
            classify(&held, replay.rows("task_events"), false),
            "eligible-held"
        );
        assert_eq!(
            classify(&held, &replay.rows("task_events")[1..], false),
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
        assert_eq!(new["data"][RECOVERED], true);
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
