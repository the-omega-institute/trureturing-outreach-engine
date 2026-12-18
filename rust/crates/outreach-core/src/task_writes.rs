//! Tasks.add/update/repin/claim policy (managed/tasks.py:499-675). SQLite applies
//! the resulting model atomically; no second task policy lives in the adapter.
use crate::{
    admission::legacy_pins,
    array,
    ingest::{Replay, unstarted},
    object, s, string, truth,
    validation::{request, require},
};
use outreach_canon::{Result, Value, digest};
use std::collections::BTreeSet;

pub const WORKFLOW_CHANGED: &str = "Workflow changed; stage a new request revision";
pub const PIN_MISMATCH: &str = "Workflow hash does not match the pinned source revision";
pub(crate) const SOURCE_STAGING_UNAVAILABLE: &str = "Source staging unavailable:";
pub enum Edit<'a> {
    Add(&'a Value),
    Update {
        id: &'a str,
        expected: i64,
        state: &'a str,
        data: Value,
    },
    Repin {
        id: &'a str,
        expected: i64,
        workflow: &'a str,
        source: &'a str,
        policy: Option<&'a str>,
        reason: &'a str,
    },
    Claim {
        id: &'a str,
        limit: usize,
        ignore: &'a BTreeSet<String>,
    },
}
impl Replay<'_> {
    pub fn write_task(&mut self, edit: Edit<'_>) -> Result<Value> {
        self.write_task_after(edit, |_| Ok(()))
    }

    /// Keep a prerequisite ledger transition and the edit in one transaction.
    pub(crate) fn write_task_after(
        &mut self,
        edit: Edit<'_>,
        prepare: impl FnOnce(&mut Self) -> Result<()>,
    ) -> Result<Value> {
        self.transaction(|this| {
            prepare(this)?;
            let id = match edit {
                Edit::Add(value) => {
                    this.add_task(value)?;
                    s(&value["id"]).to_owned()
                }
                Edit::Update {
                    id,
                    expected,
                    state,
                    data,
                } => {
                    require(
                        state.parse::<outreach_model::TaskState>().is_ok(),
                        "Unknown task state",
                    )?;
                    require(data.is_object(), "Invalid task data: expected an object")?;
                    let old = this.task(&string(id))?;
                    require(
                        old["revision"].as_i64() == Some(expected),
                        "Stale task writer",
                    )?;
                    this.update(&old, state, data)?;
                    id.into()
                }
                Edit::Repin {
                    id,
                    expected,
                    workflow,
                    source,
                    policy,
                    reason,
                } => {
                    let old = this.task(&string(id))?;
                    require(
                        old["revision"].as_i64() == Some(expected),
                        "Stale task writer",
                    )?;
                    let identity_hold = identity_hold(&old);
                    let old_request = &old["request"];
                    let held_change =
                        old["state"] == "held" && old["data"]["reason"] == WORKFLOW_CHANGED;
                    let resumable = held_change
                        && this.workflow_inventory().decide(&old)
                            == crate::source_notes::workflow::Decision::Repin;
                    let legacy = reason == legacy_pins::REASON
                        && policy.is_some()
                        && matches!(
                            this.legacy_source_pin_status(&old),
                            "eligible-queued" | "eligible-held"
                        );
                    let staging = legacy && old["state"] == "held";
                    let mismatched = reason == PIN_MISMATCH
                        && (!held_change || resumable)
                        && ["queued", "held"].contains(&s(&old["state"]))
                        && (unstarted(&old) || identity_hold)
                        && (old_request["source_revision"] != source
                            || old_request["workflow_hash"] != workflow
                            || old_request.get("policy_revision").and_then(Value::as_str)
                                != policy);
                    let correspondence = ["reply", "research"].contains(&s(&old["kind"]));
                    let stale = reason == WORKFLOW_CHANGED
                        && unstarted(&old)
                        && ((old["state"] == "queued" && old_request["workflow_hash"] != workflow)
                            || resumable);
                    require(
                        mismatched || stale || legacy,
                        "Only workflow-stale or pin-mismatched work can be re-pinned",
                    )?;
                    let mut pin = object([
                        ("source_revision", string(source)),
                        ("workflow_hash", string(workflow)),
                    ]);
                    if let Some(policy) = policy {
                        pin["policy_revision"] = string(policy);
                    }
                    let mut identity = pin.clone();
                    identity["supersedes"] = string(id);
                    let successor_id = format!("{}-{}", s(&old["kind"]), &digest(&identity)?[..32]);
                    let mut successor = old_request.clone();
                    for (key, value) in pin.as_object().expect("pin object") {
                        successor[key] = value.clone();
                    }
                    successor["id"] = string(&successor_id);
                    if policy.is_none() {
                        successor
                            .as_object_mut()
                            .expect("request object")
                            .shift_remove("policy_revision");
                    }
                    request(&successor)?;
                    if legacy {
                        this.clear_state(&format!("legacy-pin-status:{id}"))?;
                        require(
                            !this.rows("tasks").iter().any(|r| r["id"] == successor_id),
                            "Legacy pin successor already exists",
                        )?;
                    }
                    this.add_task(&successor)?;
                    let queued = this.task(&string(&successor_id))?;
                    let mut queued_data = queued["data"].clone();
                    queued_data["queue_order"] = this.queue_order(&old)?;
                    if staging {
                        queued_data[legacy_pins::RECOVERED] = true.into();
                    }
                    this.update(&queued, s(&queued["state"]), queued_data)?;
                    if truth(&old["data"]["credit_waiting"]) {
                        let queued = this.task(&string(&successor_id))?;
                        if queued["state"] == "queued" && unstarted(&queued) {
                            let mut data = queued["data"].clone();
                            if let Some(fields) = old["data"].as_object() {
                                for (key, value) in fields {
                                    if key.starts_with("credit_")
                                        || ["capacity_retries", "transport_retries"]
                                            .contains(&key.as_str())
                                    {
                                        data[key] = value.clone();
                                    }
                                }
                            }
                            this.update(&queued, "queued", data)?;
                        }
                    }
                    if old["state"] == "held"
                        && !staging
                        && !identity_hold
                        && old["data"]["reason"] != WORKFLOW_CHANGED
                    {
                        let queued = this.task(&string(&successor_id))?;
                        let mut data = old["data"].clone();
                        for (key, value) in queued["data"].as_object().expect("task data") {
                            data[key] = value.clone();
                        }
                        this.update(&queued, "held", data)?;
                    }
                    let mut data = if staging
                        || identity_hold
                        || (correspondence && truth(&old["data"]["execution_history"]))
                    {
                        old["data"].clone()
                    } else {
                        object([])
                    };
                    data["reason"] = string(reason);
                    data["successor"] = string(&successor_id);
                    if staging {
                        data[legacy_pins::RECOVERED] = true.into();
                    }
                    this.update(&old, "superseded", data)?;
                    for (index, mut row) in this
                        .rows("pipeline_sources")
                        .to_vec()
                        .into_iter()
                        .enumerate()
                    {
                        if row["task_id"] == id {
                            row["task_id"] = string(&successor_id);
                            this.replace_row("pipeline_sources", index, row)?;
                        }
                    }
                    let uplift = crate::gates::uplift_purpose(s(
                        &old_request["inputs"]["automation_parent"]["purpose"],
                    ));
                    for parent in this.rows("tasks").to_vec() {
                        if parent["data"]["continuation_id"] == id
                            && (!uplift
                                || matches!(s(&parent["state"]), "round-complete" | "revising"))
                        {
                            let mut data = parent["data"].clone();
                            data["continuation_id"] = string(&successor_id);
                            this.update(&parent, "revising", data)?;
                        }
                    }
                    successor_id
                }
                Edit::Claim { id, limit, ignore } => {
                    let row = this.task(&string(id))?;
                    require(row["state"] == "queued", "Task is not queued")?;
                    require(
                        !crate::sandbox_pool::local_queued(&row, &this.environment.config),
                        "Local task kind cannot be claimed for CMA",
                    )?;
                    let active: Vec<_> = this
                        .rows("tasks")
                        .iter()
                        .filter(|r| {
                            s(&r["state"])
                                .parse::<outreach_model::TaskState>()
                                .is_ok_and(|v| v.active())
                        })
                        .collect();
                    require(active.len() < limit, "CMA concurrency limit reached")?;
                    let owners = |r: &Value| -> BTreeSet<String> {
                        std::iter::once(&r["owner"])
                            .chain(array(&r["request"]["inputs"]["owner_ids"]))
                            .filter_map(Value::as_str)
                            .filter(|v| !ignore.contains(*v))
                            .map(str::to_owned)
                            .collect()
                    };
                    require(
                        !active.iter().any(|r| !owners(r).is_disjoint(&owners(&row))),
                        "This scholar/thread already has active work",
                    )?;
                    // Claim retains task data but its event is deliberately empty.
                    let start = this.rows("task_events").len();
                    this.update(&row, "provisioning", row["data"].clone())?;
                    let mut event = this.rows("task_events")[start].clone();
                    event["data"] = object([]);
                    this.replace_row("task_events", start, event)?;
                    id.into()
                }
            };
            this.task(&string(id))
        })
    }
    /// Supplied SQLite arrival keys take precedence over a replay's contiguous
    /// synthetic arrival order. Repins always retain their first ancestor's key.
    fn saved_order(row: &Value) -> Option<&Value> {
        row["data"]
            .get("queue_order")
            .or_else(|| row.get("_replay_queue_order"))
            .or_else(|| row.get("queue_order"))
    }
    pub(crate) fn arrival_key(row: &Value, index: usize) -> i64 {
        Self::saved_order(row)
            .and_then(Value::as_i64)
            .unwrap_or((index + 1) as i64)
    }
    pub fn queue_order(&self, row: &Value) -> Result<Value> {
        if let Some(key) = Self::saved_order(row) {
            return Ok(key.clone());
        }
        let index = self
            .rows("tasks")
            .iter()
            .position(|r| r["id"] == row["id"])
            .ok_or_else(|| outreach_canon::Error::new("Unknown task"))?;
        Ok((index + 1).into())
    }
}
pub(crate) fn preflight_reason(row: &Value) -> Option<&str> {
    if row["state"] != "held"
        || [
            "review",
            "delivery_attempt",
            "sent_receipt",
            "draft_receipt",
        ]
        .iter()
        .any(|k| row["data"].get(k).is_some())
    {
        return None;
    }
    let result = &row["data"]["result"];
    let reason = if unstarted(row) {
        &row["data"]["reason"]
    } else if result.is_object()
        && result["outcome"] == "hold"
        && result["packet"].is_null()
        && result["artifacts"] == Value::Array(vec![])
    {
        &result["report"]
    } else {
        return None;
    };
    reason.as_str()
}

pub(crate) fn identity_hold(row: &Value) -> bool {
    preflight_reason(row).is_some_and(|r| {
        crate::casefold(
            r.split([':', '.'])
                .next()
                .unwrap_or("")
                .trim_matches(crate::text::whitespace)
                .replace('-', " ")
                .as_str(),
        ) == "policy identity mismatch"
    })
}

pub(crate) fn source_staging_hold(row: &Value) -> bool {
    row["data"]["result"]["outcome"] == "hold"
        && preflight_reason(row).is_some_and(|r| r.starts_with(SOURCE_STAGING_UNAVAILABLE))
}

pub(crate) fn source_staging_retry(row: &Value, now: f64) -> Option<u64> {
    if !source_staging_hold(row) {
        return None;
    }
    let data = &row["data"];
    // Operator requeues archive the entire prior payload, including this counter.
    let mut attempts = 0;
    for execution in std::iter::once(data).chain(array(&data["execution_history"])) {
        if let Some(value) = execution.get("source_staging_retries") {
            attempts = attempts.max(value.as_u64()?);
        }
    }
    let held_at = data
        .get("source_staging_held_at")
        .unwrap_or(&row["updated"])
        .as_f64()?;
    (attempts < 3 && now >= held_at + 30. * 60.).then(|| attempts + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repin_preserves_unrelated_holds_and_supersessions() -> Result<()> {
        let cases = outreach_canon::parse(include_str!("../../../parity/uplift_repin.json"))?;
        let env = crate::Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(string("b".repeat(64))),
        };
        for case in array(&cases) {
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
            replay.restore()?;
            let mut request = object([
                ("schema_version", 1.into()),
                ("id", string("parent")),
                ("kind", string("shortnote")),
                ("owner", string("fixture")),
                ("source_revision", string("a".repeat(40))),
                ("workflow_hash", string("a".repeat(64))),
                ("inputs", object([])),
            ]);
            let parent = replay.write_task(Edit::Add(&request))?;
            let data = object([("continuation_id", string("child"))]);
            replay.update(&parent, "round-complete", data.clone())?;
            request["id"] = string("child");
            request["inputs"]["automation_parent"] = object([
                ("purpose", case["purpose"].clone()),
                ("task_id", parent["id"].clone()),
                ("result_hash", string("a".repeat(64))),
            ]);
            replay.write_task(Edit::Add(&request))?;
            if case["state"] != "round-complete" {
                replay.update(&replay.task(&parent["id"])?, s(&case["state"]), data)?;
            }
            let before = replay.task(&parent["id"])?;
            let successor = replay.write_task(Edit::Repin {
                id: "child",
                expected: 1,
                source: &"b".repeat(40),
                workflow: &"b".repeat(64),
                policy: None,
                reason: WORKFLOW_CHANGED,
            })?;
            let after = replay.task(&parent["id"])?;
            if case["register"] == true {
                assert_eq!(after["state"], "revising", "{case:?}");
                assert_eq!(
                    after["data"]["continuation_id"], successor["id"],
                    "{case:?}"
                );
            } else {
                assert_eq!(after, before, "{case:?}");
            }
        }
        Ok(())
    }

    #[test]
    fn only_unavailable_staging_restarts_after_cooldown() {
        let mut row = outreach_canon::parse(
            r#"{"state":"held","updated":0,"data":{"result":{
                "outcome":"hold","packet":null,"artifacts":[],
                "report":"Source staging unavailable: HTTP 429"}}}"#,
        )
        .unwrap();
        assert!(source_staging_hold(&row));
        assert_eq!(source_staging_retry(&row, 1799.), None);
        assert_eq!(source_staging_retry(&row, 1800.), Some(1));

        row["data"]["result"]["report"] = string("Source staging incomplete: truncated tree");
        assert!(!source_staging_hold(&row));
        assert_eq!(source_staging_retry(&row, 3600.), None);
    }
}
