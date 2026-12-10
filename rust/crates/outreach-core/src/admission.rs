//! Queued admission policy. The host supplies capacity/credit/pool gates and
//! verified workflow observations; this module performs no I/O or Agent writes.
//! Active execution/recovery remains a separate coordinator responsibility.
use crate::{
    array,
    ingest::{Replay, unstarted},
    s, string,
    task_writes::{Edit, PIN_MISMATCH, WORKFLOW_CHANGED},
    truth,
    validation::require,
};
use outreach_canon::{Result, Value};
use outreach_model::TaskState;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub struct Binding {
    pub source: String,
    pub policy: Option<String>,
    pub workflow: String,
}
pub trait Workflows {
    /// Hash of the current checkout/overlay, independently of committed pins.
    fn current(&mut self, kind: &str) -> Result<String>;
    /// None means the original pinned source cannot be read.
    fn pinned(&mut self, request: &Value) -> Result<Option<String>>;
    /// Historical source-only digest, for Python's verified migration aliases.
    fn legacy(&mut self, kind: &str, source: &str) -> Result<Option<String>>;
    fn binding(&mut self, kind: &str) -> Result<Binding>;
}
pub trait Gates {
    /// Read-only capacity, owner, lane, credit and pool-slot admission checks.
    /// A refusal must precede every workflow read and every repin.
    fn slot(&mut self, row: &Value, rows: &[Value]) -> Result<bool>;
    /// Validate source, lineage and policy on the resulting immutable request.
    fn queued(&mut self, row: &Value, rows: &[Value]) -> Result<()>;
}

fn lane<'a>(row: &'a Value, config: &Value, correspondence: &BTreeSet<String>) -> &'a str {
    if row["kind"] == "research" && row["request"]["inputs"]["kind_tag"] == "triage" {
        "reply"
    } else if (row["state"] == "queued" && correspondence.contains(s(&row["id"])))
        || (row["state"] != "queued" && row["data"]["pool_lane"] == "correspondence")
    {
        "correspondence"
    } else if truth(&config["followup_lane"])
        && ["shortnote", "mathesis"].contains(&s(&row["kind"]))
        && truth(&row["request"]["inputs"]["owner_ids"])
    {
        "followup"
    } else {
        s(&row["kind"])
    }
}

/// Finish reviewed-note chains without moving other lanes' queued positions.
pub fn downstream_order(
    rows: &[Value],
    config: &Value,
    correspondence: &BTreeSet<String>,
) -> Vec<Value> {
    let chain = |row: &Value| {
        row["state"] == "queued"
            && ["firstcontact", "mathesis", "shortnote"].contains(&lane(
                row,
                config,
                correspondence,
            ))
    };
    // Only chain positions change hands; followup and every other lane keep
    // their existing positions. Stable partition preserves intra-class order.
    let mut queued: Vec<_> = rows.iter().filter(|row| chain(row)).cloned().collect();
    queued.sort_by_key(|row| row["kind"] == "shortnote");
    let mut queued = queued.into_iter();
    rows.iter()
        .map(|row| {
            if chain(row) {
                queued.next().expect("queued chain task")
            } else {
                row.clone()
            }
        })
        .collect()
}

/// Preserve Python's stable priorities, kind interleaving and deferred lanes.
/// Rows carry their SQLite arrival key (or their inherited repin key).
pub fn dispatch_order(
    rows: &[Value],
    config: &Value,
    correspondence: &BTreeSet<String>,
    deferred: &BTreeMap<String, usize>,
    quota_lanes: &BTreeSet<String>,
) -> Vec<Value> {
    let mut ordered = rows.to_vec();
    ordered.sort_by_key(|r| {
        (
            r["state"] == "queued",
            !truth(&r["request"]["inputs"]["automation_parent"]),
            !truth(&r["request"]["inputs"]["owner_ids"]),
            r["data"]
                .get("queue_order")
                .or_else(|| r.get("queue_order"))
                .or_else(|| r.get("_replay_queue_order"))
                .and_then(Value::as_i64)
                .unwrap_or(0),
        )
    });
    let mut queues: BTreeMap<String, VecDeque<Value>> = BTreeMap::new();
    let mut turns = VecDeque::new();
    for row in &ordered {
        let name = lane(row, config, correspondence);
        if row["state"] == "queued" && quota_lanes.contains(name) {
            if !queues.contains_key(name) {
                turns.push_back(name.to_owned());
            }
            queues
                .entry(name.into())
                .or_default()
                .push_back(row.clone());
        }
    }
    for row in &mut ordered {
        if row["state"] == "queued" && quota_lanes.contains(lane(row, config, correspondence)) {
            let name = turns.pop_front().expect("queued lane");
            let queue = queues.get_mut(&name).expect("lane queue");
            *row = queue.pop_front().expect("queued task");
            if !queue.is_empty() {
                turns.push_back(name);
            }
        }
    }
    if truth(&config["sandbox_pool"]["prioritize_correspondence_notes"]) {
        ordered.sort_by_key(|r| {
            (
                r["state"] == "queued",
                r["state"] == "queued" && lane(r, config, correspondence) != "reply",
                r["state"] == "queued" && lane(r, config, correspondence) != "correspondence",
                if r["state"] == "queued" {
                    deferred.get(s(&r["id"])).copied().unwrap_or(deferred.len())
                } else {
                    0
                },
            )
        });
    } else if !deferred.is_empty() {
        ordered.sort_by_key(|row| {
            (
                row["state"] == "queued",
                if row["state"] == "queued" {
                    deferred
                        .get(s(&row["id"]))
                        .copied()
                        .unwrap_or(deferred.len())
                } else {
                    0
                },
            )
        });
    }
    crate::engagements::queued_order_deferred(
        &downstream_order(&ordered, config, correspondence),
        deferred,
    )
}

/// Repair one admitted candidate in place. No per-pass repin allowance applies.
/// None refuses admission without rewriting a request whose binding is unknown.
pub fn prepare(
    replay: &mut Replay<'_>,
    row: &Value,
    workflows: &mut impl Workflows,
) -> Result<Option<Value>> {
    require(
        row["state"] == "queued" && unstarted(row),
        "Task is not unstarted queued work",
    )?;
    let kind = s(&row["kind"]);
    let current = workflows.current(kind)?;
    let pinned = workflows.pinned(&row["request"])?;
    let mut mismatch = pinned
        .as_ref()
        .is_some_and(|h| row["request"]["workflow_hash"] != *h);
    if mismatch
        && !truth(&row["request"]["policy_revision"])
        && row["data"]["workflow_binding"]["legacy_hash"] == row["request"]["workflow_hash"]
        && workflows
            .legacy(kind, s(&row["request"]["source_revision"]))
            .ok()
            .flatten()
            == Some(s(&row["request"]["workflow_hash"]).to_owned())
    {
        mismatch = false;
    }
    let stale = row["request"]["workflow_hash"] != current;
    let mut row = row.clone();
    if mismatch || stale || pinned.is_none() {
        let binding = workflows.binding(kind)?;
        if binding.workflow != current {
            return Ok(None);
        }
        if mismatch
            || stale
            || row["request"]["source_revision"] != binding.source
            || row["request"]
                .get("policy_revision")
                .and_then(Value::as_str)
                != binding.policy.as_deref()
        {
            row = replay.write_task(Edit::Repin {
                id: s(&row["id"]),
                expected: row["revision"].as_i64().unwrap_or(0),
                workflow: &binding.workflow,
                source: &binding.source,
                policy: binding.policy.as_deref(),
                reason: if mismatch || pinned.is_none() {
                    PIN_MISMATCH
                } else {
                    WORKFLOW_CHANGED
                },
            })?;
        } else {
            return Ok(None);
        }
    }
    require(
        workflows.pinned(&row["request"])? == Some(s(&row["request"]["workflow_hash"]).to_owned()),
        "Workflow hash does not match the pinned source revision; regenerate the request",
    )?;
    require(
        row["request"]["workflow_hash"] == workflows.current(kind)?,
        WORKFLOW_CHANGED,
    )?;
    Ok(Some(row))
}

/// Run the queued portion of a pass through claim. The returned requests are
/// ready for the host's persisted creation intent, never direct Agent writes.
pub fn admit(
    replay: &mut Replay<'_>,
    workflows: &mut impl Workflows,
    gates: &mut impl Gates,
    ignore: &BTreeSet<String>,
    deferred: &BTreeMap<String, usize>,
) -> Result<Vec<Value>> {
    let config = replay.environment.config.clone();
    if truth(&config["paused"]) {
        return Ok(vec![]);
    }
    let limit = config["max_active"].as_u64().unwrap_or(0) as usize;
    let mut correspondence = crate::lanes::linked(replay.rows("tasks"), replay.environment)?;
    let quotas = crate::lanes::summary(replay.rows("tasks"), replay.environment)?;
    let quota_lanes = quotas
        .as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    let mut rows = replay.rows("tasks").to_vec();
    let urgency = crate::engagements::task_keys(&rows, &replay.environment.tables, replay.now);
    for row in &mut rows {
        row["queue_order"] = replay.queue_order(row)?;
        row["engagement_urgency"] = crate::engagements::key_value(
            urgency
                .get(s(&row["id"]))
                .copied()
                .unwrap_or(crate::engagements::NEUTRAL),
        );
    }
    let ordered = dispatch_order(&rows, &config, &correspondence, deferred, &quota_lanes);
    let owners = |r: &Value| -> BTreeSet<String> {
        std::iter::once(&r["owner"])
            .chain(array(&r["request"]["inputs"]["owner_ids"]))
            .filter_map(Value::as_str)
            .filter(|v| !ignore.contains(*v))
            .map(str::to_owned)
            .collect()
    };
    let mut admitted = vec![];
    for original in ordered {
        let row = replay.task(&original["id"])?;
        if row["state"] != "queued" || !truth(&config["kinds"][s(&row["kind"])]) || !unstarted(&row)
        {
            continue;
        }
        let recovery = &row["data"]["recovery"];
        if recovery["status"] == "lookup-pending"
            || (recovery["status"] == "retry-scheduled"
                && recovery["next_at"].as_f64().is_some_and(|t| replay.now < t))
        {
            continue;
        }
        let active: Vec<_> = replay
            .rows("tasks")
            .iter()
            .filter(|r| {
                s(&r["state"])
                    .parse::<TaskState>()
                    .is_ok_and(TaskState::active)
            })
            .collect();
        if active.len() >= limit
            || active.iter().any(|r| !owners(r).is_disjoint(&owners(&row)))
            || !gates.slot(&row, replay.rows("tasks"))?
        {
            continue;
        }
        let Some(prepared) = prepare(replay, &row, workflows)? else {
            continue;
        };
        if correspondence.contains(s(&row["id"])) {
            correspondence.insert(s(&prepared["id"]).into());
        }
        if let Err(error) = gates.queued(&prepared, replay.rows("tasks")) {
            let mut data = prepared["data"].clone();
            data["reason"] = string(error.to_string());
            replay.update(&prepared, "held", data)?;
            continue;
        }
        let claimed = replay.write_task(Edit::Claim {
            id: s(&prepared["id"]),
            limit,
            ignore,
        })?;
        admitted.push(claimed["request"].clone());
    }
    Ok(admitted)
}
