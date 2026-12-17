//! Queued admission policy. The host supplies capacity/credit/pool gates and
//! verified workflow observations; this module performs no I/O or Agent writes.
//! Active execution/recovery remains a separate coordinator responsibility.
use crate::{
    array,
    ingest::{Replay, unstarted},
    s,
    sandbox_pool::local_queued,
    string,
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
    /// Unbounded for offline callers without a tick clock.
    fn remaining_seconds(&mut self) -> Option<f64> {
        None
    }
    fn skipped(&mut self, _row: &Value, _reason: &str) {}
    /// Read-only capacity, owner, lane, credit and pool-slot admission checks.
    /// A refusal must precede every workflow read and every repin.
    fn slot(&mut self, row: &Value, rows: &[Value]) -> Result<bool>;
    /// Validate source, lineage and policy on the resulting immutable request.
    fn queued(&mut self, row: &Value, rows: &[Value]) -> Result<()>;
}

/// A definitive creation refusal can leave an unstarted task holding the
/// single billing probe. Keep the block and every uncertain execution intent.
pub(crate) fn local_probe(block: &Value, row: &Value, config: &Value) -> Option<Value> {
    if truth(&block["probe_task"])
        && block["probe_task"] == row["id"]
        && local_queued(row, config)
        && unstarted(row)
    {
        let mut released = block.clone();
        released["probe_task"] = Value::Null;
        Some(released)
    } else {
        None
    }
}

pub(crate) fn reconcile_local_probe(replay: &mut Replay<'_>) -> Result<()> {
    let config = &replay.environment.config;
    if config["sandbox_pool"].get("local_kinds").is_none() {
        return Ok(());
    }
    crate::lanes::validate(config)?;
    let block = replay.state("credit_block");
    if truth(&block["probe_task"])
        && let Some(row) = replay
            .rows("tasks")
            .iter()
            .find(|r| r["id"] == block["probe_task"])
        && let Some(released) = local_probe(&block, row, config)
    {
        replay.set_state("credit_block", released)?;
    }
    Ok(())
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

/// Return positions only. Each group keeps the complete prior queue order.
/// Resume groups in the order they ran out of time, including one-slot ticks.
pub fn group_turns<'a>(groups: impl Iterator<Item = (&'a str, Option<u64>)>) -> Vec<usize> {
    let mut queues: BTreeMap<&str, VecDeque<usize>> = BTreeMap::new();
    let mut first = BTreeMap::new();
    let mut order = Vec::with_capacity(groups.size_hint().0);
    for (index, (name, saved)) in groups.enumerate() {
        queues.entry(name).or_default().push_back(index);
        let rank = (saved.unwrap_or(u64::MAX), index);
        first
            .entry(name)
            .and_modify(|r| *r = rank.min(*r))
            .or_insert(rank);
    }
    let mut turns: VecDeque<_> = queues.keys().copied().collect();
    turns.make_contiguous().sort_by_key(|name| first[name]);
    while let Some(name) = turns.pop_front() {
        let queue = queues.get_mut(name).expect("group queue");
        order.push(queue.pop_front().expect("queued position"));
        if !queue.is_empty() {
            turns.push_back(name);
        }
    }
    order
}

pub(crate) fn rotate_groups(
    rows: &mut [Value],
    config: &Value,
    correspondence: &BTreeSet<String>,
    deferred: &BTreeMap<String, usize>,
) {
    let groups = array(&config["sandbox_pool"]["groups"]);
    if groups.len() < 2 {
        return;
    }
    let mut kinds = BTreeMap::new();
    for group in groups {
        for kind in array(&group["kinds"]) {
            kinds.insert(s(kind), s(&group["name"]));
        }
    }
    let mut positions = Vec::new();
    let mut keys = Vec::new();
    for (index, row) in rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r["state"] == "queued" && !local_queued(r, config))
    {
        let id = s(&row["id"]);
        let kind = crate::sandbox_pool::queued_kind(row, correspondence.contains(id));
        if let Some(&group) = kinds.get(kind) {
            positions.push(index);
            keys.push((group, deferred.get(id).map(|&index| index as u64)));
        }
    }
    let mut queued: Vec<_> = positions.iter().map(|&i| rows[i].take()).collect();
    for (index, source) in positions.into_iter().zip(group_turns(keys.into_iter())) {
        rows[index] = queued[source].take();
    }
}

#[test]
fn saved_group_resumes_first_and_empty_groups_drop_out() {
    let groups = [
        ("mail", None),
        ("mail", Some(1)),
        ("mail", None),
        ("notes", Some(0)),
        ("notes", None),
        ("other", None),
    ];
    assert_eq!(group_turns(groups.into_iter()), [3, 0, 5, 4, 1, 2]);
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
    let mut ordered = priority_order(rows, config, correspondence, deferred, quota_lanes);
    rotate_groups(&mut ordered, config, correspondence, deferred);
    ordered
}

pub(crate) fn priority_order(
    rows: &[Value],
    config: &Value,
    correspondence: &BTreeSet<String>,
    deferred: &BTreeMap<String, usize>,
    quota_lanes: &BTreeSet<String>,
) -> Vec<Value> {
    let mut ordered: Vec<_> = rows
        .iter()
        .filter(|row| !local_queued(row, config))
        .cloned()
        .collect();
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
    if local_queued(row, &replay.environment.config) {
        return Ok(None);
    }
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
    reconcile_local_probe(replay)?;
    if truth(&config["paused"]) {
        return Ok(vec![]);
    }
    let limit = config["max_active"].as_u64().unwrap_or(0) as usize;
    let reserve = crate::sandbox_pool::admission_reserve(&config["sandbox_pool"])?;
    let short = |remaining: Option<f64>| remaining.is_some_and(|seconds| seconds < reserve as f64);
    let mut correspondence = crate::lanes::linked(replay.rows("tasks"), replay.environment)?;
    let quotas = crate::lanes::summary(replay.rows("tasks"), replay.environment)?;
    let quota_lanes = quotas
        .as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    let mut rows: Vec<_> = replay
        .rows("tasks")
        .iter()
        .filter(|row| !local_queued(row, &config))
        .cloned()
        .collect();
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
        if short(gates.remaining_seconds()) {
            gates.skipped(&row, "budget-reserve");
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
        let hold = crate::results::paper_contact_hold(&prepared, &replay.environment.tables)
            .unwrap_or_else(|error| Some(crate::object([("reason", string(error.to_string()))])));
        if let Some(hold) = hold {
            let mut data = prepared["data"].clone();
            for (key, value) in hold.as_object().expect("paper hold") {
                data[key] = value.clone();
            }
            replay.update(&prepared, "held", data)?;
            continue;
        }
        if let Err(error) = gates.queued(&prepared, replay.rows("tasks")) {
            let mut data = prepared["data"].clone();
            data["reason"] = string(error.to_string());
            replay.update(&prepared, "held", data)?;
            continue;
        }
        if short(gates.remaining_seconds()) {
            gates.skipped(&prepared, "budget-reserve");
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

#[cfg(test)]
mod paper_contact_tests {
    use super::*;
    use crate::{Environment, object, results::paper_contact_hold};

    struct Pins;
    impl Workflows for Pins {
        fn current(&mut self, _: &str) -> Result<String> {
            Ok("b".repeat(64))
        }
        fn pinned(&mut self, _: &Value) -> Result<Option<String>> {
            Ok(Some("b".repeat(64)))
        }
        fn legacy(&mut self, _: &str, _: &str) -> Result<Option<String>> {
            unreachable!("current synthetic binding")
        }
        fn binding(&mut self, _: &str) -> Result<Binding> {
            unreachable!("current synthetic binding")
        }
    }
    struct Slots(usize);
    impl Gates for Slots {
        fn slot(&mut self, _: &Value, _: &[Value]) -> Result<bool> {
            Ok(true)
        }
        fn queued(&mut self, _: &Value, _: &[Value]) -> Result<()> {
            self.0 += 1;
            Ok(())
        }
    }

    #[test]
    fn malformed_queued_recipient_still_uses_the_existing_gate_hold() {
        let vectors =
            outreach_canon::parse(include_str!("../../../parity/firstcontact_paper_gate.json"))
                .unwrap();
        let workflow = |_: &str| Ok(string("b".repeat(64)));
        let resource = |_: &Value| Ok(vec![]);
        let env = Environment {
            config: object([
                ("max_active", 4.into()),
                ("kinds", object([("firstcontact", true.into())])),
            ]),
            tables: vectors["tables"].clone(),
            workflow: &workflow,
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &resource);
        replay.restore().unwrap();
        let request = object([
            ("schema_version", 1.into()),
            ("id", string("invented-malformed")),
            ("kind", string("firstcontact")),
            ("owner", string("invented-briar")),
            ("source_revision", string("a".repeat(40))),
            ("workflow_hash", string("b".repeat(64))),
            (
                "inputs",
                object([("recipient_emails", vec![string("invalid-address")].into())]),
            ),
        ]);
        replay.add_task(&request).unwrap();
        assert!(
            admit(
                &mut replay,
                &mut Pins,
                &mut Slots(0),
                &BTreeSet::new(),
                &BTreeMap::new()
            )
            .unwrap()
            .is_empty()
        );
        let row = replay.task(&request["id"]).unwrap();
        assert_eq!(row["state"], "held");
        assert_eq!(row["data"]["reason"], "Use a bare email address");
    }

    #[test]
    fn shared_paper_contact_vectors_hold_before_claim_and_survive_another_pass() {
        let vectors =
            outreach_canon::parse(include_str!("../../../parity/firstcontact_paper_gate.json"))
                .unwrap();
        let workflow = |_: &str| Ok(string("b".repeat(64)));
        let resource = |_: &Value| Ok(vec![]);
        let mut env = Environment {
            config: object([
                ("paused", false.into()),
                ("max_active", 4.into()),
                (
                    "kinds",
                    object([("firstcontact", true.into()), ("reply", true.into())]),
                ),
            ]),
            tables: vectors["tables"].clone(),
            workflow: &workflow,
        };
        for case in array(&vectors["cases"]) {
            env.tables = case.get("tables").unwrap_or(&vectors["tables"]).clone();
            assert_eq!(
                paper_contact_hold(&case["row"], &env.tables).unwrap(),
                (!case["expected"].is_null()).then(|| case["expected"].clone()),
                "{}",
                s(&case["name"])
            );
            if case["row"]["state"]
                .as_str()
                .is_some_and(|state| state != "queued")
            {
                continue;
            }
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &resource);
            replay.restore().unwrap();
            let mut request = case["row"]["request"].clone();
            for (key, value) in [
                ("schema_version", 1.into()),
                ("id", case["name"].clone()),
                ("kind", case["row"]["kind"].clone()),
                ("owner", string("invented-briar")),
                ("source_revision", string("a".repeat(40))),
                ("workflow_hash", string("b".repeat(64))),
            ] {
                request[key] = value;
            }
            replay.add_task(&request).unwrap();
            let row = replay.task(&request["id"]).unwrap();
            replay
                .update(&row, "queued", case["row"]["data"].clone())
                .unwrap();
            let mut slots = Slots(0);
            let admitted = admit(
                &mut replay,
                &mut Pins,
                &mut slots,
                &BTreeSet::new(),
                &BTreeMap::new(),
            )
            .unwrap();
            let row = replay.task(&request["id"]).unwrap();
            assert_eq!(
                row["request"],
                request,
                "immutable request: {}",
                s(&case["name"])
            );
            if case["expected"].is_null() {
                assert_eq!(admitted, vec![request]);
                assert_eq!(slots.0, 1);
                assert_eq!(row["state"], "provisioning");
            } else {
                assert!(admitted.is_empty());
                assert_eq!(slots.0, 0);
                assert_eq!(row["state"], "held");
                for (key, value) in case["expected"].as_object().unwrap() {
                    assert_eq!(row["data"][key], *value);
                }
                let mut result = outreach_canon::parse(r#"{
                    "schema_version":1,"task_id":"placeholder","outcome":"completed",
                    "report":"Invented legacy coauthor letter","artifacts":[],
                    "routing":{"mail":"auto","questions":[],"independent_submission":null},
                    "packet":{"schema_version":1,"kind":"firstcontact","sender":"sender@example.org",
                        "to":["briar@example.org"],"cc":["celyn@example.org"],"subject":"Invented paper",
                        "body":"Invented argument","problem_ids":["invented-paper"],"attachments":[]}
                }"#).unwrap();
                result["task_id"] = row["id"].clone();
                assert_eq!(
                    crate::results::validate(&result, &row, &env)
                        .unwrap_err()
                        .to_string(),
                    crate::results::PAPER_CONTACT_REASON
                );
                result["packet"] = object([("artifact", string("invented-letter.json"))]);
                result["artifacts"] = vec![object([
                    ("name", string("invented-letter.json")),
                    ("role", string("mail-packet")),
                    (
                        "release_tag",
                        string(format!("outreach-task-{}", s(&row["id"]))),
                    ),
                    ("bytes", 1.into()),
                    ("sha256", string("c".repeat(64))),
                ])]
                .into();
                assert_eq!(
                    crate::results::validate_collection(&result, &row, &env, true)
                        .unwrap_err()
                        .to_string(),
                    crate::results::PAPER_CONTACT_REASON
                );
                assert!(
                    admit(
                        &mut replay,
                        &mut Pins,
                        &mut slots,
                        &BTreeSet::new(),
                        &BTreeMap::new()
                    )
                    .unwrap()
                    .is_empty()
                );
                assert_eq!(replay.task(&request["id"]).unwrap(), row);
            }
        }
    }
}
