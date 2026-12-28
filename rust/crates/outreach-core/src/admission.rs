//! Queued admission policy. The host supplies capacity/credit/pool gates and
//! verified workflow observations; this module performs no I/O or Agent writes.
//! Active execution/recovery remains a separate coordinator responsibility.
pub mod legacy_pins;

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

const WORKFLOW_REPIN_LIMIT: usize = 8;
const UPLIFT_RECOVERY_LIMIT: usize = 8;
pub const UPLIFT_SCHEMA: &str = "outreach.uplift-recovery.v2";
const LOCAL_CHECK_LIMIT: usize = 32;
const LOCAL_CURSOR: &str = "local_admission_cursor";
const LETTER_CURSOR: &str = "local_letter_cursor";

pub(crate) struct LocalCheck {
    order: i64,
    letter: bool,
}

impl LocalCheck {
    pub(crate) fn new(order: i64, kind: &str) -> Self {
        Self {
            order,
            letter: matches!(kind, "reply" | "research" | "firstcontact"),
        }
    }
}

/// Each group wraps independently at its last visited arrival key. Alternate
/// from the first pair so even a short tick can advance both cursors.
pub(crate) fn local_turns(checks: &[LocalCheck], after: i64, letter_after: i64) -> Vec<usize> {
    let (mut letters, mut rotation): (Vec<_>, Vec<_>) =
        (0..checks.len()).partition(|&i| checks[i].letter);
    letters.sort_by_key(|&i| (checks[i].order <= letter_after, checks[i].order));
    rotation.sort_by_key(|&i| (checks[i].order <= after, checks[i].order));
    letters.truncate(if rotation.is_empty() {
        LOCAL_CHECK_LIMIT
    } else {
        LOCAL_CHECK_LIMIT / 2
    });
    rotation.truncate(LOCAL_CHECK_LIMIT - letters.len());
    (0..letters.len().max(rotation.len()))
        .flat_map(|i| [letters.get(i), rotation.get(i)])
        .flatten()
        .copied()
        .collect()
}

#[test]
fn local_checks_wrap_both_groups_and_cap_letters_in_mixed_queues() {
    let mut checks = vec![
        LocalCheck::new(1, "shortnote"),
        LocalCheck::new(2, "mathesis"),
    ];
    checks.extend((3..=42).rev().map(|order| LocalCheck::new(order, "reply")));
    let turns = local_turns(&checks, 1, 40);
    assert_eq!(
        turns,
        [3, 1, 2, 0]
            .into_iter()
            .chain((28..42).rev())
            .collect::<Vec<_>>()
    );
}

#[test]
fn newest_first_contact_is_checked_within_one_letter_pass() {
    let mut checks: Vec<_> = (1..=900).map(|i| LocalCheck::new(i, "shortnote")).collect();
    checks.extend((901..950).map(|i| LocalCheck::new(i, "research")));
    checks.push(LocalCheck::new(950, "firstcontact"));
    let mut after = 0;
    let mut letter_after = 0;
    let mut seen = BTreeSet::new();
    for _ in 0..50_usize.div_ceil(LOCAL_CHECK_LIMIT / 2) {
        let turns = local_turns(&checks, after, letter_after);
        assert_eq!(turns.len(), LOCAL_CHECK_LIMIT);
        for pair in turns.chunks_exact(2) {
            assert!(checks[pair[0]].letter);
            assert!(!checks[pair[1]].letter);
            seen.insert(pair[0]);
            letter_after = checks[pair[0]].order;
            after = checks[pair[1]].order;
        }
    }
    assert!(seen.contains(&949));
    assert_eq!(seen.len(), 50);
    assert_eq!(after, 64);
}

pub struct Binding {
    pub source: String,
    pub policy: Option<String>,
    pub workflow: String,
}
pub trait Workflows {
    /// Hosts that know they have no separate policy checkout skip migration
    /// even when the current workflow binding cannot be read.
    fn single_checkout(&self) -> bool {
        false
    }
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
    /// A refusal precedes CMA binding repair. Local work never asks for a slot.
    fn slot(&mut self, row: &Value, rows: &[Value]) -> Result<bool>;
    /// Validate source, lineage and policy on the resulting immutable request.
    fn queued(&mut self, row: &Value, rows: &[Value]) -> Result<()>;
}

pub struct UpliftLedger<'a> {
    pub parents: &'a [Value],
    /// Child and ancestor events in ledger sequence order.
    pub events: &'a [Value],
    pub attempted: bool,
}

// Reproduce the adapter's refusal-only cache in native ledger replay. Project
// just the gate's dependencies, so unrelated task updates never invalidate it.
impl UpliftLedger<'_> {
    fn fingerprint(
        &self,
        row: &Value,
        env: &crate::Environment<'_>,
        current: &str,
        pinned: Option<&str>,
        binding: &Binding,
    ) -> Result<String> {
        use crate::object;
        let parents = crate::gates::parent_rows(&row["request"], self.parents, env)?;
        let project = |task: &Value| {
            object(
                ["id", "kind", "state", "revision", "request", "data"]
                    .map(|key| (key, task[key].clone())),
            )
        };
        let events = self
            .events
            .iter()
            .filter(|e| e["id"] == row["id"] || parents.iter().any(|p| p["id"] == e["id"]))
            .map(|e| {
                object([
                    ("id", e["id"].clone()),
                    ("state", e["state"].clone()),
                    ("revision", e["revision"].clone()),
                    (
                        "data",
                        if e["id"] == row["id"] {
                            e["data"].clone()
                        } else {
                            Value::Null
                        },
                    ),
                ])
            })
            .collect();
        let mut pin = object([
            ("source_revision", string(&binding.source)),
            ("workflow_hash", string(&binding.workflow)),
        ]);
        if let Some(policy) = &binding.policy {
            pin["policy_revision"] = string(policy);
        }
        outreach_canon::digest(&object([
            ("schema", string(UPLIFT_SCHEMA)),
            ("task", project(row)),
            (
                "parents",
                Value::Array(parents.into_iter().map(project).collect()),
            ),
            ("events", Value::Array(events)),
            ("attempted", self.attempted.into()),
            ("current", string(current)),
            ("pinned", pinned.map_or(Value::Null, string)),
            ("binding", pin),
        ]))
    }
}

// Consecutive repins can all write "revising". Require an unbroken suffix
// back to the immediately preceding state, including the current revision.
pub(crate) fn revising_completed_round(parent: &Value, events: &[Value]) -> bool {
    let Some(revision) = parent["revision"].as_u64() else {
        return false;
    };
    let mut expected = revision;
    for event in events.iter().rev().filter(|e| e["id"] == parent["id"]) {
        if expected == 0 || event["revision"].as_u64() != Some(expected) {
            return false;
        }
        if event["state"] != "revising" {
            return expected < revision && event["state"] == "round-complete";
        }
        expected -= 1;
    }
    false
}

#[test]
fn recovery_requires_the_transition_into_the_current_revising_run() {
    use crate::object;
    let parent = object([("id", string("parent")), ("revision", 4.into())]);
    let event = |id: &str, revision: u64, state: &str| {
        object([
            ("id", string(id)),
            ("revision", revision.into()),
            ("state", string(state)),
        ])
    };
    for state in ["round-complete", "superseded", "held"] {
        let mut events = vec![
            event("parent", 1, "round-complete"),
            event("parent", 2, state),
            event("parent", 3, "revising"),
            event("other", 2, "round-complete"),
            event("parent", 4, "revising"),
        ];
        assert_eq!(
            revising_completed_round(&parent, &events),
            state == "round-complete"
        );
        events.remove(2);
        assert!(!revising_completed_round(&parent, &events));
    }
    assert!(!revising_completed_round(&parent, &[]));
    assert!(!revising_completed_round(
        &parent,
        &[event("parent", 4, "round-complete")]
    ));
}

/// A historical gate hold can be released only on the exact registered
/// uplift. Follow any runtime guard links back to that same completed round.
/// The ledger host supplies verified pins and applies the normal repin edit.
pub fn uplift_recovery(
    row: &Value,
    ledger: &UpliftLedger<'_>,
    env: &crate::Environment<'_>,
    current: &str,
    pinned: Option<&str>,
    binding: &Binding,
) -> std::result::Result<Value, &'static str> {
    let data = &row["data"];
    let request = &row["request"];
    if row["state"] != "held"
        || row["kind"] != "shortnote"
        || request["kind"] != "shortnote"
        || row["id"] != request["id"]
        || data["reason"] != crate::gates::UPLIFT_HOLD
    {
        return Err("ineligible");
    }
    if !unstarted(row)
        // Only preflight metadata is safe to carry. Any execution, delivery
        // or publication evidence (including an unknown intent) stays held.
        || !crate::validation::keys(data, &["reason"], &["queue_order", "workflow_binding"])
    {
        return Err("task-evidence");
    }
    if ledger.attempted {
        return Err("delivery-attempt");
    }
    if ledger.events.iter().any(|event| {
        event["id"] == row["id"]
            && (!matches!(s(&event["state"]), "queued" | "held")
                || !crate::validation::keys(
                    &event["data"],
                    &[],
                    &["reason", "queue_order", "workflow_binding"],
                ))
    }) {
        return Err("task-history");
    }
    let rows = ledger.parents;
    crate::gates::parent(request, rows, env).map_err(|_| "parent-gate")?;
    let mut child = request;
    loop {
        let link = &child["inputs"]["automation_parent"];
        let parent = rows
            .iter()
            .find(|p| p["id"] == link["task_id"])
            .ok_or("lineage")?;
        if parent["kind"] != "shortnote" || parent["state"] != "revising" {
            return Err("lineage");
        }
        match s(&link["purpose"]) {
            purpose if crate::gates::uplift_purpose(purpose) => {
                if !revising_completed_round(parent, ledger.events) {
                    return Err("parent-history");
                }
                break;
            }
            "guard-continuation" => child = &parent["request"],
            _ => return Err("lineage"),
        }
    }
    let repin = if pinned == Some(current) && request["workflow_hash"] == current {
        Value::Null
    } else {
        if binding.workflow != current
            || (request["source_revision"] == binding.source
                && request.get("policy_revision").and_then(Value::as_str)
                    == binding.policy.as_deref()
                && request["workflow_hash"] == current)
        {
            return Err("workflow-binding");
        }
        string(if pinned == request["workflow_hash"].as_str() {
            WORKFLOW_CHANGED
        } else {
            PIN_MISMATCH
        })
    };
    Ok(crate::object([
        ("reason", string("Recovered registered shortnote uplift")),
        ("repin", repin),
    ]))
}

/// Release only the reservation when the task has moved to local execution
/// or been held. A queued CMA retry still needs its original probe.
pub(crate) fn local_probe(block: &Value, row: &Value, config: &Value) -> Option<Value> {
    let held = row["state"] == "held"
        && array(&config["sandbox_pool"]["local_kinds"]).contains(&row["kind"]);
    if truth(&block["probe_task"])
        && block["probe_task"] == row["id"]
        && (local_queued(row, config) || held)
    {
        let mut released = block.clone();
        released["probe_task"] = Value::Null;
        Some(released)
    } else {
        None
    }
}

#[test]
fn local_probe_releases_restarts_and_holds_but_keeps_cma_intents() {
    let block = outreach_canon::parse(r#"{"probe_task":"retry","since":1}"#).unwrap();
    let config =
        outreach_canon::parse(r#"{"sandbox_pool":{"local_kinds":["shortnote"]}}"#).unwrap();
    let mut row = outreach_canon::parse(
        r#"{"id":"retry","kind":"shortnote","state":"queued",
        "data":{"execution_restart":"source-staging-1","prompt":null}}"#,
    )
    .unwrap();
    let released = local_probe(&block, &row, &config).unwrap();
    assert!(released["probe_task"].is_null());
    assert_eq!(released["since"], 1);
    assert_eq!(local_probe(&block, &row, &crate::object([])), None);
    row["data"]["create_key"] = string("original");
    assert_eq!(local_probe(&block, &row, &config), None);
    row["state"] = string("held");
    let released = local_probe(&block, &row, &config).unwrap();
    assert!(released["probe_task"].is_null());
    assert_eq!(released["since"], 1);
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
fn rotating_a_mixed_queue_preserves_the_local_correspondence_position() {
    let case = outreach_canon::parse(include_str!(
        "../../../../scenarios/cases/admission-chain-local-kinds-two-groups.json"
    ))
    .unwrap();
    let rows = array(&case["initial_rows"]["tasks"]["rows"]);
    let mut mixed = [
        "reply",
        "triage",
        "correspondence",
        "science-a",
        "science-b",
    ]
    .map(|id| rows.iter().find(|row| row["id"] == id).unwrap().clone());
    rotate_groups(
        &mut mixed,
        &case["config"],
        &BTreeSet::from(["correspondence".into()]),
        &BTreeMap::new(),
    );
    assert_eq!(mixed[2]["id"], "correspondence");
    let claims: Vec<_> = mixed
        .iter()
        .filter(|r| r["id"] != "correspondence")
        .map(|r| &r["request"])
        .collect();
    assert_eq!(
        claims,
        array(&case["expected_result"]).iter().collect::<Vec<_>>()
    );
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

/// Repair one candidate in place. A local successor stays queued for local_run.
pub fn prepare(
    replay: &mut Replay<'_>,
    row: &Value,
    workflows: &mut impl Workflows,
) -> Result<Option<Value>> {
    require(
        row["state"] == "queued" && unstarted(row),
        "Task is not unstarted queued work",
    )?;
    let Some(row) = legacy_pins::prepare(replay, row.clone(), workflows, &mut 0, |_, _| {})? else {
        return Ok(None);
    };
    let prepared = bind_queued(replay, &row, workflows, true)?;
    Ok(prepared.filter(|r| !local_queued(r, &replay.environment.config)))
}

fn pin_mismatch(row: &Value, pinned: Option<&str>, workflows: &mut impl Workflows) -> bool {
    let request = &row["request"];
    pinned.is_some_and(|h| request["workflow_hash"] != h)
        && (truth(&request["policy_revision"])
            || row["data"]["workflow_binding"]["legacy_hash"] != request["workflow_hash"]
            || workflows
                .legacy(s(&row["kind"]), s(&request["source_revision"]))
                .ok()
                .flatten()
                .as_deref()
                != request["workflow_hash"].as_str())
}

fn bind_queued(
    replay: &mut Replay<'_>,
    row: &Value,
    workflows: &mut impl Workflows,
    can_repin: bool,
) -> Result<Option<Value>> {
    require(
        row["state"] == "queued" && unstarted(row),
        "Task is not unstarted queued work",
    )?;
    let kind = s(&row["kind"]);
    let current = workflows.current(kind)?;
    let pinned = workflows.pinned(&row["request"])?;
    let mismatch = pin_mismatch(row, pinned.as_deref(), workflows);
    let stale = row["request"]["workflow_hash"] != current;
    let mut row = row.clone();
    if mismatch || stale || pinned.is_none() {
        if !can_repin {
            return Ok(None);
        }
        let binding = match workflows.binding(kind) {
            Err(_) if local_queued(&row, &replay.environment.config) => return Ok(None),
            binding => binding?,
        };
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

fn covered_answer(row: &Value, rows: &[Value]) -> Option<Value> {
    let answer = |r: &Value| {
        let inputs = &r["request"]["inputs"];
        inputs["automation_parent"]["purpose"] == "user-answer" || truth(&inputs["user_answers"])
    };
    if !["reply", "research"].contains(&s(&row["kind"])) || !answer(row) {
        return None;
    }
    let inputs = crate::results::effective_inputs(row);
    let ids = crate::ingest::message_id(&inputs["latest_inbound_message_id"])
        .map(|id| BTreeSet::from([id]))
        .unwrap_or_else(|| crate::mailbox::inbound_ids(row, true));
    if ids.is_empty() {
        return None;
    }
    rows.iter()
        .rev()
        .take_while(|other| other["id"] != row["id"])
        .find(|other| {
            other["kind"] == row["kind"]
                && answer(other)
                && !ids.is_disjoint(&crate::mailbox::inbound_ids(other, true))
        })
        .map(|other| other["id"].clone())
}

/// The immutable request and its lineage are checked after any repin. Holds
/// are visible in the ledger even when the local runner has no CMA slot.
fn passes_queued_gates(
    replay: &mut Replay<'_>,
    row: &Value,
    gates: &mut impl Gates,
) -> Result<bool> {
    if !row["request"]["inputs"]["converted_firstcontact"].is_null()
        && !crate::paper_held::thread_reply(&replay.environment.config)
    {
        let mut data = row["data"].clone();
        data["reason"] = string(crate::paper_held::MODE_HOLD);
        replay.update(row, "held", data)?;
        return Ok(false);
    }
    let hold = crate::results::paper_contact_hold(row, &replay.environment.tables)
        .unwrap_or_else(|error| Some(crate::object([("reason", string(error.to_string()))])));
    let mut data = row["data"].clone();
    if let Some(hold) = hold {
        for (key, value) in hold.as_object().expect("paper hold") {
            data[key] = value.clone();
        }
    } else if let Err(error) = gates.queued(row, replay.rows("tasks")) {
        data["reason"] = string(error.to_string());
    } else {
        return Ok(true);
    }
    replay.update(row, "held", data)?;
    Ok(false)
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
        replay.prune_legacy_pin_status()?;
        return Ok(vec![]);
    }
    if crate::paper_held::thread_reply(&config) && truth(&config["kinds"]["reply"]) {
        for row in replay.rows("tasks").to_vec() {
            if row["kind"] == "reply"
                && row["state"] == "held"
                && row["data"]["reason"] == crate::paper_held::MODE_HOLD
                && row["data"]["hold_kind"].is_null()
                && !row["request"]["inputs"]["converted_firstcontact"].is_null()
            {
                let mut data = row["data"].clone();
                data.as_object_mut()
                    .expect("task data")
                    .shift_remove("reason");
                replay.update(&row, "queued", data)?;
            }
        }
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
    let (checks, locals): (Vec<_>, Vec<_>) = replay
        .rows("tasks")
        .iter()
        .enumerate()
        .filter(|(_, row)| local_queued(row, &config) && truth(&config["kinds"][s(&row["kind"])]))
        .map(|(index, row)| {
            let check = LocalCheck::new(Replay::arrival_key(row, index), s(&row["kind"]));
            (check, row["id"].clone())
        })
        .unzip();
    let turns = local_turns(
        &checks,
        replay.state(LOCAL_CURSOR).as_i64().unwrap_or(0),
        replay.state(LETTER_CURSOR).as_i64().unwrap_or(0),
    );
    let mut visited = 0;
    let mut local_repins = 0;
    let mut held_repins = 0;
    let mut uplift_recoveries = 0;
    let mut legacy_repins = 0;
    let owners = |r: &Value| -> BTreeSet<String> {
        std::iter::once(&r["owner"])
            .chain(array(&r["request"]["inputs"]["owner_ids"]))
            .filter_map(Value::as_str)
            .filter(|v| !ignore.contains(*v))
            .map(str::to_owned)
            .collect()
    };
    let mut admitted = vec![];
    let local_ids = turns.iter().map(|&i| &locals[i]);
    for (index, id) in local_ids
        .chain(ordered.iter().map(|row| &row["id"]))
        .enumerate()
    {
        if index < turns.len() {
            // Once the reserve is reached, skip the rest of this local batch
            // without deferring any local IDs into the CMA work queue.
            if index != visited || short(gates.remaining_seconds()) {
                continue;
            }
            visited += 1;
        }
        let row = replay.task(id)?;
        if row["state"] == "held"
            && row["kind"] == "shortnote"
            && truth(&config["kinds"]["shortnote"])
            && row["data"]["reason"] == crate::gates::UPLIFT_HOLD
            && unstarted(&row)
            && uplift_recoveries < UPLIFT_RECOVERY_LIMIT
        {
            if gates.queued(&row, replay.rows("tasks")).is_err() {
                gates.skipped(&row, "uplift-refused:queued-gate");
                continue;
            }
            let Ok(binding) = workflows.binding("shortnote") else {
                gates.skipped(&row, "uplift-refused:workflow-binding");
                continue;
            };
            let ledger = UpliftLedger {
                parents: replay.rows("tasks"),
                events: replay.rows("task_events"),
                attempted: replay
                    .rows("attempts")
                    .iter()
                    .any(|attempt| attempt["item"] == *id),
            };
            let current = workflows.current("shortnote")?;
            let pinned = workflows.pinned(&row["request"])?;
            let key = format!("uplift-refusal:{}", s(id));
            let plan = match uplift_recovery(
                &row,
                &ledger,
                replay.environment,
                &current,
                pinned.as_deref(),
                &binding,
            ) {
                Ok(plan) => plan,
                Err(category) => {
                    gates.skipped(&row, &format!("uplift-refused:{category}"));
                    // If the native parent gate itself refused, there may be
                    // no verified chain to fingerprint. Keep the hold either way.
                    let Ok(hash) = ledger.fingerprint(
                        &row,
                        replay.environment,
                        &current,
                        pinned.as_deref(),
                        &binding,
                    ) else {
                        continue;
                    };
                    let record =
                        crate::object([("hash", string(hash)), ("refused", string(category))]);
                    if replay.state(&key) != record {
                        replay.set_state(&key, record)?;
                    }
                    continue;
                }
            };
            let queue = |writer: &mut Replay<'_>| {
                writer.clear_state(&key)?;
                let mut data = row["data"].clone();
                data.as_object_mut()
                    .expect("held data")
                    .shift_remove("reason");
                writer.update_with_reason(&row, "queued", data, plan["reason"].as_str())
            };
            if let Some(reason) = plan["repin"].as_str() {
                replay.write_task_after(
                    Edit::Repin {
                        id: s(id),
                        expected: row["revision"].as_i64().unwrap_or(0).saturating_add(1),
                        workflow: &binding.workflow,
                        source: &binding.source,
                        policy: binding.policy.as_deref(),
                        reason,
                    },
                    queue,
                )?;
            } else {
                replay.transaction(queue)?;
            }
            uplift_recoveries += 1;
            continue;
        }
        // Exact workflow holds share the held-repin budget. Uplift gate
        // recovery above has its own budget, refusal cache and event reason.
        if crate::source_notes::workflow::changed(&row)
            && !matches!(s(&row["kind"]), "reply" | "research")
            && truth(&config["kinds"][s(&row["kind"])])
            && held_repins < WORKFLOW_REPIN_LIMIT
        {
            use crate::source_notes::workflow::Decision;
            match replay.workflow_inventory().decide(&row) {
                Decision::Retain(_) => continue,
                Decision::Supersede(_) => replay.supersede_workflow(&row)?,
                Decision::Repin => {
                    let kind = s(&row["kind"]);
                    let Ok(binding) = workflows.binding(kind) else {
                        continue;
                    };
                    if binding.workflow != workflows.current(kind)? {
                        continue;
                    }
                    let pinned = workflows.pinned(&row["request"])?;
                    let mismatch = pin_mismatch(&row, pinned.as_deref(), workflows);
                    replay.write_task(Edit::Repin {
                        id: s(id),
                        expected: row["revision"].as_i64().unwrap_or(0),
                        workflow: &binding.workflow,
                        source: &binding.source,
                        policy: binding.policy.as_deref(),
                        reason: if mismatch {
                            PIN_MISMATCH
                        } else {
                            WORKFLOW_CHANGED
                        },
                    })?;
                }
            }
            held_repins += 1;
            continue;
        }
        if !truth(&config["kinds"][s(&row["kind"])])
            || (row["state"] != "queued" && !legacy_pins::candidate(&row))
        {
            continue;
        }
        let recovery = &row["data"]["recovery"];
        if recovery["status"] == "lookup-pending"
            || (recovery["scope"] == "observation" && recovery["status"] == "needs-operator")
            || (recovery["status"] == "retry-scheduled"
                && recovery["next_at"].as_f64().is_some_and(|t| replay.now < t))
            || (row["data"]["mailbox_retry"]["status"] == "scheduled"
                && row["data"]["mailbox_retry"]["next_at"]
                    .as_f64()
                    .is_some_and(|t| replay.now < t))
        {
            continue;
        }
        let Some(row) =
            legacy_pins::prepare(replay, row, workflows, &mut legacy_repins, |row, reason| {
                gates.skipped(row, reason)
            })?
        else {
            continue;
        };
        if row["state"] != "queued" {
            continue;
        }
        let legacy_rebound = row["id"] != *id;
        let local = local_queued(&row, &config);
        let fresh = unstarted(&row);
        if fresh && let Some(successor) = covered_answer(&row, replay.rows("tasks")) {
            let mut data = row["data"].clone();
            data["superseded_by"] = successor;
            data["reason"] = string("A later task covers the same incoming message");
            replay.update(&row, "superseded", data)?;
            continue;
        }
        if !fresh
            && !crate::reviews::matches_workflow(&row, &string(workflows.current(s(&row["kind"]))?))
        {
            let mut data = row["data"].clone();
            data["reason"] = string(WORKFLOW_CHANGED);
            replay.update(&row, "held", data)?;
            continue;
        }
        if !local {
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
        }
        // A prompt-only restart can be local without being eligible for repinning.
        let prepared = if fresh {
            let can_repin = !local || local_repins < WORKFLOW_REPIN_LIMIT;
            bind_queued(replay, &row, workflows, can_repin)?
        } else {
            Some(row)
        };
        let Some(prepared) = prepared else {
            continue;
        };
        if !legacy_rebound && prepared["id"] != *id {
            local_repins += usize::from(local);
            if correspondence.contains(s(id)) {
                correspondence.insert(s(&prepared["id"]).into());
            }
            let mut block = replay.state("credit_block");
            if block["probe_task"] == *id {
                block["probe_task"] = prepared["id"].clone();
                replay.set_state("credit_block", block)?;
            }
        }
        if !passes_queued_gates(replay, &prepared, gates)? || local {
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
    for (letter, cursor) in [(false, LOCAL_CURSOR), (true, LETTER_CURSOR)] {
        let mut visits = turns[..visited]
            .iter()
            .filter(|&&i| checks[i].letter == letter);
        if let Some(&last) = visits.next_back() {
            if visits.count() + 1 < checks.iter().filter(|c| c.letter == letter).count() {
                replay.set_state(cursor, checks[last].order.into())?;
                continue;
            }
        } else if !checks.is_empty() {
            continue;
        }
        if !replay.state(cursor).is_null() {
            replay.clear_state(cursor)?;
        }
    }
    reconcile_local_probe(replay)?;
    replay.prune_legacy_pin_status()?;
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
    fn local_restart_passes_queued_gates_without_repin_or_claim() -> Result<()> {
        let env = Environment {
            config: outreach_canon::parse(
                r#"{"max_active":1,"kinds":{"shortnote":true},
                "sandbox_pool":{"groups":[],"local_kinds":["shortnote"]}}"#,
            )?,
            tables: object([]),
            workflow: &|_| Ok(string("b".repeat(64))),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore()?;
        let request = object([
            ("schema_version", 1.into()),
            ("id", string("retry")),
            ("kind", string("shortnote")),
            ("owner", string("fixture")),
            ("source_revision", string("a".repeat(40))),
            ("workflow_hash", string("b".repeat(64))),
            ("inputs", object([])),
        ]);
        replay.add_task(&request)?;
        let fresh = replay.task(&request["id"])?;
        let data = object([
            ("prompt", Value::Null),
            ("execution_restart", string("source-staging-1")),
        ]);
        replay.update(&fresh, "queued", data)?;
        let restart = replay.task(&request["id"])?;
        let mut gates = Slots(0);
        let claims = admit(
            &mut replay,
            &mut Pins,
            &mut gates,
            &BTreeSet::new(),
            &BTreeMap::new(),
        )?;
        assert!(claims.is_empty());
        assert_eq!(gates.0, 1);
        assert_eq!(replay.task(&request["id"])?, restart);
        Ok(())
    }

    #[test]
    fn converted_reply_admission_holds_and_resumes_same_request() -> Result<()> {
        let mut env = Environment {
            config: outreach_canon::parse(
                r#"{"max_active":2,"kinds":{"reply":true},
                "firstcontact":{"paper_held":{"mode":"hold"}}}"#,
            )?,
            tables: object([]),
            workflow: &|_| Ok(string("b".repeat(64))),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore()?;
        let request = object([
            ("schema_version", 1.into()),
            ("id", string("invented-converted")),
            ("kind", string("reply")),
            ("owner", string("invented-alden")),
            ("source_revision", string("a".repeat(40))),
            ("workflow_hash", string("b".repeat(64))),
            (
                "inputs",
                object([(
                    "converted_firstcontact",
                    object([("task_id", string("invented-held"))]),
                )]),
            ),
        ]);
        replay.add_task(&request)?;
        let run = |replay: &mut Replay<'_>, slots: &mut Slots| {
            admit(replay, &mut Pins, slots, &BTreeSet::new(), &BTreeMap::new())
        };
        let mut slots = Slots(0);
        assert!(run(&mut replay, &mut slots)?.is_empty());
        let held = replay.task(&request["id"])?;
        assert_eq!(held["state"], "held");
        assert_eq!(held["data"]["reason"], crate::paper_held::MODE_HOLD);
        assert_eq!(slots.0, 0);

        let tables = replay.tables;
        env.config["firstcontact"]["paper_held"]["mode"] = string("thread-reply");
        let mut replay = Replay::new(tables, 0, 2.0, &env, &|_| Ok(vec![]));
        assert_eq!(run(&mut replay, &mut slots)?, vec![request.clone()]);
        let resumed = replay.task(&request["id"])?;
        assert_eq!(resumed["state"], "provisioning");
        assert_eq!(resumed["request_hash"], held["request_hash"]);
        assert!(resumed["data"]["reason"].is_null());
        assert_eq!(slots.0, 1);
        Ok(())
    }

    #[test]
    fn local_prepare_repins_an_unavailable_source_without_authorizing_claim() {
        struct MissingSource;
        impl Workflows for MissingSource {
            fn current(&mut self, _: &str) -> Result<String> {
                Ok("b".repeat(64))
            }
            fn pinned(&mut self, request: &Value) -> Result<Option<String>> {
                Ok((request["source_revision"] == "b".repeat(40)).then(|| "b".repeat(64)))
            }
            fn legacy(&mut self, _: &str, _: &str) -> Result<Option<String>> {
                unreachable!()
            }
            fn binding(&mut self, _: &str) -> Result<Binding> {
                Ok(Binding {
                    source: "b".repeat(40),
                    policy: None,
                    workflow: "b".repeat(64),
                })
            }
        }
        let env = Environment {
            config: outreach_canon::parse(
                r#"{"kinds":{"shortnote":true},
                "sandbox_pool":{"local_kinds":["shortnote"]}}"#,
            )
            .unwrap(),
            tables: object([]),
            workflow: &|_| Ok(string("b".repeat(64))),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore().unwrap();
        let request = object([
            ("schema_version", 1.into()),
            ("id", string("local-note")),
            ("kind", string("shortnote")),
            ("owner", string("owner-note")),
            ("source_revision", string("a".repeat(40))),
            ("workflow_hash", string("b".repeat(64))),
            ("inputs", object([])),
        ]);
        replay.add_task(&request).unwrap();
        let row = replay.task(&request["id"]).unwrap();
        assert!(
            prepare(&mut replay, &row, &mut MissingSource)
                .unwrap()
                .is_none()
        );
        let old = replay.task(&request["id"]).unwrap();
        assert_eq!(old["data"]["reason"], PIN_MISMATCH);
        let queued = replay.task(&old["data"]["successor"]).unwrap();
        assert_eq!(queued["state"], "queued");
        assert_eq!(queued["request"]["source_revision"], "b".repeat(40));
        assert!(
            replay
                .write_task(Edit::Claim {
                    id: s(&queued["id"]),
                    limit: 1,
                    ignore: &BTreeSet::new()
                })
                .is_err()
        );
        assert_eq!(replay.task(&queued["id"]).unwrap(), queued);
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
