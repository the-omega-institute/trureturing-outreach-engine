//! Candidate admission for the legacy automation continuation loop. The caller
//! supplies a field projection, applies the existing branches, and persists the
//! returned rotation/turn through its single-writer ledger. No effects live here.
use crate::{array, object, s, string, truth, validation::require};
use outreach_canon::{Result, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const SCHEMA: &str = "outreach.automation-order.v1";
pub const TURN_KEY: &str = "automation-fair-turn";
const REVIEWED: &[&str] = &[
    "approved",
    "awaiting-mailbox",
    "owner-draft",
    "handoff-ready",
    "verified",
    "no-reply",
    "round-complete",
    "submission-ready",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Branch {
    Submission,
    NoteRetry,
    Guard,
    Revision,
    IndependentSubmission,
}

fn input<'a>(row: &'a Value, key: &str) -> Option<&'a Value> {
    row["data"]["thread_inputs"]
        .get(key)
        .or_else(|| row["request"]["inputs"].get(key))
}

pub(crate) fn revision_limit(value: &Value) -> Result<u8> {
    value
        .as_u64()
        .filter(|n| (1..=10).contains(n))
        .map(|n| n as u8)
        .ok_or_else(|| outreach_canon::Error::new("Bound review revisions to 1..10"))
}

/// Check the next bounce against the same limit for scheduling and signed reopen admission.
/// Unsupported types stay candidates for the legacy branch to reject.
pub(crate) fn revisions_exhausted(row: &Value, max_revisions: u8) -> bool {
    let count = match input(row, "review_revisions") {
        None => Some(0.),
        Some(Value::Bool(v)) => Some(f64::from(u8::from(*v))),
        // The limit is 1..10: integer rounding cannot cross its boundary.
        // Parsing huge integers to infinity retains the comparison's sign.
        Some(Value::Number(n)) => n.as_str().parse::<f64>().ok(),
        _ => None,
    };
    count.is_some_and(|n| n + 1. > f64::from(max_revisions))
}

/// Branch-entry predicates, including the revision-limit no-op exit. Malformed
/// rounds/counters stay candidates so the original branch owns their errors.
/// Existence checks and creation budgets remain in the branch.
pub fn branch(row: &Value, rounds: &[Value], max_revisions: u8) -> Option<Branch> {
    let kind = s(&row["kind"]);
    let state = s(&row["state"]);
    let data = &row["data"];
    let result = &data["result"];
    let pass = data["review"]["verdict"] == "PASS";
    let reviewed = REVIEWED.contains(&state);
    if kind == "submission" && result["outcome"] == "completed" {
        if state == "awaiting-review" && !truth(&data["submission_review_requested"]) {
            return Some(Branch::Submission);
        }
        if reviewed && pass {
            let round = input(row, "submission_round");
            let index = rounds
                .iter()
                .position(|r| round.map_or(r == "improve", |round| r == round));
            if index.is_none_or(|i| i + 1 < rounds.len()) {
                return Some(Branch::Submission);
            }
        }
    }
    if kind == "shortnote"
        && state == "awaiting-review"
        && result["outcome"] == "completed"
        && (row["request"]["inputs"]["note_round"] == "draft"
            || result["value_assessment"]["verdict"] == "trivial"
            || result.get("formalization_gaps").is_none()
            || result.get("value_assessment").is_none())
    {
        return Some(Branch::NoteRetry);
    }
    let guard = &data["runtime_guard"];
    if state == "held"
        && [
            "firstcontact",
            "reply",
            "shortnote",
            "mathesis",
            "submission",
            "research",
        ]
        .contains(&kind)
        && result["outcome"] == "hold"
        && truth(&data["response_id"])
        && array(&guard["controls"]).iter().any(|control| {
            control["kind"] == "steer"
                && control["status"] == "admitted"
                && (guard["response_id"] == data["response_id"]
                    || (truth(&data["agent_id"])
                        && control["receipt"]["control"]["receipt"]["agent_id"] == data["agent_id"]))
        })
        && !truth(&data["continuation_id"])
        // Unknown counter types stay candidates: the legacy branch owns their
        // validation/errors. Numeric accepted counters use Python's comparison.
        && input(row, "guard_continuations")
            .is_none_or(|v| v.as_f64().is_none_or(|n| n < 3.))
    {
        return Some(Branch::Guard);
    }
    if !truth(&data["continuation_id"])
        && (state == "decision-recorded"
            || state == "bounced"
                && (truth(&data["review"]["operator_reopen"])
                    || !revisions_exhausted(row, max_revisions)))
    {
        return Some(Branch::Revision);
    }
    if reviewed
        && pass
        && kind != "submission"
        && (kind != "shortnote" || crate::transitions::eligible(row))
        && truth(&result["routing"]["independent_submission"])
    {
        return Some(Branch::IndependentSubmission);
    }
    None
}

/// Stable deferred rotation is independent of the expedited execution order.
/// After an urgent attempt with other candidates waiting, the oldest deferred
/// candidate owns the first slot next time. New urgent arrivals cannot displace
/// it. Every remaining slot keeps mail revisions, guards, then rotation order.
pub struct Plan {
    pub order: Vec<String>,
    pub rotation: Vec<String>,
    pub fair_after: BTreeMap<String, bool>,
}

pub fn plan(
    rows: &[Value],
    previous: &[Value],
    rounds: &[Value],
    max_revisions: u8,
    fair_turn: bool,
) -> Result<Plan> {
    let previous: BTreeMap<_, _> = previous
        .iter()
        .enumerate()
        .map(|(i, id)| (s(id), i))
        .collect();
    let mut seen = BTreeSet::new();
    let mut candidates = Vec::new();
    for row in rows {
        let id = row["id"].as_str().filter(|id| !id.is_empty());
        require(id.is_some(), "Missing automation task ID")?;
        let id = id.unwrap_or_default();
        require(seen.insert(id), "Duplicate automation task ID")?;
        let Some(branch) = branch(row, rounds, max_revisions) else {
            continue;
        };
        let priority = match branch {
            Branch::Revision if ["reply", "firstcontact"].contains(&s(&row["kind"])) => 0,
            Branch::Guard => 1,
            _ => 2,
        };
        candidates.push((id, priority));
    }
    candidates.sort_by_key(|(id, _)| previous.get(id).copied().unwrap_or(previous.len()));
    let rotation = candidates.iter().map(|(id, _)| (*id).to_owned()).collect();
    let reserved = candidates.first().filter(|_| fair_turn).map(|(id, _)| *id);
    let fair_after = candidates
        .iter()
        .map(|(id, priority)| {
            (
                (*id).to_owned(),
                Some(*id) != reserved && *priority < 2 && candidates.len() > 1,
            )
        })
        .collect();
    let urgency: BTreeMap<_, _> = rows
        .iter()
        .map(|row| (s(&row["id"]), crate::engagements::projected_key(row)))
        .collect();
    candidates.sort_by_key(|(id, priority)| (Some(*id) != reserved, *priority, urgency[id]));
    Ok(Plan {
        order: candidates.iter().map(|(id, _)| (*id).to_owned()).collect(),
        rotation,
        fair_after,
    })
}

pub fn request(input: &Value) -> Result<Value> {
    require(
        input["schema"] == SCHEMA,
        "Invalid automation ordering schema",
    )?;
    require(
        input["rows"].is_array()
            && input["previous"].is_array()
            && input["rounds"].is_array()
            && !array(&input["rounds"]).is_empty()
            && input["fair_turn"].is_boolean(),
        "Invalid automation ordering input",
    )?;
    let plan = plan(
        array(&input["rows"]),
        array(&input["previous"]),
        array(&input["rounds"]),
        revision_limit(&input["max_revisions"])?,
        input["fair_turn"] == true,
    )?;
    Ok(object([
        ("schema", string(SCHEMA)),
        ("turn_key", string(TURN_KEY)),
        (
            "order",
            Value::Array(plan.order.into_iter().map(string).collect()),
        ),
        (
            "rotation",
            Value::Array(plan.rotation.into_iter().map(string).collect()),
        ),
        (
            "fair_after",
            Value::Object(
                plan.fair_after
                    .into_iter()
                    .map(|(id, turn)| (id, turn.into()))
                    .collect(),
            ),
        ),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn revision(id: &str, kind: &str) -> Value {
        object([
            ("id", string(id)),
            ("kind", string(kind)),
            ("state", string("bounced")),
            ("data", object([])),
        ])
    }

    #[test]
    fn revision_limit_uses_effective_counters_and_preserves_boundary_candidates() {
        let rounds = [string("improve"), string("finalize")];
        let mut rows = vec![];
        for (id, state, count, override_count) in [
            ("bounce-at", "bounced", 2, None),
            ("bounce-over", "bounced", 3, None),
            ("decision-at", "decision-recorded", 3, None),
            ("decision-over", "decision-recorded", 4, None),
            ("thread-at", "bounced", 9, Some(2.into())),
            ("thread-over", "bounced", 0, Some(3.into())),
            ("thread-null", "bounced", 9, Some(Value::Null)),
            ("thread-text", "bounced", 9, Some(string("invalid"))),
        ] {
            let mut row = revision(id, "reply");
            row["state"] = string(state);
            row["request"] = object([("inputs", object([("review_revisions", count.into())]))]);
            if let Some(count) = override_count {
                row["data"]["thread_inputs"] = object([("review_revisions", count)]);
            }
            rows.push(row);
        }
        let previous: Vec<_> = rows.iter().map(|r| r["id"].clone()).collect();
        let plan = plan(&rows, &previous, &rounds, 3, false).unwrap();
        assert_eq!(
            plan.order,
            [
                "bounce-at",
                "decision-at",
                "decision-over",
                "thread-at",
                "thread-null",
                "thread-text"
            ]
        );
        assert_eq!(plan.order, plan.rotation);
    }

    #[test]
    fn answered_shortnote_above_the_bounce_limit_can_continue_once() {
        let mut child = revision("answered-note", "shortnote");
        child["state"] = string("decision-recorded");
        child["request"] = object([("inputs", object([("review_revisions", 4.into())]))]);
        child["data"]["review"] = object([("verdict", string("PASS"))]);
        assert_eq!(branch(&child, &[], 3), Some(Branch::Revision));
        child["data"]["continuation_id"] = string("answer-continuation");
        assert_eq!(branch(&child, &[], 3), None);
    }

    #[test]
    fn unknown_submission_round_stays_a_candidate_without_failing_the_plan() {
        let rounds = [string("improve"), string("finalize")];
        let row = object([
            ("id", string("unknown-round")),
            ("kind", string("submission")),
            ("state", string("round-complete")),
            (
                "request",
                object([("inputs", object([("submission_round", string("finalize"))]))]),
            ),
            (
                "data",
                object([
                    ("result", object([("outcome", string("completed"))])),
                    ("review", object([("verdict", string("PASS"))])),
                    (
                        "thread_inputs",
                        object([("submission_round", string("unknown"))]),
                    ),
                ]),
            ),
        ]);
        assert_eq!(branch(&row, &rounds, 3), Some(Branch::Submission));
        let plan = plan(&[row, revision("mail", "reply")], &[], &rounds, 3, false).unwrap();
        assert_eq!(plan.order, ["mail", "unknown-round"]);
    }

    #[test]
    fn continuous_mail_cannot_starve_the_original_deferred_queue() {
        let rounds = [string("improve"), string("finalize")];
        let mut rows: Vec<_> = (0..5)
            .map(|i| revision(&format!("old-{i}"), "research"))
            .collect();
        let mut previous = vec![];
        let mut fair_turn = false;
        let mut served = BTreeSet::new();
        for i in 0..10 {
            rows.push(revision(&format!("mail-{i}"), "reply"));
            let plan = plan(&rows, &previous, &rounds, 3, fair_turn).unwrap();
            let id = &plan.order[0];
            if i == 0 {
                assert_eq!(id, "mail-0");
            }
            served.insert(id.clone());
            fair_turn = plan.fair_after[id];
            previous = plan
                .rotation
                .into_iter()
                .filter(|key| key != id)
                .map(string)
                .collect();
            rows.retain(|r| r["id"] != *id);
        }
        assert!((0..5).all(|i| served.contains(&format!("old-{i}"))));
    }

    #[test]
    fn rejected_and_empty_requests_never_invent_candidates() {
        let input = object([
            ("schema", string(SCHEMA)),
            ("rows", Value::Array(vec![])),
            ("previous", Value::Array(vec![string("obsolete")])),
            ("rounds", Value::Array(vec![string("improve")])),
            ("fair_turn", false.into()),
            ("max_revisions", 3.into()),
        ]);
        assert_eq!(request(&input).unwrap()["rotation"], Value::Array(vec![]));
        let mut malformed = input.clone();
        malformed["rows"] =
            Value::Array(vec![revision("same", "reply"), revision("same", "reply")]);
        assert!(request(&malformed).is_err());
        malformed = input;
        malformed["fair_turn"] = Value::Null;
        assert!(request(&malformed).is_err());
        malformed["fair_turn"] = false.into();
        for limit in [
            Value::Null,
            false.into(),
            0.into(),
            11.into(),
            outreach_canon::float(3.).unwrap(),
        ] {
            malformed["max_revisions"] = limit;
            assert_eq!(
                request(&malformed).err().unwrap().to_string(),
                "Bound review revisions to 1..10"
            );
        }
    }
}
