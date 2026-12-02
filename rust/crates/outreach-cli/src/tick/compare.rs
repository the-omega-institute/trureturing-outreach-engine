//! Snapshot evidence comparison. A ledger handle is not a provider receipt.
use super::inventory;
use outreach_canon::{Result, Value};
use outreach_core::{array, object, s, string};
use std::collections::{BTreeMap, BTreeSet};

/// Report N contains the immutable start inventory; N+1 supplies observations.
/// No equality of state/handles is promoted to verified delivery or publication.
pub fn compare(report: &Value, next: &Value) -> Result<Value> {
    if report["schema_version"] != "outreach-shadow.v1"
        || !outreach_core::validation::hex(&report["snapshot_sha256"], 64)
        || !["baseline", "transitions", "actions"]
            .iter()
            .all(|k| report[*k].is_array())
    {
        return Err(outreach_canon::Error::new(
            "Expected a snapshot-bound outreach-shadow.v1 report",
        ));
    }
    let current = inventory(next)?;
    let key = |v: &Value| (s(&v["table"]).to_owned(), s(&v["key"]).to_owned());
    let start: BTreeMap<_, _> = array(&report["baseline"])
        .iter()
        .map(|v| (key(v), v))
        .collect();
    let end: BTreeMap<_, _> = current.iter().map(|v| (key(v), v)).collect();
    let mut observations = vec![];
    let mut matched = BTreeSet::new();
    let mut final_changes = BTreeMap::new();
    for change in array(&report["transitions"]) {
        final_changes.insert(key(change), change);
    }
    for intended in final_changes.values() {
        let identity = key(intended);
        let observed = end.get(&identity).copied().unwrap_or(&Value::Null);
        let observed_digest = if observed.is_null() {
            outreach_canon::digest(&Value::Null)?
        } else {
            s(&observed["sha256"]).into()
        };
        let agree = intended["after_sha256"] == observed_digest;
        matched.insert(identity);
        observations.push(object([
            ("stage",intended["stage"].clone()), ("task_id",intended["task_id"].clone()),
            ("table",intended["table"].clone()), ("key",intended["key"].clone()),
            ("status",string(if agree {"agreement"} else {"difference"})),
            ("expected_state",intended["after_state"].clone()), ("observed_state",observed["state"].clone()),
            ("state_agrees",(intended["after_state"] == observed["state"]).into()),
            ("handles_agree",(intended["handles_after"] == if observed.is_null() { object([]) } else { observed["handles"].clone() }).into()),
            ("expected_handles",intended["handles_after"].clone()), ("observed_handles",observed["handles"].clone()),
            ("reason",string(if agree {"Snapshot cell projection agrees; provider receipt remains unverified"} else {"Projected shadow cells differ; compare clock, input window, provider observations and coverage gaps"})),
        ]));
    }
    for identity in start.keys().chain(end.keys()).collect::<BTreeSet<_>>() {
        if matched.contains(identity) {
            continue;
        }
        let a = start.get(identity).copied().unwrap_or(&Value::Null);
        let b = end.get(identity).copied().unwrap_or(&Value::Null);
        if a["sha256"] == b["sha256"] {
            continue;
        }
        let task = if b.is_null() {
            &a["task_id"]
        } else {
            &b["task_id"]
        };
        let stages: Vec<_> = array(&report["coverage_gaps"])
            .iter()
            .filter(|g| array(&g["task_ids"]).contains(task))
            .map(|g| g["stage"].clone())
            .collect();
        observations.push(object([
            ("stage", string("unattributed")),
            ("candidate_uncovered_stages", Value::Array(stages)),
            ("task_id", task.clone()),
            ("table", string(&identity.0)),
            ("key", string(&identity.1)),
            ("status", string("python-only")),
            ("before_state", a["state"].clone()),
            ("observed_state", b["state"].clone()),
            ("observed_handles", b["handles"].clone()),
        ]));
    }
    // A request never sent by shadow cannot be established from a state change.
    let requests = array(&report["actions"])
        .iter()
        .map(|a| {
            object([
                ("stage", a["stage"].clone()),
                ("task_id", a["task_id"].clone()),
                ("endpoint", a["endpoint"].clone()),
                ("method", a["method"].clone()),
                ("idempotency_key", a["idempotency_key"].clone()),
                ("body_sha256", a["body_sha256"].clone()),
                ("status", string("provider-receipt-unverified")),
            ])
        })
        .collect();
    let agreements = observations
        .iter()
        .filter(|r| r["status"] == "agreement")
        .count();
    let differences = observations.len() - agreements;
    Ok(object([
        ("schema_version", string("outreach-shadow-comparison.v1")),
        ("agreements", agreements.into()),
        ("differences", differences.into()),
        ("acceptance_complete", false.into()),
        ("observations", Value::Array(observations)),
        ("requests", Value::Array(requests)),
        ("stage_history", report["transitions"].clone()),
        ("coverage_gaps", report["coverage_gaps"].clone()),
        (
            "expected_python_differences",
            report["expected_python_differences"].clone(),
        ),
        (
            "evidence_limit",
            string(
                "N+1 can establish ledger transitions/recorded handles, not exact provider request bytes, causality or verified external receipts. Use the same input window and actual receipt readback for acceptance.",
            ),
        ),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tick::changes;
    #[test]
    fn compares_handles_and_never_infers_a_provider_receipt() {
        let table = |state: &str| {
            object([(
                "tasks",
                object([
                    ("primary_key", Value::Array(vec![string("id")])),
                    (
                        "rows",
                        Value::Array(vec![object([
                            ("id", string("t1")),
                            ("state", string(state)),
                            ("data", object([("agent_id", string("original-agent"))])),
                        ])]),
                    ),
                ]),
            )])
        };
        let a = table("queued");
        let b = table("provisioning");
        let report = object([
            ("schema_version", string("outreach-shadow.v1")),
            ("snapshot_sha256", string("a".repeat(64))),
            ("baseline", Value::Array(inventory(&a).unwrap())),
            (
                "transitions",
                Value::Array(changes(&a, &b, "advance").unwrap()),
            ),
            (
                "actions",
                Value::Array(vec![object([
                    ("stage", string("advance")),
                    ("task_id", string("t1")),
                ])]),
            ),
        ]);
        let result = compare(&report, &b).unwrap();
        assert_eq!(result["agreements"], 1);
        assert_eq!(
            result["requests"][0]["status"],
            "provider-receipt-unverified"
        );
        assert_eq!(result["acceptance_complete"], false);
        assert_eq!(compare(&report, &a).unwrap()["differences"], 1);
    }
    #[test]
    fn final_stage_projection_and_deleted_rows_compare_without_false_differences() {
        let table = |value: &str| {
            object([(
                "pipeline_state",
                object([
                    ("primary_key", Value::Array(vec![string("key")])),
                    (
                        "rows",
                        Value::Array(if value.is_empty() {
                            vec![]
                        } else {
                            vec![object([
                                ("key", string("tick_deferred")),
                                ("payload", string(value)),
                            ])]
                        }),
                    ),
                ]),
            )])
        };
        let a = table("before");
        let b = table("middle");
        let c = table("");
        let mut transitions = changes(&a, &b, "delivery").unwrap();
        transitions.extend(changes(&b, &c, "final-save").unwrap());
        let report = object([
            ("schema_version", string("outreach-shadow.v1")),
            ("snapshot_sha256", string("a".repeat(64))),
            ("baseline", Value::Array(inventory(&a).unwrap())),
            ("transitions", Value::Array(transitions)),
            ("actions", Value::Array(vec![])),
        ]);
        let result = compare(&report, &c).unwrap();
        assert_eq!(result["agreements"], 1);
        assert_eq!(result["differences"], 0);
        assert_eq!(result["observations"][0]["stage"], "final-save");
        assert_eq!(result["observations"][0]["handles_agree"], true);
    }
}
