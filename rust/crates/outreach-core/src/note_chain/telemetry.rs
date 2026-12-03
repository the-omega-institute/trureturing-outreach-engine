//! Public output is aggregate-only. Detailed candidates stay in a bounded,
//! valid JSON artifact on the private run-log retention channel.
use super::*;
use std::collections::BTreeSet;

pub const ARTIFACT_BYTES: usize = 2 * 1024 * 1024;
const REASONS: &[&str] = &[
    "privacy",
    "prior-work",
    "joint-work",
    "family-hold",
    "publication-decision",
    "deliver-mode",
    "owner-authorship",
    "existing-executor",
    "review-binding",
    "validation",
    "observation-unavailable",
];
pub fn policy() -> Value {
    object([
        ("budget_seconds", 10.into()),
        ("artifact_bytes", ARTIFACT_BYTES.into()),
    ])
}
fn reasons() -> Value {
    Value::Object(REASONS.iter().map(|r| ((*r).into(), 0.into())).collect())
}
fn increment(counts: &mut Value, key: &str) {
    counts[key] = (counts[key].as_u64().unwrap_or(0) + 1).into();
}
pub fn report(input: &Value) -> Result<Value> {
    let mut counts = object([
        ("would-deliver", 0.into()),
        ("refused", reasons()),
        ("deferred", 0.into()),
        ("claimed", 0.into()),
    ]);
    let mut candidates = vec![];
    let mut seen = BTreeSet::new();
    let mut bytes = 1024; // Bounded aggregate fields, framing and omission count.
    let mut omitted = 0_u64;
    let completed: BTreeSet<_> = array(&input["candidates"])
        .iter()
        .map(|v| s(&v["note_id"]))
        .collect();
    let deferred: Vec<_> = array(&input["planned"])
        .iter()
        .filter(|id| !completed.contains(s(id)))
        .map(|id| {
            blocked::summary(
                &object([("id", id.clone())]),
                &Value::Null,
                "deferred",
                &Value::Null,
            )
        })
        .collect();
    for record in array(&input["candidates"]).iter().chain(&deferred) {
        require(
            seen.insert(s(&record["note_id"]).to_owned()),
            "Duplicate shadow candidate",
        )?;
        let outcome = s(&record["outcome"]);
        if outcome == "refused" {
            let reason = s(&record["reason"]);
            require(REASONS.contains(&reason), "Unknown shadow reason")?;
            increment(&mut counts["refused"], reason);
        } else {
            require(
                ["would-deliver", "deferred", "claimed"].contains(&outcome),
                "Unknown shadow outcome",
            )?;
            increment(&mut counts, outcome);
        }
        let size = outreach_canon::canonical(record)?.len() + 1;
        if bytes + size <= ARTIFACT_BYTES {
            candidates.push(record.clone());
            bytes += size;
        } else {
            omitted += 1;
        }
    }
    let artifact = object([
        ("schema", string("outreach.note-chain-shadow.v1")),
        ("counts", counts.clone()),
        ("omitted_candidates", omitted.into()),
        ("candidates", Value::Array(candidates)),
    ]);
    require(
        outreach_canon::canonical(&artifact)?.len() <= ARTIFACT_BYTES,
        "Shadow artifact exceeds bound",
    )?;
    Ok(object([("counts", counts), ("artifact", artifact)]))
}
pub fn refusal_counts(input: &Value) -> Result<Value> {
    let mut counts = reasons();
    for entry in array(&input["cached"]) {
        let row = &entry["row"];
        let cache = &entry["cache"];
        let reason = s(&cache["shadow"]["reason"]);
        if cache["shadow"]["outcome"] == "refused"
            && REASONS.contains(&reason)
            && cache["result_hash"] == digest(&row["data"]["result"])?
            && cache["review_hash"] == digest(&row["data"]["review"])?
            && cache["workflow_hash"] == row["request"]["workflow_hash"]
            && cache["claim_hash"] == digest(&row["data"]["note_chain"])?
        {
            increment(&mut counts, reason);
        }
    }
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_artifact_counts_even_omitted_and_deferred_candidates() {
        let record = |id: &str, reason: &str, envelope: Value| {
            blocked::summary(
                &object([("id", string(id))]),
                &Value::Null,
                reason,
                &envelope,
            )
        };
        let report = report(&object([
            ("planned", Value::Array(vec![string("synthetic-deferred")])),
            (
                "candidates",
                Value::Array(vec![
                    record("synthetic-private", "privacy", Value::Null),
                    record("synthetic-claimed", "claimed", Value::Null),
                    record(
                        "synthetic-ready",
                        "would-deliver",
                        string("x".repeat(ARTIFACT_BYTES)),
                    ),
                ]),
            ),
        ]))
        .unwrap();
        assert_eq!(report["counts"]["refused"]["privacy"], 1);
        assert_eq!(report["counts"]["deferred"], 1);
        assert_eq!(report["counts"]["claimed"], 1);
        assert_eq!(report["counts"]["would-deliver"], 1);
        assert_eq!(report["artifact"]["omitted_candidates"], 1);
        assert!(
            outreach_canon::canonical(&report["artifact"])
                .unwrap()
                .len()
                <= ARTIFACT_BYTES
        );
        assert!(
            !outreach_canon::canonical(&report["counts"])
                .unwrap()
                .contains("synthetic")
        );
    }
}
