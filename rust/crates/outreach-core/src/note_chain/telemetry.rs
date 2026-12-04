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
    let mut policy = parse_unique(include_str!("policy.json")).expect("Embedded note-chain policy");
    policy["artifact_bytes"] = ARTIFACT_BYTES.into();
    policy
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
        ("completed", input["completed"].as_u64().unwrap_or(0).into()),
    ]);
    let mut candidates = vec![];
    let mut seen = BTreeSet::new();
    let mut bytes = 1024; // Bounded aggregate fields, framing and omission count.
    let mut omitted = 0_u64;
    // Adapter failures can carry raw IDs. Normalize both sides here with the
    // same rule as reducer summaries, so an unsafe ID is never null or deferred
    // a second time under its original spelling.
    let records: Vec<_> = array(&input["candidates"])
        .iter()
        .map(|record| {
            let mut record = record.clone();
            record["note_id"] = blocked::summary_id(&record["note_id"]);
            record
        })
        .collect();
    let completed: BTreeSet<_> = records.iter().map(|v| s(&v["note_id"])).collect();
    let deferred: Vec<_> = array(&input["planned"])
        .iter()
        .map(blocked::summary_id)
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
    for record in records.iter().chain(&deferred) {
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
            && cache["result_hash"] == crate::note_chain::result_hash(row)?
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
    fn unsafe_ids_are_stable_distinct_and_match_planned_deferrals() {
        let ids = [
            "synthetic-ascii",
            "笔记甲",
            "笔记乙",
            "-leading",
            "_leading",
            ".leading",
        ];
        let records: Vec<_> = ids[..3]
            .iter()
            .map(|id| {
                blocked::summary(
                    &object([("id", string(*id))]),
                    &Value::Null,
                    "claimed",
                    &Value::Null,
                )
            })
            .collect();
        assert_eq!(records[0]["note_id"], ids[0]);
        assert_ne!(records[1]["note_id"], records[2]["note_id"]);
        assert!(records.iter().all(|r| r["note_id"].is_string()));
        let mut raw = records[0].clone();
        raw["note_id"] = string(ids[3]);
        let input = object([
            (
                "planned",
                Value::Array(ids.into_iter().map(string).collect()),
            ),
            (
                "candidates",
                Value::Array(records.into_iter().chain([raw]).collect()),
            ),
            ("completed", 100_000.into()),
        ]);
        let first = report(&input).unwrap();
        assert_eq!(first, report(&input).unwrap());
        assert_eq!(first["counts"]["claimed"], 4);
        assert_eq!(first["counts"]["deferred"], 2);
        assert_eq!(first["counts"]["completed"], 100_000);
        let records = array(&first["artifact"]["candidates"]);
        assert_eq!(records.len(), ids.len());
        let distinct: BTreeSet<_> = records.iter().map(|r| s(&r["note_id"])).collect();
        assert_eq!(distinct.len(), ids.len());
        assert!(!distinct.contains(""));
        // Completed totals add no candidate records, even for a large history.
        assert_eq!(first["artifact"]["omitted_candidates"], 0);
    }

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
