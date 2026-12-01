//! Reduce overlapping search-index pages without weakening candidate fences.
use crate::{Result, Value, object};
use outreach_canon::{Error, SerializeOptions, dumps, sha256};

/// `seen` is ephemeral traversal state, never a retained or cross-run cache.
/// The adapter retains these row indices for its existing identity checks.
/// `identity_matches` carries the adapter's full identity predicate per row;
/// the reducer must retain both versions' results across overlapping pages.
pub fn page(rows: &Value, seen: &Value, identity_matches: &Value) -> Result<Value> {
    let mut seen = seen
        .as_object()
        .ok_or_else(|| Error::new("inventory traversal state must be an object"))?
        .clone();
    let mut indices = Vec::new();
    let mut duplicates = 0u64;
    let mut changed_unrelated = 0u64;
    let mut reason = Value::Null;
    if let Some(rows) = rows.as_array().filter(|rows| rows.len() <= 100) {
        let matches = identity_matches
            .as_array()
            .filter(|matches| matches.len() == rows.len() && matches.iter().all(Value::is_boolean))
            .ok_or_else(|| Error::new("inventory needs an identity predicate for every row"))?;
        for (index, row) in rows.iter().enumerate() {
            let matches_identity = matches[index].as_bool().unwrap();
            let id = match &row["id"] {
                Value::String(id) => id.clone(),
                Value::Number(id) => id.to_string(),
                _ => String::new(),
            };
            if id.is_empty()
                || id.starts_with('0')
                || !id.bytes().all(|b| b.is_ascii_digit())
                || !row["metadata"].is_object()
                || !matches!(row["submitted"], Value::Bool(_))
            {
                reason = "malformed".into();
                break;
            }
            // Links and other transport fields may change between reads. All
            // identity-bearing metadata and both remote state fields must agree.
            let signature = object([
                ("metadata", row["metadata"].clone()),
                ("submitted", row["submitted"].clone()),
                ("state", row["state"].clone()),
            ]);
            let encoded = dumps(
                &signature,
                SerializeOptions {
                    sort_keys: true,
                    ..Default::default()
                },
            )?;
            let fingerprint = sha256(encoded.as_bytes());
            if let Some(previous) = seen.get(&id) {
                let previous_matches = previous["matches_identity"].as_bool().ok_or_else(|| {
                    Error::new("inventory state needs the previous identity result")
                })?;
                let previous_fingerprint = previous["fingerprint"]
                    .as_str()
                    .ok_or_else(|| Error::new("inventory state needs the previous fingerprint"))?;
                if previous_fingerprint == fingerprint && previous_matches == matches_identity {
                    duplicates += 1;
                    continue;
                }
                if previous_matches || matches_identity {
                    // Retain the changed row too: a newly visible matching
                    // identity must reach reconciliation even when incomplete.
                    indices.push(Value::from(index));
                    reason = "duplicate_conflict".into();
                    break;
                }
                changed_unrelated += 1;
            } else {
                indices.push(Value::from(index));
            }
            // Unrelated changes cannot be candidates. Count them separately,
            // without counting the same ID as a skip again, and track the new
            // fingerprint so later repeats are still deduplicated.
            seen.insert(
                id,
                object([
                    ("fingerprint", fingerprint.into()),
                    ("matches_identity", matches_identity.into()),
                ]),
            );
        }
    } else {
        reason = "malformed".into();
    }
    Ok(object([
        ("indices", Value::Array(indices)),
        ("seen", Value::Object(seen)),
        ("duplicate_rows", duplicates.into()),
        ("changed_unrelated_rows", changed_unrelated.into()),
        ("reason", reason),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::CanonValue;

    fn parse(raw: &str) -> Value {
        CanonValue::parse(raw).unwrap().into_value()
    }

    #[test]
    fn overlapping_pages_deduplicate_equivalent_metadata_and_numeric_ids() {
        let first = page(
            &parse(r#"[{"id":1,"metadata":{"title":"Example","version":"1"},"submitted":true,"state":"done"}]"#),
            &object([]),
            &parse("[true]"),
        ).unwrap();
        let next = page(
            &parse(r#"[{"id":"1","metadata":{"version":"1","title":"Example"},"submitted":true,"state":"done","links":{}},{"id":2,"metadata":{},"submitted":false}]"#),
            &first["seen"],
            &parse("[true,false]"),
        ).unwrap();
        assert_eq!(next["indices"], parse("[1]"));
        assert_eq!(next["duplicate_rows"], 1);
        assert!(next["reason"].is_null());
    }

    #[test]
    fn changed_rows_fence_when_either_version_matches_identity() {
        let row = parse(r#"{"id":1,"metadata":{},"submitted":false,"state":"unsubmitted"}"#);
        for (before, after) in [(true, true), (true, false), (false, true)] {
            let first = page(
                &Value::Array(vec![row.clone()]),
                &object([]),
                &Value::Array(vec![before.into()]),
            )
            .unwrap();
            for (key, value) in [
                ("metadata", parse(r#"{"title":"Changed example"}"#)),
                ("submitted", true.into()),
                ("state", "done".into()),
            ] {
                let mut changed = row.clone();
                changed[key] = value;
                let next = page(
                    &Value::Array(vec![changed]),
                    &first["seen"],
                    &Value::Array(vec![after.into()]),
                )
                .unwrap();
                assert_eq!(next["reason"], "duplicate_conflict");
                assert_eq!(next["indices"], parse("[0]"));
                assert_eq!(next["changed_unrelated_rows"], 0);
            }
        }
    }

    #[test]
    fn unrelated_changes_are_counted_and_allow_the_rest_of_the_page() {
        let row = parse(r#"{"id":1,"metadata":{},"submitted":false,"state":"unsubmitted"}"#);
        let first = page(
            &Value::Array(vec![row.clone()]),
            &object([]),
            &parse("[false]"),
        )
        .unwrap();
        for (key, value) in [
            ("metadata", parse(r#"{"title":"Other example"}"#)),
            ("submitted", true.into()),
            ("state", "done".into()),
        ] {
            let mut changed = row.clone();
            changed[key] = value;
            let tail = parse(r#"{"id":2,"metadata":{},"submitted":false}"#);
            let next = page(
                &Value::Array(vec![changed.clone(), tail]),
                &first["seen"],
                &parse("[false,true]"),
            )
            .unwrap();
            assert!(next["reason"].is_null());
            assert_eq!(next["changed_unrelated_rows"], 1);
            assert_eq!(next["duplicate_rows"], 0);
            assert_eq!(next["indices"], parse("[1]"));
            let repeated = page(
                &Value::Array(vec![changed]),
                &next["seen"],
                &parse("[false]"),
            )
            .unwrap();
            assert!(repeated["reason"].is_null());
            assert_eq!(repeated["duplicate_rows"], 1);
            assert_eq!(repeated["changed_unrelated_rows"], 0);
        }
    }

    #[test]
    fn missing_or_invalid_identity_results_cannot_supply_absence() {
        let rows = parse(r#"[{"id":1,"metadata":{},"submitted":false}]"#);
        for matches in ["null", "[]", "[null]", "[0]", "[false,false]"] {
            assert!(page(&rows, &object([]), &parse(matches)).is_err());
        }
        let invalid_seen = parse(r#"{"1":"legacy-fingerprint-without-identity"}"#);
        assert!(page(&rows, &invalid_seen, &parse("[false]")).is_err());
    }

    #[test]
    fn malformed_rows_and_pages_cannot_supply_absence() {
        for rows in [
            "{}",
            "[null]",
            "[true]",
            "[{\"id\":true}]",
            "[{\"id\":0,\"metadata\":{},\"submitted\":false}]",
        ] {
            assert_eq!(
                page(&parse(rows), &object([]), &parse("[false]")).unwrap()["reason"],
                "malformed"
            );
        }
    }
}
