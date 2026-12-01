//! Reduce overlapping search-index pages without weakening candidate fences.
use crate::{Result, Value, object};
use outreach_canon::{Error, SerializeOptions, dumps, sha256};

/// `seen` is ephemeral traversal state, never a retained or cross-run cache.
/// The adapter retains these row indices for its existing identity checks.
pub fn page(rows: &Value, seen: &Value) -> Result<Value> {
    let mut seen = seen
        .as_object()
        .ok_or_else(|| Error::new("inventory traversal state must be an object"))?
        .clone();
    let mut indices = Vec::new();
    let mut duplicates = 0u64;
    let mut reason = Value::Null;
    if let Some(rows) = rows.as_array().filter(|rows| rows.len() <= 100) {
        for (index, row) in rows.iter().enumerate() {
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
            let fingerprint = Value::from(sha256(encoded.as_bytes()));
            if let Some(previous) = seen.get(&id) {
                if previous == &fingerprint {
                    duplicates += 1;
                    continue;
                }
                // Retain the changed row too: a newly visible matching identity
                // must reach reconciliation even when this page is incomplete.
                indices.push(Value::from(index));
                reason = "duplicate_conflict".into();
                break;
            }
            seen.insert(id, fingerprint);
            indices.push(Value::from(index));
        }
    } else {
        reason = "malformed".into();
    }
    Ok(object([
        ("indices", Value::Array(indices)),
        ("seen", Value::Object(seen)),
        ("duplicate_rows", duplicates.into()),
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
        ).unwrap();
        let next = page(
            &parse(r#"[{"id":"1","metadata":{"version":"1","title":"Example"},"submitted":true,"state":"done","links":{}},{"id":2,"metadata":{},"submitted":false}]"#),
            &first["seen"],
        ).unwrap();
        assert_eq!(next["indices"], parse("[1]"));
        assert_eq!(next["duplicate_rows"], 1);
        assert!(next["reason"].is_null());
    }

    #[test]
    fn changed_metadata_or_state_stays_incomplete_and_retains_the_changed_row() {
        let row = parse(r#"{"id":1,"metadata":{},"submitted":false,"state":"unsubmitted"}"#);
        let first = page(&Value::Array(vec![row.clone()]), &object([])).unwrap();
        for (key, value) in [
            (
                "metadata",
                parse(r#"{"keywords":["trureturing-note:example"]}"#),
            ),
            ("submitted", true.into()),
            ("state", "done".into()),
        ] {
            let mut changed = row.clone();
            changed[key] = value;
            let next = page(&Value::Array(vec![changed]), &first["seen"]).unwrap();
            assert_eq!(next["reason"], "duplicate_conflict");
            assert_eq!(next["indices"], parse("[0]"));
        }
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
                page(&parse(rows), &object([])).unwrap()["reason"],
                "malformed"
            );
        }
    }
}
