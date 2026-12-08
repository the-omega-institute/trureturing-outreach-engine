//! Bounded, content-free private evidence for creation reconciliation.
use crate::{Value, object};

const MAX_SKIPPED: usize = 4;
const MAX_RESPONSES: usize = 3;
pub const RECEIPT_BUDGET: usize = 50_000;
pub const RECEIPT_REQUIRED_FIELDS_TOO_LARGE: &str =
    "Short-note state required fields alone exceed the 50,000-byte release description limit";
const EVIDENCE_KEYS: &[&str] = &[
    "skipped_candidates",
    "skipped_candidates_omitted",
    "responses",
    "responses_omitted",
];

fn numeric_id(value: &Value) -> Value {
    let id = match value {
        Value::String(id) => id.clone(),
        Value::Number(id) => id.to_string(),
        _ => return Value::Null,
    };
    if id.len() <= 32 && !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) {
        id.into()
    } else {
        Value::Null
    }
}

fn summary(record: &Value) -> Value {
    object([
        ("id", numeric_id(&record["id"])),
        ("conceptrecid", numeric_id(&record["conceptrecid"])),
        (
            "state",
            match record["state"].as_str() {
                Some(state @ ("unsubmitted" | "done" | "inprogress")) => state.into(),
                Some(_) => "other".into(),
                None => Value::Null,
            },
        ),
        (
            "submitted",
            record["submitted"]
                .as_bool()
                .map_or(Value::Null, Value::Bool),
        ),
    ])
}

/// Links, metadata, file names, URLs and credential fields never enter
/// retained evidence. Unexpected state strings are represented as `other`.
pub fn response(source: &str, record: &Value) -> Value {
    let mut result = summary(record);
    result["source"] = source.into();
    result
}

/// Keep evidence even for changed/deduplicated rows, which the inventory
/// reducer may not return. Prefer rows carrying this note's keyword when the
/// account inventory is larger than the bound.
pub fn inventory(rows: &Value, matches: &Value, note_id: &str, revision: &str) -> Value {
    let mut skipped = Vec::new();
    if let (Some(rows), Some(matches)) = (rows.as_array(), matches.as_array()) {
        for (row, matches) in rows.iter().zip(matches) {
            if *matches != false {
                continue;
            }
            let mut item = summary(row);
            let keyword = Value::from(format!("trureturing-note:{note_id}"));
            item["identity_mismatch"] = if !row["metadata"]["keywords"]
                .as_array()
                .is_some_and(|keywords| keywords.contains(&keyword))
            {
                "note_keyword"
            } else if row["metadata"]["version"] != revision {
                "version"
            } else {
                // The adapter's Unicode/name-aware identity predicate failed.
                "title_or_creators"
            }
            .into();
            skipped.push(item);
        }
    }
    merge(
        &Value::Null,
        &object([("skipped_candidates", Value::Array(skipped))]),
    )
}

fn clean(item: &Value, responses: bool) -> Option<Value> {
    let mut result = summary(item);
    if responses {
        let source = item["source"].as_str()?;
        if !matches!(source, "newversion_post" | "prior_get" | "draft_get") {
            return None;
        }
        result["source"] = source.into();
    } else {
        let reason = item["identity_mismatch"].as_str()?;
        if !matches!(reason, "note_keyword" | "version" | "title_or_creators") {
            return None;
        }
        result["identity_mismatch"] = reason.into();
    }
    Some(result)
}

/// Merge only the diagnostic allowlist, including when resuming old private
/// state. Bounds apply across pages, probes, listings and repeated attempts.
pub fn merge(existing: &Value, addition: &Value) -> Value {
    let mut result = object([]);
    for (key, limit, responses) in [
        ("skipped_candidates", MAX_SKIPPED, false),
        ("responses", MAX_RESPONSES, true),
    ] {
        let mut items = Vec::new();
        let omitted_key = format!("{key}_omitted");
        let mut omitted = 0u64;
        for source in [existing, addition] {
            // High-water lower bounds, not additive event counts: a canary,
            // cached listing or resumed attempt can contain the same evidence.
            omitted = omitted.max(source[&omitted_key].as_u64().unwrap_or(0));
            for item in source[key].as_array().into_iter().flatten() {
                if let Some(item) = clean(item, responses)
                    && !items.contains(&item)
                {
                    items.push(item);
                }
            }
        }
        items.sort_by_key(|item| {
            if responses {
                item["source"] != "newversion_post"
            } else {
                item["identity_mismatch"] == "note_keyword"
            }
        });
        omitted = omitted.max(items.len().saturating_sub(limit) as u64);
        items.truncate(limit);
        if !items.is_empty() || omitted != 0 {
            result[key] = Value::Array(items);
            result[&omitted_key] = omitted.into();
        }
    }
    result
}

/// Use the exact release-body byte format for both live adapters. Only private
/// evidence is expendable; reasons, clocks, identities and delivery receipts
/// must survive even when evidence would exceed GitHub's description budget.
pub fn receipt_bytes(state: &Value) -> crate::Result<Vec<u8>> {
    use outreach_canon::{SerializeOptions, dumps};
    let mut state = state.clone();
    if let Some(versions) = state.get_mut("versions").and_then(Value::as_object_mut) {
        for entry in versions.values_mut() {
            let resolved = !entry["record_id"].is_null() || !entry["publication"].is_null();
            let evidence = if resolved {
                object([])
            } else {
                merge(&entry["discovery"], &Value::Null)
            };
            if let Some(discovery) = entry.get_mut("discovery").and_then(Value::as_object_mut) {
                for key in EVIDENCE_KEYS {
                    discovery.shift_remove(*key);
                }
                discovery.extend(evidence.as_object().unwrap().clone());
            }
        }
    }
    let encode = |value: &Value| -> crate::Result<Vec<u8>> {
        Ok((dumps(
            value,
            SerializeOptions {
                indent: Some("  "),
                sort_keys: true,
                ensure_ascii: false,
                ..Default::default()
            },
        )? + "\n")
            .into_bytes())
    };
    let mut raw = encode(&state)?;
    if raw.len() > RECEIPT_BUDGET {
        if let Some(versions) = state.get_mut("versions").and_then(Value::as_object_mut) {
            for entry in versions.values_mut() {
                if let Some(discovery) = entry.get_mut("discovery").and_then(Value::as_object_mut) {
                    for key in EVIDENCE_KEYS {
                        discovery.shift_remove(*key);
                    }
                }
            }
        }
        raw = encode(&state)?;
    }
    if raw.len() > RECEIPT_BUDGET {
        return Err(outreach_canon::Error::new(
            RECEIPT_REQUIRED_FIELDS_TOO_LARGE,
        ));
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::{CanonValue, SerializeOptions, dumps};

    #[test]
    fn diagnostics_are_bounded_redacted_and_keep_the_inherited_revision_row() {
        let record = CanonValue::parse(r#"{"id":8,"conceptrecid":100,"submitted":false,"state":"unsubmitted","links":{"latest_draft":"https://example.invalid/?access_token=SECRET","bucket":"SECRET"},"metadata":{"keywords":["trureturing-note:example"],"version":"2","title":"SECRET","description":"SECRET"},"files":[{"url":"SECRET"}],"token":"SECRET"}"#).unwrap().into_value();
        let mut rows: Vec<_> = (1000..1100).map(|id| object([("id", id.into())])).collect();
        rows.push(record.clone());
        let inventory = inventory(
            &Value::Array(rows),
            &Value::Array(vec![false.into(); 101]),
            "example",
            "7",
        );
        assert_eq!(
            inventory["skipped_candidates"].as_array().unwrap().len(),
            MAX_SKIPPED
        );
        assert_eq!(inventory["skipped_candidates"][0]["id"], "8");
        assert_eq!(
            inventory["skipped_candidates"][0]["identity_mismatch"],
            "version"
        );
        let mut evidence = merge(
            &inventory,
            &object([(
                "responses",
                Value::Array(vec![response("newversion_post", &record)]),
            )]),
        );
        for id in 1..100 {
            evidence = merge(
                &evidence,
                &object([(
                    "responses",
                    Value::Array(vec![response("prior_get", &object([("id", id.into())]))]),
                )]),
            );
        }
        assert_eq!(
            evidence["responses"].as_array().unwrap().len(),
            MAX_RESPONSES
        );
        assert_eq!(evidence["responses"][0]["source"], "newversion_post");
        assert!(evidence["responses_omitted"].as_u64().unwrap() > 0);
        let encoded = dumps(&evidence, SerializeOptions::default()).unwrap();
        assert!(!encoded.contains("SECRET"));
        assert!(!encoded.contains("https:"));
        assert!(!encoded.contains("metadata"));
        assert_eq!(merge(&evidence, &evidence), evidence);
        assert!(!encoded.contains("link_keys"));
    }

    #[test]
    fn evidence_never_displaces_identity_clocks_or_mathesis_at_the_byte_boundary() {
        for limit in [RECEIPT_BUDGET - 1, RECEIPT_BUDGET, RECEIPT_BUDGET + 1] {
            let mut state = object([
                ("padding", "".into()),
                (
                    "versions",
                    object([(
                        "7",
                        object([
                            ("phase", "needs_attention".into()),
                            ("requested_at", "2026-12-08T12:00:00Z".into()),
                            ("creation_retry_attempted_at", Value::Null),
                            ("discovery", object([("reason", "read_error".into())])),
                            (
                                "mathesis",
                                object([("submission_id", "synthetic-receipt".into())]),
                            ),
                        ]),
                    )]),
                ),
            ]);
            let size = receipt_bytes(&state).unwrap().len();
            state["padding"] = "x".repeat(limit - size).into();
            let expected = state.clone();
            // Legacy state may contain many large link-key lists. Normalize
            // and then remove evidence if even the compact projection is too big.
            state["versions"]["7"]["discovery"]["responses"] = Value::Array(
                (1..9)
                    .map(|id| {
                        let mut item = response("prior_get", &object([("id", id.into())]));
                        item["link_keys"] = Value::Array(vec![Value::from("k".repeat(64)); 32]);
                        item
                    })
                    .collect(),
            );
            if limit <= RECEIPT_BUDGET {
                let raw = receipt_bytes(&state).unwrap();
                assert_eq!(raw.len(), limit);
                assert_eq!(
                    CanonValue::parse(std::str::from_utf8(&raw).unwrap())
                        .unwrap()
                        .into_value(),
                    expected
                );
            } else {
                assert_eq!(
                    receipt_bytes(&state).unwrap_err().to_string(),
                    RECEIPT_REQUIRED_FIELDS_TOO_LARGE
                );
            }
        }
    }

    #[test]
    fn resolved_versions_clear_evidence_and_other_fields_are_untouched() {
        let evidence = object([(
            "responses",
            Value::Array(vec![response(
                "newversion_post",
                &object([("id", 8.into())]),
            )]),
        )]);
        let mut versions = object([]);
        for (number, field) in [("1", "record_id"), ("2", "publication")] {
            versions[number] = object([(field, 8.into()), ("discovery", evidence.clone())]);
        }
        versions["3"] = object([("phase", "creating".into())]);
        let state = object([("versions", versions)]);
        let cleaned =
            CanonValue::parse(std::str::from_utf8(&receipt_bytes(&state).unwrap()).unwrap())
                .unwrap()
                .into_value();
        assert_eq!(cleaned["versions"]["1"]["discovery"], object([]));
        assert_eq!(cleaned["versions"]["2"]["discovery"], object([]));
        assert_eq!(cleaned["versions"]["3"], state["versions"]["3"]);
        assert_eq!(receipt_bytes(&object([])).unwrap(), b"{}\n");
    }
}
