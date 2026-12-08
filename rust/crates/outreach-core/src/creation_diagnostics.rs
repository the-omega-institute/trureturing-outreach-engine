//! Bounded, content-free private evidence for creation reconciliation.
use crate::{Value, object};

const MAX_SKIPPED: usize = 20;
const MAX_RESPONSES: usize = 8;
const MAX_LINK_KEYS: usize = 32;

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

fn safe_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 64
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
}

/// Link values, metadata, file names, URLs and credential fields never enter
/// retained evidence. Unexpected state strings are represented as `other`.
pub fn response(source: &str, record: &Value) -> Value {
    let mut result = summary(record);
    result["source"] = source.into();
    let mut keys: Vec<_> = record["links"]
        .as_object()
        .into_iter()
        .flat_map(|links| links.keys())
        .filter(|key| safe_key(key))
        .cloned()
        .collect();
    keys.sort();
    keys.truncate(MAX_LINK_KEYS);
    result["link_keys"] = Value::Array(keys.into_iter().map(Value::from).collect());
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
        let mut keys: Vec<_> = item["link_keys"]
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .filter(|key| safe_key(key))
            .map(Value::from)
            .collect();
        keys.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
        keys.dedup();
        keys.truncate(MAX_LINK_KEYS);
        result["link_keys"] = Value::Array(keys);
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
            omitted = omitted.saturating_add(source[&omitted_key].as_u64().unwrap_or(0));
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
        omitted = omitted.saturating_add(items.len().saturating_sub(limit) as u64);
        items.truncate(limit);
        if !items.is_empty() || omitted != 0 {
            result[key] = Value::Array(items);
            result[&omitted_key] = omitted.into();
        }
    }
    result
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
        assert_eq!(
            merge(&evidence, &evidence)["responses"],
            evidence["responses"]
        );
    }
}
