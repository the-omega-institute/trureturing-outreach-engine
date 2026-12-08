//! Operator reads share a committed checkpoint; the coordinator still reads live.
//! Adapters supply an admission observation from the operation's existing gates.
//! This is read planning only: no plan authorizes an input at coordinator ingest.
use crate::{Value, object};
use outreach_canon::{Error, Result};

pub fn request(input: &Value) -> Result<Value> {
    match input["operation"].as_str() {
        Some("select") => {
            let pointer = &input["pointer"];
            if pointer["schema_version"] != 1 {
                return Err(Error::new("Unknown control ledger"));
            }
            let history = match pointer.get("run_history") {
                None => &[][..],
                Some(value) => value
                    .as_array()
                    .ok_or_else(|| Error::new("Invalid committed snapshot history"))?,
            };
            let committed = history.first();
            let snapshot = committed.unwrap_or(&pointer["snapshot"]);
            if !snapshot.is_null() {
                let name = snapshot["name"].as_str().unwrap_or("");
                let sha = snapshot["sha256"].as_str().unwrap_or("");
                if !name.starts_with("state-")
                    || !name.ends_with(".sqlite3")
                    || !name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                    || sha.len() != 64
                    || !sha
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(Error::new("Invalid operator snapshot descriptor"));
                }
            } else if committed.is_some() {
                return Err(Error::new("Invalid committed snapshot descriptor"));
            }
            Ok(object([
                ("snapshot", snapshot.clone()),
                ("committed", committed.is_some().into()),
            ]))
        }
        Some("probe") => {
            let committed = input["committed"]
                .as_bool()
                .ok_or_else(|| Error::new("Missing snapshot source"))?;
            let accepted = input["accepted"]
                .as_bool()
                .ok_or_else(|| Error::new("Missing admission observation"))?;
            Ok((committed && !accepted).into())
        }
        _ => Err(Error::new("Unknown operator snapshot operation")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn descriptor(name: &str) -> Value {
        object([("name", name.into()), ("sha256", "a".repeat(64).into())])
    }

    #[test]
    fn committed_selection_is_stable_as_the_live_pointer_moves() {
        let committed = descriptor("state-committed.sqlite3");
        for live in ["state-tick-1.sqlite3", "state-tick-2.sqlite3"] {
            let pointer = object([
                ("schema_version", 1.into()),
                ("snapshot", descriptor(live)),
                ("run_history", Value::Array(vec![committed.clone()])),
            ]);
            let plan = request(&object([
                ("operation", "select".into()),
                ("pointer", pointer),
            ]))
            .unwrap();
            assert_eq!(plan["snapshot"], committed);
            assert_eq!(plan["committed"], true);
        }
    }

    #[test]
    fn bootstrap_uses_live_and_invalid_committed_hash_fails_closed() {
        let mut pointer = object([
            ("schema_version", 1.into()),
            ("snapshot", descriptor("state-live.sqlite3")),
        ]);
        let select = |pointer| {
            request(&object([
                ("operation", "select".into()),
                ("pointer", pointer),
            ]))
        };
        assert_eq!(select(pointer.clone()).unwrap()["committed"], false);
        pointer["run_history"] = Value::Array(vec![object([("name", "state-bad.sqlite3".into())])]);
        assert!(select(pointer).is_err());
    }

    #[test]
    fn only_unavailable_admission_in_a_committed_read_requests_live() {
        for committed in [false, true] {
            for accepted in [false, true] {
                assert_eq!(
                    request(&object([
                        ("operation", "probe".into()),
                        ("committed", committed.into()),
                        ("accepted", accepted.into()),
                    ]))
                    .unwrap(),
                    Value::from(committed && !accepted)
                );
            }
        }
    }
}
