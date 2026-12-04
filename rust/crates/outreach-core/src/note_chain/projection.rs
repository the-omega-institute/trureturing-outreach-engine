//! Digests supplied by the mechanical snapshot adapter describe original bytes,
//! before payload trimming. Raw snapshots continue to use the original paths.
use super::*;

pub(crate) fn result_hash(row: &Value) -> Result<String> {
    match row["_note_chain_projection"].get("result_hash") {
        Some(hash) => {
            require(hex(hash, 64), "Invalid projected result digest")?;
            Ok(s(hash).to_owned())
        }
        None => {
            require(
                row.get("_note_chain_projection").is_none(),
                "Missing projected result digest",
            )?;
            digest(&row["data"]["result"])
        }
    }
}

pub(crate) fn previous_matches(request: &Value, parent: &Value) -> Result<bool> {
    let previous = request["_note_chain_projection"].get("previous_result_equality_hash");
    let result = parent["_note_chain_projection"].get("result_equality_hash");
    match (previous, result) {
        (None, None) => Ok(outreach_canon::python_eq(
            &request["inputs"]["previous_result"],
            &parent["data"]["result"],
        )),
        (Some(a), Some(b)) => {
            require(
                hex(a, 64) && hex(b, 64),
                "Invalid projected equality digest",
            )?;
            Ok(a == b)
        }
        _ => Err(outreach_canon::Error::new(
            "Incomplete note-chain projection",
        )),
    }
}
