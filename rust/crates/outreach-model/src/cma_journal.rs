//! Ledger barriers extend one immutable SQLite base. Only the ordered handles
//! committed by the serialized writer are authoritative, never a listing.
use outreach_canon::{Error, Result, Value, canonical, digest};
pub mod rows;

pub const PREFIX: &str = "cma-journal-";
pub const SCHEMA: &str = "outreach.cma-journal.v1";
pub const MAX_BYTES: usize = 8 * 1024 * 1024;
// Allow several dozen effects plus progress saves while keeping the ordered
// handles (~200 bytes each) well within the Release body and asset limits.
pub const LIMIT: usize = 192;

fn check(ok: bool) -> Result<()> {
    ok.then_some(())
        .ok_or_else(|| Error::new("Invalid CMA journal binding"))
}

pub fn asset_hash(name: &str) -> Option<&str> {
    let hash = name.strip_prefix(PREFIX)?.strip_suffix(".json")?;
    (hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(hash)
}

pub fn assets(pointer: &Value) -> Result<&[Value]> {
    let Some(list) = pointer.get("cma_journal") else {
        check(pointer["schema_version"] == 1)?;
        return Ok(&[]);
    };
    check(pointer["schema_version"] == 2)?;
    let list = list
        .as_array()
        .ok_or_else(|| Error::new("Invalid CMA journal"))?;
    check(
        !list.is_empty()
            && list.len() <= LIMIT
            && pointer["snapshot"]["sha256"].is_string()
            && pointer["generation"].as_u64().is_some(),
    )?;
    for asset in list {
        let hash = asset["name"]
            .as_str()
            .and_then(asset_hash)
            .ok_or_else(|| Error::new("Invalid CMA journal name"))?;
        check(asset["digest"].is_null() || asset["digest"] == format!("sha256:{hash}"))?;
    }
    Ok(list)
}

pub fn name(receipt: &Value) -> Result<String> {
    // Existing CMA receipts have no kind. Missing intent alone must never
    // downgrade one into a generic barrier.
    let valid_kind = match receipt.get("kind") {
        None => receipt["intent"]["key"]
            .as_str()
            .is_some_and(|k| !k.is_empty()),
        Some(kind) => kind == "generic" && receipt.get("intent").is_none(),
    };
    let valid_delta = match receipt["schema"].as_str() {
        Some(SCHEMA) => {
            receipt.get("rows").is_none()
                && receipt["tasks"].is_array()
                && receipt["events"].is_array()
                && receipt["state"].is_array()
        }
        Some(rows::SCHEMA) => {
            ["tasks", "events", "state"]
                .iter()
                .all(|k| receipt.get(*k).is_none())
                && receipt["rows"]
                    .as_array()
                    .is_some_and(|v| v.iter().all(|r| rows::validate(r).is_ok()))
        }
        _ => false,
    };
    check(valid_kind && valid_delta && canonical(receipt)?.len() <= MAX_BYTES)?;
    Ok(format!("{PREFIX}{}.json", digest(receipt)?))
}

pub fn verify(pointer: &Value, index: usize, raw: &str) -> Result<Value> {
    let list = assets(pointer)?;
    check(index < list.len() && raw.len() <= MAX_BYTES)?;
    let receipt = outreach_canon::parse(raw)?;
    check(
        list[index]["name"] == name(&receipt)?
            && canonical(&receipt)? == raw
            && receipt["generation"] == pointer["generation"]
            && receipt["base"] == pointer["snapshot"]["sha256"]
            && receipt["parent"] == digest(&Value::Array(list[..index].to_vec()))?,
    )?;
    Ok(receipt)
}

/// Public growth warning: only byte counts and statically validated table names.
/// Keep this separate from the receipt so its digest and replay stay unchanged.
pub fn large_diagnostic(receipt: &Value) -> Result<Option<String>> {
    let bytes = canonical(receipt)?.len();
    if bytes <= MAX_BYTES * 3 / 4 {
        return Ok(None);
    }
    let mut sizes = std::collections::BTreeMap::<&str, usize>::new();
    if let Some(changes) = receipt["rows"].as_array() {
        for change in changes {
            *sizes.entry(rows::validate(change)?.name).or_default() += canonical(change)?.len();
        }
    } else {
        for (field, table) in [
            ("tasks", "tasks"),
            ("events", "task_events"),
            ("state", "pipeline_state"),
        ] {
            sizes.insert(table, canonical(&receipt[field])?.len());
        }
    }
    let largest = sizes
        .into_iter()
        .max_by_key(|(_, size)| *size)
        .map_or("none", |(table, _)| table);
    Ok(Some(format!(
        "journal-receipt-large bytes={bytes} bound={MAX_BYTES} largest_table={largest}"
    )))
}

// Each captured write inserts one TEMP key. Task updates also increment
// task_rows_version. Rollbacks and writes from other connections invalidate
// this accounting, so never issue a permit for just the known subset.
fn complete(input: &Value) -> bool {
    let start = &input["start"];
    let end = &input["end"];
    let Some(initial) = start[0].as_u64() else {
        return false;
    };
    let Some(changes) = input["counts"].as_object() else {
        return false;
    };
    let expected = changes.iter().try_fold(initial, |total, (kind, n)| {
        let weight = match kind.as_str() {
            "task" => 3,
            "state" | "event" => 2,
            _ => return None,
        };
        total.checked_add(n.as_u64()?.checked_mul(weight)?)
    });
    expected.is_some()
        && expected == end[0].as_u64()
        && start[1].is_number()
        && start[1] == end[1]
        && start[2].is_number()
        && start[2] == end[2]
}

// The task may be unchanged since the last barrier. Check the current
// observation even then, and bind any changed row that replay will install.
fn validate_intent(input: &Value) -> Result<()> {
    let intent = &input["intent"];
    let Some(id) = intent.get("task_id") else {
        return Ok(());
    };
    let matches = |row: &Value| {
        row["id"] == *id
            && row["revision"] == intent["revision"]
            && row["request_hash"] == intent["request_hash"]
    };
    check(
        id.is_string()
            && intent["revision"].as_i64().is_some()
            && intent["request_hash"].is_string()
            && matches(&input["current"]),
    )?;
    for row in input["delta"]["tasks"].as_array().into_iter().flatten() {
        if row["id"] == *id {
            check(matches(row))?;
        }
    }
    Ok(())
}

pub fn request(input: &Value) -> Result<Value> {
    let pointer = &input["pointer"];
    let list = assets(pointer)?;
    match input["operation"].as_str() {
        Some("inventory") => Ok(list.to_vec().into()),
        Some("tracking") => rows::tracking(&input["tables"]),
        Some("prepare" | "prepare-generic") => {
            let generic = input["operation"] == "prepare-generic";
            if generic {
                check(input.get("intent").is_none() && input.get("current").is_none())?;
            } else {
                validate_intent(input)?;
            }
            let extended = input["delta"].get("rows").is_some();
            if extended {
                if let Some(reason) = rows::refusal(input)? {
                    return Ok(reason.into());
                }
                if list.len() == LIMIT {
                    return Ok(format!("chain-full entries={LIMIT}").into());
                }
            } else if list.len() == LIMIT || !complete(input) {
                return Ok(Value::Null);
            }
            let mut receipt = input["delta"].clone();
            if extended {
                rows::compact(&mut receipt);
            }
            receipt["schema"] = if extended { rows::SCHEMA } else { SCHEMA }.into();
            receipt["generation"] = pointer["generation"].clone();
            receipt["base"] = pointer["snapshot"]["sha256"].clone();
            receipt["parent"] = digest(&Value::Array(list.to_vec()))?.into();
            if generic {
                receipt["kind"] = "generic".into();
            } else {
                receipt["intent"] = input["intent"].clone();
            }
            let bytes = canonical(&receipt)?.len();
            if bytes > MAX_BYTES {
                return Ok(if extended {
                    format!("oversized bytes={bytes}").into()
                } else {
                    Value::Null
                });
            }
            name(&receipt)?;
            Ok(receipt)
        }
        Some("commit") => {
            let mut next = pointer.clone();
            let mut chain = list.to_vec();
            chain.push(input["asset"].clone());
            next["schema_version"] = 2.into();
            next["cma_journal"] = chain.into();
            let raw = input["readback"].as_str().unwrap_or_default();
            check(verify(&next, list.len(), raw)? == input["receipt"])?;
            Ok(next)
        }
        _ => Err(Error::new("Unknown CMA journal operation")),
    }
}
