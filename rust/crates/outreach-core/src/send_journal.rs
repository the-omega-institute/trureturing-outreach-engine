//! Small immutable mail barriers. The adapter executes effects; this reducer
//! owns their order, byte identity, binding validation and conservative replay.
use crate::{array, object, s, string, validation::require};
use outreach_canon::{Result, Value, canonical, digest, sha256};

pub const PREFIX: &str = "send-journal-";
pub const MAX_RECEIPT: usize = 2048;
pub const FORCE_LIMIT: u64 = 2;
pub const RECEIPT_IO_SECONDS: u64 = 5;
pub const PRUNE_LIMIT: usize = 64;
pub const RECEIPT_LIMIT: u64 = 64;

/// Ancillary saves cannot consume the as-yet-unused automatic-send base slot.
pub fn capacity(used: u64, needed: u64, reserve: u64) -> bool {
    used.saturating_add(needed).saturating_add(reserve) <= FORCE_LIMIT
}

/// Evidence stays on the Release; the local marker is never ingestion coverage.
/// Quarantine changes no review revision or original attempt/reservation.
pub fn quarantine(observed: &Value, task: &Value) -> Result<Value> {
    let asset = observed
        .get("asset")
        .cloned()
        .unwrap_or_else(|| object([("name", observed["name"].clone())]));
    let identity = outreach_canon::input_identity(&asset)?;
    let reason = "Send journal quarantined; operator reconciliation required";
    let mut data = task["data"].clone();
    if data.is_object() {
        data["send_journal_quarantine"] = object([("asset", asset.clone())]);
        data["hold_kind"] = string("send-journal");
        data["hold_reason"] = string(reason);
    }
    Ok(object([
        (
            "key",
            string(format!(
                "send-journal-quarantine:{}",
                sha256(identity.as_bytes())
            )),
        ),
        (
            "payload",
            object([
                ("asset", asset),
                ("task_id", observed["receipt"]["task_id"].clone()),
                ("reason", string(reason)),
            ]),
        ),
        ("data", data),
    ]))
}

/// Only exact identities covered by every retained snapshot can disappear.
pub fn prune_coverage(input: &Value) -> Result<Value> {
    let history = array(&input["pointer"]["run_history"]);
    let mut receipts = object([]);
    let snapshot = if input["pointer"]["schema_version"] == 1 && history.len() >= 2 {
        history.last().cloned().unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    if let (Some(generation), Some(current)) = (
        snapshot["generation"].as_u64(),
        input["receipts"].as_object(),
    ) {
        for (identity, first) in current {
            if first.as_u64().is_some_and(|n| n <= generation)
                && outreach_canon::parse(identity)
                    .is_ok_and(|id| s(&id[1]).starts_with(PREFIX) && s(&id[1]).ends_with(".json"))
            {
                receipts[identity] = first.clone();
            }
        }
    }
    Ok(object([("snapshot", snapshot), ("receipts", receipts)]))
}

pub fn prune(input: &Value) -> Result<Value> {
    let mut victims = vec![];
    for asset in array(&input["assets"]) {
        let identity = outreach_canon::input_identity(asset)?;
        if s(&asset["name"]).starts_with(PREFIX)
            && s(&asset["name"]).ends_with(".json")
            && input["covered"].get(&identity).is_some_and(|first| {
                input.get("retained").is_none() || input["retained"].get(&identity) == Some(first)
            })
            && asset["id"]
                .as_str()
                .is_some_and(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
        {
            victims.push(asset.clone());
            if victims.len() == PRUNE_LIMIT {
                break;
            }
        }
    }
    Ok(victims.into())
}

pub fn name(receipt: &Value) -> Result<String> {
    validate(receipt)?;
    Ok(format!(
        "{PREFIX}{}.json",
        sha256(canonical(receipt)?.as_bytes())
    ))
}
fn hash(value: &Value) -> bool {
    s(value).len() == 64
        && s(value)
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
pub fn validate(r: &Value) -> Result<()> {
    let keys = [
        "schema",
        "attempt_key",
        "task_id",
        "task_revision",
        "review_hash",
        "packet_hash",
        "workflow_hash",
        "packet_version",
        "calls",
        "phase",
        "at",
        "reservations",
    ];
    require(
        r.as_object()
            .is_some_and(|v| v.len() == keys.len() && keys.iter().all(|k| v.contains_key(*k))),
        "Invalid send journal fields",
    )?;
    require(
        r["schema"] == "outreach.send-journal.v1"
            && !s(&r["task_id"]).is_empty()
            && s(&r["task_id"]).len() <= 200
            && s(&r["task_id"])
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
            && ["intent", "send-call"].contains(&s(&r["phase"]))
            && ["attempt_key", "review_hash", "packet_hash", "workflow_hash"]
                .iter()
                .all(|k| hash(&r[k]))
            && ["task_revision", "packet_version", "calls"]
                .iter()
                .all(|k| r[k].as_u64().is_some_and(|v| v > 0))
            && r["calls"].as_u64().is_some_and(|v| v <= 3)
            && r["at"].as_f64().is_some_and(|n| n.is_finite() && n > 0.)
            && r["reservations"].is_array()
            && array(&r["reservations"]).iter().all(hash)
            && canonical(r)?.len() <= MAX_RECEIPT,
        "Invalid send journal receipt",
    )
}

/// The receipt contains hashes and opaque identifiers only. Packet bodies and
/// addresses stay in the private ledger base, never in an asset name/receipt.
pub fn prepare(input: &Value) -> Result<Value> {
    let task = &input["task"];
    let item = &input["item"];
    let a = &input["attempt"];
    let receipt = object([
        ("schema", string("outreach.send-journal.v1")),
        ("attempt_key", a["key"].clone()),
        ("task_id", task["id"].clone()),
        ("task_revision", task["revision"].clone()),
        ("review_hash", string(digest(&task["data"]["review"])?)),
        ("packet_hash", item["content_hash"].clone()),
        ("workflow_hash", item["workflow_hash"].clone()),
        ("packet_version", item["version"].clone()),
        ("calls", a["calls"].clone()),
        ("phase", input["phase"].clone()),
        ("at", input["at"].clone()),
        ("reservations", input["reservations"].clone()),
    ]);
    validate_binding(&receipt, task)?;
    require(
        a["key"]
            == digest(&Value::Array(vec![
                task["id"].clone(),
                item["version"].clone(),
                item["content_hash"].clone(),
            ]))?
            && a["status"] == "sending"
            && item["state"] == "sending",
        "Send journal attempt changed",
    )?;
    Ok(receipt)
}

fn validate_binding(receipt: &Value, task: &Value) -> Result<Value> {
    validate(receipt)?;
    let data = &task["data"];
    let packet = data
        .get("packet_override")
        .filter(|v| !v.is_null())
        .unwrap_or(&data["result"]["packet"]);
    require(
        task["id"] == receipt["task_id"]
            && task["revision"].as_u64().is_some_and(|v| v > 0)
            && ["firstcontact", "reply"].contains(&s(&task["kind"]))
            && data["review"]["verdict"] == "PASS"
            && digest(&data["review"])? == s(&receipt["review_hash"])
            && digest(packet)? == s(&receipt["packet_hash"]),
        "Send journal does not bind the restored reviewed task",
    )?;
    require(
        receipt["attempt_key"]
            == digest(&Value::Array(vec![
                task["id"].clone(),
                receipt["packet_version"].clone(),
                receipt["packet_hash"].clone(),
            ]))?,
        "Invalid journal attempt identity",
    )?;
    Ok(packet.clone())
}

/// Replay plans are applied atomically by the SQLite adapter. A send-call is
/// monotone, including if it predates a saved not-sent outcome or cleanup.
pub fn replay(input: &Value) -> Result<Value> {
    let receipt = &input["receipt"];
    let packet = validate_binding(receipt, &input["task"])?;
    let item = &input["item"];
    let attempt = &input["attempt"];
    if !item.is_null() {
        require(
            item["content_hash"] == receipt["packet_hash"]
                && item["version"] == receipt["packet_version"]
                && item["workflow_hash"] == receipt["workflow_hash"],
            "Journal conflicts with queue version",
        )?;
    }
    if !attempt.is_null() {
        require(
            attempt["key"] == receipt["attempt_key"],
            "Journal conflicts with original attempt",
        )?;
    }
    let crossed = array(&input["events"])
        .iter()
        .any(|e| e["action"] == "send-call");
    let call = receipt["phase"] == "send-call";
    let exists = array(&input["events"])
        .iter()
        .any(|e| e["action"] == if call { "send-call" } else { "send-intent" });
    let review = &input["task"]["data"]["review"];
    let envelope = object([
        ("schema_version", 1.into()),
        ("item_id", receipt["task_id"].clone()),
        ("version", receipt["packet_version"].clone()),
        ("content_hash", receipt["packet_hash"].clone()),
        ("workflow_hash", receipt["workflow_hash"].clone()),
        ("reviewer", review["reviewer"].clone()),
        ("verdict", string("PASS")),
        ("reason", review["reason"].clone()),
        ("evidence_ref", review["evidence_ref"].clone()),
    ]);
    Ok(object([
        ("receipt", receipt.clone()),
        ("packet", packet),
        ("review", envelope),
        (
            "intent",
            (!array(&input["events"])
                .iter()
                .any(|e| e["action"] == "send-intent"))
            .into(),
        ),
        ("create", item.is_null().into()),
        ("attempt", attempt.is_null().into()),
        (
            "advance",
            ((attempt.is_null() || attempt["calls"].as_u64() < receipt["calls"].as_u64())
                && !crossed
                && !["verified", "sent"].contains(&s(&item["state"])))
            .into(),
        ),
        ("event", (!exists).into()),
        (
            "uncertain",
            ((call || crossed)
                && !["verified", "sent", "send-unknown"].contains(&s(&item["state"])))
            .into(),
        ),
    ]))
}

pub fn verify(name_: &str, receipt: &Value, raw: &str) -> Result<()> {
    require(
        name_ == name(receipt)? && raw == canonical(receipt)?,
        "Send journal readback mismatch",
    )
}

/// One listing supplies correlation for the entire batch. Correlation never
/// certifies content: callers fetch and validate the matching full messages.
pub fn sent_matches(input: &Value) -> Result<Value> {
    let mut result = Value::Object(Default::default());
    for attempt in array(&input["attempts"]) {
        let key = s(&attempt["key"]);
        require(hash(&attempt["key"]), "Invalid readback attempt key")?;
        let found: Vec<_> = array(&input["messages"])
            .iter()
            .filter(|m| {
                let headers: Vec<_> = array(&m["internetMessageHeaders"])
                    .iter()
                    .filter(|h| s(&h["name"]).eq_ignore_ascii_case("x-outreach-attempt"))
                    .collect();
                (headers.len() == 1 && headers[0]["value"] == key)
                    || (!s(&attempt["internetMessageId"]).is_empty()
                        && m["internetMessageId"] == attempt["internetMessageId"])
            })
            .map(|m| m["id"].clone())
            .collect();
        result[key] = Value::Array(found);
    }
    Ok(result)
}

pub fn pending(attempts: &[Value], events: &[Value]) -> Result<Vec<Value>> {
    let mut batch = vec![];
    for attempt in attempts {
        if !["sending", "unknown", "accepted"].contains(&s(&attempt["status"])) {
            continue;
        }
        let started = events
            .iter()
            .filter(|e| e["item"] == attempt["item"] && e["action"] == "send-intent")
            .filter_map(|e| e["at"].as_f64())
            .min_by(f64::total_cmp)
            .ok_or_else(|| {
                outreach_canon::Error::new("Original attempt has no intent timestamp")
            })?;
        let mut attempt = attempt.clone();
        attempt["started"] = started.into();
        batch.push(attempt);
    }
    batch.sort_by(|a, b| s(&a["item"]).cmp(s(&b["item"])));
    Ok(batch)
}

pub fn reduce(input: &Value) -> Result<Value> {
    match s(&input["operation"]) {
        "fold" => {
            crate::delivery::restore_journal(input["tables"].clone(), array(&input["receipts"]))
                .map_err(|_| outreach_canon::Error::new("Send journal replay refused"))
        }
        "prepare" => {
            let receipt = prepare(input)?;
            Ok(object([
                ("name", string(name(&receipt)?)),
                ("receipt", receipt),
            ]))
        }
        "verify" => {
            verify(s(&input["name"]), &input["receipt"], s(&input["readback"]))?;
            Ok(true.into())
        }
        "replay" => {
            require(
                input["name"] == name(&input["receipt"])?,
                "Send journal asset identity mismatch",
            )?;
            replay(input)
        }
        "sent-matches" => sent_matches(input),
        "quarantine" => quarantine(&input["observed"], &input["task"]),
        "prune" => prune(input),
        "prune-coverage" => prune_coverage(input),
        "pending" => Ok(pending(array(&input["attempts"]), array(&input["events"]))?.into()),
        "force" => Ok((input["used"].as_u64().is_some_and(|n| n < FORCE_LIMIT)).into()),
        "receipt-capacity" => Ok(input["used"]
            .as_u64()
            .is_some_and(|n| n.saturating_add(2) <= RECEIPT_LIMIT)
            .into()),
        "capacity" => Ok(capacity(
            input["used"].as_u64().unwrap_or(u64::MAX),
            input["needed"].as_u64().unwrap_or(u64::MAX),
            input["reserve"].as_u64().unwrap_or(u64::MAX),
        )
        .into()),
        _ => Err(outreach_canon::Error::new("Invalid send journal operation")),
    }
}

#[cfg(test)]
pub(crate) fn fixture() -> (Value, Value) {
    let packet = object([
        ("kind", string("firstcontact")),
        ("body", string("Synthetic checked calculation")),
    ]);
    let task = object([
        ("id", string("synthetic-task")),
        ("revision", 4.into()),
        ("kind", string("firstcontact")),
        (
            "data",
            object([
                (
                    "review",
                    object([
                        ("verdict", string("PASS")),
                        ("reviewer", string("local-claude-loop")),
                        ("reason", string("Checked exact packet")),
                        ("evidence_ref", string("fixture:review")),
                    ]),
                ),
                ("result", object([("packet", packet.clone())])),
            ]),
        ),
    ]);
    let hash = digest(&packet).unwrap();
    let key = digest(&Value::Array(vec![
        task["id"].clone(),
        1.into(),
        string(&hash),
    ]))
    .unwrap();
    let request = object([
        ("task", task.clone()),
        (
            "item",
            object([
                ("state", string("sending")),
                ("content_hash", string(hash)),
                ("workflow_hash", string("a".repeat(64))),
                ("version", 1.into()),
            ]),
        ),
        (
            "attempt",
            object([
                ("key", string(key)),
                ("calls", 1.into()),
                ("status", string("sending")),
            ]),
        ),
        ("phase", string("intent")),
        ("at", 2_000_000_000.0.into()),
        ("reservations", Value::Array(vec![])),
    ]);
    (task, prepare(&request).unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn immutable_bytes_names_and_privacy_fields_are_enforced() {
        let (_, receipt) = fixture();
        let raw = canonical(&receipt).unwrap();
        assert!(raw.len() < 1024);
        assert!(verify(&name(&receipt).unwrap(), &receipt, &raw).is_ok());
        assert!(verify(&name(&receipt).unwrap(), &receipt, &format!("{raw} ")).is_err());
        let mut wrong = receipt.clone();
        wrong["phase"] = string("send-call");
        assert!(verify(&name(&receipt).unwrap(), &wrong, &raw).is_err());
        wrong["subject"] = string("Synthetic subject");
        assert!(validate(&wrong).is_err());
    }
    #[test]
    fn replay_reconstructs_original_attempt_and_never_downgrades_send_call() {
        let (task, mut receipt) = fixture();
        let mut request = object([
            ("receipt", receipt.clone()),
            ("task", task.clone()),
            ("item", Value::Null),
            ("attempt", Value::Null),
            ("events", Value::Array(vec![])),
        ]);
        let intent = replay(&request).unwrap();
        assert_eq!(intent["create"], true);
        assert_eq!(intent["uncertain"], false);
        receipt["phase"] = string("send-call");
        request["receipt"] = receipt.clone();
        let call = replay(&request).unwrap();
        assert_eq!(call["uncertain"], true);
        assert_eq!(call["intent"], true);
        request["events"] = vec![
            object([("action", string("send-intent"))]),
            object([("action", string("send-call"))]),
        ]
        .into();
        request["item"] = object([
            ("content_hash", receipt["packet_hash"].clone()),
            ("workflow_hash", receipt["workflow_hash"].clone()),
            ("version", receipt["packet_version"].clone()),
            ("state", string("send-unknown")),
        ]);
        let again = replay(&request).unwrap();
        assert_eq!(again["event"], false);
        assert_eq!(again["intent"], false);
        assert_eq!(again["uncertain"], false);
        request["task"]["data"]["review"]["reason"] = string("Different review");
        assert!(replay(&request).is_err());
    }
    #[test]
    fn one_scan_correlates_all_keys_and_internet_ids_and_preserves_ambiguity() {
        let attempts = (0..3)
            .map(|i| {
                object([
                    ("key", string(format!("{i:064x}"))),
                    ("internetMessageId", string(format!("<synthetic-{i}>"))),
                ])
            })
            .collect::<Vec<_>>();
        let message = |i: usize, header: bool| {
            object([
                ("id", string(format!("sent-{i}"))),
                ("internetMessageId", string(format!("<synthetic-{i}>"))),
                (
                    "internetMessageHeaders",
                    if header {
                        vec![object([
                            ("name", string("X-Outreach-Attempt")),
                            ("value", attempts[i]["key"].clone()),
                        ])]
                        .into()
                    } else {
                        Value::Array(vec![])
                    },
                ),
            ])
        };
        let result = sent_matches(&object([
            ("attempts", attempts.clone().into()),
            (
                "messages",
                vec![
                    message(0, true),
                    message(1, false),
                    message(2, true),
                    message(2, true),
                ]
                .into(),
            ),
        ]))
        .unwrap();
        assert_eq!(array(&result[s(&attempts[0]["key"])]).len(), 1);
        assert_eq!(array(&result[s(&attempts[1]["key"])]).len(), 1);
        assert_eq!(array(&result[s(&attempts[2]["key"])]).len(), 2);
    }
}
