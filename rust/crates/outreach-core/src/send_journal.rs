//! Small immutable mail barriers. The adapter executes effects; this reducer
//! owns their order, byte identity, binding validation and conservative replay.
use crate::{array, object, s, string, validation::require};
use outreach_canon::{Error, Result, Value, canonical, digest, sha256};

pub const PREFIX: &str = "send-journal-";
pub const MAX_RECEIPT: usize = 2048;
pub const FORCE_LIMIT: u64 = 2;
pub const RECEIPT_IO_SECONDS: u64 = 5;
pub const PRUNE_LIMIT: usize = 64;
const INPUT_PRUNE_THRESHOLD: u64 = 600;
const INPUT_PRUNE_LIMIT: usize = 300;
pub const JOURNAL_UPLOAD_GRACE_SECONDS: f64 = 30.0 * 60.0;
pub const RECEIPT_LIMIT: u64 = 64;

/// Journal uploads and read-backs share the base plus one second per started MiB.
pub fn journal_receipt_io_seconds(receipt_bytes: usize) -> u64 {
    RECEIPT_IO_SECONDS + receipt_bytes.div_ceil(1024 * 1024) as u64
}

/// Ancillary saves cannot consume the as-yet-unused automatic-send base slot.
pub fn capacity(used: u64, needed: u64, reserve: u64) -> bool {
    used.saturating_add(needed).saturating_add(reserve) <= FORCE_LIMIT
}

/// Evidence stays on the Release; the local marker is never ingestion coverage.
/// Quarantine changes no review revision or original attempt/reservation.
pub fn quarantine(observed: &Value, task: &Value) -> Result<Value> {
    let validated = observed["validated"] == true;
    let task_id = if validated {
        observed["receipt"]["task_id"].clone()
    } else {
        Value::Null
    };
    let asset = observed
        .get("asset")
        .cloned()
        .unwrap_or_else(|| object([("name", observed["name"].clone())]));
    let identity = outreach_canon::input_identity(&asset)?;
    let reason = "Send journal quarantined; retrying receipt replay";
    let mut data = if validated && task["id"] == task_id {
        task["data"].clone()
    } else {
        Value::Null
    };
    if data.is_object() {
        if !data["send_journal_quarantine"].is_object() {
            data["send_journal_quarantine"] = object([
                ("asset", asset.clone()),
                ("state", task["state"].clone()),
                ("hold_kind", data["hold_kind"].clone()),
                ("hold_reason", data["hold_reason"].clone()),
            ]);
        }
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
                ("task_id", task_id),
                ("validated", validated.into()),
                ("reason", string(reason)),
            ]),
        ),
        ("data", data),
    ]))
}

/// Missing evidence can certify presence, never absence. Identified failures
/// fence that task; an unidentified failure fences all mailbox writes.
pub fn barrier(entries: &[Value], incomplete: bool) -> Value {
    let mut blocked = std::collections::BTreeSet::new();
    let mut all = incomplete;
    let mut unresolved = incomplete;
    for entry in entries {
        if entry["resolution"] == "replayed" {
            continue;
        }
        if entry["resolution"] == "retired" && entry["retired_task_ids"].is_array() {
            blocked.extend(
                array(&entry["retired_task_ids"])
                    .iter()
                    .map(|v| s(v).to_owned()),
            );
            continue;
        }
        unresolved |= entry["resolution"] != "retired";
        match entry["task_id"].as_str().filter(|id| {
            !id.is_empty() && (entry["validated"] == true || entry["resolution"] == "retired")
        }) {
            Some(id) => {
                blocked.insert(id.to_owned());
            }
            None => all = true,
        }
    }
    object([
        ("allow_not_sent", (!unresolved).into()),
        ("block_all", all.into()),
        (
            "blocked_tasks",
            blocked.into_iter().map(string).collect::<Vec<_>>().into(),
        ),
    ])
}

/// Keep the full quarantine evidence after automatic replay or operator
/// retirement. Retirement never authorizes another send of the affected task.
pub fn settle(input: &Value) -> Result<Value> {
    let entry = &input["entry"];
    let retired = input["retired"] == true;
    require(
        !s(&input["reason"]).trim().is_empty(),
        "Journal resolution needs a reason",
    )?;
    require(
        !retired || (entry["validated"] == true && !s(&entry["task_id"]).is_empty()),
        "Unidentified receipt must load and replay before its quarantine can clear",
    )?;
    let id = if retired {
        &input["task_id"]
    } else {
        &input["task"]["id"]
    };
    require(
        !s(id).is_empty(),
        "Journal resolution needs an identified task",
    )?;
    require(
        entry["validated"] != true || s(&entry["task_id"]).is_empty() || entry["task_id"] == *id,
        "Journal resolution task changed",
    )?;
    let mut record = entry.clone();
    record["task_id"] = id.clone();
    record["resolution"] = string(if retired { "retired" } else { "replayed" });
    record["resolution_reason"] = input["reason"].clone();
    record["resolved_at"] = input["at"].clone();
    let task = &input["task"];
    let mut data = task["data"].clone();
    let mut state = task["state"].clone();
    if data.is_object() {
        if retired {
            data["send_journal_retired"] = record.clone();
            state = string("held");
        }
        if input["remaining"] == false && data["hold_kind"] == "send-journal" {
            let prior = data["send_journal_quarantine"].clone();
            for key in ["hold_kind", "hold_reason"] {
                if prior[key].is_null() {
                    data.as_object_mut().unwrap().shift_remove(key);
                } else {
                    data[key] = prior[key].clone();
                }
            }
            data.as_object_mut()
                .unwrap()
                .shift_remove("send_journal_quarantine");
            if !retired && !data["send_journal_retired"].is_object() && state == "held" {
                state = prior
                    .get("state")
                    .filter(|v| v.is_string())
                    .cloned()
                    .unwrap_or_else(|| string(crate::delivery::route(task)));
            }
        }
    }
    Ok(object([
        ("payload", record),
        ("data", data),
        ("state", state),
    ]))
}

/// An unidentified receipt may concern any mail identity in this snapshot,
/// including orphaned queue/reservation rows. Never guess its task from its name.
pub fn resolution_scope(input: &Value) -> Result<Value> {
    let entry = &input["entry"];
    require(entry.is_object(), "No active journal quarantine")?;
    let mut ids = std::collections::BTreeSet::new();
    if let Some(id) = entry["task_id"]
        .as_str()
        .filter(|id| !id.is_empty() && entry["validated"] == true)
    {
        ids.insert(id.to_owned());
    } else {
        let tables = &input["tables"];
        for row in array(&tables["tasks"]["rows"]) {
            if ["reply", "firstcontact"].contains(&s(&row["kind"])) {
                ids.insert(s(&row["id"]).to_owned());
            }
        }
        for (table, column) in [
            ("items", "id"),
            ("attempts", "item"),
            ("reservations", "item"),
        ] {
            for row in array(&tables[table]["rows"]) {
                ids.insert(s(&row[column]).to_owned());
            }
        }
    }
    require(!ids.contains(""), "Invalid journal resolution scope")?;
    Ok(ids.into_iter().map(string).collect::<Vec<_>>().into())
}

/// A signed, immutable operator decision substitutes permanent task retirement
/// for missing bytes. It preserves the quarantine and signature, grants no
/// retry, and does not mark the original asset as ingested or safe to prune.
pub fn operator_resolution(input: &Value) -> Result<Value> {
    use crate::validation::{keys, signature_type};
    let value = &input["value"];
    require(
        keys(
            value,
            &[
                "schema_version",
                "key",
                "entry_hash",
                "task_ids",
                "reason",
                "signature",
            ],
            &[],
        ) && value["schema_version"].as_u64() == Some(2),
        "Invalid journal operator resolution",
    )?;
    require(
        !s(&input["secret"]).is_empty(),
        "Journal resolution verification key is not configured",
    )?;
    signature_type(value, true, "Journal resolution signature failed")?;
    require(
        outreach_canon::verify_envelope(value, s(&input["secret"]).as_bytes())?,
        "Journal resolution signature failed",
    )?;
    let entry = &input["entry"];
    let identity = outreach_canon::input_identity(&entry["asset"])?;
    require(
        value["key"] == format!("send-journal-quarantine:{}", sha256(identity.as_bytes()))
            && value["entry_hash"] == digest(entry)?
            && entry["resolution"].is_null(),
        "Journal quarantine changed",
    )?;
    require(
        !s(&value["reason"]).trim().is_empty(),
        "Journal resolution needs a reason",
    )?;
    let scope = resolution_scope(input)?;
    require(
        value["task_ids"] == scope,
        "Journal resolution must retire every possibly affected mail identity in the current snapshot",
    )?;
    let mut record = entry.clone();
    record["resolution"] = string("retired");
    record["resolution_reason"] = value["reason"].clone();
    record["resolved_at"] = input["at"].clone();
    record["retired_task_ids"] = scope.clone();
    record["operator_record"] = value.clone();
    let mut tasks = vec![];
    for task in array(&input["tables"]["tasks"]["rows"]) {
        if !array(&scope).contains(&task["id"]) {
            continue;
        }
        let mut task = task.clone();
        task["state"] = string("held");
        task["data"]["send_journal_retired"] = record.clone();
        task["data"]["hold_kind"] = string("send-journal-retired");
        task["data"]["hold_reason"] = value["reason"].clone();
        // Other quarantines keep their independent evidence and barriers.
        task["data"]
            .as_object_mut()
            .unwrap()
            .shift_remove("send_journal_quarantine");
        tasks.push(task);
    }
    Ok(object([("payload", record), ("tasks", tasks.into())]))
}

pub fn authorize_resolution(value: &Value, secret: &str) -> Result<()> {
    use crate::validation::{keys, one, signature_type};
    require(
        !secret.is_empty(),
        "Journal resolution verification key is not configured",
    )?;
    let fields = if value["schema_version"].as_u64() == Some(2) {
        vec![
            "schema_version",
            "key",
            "entry_hash",
            "task_ids",
            "reason",
            "signature",
        ]
    } else {
        require(one(&value["schema_version"]), "Invalid journal resolution")?;
        vec![
            "schema_version",
            "key",
            "entry_hash",
            "task_id",
            "reason",
            "signature",
        ]
    };
    require(keys(value, &fields, &[]), "Invalid journal resolution")?;
    signature_type(value, true, "Journal resolution signature failed")?;
    require(
        outreach_canon::verify_envelope(value, secret.as_bytes())?,
        "Journal resolution signature failed",
    )?;
    require(
        !s(&value["reason"]).trim().is_empty(),
        "Journal resolution needs a reason",
    )
}

fn journal_asset(name: &str) -> bool {
    (name.starts_with(PREFIX) && name.ends_with(".json"))
        || crate::cma_journal::asset_hash(name).is_some()
}

pub fn prune_coverage(input: &Value) -> Result<Value> {
    let history = array(&input["pointer"]["run_history"]);
    let mut receipts = object([]);
    let snapshot = if crate::cma_journal::assets(&input["pointer"]).is_ok() && history.len() >= 2 {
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
                && outreach_canon::parse(identity).is_ok_and(|id| journal_asset(s(&id[1])))
            {
                receipts[identity] = first.clone();
            }
        }
    }
    Ok(object([("snapshot", snapshot), ("receipts", receipts)]))
}

pub fn prune(input: &Value) -> Result<Value> {
    // CMA restore follows pointer names exclusively. A failed upload or
    // changed listing digest may never have a matching identity receipt.
    let mut protected = std::collections::BTreeSet::new();
    if let Some(pointer) = input.get("pointer") {
        crate::cma_journal::assets(pointer)?;
        if !pointer["snapshot"].is_object()
            || pointer.get("run_history").is_some_and(|v| !v.is_array())
        {
            return Err(Error::new("Invalid journal retention pointer"));
        }
        for entry in std::iter::once(pointer).chain(array(&pointer["run_history"])) {
            if let Some(chain) = entry.get("cma_journal") {
                for asset in chain
                    .as_array()
                    .ok_or_else(|| Error::new("Invalid retained journal"))?
                {
                    protected.insert(
                        asset["name"]
                            .as_str()
                            .ok_or_else(|| Error::new("Invalid retained asset"))?,
                    );
                }
            }
        }
    }
    // Only the serialized writer supplies handles from a chain it has
    // replaced with a committed full snapshot. Never exempt a reused name.
    let absorbed = input.get("absorbed");
    let limit = if absorbed.is_some() {
        require(
            input["pointer"]["schema_version"] == 1,
            "Expected full snapshot",
        )?;
        crate::cma_journal::LIMIT
    } else {
        PRUNE_LIMIT
    };
    let mut victims = vec![];
    for asset in array(&input["assets"]) {
        let name = s(&asset["name"]);
        let eligible = if let Some(handles) = absorbed {
            crate::cma_journal::asset_hash(name).is_some()
                && !protected.contains(name)
                && array(handles).iter().any(|a| {
                    a["name"] == name
                        && a["id"]
                            .as_u64()
                            .is_some_and(|id| id > 0 && id.to_string() == s(&asset["id"]))
                })
        } else if input.get("pointer").is_some() && crate::cma_journal::asset_hash(name).is_some() {
            !protected.contains(name)
                && input["now"]
                    .as_f64()
                    .zip(crate::gates::stamp(&asset["created_at"]))
                    .is_some_and(|(now, created)| now - created >= JOURNAL_UPLOAD_GRACE_SECONDS)
        } else {
            let identity = outreach_canon::input_identity(asset)?;
            journal_asset(name)
                && input["covered"].get(&identity).is_some_and(|first| {
                    input.get("retained").is_none()
                        || input["retained"].get(&identity) == Some(first)
                })
        };
        if eligible
            && asset["id"]
                .as_str()
                .is_some_and(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
        {
            victims.push(asset.clone());
            if victims.len() == limit {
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
    let advance = (attempt.is_null() || attempt["calls"].as_u64() < receipt["calls"].as_u64())
        && !crossed
        && !["verified", "sent"].contains(&s(&item["state"]));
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
            (advance
                || !array(&input["events"])
                    .iter()
                    .any(|e| e["action"] == "send-intent"))
            .into(),
        ),
        ("create", item.is_null().into()),
        ("attempt", attempt.is_null().into()),
        ("advance", advance.into()),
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

pub fn pending(attempts: &[Value], events: &[Value], include_not_sent: bool) -> Result<Vec<Value>> {
    let mut batch = vec![];
    for attempt in attempts {
        let pending = ["sending", "unknown", "accepted"].contains(&s(&attempt["status"]))
            || (include_not_sent && attempt["status"] == "not-sent");
        if !pending {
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
        "submission-budget" => crate::submission_budget::request(input),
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
        "barrier" => Ok(barrier(
            array(&input["entries"]),
            input["incomplete"] == true,
        )),
        "resolution-scope" => resolution_scope(input),
        "operator-resolution" => Ok(match operator_resolution(input) {
            Ok(plan) => object([("plan", plan)]),
            Err(e) => object([("error", string(e.to_string()))]),
        }),
        "settle" => settle(input),
        "authorize-resolution" => Ok(
            match authorize_resolution(&input["value"], s(&input["secret"])) {
                Ok(()) => object([("valid", true.into())]),
                Err(e) => object([("valid", false.into()), ("error", string(e.to_string()))]),
            },
        ),
        "checked-settle" => Ok(match settle(input) {
            Ok(plan) => object([("plan", plan)]),
            Err(e) => object([("error", string(e.to_string()))]),
        }),
        "prune" => prune(input),
        "prune-coverage" => prune_coverage(input),
        "input-prune-limit" => {
            // Count the entire control Release toward GitHub's 1000-asset limit.
            // Below the threshold the existing optional tick budget applies.
            let count = input["asset_count"]
                .as_u64()
                .ok_or_else(|| Error::new("Invalid release asset count"))?;
            Ok(if count >= INPUT_PRUNE_THRESHOLD {
                INPUT_PRUNE_LIMIT.into()
            } else {
                Value::Null
            })
        }
        "pending" => Ok(pending(
            array(&input["attempts"]),
            array(&input["events"]),
            input["include_not_sent"] == true,
        )?
        .into()),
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
    fn journal_receipt_io_window_scales_by_started_mib() {
        let mib = 1024 * 1024;
        for (bytes, seconds) in [(0, 5), (mib, 6), (mib + 1, 7), (8 * mib, 13)] {
            assert_eq!(journal_receipt_io_seconds(bytes), seconds, "bytes={bytes}");
        }
    }
    #[test]
    fn send_receipt_io_window_stays_five_seconds() {
        assert_eq!(RECEIPT_IO_SECONDS, 5);
    }
    #[test]
    fn input_prune_becomes_mandatory_and_bounded_at_threshold() {
        let limit = |count: u64| {
            reduce(&object([
                ("operation", string("input-prune-limit")),
                ("asset_count", count.into()),
            ]))
            .unwrap()
        };
        assert_eq!(limit(599), Value::Null);
        assert_eq!(limit(600), 300);
        assert_eq!(limit(1000), 300);
    }
    #[test]
    fn unresolved_receipts_never_prove_absence_and_scope_send_fences() {
        assert_eq!(barrier(&[], true)["block_all"], true);
        assert_eq!(barrier(&[], true)["allow_not_sent"], false);
        let identified = object([
            ("task_id", string("synthetic-task")),
            ("validated", true.into()),
        ]);
        let policy = barrier(std::slice::from_ref(&identified), false);
        assert_eq!(policy["allow_not_sent"], false);
        assert_eq!(policy["block_all"], false);
        assert_eq!(array(&policy["blocked_tasks"]), &[string("synthetic-task")]);
        let policy = barrier(&[identified, object([])], false);
        assert_eq!(policy["allow_not_sent"], false);
        assert_eq!(policy["block_all"], true);
        assert_eq!(barrier(&[], false)["allow_not_sent"], true);
    }
    #[test]
    fn unvalidated_identity_cannot_narrow_quarantine_or_hold_a_guessed_task() {
        let (task, receipt) = fixture();
        for validated in [Value::Null, false.into()] {
            let observed = object([
                ("name", string("send-journal-invalid.json")),
                ("receipt", receipt.clone()),
                ("validated", validated.clone()),
            ]);
            let plan = quarantine(&observed, &task).unwrap();
            assert!(plan["payload"]["task_id"].is_null());
            assert_eq!(plan["payload"]["validated"], false);
            assert!(plan["data"].is_null());
            let mut legacy = plan["payload"].clone();
            legacy["task_id"] = task["id"].clone();
            legacy["validated"] = validated;
            let policy = barrier(&[legacy.clone()], false);
            assert_eq!(policy["block_all"], true);
            assert!(array(&policy["blocked_tasks"]).is_empty());
            let scope = resolution_scope(&object([
                ("entry", legacy),
                (
                    "tables",
                    object([("tasks", object([("rows", vec![task.clone()].into())]))]),
                ),
            ]))
            .unwrap();
            assert_eq!(scope, Value::Array(vec![task["id"].clone()]));
        }
    }
    #[test]
    fn replay_resolution_restores_prior_state_and_operator_retirement_keeps_evidence() {
        let (mut task, receipt) = fixture();
        task["state"] = string("owner-draft");
        task["data"]["hold_reason"] = string("Prior owner reason");
        let observed = object([
            ("name", string(name(&receipt).unwrap())),
            ("receipt", receipt),
            ("validated", true.into()),
        ]);
        let held = quarantine(&observed, &task).unwrap();
        task["state"] = string("held");
        task["data"] = held["data"].clone();
        let mut input = object([
            ("entry", held["payload"].clone()),
            ("task", task),
            ("reason", string("Synthetic verified recovery")),
            ("at", 2000000001.into()),
            ("remaining", false.into()),
        ]);
        let replayed = settle(&input).unwrap();
        assert_eq!(replayed["state"], "owner-draft");
        assert_eq!(replayed["data"]["hold_reason"], "Prior owner reason");
        assert!(replayed["data"]["send_journal_quarantine"].is_null());
        assert_eq!(
            barrier(&[replayed["payload"].clone()], false)["allow_not_sent"],
            true
        );
        // Old quarantines stored only the asset. Recover their reviewed owner
        // route as well, without depending on a newer prior-state marker.
        input["task"]["data"]["send_journal_quarantine"] = object([]);
        input["task"]["data"]["result"]["routing"] = object([("mail", string("owner"))]);
        assert_eq!(settle(&input).unwrap()["state"], "owner-draft");
        input["retired"] = true.into();
        input["task_id"] = string("synthetic-task");
        let retired = settle(&input).unwrap();
        assert_eq!(retired["state"], "held");
        assert_eq!(retired["payload"]["asset"], held["payload"]["asset"]);
        let policy = barrier(&[retired["payload"].clone()], false);
        assert_eq!(policy["allow_not_sent"], true);
        assert_eq!(array(&policy["blocked_tasks"]), &[string("synthetic-task")]);
        let identified = input["entry"]["task_id"].clone();
        input["entry"]["task_id"] = Value::Null;
        assert!(settle(&input).is_err());
        input["entry"]["task_id"] = identified;
        input["task_id"] = string("unrelated-task");
        assert!(settle(&input).is_err());
        input["task_id"] = string("synthetic-task");
        input["reason"] = string(" ");
        assert!(settle(&input).is_err());
    }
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
