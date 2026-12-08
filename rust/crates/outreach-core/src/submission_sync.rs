//! Receipt keyset traversal, bounded retries, and atomic publication policy.
use crate::{gates::instant_micros, mailbox::utc_stamp_micros, object, regex};
use outreach_canon::{Error, Result, Value};
use std::collections::{BTreeMap, BTreeSet};

const HOUR: i64 = 3600 * 1_000_000;
const OVERLAP: i64 = 48 * HOUR;
const FULL_INTERVAL: i64 = 24 * HOUR;
const FAILURE_AGE: i64 = 14 * 24 * HOUR;
const RETRY_INITIAL: i64 = HOUR / 4;
const RETRY_LOOKUPS: usize = 4;
pub const BATCH_MESSAGES: usize = 100;
pub const BATCH_SECONDS: f64 = 25.0;
pub const PROVIDER_SECONDS: f64 = 10.0;
pub const PUBLICATION_SECONDS: u64 = 15;
pub const PATHS: [&str; 4] = [
    "tables/submissions.json",
    "tables/SUBMISSIONS.md",
    "tables/publications.json",
    "tables/submission-sync.json",
];

fn instant(value: &Value) -> Result<i64> {
    if value.as_str().is_some_and(|s| regex(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,7})?(?:Z|[+-][0-9]{2}:[0-9]{2})$").is_ok_and(|r| r.is_match(s)))
        && let Some(at) = instant_micros(value) { return Ok(at); }
    Err(Error::new("Invalid submission reconciliation timestamp"))
}
fn identifiers(value: &Value) -> Result<Vec<String>> {
    let rows = value
        .as_array()
        .ok_or_else(|| Error::new("Missing completed IDs"))?;
    let mut ids = BTreeSet::new();
    for row in rows {
        let id = row
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 4096)
            .ok_or_else(|| Error::new("Invalid submission message ID"))?;
        if !ids.insert(id.to_owned()) {
            return Err(Error::new("Duplicate submission message ID"));
        }
    }
    Ok(ids.into_iter().collect())
}
fn receipt_key(receipt: &Value) -> Result<String> {
    let id = receipt["arxiv_id"]
        .as_str()
        .filter(|s| regex(r"^\d{4}\.\d{4,5}$").is_ok_and(|r| r.is_match(s)))
        .ok_or_else(|| Error::new("Invalid receipt identifier"))?;
    let version = receipt["arxiv_version"].as_str().unwrap_or("v0");
    if !regex(r"^v(?:0|[1-9]\d*)$")?.is_match(version)
        || version[1..].parse::<u64>().is_err()
        || (!receipt["arxiv_version"].is_null() && !receipt["arxiv_version"].is_string())
    {
        return Err(Error::new("Invalid receipt version"));
    }
    Ok(format!("{id}@{version}"))
}
fn receipt_version(receipt: &Value) -> u64 {
    receipt["arxiv_version"]
        .as_str()
        .and_then(|v| v.strip_prefix('v'))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}
fn receipt_list(input: &Value) -> Result<&[Value]> {
    let rows = input
        .as_array()
        .ok_or_else(|| Error::new("Missing receipt identities"))?;
    for row in rows {
        receipt_key(row)?;
    }
    Ok(rows)
}
fn covered(receipt: &Value, observations: &[Value]) -> bool {
    observations.iter().any(|r| {
        r["arxiv_id"] == receipt["arxiv_id"] && receipt_version(r) >= receipt_version(receipt)
    })
}
fn expired(receipt: &Value, cutoff: i64) -> bool {
    receipt["owned"] != true
        && cutoff - instant(&receipt["first_failed_at"]).unwrap() >= FAILURE_AGE
}
fn retry_at(receipt: &Value) -> i64 {
    let failures = receipt["failure_runs"].as_u64().unwrap();
    let delay = (RETRY_INITIAL * (1 << failures.saturating_sub(1).min(7))).min(FULL_INTERVAL);
    instant(&receipt["last_failed_at"])
        .unwrap()
        .saturating_add(delay)
}
fn validate_scan(scan: &Value) -> Result<()> {
    let keys = scan
        .as_object()
        .ok_or_else(|| Error::new("Invalid submission scan"))?;
    if !["since", "until", "completed", "full"]
        .iter()
        .all(|k| keys.contains_key(*k))
        || keys.keys().any(|k| {
            ![
                "since",
                "until",
                "completed",
                "full",
                "partial",
                "fence",
                "pending",
            ]
            .contains(&k.as_str())
        })
        || !scan["full"].is_boolean()
        || instant(&scan["since"])? > instant(&scan["until"])?
    {
        return Err(Error::new("Invalid submission scan"));
    }
    identifiers(&scan["completed"])?;
    if let Some(partial) = scan.get("partial") {
        identifiers(&Value::Array(vec![partial["message_id"].clone()]))?;
        if instant(&partial["received_at"])? != instant(&scan["since"])? {
            return Err(Error::new("Partial message outside scan cursor"));
        }
        identifiers(&partial["completed"])?;
    }
    Ok(())
}
pub fn validate(state: Option<&Value>) -> Result<Option<i64>> {
    let Some(state) = state else { return Ok(None) };
    let keys = state
        .as_object()
        .ok_or_else(|| Error::new("Invalid reconciliation state"))?;
    if !keys.contains_key("watermark")
        || keys.keys().any(|k| {
            !["watermark", "scan", "sweep", "last_full_sweep", "pending"].contains(&k.as_str())
        })
    {
        return Err(Error::new("Invalid reconciliation state"));
    }
    let watermark = instant(&state["watermark"])?;
    if let Some(at) = state.get("last_full_sweep") {
        instant(at)?;
    }
    for key in ["scan", "sweep"] {
        if let Some(scan) = state.get(key) {
            validate_scan(scan)?;
            if (key == "scan" && watermark > instant(&scan["until"])?)
                || (key == "sweep" && scan["full"] != true)
            {
                return Err(Error::new("Invalid scan boundary"));
            }
        }
    }
    if let Some(pending) = state.get("pending") {
        let mut seen = BTreeSet::new();
        for item in pending
            .as_array()
            .ok_or_else(|| Error::new("Invalid pending receipts"))?
        {
            receipt_key(item)?;
            let first = instant(&item["first_failed_at"])?;
            let last = instant(&item["last_failed_at"])?;
            if first > last
                || !item["owned"].is_boolean()
                || !matches!(
                    item["reason"].as_str(),
                    Some("arxiv-unavailable" | "verification-pending")
                )
                || item["failure_runs"].as_u64().is_none_or(|n| n == 0)
                || item["last_run"].as_str().is_none_or(|s| s.is_empty())
                || !seen.insert(item["arxiv_id"].as_str())
            {
                return Err(Error::new("Invalid receipt failure history"));
            }
            instant(&item["received_at"])?;
        }
    }
    Ok(Some(watermark))
}
fn budget(input: &Value) -> Result<f64> {
    let elapsed = input["elapsed_seconds"]
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .ok_or_else(|| Error::new("Invalid elapsed time"))?;
    Ok(if BATCH_SECONDS - elapsed >= PROVIDER_SECONDS {
        PROVIDER_SECONDS
    } else {
        0.0
    })
}
fn remaining(input: &Value) -> Result<usize> {
    let used = input
        .get("used_messages")
        .map_or(Some(0), Value::as_u64)
        .filter(|n| *n <= BATCH_MESSAGES as u64)
        .ok_or_else(|| Error::new("Invalid used message count"))?;
    Ok(BATCH_MESSAGES - used as usize)
}
fn migrated(input: &Value) -> Value {
    let mut state = input
        .get("reconciliation")
        .cloned()
        .unwrap_or_else(|| object([("watermark", input["live_since"].clone())]));
    if state.get("scan").is_some_and(|s| s.get("page").is_some()) {
        state.as_object_mut().unwrap().shift_remove("scan");
        state
            .as_object_mut()
            .unwrap()
            .shift_remove("last_full_sweep");
    }
    // The old single scan could represent either bootstrap or the daily sweep.
    // Its receipt-age fence is not failure history and must not create attention.
    if state["scan"].get("fence").is_some() {
        let mut scan = state["scan"].clone();
        scan.as_object_mut().unwrap().shift_remove("fence");
        scan.as_object_mut().unwrap().shift_remove("pending");
        if scan["full"] == true && state.get("last_full_sweep").is_some() {
            state["sweep"] = scan;
            state.as_object_mut().unwrap().shift_remove("scan");
        } else {
            state["scan"] = scan;
        }
    }
    state
}
fn message(input: &Value) -> Result<Value> {
    let receipts = input["receipts"]
        .as_array()
        .ok_or_else(|| Error::new("Missing message receipts"))?;
    let partial = &input["partial"];
    let old = if partial["message_id"] == input["message_id"]
        && partial["received_at"] == input["received_at"]
    {
        identifiers(&partial["completed"])?
    } else {
        vec![]
    };
    let keys = receipts
        .iter()
        .map(receipt_key)
        .collect::<Result<Vec<_>>>()?;
    validate(input.get("reconciliation"))?;
    let empty = Value::Array(vec![]);
    let attempted = receipt_list(input.get("attempted").unwrap_or(&empty))?;
    let pending = receipt_list(input["reconciliation"].get("pending").unwrap_or(&empty))?;
    // Traversal acknowledges queued identities without bypassing their retry
    // schedule. A genuinely newer version still gets its own first lookup.
    let skipped = receipts
        .iter()
        .map(|receipt| covered(receipt, attempted) || covered(receipt, pending))
        .collect::<Vec<_>>();
    let available = keys
        .iter()
        .enumerate()
        .filter(|(i, key)| !old.contains(key) && !skipped[*i])
        .map(|(i, _)| i)
        .collect::<Vec<_>>();
    if input["operation"] == "receipt-plan" {
        return Ok(object([(
            "indices",
            Value::Array(available.into_iter().map(Value::from).collect()),
        )]));
    }
    let processed = input["processed"]
        .as_u64()
        .filter(|n| *n <= available.len() as u64)
        .ok_or_else(|| Error::new("Invalid receipt prefix"))? as usize;
    let mut completed = old;
    completed.extend(
        keys.iter()
            .enumerate()
            .filter(|(i, _)| skipped[*i])
            .map(|(_, key)| key.clone()),
    );
    completed.extend(available[..processed].iter().map(|i| keys[*i].clone()));
    completed.sort();
    completed.dedup();
    Ok(object([(
        "partial",
        if processed == available.len() {
            Value::Null
        } else {
            object([
                ("message_id", input["message_id"].clone()),
                ("received_at", input["received_at"].clone()),
                (
                    "completed",
                    Value::Array(completed.into_iter().map(Value::from).collect()),
                ),
            ])
        },
    )]))
}
fn finish(input: &Value, mut state: Value, prior: Option<i64>, cutoff: i64) -> Result<Value> {
    let run = input["run_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("Missing receipt run ID"))?;
    let resolved = receipt_list(&input["resolved"])?;
    let mut pending = state["pending"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| !covered(item, resolved))
        .map(|item| (item["arxiv_id"].as_str().unwrap().to_owned(), item.clone()))
        .collect::<BTreeMap<_, _>>();
    for item in input["deferred"]
        .as_array()
        .ok_or_else(|| Error::new("Missing deferrals"))?
    {
        receipt_key(item)?;
        instant(&item["received_at"])?;
        if !item["owned"].is_boolean()
            || !matches!(
                item["reason"].as_str(),
                Some("arxiv-unavailable" | "verification-pending")
            )
        {
            return Err(Error::new("Invalid receipt failure"));
        }
        let id = item["arxiv_id"].as_str().unwrap();
        if covered(item, resolved) {
            continue;
        }
        let previous = pending.get(id);
        if previous.is_some_and(|p| receipt_version(p) > receipt_version(item)) {
            continue;
        }
        let same_version = previous.is_some_and(|p| p["arxiv_version"] == item["arxiv_version"]);
        let previous = previous.filter(|_| same_version);
        let first = previous.map_or(cutoff, |p| instant(&p["first_failed_at"]).unwrap());
        let repeat = previous.is_some_and(|p| p["last_run"] == run);
        let count = previous
            .and_then(|p| p["failure_runs"].as_u64())
            .unwrap_or(0)
            .saturating_add(u64::from(!repeat));
        pending.insert(
            id.to_owned(),
            object([
                ("arxiv_id", item["arxiv_id"].clone()),
                ("arxiv_version", item["arxiv_version"].clone()),
                ("received_at", item["received_at"].clone()),
                ("reason", item["reason"].clone()),
                (
                    "owned",
                    (item["owned"] == true || previous.is_some_and(|p| p["owned"] == true)).into(),
                ),
                ("first_failed_at", utc_stamp_micros(first).into()),
                (
                    "last_failed_at",
                    if repeat {
                        previous.unwrap()["last_failed_at"].clone()
                    } else {
                        utc_stamp_micros(cutoff).into()
                    },
                ),
                ("failure_runs", count.into()),
                ("last_run", run.into()),
            ]),
        );
    }
    // Unrelated public references are retried for a bounded period, never shown
    // as our submissions. Owned failures remain explicitly queued after attention.
    pending.retain(|_, p| !expired(p, cutoff));
    let attention = pending
        .values()
        .filter(|p| {
            p["owned"] == true
                && p["failure_runs"].as_u64().unwrap() >= 2
                && instant(&p["last_failed_at"]).unwrap() - instant(&p["first_failed_at"]).unwrap()
                    >= FAILURE_AGE
        })
        .map(|p| {
            object([
                ("arxiv_id", p["arxiv_id"].clone()),
                ("received_at", p["received_at"].clone()),
                ("reason", p["reason"].clone()),
                ("first_failed_at", p["first_failed_at"].clone()),
                ("last_failed_at", p["last_failed_at"].clone()),
                ("failure_runs", p["failure_runs"].clone()),
            ])
        })
        .collect();
    if pending.is_empty() {
        state.as_object_mut().unwrap().shift_remove("pending");
    } else {
        state["pending"] = Value::Array(pending.into_values().collect());
    }
    validate(Some(&state))?;
    let mut material = state.clone();
    material.as_object_mut().unwrap().shift_remove("watermark");
    let mut old_material = input
        .get("prior_reconciliation")
        .cloned()
        .unwrap_or_else(|| object([]));
    old_material
        .as_object_mut()
        .ok_or_else(|| Error::new("Invalid prior reconciliation"))?
        .shift_remove("watermark");
    let checkpoint = material != old_material
        || prior.is_none_or(|at| instant(&state["watermark"]).unwrap() - at >= HOUR);
    Ok(object([
        ("reconciliation", state),
        ("checkpoint", checkpoint.into()),
        ("attention", Value::Array(attention)),
    ]))
}
pub fn request(input: &Value) -> Result<Value> {
    match input["operation"].as_str() {
        Some("limits") => {
            return Ok(object([
                ("publication_seconds", PUBLICATION_SECONDS.into()),
                (
                    "lanes",
                    Value::Array(vec!["scan".into(), "sweep".into(), "retries".into()]),
                ),
            ]));
        }
        Some("budget") => {
            return Ok(object([(
                "timeout",
                outreach_canon::float(budget(input)?)?,
            )]));
        }
        Some("receipt-plan" | "receipt-advance") => return message(input),
        Some("health") => {
            let previous = &input["previous"];
            return Ok(object([
                (
                    "consecutive_failed",
                    if input["failed"] == true {
                        previous["consecutive_failed"]
                            .as_u64()
                            .unwrap_or(0)
                            .saturating_add(1)
                    } else {
                        0
                    }
                    .into(),
                ),
                (
                    "consecutive_no_progress",
                    if input["stalled"] == true {
                        previous["consecutive_no_progress"]
                            .as_u64()
                            .unwrap_or(0)
                            .saturating_add(1)
                    } else {
                        0
                    }
                    .into(),
                ),
            ]));
        }
        _ => {}
    }
    let mut state = migrated(input);
    let prior = validate(
        input
            .get("prior_reconciliation")
            .or_else(|| input.get("reconciliation"))
            .map(|_| &state),
    )?;
    if input["operation"] == "validate" {
        return Ok(object([]));
    }
    let floor = instant(&input["live_since"])?;
    let cutoff = instant(&input["until"])?;
    if floor > cutoff || prior.is_some_and(|v| v > cutoff) {
        return Err(Error::new("Submission boundary is in the future"));
    }
    let last_full = state.get("last_full_sweep").map(instant).transpose()?;
    if last_full.is_some_and(|at| at > cutoff) {
        return Err(Error::new("Full sweep is in the future"));
    }
    if input["operation"] == "finish" {
        let prior = input
            .get("prior_reconciliation")
            .map(|s| instant(&s["watermark"]))
            .transpose()?;
        return finish(input, state, prior, cutoff);
    }
    if input["operation"] == "retries" {
        let attempted = receipt_list(&input["attempted"])?;
        let mut due = state["pending"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|p| !expired(p, cutoff) && retry_at(p) <= cutoff && !covered(p, attempted))
            .collect::<Vec<_>>();
        // Oldest due first prevents a failing prefix from monopolizing the
        // bounded retry share. The daily sweep runs before this lane, so even
        // full-length failed lookups cannot consume its remaining allowance.
        due.sort_by_key(|p| (retry_at(p), p["arxiv_id"].as_str().unwrap()));
        let rows = due
            .into_iter()
            .take(if budget(input)? > 0.0 {
                remaining(input)?.min(RETRY_LOOKUPS)
            } else {
                0
            })
            .cloned()
            .collect();
        return Ok(object([("receipts", Value::Array(rows))]));
    }
    let lane = input.get("lane").and_then(Value::as_str).unwrap_or("scan");
    if !["scan", "sweep"].contains(&lane) {
        return Err(Error::new("Invalid scan lane"));
    }
    let due = last_full.is_none_or(|at| cutoff - at >= FULL_INTERVAL);
    let enabled = budget(input)? > 0.0
        && remaining(input)? > 0
        && (lane == "scan"
            || state.get("sweep").is_some()
            || (due && state["scan"]["full"] != true));
    let mut start = if lane == "sweep" {
        floor
    } else {
        prior.map_or(floor, |v| (v - OVERLAP).max(floor))
    };
    if lane == "scan"
        && let Some(since) = input.get("since")
    {
        let at = instant(since)?;
        if at > cutoff {
            return Err(Error::new("Submission boundary is in the future"));
        }
        start = start.min(at.max(floor));
    }
    let scan = state.get(lane).cloned().unwrap_or_else(|| {
        object([
            ("since", utc_stamp_micros(start).into()),
            ("until", utc_stamp_micros(cutoff).into()),
            ("completed", Value::Array(vec![])),
            (
                "full",
                (lane == "sweep" || (last_full.is_none() && start == floor)).into(),
            ),
        ])
    });
    let start = instant(&scan["since"])?;
    let end = instant(&scan["until"])?;
    if start < floor || end > cutoff {
        return Err(Error::new("Scan outside live boundary"));
    }
    if input["operation"] == "window" {
        return Ok(object([
            ("enabled", enabled.into()),
            ("since", scan["since"].clone()),
            ("until", scan["until"].clone()),
            ("partial", scan["partial"].clone()),
            ("batch_messages", BATCH_MESSAGES.into()),
            ("provider_seconds", outreach_canon::float(PROVIDER_SECONDS)?),
        ]));
    }
    let rows = input["page"]
        .as_array()
        .filter(|v| v.len() <= BATCH_MESSAGES)
        .ok_or_else(|| Error::new("Page exceeds batch bound"))?;
    identifiers(&Value::Array(
        rows.iter().map(|r| r["id"].clone()).collect(),
    ))?;
    let dates = rows
        .iter()
        .map(|r| instant(&r["receivedDateTime"]))
        .collect::<Result<Vec<_>>>()?;
    if dates.iter().any(|at| *at < start || *at > end) || dates.windows(2).any(|w| w[0] > w[1]) {
        return Err(Error::new("Page must be ascending inside scan boundary"));
    }
    let old = identifiers(&scan["completed"])?;
    let available = rows
        .iter()
        .enumerate()
        .filter(|(i, r)| dates[*i] != start || !old.iter().any(|id| r["id"] == *id))
        .map(|(i, _)| i)
        .collect::<Vec<_>>();
    if input["operation"] == "listing" {
        let next = &input["next_page"];
        if !next.is_null()
            && !next.as_str().is_some_and(|s| {
                [
                    "https://graph.microsoft.com/v1.0/me/mailFolders/inbox/messages?",
                    "https://graph.microsoft.com/v1.0/me/mailFolders('inbox')/messages?",
                ]
                .iter()
                .any(|prefix| s.starts_with(prefix))
                    && !s
                        .chars()
                        .any(|c| c.is_control() || c == ' ' || c == '\\' || c == '#')
            })
        {
            return Err(Error::new("Invalid ephemeral Graph page"));
        }
        return Ok(object([
            (
                "indices",
                Value::Array(available.iter().copied().map(Value::from).collect()),
            ),
            (
                "continue",
                (available.is_empty() && !next.is_null() && enabled).into(),
            ),
            ("exhausted", next.is_null().into()),
        ]));
    }
    let processed = input["processed"]
        .as_u64()
        .filter(|n| *n <= available.len() as u64)
        .ok_or_else(|| Error::new("Invalid processed prefix"))? as usize;
    if input["operation"] == "plan" {
        return Ok(object([(
            "index",
            if enabled && processed < remaining(input)? {
                available
                    .get(processed)
                    .copied()
                    .map_or(Value::Null, Value::from)
            } else {
                Value::Null
            },
        )]));
    }
    if input["operation"] != "advance" {
        return Err(Error::new("Unknown reconciliation operation"));
    }
    let received = &available[..processed];
    let old_partial = &scan["partial"];
    let old_partial_unprocessed = !old_partial.is_null()
        && !received
            .iter()
            .any(|i| rows[*i]["id"] == old_partial["message_id"])
        && (available[processed..]
            .iter()
            .any(|i| rows[*i]["id"] == old_partial["message_id"])
            || (input["exhausted"] != true && received.last().is_none_or(|i| dates[*i] == start)));
    let carried_partial = if input["partial"].is_null() && old_partial_unprocessed {
        scan["partial"].clone()
    } else {
        Value::Null
    };
    let partial = if carried_partial.is_null() {
        &input["partial"]
    } else {
        &carried_partial
    };
    let partial_at = if partial.is_null() {
        None
    } else {
        let at = instant(&partial["received_at"])?;
        if carried_partial.is_null()
            && available
                .get(processed)
                .is_none_or(|i| dates[*i] != at || rows[*i]["id"] != partial["message_id"])
        {
            return Err(Error::new("Partial outside processed prefix"));
        }
        Some(at)
    };
    let exhausted =
        processed == available.len() && input["exhausted"] == true && partial_at.is_none();
    let cursor = partial_at.unwrap_or_else(|| received.last().map_or(start, |i| dates[*i]));
    if lane == "scan" {
        state["watermark"] = utc_stamp_micros(if exhausted {
            end
        } else {
            cursor.max(prior.unwrap_or(floor))
        })
        .into();
    }
    if exhausted {
        state.as_object_mut().unwrap().shift_remove(lane);
        if scan["full"] == true {
            state["last_full_sweep"] = utc_stamp_micros(end).into();
        }
    } else {
        let mut ids = if cursor == start { old } else { vec![] };
        ids.extend(
            received
                .iter()
                .filter(|i| dates[**i] == cursor)
                .map(|i| rows[*i]["id"].as_str().unwrap().to_owned()),
        );
        ids.sort();
        ids.dedup();
        state[lane] = object([
            ("since", utc_stamp_micros(cursor).into()),
            ("until", scan["until"].clone()),
            (
                "completed",
                Value::Array(ids.into_iter().map(Value::from).collect()),
            ),
            ("full", scan["full"].clone()),
        ]);
        if !partial.is_null() {
            state[lane]["partial"] = partial.clone();
        }
    }
    validate(Some(&state))?;
    Ok(object([("reconciliation", state)]))
}

pub trait PublicationStore {
    fn prepare(&mut self, files: &Value) -> Result<Option<String>>;
    fn push(&mut self, commit: &str) -> Result<()>;
    fn activate(&mut self, commit: &str, files: &Value) -> Result<()>;
    fn retryable(&self) -> bool {
        false
    }
}
pub fn persist(files: &Value, store: &mut impl PublicationStore) -> Result<Value> {
    let entries = files
        .as_object()
        .ok_or_else(|| Error::new("Invalid submission files"))?;
    if entries.is_empty()
        || entries.keys().any(|p| !PATHS.contains(&p.as_str()))
        || entries.values().any(|v| !v.is_string())
    {
        return Err(Error::new("Invalid submission files"));
    }
    for attempt in 0..2 {
        let Some(commit) = store.prepare(files)? else {
            return Ok(object([
                ("committed", false.into()),
                ("reason", "unchanged".into()),
            ]));
        };
        if store.push(&commit).is_err() {
            if attempt == 0 && store.retryable() {
                continue;
            }
            return Ok(object([
                ("committed", false.into()),
                ("reason", "push-failed".into()),
            ]));
        }
        store.activate(&commit, files)?;
        return Ok(object([("committed", true.into())]));
    }
    unreachable!()
}

/// Three-way JSON patch: retain independent remote edits, refuse conflicts.
pub fn merge(base: &Value, ours: &Value, theirs: &Value) -> Result<Value> {
    if ours == base || ours == theirs {
        return Ok(theirs.clone());
    }
    if theirs == base {
        return Ok(ours.clone());
    }
    if let (Some(base), Some(ours), Some(theirs)) =
        (base.as_object(), ours.as_object(), theirs.as_object())
    {
        let mut result = object([]);
        for key in base
            .keys()
            .chain(ours.keys())
            .chain(theirs.keys())
            .collect::<std::collections::BTreeSet<_>>()
        {
            let value = merge(
                base.get(key).unwrap_or(&Value::Null),
                ours.get(key).unwrap_or(&Value::Null),
                theirs.get(key).unwrap_or(&Value::Null),
            )?;
            if !value.is_null() {
                result[key] = value;
            }
        }
        return Ok(result);
    }
    if let (Some(base), Some(ours), Some(theirs)) =
        (base.as_array(), ours.as_array(), theirs.as_array())
        && base
            .iter()
            .chain(ours)
            .chain(theirs)
            .all(|r| r["id"].is_string())
    {
        let mut result = vec![];
        for id in theirs
            .iter()
            .chain(ours)
            .chain(base)
            .map(|r| r["id"].as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>()
        {
            let find = |rows: &[Value]| {
                rows.iter()
                    .find(|r| r["id"] == id)
                    .unwrap_or(&Value::Null)
                    .clone()
            };
            let row = merge(&find(base), &find(ours), &find(theirs))?;
            if !row.is_null() {
                result.push(row);
            }
        }
        return Ok(Value::Array(result));
    }
    Err(Error::new("Concurrent submission publication conflict"))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn batch() -> Value {
        object([
            ("operation", "advance".into()),
            ("live_since", "2026-11-01T00:00:00Z".into()),
            ("until", "2026-11-10T00:00:00Z".into()),
            ("elapsed_seconds", 0.into()),
            ("processed", 1.into()),
            ("exhausted", false.into()),
            ("deferred", Value::Array(vec![])),
            (
                "page",
                Value::Array(vec![object([
                    ("id", "a".into()),
                    ("receivedDateTime", "2026-11-02T00:00:00Z".into()),
                ])]),
            ),
        ])
    }
    #[test]
    fn a_full_provider_allowance_must_fit_before_verification() {
        let mut input = batch();
        input["operation"] = "budget".into();
        for (elapsed, timeout) in [(0.0, 10.0), (15.0, 10.0), (15.001, 0.0), (25.0, 0.0)] {
            input["elapsed_seconds"] = outreach_canon::float(elapsed).unwrap();
            assert_eq!(request(&input).unwrap()["timeout"].as_f64(), Some(timeout));
        }
    }
    #[test]
    fn keyset_carries_only_ids_at_the_cursor_and_never_a_next_link() {
        let mut input = batch();
        let state = request(&input).unwrap()["reconciliation"].clone();
        assert_eq!(state["scan"]["since"], input["page"][0]["receivedDateTime"]);
        assert_eq!(state["scan"]["completed"], Value::Array(vec!["a".into()]));
        assert!(state["scan"].get("page").is_none());
        input["reconciliation"] = state;
        input["processed"] = 0.into();
        input["operation"] = "plan".into();
        assert!(request(&input).unwrap()["index"].is_null());
        input["page"][0]["id"] = "new-at-same-time".into();
        assert_eq!(request(&input).unwrap()["index"], 0);
    }
    #[test]
    fn attention_requires_owned_failures_in_distinct_runs_spanning_fourteen_days() {
        for owned in [false, true] {
            let mut input = batch();
            input["operation"] = "finish".into();
            input["until"] = "2026-11-20T00:00:00Z".into();
            input["run_id"] = "first-run".into();
            input["resolved"] = Value::Array(vec![]);
            let failure = object([
                ("arxiv_id", "2611.99101".into()),
                ("arxiv_version", "v1".into()),
                ("received_at", "2026-11-02T00:00:00Z".into()),
                ("reason", "verification-pending".into()),
                ("owned", owned.into()),
            ]);
            input["deferred"] = Value::Array(vec![failure.clone(), failure.clone()]);
            let first = request(&input).unwrap();
            assert_eq!(first["attention"], Value::Array(vec![]));
            assert_eq!(first["reconciliation"]["pending"][0]["failure_runs"], 1);
            input["reconciliation"] = first["reconciliation"].clone();
            // Even a repeated reduction of one run cannot increase the count.
            let same_run = request(&input).unwrap();
            assert_eq!(same_run["reconciliation"]["pending"][0]["failure_runs"], 1);
            input["reconciliation"] = same_run["reconciliation"].clone();
            input["until"] = "2026-12-04T00:00:00Z".into();
            input["run_id"] = "no-observation".into();
            input["deferred"] = Value::Array(vec![]);
            let aged = request(&input).unwrap();
            assert_eq!(aged["attention"], Value::Array(vec![]));
            // Elapsed time without a lookup is never an observed failure.
            if owned {
                input["reconciliation"] = aged["reconciliation"].clone();
            }
            input["run_id"] = "second-failed-run".into();
            input["deferred"] = Value::Array(vec![failure]);
            let repeated = request(&input).unwrap();
            assert_eq!(
                repeated["attention"].as_array().unwrap().len(),
                usize::from(owned)
            );
        }
    }
    #[test]
    fn receipt_progress_preserves_completed_versions_and_resumes_remaining_identifiers() {
        let mut input = object([
            ("operation", "receipt-advance".into()),
            ("message_id", "many-links".into()),
            ("received_at", "2026-11-02T00:00:00Z".into()),
            ("processed", 1.into()),
            (
                "receipts",
                Value::Array(vec![
                    object([
                        ("arxiv_id", "2611.99101".into()),
                        ("arxiv_version", "v1".into()),
                    ]),
                    object([
                        ("arxiv_id", "2611.99102".into()),
                        ("arxiv_version", "v1".into()),
                    ]),
                ]),
            ),
        ]);
        input["partial"] = request(&input).unwrap()["partial"].clone();
        input["operation"] = "receipt-plan".into();
        assert_eq!(
            request(&input).unwrap()["indices"],
            Value::Array(vec![1.into()])
        );
        input["receipts"][0]["arxiv_version"] = "v2".into();
        assert_eq!(
            request(&input).unwrap()["indices"],
            Value::Array(vec![0.into(), 1.into()])
        );
    }
    #[test]
    fn sweep_progress_never_moves_the_incremental_watermark_or_scan() {
        let mut input = batch();
        input["reconciliation"] = object([
            ("watermark", "2026-11-10T00:00:00Z".into()),
            ("last_full_sweep", "2026-11-08T00:00:00Z".into()),
        ]);
        input["lane"] = "sweep".into();
        let result = request(&input).unwrap();
        assert_eq!(
            result["reconciliation"]["watermark"],
            input["reconciliation"]["watermark"]
        );
        assert!(result["reconciliation"].get("sweep").is_some());
        assert!(result["reconciliation"].get("scan").is_none());
    }
    #[test]
    fn resolving_an_old_version_cannot_drop_a_newer_pending_receipt() {
        let mut input = batch();
        input["operation"] = "finish".into();
        input["run_id"] = "failed-version-two".into();
        input["deferred"] = Value::Array(vec![object([
            ("arxiv_id", "2611.99101".into()),
            ("arxiv_version", "v2".into()),
            ("received_at", input["page"][0]["receivedDateTime"].clone()),
            ("reason", "verification-pending".into()),
            ("owned", true.into()),
        ])]);
        input["resolved"] = Value::Array(vec![object([
            ("arxiv_id", "2611.99101".into()),
            ("arxiv_version", "v1".into()),
        ])]);
        let first = request(&input).unwrap();
        assert_eq!(first["reconciliation"]["pending"][0]["arxiv_version"], "v2");
        input["reconciliation"] = first["reconciliation"].clone();
        input["operation"] = "retries".into();
        input["until"] = "2026-11-10T00:15:00Z".into();
        input["attempted"] = input["resolved"].clone();
        assert_eq!(
            request(&input).unwrap()["receipts"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        input["operation"] = "finish".into();
        input["deferred"] = Value::Array(vec![]);
        input["resolved"][0]["arxiv_version"] = "v2".into();
        assert!(
            request(&input).unwrap()["reconciliation"]
                .get("pending")
                .is_none()
        );
    }
    fn failed_receipt_state() -> Value {
        let mut input = batch();
        input["operation"] = "finish".into();
        input["run_id"] = "first-failure".into();
        input["resolved"] = Value::Array(vec![]);
        input["deferred"] = Value::Array(vec![object([
            ("arxiv_id", "2611.99101".into()),
            ("arxiv_version", "v2".into()),
            ("received_at", "2026-11-02T00:00:00Z".into()),
            ("reason", "verification-pending".into()),
            ("owned", false.into()),
        ])]);
        request(&input).unwrap()["reconciliation"].clone()
    }
    #[test]
    fn retries_back_off_at_exact_boundaries_and_cap_at_one_day() {
        let mut input = batch();
        input["operation"] = "retries".into();
        input["attempted"] = Value::Array(vec![]);
        input["reconciliation"] = failed_receipt_state();
        let first = instant(&input["until"]).unwrap();
        for (failures, minutes) in [
            (1, 15),
            (2, 30),
            (3, 60),
            (4, 120),
            (5, 240),
            (6, 480),
            (7, 960),
            (8, 1440),
            (100, 1440),
        ] {
            input["reconciliation"]["pending"][0]["failure_runs"] = failures.into();
            let due = first + minutes * HOUR / 60;
            input["until"] = utc_stamp_micros(due - 1).into();
            assert_eq!(request(&input).unwrap()["receipts"], Value::Array(vec![]));
            input["until"] = utc_stamp_micros(due).into();
            assert_eq!(
                request(&input).unwrap()["receipts"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
    }
    #[test]
    fn retry_share_is_bounded_oldest_due_first_and_expiry_precedes_lookup() {
        let mut input = batch();
        input["operation"] = "retries".into();
        input["until"] = "2026-11-11T00:00:00Z".into();
        input["attempted"] = Value::Array(vec![]);
        let mut state = failed_receipt_state();
        let mut template = state["pending"][0].clone();
        template["failure_runs"] = 2.into();
        state["pending"] = Value::Array(
            (0..20)
                .rev()
                .map(|i| {
                    let mut row = template.clone();
                    row["arxiv_id"] = format!("2611.{:05}", 80000 + i).into();
                    row
                })
                .collect(),
        );
        // A later identifier with an earlier due time precedes the whole prefix.
        state["pending"][0]["last_failed_at"] = "2026-11-10T00:01:00Z".into();
        state["pending"][0]["failure_runs"] = 1.into();
        input["reconciliation"] = state;
        let selected = request(&input).unwrap()["receipts"].clone();
        assert_eq!(selected.as_array().unwrap().len(), 4);
        assert_eq!(selected[0]["arxiv_id"], "2611.80019");
        input["attempted"] = selected;
        assert_eq!(
            request(&input).unwrap()["receipts"][0]["arxiv_id"],
            "2611.80003"
        );
        input["used_messages"] = 98.into();
        assert_eq!(
            request(&input).unwrap()["receipts"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        input["until"] = "2026-11-24T00:00:00Z".into();
        assert_eq!(request(&input).unwrap()["receipts"], Value::Array(vec![]));
        input["attempted"] = Value::Array(vec![]);
        input["reconciliation"]["pending"][0]["owned"] = true.into();
        assert_eq!(
            request(&input).unwrap()["receipts"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        input["operation"] = "finish".into();
        input["run_id"] = "expiry-without-lookups".into();
        input["resolved"] = Value::Array(vec![]);
        let retained = request(&input).unwrap()["reconciliation"]["pending"].clone();
        assert_eq!(retained.as_array().unwrap().len(), 1);
        assert_eq!(retained[0]["owned"], true);
    }
    #[test]
    fn traversal_cannot_bypass_queued_retries_or_repeat_an_attempted_version() {
        let mut input = object([
            ("operation", "receipt-plan".into()),
            ("reconciliation", failed_receipt_state()),
            ("message_id", "queued-references".into()),
            ("received_at", "2026-11-02T00:00:00Z".into()),
            (
                "receipts",
                Value::Array(vec![
                    object([
                        ("arxiv_id", "2611.99101".into()),
                        ("arxiv_version", "v1".into()),
                    ]),
                    object([
                        ("arxiv_id", "2611.99101".into()),
                        ("arxiv_version", "v2".into()),
                    ]),
                    object([
                        ("arxiv_id", "2611.99101".into()),
                        ("arxiv_version", "v3".into()),
                    ]),
                    object([
                        ("arxiv_id", "2611.99102".into()),
                        ("arxiv_version", "v1".into()),
                    ]),
                ]),
            ),
        ]);
        input["attempted"] = Value::Array(vec![input["receipts"][3].clone()]);
        assert_eq!(
            request(&input).unwrap()["indices"],
            Value::Array(vec![2.into()])
        );
        input["operation"] = "receipt-advance".into();
        input["processed"] = 0.into();
        assert_eq!(
            request(&input).unwrap()["partial"]["completed"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        input["processed"] = 1.into();
        assert!(request(&input).unwrap()["partial"].is_null());
    }
    #[test]
    fn unobserved_and_duplicate_failures_do_not_rewrite_history_or_checkpoint() {
        let mut input = batch();
        input["operation"] = "finish".into();
        input["reconciliation"] = failed_receipt_state();
        input["prior_reconciliation"] = input["reconciliation"].clone();
        input["resolved"] = Value::Array(vec![]);
        input["run_id"] = "idle-run".into();
        input["until"] = "2026-11-10T00:01:00Z".into();
        for duplicate in [false, true] {
            if duplicate {
                input["run_id"] = "first-failure".into();
                input["deferred"] = input["reconciliation"]["pending"].clone();
            }
            let result = request(&input).unwrap();
            assert_eq!(result["reconciliation"], input["prior_reconciliation"]);
            assert_eq!(result["checkpoint"], false);
        }
    }
    #[test]
    fn a_listing_that_uses_the_budget_preserves_existing_identifier_progress() {
        let mut input = batch();
        input["partial"] = object([
            ("message_id", "a".into()),
            ("received_at", input["page"][0]["receivedDateTime"].clone()),
            ("completed", Value::Array(vec!["2611.99101@v1".into()])),
        ]);
        input["processed"] = 0.into();
        let state = request(&input).unwrap()["reconciliation"].clone();
        input["reconciliation"] = state.clone();
        input["partial"] = Value::Null;
        input["exhausted"] = true.into();
        input["elapsed_seconds"] = 25.into();
        assert_eq!(request(&input).unwrap()["reconciliation"], state);
    }
    #[test]
    fn malformed_and_out_of_order_pages_refuse_progress() {
        let mut input = batch();
        input["page"][0]["receivedDateTime"] = "2026-10-01T00:00:00Z".into();
        assert!(request(&input).is_err());
        input = batch();
        input["page"] = Value::Array(vec![input["page"][0].clone(); 101]);
        assert!(request(&input).is_err());
        input = batch();
        input["operation"] = "listing".into();
        input["next_page"] = "https://synthetic.invalid/messages?skip=1".into();
        assert!(request(&input).is_err());
    }
    #[test]
    fn catalog_three_way_merge_preserves_independent_enrollment_and_refuses_conflicts() {
        let base = object([
            ("notes", Value::Array(vec![])),
            ("publications", Value::Array(vec![])),
        ]);
        let mut ours = base.clone();
        let mut theirs = base.clone();
        ours["publications"] = Value::Array(vec![object([("id", "paper".into())])]);
        theirs["notes"] = Value::Array(vec![object([("id", "note".into())])]);
        let result = merge(&base, &ours, &theirs).unwrap();
        assert_eq!(result["notes"], theirs["notes"]);
        assert_eq!(result["publications"], ours["publications"]);
        assert!(merge(&1.into(), &2.into(), &3.into()).is_err());
    }
    struct Store {
        calls: Vec<&'static str>,
        failures: usize,
        retry: bool,
    }
    impl PublicationStore for Store {
        fn prepare(&mut self, _: &Value) -> Result<Option<String>> {
            self.calls.push("prepare");
            Ok(Some("commit".into()))
        }
        fn push(&mut self, _: &str) -> Result<()> {
            self.calls.push("push");
            if self.failures > 0 {
                self.failures -= 1;
                Err(Error::new("synthetic refusal"))
            } else {
                Ok(())
            }
        }
        fn retryable(&self) -> bool {
            self.retry
        }
        fn activate(&mut self, _: &str, _: &Value) -> Result<()> {
            self.calls.push("activate");
            Ok(())
        }
    }
    #[test]
    fn non_fast_forward_retries_once_and_only_successful_push_can_activate() {
        for (failures, retry, expected) in [
            (
                1,
                true,
                vec!["prepare", "push", "prepare", "push", "activate"],
            ),
            (2, true, vec!["prepare", "push", "prepare", "push"]),
            (1, false, vec!["prepare", "push"]),
        ] {
            let mut store = Store {
                calls: vec![],
                failures,
                retry,
            };
            persist(
                &object([("tables/submission-sync.json", "{}".into())]),
                &mut store,
            )
            .unwrap();
            assert_eq!(store.calls, expected);
        }
    }
    #[test]
    fn health_counts_consecutive_runs_and_resets_after_recovery() {
        let mut input = object([
            ("operation", "health".into()),
            ("failed", true.into()),
            ("stalled", true.into()),
        ]);
        let first = request(&input).unwrap();
        input["previous"] = first;
        let second = request(&input).unwrap();
        assert_eq!(second["consecutive_failed"], 2);
        assert_eq!(second["consecutive_no_progress"], 2);
        input["previous"] = second;
        input["failed"] = false.into();
        input["stalled"] = false.into();
        assert_eq!(request(&input).unwrap()["consecutive_failed"], 0);
    }
}
