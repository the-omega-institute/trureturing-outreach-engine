//! Completed results and task retirement (managed/control.py). All I/O, clocks,
//! deadlines and deferrals enter through ports; the serialized caller owns rows.
use crate::{
    array,
    cma::{Agents, Artifact, MessageIntent, RetireIntent},
    gates,
    ingest::Replay,
    mathesis_delivery::{DeliveryPorts, StageError, StageResult},
    object,
    persistence::Persisted,
    s, string,
    task_writes::{identity_hold, source_staging_hold, source_staging_retry},
    truth,
    validation::{keys, require},
};
use outreach_canon::{Value, digest, float, sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const REPAIR_REASON: &str = "Completed CMA result needs repair: ";
const REPAIR_LIMIT: i64 = 2;
use crate::sandbox_lifecycle::cleanup;
const RETIRE_LIMIT: i64 = 3;

/// Immutable task Release preservation has Python's existing input-asset
/// boundary (like mailbox::attachments::Inputs). It cannot publish a pointer.
pub trait Artifacts {
    fn repo(&self) -> Option<&str>;
    fn preserve(&mut self, artifact: &Value, bytes: &[u8]) -> StageResult<()>;
    fn read(&mut self, artifact: &Value) -> StageResult<Vec<u8>>;
}
pub trait Runtime {
    fn now(&self) -> f64;
    fn limit(&self) -> f64;
    fn tick(&self) -> bool;
    fn defer(&mut self, key: &str);
    fn artifact_deadline(&mut self, _deadline: Option<f64>) {}
    /// Shadow callers can isolate unavailable evidence/effects per queue unit.
    fn begin_task(&mut self, _row: &Value, _tables: &Value) {}
    fn end_task(&mut self, _tables: &mut Value, _outcome: &StageResult<()>) -> bool {
        false
    }
    fn history_slot(&mut self) -> bool {
        true
    }
    fn last_artifact_save(&self) -> Option<f64> {
        None
    }
    fn artifact_saved(&mut self, _at: f64) {}
}
pub struct Options {
    pub result_seconds: f64,
    pub unit_seconds: f64,
    pub artifact_workers: usize,
    pub ignore_owners: BTreeSet<String>,
    pub task_ids: Option<BTreeSet<String>>,
    pub stage_started: Option<f64>,
    /// Health's observed pool runtime; absence never implies free capacity.
    pub admission_pool: Option<Value>,
    /// Scenario/partial-stage admission uses the same advance entry point.
    pub collect_results: bool,
    pub repair_results: bool,
    pub retire_tasks: bool,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            result_seconds: 120.,
            unit_seconds: 240.,
            artifact_workers: 4,
            ignore_owners: BTreeSet::new(),
            task_ids: None,
            stage_started: None,
            admission_pool: None,
            collect_results: true,
            repair_results: true,
            retire_tasks: true,
        }
    }
}
fn remove(v: &mut Value, names: &[&str]) {
    if let Some(m) = v.as_object_mut() {
        for name in names {
            m.shift_remove(*name);
        }
    }
}
fn n(v: &Value) -> i64 {
    v.as_i64().unwrap_or(0)
}
pub fn active(state: &Value) -> bool {
    [
        "provisioning",
        "admitting",
        "running",
        "admission-unknown",
        "provision-unknown",
        "credit-wait",
    ]
    .contains(&s(state))
}
pub fn malformed(row: &Value) -> bool {
    row["state"] == "held"
        && row["data"].get("result").is_none()
        && s(&row["data"]["reason"]).starts_with(REPAIR_REASON)
}
/// A lost stop response keeps the slot until observation proves it released.
pub fn holds_slot(row: &Value) -> bool {
    let c = &row["data"]["cleanup"];
    row["state"] != "queued"
        && !active(&row["state"])
        && truth(&row["data"]["agent_id"])
        && !truth(&c["deleted"])
        && !truth(&c["stopped"])
        && !["stopping", "stopped", "deleting", "deleted"].contains(&s(&c["status"]))
}
pub fn artifact_key(repo: Option<&str>, a: &Value) -> outreach_canon::Result<String> {
    digest(&Value::Array(vec![
        repo.map(string).unwrap_or(Value::Null),
        a["release_tag"].clone(),
        a["name"].clone(),
        a["bytes"].clone(),
        a["sha256"].clone(),
    ]))
}
pub fn output_text(response: &Value) -> String {
    for item in array(&response["output"]).iter().rev() {
        if item["type"] != "message" {
            continue;
        }
        let chunks: Vec<_> = array(&item["content"])
            .iter()
            .filter(|p| p["type"] == "output_text")
            .map(|p| s(&p["text"]))
            .collect();
        if chunks.iter().any(|v| !v.is_empty()) {
            return chunks.join("\n");
        }
    }
    String::new()
}
fn message(e: &StageError) -> &str {
    s(e.summary.get("message").unwrap_or(&e.summary["reason"]))
}
fn diagnostic(e: &StageError) -> String {
    format!(
        "{}: {}",
        s(&e.summary["type"]),
        message(e).chars().take(300).collect::<String>()
    )
}
fn ordinary(e: &StageError) -> bool {
    !e.is_interruption()
}
fn contract(e: &StageError) -> bool {
    ["ValueError", "KeyError", "TypeError"]
        .iter()
        .any(|k| e.is_a(k))
}
fn json(raw: &str) -> StageResult<Value> {
    outreach_canon::decode_json(raw).map_err(|e| StageError {
        summary: object([
            ("type", string("JSONDecodeError")),
            ("message", string(e.to_string())),
        ]),
    })
}
fn due(r: &Replay<'_>, lane: &str, row: &Value, binding: &Value) -> StageResult<bool> {
    let v = r.state(&format!("recheck:{lane}:{}", s(&row["id"])));
    Ok(v["binding"] != digest(binding)? || r.now >= v["next_at"].as_f64().unwrap_or(0.))
}
fn backoff(
    r: &mut Replay<'_>,
    p: &mut impl DeliveryPorts,
    lane: &str,
    row: &Value,
    binding: &Value,
) -> StageResult<()> {
    r.set_state(
        &format!("recheck:{lane}:{}", s(&row["id"])),
        object([
            ("binding", string(digest(binding)?)),
            ("checked_at", r.clock_value.clone()),
            ("next_at", float(r.now + 1800.)?),
        ]),
    )?;
    p.save(&r.tables)
}
fn update(r: &mut Replay<'_>, row: &mut Value, state: &str, data: &Value) -> StageResult<()> {
    r.update(row, state, data.clone())?;
    *row = r.task(&row["id"])?;
    Ok(())
}
fn owners(row: &Value, ignore: &BTreeSet<String>) -> BTreeSet<String> {
    std::iter::once(&row["owner"])
        .chain(array(&row["request"]["inputs"]["owner_ids"]))
        .filter_map(Value::as_str)
        .filter(|s| !ignore.contains(*s))
        .map(str::to_owned)
        .collect()
}
fn self_contacts(r: &Replay<'_>) -> BTreeSet<String> {
    (|| -> outreach_canon::Result<BTreeSet<String>> {
        let address = crate::registry::email(&r.environment.config["mailbox"]["account"])?;
        Ok(crate::registry::people(&r.environment.tables)?
            .iter()
            .filter(|p| array(&p["emails"]).iter().any(|v| v == &address))
            .map(|p| s(&p["id"]).to_owned())
            .collect())
    })()
    .unwrap_or_default()
}
/// Queue exactly one correction on the original Agent; admission replays this
/// saved command. Pausing never destroys its existing handles.
pub fn queue_repair(
    r: &mut Replay<'_>,
    p: &mut impl DeliveryPorts,
    row: &Value,
    ignore: &BTreeSet<String>,
) -> StageResult<Value> {
    let config = &r.environment.config;
    let mut d = row["data"].clone();
    if !malformed(row)
        || truth(&config["paused"])
        || !truth(&config["kinds"][s(&row["kind"])])
        || !truth(&d["agent_id"])
        || !truth(&d["response_id"])
        || truth(&d["cleanup"]["deleted"])
        || n(&d["repair_attempts"]) >= REPAIR_LIMIT
    {
        return Ok(row.clone());
    }
    let busy: Vec<_> = r
        .rows("tasks")
        .iter()
        .filter(|r| active(&r["state"]))
        .collect();
    if busy.len() as i64 >= n(&config["max_active"])
        || busy
            .iter()
            .any(|r| !owners(r, ignore).is_disjoint(&owners(row, ignore)))
    {
        return Ok(row.clone());
    }
    let attempt = n(&d["repair_attempts"]) + 1;
    let error = if d["repair_error"].is_null() {
        json(s(&d["response_text"]))
            .and_then(|v| {
                crate::results::validate_collection(&v, row, r.environment, true)
                    .map_err(Into::into)
            })
            .err()
            .map(|e| message(&e).to_owned())
            .unwrap_or_else(|| {
                s(&d["reason"])
                    .strip_prefix(REPAIR_REASON)
                    .unwrap_or_default()
                    .into()
            })
    } else {
        s(&d["repair_error"]).into()
    };
    let repair = object([
        (
            "command_key",
            string(format!(
                "outreach-repair-{}-{attempt}",
                s(&row["request_hash"])
            )),
        ),
        ("source_response_id", d["response_id"].clone()),
        (
            "response_text",
            d.get("response_text")
                .cloned()
                .unwrap_or_else(|| string("")),
        ),
        ("error", string(&error)),
        (
            "prompt",
            string(format!(
                "Correct the final result for the same Outreach task {}.\nReturn only the corrected final JSON object for the same task. Do not redo the research. Keep artifacts unchanged unless the error concerns them. All original task and policy gates still apply.\nExact validation error:\n{error}",
                s(&row["id"])
            )),
        ),
    ]);
    let mut repairs = array(&d["repairs"]).to_vec();
    repairs.push(repair);
    d["repair_attempts"] = attempt.into();
    d["repairs"] = Value::Array(repairs);
    let mut row = row.clone();
    update(r, &mut row, "admitting", &d)?;
    p.save_forced(&r.tables)?;
    Ok(row)
}
fn metadata(result: &Value, shortnote: bool, a: &Value, raw: &[u8]) -> StageResult<()> {
    if shortnote
        && result["outcome"] == "completed"
        && a["name"] == "metadata.json"
        && crate::shortnote_package::uses_legacy_metadata(result)?
    {
        let text = outreach_canon::decode_utf8(raw)?;
        crate::shortnote_package::reviewed_metadata(&outreach_canon::parse_unique(text)?)?;
    }
    Ok(())
}

fn read_agent_artifact(
    agents: &mut impl Agents,
    agent: &str,
    a: &Value,
) -> StageResult<Option<Vec<u8>>> {
    require(
        !agent.is_empty(),
        "Agent file delivery needs its original Agent",
    )?;
    let descriptor = Artifact {
        path: s(&a["agent_path"]).into(),
        bytes: a["bytes"].as_u64().unwrap_or(0),
        sha256: s(&a["sha256"]).into(),
    };
    match agents.artifacts(agent, &[descriptor]) {
        Ok(mut v) if v.len() == 1 => Ok(v.pop()),
        Ok(_) => Err(outreach_canon::Error::new("Artifact readback failed").into()),
        Err(e) if e.summary["type"] == "ArtifactDeferred" => Ok(None),
        Err(e)
            if message(&e).contains("file_runtime_not_ready")
                || s(&e.summary["body_text"]).contains("file_runtime_not_ready") =>
        {
            Err(outreach_canon::Error::new(format!(
                "Artifact {} could not be read: the Agent file runtime was not ready \
                 (file_runtime_not_ready). Confirm every listed deliverable still exists unchanged \
                 in your worktree and return the same final JSON.",
                s(&a["agent_path"])
            ))
            .into())
        }
        Err(e) => Err(e),
    }
}

struct CollectionClock {
    started: f64,
    previous: f64,
    last_save: f64,
    dirty: bool,
}
#[allow(clippy::too_many_arguments)]
fn checkpoint(
    r: &mut Replay<'_>,
    p: &mut impl DeliveryPorts,
    runtime: &mut impl Runtime,
    row: &mut Value,
    data: &mut Value,
    total: usize,
    clock: &mut CollectionClock,
    stopped: bool,
) -> StageResult<()> {
    let elapsed = clock.previous + runtime.now() - clock.started;
    // Decimal formatting rounds the original binary64 directly, as Python's
    // round(x, 3) does; multiplying by 1000 introduces a second rounding.
    let seconds = format!("{elapsed:.3}")
        .parse::<f64>()
        .map_err(|_| outreach_canon::Error::new("Invalid artifact collection time"))?;
    let collection = object([("total", total.into()), ("seconds_spent", float(seconds)?)]);
    if data["artifact_progress"]
        != row["data"]
            .get("artifact_progress")
            .cloned()
            .unwrap_or_else(|| object([]))
        || (stopped && collection != row["data"]["artifact_collection"])
    {
        data["artifact_collection"] = collection;
        let state = s(&row["state"]).to_owned();
        update(r, row, &state, data)?;
        clock.dirty = true;
    }
    if stopped || (runtime.tick() && clock.dirty && runtime.now() - clock.last_save >= 30.) {
        p.save_forced(&r.tables)?;
        clock.last_save = runtime.now();
        runtime.artifact_saved(clock.last_save);
        clock.dirty = false;
    } else if !runtime.tick() {
        p.save(&r.tables)?;
    }
    Ok(())
}
/// Reads use one descriptor per CMA batch: the adapter serializes all reads and
/// supplies file_capacity's 3/10-second retry. Preservation/readback can resume
/// independently, and runtime paths disappear only after every file verifies.
#[allow(clippy::too_many_arguments)]
fn verify(
    r: &mut Replay<'_>,
    agents: &mut impl Agents,
    artifacts: &mut impl Artifacts,
    p: &mut impl DeliveryPorts,
    runtime: &mut impl Runtime,
    row: &mut Value,
    data: &mut Value,
    result: &mut Value,
    presentation: &mut Value,
    clock: &mut CollectionClock,
    unit: f64,
    workers: usize,
) -> StageResult<bool> {
    let reference = result["packet"]["artifact"].as_str().map(str::to_owned);
    let shortnote = row["kind"] == "shortnote";
    let rules = r.shortnote_repairs(row, result).map_err(|e| StageError {
        summary: object([
            ("type", string("RuntimeError")),
            ("message", string(e.to_string())),
        ]),
    })?;
    let mut remaining = vec![];
    let mut uploads = BTreeSet::new();
    let mut progress = object([]);
    for a in array(&result["artifacts"]) {
        let key = artifact_key(artifacts.repo(), a)?;
        if let Some(value) = data["artifact_progress"].get(&key) {
            progress[&key] = value.clone();
        }
        if a.get("agent_path").is_some() && !["preserved", "verified"].contains(&s(&progress[&key]))
        {
            uploads.insert(s(&a["name"]).to_owned());
        }
        if reference.as_deref() == a["name"].as_str()
            || presentation.get(s(&a["name"])).is_some()
            || progress[&key] != "verified"
        {
            remaining.push(a.clone());
        }
    }
    // Check the selected text before *any* upload. In particular, a PDF
    // preserved before a failed TeX check could never be rebuilt in place.
    // Stage only pending Agent bytes. Existing Release readbacks are final.
    let mut preview = Vec::new();
    if let Some(rules) = &rules
        && !uploads.is_empty()
    {
        remaining.retain(|a| {
            if rules.selected(a, presentation) {
                preview.push(a.clone());
                uploads.contains(s(&a["name"]))
            } else {
                true
            }
        });
    }
    let mut staged = BTreeMap::<String, Vec<u8>>::new();
    data["artifact_progress"] = progress;
    if runtime.tick() {
        remaining.sort_by_key(|a| reference.as_deref() == a["name"].as_str());
    }
    let first_upload = preview.len();
    preview.append(&mut remaining);
    let remaining = preview;
    let mut checked_readback = false;
    let total = array(&result["artifacts"]).len();
    let within = |rt: &dyn Runtime| !rt.tick() || rt.now() < unit;
    let batch_size = if runtime.tick() {
        workers
    } else {
        remaining.len()
    };
    let mut offset = 0;
    while offset < remaining.len() {
        if runtime.now()
            >= runtime
                .limit()
                .min(if runtime.tick() { unit } else { f64::INFINITY })
        {
            return Ok(false);
        }
        let mut width = if offset <= first_upload {
            1
        } else {
            batch_size
        };
        if runtime.tick() && reference.is_some() && offset < remaining.len() - 1 {
            width = width.min(remaining.len() - offset - 1);
        }
        let end = (offset + width).min(remaining.len());
        let mut outcomes = Vec::new();
        let mut batch_observed = false;
        // Finish every member of an admitted batch before surfacing its first
        // error, preserving successful siblings even when another file failed.
        for a in &remaining[offset..end] {
            let key = artifact_key(artifacts.repo(), a)?;
            let mut observed = false;
            if runtime.tick() {
                runtime.artifact_deadline(Some(unit));
            }
            let work = (|| -> StageResult<bool> {
                if runtime.now()
                    >= runtime
                        .limit()
                        .min(if runtime.tick() { unit } else { f64::INFINITY })
                {
                    return Ok(false);
                }
                let name = s(&a["name"]);
                if uploads.contains(name) {
                    let raw = match staged.remove(name) {
                        Some(bytes) => bytes,
                        None => match read_agent_artifact(agents, s(&data["agent_id"]), a)? {
                            Some(bytes) => bytes,
                            None => return Ok(false),
                        },
                    };
                    if !within(runtime) {
                        return Ok(false);
                    }
                    metadata(result, shortnote, a, &raw)?;
                    if offset < first_upload {
                        presentation[name] = string(String::from_utf8_lossy(&raw));
                        staged.insert(name.to_owned(), raw);
                        return Ok(true);
                    }
                    artifacts.preserve(a, &raw)?;
                    data["artifact_progress"][&key] = string("preserved");
                    observed = true;
                }
                if !within(runtime) {
                    return Ok(false);
                }
                let raw = artifacts.read(a)?;
                require(
                    a["bytes"].as_u64() == Some(raw.len() as u64) && a["sha256"] == sha256(&raw),
                    "Artifact readback failed",
                )?;
                data["artifact_progress"][&key] = string("verified");
                observed = true;
                metadata(result, shortnote, a, &raw)?;
                if let Some(slot) = presentation.get_mut(s(&a["name"])) {
                    *slot = string(String::from_utf8_lossy(&raw));
                }
                if reference.as_deref() == a["name"].as_str() {
                    result["packet"] = json(outreach_canon::decode_utf8(&raw)?)?;
                }
                Ok(true)
            })();
            if runtime.tick() {
                runtime.artifact_deadline(None);
            }
            batch_observed |= observed;
            outcomes.push(work);
        }
        if batch_observed || runtime.tick() {
            checkpoint(r, p, runtime, row, data, total, clock, false)?;
        }
        for work in outcomes {
            match work {
                Ok(true) => (),
                Ok(false) => return Ok(false),
                Err(e)
                    if runtime.tick()
                        && !within(runtime)
                        && ["TimeoutError", "TimeoutExpired", "URLError"]
                            .iter()
                            .any(|k| e.is_a(k)) =>
                {
                    return Ok(false);
                }
                Err(e) => return Err(e),
            }
        }
        offset = end;
        if offset == first_upload
            && let Some(rules) = &rules
        {
            rules.check(result, presentation)?;
            checked_readback = staged.is_empty();
        }
    }
    if !checked_readback && let Some(rules) = &rules {
        rules.check(result, presentation)?;
    }
    if let Some(a) = result["artifacts"].as_array_mut() {
        for a in a {
            remove(a, &["agent_path"]);
        }
    }
    Ok(true)
}
fn collection_gates(r: &Replay<'_>, row: &Value, result: &Value) -> StageResult<()> {
    crate::results::validate_collection(result, row, r.environment, true)?;
    gates::pipeline(&row["request"], r.rows("tasks"), r.environment)?;
    crate::transitions::source_gate(&row["request"], result, r.rows("tasks"))?;
    gates::parent(&row["request"], r.rows("tasks"), r.environment)?;
    gates::paper(&row["request"], r.environment)?;
    gates::owner(&row["request"], r.environment)?;
    gates::thread(
        &row["request"],
        row["data"].get("thread_inputs"),
        r.environment,
    )?;
    Ok(())
}

fn retire_continuation(
    r: &mut Replay<'_>,
    p: &mut impl DeliveryPorts,
    row: &mut Value,
    fields: Value,
) -> StageResult<()> {
    let mut data = row["data"].clone();
    data["reason"] = fields["reason"].clone();
    data["recovery"] = fields["recovery"].clone();
    update(r, row, "failed", &data)?;
    p.save_forced(&r.tables)?;
    Ok(())
}

/// Collect completed results or checkpoint a same-conversation continuation.
/// Other terminal classes stay with their existing coordinator paths.
#[allow(clippy::too_many_arguments)]
fn collect(
    r: &mut Replay<'_>,
    agents: &mut impl Agents,
    artifacts: &mut impl Artifacts,
    p: &mut impl DeliveryPorts,
    runtime: &mut impl Runtime,
    row: &Value,
    options: &Options,
    defer_collections: bool,
) -> StageResult<CollectionOutcome> {
    if row["state"] != "running" || !due(r, "result", row, &row["data"]["response_id"])? {
        return Ok(CollectionOutcome::Complete);
    }
    let mut row = row.clone();
    let mut d = row["data"].clone();
    let started = runtime.now();
    let saved = d["completed_response"].clone();
    let response = if saved["response_id"] == d["response_id"] {
        object([("status", string("completed"))])
    } else {
        agents.response(s(&d["response_id"]))?
    };
    let turn = crate::turn_recovery::plan(&d, &response, &r.environment.config["recovery"], r.now)?;
    if response["status"] != "completed" && turn.is_null() {
        return Ok(CollectionOutcome::Incomplete);
    }
    if d["recovery"]["scope"] == "observation" && d["recovery"]["status"] == "retry-scheduled" {
        d["recovery"]["status"] = string("recovered");
        remove(&mut d, &["last_error"]);
        update(r, &mut row, "running", &d)?;
        p.save(&r.tables)?;
    }
    let credit = r.state("credit_block");
    if credit["probe_task"] == row["id"] {
        r.clear_state("credit_block")?;
    }
    if !turn.is_null() {
        remove(&mut d, &["last_error", "reason"]);
        for (key, value) in turn["fields"].as_object().expect("turn fields") {
            d[key] = value.clone();
        }
        update(r, &mut row, s(&turn["state"]), &d)?;
        p.save_forced(&r.tables)?;
        return Ok(if turn["state"] == "failed" {
            CollectionOutcome::Complete
        } else {
            CollectionOutcome::Incomplete
        });
    }
    d["response_status"] = string("completed");
    d["response_error"] = Value::Null;
    if truth(&d["recovery"]) {
        d["recovery"]["status"] = string("recovered");
    }
    let text = if saved["response_id"] == d["response_id"] {
        s(&saved["text"]).to_owned()
    } else {
        output_text(&response)
    };
    if saved["response_id"] != d["response_id"] {
        d["completed_response"] = object([
            ("response_id", d["response_id"].clone()),
            ("text", string(&text)),
        ]);
        update(r, &mut row, "running", &d)?;
        p.save(&r.tables)?;
    }
    if defer_collections {
        return Ok(CollectionOutcome::DeferredCollection);
    }
    let mut clock = CollectionClock {
        started,
        previous: d["artifact_collection"]["seconds_spent"]
            .as_f64()
            .unwrap_or(0.),
        last_save: runtime
            .last_artifact_save()
            .unwrap_or(options.stage_started.unwrap_or(started)),
        dirty: false,
    };
    let mut hold = false;
    let mut presentation = Value::Null;
    let outcome = (|| -> StageResult<Option<Value>> {
        let mut result = json(&text)?;
        collection_gates(r, &row, &result)?;
        presentation = crate::shortnote_package::presentation::inputs(s(&row["kind"]), &result)?;
        hold = result["outcome"] == "hold" && truth(&result["artifacts"]);
        let verified = verify(
            r,
            agents,
            artifacts,
            p,
            runtime,
            &mut row,
            &mut d,
            &mut result,
            &mut presentation,
            &mut clock,
            started + options.unit_seconds,
            options.artifact_workers,
        );
        if !verified? {
            runtime.defer(s(&row["id"]));
            checkpoint(
                r,
                p,
                runtime,
                &mut row,
                &mut d,
                array(&result["artifacts"]).len(),
                &mut clock,
                true,
            )?;
            return Ok(None);
        }
        crate::results::validate(&result, &row, r.environment)?;
        Ok(Some(result))
    })();
    match outcome {
        Ok(None) => return Ok(CollectionOutcome::BudgetDeferred),
        Ok(Some(result)) => {
            remove(
                &mut d,
                &[
                    "reason",
                    "repair_error",
                    "last_error",
                    "artifact_progress",
                    "artifact_collection",
                    "completed_response",
                ],
            );
            d["result"] = result;
            let state = crate::shortnote_package::presentation::admit(
                &mut d,
                &presentation,
                &row,
                r.rows("tasks"),
            )?;
            if state == "held"
                && s(&d["result"]["report"])
                    .starts_with(crate::task_writes::SOURCE_STAGING_UNAVAILABLE)
            {
                d["source_staging_held_at"] = r.clock_value.clone();
            }
            update(r, &mut row, state, &d)?;
            p.save(&r.tables)?;
        }
        Err(e) if contract(&e) => {
            remove(&mut d, &["last_error"]);
            let error = message(&e);
            d["response_text"] = string(text);
            d["repair_error"] = string(error);
            d["repair_attempts"] = n(&d["repair_attempts"]).into();
            let mut reason = format!(
                "{REPAIR_REASON}{}",
                error.chars().take(300).collect::<String>()
            );
            if n(&d["repair_attempts"]) >= REPAIR_LIMIT {
                reason.push_str(" (automatic repair limit reached: 2 attempts)");
            }
            d["reason"] = string(reason);
            update(r, &mut row, "held", &d)?;
            p.save(&r.tables)?;
            if hold {
                return Ok(CollectionOutcome::Incomplete);
            }
        }
        Err(e) => return Err(e),
    }
    Ok(CollectionOutcome::Complete)
}
#[derive(PartialEq, Eq)]
enum CollectionOutcome {
    Complete,
    Incomplete,
    BudgetDeferred,
    DeferredCollection,
}
/// Observe/collect with Python's error boundary. Failed observations retain
/// the original response and use the same persisted retry and slow-read delay.
#[allow(clippy::too_many_arguments)]
fn collect_task(
    r: &mut Replay<'_>,
    agents: &mut impl Agents,
    artifacts: &mut impl Artifacts,
    p: &mut impl DeliveryPorts,
    runtime: &mut impl Runtime,
    row: &Value,
    options: &Options,
    defer_collections: bool,
) -> StageResult<CollectionOutcome> {
    let started = runtime.now();
    let result = collect(
        r,
        agents,
        artifacts,
        p,
        runtime,
        row,
        options,
        defer_collections,
    );
    if (!matches!(result, Ok(CollectionOutcome::BudgetDeferred)) && runtime.now() - started >= 20.)
        || result
            .as_ref()
            .is_err_and(|e| e.is_a("TimeoutError") || e.is_a("ConnectionError"))
    {
        backoff(r, p, "result", row, &row["data"]["response_id"])?;
    }
    match result {
        Err(e) if ordinary(&e) => {
            settle_error(r, p, row, &e)?;
            Ok(CollectionOutcome::Incomplete)
        }
        other => other,
    }
}
fn error_class(e: &StageError) -> Option<&'static str> {
    let status = e.summary["http_status"].as_i64();
    if status.is_some_and(|s| [401, 408, 429, 500, 502, 503, 504].contains(&s)) {
        Some("rate-limit")
    } else if status.is_none()
        && !e.is_a("HTTPError")
        && ["URLError", "TimeoutError", "ConnectionError"]
            .iter()
            .any(|k| e.is_a(k))
    {
        Some("network")
    } else {
        None
    }
}
fn settle_error(
    r: &mut Replay<'_>,
    p: &mut impl DeliveryPorts,
    original: &Value,
    e: &StageError,
) -> StageResult<()> {
    let mut row = r.task(&original["id"])?;
    let mut d = row["data"].clone();
    let mut state = s(&row["state"]).to_owned();
    if let Some(class) = error_class(e).filter(|_| {
        [
            "provisioning",
            "provision-unknown",
            "admitting",
            "admission-unknown",
            "running",
        ]
        .contains(&state.as_str())
    }) {
        let counter = if class == "rate-limit" {
            "rate_limit_retries"
        } else {
            "transport_retries"
        };
        let attempts = n(&d[counter]);
        let limit = if class == "network" {
            2
        } else {
            r.environment.config["recovery"]["rate_limit_max_attempts"]
                .as_i64()
                .filter(|v| *v >= 0)
                .unwrap_or(5)
        };
        let mut recovery = object([
            ("scope", string("observation")),
            ("error_class", string(class)),
            ("attempts", attempts.into()),
            ("suggested_exit", string("retry-later")),
            ("retry_state", string(&state)),
        ]);
        if attempts < limit {
            d[counter] = (attempts + 1).into();
            recovery["status"] = string("retry-scheduled");
            recovery["attempts"] = (attempts + 1).into();
            recovery["next_at"] =
                float(r.now + (60. * 2_f64.powi(attempts.min(6) as i32)).min(3600.))?;
            recovery["reason"] = string("Reconcile the original CMA operation/command/response");
            state = match state.as_str() {
                "admitting" => "admission-unknown".into(),
                "provisioning" => "provision-unknown".into(),
                _ => state,
            };
        } else {
            state = "failed".into();
            recovery["status"] = string("needs-operator");
            recovery["suggested_exit"] = string("local-codex");
            recovery["reason"] = string(
                "CMA transport retry limit reached; reconcile original handles before recovery",
            );
            d["reason"] = recovery["reason"].clone();
        }
        d["recovery"] = recovery;
    } else {
        state = match state.as_str() {
            "admitting" => "admission-unknown".into(),
            "provisioning" => "provision-unknown".into(),
            _ => state,
        };
    }
    d["last_error"] = string(diagnostic(e));
    update(r, &mut row, &state, &d)?;
    p.save(&r.tables)
}
fn cleanup_transport(
    r: &mut Replay<'_>,
    row: &mut Value,
    p: &mut impl DeliveryPorts,
    e: &StageError,
) -> StageResult<bool> {
    let status = e.summary["http_status"].as_i64();
    let class = if status.is_some_and(|s| [401, 408, 429, 500, 502, 503, 504].contains(&s)) {
        "rate-limit"
    } else if status.is_none()
        && !e.is_a("HTTPError")
        && ["URLError", "TimeoutError", "ConnectionError"]
            .iter()
            .any(|k| e.is_a(k))
    {
        "network"
    } else {
        return Ok(false);
    };
    let mut d = row["data"].clone();
    let mut c = d
        .get("cleanup")
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| object([]));
    let attempts = n(&c["transport_retries"]) + 1;
    let limit = if class == "network" {
        2
    } else {
        r.environment.config["recovery"]["rate_limit_max_attempts"]
            .as_i64()
            .filter(|v| *v >= 0)
            .unwrap_or(5)
    };
    c["transport_retries"] = attempts.into();
    c["transport_error_class"] = string(class);
    c["transport_error"] = string(diagnostic(e));
    if attempts <= limit {
        c["next_at"] = float(r.now + (60. * 2_f64.powi((attempts - 1).min(6) as i32)).min(3600.))?;
    } else {
        remove(&mut c, &["next_at"]);
        c["operator_check"] = operator(
            &d,
            "Agent retirement transport retries exhausted; reconcile the original handle",
        );
    }
    d["cleanup"] = c;
    let state = s(&row["state"]).to_owned();
    update(r, row, &state, &d)?;
    p.save(&r.tables)?;
    Ok(true)
}
fn operator(data: &Value, reason: &str) -> Value {
    object([
        ("kind", string("cma-agent-cleanup")),
        ("agent_id", data["agent_id"].clone()),
        ("reason", string(reason)),
    ])
}
fn owned(r: &Replay<'_>, data: &Value) -> Option<String> {
    let owned = data["owned_sandbox_id"]
        .as_str()
        .filter(|s| !s.is_empty())?;
    if truth(&data["pool_sandbox_id"])
        || (truth(&r.environment.config["sandbox_pool"])
            && array(&r.state("sandbox_pool"))
                .iter()
                .any(|e| e["sandbox_id"] == owned))
    {
        None
    } else {
        Some(owned.into())
    }
}
fn retire(
    r: &mut Replay<'_>,
    agents: &mut impl Agents,
    p: &mut impl DeliveryPorts,
    row: &Value,
    runtime: &mut impl Runtime,
    budget: &mut RetirementBudget,
    pool: Option<&crate::sandbox_pool::SandboxPool>,
) -> StageResult<()> {
    let mut row = row.clone();
    let mut d = row["data"].clone();
    let mut c = d
        .get("cleanup")
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| object([]));
    let exhausted = malformed(&row) && n(&d["repair_attempts"]) >= REPAIR_LIMIT;
    let repair_pending = row["state"] != "failed"
        && truth(&d["agent_id"])
        && truth(&d["response_id"])
        && d.get("result").is_none()
        && !exhausted;
    let owned = owned(r, &d);
    let inflight = !truth(&c["deleted"]) && c["delete_outcome"] == "accepted";
    let rearm = cleanup::rearm(&c, &d["agent_id"]);
    if active(&row["state"])
        || repair_pending
        || !truth(&d["agent_id"])
        || ((truth(&c["operator_check"]) || n(&c["cleanup_attempts"]) >= RETIRE_LIMIT)
            && !inflight
            && rearm.is_none())
        || r.now < c["next_at"].as_f64().unwrap_or(0.)
        || (truth(&c["deleted"]) && (owned.is_none() || truth(&c["sandbox_retired"])))
        || !due(r, "retire", &row, &d["agent_id"])?
    {
        return Ok(());
    }
    if !budget.allow(r, pool) || !p.allow("advance", s(&row["id"])) {
        return Ok(());
    }
    let started = runtime.now();
    let outcome = (|| -> StageResult<()> {
        if truth(&r.environment.config["sandbox_pool"]) {
            let mut entries = r.state("sandbox_pool");
            let deferred = pool.map_or(&[][..], |p| array(&p.runtime["health_deferred"]));
            crate::sandbox_pool::observe_entries(
                &mut entries,
                r.rows("tasks"),
                &r.clock_value,
                |id| !deferred.contains(id),
            );
            r.set_state("sandbox_pool", entries)?;
        }
        if let Some(next) = rearm {
            let view = match agents.agent(s(&d["agent_id"])) {
                Ok(v) => v,
                Err(e) if ordinary(&e) && e.summary["cma_gone"] == true => {
                    object([("status", "deleted".into())])
                }
                Err(e) if ordinary(&e) => Value::Null,
                Err(e) => return Err(e),
            };
            let sid = owned.as_deref().or_else(|| {
                [
                    &view["sandbox"]["id"],
                    &d["pool_sandbox_id"],
                    &d["sandbox_id"],
                ]
                .into_iter()
                .find_map(|v| v.as_str().filter(|id| !id.is_empty()))
            });
            let sandbox = if let Some(id) = sid.filter(|_| cleanup::needs_sandbox(&view)) {
                match agents.agent_sandbox(id) {
                    Ok(v) => v,
                    Err(e) if ordinary(&e) && e.summary["cma_gone"] == true => {
                        object([("status", "gone".into()), ("id", string(id))])
                    }
                    Err(e) if ordinary(&e) => Value::Null,
                    Err(e) => return Err(e),
                }
            } else {
                Value::Null
            };
            c = cleanup::probe(&c, next, &view, &sandbox, r.now)?;
            d["cleanup"] = c.clone();
            let state = s(&row["state"]).to_owned();
            update(r, &mut row, &state, &d)?;
            p.save(&r.tables)?;
            if truth(&c["deleted"]) {
                eprintln!("cleanup-probe-gone {}", s(&row["id"]));
                return Ok(());
            }
            if truth(&c["operator_check"]) {
                return Ok(());
            }
        }
        let mut key = format!("outreach-retire-{}", s(&row["request_hash"]));
        if truth(&d["execution_restart"]) {
            key += &format!("-execution-{}", s(&d["execution_restart"]));
        }
        let ack = c["operator_check_acknowledged"].clone();
        if truth(&ack) {
            key += &format!("-ack-{}", s(&ack));
        }
        let prior = n(&c["cleanup_attempts"]);
        key += &cleanup::retry_suffix(&c);
        let mut previous = c.clone();
        if truth(&c["not_ready_pending"]) {
            previous["observation_sandbox_id"] = if truth(&d["pool_sandbox_id"]) {
                d["pool_sandbox_id"].clone()
            } else {
                d["sandbox_id"].clone()
            };
        }
        let intent = RetireIntent {
            agent: s(&d["agent_id"]).into(),
            key,
            owned_sandbox: owned.clone(),
            sweep_owned: false,
            task_ids: BTreeSet::new(),
            previous,
            now: r.clock_value.clone(),
        };
        let permit = Persisted::save(intent, p, &r.tables)?;
        let mut result = match agents.retire(permit) {
            Ok(v) => cleanup::outcome(&c, v, &d["agent_id"], owned.is_some(), None, r.now)?,
            Err(e) if ordinary(&e) => {
                if cleanup_transport(r, &mut row, p, &e)? {
                    return Ok(());
                }
                let mut v = c;
                v["agent_id"] = d["agent_id"].clone();
                v["deleted"] = false.into();
                v["cleanup_attempts"] = (prior + 1).into();
                v["cleanup_error"] = string(diagnostic(&e));
                if prior + 1 >= RETIRE_LIMIT {
                    v["operator_check"] = operator(
                        &d,
                        "Agent retirement raised errors after three bounded attempts",
                    );
                }
                v
            }
            Err(e) => return Err(e),
        };
        if truth(&ack) {
            result["operator_check_acknowledged"] = ack;
        }
        d["cleanup"] = result;
        let state = s(&row["state"]).to_owned();
        update(r, &mut row, &state, &d)?;
        p.save(&r.tables)
    })();
    if budget.limit.is_some() {
        budget.elapsed += (runtime.now() - started).max(0.);
    }
    if runtime.now() - started >= 20.
        || outcome
            .as_ref()
            .is_err_and(|e| e.is_a("TimeoutError") || e.is_a("ConnectionError"))
    {
        backoff(r, p, "retire", &row, &row["data"]["agent_id"])?;
    }
    outcome
}
/// Signed acknowledgement is bound to both the exact check and row revision.
/// It resets refusal/transport budgets, keeping the saved lifecycle handles.
pub fn acknowledge(r: &mut Replay<'_>, value: &Value, secret: &[u8]) -> outreach_canon::Result<()> {
    require(
        !secret.is_empty(),
        "Recovery verification key is not configured",
    )?;
    require(
        keys(
            value,
            &[
                "schema_version",
                "task_id",
                "reason",
                "check_digest",
                "row_revision",
                "signature",
            ],
            &[],
        ) && value["schema_version"] == 1,
        "Invalid task cleanup acknowledgement",
    )?;
    require(
        ["task_id", "reason"].iter().all(|k| {
            value[*k]
                .as_str()
                .is_some_and(|s| !s.trim_matches(crate::text::whitespace).is_empty())
        }),
        "Task cleanup acknowledgement needs task and reason",
    )?;
    require(
        outreach_canon::verify_envelope(value, secret)?,
        "Cleanup acknowledgement signature failed",
    )?;
    let event = digest(value)?;
    if r.seen(&event) {
        return Ok(());
    }
    r.transaction(|r| {
        let row = r.task(&value["task_id"])?;
        let mut d = row["data"].clone();
        let mut c = d["cleanup"].clone();
        require(
            c["operator_check"].is_object() && truth(&c["operator_check"]),
            "Cleanup operator check is missing",
        )?;
        require(
            value["check_digest"] == digest(&c["operator_check"])?,
            "Cleanup operator check changed",
        )?;
        require(
            value["row_revision"].as_i64().is_some() && value["row_revision"] == row["revision"],
            "Task cleanup row revision changed",
        )?;
        remove(
            &mut c,
            &[
                "operator_check",
                "transport_retries",
                "next_at",
                "transport_error",
                "transport_error_class",
                "cleanup_started_at",
                "not_ready_pending",
                "not_ready_retries",
            ],
        );
        c["cleanup_attempts"] = 0.into();
        c["operator_check_acknowledged"] = string(event);
        d["cleanup"] = c;
        r.clear_state(&format!("recheck:retire:{}", s(&row["id"])))?;
        r.update(&row, s(&row["state"]), d)?;
        r.control(value)
    })
}
fn historical_agent<'a>(data: &Value, entry: &'a Value) -> Option<&'a str> {
    entry["agent_id"].as_str().filter(|agent| {
        !agent.is_empty()
            && entry["agent_id"] != data["agent_id"]
            && !truth(&entry["cleanup"]["deleted"])
            && entry
                .get("cleanup_errors")
                .is_none_or(|count| count.as_i64().is_some_and(|value| value < RETIRE_LIMIT))
    })
}

fn history_position(row: &Value, agent: &str) -> Option<usize> {
    if active(&row["state"]) {
        return None;
    }
    let data = &row["data"];
    let history = array(&data["execution_history"]);
    let index = history
        .iter()
        .position(|entry| entry["agent_id"] == agent)?;
    historical_agent(data, &history[index]).map(|_| index)
}

fn history_retire(
    r: &mut Replay<'_>,
    agents: &mut impl Agents,
    p: &mut impl DeliveryPorts,
    mut row: Value,
    index: usize,
    permit: Persisted<RetireIntent>,
) -> StageResult<()> {
    let mut d = row["data"].clone();
    let mut entry = d["execution_history"][index].clone();
    match agents.retire(permit) {
        Ok(v) => {
            entry["cleanup"] = v;
            remove(&mut entry, &["cleanup_error"]);
        }
        Err(e) if ordinary(&e) => {
            entry["cleanup_error"] = string(diagnostic(&e));
            entry["cleanup_errors"] = (n(&entry["cleanup_errors"]) + 1).into();
        }
        Err(e) => return Err(e),
    }
    d["execution_history"][index] = entry;
    let state = s(&row["state"]).to_owned();
    update(r, &mut row, &state, &d)?;
    p.save(&r.tables)
}
fn first(row: &Value) -> bool {
    row["state"] != "queued"
        && (active(&row["state"]) || (row["state"] == "failed" && !truth(&row["data"]["agent_id"])))
}
fn cleanup_only(row: &Value) -> bool {
    let d = &row["data"];
    let exhausted = malformed(row) && n(&d["repair_attempts"]) >= REPAIR_LIMIT;
    !(row["state"] != "failed"
        && truth(&d["agent_id"])
        && truth(&d["response_id"])
        && d.get("result").is_none()
        && !exhausted)
}
fn local_hold(row: &Value) -> bool {
    row["state"] == "held"
        && (crate::ingest::unstarted(row) || identity_hold(row) || source_staging_hold(row))
}

// Mirror execution_restart: archive the old handles once, keeping only retry context live.
fn execution_restart(data: &Value, attempt: u64) -> Value {
    let mut prior = data.clone();
    remove(&mut prior, &["execution_history"]);
    let mut history = array(&data["execution_history"]).to_vec();
    let mut queued = object([]);
    for (key, value) in prior.as_object().expect("task data") {
        if key.starts_with("credit_")
            || matches!(
                key.as_str(),
                "recovery"
                    | "rate_limit_retries"
                    | "transport_retries"
                    | "thread_inputs"
                    | "mailbox_history"
                    | "resolution_retries"
                    | "workflow_binding"
                    | "capacity_retries"
                    | "previous_operations"
            )
        {
            queued[key.as_str()] = value.clone();
        }
    }
    history.push(prior);
    queued["execution_history"] = Value::Array(history);
    queued["prompt"] = data["prompt"].clone();
    queued["execution_restart"] = string(format!("source-staging-{attempt}"));
    queued["source_staging_retries"] = attempt.into();
    queued
}

fn advance_needed(r: &Replay<'_>, row: &Value) -> bool {
    // Saved handles remain evidence after deletion. Only an unfinished owned
    // Sandbox or an ordinary local hold/repin check needs another advance unit.
    active(&row["state"])
        || ["queued", "approved"].contains(&s(&row["state"]))
        || local_hold(row)
        || !truth(&row["data"]["cleanup"]["deleted"])
        || (owned(r, &row["data"]).is_some() && !truth(&row["data"]["cleanup"]["sandbox_retired"]))
}
fn saved_collection(row: &Value) -> bool {
    truth(&row["data"]["completed_response"])
        && row["data"]["completed_response"]["response_id"] == row["data"]["response_id"]
}
fn admission_groups(
    r: &Replay<'_>,
    pool: Option<&crate::sandbox_pool::SandboxPool>,
) -> BTreeSet<String> {
    let Some(pool) = pool else {
        return BTreeSet::new();
    };
    let config = &r.environment.config;
    let rows = r.rows("tasks");
    if truth(&config["paused"])
        || rows.iter().filter(|row| active(&row["state"])).count() as i64
            >= n(&config["max_active"])
    {
        return BTreeSet::new();
    }
    let ignore = self_contacts(r);
    let busy: BTreeSet<_> = rows
        .iter()
        .filter(|row| active(&row["state"]))
        .flat_map(|row| owners(row, &ignore))
        .collect();
    // Check each group once, including full groups with long queues.
    let candidates: BTreeMap<_, _> = rows
        .iter()
        .filter(|row| {
            let recovery = &row["data"]["recovery"];
            let mailbox = &row["data"]["mailbox_retry"];
            row["state"] == "queued"
                && !crate::sandbox_pool::local_queued(row, config)
                && truth(&config["kinds"][s(&row["kind"])])
                && credit_allows(r, row)
                && busy.is_disjoint(&owners(row, &ignore))
                && !(recovery["status"] == "lookup-pending"
                    || (recovery["scope"] == "observation"
                        && recovery["status"] == "needs-operator")
                    || (recovery["status"] == "retry-scheduled"
                        && r.now < recovery["next_at"].as_f64().unwrap_or(0.))
                    || (["reply", "research"].contains(&s(&row["kind"]))
                        && mailbox["status"] == "scheduled"
                        && r.now < mailbox["next_at"].as_f64().unwrap_or(0.)))
        })
        .map(|row| (s(&pool.group(row)).to_owned(), row))
        .collect();
    candidates
        .into_iter()
        .filter(|(_, row)| pool.has_free_slot(row, rows))
        .map(|(group, _)| group)
        .collect()
}
// CreditGate.allow(reserve=False): inspect the durable probe without claiming it.
fn credit_allows(r: &Replay<'_>, row: &Value) -> bool {
    let block = r.state("credit_block");
    if !truth(&block) {
        return true;
    }
    if truth(&block["probe_task"]) {
        return block["probe_task"] == row["id"];
    }
    let oldest = r
        .rows("tasks")
        .iter()
        .filter(|row| {
            row["state"] == "credit-wait"
                && !truth(&row["data"]["credit_retry_exhausted"])
                && truth(&r.environment.config["kinds"][s(&row["kind"])])
        })
        .min_by(|a, b| {
            let since = |row: &Value| {
                row["data"]
                    .get("credit_wait_since")
                    .unwrap_or(&row["updated"])
                    .as_f64()
                    .unwrap_or(0.)
            };
            since(a).total_cmp(&since(b))
        });
    oldest.map_or(row["state"] == "queued", |oldest| oldest["id"] == row["id"])
}
struct RetirementBudget {
    limit: Option<f64>,
    elapsed: f64,
}
impl RetirementBudget {
    fn allow(&self, r: &Replay<'_>, pool: Option<&crate::sandbox_pool::SandboxPool>) -> bool {
        // Share-only skips retain their normal tier; total exhaustion has its
        // own deferral path before this check.
        self.limit.is_none_or(|limit| self.elapsed < limit) || admission_groups(r, pool).is_empty()
    }
}
fn row_tier(row: &Value) -> u8 {
    if row.get("history_task").is_some() {
        5
    } else if first(row) {
        0
    } else if holds_slot(row) {
        1
    } else if row["state"] == "queued" {
        2
    } else {
        3
    }
}
/// Global Python advance tiers. Verified free groups put their admission pass
/// ahead of saved bookkeeping, retaining saved observation/collection priority.
fn advance_order(
    rows: &[Value],
    config: &Value,
    entries: &Value,
    deferred: &mut BTreeMap<String, usize>,
    correspondence: &BTreeSet<String>,
    quota_lanes: &BTreeSet<String>,
    admit_before_deferred: bool,
) -> Vec<Value> {
    let mut ordered =
        crate::admission::priority_order(rows, config, correspondence, deferred, quota_lanes);
    ordered.retain(|row| row["state"] != "approved" && row.get("history_task").is_none());
    let mut work = ordered.clone();
    work.extend(
        rows.iter()
            .filter(|row| row.get("history_task").is_some())
            .cloned(),
    );
    work.sort_by_key(|row| {
        deferred
            .get(s(&row["id"]))
            .copied()
            .unwrap_or(deferred.len())
    });
    let priority_queued = truth(&config["sandbox_pool"]["prioritize_correspondence_notes"]);
    if !priority_queued {
        // Fill saved chain positions downstream-first without changing the
        // durable deferral handles or the positions of other lanes/work tiers.
        let reordered = crate::admission::downstream_order(&work, config, correspondence);
        *deferred = work
            .iter()
            .zip(&reordered)
            .filter_map(|(old, new)| {
                deferred
                    .get(s(&old["id"]))
                    .map(|index| (s(&new["id"]).to_owned(), *index))
            })
            .collect();
        work = reordered;
        ordered = work
            .iter()
            .filter(|row| row.get("history_task").is_none())
            .cloned()
            .collect();
    }
    let priority_queued = priority_queued || array(&config["sandbox_pool"]["groups"]).len() > 1;
    crate::admission::rotate_groups(&mut ordered, config, correspondence, deferred);
    let stalled = |row: &Value| {
        row["state"] != "queued"
            && array(entries).iter().any(|e| {
                !crate::sandbox_pool::HEALTHY.contains(&s(&e["state"]))
                    && (row["data"]["sandbox_id"] == e["sandbox_id"]
                        || row["data"]["pool_sandbox_id"] == e["sandbox_id"])
            })
    };
    let live: Vec<_> = ordered.iter().filter(|row| !stalled(row)).collect();
    let (saved, postponed): (Vec<_>, Vec<_>) = work
        .into_iter()
        .filter(|row| {
            deferred.contains_key(s(&row["id"])) && !(priority_queued && row["state"] == "queued")
        })
        .partition(|row| {
            !admit_before_deferred
                || (row.get("history_task").is_none()
                    && (first(row)
                        || saved_collection(row)
                        || (holds_slot(row) && !cleanup_only(row))))
        });
    let mut result = saved;
    for tier in 0..=2 {
        if tier == 1 {
            // Recheck capacity after saved deferrals and running observations.
            result.push(object([("admission_barrier", true.into())]));
            result.extend(postponed.iter().cloned());
        }
        result.extend(
            live.iter()
                .filter(|row| {
                    row_tier(row) == tier
                        && (tier == 2 && priority_queued || !deferred.contains_key(s(&row["id"])))
                })
                .map(|row| (*row).clone()),
        );
    }
    result.push(object([("collection_barrier", true.into())]));
    result.extend(
        live.iter()
            .filter(|row| row_tier(row) == 3 && !deferred.contains_key(s(&row["id"])))
            .map(|row| (*row).clone()),
    );
    result.extend(
        ordered
            .iter()
            .filter(|row| stalled(row) && !deferred.contains_key(s(&row["id"])))
            .cloned(),
    );
    result.extend(
        rows.iter()
            .filter(|row| {
                row.get("history_task").is_some() && !deferred.contains_key(s(&row["id"]))
            })
            .cloned(),
    );
    result
}
/// Compose this slice in advance order; active execution/recovery/admission are
/// separate policies. Stop-dependent paths return to their saved original keys.
pub fn advance(
    r: &mut Replay<'_>,
    agents: &mut impl Agents,
    artifacts: &mut impl Artifacts,
    p: &mut impl DeliveryPorts,
    runtime: &mut impl Runtime,
    options: &Options,
) -> StageResult<()> {
    require(
        options.result_seconds.is_finite()
            && options.unit_seconds.is_finite()
            && options.unit_seconds > 0.
            && options.artifact_workers > 0,
        "Invalid result unit budget seconds",
    )?;
    let started = options.stage_started.unwrap_or(runtime.now());
    let retire_fraction = crate::lanes::validate_advance(&r.environment.config)?;
    let pool = retire_fraction
        .and(options.admission_pool.as_ref())
        .map(|v| crate::sandbox_pool::SandboxPool::restored(v.clone()));
    let mut retirement_budget = RetirementBudget {
        limit: retire_fraction
            .filter(|_| runtime.tick())
            .map(|f| (runtime.limit() - started).max(0.) * f),
        elapsed: 0.,
    };
    let mut deferred: BTreeMap<_, _> = p
        .previous("advance")
        .into_iter()
        .enumerate()
        .map(|(i, k)| (k, i))
        .collect();
    let selected: Vec<_> = r
        .rows("tasks")
        .iter()
        .filter(|row| {
            options
                .task_ids
                .as_ref()
                .is_none_or(|ids| ids.contains(s(&row["id"])))
        })
        .cloned()
        .collect();
    let mut rows = selected;
    // These requests refer to executions already present in the supplied saved
    // snapshot. Mint their capabilities before other task transitions, retaining
    // that acknowledged original snapshot rather than adding a new Python save.
    let mut ignore_owners = self_contacts(r);
    ignore_owners.extend(options.ignore_owners.iter().cloned());
    let mut historical = BTreeMap::new();
    for row in rows.clone() {
        if active(&row["state"])
            || options
                .task_ids
                .as_ref()
                .is_some_and(|ids| !ids.contains(s(&row["id"])))
        {
            continue;
        }
        for (index, entry) in array(&row["data"]["execution_history"]).iter().enumerate() {
            let Some(agent) = historical_agent(&row["data"], entry) else {
                continue;
            };
            let id = format!("{}-history-{index}", s(&row["id"]));
            let intent = RetireIntent {
                agent: agent.into(),
                key: format!(
                    "outreach-retire-history-{}-{index}",
                    s(&row["request_hash"])
                ),
                owned_sandbox: None,
                sweep_owned: false,
                task_ids: BTreeSet::new(),
                previous: entry.get("cleanup").cloned().unwrap_or(Value::Null),
                now: r.clock_value.clone(),
            };
            // Bind to the saved input now, but handle a failed permit in its own unit.
            historical.insert(id.clone(), Persisted::saved(intent, p, &r.tables));
            rows.push(object([
                ("id", string(id)),
                ("history_task", row["id"].clone()),
            ]));
        }
    }
    let mut retired = 0;
    crate::admission::reconcile_local_probe(r)?;
    let correspondence = crate::lanes::linked(r.rows("tasks"), r.environment)?;
    let quota_lanes = crate::lanes::summary(r.rows("tasks"), r.environment)?
        .as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    let mut ordered_rows: Vec<_> = rows
        .iter()
        .filter(|row| {
            (row["state"] != "superseded"
                || row["data"]["reason"] == crate::task_writes::PIN_MISMATCH
                || row["data"]["reason"] == crate::admission::legacy_pins::REASON)
                && advance_needed(r, row)
                && !crate::sandbox_pool::local_queued(row, &r.environment.config)
                && (active(&row["state"])
                    || row["state"] == "queued"
                    || row["state"] == "approved"
                    || truth(&row["data"]["agent_id"])
                    || truth(&row["data"]["operation_id"])
                    || local_hold(row))
                || row.get("history_task").is_some()
        })
        .cloned()
        .collect();
    for row in &mut ordered_rows {
        if row.get("history_task").is_none() {
            row["queue_order"] = r.queue_order(row)?;
        }
    }
    let mut rows = advance_order(
        &ordered_rows,
        &r.environment.config,
        &r.state("sandbox_pool"),
        &mut deferred,
        &correspondence,
        &quota_lanes,
        !admission_groups(r, pool.as_ref()).is_empty(),
    );
    let defer_collections = rows.iter().any(|row| row["state"] == "queued");
    // Python retries the original dispatch order, even when free groups had an
    // earlier admission pass than full groups in this tick.
    let queued: Vec<_> = rows
        .iter()
        .filter(|row| row["state"] == "queued")
        .cloned()
        .collect();
    let mut collections = Vec::new();
    let mut collecting = BTreeSet::new();
    let mut window_started = started;
    let mut index = 0;
    while index < rows.len() {
        let original = rows[index].clone();
        index += 1;
        if truth(&original["admission_barrier"]) {
            if let Some(pool) = pool.as_ref()
                && let free_groups = admission_groups(r, Some(pool))
                && !free_groups.is_empty()
            {
                let end = rows[index..]
                    .iter()
                    .position(|row| truth(&row["collection_barrier"]))
                    .expect("collection barrier");
                let mut early = Vec::new();
                let mut ready = Vec::new();
                let mut saved = Vec::new();
                let mut needed = Vec::new();
                let mut queued = Vec::new();
                let mut late = Vec::new();
                for row in rows.drain(index..index + end) {
                    let free = free_groups.contains(s(&pool.group(&row)));
                    if row["state"] == "queued" && free {
                        ready.push(row);
                    } else if deferred.contains_key(s(&row["id"]))
                        && (row["state"] != "queued"
                            || (array(&r.environment.config["sandbox_pool"]["groups"]).len() < 2
                                && !truth(
                                    &r.environment.config["sandbox_pool"]["prioritize_correspondence_notes"],
                                )))
                    {
                        saved.push(row);
                    } else if row["state"] == "queued" {
                        queued.push(row);
                    } else if cleanup_only(&row) {
                        if free {
                            late.push(row);
                        } else {
                            needed.push(row);
                        }
                    } else {
                        early.push(row);
                    }
                }
                // Admit free groups before cleanup in any group. Full groups
                // still free slots before their own queued admission pass.
                let retry = object([("admission_retry", Value::Array(ready.clone()))]);
                let ready_retries = ready.clone();
                early.extend(ready);
                for row in saved {
                    let group = pool.group(&row);
                    let released = row.get("history_task").is_none()
                        && holds_slot(&row)
                        && cleanup_only(&row)
                        && free_groups.contains(s(&group));
                    early.push(row);
                    if released {
                        early.push(object([(
                            "admission_retry",
                            Value::Array(
                                ready_retries
                                    .iter()
                                    .filter(|row| pool.group(row) == group)
                                    .cloned()
                                    .collect(),
                            ),
                        )]));
                    }
                }
                early.extend(needed);
                early.extend(queued);
                // Running results keep their collection window before cleanup.
                early.push(rows.remove(index));
                early.extend(late);
                early.push(retry);
                rows.splice(index..index, early);
            }
            continue;
        }
        if let Some(retries) = original.get("admission_retry") {
            let retries: Vec<_> = array(retries)
                .iter()
                .filter(|row| r.task(&row["id"]).is_ok_and(|r| r["state"] == "queued"))
                .cloned()
                .collect();
            rows.splice(index..index, retries);
            continue;
        }
        if truth(&original["collection_barrier"]) {
            if !collections.is_empty() {
                window_started = runtime.now();
                let retries: Vec<_> = queued
                    .iter()
                    .filter_map(|row| r.task(&row["id"]).ok())
                    .filter(|row| row["state"] == "queued")
                    .collect();
                collections.extend(retries);
                rows.splice(index..index, collections.drain(..));
            }
            continue;
        }
        let original = &original;

        if options.task_ids.as_ref().is_some_and(|ids| {
            !ids.contains(s(original.get("history_task").unwrap_or(&original["id"])))
        }) {
            continue;
        }
        let retired_before = retired;
        runtime.begin_task(original, &r.tables);
        let unit_outcome = (|| -> StageResult<()> {
            if original.get("history_task").is_some() {
                let key = s(&original["id"]);
                if !p.allow("advance", key) || (runtime.tick() && runtime.now() >= runtime.limit())
                {
                    runtime.defer(key);
                    return Ok(());
                }
                if retired >= 6 {
                    runtime.defer(key);
                    return Ok(());
                }
                let Some(permit) = historical.remove(key) else {
                    return Ok(());
                };
                let permit = permit?;
                let row = r.task(&original["history_task"])?;
                // A repin can replace the task data after the permit was saved.
                let Some(index) = history_position(&row, &permit.intent().agent) else {
                    return Ok(());
                };
                if !retirement_budget.allow(r, pool.as_ref()) {
                    return Ok(());
                }
                if !runtime.history_slot() {
                    runtime.defer(key);
                    return Ok(());
                }
                retired += 1;
                let started = retirement_budget.limit.map(|_| runtime.now());
                let outcome = history_retire(r, agents, p, row, index, permit);
                if let Some(started) = started {
                    retirement_budget.elapsed += (runtime.now() - started).max(0.);
                }
                return outcome;
            }
            if !p.allow("advance", s(&original["id"]))
                || (runtime.tick() && runtime.now() >= runtime.limit())
            {
                runtime.defer(s(&original["id"]));
                return Ok(());
            }
            let outcome = (|| -> StageResult<()> {
                let mut row = r.task(&original["id"])?;
                if row["state"] == "superseded"
                    && row["data"]["reason"] != crate::task_writes::PIN_MISMATCH
                    && row["data"]["reason"] != crate::admission::legacy_pins::REASON
                {
                    return Ok(());
                }
                if row["data"]["recovery"]["status"] == "lookup-pending"
                    || (row["data"]["recovery"]["scope"] == "observation"
                        && row["data"]["recovery"]["status"] == "needs-operator")
                {
                    return Ok(());
                }
                let recovery = &row["data"]["recovery"];
                if recovery["status"] == "retry-scheduled"
                    && (truth(&r.environment.config["paused"])
                        || !truth(&r.environment.config["kinds"][s(&row["kind"])])
                        || r.now < recovery["next_at"].as_f64().unwrap_or(0.))
                {
                    return Ok(());
                }
                if row["state"] == "running"
                    && (runtime.now() - window_started >= options.result_seconds
                        || !due(r, "result", &row, &row["data"]["response_id"])?)
                {
                    runtime.defer(s(&row["id"]));
                    return Ok(());
                }
                if row["state"] == "running" {
                    let agent = agents.agent(s(&row["data"]["agent_id"]))?;
                    if agent["status"] == "failed" {
                        return Ok(());
                    }
                }
                if (row["state"] == "failed"
                    && row["data"]["reason"] == "Original CMA response ended failed"
                    && truth(&row["data"]["agent_id"])
                    && truth(&row["data"]["response_id"])
                    && !truth(&row["data"]["credit_checked"]))
                    || (["reply", "research"].contains(&s(&row["kind"]))
                        && row["data"]["mailbox_retry"]["status"] == "scheduled"
                        && r.now
                            < row["data"]["mailbox_retry"]["next_at"]
                                .as_f64()
                                .unwrap_or(0.))
                {
                    return Ok(());
                }
                if !truth(&r.environment.config["paused"])
                    && truth(&r.environment.config["kinds"][s(&row["kind"])])
                    && let Some(attempt) = source_staging_retry(&row, r.now)
                {
                    let data = execution_restart(&row["data"], attempt);
                    update(r, &mut row, "queued", &data)?;
                    return p.save(&r.tables);
                }
                if row["state"] == "queued"
                    && runtime.tick()
                    && !truth(&r.environment.config["paused"])
                    && truth(&r.environment.config["kinds"][s(&row["kind"])])
                    && runtime.limit() - runtime.now()
                        < crate::sandbox_pool::admission_reserve(
                            &r.environment.config["sandbox_pool"],
                        )? as f64
                {
                    runtime.defer(s(&row["id"]));
                    return Ok(());
                }
                if options.repair_results && malformed(&row) && !truth(&r.state("credit_block")) {
                    if !p.allow("advance", s(&row["id"])) {
                        return Ok(());
                    }
                    row = queue_repair(r, p, &row, &ignore_owners)?;
                }
                // Resume the exact saved turn, including uncertain admission receipts.
                if ["admitting", "admission-unknown"].contains(&s(&row["state"]))
                    && let Some(commands) = ["turn_commands", "repairs"].into_iter().find(|key| {
                        array(&row["data"][*key])
                            .last()
                            .is_some_and(|command| !truth(&command["response_id"]))
                    })
                {
                    if !p.allow("advance", s(&row["id"])) {
                        return Ok(());
                    }
                    if truth(&r.state("credit_block")) {
                        return Ok(());
                    }
                    let d = &row["data"];
                    let command = array(&d[commands]).last().expect("pending command");
                    let turn = commands == "turn_commands";
                    let agent_id = s(&d["agent_id"]);
                    if turn && s(&command["error"]["code"]).eq_ignore_ascii_case("runtime_lost") {
                        let seconds = if runtime.tick() {
                            (runtime.limit() - runtime.now()).min(30.)
                        } else {
                            30.
                        };
                        if seconds <= 0. {
                            return Ok(());
                        }
                        runtime.artifact_deadline(Some(runtime.now() + seconds));
                        let agent = agents.agent_with_timeout(agent_id, seconds);
                        runtime.artifact_deadline(None);
                        let agent = agent?;
                        let observation = object([("agent_status", agent["status"].clone())]);
                        let decision =
                            crate::turn_recovery::admission(&observation, &d["recovery"]);
                        if decision == "defer" {
                            return Ok(());
                        }
                        if decision.is_object() {
                            return retire_continuation(r, p, &mut row, decision);
                        }
                    } else if agents.agent(agent_id)?["status"] == "failed" {
                        return Ok(());
                    }
                    if runtime.tick() && runtime.now() >= runtime.limit() {
                        return Ok(());
                    }
                    let intent = MessageIntent {
                        agent: s(&d["agent_id"]).into(),
                        prompt: command["prompt"].clone(),
                        key: s(&command["command_key"]).into(),
                    };
                    let permit = Persisted::save(intent, p, &r.tables)?;
                    if runtime.tick() && runtime.now() >= runtime.limit() {
                        return Ok(());
                    }
                    let receipt = match agents.message(permit) {
                        Err(e) if turn && e.summary["http_status"] == 409 => {
                            let decision =
                                crate::turn_recovery::admission(&e.summary, &d["recovery"]);
                            if decision.is_object() {
                                return retire_continuation(r, p, &mut row, decision);
                            }
                            return Err(e);
                        }
                        result => result?,
                    };
                    let mut d = d.clone();
                    let last = d[commands]
                        .as_array_mut()
                        .expect("commands")
                        .last_mut()
                        .expect("pending command");
                    for (k, v) in receipt.as_object().into_iter().flatten() {
                        last[k] = v.clone();
                    }
                    for (k, v) in receipt.as_object().into_iter().flatten() {
                        d[k] = v.clone();
                    }
                    if d["recovery"]["scope"] == "observation"
                        && d["recovery"]["status"] == "retry-scheduled"
                    {
                        d["recovery"]["status"] = string("recovered");
                        remove(&mut d, &["last_error"]);
                    }
                    if d["recovery"]["status"] == "retry-scheduled" {
                        d["recovery"]["status"] = string("retrying");
                    }
                    d["response_started_at"] = r.clock_value.clone();
                    update(r, &mut row, "running", &d)?;
                    p.save(&r.tables)?;
                }
                if row["state"] == "running" {
                    if runtime.now() - window_started >= options.result_seconds {
                        runtime.defer(s(&row["id"]));
                        return Ok(());
                    }
                    if !p.allow("advance", s(&row["id"])) {
                        return Ok(());
                    }
                    if !options.collect_results {
                        return Ok(());
                    }
                    let defer_collection = defer_collections
                        && !collecting.contains(s(&row["id"]))
                        && !(deferred.contains_key(s(&row["id"]))
                            && row["data"]["completed_response"]["response_id"]
                                == row["data"]["response_id"]);
                    match collect_task(
                        r,
                        agents,
                        artifacts,
                        p,
                        runtime,
                        &row,
                        options,
                        defer_collection,
                    )? {
                        CollectionOutcome::Complete => (),
                        CollectionOutcome::DeferredCollection => {
                            collections.push(r.task(&row["id"])?);
                            collecting.insert(s(&row["id"]).to_owned());
                            return Ok(());
                        }
                        _ => return Ok(()),
                    }
                    row = r.task(&row["id"])?;
                }
                if options.retire_tasks {
                    retire(
                        r,
                        agents,
                        p,
                        &row,
                        runtime,
                        &mut retirement_budget,
                        pool.as_ref(),
                    )?;
                }
                Ok(())
            })();
            if let Err(e) = outcome {
                if !ordinary(&e) {
                    return Err(e);
                }
                settle_error(r, p, original, &e)?;
            }
            Ok(())
        })();
        if runtime.end_task(&mut r.tables, &unit_outcome) {
            retired = retired_before;
        }
        if let Err(e) = unit_outcome {
            if original.get("history_task").is_none() || !ordinary(&e) {
                return Err(e);
            }
            eprintln!(
                "history-retire {:.128} {:.80}",
                s(&original["id"]),
                s(&e.summary["type"])
            );
        }
    }
    Ok(())
}

#[test]
fn source_staging_retry_from_a_local_hold_stays_local() {
    let mut row = outreach_canon::parse(
        r#"{"id":"note","kind":"shortnote","state":"held","updated":0,
        "data":{"executor":"local-codex","local_session_id":"prior-session",
        "result":{"outcome":"hold","artifacts":[],"packet":null,
        "report":"Source staging unavailable: transport timeout"}}}"#,
    )
    .unwrap();
    let config =
        outreach_canon::parse(r#"{"sandbox_pool":{"groups":[],"local_kinds":["shortnote"]}}"#)
            .unwrap();
    let attempt = source_staging_retry(&row, 1800.).unwrap();
    let held = row["data"].clone();
    row["data"] = execution_restart(&held, attempt);
    row["state"] = string("queued");
    assert_eq!(row["data"]["execution_history"][0], held);
    assert_eq!(row["data"]["execution_restart"], "source-staging-1");
    assert_eq!(row["data"]["source_staging_retries"], 1);
    assert_eq!(row["data"].get("prompt"), Some(&Value::Null));
    assert!(!crate::ingest::unstarted(&row));
    assert!(crate::sandbox_pool::local_queued(&row, &config));
}

#[test]
fn history_rechecks_the_saved_agent_after_queue_changes() {
    let mut row = outreach_canon::decode_json(
        r#"{"state":"queued","data":{"execution_history":[
            {"agent_id":"agt_gone"},{"agent_id":"agt_live"},
            {"agent_id":"agt_deleted"},{"agent_id":"agt_moved"}]}}"#,
    )
    .unwrap();
    assert_eq!(history_position(&row, "agt_moved"), Some(3));
    let history = row["data"]["execution_history"].as_array_mut().unwrap();
    history.remove(0);
    history.swap(0, 2);
    history[1]["cleanup"] = object([("deleted", true.into())]);
    row["data"]["agent_id"] = string("agt_live");
    assert_eq!(history_position(&row, "agt_gone"), None);
    assert_eq!(history_position(&row, "agt_live"), None);
    assert_eq!(history_position(&row, "agt_deleted"), None);
    assert_eq!(history_position(&row, "agt_moved"), Some(0));
    row["data"]["execution_history"][0]["cleanup_errors"] = string("invalid");
    assert_eq!(history_position(&row, "agt_moved"), None);
    row["data"] = object([]);
    assert_eq!(history_position(&row, "agt_moved"), None);
}
