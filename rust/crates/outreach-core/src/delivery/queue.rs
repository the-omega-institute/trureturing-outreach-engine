//! Transactional queue transitions on the owned replay model only.
use super::*;

pub(crate) fn initialize(r: &mut Replay<'_>) {
    for (name, cols, pk) in [
        (
            "items",
            vec!["id", "state", "version", "kind", "reason"],
            vec!["id"],
        ),
        (
            "versions",
            vec!["item", "version", "hash", "workflow", "packet"],
            vec!["item", "version"],
        ),
        (
            "research",
            vec!["item", "version", "report"],
            vec!["item", "version"],
        ),
        (
            "reviews",
            vec!["item", "version", "envelope"],
            vec!["item", "version"],
        ),
        (
            "policies",
            vec!["kind", "revision", "snapshot"],
            vec!["kind"],
        ),
        (
            "attempts",
            vec![
                "item",
                "key",
                "transport",
                "status",
                "calls",
                "policy_revision",
                "authority",
                "locator",
                "readback",
            ],
            vec!["item"],
        ),
        ("reservations", vec!["token", "item"], vec!["token"]),
        (
            "events",
            vec!["seq", "at", "item", "action", "data"],
            vec!["seq"],
        ),
    ] {
        if r.tables.get(name).is_none() {
            r.tables[name] = object([
                (
                    "columns",
                    Value::Array(cols.into_iter().map(string).collect()),
                ),
                (
                    "primary_key",
                    Value::Array(pk.into_iter().map(string).collect()),
                ),
                ("rows", Value::Array(vec![])),
            ]);
        }
    }
}
pub(crate) fn fold_journal(r: &mut Replay<'_>, receipts: &[Value]) -> StageResult<()> {
    if receipts.is_empty() {
        return Ok(());
    }
    let mut receipts = receipts.to_vec();
    receipts.sort_by(|a, b| {
        num(&a["receipt"]["at"])
            .total_cmp(&num(&b["receipt"]["at"]))
            .then_with(|| {
                (a["receipt"]["phase"] == "send-call").cmp(&(b["receipt"]["phase"] == "send-call"))
            })
    });
    for mut observed in receipts {
        observed["validated"] = false.into();
        let asset = observed
            .get("asset")
            .cloned()
            .unwrap_or_else(|| object([("name", observed["name"].clone())]));
        if journal_entries(r).iter().any(|entry| {
            entry["resolution"] == "retired"
                && outreach_canon::input_identity(&entry["asset"]).ok()
                    == outreach_canon::input_identity(&asset).ok()
        }) {
            continue;
        }
        let before = r.tables.clone();
        let result: StageResult<()> = (|| {
            let receipt = &observed["receipt"];
            check(!truth(&observed["invalid"]), "Invalid journal bytes")?;
            check(
                observed["name"] == crate::send_journal::name(receipt)?,
                "Send journal asset identity mismatch",
            )?;
            observed["validated"] = true.into();
            let receipt = &observed["receipt"];
            let id = &receipt["task_id"];
            let item = if r.rows("items").iter().any(|i| i["id"] == *id) {
                get(r, id)?
            } else {
                Value::Null
            };
            let plan = crate::send_journal::replay(&object([
                ("receipt", receipt.clone()),
                ("task", r.task(id)?),
                ("item", item),
                ("attempt", attempt(r, id)),
                ("events", Value::Array(events(r, id).cloned().collect())),
            ]))?;
            if truth(&plan["create"]) {
                insert(
                    r,
                    "items",
                    object([
                        ("id", id.clone()),
                        ("state", string("sending")),
                        ("version", receipt["packet_version"].clone()),
                        ("kind", plan["packet"]["kind"].clone()),
                        ("reason", string("")),
                    ]),
                );
                insert(
                    r,
                    "versions",
                    object([
                        ("item", id.clone()),
                        ("version", receipt["packet_version"].clone()),
                        ("hash", receipt["packet_hash"].clone()),
                        ("workflow", receipt["workflow_hash"].clone()),
                        ("packet", plan["packet"].clone()),
                    ]),
                );
                insert(
                    r,
                    "reviews",
                    object([
                        ("item", id.clone()),
                        ("version", receipt["packet_version"].clone()),
                        ("envelope", plan["review"].clone()),
                    ]),
                );
            }
            if truth(&plan["attempt"]) {
                insert(
                    r,
                    "attempts",
                    object([
                        ("item", id.clone()),
                        ("key", receipt["attempt_key"].clone()),
                        ("transport", string("microsoft-graph")),
                        ("status", string("sending")),
                        ("calls", receipt["calls"].clone()),
                        ("policy_revision", 0.into()),
                        ("authority", object([])),
                        ("locator", string("")),
                        ("readback", string("")),
                    ]),
                );
            }
            if truth(&plan["advance"]) {
                let mut a = attempt(r, id);
                a["calls"] = receipt["calls"].clone();
                a["status"] = string("sending");
                set(r, "attempts", "item", id, a);
                item_state(r, id, "sending", string(""));
            }
            for token in array(&receipt["reservations"]) {
                let old = r.rows("reservations").iter().find(|v| v["token"] == *token);
                check(
                    old.is_none_or(|v| v["item"] == *id),
                    "Journal reservation conflict",
                )?;
                if old.is_none() {
                    insert(
                        r,
                        "reservations",
                        object([("token", token.clone()), ("item", id.clone())]),
                    );
                }
            }
            for action in ["send-intent", "send-call"] {
                if (action == "send-intent" && truth(&plan["intent"]))
                    || (action == "send-call"
                        && truth(&plan["event"])
                        && receipt["phase"] == "send-call")
                {
                    let seq = r
                        .rows("events")
                        .iter()
                        .filter_map(|v| v["seq"].as_u64())
                        .max()
                        .unwrap_or(0)
                        .max(
                            r.rows("sqlite_sequence")
                                .iter()
                                .find(|v| v["name"] == "events")
                                .and_then(|v| v["seq"].as_u64())
                                .unwrap_or(0),
                        )
                        + 1;
                    insert(
                        r,
                        "events",
                        object([
                            ("seq", seq.into()),
                            ("at", receipt["at"].clone()),
                            ("item", id.clone()),
                            ("action", string(action)),
                            (
                                "data",
                                object([
                                    ("key", receipt["attempt_key"].clone()),
                                    ("tracks_send_call", true.into()),
                                    ("journal", true.into()),
                                ]),
                            ),
                        ]),
                    );
                    set(
                        r,
                        "sqlite_sequence",
                        "name",
                        &string("events"),
                        object([("name", string("events")), ("seq", seq.into())]),
                    );
                }
            }
            if truth(&plan["uncertain"]) {
                item_state(r, id, "send-unknown", string("Durable send-call journal"));
                let mut a = attempt(r, id);
                a["status"] = string("unknown");
                a["locator"] = string("Durable send-call journal");
                set(r, "attempts", "item", id, a);
            }
            if observed["asset"].is_object() {
                r.receipt(&observed["asset"])?;
            }
            clear_quarantine(r, &observed)?;
            Ok(())
        })();
        if result.is_err() {
            r.tables = before;
            let id = &observed["receipt"]["task_id"];
            let task = if observed["validated"] == true {
                r.task(id).unwrap_or(Value::Null)
            } else {
                Value::Null
            };
            let plan = crate::send_journal::quarantine(&observed, &task)?;
            r.set_state(s(&plan["key"]), plan["payload"].clone())?;
            if !task.is_null() {
                let mut held = task;
                held["state"] = string("held");
                held["data"] = plan["data"].clone();
                set(r, "tasks", "id", id, held);
            }
        }
    }
    Ok(())
}
pub(crate) fn journal_entries(r: &Replay<'_>) -> Vec<Value> {
    r.rows("pipeline_state")
        .iter()
        .filter(|e| {
            s(&e["key"]).starts_with("send-journal-quarantine:")
                || s(&e["key"]).starts_with("send-journal-resolved:")
        })
        .map(|e| e["payload"].clone())
        .collect()
}

fn clear_quarantine(r: &mut Replay<'_>, observed: &Value) -> StageResult<()> {
    let asset = observed
        .get("asset")
        .cloned()
        .unwrap_or_else(|| object([("name", observed["name"].clone())]));
    let identity = outreach_canon::input_identity(&asset)?;
    let key = format!(
        "send-journal-quarantine:{}",
        outreach_canon::sha256(identity.as_bytes())
    );
    let Some(entry) = r
        .rows("pipeline_state")
        .iter()
        .find(|e| e["key"] == key)
        .cloned()
    else {
        return Ok(());
    };
    let id = &observed["receipt"]["task_id"];
    let task = r.task(id)?;
    let remaining = r.rows("pipeline_state").iter().any(|e| {
        s(&e["key"]).starts_with("send-journal-quarantine:")
            && e["key"] != key
            && e["payload"]["task_id"] == *id
    });
    let plan = crate::send_journal::settle(&object([
        ("entry", entry["payload"].clone()),
        ("task", task.clone()),
        ("reason", string("Receipt loaded and replayed")),
        ("at", observed["receipt"]["at"].clone()),
        ("remaining", remaining.into()),
    ]))?;
    r.clear_state(&key)?;
    r.set_state(
        &key.replace("send-journal-quarantine:", "send-journal-resolved:"),
        plan["payload"].clone(),
    )?;
    let mut updated = task;
    updated["state"] = plan["state"].clone();
    updated["data"] = plan["data"].clone();
    set(r, "tasks", "id", id, updated);
    Ok(())
}
fn rows_mut<'a>(r: &'a mut Replay<'_>, name: &str) -> &'a mut Vec<Value> {
    r.tables[name]["rows"].as_array_mut().expect("queue table")
}
fn insert(r: &mut Replay<'_>, table: &str, row: Value) {
    rows_mut(r, table).push(row);
}
fn set(r: &mut Replay<'_>, table: &str, key: &str, id: &Value, row: Value) {
    let rows = rows_mut(r, table);
    if let Some(i) = rows.iter().position(|v| v[key] == *id) {
        rows[i] = row;
    } else {
        rows.push(row);
    }
}
pub(crate) fn attempt(r: &Replay<'_>, id: &Value) -> Value {
    r.rows("attempts")
        .iter()
        .find(|a| a["item"] == *id)
        .cloned()
        .unwrap_or(Value::Null)
}
pub(crate) fn get(r: &Replay<'_>, id: &Value) -> StageResult<Value> {
    let mut row = r
        .rows("items")
        .iter()
        .find(|v| v["id"] == *id)
        .cloned()
        .ok_or_else(|| outreach_canon::Error::new("Unknown item"))?;
    let version = r
        .rows("versions")
        .iter()
        .find(|v| v["item"] == *id && v["version"] == row["version"])
        .ok_or_else(|| outreach_canon::Error::new("Unknown item"))?;
    row["content_hash"] = version["hash"].clone();
    row["workflow_hash"] = version["workflow"].clone();
    row["packet"] = version["packet"].clone();
    Ok(row)
}
fn item_state(r: &mut Replay<'_>, id: &Value, state: &str, reason: Value) {
    let row = rows_mut(r, "items")
        .iter_mut()
        .find(|v| v["id"] == *id)
        .expect("queue item");
    row["state"] = string(state);
    row["reason"] = reason;
}
fn binding(row: &Value) -> Value {
    object([
        ("item_id", row["id"].clone()),
        ("version", row["version"].clone()),
        ("content_hash", row["content_hash"].clone()),
        ("workflow_hash", row["workflow_hash"].clone()),
    ])
}
fn bound(r: &Replay<'_>, id: &Value, workflow: &Value) -> StageResult<Value> {
    let row = get(r, id)?;
    check(row["workflow_hash"] == *workflow, "Workflow policy changed")?;
    check(
        digest(&row["packet"])? == row["content_hash"],
        "Stored packet corruption",
    )?;
    Ok(row)
}
pub(crate) fn events<'a>(
    r: &'a Replay<'_>,
    id: &'a Value,
) -> impl DoubleEndedIterator<Item = &'a Value> {
    r.rows("events").iter().filter(move |e| e["item"] == *id)
}
fn crossed(r: &Replay<'_>, id: &Value) -> bool {
    events(r, id).any(|e| e["action"] == "send-call")
}
fn event(r: &mut Replay<'_>, now: f64, id: &Value, action: &str, data: Value) -> StageResult<()> {
    let now = r.queue_clock_values.pop_front().unwrap_or(now);
    let now = r.queue_event_times.pop_front().unwrap_or(now);
    let seq = r
        .rows("sqlite_sequence")
        .iter()
        .find(|v| v["name"] == "events")
        .and_then(|v| v["seq"].as_i64())
        .unwrap_or(0)
        .max(
            r.rows("events")
                .iter()
                .filter_map(|v| v["seq"].as_i64())
                .max()
                .unwrap_or(0),
        )
        + 1;
    insert(
        r,
        "events",
        object([
            ("seq", seq.into()),
            ("at", outreach_canon::float(now)?),
            ("item", id.clone()),
            ("action", string(action)),
            ("data", data),
        ]),
    );
    set(
        r,
        "sqlite_sequence",
        "name",
        &string("events"),
        object([("name", string("events")), ("seq", seq.into())]),
    );
    Ok(())
}
pub(crate) fn prepare(
    r: &mut Replay<'_>,
    row: &Value,
    packet: &Value,
    workflow: &Value,
    now: f64,
) -> StageResult<()> {
    let id = &row["id"];
    crate::validation::packet(packet)?;
    if !r.rows("items").iter().any(|v| v["id"] == *id) {
        crate::validation::packet(packet)?;
        insert(
            r,
            "items",
            object([
                ("id", id.clone()),
                ("state", string("drafted")),
                ("version", 1.into()),
                ("kind", packet["kind"].clone()),
                ("reason", string("")),
            ]),
        );
        insert(
            r,
            "versions",
            object([
                ("item", id.clone()),
                ("version", 1.into()),
                ("hash", string(digest(packet)?)),
                ("workflow", workflow.clone()),
                ("packet", packet.clone()),
            ]),
        );
        event(r, now, id, "drafted", binding(&get(r, id)?))?;
    } else {
        let current = get(r, id)?;
        check(
            current["content_hash"] == digest(packet)? && current["workflow_hash"] == *workflow,
            "Conflicting intake; create explicit revision",
        )?;
    }
    let current = bound(r, id, workflow)?;
    let b = binding(&current);
    let review = &row["data"]["review"];
    if current["state"] == "drafted" {
        insert(
            r,
            "research",
            object([
                ("item", id.clone()),
                ("version", current["version"].clone()),
                ("report", review["evidence_ref"].clone()),
            ]),
        );
        item_state(r, id, "research-checked", string(""));
        let mut d = b.clone();
        d["report_ref"] = review["evidence_ref"].clone();
        event(r, now, id, "research-checked", d)?;
    }
    if get(r, id)?["state"] == "research-checked" {
        item_state(r, id, "in-review", string(""));
        event(r, now, id, "in-review", b.clone())?;
    }
    if get(r, id)?["state"] == "in-review" {
        let mut envelope = b;
        for (k, v) in [
            ("schema_version", 1.into()),
            ("reviewer", review["reviewer"].clone()),
            ("verdict", string("PASS")),
            ("reason", review["reason"].clone()),
            ("evidence_ref", review["evidence_ref"].clone()),
        ] {
            envelope[k] = v;
        }
        insert(
            r,
            "reviews",
            object([
                ("item", id.clone()),
                ("version", current["version"].clone()),
                ("envelope", envelope.clone()),
            ]),
        );
        item_state(r, id, "approved", review["reason"].clone());
        event(r, now, id, "approved", envelope)?;
    }
    Ok(())
}
pub(crate) fn policy(
    r: &mut Replay<'_>,
    kind: &Value,
    policy: Value,
    now: f64,
) -> StageResult<i64> {
    let fields: BTreeSet<_> = policy
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, _)| k.as_str())
        .collect();
    check(
        fields
            == ["checked_at", "expires_at", "complete", "paused", "contacts"]
                .into_iter()
                .collect(),
        "Invalid policy fields",
    )?;
    check(
        policy["complete"].is_boolean()
            && policy["paused"].is_boolean()
            && policy["contacts"].is_object(),
        "Invalid policy snapshot",
    )?;
    let now = r.queue_clock_values.pop_front().unwrap_or(now);
    check(
        num(&policy["checked_at"]) <= now && now < num(&policy["expires_at"]),
        "Policy must be fresh",
    )?;
    let revision = r
        .rows("policies")
        .iter()
        .find(|p| p["kind"] == *kind)
        .and_then(|p| p["revision"].as_i64())
        .unwrap_or(0)
        + 1;
    set(
        r,
        "policies",
        "kind",
        kind,
        object([
            ("kind", kind.clone()),
            ("revision", revision.into()),
            ("snapshot", policy.clone()),
        ]),
    );
    event(
        r,
        now,
        &string(format!("policy:{}", s(kind))),
        "policy-updated",
        object([("revision", revision.into()), ("snapshot", policy)]),
    )?;
    Ok(revision)
}
fn outcome(
    r: &mut Replay<'_>,
    now: f64,
    id: &Value,
    state: &str,
    status: &str,
    evidence: String,
) -> StageResult<()> {
    if get(r, id)?["state"] == "verified" {
        return Ok(());
    }
    check(
        ["sending", "send-unknown", "sent"].contains(&s(&get(r, id)?["state"])),
        "Invalid attempt outcome",
    )?;
    item_state(r, id, state, string(&evidence));
    let mut a = attempt(r, id);
    a["status"] = string(status);
    a["locator"] = string(&evidence);
    set(r, "attempts", "item", id, a);
    event(
        r,
        now,
        id,
        state,
        object([("status", string(status)), ("evidence", string(evidence))]),
    )
}
struct Boundary<'a, 'b, P> {
    replay: &'a mut Replay<'b>,
    ports: &'a mut P,
    id: Value,
    key: String,
    now: f64,
    expires_at: f64,
    aborted: bool,
    draft: Value,
}
impl<P: DeliveryPorts> Boundary<'_, '_, P> {
    fn abort(&mut self, evidence: &str) -> StageResult<()> {
        if !self.aborted {
            event(
                self.replay,
                self.now,
                &self.id,
                "send-aborted",
                object([
                    ("key", string(&self.key)),
                    ("draft_id", self.draft.clone()),
                    (
                        "evidence",
                        string(evidence.chars().take(300).collect::<String>()),
                    ),
                ]),
            )?;
            self.aborted = true;
        }
        Ok(())
    }
    fn fresh(&mut self, margin: f64) -> StageResult<()> {
        let now = self
            .replay
            .queue_clock_values
            .pop_front()
            .unwrap_or(self.now);
        check(
            now < self.expires_at,
            "Missing, expired or mis-scoped send authority",
        )?;
        check(
            self.expires_at - now >= margin,
            "Insufficient send validity margin; repeat fresh checks",
        )
    }
}
impl<P: DeliveryPorts> SendBoundary for Boundary<'_, '_, P> {
    fn before_send(&mut self, draft: &str) -> StageResult<()> {
        self.draft = string(draft);
        check(
            get(self.replay, &self.id)?["state"] == "sending",
            "Attempt changed before send",
        )?;
        let margin = 10.
            + if self.ports.send_journal_enabled() {
                crate::send_journal::RECEIPT_IO_SECONDS as f64
            } else {
                0.
            };
        if let Err(e) = self.fresh(margin) {
            self.abort(&error_text(&e))?;
            return Err(e);
        }
        event(
            self.replay,
            self.now,
            &self.id,
            "send-call",
            object([("key", string(&self.key)), ("draft_id", string(draft))]),
        )?;
        if self.ports.send_journal_enabled() {
            let receipt = journal_receipt(self.replay, &self.id, "send-call", self.now)?;
            self.ports
                .journal_checkpoint(&receipt, &self.replay.tables)?;
        } else {
            self.ports.save_forced(&self.replay.tables)?;
        }
        // The I/O margin was reserved before the durable event. After verified
        // readback only actual authority expiry can prevent the HTTP call.
        self.fresh(0.)
    }
}
fn journal_receipt(r: &Replay<'_>, id: &Value, phase: &str, now: f64) -> StageResult<Value> {
    let mut tokens: Vec<_> = r
        .rows("reservations")
        .iter()
        .filter(|a| a["item"] == *id)
        .map(|a| a["token"].clone())
        .collect();
    tokens.sort_by(|a, b| s(a).cmp(s(b)));
    Ok(crate::send_journal::prepare(&object([
        ("task", r.task(id)?),
        ("item", get(r, id)?),
        ("attempt", attempt(r, id)),
        ("phase", string(phase)),
        ("at", now.into()),
        ("reservations", Value::Array(tokens)),
    ]))?)
}
pub(crate) struct Dispatch<'a> {
    pub row: &'a Value,
    pub workflow: &'a Value,
    pub keys: Vec<String>,
    pub policy: &'a Value,
    pub admitted: bool,
    pub revision: i64,
    pub now: f64,
}
pub(crate) fn budget(r: &Replay<'_>, id: &Value, now: f64) -> StageResult<Value> {
    Ok(crate::submission_budget::usage(
        &attempt(r, id),
        &events(r, id).cloned().collect::<Vec<_>>(),
        now,
    )?)
}
pub(crate) fn check_budget(r: &mut Replay<'_>, id: &Value, now: f64) -> StageResult<()> {
    if attempt(r, id)["calls"].as_u64().unwrap_or(0) < crate::submission_budget::MAX_SUBMISSIONS {
        return Ok(());
    }
    let budget = budget(r, id, now)?;
    if !s(&budget["reason"]).is_empty()
        && !budget["retry_at"].is_null()
        && budget["charged"].as_u64().unwrap_or(0) < crate::submission_budget::MAX_SUBMISSIONS
        && !events(r, id).any(|e| {
            e["action"] == "clean-abort-backoff" && e["data"]["retry_at"] == budget["retry_at"]
        })
    {
        event(r, now, id, "clean-abort-backoff", budget.clone())?;
    }
    check(s(&budget["reason"]).is_empty(), s(&budget["reason"]))
}
fn journal_send_check(r: &Replay<'_>, row: &Value) -> StageResult<()> {
    let id = &row["id"];
    let barrier = crate::send_journal::barrier(&journal_entries(r), false);
    check(
        barrier["block_all"] != true
            && !array(&barrier["blocked_tasks"]).contains(id)
            && !truth(&row["data"]["send_journal_quarantine"])
            && !truth(&row["data"]["send_journal_retired"]),
        "Send journal evidence unresolved",
    )
}
pub(crate) fn dispatch(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    ports: &mut impl DeliveryPorts,
    input: Dispatch<'_>,
) -> StageResult<Value> {
    let Dispatch {
        row,
        workflow,
        keys,
        policy,
        revision,
        admitted,
        now,
    } = input;
    let id = &row["id"];
    journal_send_check(r, row)?;
    if !admitted && !ports.journal_admit(&r.tables, true)? {
        return get(r, id);
    }
    if attempt(r, id)["calls"].as_u64().unwrap_or(0) >= crate::submission_budget::MAX_SUBMISSIONS {
        let at = r.queue_clock_values.pop_front().unwrap_or(now);
        check_budget(r, id, at)?;
    }
    let current = bound(r, id, workflow)?;
    let packet = current["packet"].clone();
    check(
        ["approved", "not-sent"].contains(&s(&current["state"])),
        "Exact current version is not approved or already attempted",
    )?;
    check(
        r.rows("reviews").iter().any(|v| {
            v["item"] == *id
                && v["version"] == current["version"]
                && v["envelope"]["verdict"] == "PASS"
        }),
        "No exact Claude PASS",
    )?;
    let checked_now = r.queue_clock_values.pop_front().unwrap_or(now);
    check(
        truth(&policy["complete"])
            && !truth(&policy["paused"])
            && num(&policy["checked_at"]) <= checked_now
            && checked_now < num(&policy["expires_at"]),
        "Policy incomplete, stale or paused",
    )?;
    if num(&policy["expires_at"]) - checked_now < 30. {
        let reason = "Insufficient send validity margin; repeat fresh checks";
        event(
            r,
            now,
            id,
            "send-aborted",
            object([
                ("key", Value::Null),
                ("draft_id", Value::Null),
                ("evidence", string(reason)),
            ]),
        )?;
        return Err(StageError {
            summary: object([("type", string("GateError")), ("message", string(reason))]),
        });
    }
    check(
        array(&packet["to"])
            .iter()
            .chain(array(&packet["cc"]))
            .all(|a| policy["contacts"][s(a)] == "clear"),
        "Recipient/account blocked or unknown",
    )?;
    let authority = object([
        ("kind", row["kind"].clone()),
        ("account", packet["sender"].clone()),
        ("expires_at", policy["expires_at"].clone()),
        (
            "evidence_ref",
            string("managed/automation.json:user-authorized-routine-academic-mail"),
        ),
    ]);
    let key = digest(&Value::Array(vec![
        id.clone(),
        current["version"].clone(),
        current["content_hash"].clone(),
    ]))?;
    let old = attempt(r, id);
    let tracked = box_.supports(MailboxFeature::TrackedSend);
    check(
        !ports.send_journal_enabled() || tracked,
        "Journal delivery requires a tracked transport",
    )?;
    check(
        !crossed(r, id),
        "An attempt that reached send cannot be repeated",
    )?;
    if !old.is_null() {
        check(
            ["rejected", "not-sent"].contains(&s(&old["status"]))
                && old["key"] == key
                && old["transport"] == "microsoft-graph",
            "Uncertain/accepted attempt cannot be repeated or moved",
        )?;
        if old["status"] == "not-sent" {
            check(
                cleaned(r, id, &old["calls"]),
                "Remove the proven unsent attempt draft before retry",
            )?;
        }
    }
    let mut tokens: BTreeSet<String> = keys.into_iter().collect();
    if old.is_null() {
        if packet["kind"] == "reply" {
            tokens.insert(digest(&Value::Array(vec![
                string("reply"),
                packet["thread_id"].clone(),
                packet["latest_inbound_message_id"].clone(),
            ]))?);
        } else {
            for a in array(&packet["to"]).iter().chain(array(&packet["cc"])) {
                for p in array(&packet["problem_ids"]) {
                    tokens.insert(digest(&Value::Array(vec![
                        string("firstcontact"),
                        a.clone(),
                        p.clone(),
                    ]))?);
                }
            }
        }
    }
    check(
        tokens.iter().all(|t| {
            !r.rows("reservations")
                .iter()
                .any(|v| v["token"] == t.as_str() && (old.is_null() || v["item"] != *id))
        }),
        "Duplicate recipient/problem or covered day already reserved",
    )?;
    for t in tokens {
        if r.rows("reservations")
            .iter()
            .any(|v| v["token"] == t.as_str())
        {
            continue;
        }
        insert(
            r,
            "reservations",
            object([("token", string(t)), ("item", id.clone())]),
        );
    }
    if !old.is_null() {
        let mut a = old.clone();
        a["status"] = string("sending");
        a["calls"] = (old["calls"].as_i64().unwrap_or(0) + 1).into();
        a["policy_revision"] = revision.into();
        a["authority"] = authority.clone();
        set(r, "attempts", "item", id, a);
    } else {
        insert(
            r,
            "attempts",
            object([
                ("item", id.clone()),
                ("key", string(&key)),
                ("transport", string("microsoft-graph")),
                ("status", string("sending")),
                ("calls", 1.into()),
                ("policy_revision", revision.into()),
                ("authority", authority.clone()),
                ("locator", string("")),
                ("readback", string("")),
            ]),
        );
    }
    item_state(r, id, "sending", string(""));
    event(
        r,
        now,
        id,
        "send-intent",
        object([
            ("key", string(&key)),
            ("transport", string("microsoft-graph")),
            ("policy_revision", revision.into()),
            ("authority", authority),
            ("tracks_send_call", tracked.into()),
        ]),
    )?;
    let intent = SendIntent {
        packet,
        key: key.clone(),
    };
    let permit = if ports.send_journal_enabled() {
        let receipt = journal_receipt(r, id, "intent", now)?;
        Persisted::journal(intent, &receipt, ports, &r.tables)?
    } else {
        Persisted::save(intent, ports, &r.tables)?
    };
    let mut boundary = Boundary {
        replay: r,
        ports,
        id: id.clone(),
        key,
        now,
        expires_at: num(&policy["expires_at"]),
        aborted: false,
        draft: Value::Null,
    };
    let preparation = boundary.fresh(30.);
    if let Err(ref e) = preparation {
        boundary.abort(&error_text(e))?;
    }
    let submit_started = preparation.is_ok();
    match preparation.and_then(|()| box_.submit(permit, &mut boundary)) {
        Ok(receipt) => {
            if s(&receipt["locator"]).trim().is_empty() {
                let pre_send = tracked && !crossed(boundary.replay, id);
                if pre_send {
                    boundary.abort("Invalid acceptance; outcome unknown")?;
                }
                outcome(
                    boundary.replay,
                    now,
                    id,
                    if pre_send { "not-sent" } else { "send-unknown" },
                    if pre_send { "not-sent" } else { "unknown" },
                    "Invalid acceptance; outcome unknown".into(),
                )?;
            } else {
                outcome(
                    boundary.replay,
                    now,
                    id,
                    "sent",
                    "accepted",
                    s(&receipt["locator"]).into(),
                )?;
            }
        }
        Err(e) => {
            if terminal_error(&e) {
                return Err(e);
            }
            let crossed = crossed(boundary.replay, id);
            let typ = s(&e.summary["type"]);
            let (state, status) = if typ == "NotSent" {
                if crossed {
                    ("send-unknown", "unknown")
                } else {
                    ("not-sent", "not-sent")
                }
            } else if typ == "DefiniteRejection" {
                if crossed {
                    ("send-unknown", "unknown")
                } else {
                    ("approved", "rejected")
                }
            } else if !submit_started || tracked && !crossed {
                ("not-sent", "not-sent")
            } else {
                ("send-unknown", "unknown")
            };
            if state == "not-sent" && typ != "NotSent" {
                boundary.abort(&error_text(&e))?;
            }
            outcome(
                boundary.replay,
                now,
                id,
                state,
                status,
                error_text(&e).chars().take(300).collect(),
            )?;
        }
    }
    get(boundary.replay, id)
}
pub(crate) fn reconcile(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    ports: &mut impl DeliveryPorts,
    id: &Value,
    now: f64,
) -> StageResult<Value> {
    let row = get(r, id)?;
    if row["state"] == "verified" {
        return Ok(row);
    }
    check(
        ["sending", "send-unknown", "sent", "not-sent"].contains(&s(&row["state"])),
        "No original attempt to reconcile",
    )?;
    let a = attempt(r, id);
    let read = box_.observe(MailboxRead::Lookup {
        packet: row["packet"].clone(),
        key: s(&a["key"]).into(),
    })?;
    if read.is_null() {
        if !crate::send_journal::barrier(&journal_entries(r), false)["allow_not_sent"]
            .as_bool()
            .unwrap_or(false)
        {
            return Ok(row);
        }
        let intent = events(r, id)
            .rfind(|e| e["action"] == "send-intent")
            .cloned()
            .unwrap_or(Value::Null);
        let crossed = crossed(r, id);
        let mut evidence = Value::Null;
        if !crossed && ["sending", "send-unknown"].contains(&s(&row["state"])) {
            if intent["data"]["tracks_send_call"] == true {
                evidence = string(
                    "Draft preparation interrupted before /send; no send-call boundary recorded",
                );
            } else if row["state"] == "send-unknown" && a["locator"] == "GateError" {
                evidence = box_.observe(MailboxRead::LegacyNotSent {
                    packet: row["packet"].clone(),
                    key: s(&a["key"]).into(),
                })?;
            }
        }
        if truth(&evidence) {
            outcome(
                r,
                now,
                id,
                "not-sent",
                "not-sent",
                s(&evidence).chars().take(300).collect(),
            )?;
            if !ports.send_journal_enabled() {
                ports.save_forced(&r.tables)?;
            }
            return get(r, id);
        }
        if row["state"] == "sending" {
            outcome(
                r,
                now,
                id,
                "send-unknown",
                "unknown",
                "No readback; original outcome unknown".into(),
            )?;
        }
        return get(r, id);
    }
    check(
        read["idempotency_key"] == a["key"]
            && read["content_hash"] == row["content_hash"]
            && !s(&read["remote_id"]).trim().is_empty()
            && !s(&read["evidence_ref"]).trim().is_empty(),
        "Readback does not match approved content",
    )?;
    let mut read = read;
    remove(&mut read, "$type");
    item_state(r, id, "verified", string(""));
    let mut a = a;
    a["status"] = string("verified");
    a["readback"] = read.clone();
    set(r, "attempts", "item", id, a);
    event(r, now, id, "verified", read)?;
    get(r, id)
}
pub(crate) fn cleaned(r: &Replay<'_>, id: &Value, calls: &Value) -> bool {
    events(r, id).any(|e| e["action"] == "draft-cleaned" && e["data"]["calls"] == *calls)
}
pub(crate) fn cleanup(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    ports: &mut impl DeliveryPorts,
    id: &Value,
    now: f64,
) -> StageResult<()> {
    let row = get(r, id)?;
    let a = attempt(r, id);
    check(
        row["state"] == "not-sent" && a["status"] == "not-sent",
        "Only a proven not-sent attempt permits draft cleanup",
    )?;
    check(
        !crossed(r, id),
        "An attempt that reached send cannot be cleaned up for retry",
    )?;
    if cleaned(r, id, &a["calls"]) {
        return Ok(());
    }
    check(
        ports.journal_admit(&r.tables, false)?,
        "Delivery checkpoint budget exhausted; defer safely",
    )?;
    let evidence = box_.discard_draft(Persisted::save(
        DraftAttempt {
            packet: row["packet"].clone(),
            key: s(&a["key"]).into(),
        },
        ports,
        &r.tables,
    )?)?;
    event(
        r,
        now,
        id,
        "draft-cleaned",
        object([("calls", a["calls"].clone()), ("evidence", evidence)]),
    )?;
    if !ports.send_journal_enabled() {
        ports.save_forced(&r.tables)?;
    }
    Ok(())
}

#[cfg(test)]
mod journal_gate_tests {
    use super::*;
    #[test]
    fn quarantined_task_is_refused_without_relying_on_row_filtering() {
        let workflow = |_: &str| Ok(Value::Null);
        let resource = |_: &Value| Ok(vec![]);
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &workflow,
        };
        let row = object([("id", string("synthetic-task")), ("data", object([]))]);
        let clean = Replay::new(object([]), 1, 1000., &env, &resource);
        assert!(journal_send_check(&clean, &row).is_ok());
        for marker in ["send_journal_quarantine", "send_journal_retired"] {
            let mut marked = row.clone();
            marked["data"][marker] = object([("asset", string("synthetic-evidence"))]);
            assert_eq!(
                error_text(&journal_send_check(&clean, &marked).unwrap_err()),
                "Send journal evidence unresolved"
            );
        }
        for entry in [
            object([("task_id", string("synthetic-task"))]),
            object([("task_id", Value::Null)]),
            object([
                ("resolution", string("retired")),
                ("retired_task_ids", vec![string("synthetic-task")].into()),
            ]),
        ] {
            let tables = object([(
                "pipeline_state",
                object([(
                    "rows",
                    vec![object([
                        ("key", string("send-journal-quarantine:synthetic")),
                        ("payload", entry),
                    ])]
                    .into(),
                )]),
            )]);
            let r = Replay::new(tables, 1, 1000., &env, &resource);
            assert_eq!(
                error_text(&journal_send_check(&r, &row).unwrap_err()),
                "Send journal evidence unresolved"
            );
            assert!(
                journal_send_check(
                    &r,
                    &object([("id", string("unrelated")), ("data", object([]))])
                )
                .is_ok()
                    || crate::send_journal::barrier(&journal_entries(&r), false)["block_all"]
                        == true
            );
        }
    }
}
