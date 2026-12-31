//! Offline ingestion replay. All mutations are to this owned in-memory model.
use crate::{
    delivery::owner_drafts,
    envelopes,
    transitions::{self, Change, Context},
    validation::*,
    *,
};
use outreach_canon::{
    EnvelopeKind, canonical, decode_input, digest, input_identity, python_eq, sha256,
    verify_envelope, verify_typed_envelope,
};
use std::collections::BTreeSet;

pub const INPUT_PREFIXES: [&str; 18] = [
    "request-",
    "local-result-",
    "submission-review-",
    "review-",
    "decision-",
    "draft-revision-",
    "mathesis-",
    "prompt-requeue-",
    "failed-requeue-",
    "staging-requeue-",
    "owner-draft-close-",
    "shortnote-reopen-",
    "firstcontact-rederive-",
    "pool-adopt-",
    "independent-review-reset-",
    "journal-resolution-",
    "formalization-backfill-",
    "prior-work-backfill-",
];

const STAGING_RESTART_PREFIX: &str = "operator-staging-";

fn restart_data(row: &Value, v: &Value, prefix: &str) -> Result<Value> {
    let mut history = array(&row["data"]["execution_history"]).to_vec();
    history.push(row["data"].clone());
    Ok(object([
        ("execution_history", Value::Array(history)),
        (
            "execution_restart",
            string(format!("{prefix}{}", &digest(v)?[..16])),
        ),
    ]))
}

fn inbound_ids(row: &Value) -> impl Iterator<Item = String> {
    let inputs = &row["request"]["inputs"];
    array(&inputs["thread_ref"]["internetMessageIds"])
        .iter()
        .chain([
            &inputs["latest_inbound_message_id"],
            &row["data"]["thread_inputs"]["latest_inbound_message_id"],
        ])
        .filter_map(message_id)
}

fn thread_id(row: &Value) -> &Value {
    fallback(&[
        &row["data"]["thread_inputs"]["thread_id"],
        &row["request"]["inputs"]["thread_id"],
    ])
}

fn registry_thread(inputs: &Value) -> &Value {
    fallback(&[
        &inputs["thread_ref"]["thread_id"],
        &inputs["thread_record"]["id"],
    ])
}

/// The operator and serialized writer use the same gate. Row order is physical
/// arrival order, independent of cleanup timestamps and inherited queue order.
pub fn staging_requeue(
    row: &Value,
    rows: &[Value],
    v: &Value,
    key: &[u8],
    seen: bool,
    delivery_attempted: bool,
) -> Result<Value> {
    require(
        !key.is_empty(),
        "Recovery verification key is not configured",
    )?;
    require(
        verify_typed_envelope(v, key, EnvelopeKind::StagingRequeue)?,
        "Invalid staging requeue request or signature",
    )?;
    require(nonempty(&v["reason"]), "Recovery request needs a reason")?;
    if seen {
        return Ok(object([("replay", true.into())]));
    }
    require(
        row["id"] == v["task_id"]
            && row["request_hash"] == v["request_hash"]
            && row["request_hash"] == digest(&row["request"])?,
        "Requeue request hash changed",
    )?;
    let data = &row["data"];
    let result = &data["result"];
    require(
        row["state"] == "held"
            && result["outcome"] == "hold"
            && ["report", "headline"]
                .iter()
                .any(|k| s(&result[k]).starts_with("Source staging incomplete"))
            && !truth(&data["review"])
            && !truth(&data["hold_kind"])
            && !truth(&data["hold_reason"])
            && !truth(&data["note_chain"]["hold_reason"]),
        "Only unreviewed held tasks with Source staging incomplete may be requeued",
    )?;
    require(
        v["revision"].is_i64()
            && row["revision"] == v["revision"]
            && v["result_hash"] == digest(result)?,
        "Held task revision or result changed",
    )?;
    require(
        !delivery_attempted
            && [
                "draft_intent",
                "draft_receipt",
                "delivery_attempt",
                "sent_receipt",
                "mathesis_delivery",
                "publication_loop",
                "publication_receipt",
                "send_journal_quarantine",
                "send_journal_retired",
            ]
            .iter()
            .all(|k| data.get(*k).is_none()),
        "Held task already has external effects",
    )?;
    let index = rows
        .iter()
        .position(|other| other["id"] == row["id"])
        .ok_or_else(|| Error::new("Missing task in line inventory"))?;
    let ids = gates::problem_ids(row);
    let inbound: BTreeSet<_> = inbound_ids(row).collect();
    let inputs = &row["request"]["inputs"];
    let newer = rows[index + 1..]
        .iter()
        .filter(|other| other["kind"] == row["kind"])
        .any(|other| {
            let next = &other["request"]["inputs"];
            let same = |a: &Value, b: &Value| nonempty(a) && a == b;
            next["automation_parent"]["task_id"] == row["id"]
                || next["pipeline"]["note_task_id"] == row["id"]
                || next["note"]["task_id"] == row["id"]
                || array(&next["note_sources"])
                    .iter()
                    .any(|link| link["task_id"] == row["id"])
                || (row["kind"] == "submission"
                    && same(&inputs["paper"]["id"], &next["paper"]["id"]))
                || (matches!(s(&row["kind"]), "reply" | "research")
                    && (same(thread_id(row), thread_id(other))
                        || (row["owner"] == other["owner"]
                            && same(registry_thread(inputs), registry_thread(next)))
                        || inbound_ids(other).any(|id| inbound.contains(&id))))
                || ((matches!(s(&row["kind"]), "shortnote" | "mathesis")
                    || row["owner"] == other["owner"])
                    && !ids.is_disjoint(&gates::problem_ids(other)))
        });
    require(
        !newer
            && ["successor", "superseded_by", "continuation_id"]
                .iter()
                .all(|k| !truth(&data[k])),
        "Held task is no longer the head of its line",
    )?;
    Ok(object([
        ("state", string("queued")),
        ("data", restart_data(row, v, STAGING_RESTART_PREFIX)?),
    ]))
}

pub fn firstcontact_rederive(
    row: &Value,
    v: &Value,
    key: &[u8],
    seen: bool,
    send_possible: bool,
) -> Result<Value> {
    require(!key.is_empty(), "Review key is not configured")?;
    require(
        nonempty(&v["reason"])
            && verify_typed_envelope(v, key, EnvelopeKind::FirstContactRederive)?,
        "Invalid first-contact rederive request or signature",
    )?;
    if seen {
        return Ok(object([("replay", true.into())]));
    }
    require(
        row["kind"] == "firstcontact"
            && row["state"] == "held"
            && truth(&row["request"]["inputs"]["pipeline"]["recipient_group"]),
        "Expected a held grouped first-contact task",
    )?;
    require(
        row["id"] == v["task_id"]
            && row["request_hash"] == v["request_hash"]
            && v["revision"].is_i64()
            && row["revision"] == v["revision"],
        "First-contact request or revision changed",
    )?;
    require(
        !send_possible
            && row["data"]["hold_kind"] != "send-journal"
            && [
                "draft_intent",
                "draft_receipt",
                "sent_receipt",
                "send_journal_quarantine",
                "send_journal_retired",
            ]
            .iter()
            .all(|k| row["data"].get(*k).is_none()),
        "First-contact task already has mailbox effects",
    )?;
    let edit = object([
        ("firstcontact_rederive", string(digest(v)?)),
        ("rederive_reason", v["reason"].clone()),
    ]);
    Ok(object([("state", string("superseded")), ("edit", edit)]))
}

pub struct InputAsset {
    pub metadata: Value,
    pub raw: Vec<u8>,
}
const CLOSE_UNAVAILABLE: &str = "Owner-draft mailbox read failed";
pub type CloseObservation<'a> = dyn Fn(&str, &str) -> Option<Value> + 'a;
pub type NoteReleaseRead<'a> = dyn Fn(&str) -> Result<Value> + 'a;
pub type ShortnoteWorkflow<'a> = dyn Fn(&Value) -> Result<Value> + 'a;
pub type PendingMailJournal<'a> = dyn Fn(&BTreeSet<String>) -> Result<bool> + 'a;
pub struct Replay<'a> {
    pub tables: Value,
    undo: Option<Vec<Undo>>,
    pub stage_update_times: std::collections::VecDeque<(f64, f64)>,
    pub queue_event_times: std::collections::VecDeque<f64>,
    pub queue_clock_values: std::collections::VecDeque<f64>,
    pub generation: i64,
    pub now: f64,
    pub clock_value: Value,
    pub saved_version: Option<String>,
    pub environment: &'a Environment<'a>,
    /// Read-only artifact port. Implementations must use local recorded bytes.
    pub resource: &'a dyn Fn(&Value) -> Result<Vec<u8>>,
    /// Recorded mailbox observations by saved draft ID and Sent Internet Message-ID.
    pub close_observation: Option<&'a CloseObservation<'a>>,
    pub note_release: Option<&'a NoteReleaseRead<'a>>,
    pub shortnote_workflow: Option<&'a ShortnoteWorkflow<'a>>,
    pub pending_mail_journal: Option<&'a PendingMailJournal<'a>>,
}
enum Undo {
    Append(&'static str, usize),
    Replace(&'static str, usize, Value),
}
impl<'a> Replay<'a> {
    pub fn new(
        tables: Value,
        generation: i64,
        now: f64,
        environment: &'a Environment<'a>,
        resource: &'a dyn Fn(&Value) -> Result<Vec<u8>>,
    ) -> Self {
        Self {
            tables,
            generation,
            now,
            clock_value: outreach_canon::float(now).unwrap_or(Value::Null),
            saved_version: None,
            environment,
            resource,
            close_observation: None,
            note_release: None,
            shortnote_workflow: None,
            pending_mail_journal: None,
            undo: None,
            stage_update_times: std::collections::VecDeque::new(),
            queue_event_times: std::collections::VecDeque::new(),
            queue_clock_values: std::collections::VecDeque::new(),
        }
    }
    pub(crate) fn shortnote_repairs(
        &self,
        row: &Value,
        result: &Value,
    ) -> Result<Option<shortnote_package::repair::Rules>> {
        if row["kind"] != "shortnote"
            || result["outcome"] != "completed"
            || row["request"]["inputs"]["note_round"] == "draft"
        {
            return Ok(None);
        }
        let read = self
            .shortnote_workflow
            .ok_or_else(|| outreach_canon::Error::new("Pinned short-note workflow unavailable"))?;
        shortnote_package::repair::Rules::read(&read(&row["request"])?)
    }
    fn push_row(&mut self, table: &'static str, value: Value) -> Result<()> {
        let len = self.rows(table).len();
        if let Some(undo) = &mut self.undo {
            undo.push(Undo::Append(table, len));
        }
        self.rows_mut(table)?.push(value);
        Ok(())
    }
    pub(crate) fn replace_row(
        &mut self,
        table: &'static str,
        index: usize,
        value: Value,
    ) -> Result<()> {
        let previous = std::mem::replace(&mut self.rows_mut(table)?[index], value);
        if let Some(undo) = &mut self.undo {
            undo.push(Undo::Replace(table, index, previous));
        }
        Ok(())
    }
    /// Match Tasks.restore's existing migrations on this owned copy only.
    pub fn restore(&mut self) -> Result<()> {
        for (name, columns, pk) in [
            (
                "tasks",
                vec![
                    "id",
                    "request",
                    "request_hash",
                    "owner",
                    "kind",
                    "state",
                    "revision",
                    "data",
                    "updated",
                ],
                vec!["id"],
            ),
            (
                "task_events",
                vec!["seq", "id", "state", "revision", "at", "data"],
                vec!["seq"],
            ),
            ("control_events", vec!["id", "payload"], vec!["id"]),
            (
                "input_asset_receipts",
                vec!["identity", "generation"],
                vec!["identity"],
            ),
            (
                "pipeline_sources",
                vec!["result_id", "identity", "payload", "baseline", "task_id"],
                vec!["result_id"],
            ),
            ("pipeline_state", vec!["key", "payload"], vec!["key"]),
            ("task_migrations", vec!["name", "phase"], vec!["name"]),
            ("sqlite_sequence", vec!["name", "seq"], vec![]),
        ] {
            if self.tables.get(name).is_none() {
                self.tables[name] = object([
                    (
                        "columns",
                        Value::Array(columns.into_iter().map(string).collect()),
                    ),
                    (
                        "primary_key",
                        Value::Array(pk.into_iter().map(string).collect()),
                    ),
                    ("rows", Value::Array(vec![])),
                ]);
            }
        }
        let marker = self
            .rows("task_migrations")
            .iter()
            .position(|r| r["name"] == "compact-task-events-v1");
        if marker.is_none() {
            for e in self.rows_mut("task_events")? {
                e["data"] = event_summary(&e["data"]);
                if let Some(o) = e.as_object_mut() {
                    o.shift_remove("_replay_raw_data");
                }
            }
            self.rows_mut("task_migrations")?.push(object([
                ("name", string("compact-task-events-v1")),
                ("phase", string("done")),
            ]));
        } else if let Some(index) = marker {
            self.rows_mut("task_migrations")?[index]["phase"] = string("done");
        }
        Ok(())
    }
    pub fn rows(&self, table: &str) -> &[Value] {
        array(&self.tables[table]["rows"])
    }
    fn rows_mut(&mut self, table: &str) -> Result<&mut Vec<Value>> {
        self.tables[table]["rows"]
            .as_array_mut()
            .ok_or_else(|| Error::new(format!("Missing replay table: {table}")))
    }
    pub(crate) fn task(&self, id: &Value) -> Result<Value> {
        let row = self
            .rows("tasks")
            .iter()
            .find(|r| r["id"] == *id)
            .cloned()
            .ok_or_else(|| Error::new("Unknown task"))?;
        require(
            row["data"].is_object(),
            "Invalid task data: expected an object",
        )?;
        Ok(row)
    }
    pub(crate) fn seen(&self, event: &str) -> bool {
        self.rows("control_events").iter().any(|r| r["id"] == event)
    }
    pub(crate) fn control(&mut self, v: &Value) -> Result<()> {
        self.push_row(
            "control_events",
            object([("id", string(digest(v)?)), ("payload", v.clone())]),
        )
    }
    pub(crate) fn state(&self, key: &str) -> Value {
        self.state_ref(key).clone()
    }
    fn state_ref(&self, key: &str) -> &Value {
        self.rows("pipeline_state")
            .iter()
            .find(|r| r["key"] == key)
            .map(|r| &r["payload"])
            .unwrap_or(&Value::Null)
    }
    pub(crate) fn clear_state(&mut self, key: &str) -> Result<()> {
        self.rows_mut("pipeline_state")?.retain(|r| r["key"] != key);
        Ok(())
    }
    pub(crate) fn set_state(&mut self, key: &str, value: Value) -> Result<()> {
        let value = object([("key", string(key)), ("payload", value)]);
        if let Some(index) = self
            .rows("pipeline_state")
            .iter()
            .position(|r| r["key"] == key)
        {
            self.replace_row("pipeline_state", index, value)
        } else {
            self.push_row("pipeline_state", value)
        }
    }
    fn event(&mut self, row: &Value, data: Value) -> Result<()> {
        let previous = self
            .rows("sqlite_sequence")
            .iter()
            .find(|r| r["name"] == "task_events")
            .and_then(|r| r["seq"].as_i64())
            .unwrap_or(0);
        let seq = increment(
            previous.max(
                self.rows("task_events")
                    .iter()
                    .filter_map(|r| r["seq"].as_i64())
                    .max()
                    .unwrap_or(0),
            ),
        )?;
        let now = outreach_canon::float(self.now)?;
        self.push_row(
            "task_events",
            object([
                ("seq", seq.into()),
                ("id", row["id"].clone()),
                ("state", row["state"].clone()),
                ("revision", row["revision"].clone()),
                ("at", now),
                ("data", data),
            ]),
        )?;
        if self.tables.get("sqlite_sequence").is_some() {
            let value = object([("name", string("task_events")), ("seq", seq.into())]);
            if let Some(index) = self
                .rows("sqlite_sequence")
                .iter()
                .position(|r| r["name"] == "task_events")
            {
                self.replace_row("sqlite_sequence", index, value)?;
            } else {
                self.push_row("sqlite_sequence", value)?;
            }
        }
        Ok(())
    }
    fn apply_change(&mut self, c: Change) -> Result<()> {
        if let Some((a, raw)) = &c.preserved {
            require(sha256(raw) == a["sha256"], "Artifact checksum mismatch")?;
        }
        self.event(&c.row, c.event_data)?;
        let index = self
            .rows("tasks")
            .iter()
            .position(|r| r["id"] == c.row["id"])
            .ok_or_else(|| Error::new("Unknown task"))?;
        let reply = &c.row;
        let state = s(&reply["state"]);
        let predecessors: Vec<_> = if (["no-reply", "failed", "owner-discarded"].contains(&state)
            || crate::paper_held::unsent_superseded(reply))
            && !reply["request"]["inputs"]["converted_firstcontact"].is_null()
        {
            self.rows("tasks")
                .iter()
                .filter(|row| {
                    row["state"] == "superseded"
                        && row["kind"] == "firstcontact"
                        && row["data"]["successor"] == reply["id"]
                        && row["data"]["paper_held_reply_outcome"].is_null()
                })
                .cloned()
                .collect()
        } else {
            vec![]
        };
        for prior in predecessors {
            let mut data = prior["data"].clone();
            data["paper_held_reply_outcome"] = string(state);
            self.update_with_reason(
                &prior,
                "superseded",
                data,
                Some(&format!("Paper-held reply ended {state}")),
            )?;
        }
        self.replace_row("tasks", index, c.row)
    }
    pub(crate) fn update(&mut self, row: &Value, state: &str, data: Value) -> Result<()> {
        self.update_with_reason(row, state, data, None)
    }
    pub(crate) fn update_with_reason(
        &mut self,
        row: &Value,
        state: &str,
        mut data: Value,
        event_reason: Option<&str>,
    ) -> Result<()> {
        let current = self.task(&row["id"])?;
        require(current["revision"] == row["revision"], "Stale task writer")?;
        if let Some(order) = current["data"].get("queue_order") {
            data["queue_order"] = order.clone();
        }
        let mut summary = update_summary(&data, &current["data"]["draft_receipt"]);
        if let Some(reason) = event_reason {
            summary["reason"] = string(reason);
        }
        let mut row = current;
        row["revision"] = increment(
            row["revision"]
                .as_i64()
                .ok_or_else(|| Error::new("Invalid revision"))?,
        )?
        .into();
        row["state"] = string(state);
        row["data"] = data;
        let (updated, at) = self
            .stage_update_times
            .pop_front()
            .unwrap_or((self.now, self.now));
        row["updated"] = outreach_canon::float(updated)?;
        let previous_now = self.now;
        self.now = at;
        let result = self.apply_change(Change {
            row,
            event_data: summary,
            preserved: None,
        });
        self.now = previous_now;
        result
    }
    fn context(&self) -> Context<'_> {
        Context {
            rows: self.rows("tasks"),
            events: self.rows("task_events"),
            attempts: self.rows("attempts"),
            environment: self.environment,
            now: self.now,
        }
    }
    pub(crate) fn transaction<T>(
        &mut self,
        action: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        require(self.undo.is_none(), "Nested task transaction")?;
        self.undo = Some(Vec::new());
        let result = action(self);
        let undo = self
            .undo
            .take()
            .ok_or_else(|| Error::new("Missing replay transaction"))?;
        if result.is_err() {
            for entry in undo.into_iter().rev() {
                match entry {
                    Undo::Append(table, len) => self.rows_mut(table)?.truncate(len),
                    Undo::Replace(table, index, value) => self.rows_mut(table)?[index] = value,
                }
            }
        }
        result
    }
    pub fn apply(&mut self, family: &str, v: &Value, secret: &[u8]) -> Result<()> {
        // Journal only changed rows and appended lengths. A refused batch
        // restores prior values in reverse order without copying whole tables.
        self.undo = Some(Vec::new());
        let result = self.apply_inner(family, v, secret);
        let undo = self
            .undo
            .take()
            .ok_or_else(|| Error::new("Missing replay transaction"))?;
        if result.is_err() {
            for entry in undo.into_iter().rev() {
                match entry {
                    Undo::Append(table, len) => self.rows_mut(table)?.truncate(len),
                    Undo::Replace(table, index, value) => self.rows_mut(table)?[index] = value,
                }
            }
        }
        result
    }
    fn apply_inner(&mut self, family: &str, v: &Value, secret: &[u8]) -> Result<()> {
        match family {
            "request-" => self.add(v),
            "review-" | "decision-" | "draft-revision-" => {
                match family {
                    "review-" => envelopes::validate_review(v, secret)?,
                    "decision-" => envelopes::validate_decision(v, secret)?,
                    _ => envelopes::validate_draft_revision(v, secret)?,
                };
                let event = digest(v)?;
                let id = if family == "review-" {
                    lookup(&v["binding"], "task_id")?
                } else {
                    &v["task_id"]
                };
                if self.seen(&event) {
                    self.task(id)?;
                    return Ok(());
                }
                let row = self.task(id)?;
                let change = match family {
                    "review-" => transitions::verdict(&row, v, secret, &self.context())?,
                    "decision-" => transitions::decision(&row, v, secret, self.now)?,
                    _ => transitions::draft_revision(&row, v, secret, self.now)?,
                };
                self.apply_change(change)?;
                self.control(v)
            }
            "submission-review-" => self.submission_review(v, secret),
            "prompt-requeue-" => self.prompt_requeue(v),
            "failed-requeue-" => self.failed_requeue(v, secret),
            "staging-requeue-" => {
                let row = self.task(&v["task_id"])?;
                let plan = staging_requeue(
                    &row,
                    self.rows("tasks"),
                    v,
                    secret,
                    self.seen(&digest(v)?),
                    self.rows("attempts")
                        .iter()
                        .any(|attempt| attempt["item"] == row["id"]),
                )?;
                if plan["replay"] == true {
                    return Ok(());
                }
                self.update(&row, s(&plan["state"]), plan["data"].clone())?;
                self.control(v)
            }
            "shortnote-reopen-" => self.shortnote_reopen(v, secret),
            "firstcontact-rederive-" => {
                let row = self.task(&v["task_id"])?;
                let entries = crate::delivery::journal_entries(self);
                let barrier = crate::send_journal::barrier(&entries, false);
                let send_possible = self.rows("attempts").iter().any(|a| a["item"] == row["id"])
                    || barrier["block_all"] == true
                    || array(&barrier["blocked_tasks"]).contains(&row["id"]);
                let result =
                    firstcontact_rederive(&row, v, secret, self.seen(&digest(v)?), send_possible)?;
                if result["replay"] == true {
                    return Ok(());
                }
                let mut data = row["data"].clone();
                for key in ["rederive_reason", "firstcontact_rederive"] {
                    data[key] = result["edit"][key].clone();
                }
                self.update(&row, "superseded", data)?;
                self.control(v)
            }
            "owner-draft-close-" => {
                let event = owner_drafts::authorize_close(v, secret)?;
                if self.seen(&event) {
                    return Ok(());
                }
                let row = self.task(&v["task_id"])?;
                let id = owner_drafts::close_target(&row, v)?;
                let observed = self
                    .close_observation
                    .and_then(|read| read(id, s(&v["superseded_by"])))
                    .ok_or_else(|| Error::new(CLOSE_UNAVAILABLE))?;
                let saved = owner_drafts::close_time(
                    &row,
                    &self.state_ref("owner-draft-observations")[s(&row["id"])],
                    self.rows("attempts"),
                    self.rows("events"),
                    self.rows("task_events"),
                );
                let edit =
                    owner_drafts::close_edit(&row, v, &event, &observed, saved, &self.clock_value)?;
                let mut data = row["data"].clone();
                for key in ["superseded_by", "owner_draft_close"] {
                    data[key] = edit[key].clone();
                }
                self.update(&row, "superseded", data)?;
                self.control(v)
            }
            "pool-adopt-" => self.pool_adopt(v, secret),
            "independent-review-reset-" => self.independent_review_reset(v, secret),
            "journal-resolution-" => self.journal_resolution(v, secret),
            "formalization-backfill-" | "prior-work-backfill-" => self.backfill(family, v, secret),
            "local-result-" => self.local_result(v, secret),
            "mathesis-" => self.mathesis(v, secret),
            _ => Err(Error::new("Unknown input family")),
        }
    }

    fn shortnote_reopen(&mut self, envelope: &Value, key: &[u8]) -> Result<()> {
        use crate::shortnote_reopen::{self, Evidence};
        let event = shortnote_reopen::authorize(envelope, key)?;
        if self.seen(&event) {
            return Ok(());
        }
        let row = self.task(&envelope["task_id"])?;
        let plan = shortnote_reopen::plan(
            &row,
            envelope,
            &event,
            Evidence {
                max_revisions: &self.environment.config["automation"]["max_revisions"],
                rows: self.rows("tasks"),
                states: self.rows("pipeline_state"),
                attempts: self.rows("attempts"),
                items: self.rows("items"),
                journals: &crate::delivery::journal_entries(self),
            },
        )?;
        if plan.mail_linked {
            let read = self
                .pending_mail_journal
                .ok_or_else(|| Error::new(shortnote_reopen::JOURNAL_UNAVAILABLE))?;
            let mut known: BTreeSet<_> = self
                .rows("input_asset_receipts")
                .iter()
                .filter_map(|r| r["identity"].as_str().map(str::to_owned))
                .collect();
            for row in self.rows("pipeline_state") {
                if s(&row["key"]).starts_with("send-journal-resolved:")
                    && row["payload"]["resolution"] == "retired"
                {
                    known.insert(input_identity(&row["payload"]["asset"])?);
                }
            }
            require(
                !read(&known).map_err(|_| Error::new(shortnote_reopen::JOURNAL_UNAVAILABLE))?,
                shortnote_reopen::JOURNAL_PENDING,
            )?;
        }
        shortnote_reopen::check_publication(
            &row,
            plan.publication_identities,
            self.resource,
            self.note_release,
        )?;
        if !array(&plan.artifacts["sha256"]).is_empty() {
            self.set_state(
                &format!("{}{event}", shortnote_reopen::ARTIFACT_PREFIX),
                plan.artifacts,
            )?;
        }
        let mut data = row["data"].clone();
        data["review"] = plan.review;
        self.apply_change(transitions::review_change(
            &row, data, &event, false, self.now,
        )?)?;
        for id in plan.mathesis {
            let child = self.task(&id)?;
            let data = shortnote_reopen::supersede(&child, envelope)?;
            self.update(&child, "superseded", data)?;
        }
        for id in plan.mail {
            let mail = self.task(&id)?;
            let mut data = mail["data"].clone();
            data["reason"] = string(shortnote_reopen::MAIL_HOLD);
            self.update(&mail, "held", data)?;
        }
        self.control(envelope)
    }
    fn journal_resolution(&mut self, v: &Value, key: &[u8]) -> Result<()> {
        crate::send_journal::authorize_resolution(v, std::str::from_utf8(key).unwrap_or(""))?;
        if self.seen(&digest(v)?) {
            return Ok(());
        }
        let secret = std::str::from_utf8(key).unwrap_or("").to_owned();
        let key = s(&v["key"]);
        let entry = self.state(key);
        require(
            key.starts_with("send-journal-quarantine:")
                && !entry.is_null()
                && digest(&entry)? == v["entry_hash"],
            "Journal quarantine changed",
        )?;
        if v["schema_version"].as_u64() == Some(2) {
            let plan = crate::send_journal::operator_resolution(&object([
                ("value", v.clone()),
                ("secret", string(secret)),
                ("entry", entry),
                ("tables", self.tables.clone()),
                ("at", self.now.into()),
            ]))?;
            self.clear_state(key)?;
            self.set_state(
                &key.replace("send-journal-quarantine:", "send-journal-resolved:"),
                plan["payload"].clone(),
            )?;
            for row in array(&plan["tasks"]) {
                let index = self
                    .rows("tasks")
                    .iter()
                    .position(|r| r["id"] == row["id"])
                    .unwrap();
                self.replace_row("tasks", index, row.clone())?;
            }
            return self.control(v);
        }
        let id = &v["task_id"];
        let task = self.task(id).unwrap_or(Value::Null);
        let remaining = self.rows("pipeline_state").iter().any(|e| {
            s(&e["key"]).starts_with("send-journal-quarantine:")
                && e["key"] != key
                && e["payload"]["task_id"] == *id
        });
        let plan = crate::send_journal::settle(&object([
            ("entry", entry),
            ("task", task.clone()),
            ("task_id", id.clone()),
            ("retired", true.into()),
            ("remaining", remaining.into()),
            ("reason", v["reason"].clone()),
            ("at", self.now.into()),
        ]))?;
        self.clear_state(key)?;
        self.set_state(
            &key.replace("send-journal-quarantine:", "send-journal-resolved:"),
            plan["payload"].clone(),
        )?;
        if !task.is_null() {
            let mut row = task;
            row["state"] = plan["state"].clone();
            row["data"] = plan["data"].clone();
            let index = self
                .rows("tasks")
                .iter()
                .position(|r| r["id"] == *id)
                .unwrap();
            self.replace_row("tasks", index, row)?;
        }
        self.control(v)
    }
    fn independent_review_reset(&mut self, v: &Value, key: &[u8]) -> Result<()> {
        require(
            !key.is_empty(),
            "Review reset verification key is not configured",
        )?;
        require(
            keys(
                v,
                &[
                    "schema_version",
                    "task_id",
                    "row_revision",
                    "review_digest",
                    "reason",
                    "signature",
                ],
                &[],
            ) && one(&v["schema_version"]),
            "Invalid independent review reset",
        )?;
        signature_type(v, true, "Review reset signature failed")?;
        require(verify_envelope(v, key)?, "Review reset signature failed")?;
        require(nonempty(&v["reason"]), "Review reset needs a reason")?;
        let event = digest(v)?;
        if self.seen(&event) {
            return Ok(());
        }
        let row = self.task(&v["task_id"])?;
        let run = &row["data"]["hosted_review"];
        require(
            run["phase"] == "needs_attention" && truth(&run["cleanup_complete"]),
            "Only a parked review with completed Agent cleanup may be reset",
        )?;
        require(
            integer(&v["row_revision"])
                && python_eq(&row["revision"], &v["row_revision"])
                && v["review_digest"] == digest(run)?,
            "Parked review changed",
        )?;
        let mut data = row["data"].clone();
        let mut history = array(&data["hosted_review_history"]).to_vec();
        history.push(run.clone());
        data["hosted_review_history"] = Value::Array(history);
        data["hosted_review_reset"] = string(event);
        let fields = data
            .as_object_mut()
            .ok_or_else(|| Error::new("Invalid task data"))?;
        fields.shift_remove("hosted_review");
        fields.shift_remove("hosted_review_preparation");
        self.update(&row, s(&row["state"]), data)?;
        self.control(v)
    }
    fn add(&mut self, v: &Value) -> Result<()> {
        request(v)?;
        crate::results::firstcontact_gate(v, self.environment)?;
        self.uncovered(v)?;
        self.add_task(v)
    }
    pub(crate) fn add_task(&mut self, v: &Value) -> Result<()> {
        request(v)?;
        if let Some(old) = self.rows("tasks").iter().find(|r| r["id"] == v["id"]) {
            return require(
                old["request_hash"] == digest(v)?,
                "Task ID already has different inputs; use a new revision ID",
            );
        }
        let mut row = object([
            ("id", v["id"].clone()),
            ("request", v.clone()),
            ("request_hash", string(digest(v)?)),
            ("owner", v["owner"].clone()),
            ("kind", v["kind"].clone()),
            ("state", string("queued")),
            ("revision", 1.into()),
            ("data", object([])),
            ("updated", outreach_canon::float(self.now)?),
        ]);
        if let Some(last) = self
            .rows("tasks")
            .iter()
            .filter_map(|r| r["_replay_queue_order"].as_i64())
            .max()
        {
            row["_replay_queue_order"] = increment(last)?.into();
        }
        self.push_row("tasks", row.clone())?;
        self.event(&row, object([]))?;
        self.supersede(&row)
    }
    pub fn require_uncovered_inbound(&self, v: &Value) -> Result<()> {
        self.uncovered(v)
    }
    fn uncovered(&self, v: &Value) -> Result<()> {
        if v["kind"] != "reply" || v["inputs"]["thread_ref"]["inbound"] != true {
            return Ok(());
        }
        if self
            .rows("tasks")
            .iter()
            .any(|r| r["id"] == v["id"] && r["request_hash"] == digest(v).unwrap_or_default())
        {
            return Ok(());
        }
        for id in array(&v["inputs"]["thread_ref"]["internetMessageIds"]) {
            let Some(identity) = message_id(id) else {
                continue;
            };
            for row in self.rows("tasks") {
                if row["kind"] != "reply"
                    || row["id"] == v["id"]
                    || ![
                        "provisioning",
                        "admitting",
                        "running",
                        "admission-unknown",
                        "provision-unknown",
                        "credit-wait",
                        "queued",
                        "awaiting-review",
                        "bounced",
                        "approved",
                        "awaiting-mailbox",
                    ]
                    .contains(&s(&row["state"]))
                {
                    continue;
                }
                require(
                    !inbound_ids(row).any(|i| i == identity),
                    format!(
                        "Inbound message {identity} is already covered by task {} ({})",
                        s(&row["id"]),
                        s(&row["state"])
                    ),
                )?;
            }
        }
        Ok(())
    }
    pub(crate) fn supersede(&mut self, row: &Value) -> Result<()> {
        if row["kind"] != "reply" {
            return Ok(());
        }
        let mut inherited = Vec::new();
        for old in self.rows("tasks").to_vec() {
            let i = &old["request"]["inputs"];
            let answers = array(&i["user_answers"]);
            let decision_continuation =
                !answers.is_empty() || i["automation_parent"]["purpose"] == "user-answer";
            let eligible = ["owner-draft", "revising"].contains(&s(&old["state"]))
                || (decision_continuation
                    && [
                        "queued",
                        "held",
                        "awaiting-review",
                        "approved",
                        "awaiting-mailbox",
                        "decision-recorded",
                        "bounced",
                    ]
                    .contains(&s(&old["state"])));
            if eligible && !truth(&old["data"]["sent_receipt"]) && newer_reply(row, &old) {
                inherited.extend_from_slice(answers);
                if !truth(&old["data"]["continuation_id"]) {
                    let mut data = old["data"].clone();
                    data["superseded_by"] = row["id"].clone();
                    self.update(&old, "superseded", data)?;
                }
            }
        }
        if !inherited.is_empty() {
            self.carry_answers(row, &inherited)?;
        }
        Ok(())
    }
    fn carry_answers(&mut self, row: &Value, answers: &[Value]) -> Result<()> {
        let i = &row["request"]["inputs"];
        let existing = array(&i["user_answers"]);
        let recorded = array(&row["data"]["carried_user_answers"]);
        let key = |a: &Value| -> Result<String> {
            if a.is_object() && truth(&a["evidence_ref"]) {
                Ok(format!("evidence_ref:{}", canonical(&a["evidence_ref"])?))
            } else {
                Ok(format!("answer:{}", canonical(a)?))
            }
        };
        let mut keys = existing
            .iter()
            .chain(recorded)
            .map(key)
            .collect::<Result<BTreeSet<_>>>()?;
        let mut inherited = Vec::new();
        for a in answers {
            if keys.insert(key(a)?) {
                inherited.push(a.clone());
            }
        }
        if !["queued", "held", "credit-wait"].contains(&s(&row["state"])) || !unstarted(row) {
            if !inherited.is_empty() {
                let mut data = row["data"].clone();
                let mut all = recorded.to_vec();
                all.extend(inherited);
                data["carried_user_answers"] = Value::Array(all);
                self.update(row, s(&row["state"]), data)?;
            }
            return Ok(());
        }
        if inherited.is_empty() && i["user_decision_ever"] == true {
            return Ok(());
        }
        let mut request = row["request"].clone();
        let mut all = existing.to_vec();
        all.extend(inherited);
        request["inputs"]["user_answers"] = Value::Array(all);
        request["inputs"]["user_decision_ever"] = true.into();
        let outcome = if row["kind"] == "reply" {
            "reply"
        } else {
            "research task"
        };
        let instruction = format!(
            "Recorded user answers are decided. Treat those questions as settled; do not ask the owner again, and use the answers to complete the {outcome}."
        );
        let previous = request["inputs"]
            .get("instructions")
            .map(py_str)
            .unwrap_or_default();
        if !previous.contains(&instruction) {
            request["inputs"]["instructions"] = string(
                format!(
                    "{}\n{instruction}",
                    previous.trim_end_matches(crate::text::whitespace)
                )
                .trim_matches(crate::text::whitespace),
            );
        }
        crate::validation::request(&request)?;
        let mut row = row.clone();
        row["request_hash"] = string(digest(&request)?);
        row["request"] = request;
        row["revision"] = increment(row["revision"].as_i64().unwrap_or(0))?.into();
        row["updated"] = outreach_canon::float(self.now)?;
        self.apply_change(Change {
            row,
            event_data: object([("decision_answers_carried", true.into())]),
            preserved: None,
        })
    }
    fn submission_review(&mut self, v: &Value, key: &[u8]) -> Result<()> {
        require(
            !key.is_empty(),
            "Reviewer verification key is not configured",
        )?;
        require(
            keys(
                v,
                &[
                    "schema_version",
                    "paper_id",
                    "task_id",
                    "result_hash",
                    "signature",
                ],
                &[],
            ) && one(&v["schema_version"]),
            "Invalid submission review request",
        )?;
        signature_type(v, false, "Submission review request signature failed")?;
        require(
            verify_envelope(v, key)?,
            "Submission review request signature failed",
        )?;
        if self.seen(&digest(v)?) {
            self.task(&v["task_id"])?;
            return Ok(());
        }
        let row = self
            .rows("tasks")
            .iter()
            .rev()
            .find(|r| {
                r["kind"] == "submission"
                    && r["state"] == "submission-ready"
                    && r["request"]["inputs"]
                        .get("submission_round")
                        .is_none_or(|v| v == "finalize")
                    && r["data"]["result"]["outcome"] == "completed"
                    && r["data"]["awaiting_operator_review"] == true
                    && r["request"]["inputs"]["paper"]["id"] == v["paper_id"]
            })
            .cloned()
            .ok_or_else(|| Error::new("No unreviewed submission-ready finalize task for paper"))?;
        require(
            row["id"] == v["task_id"] && v["result_hash"] == digest(&row["data"]["result"])?,
            "Submission review request targets an obsolete result",
        )?;
        let mut data = row["data"].clone();
        data["awaiting_operator_review"] = false.into();
        data["submission_review_requested"] = true.into();
        self.update(&row, "awaiting-review", data)?;
        self.control(v)
    }
    fn restart(&mut self, row: &Value, v: &Value, prefix: &str) -> Result<()> {
        self.update(row, "queued", restart_data(row, v, prefix)?)?;
        self.control(v)
    }
    fn prompt_requeue(&mut self, v: &Value) -> Result<()> {
        if self.seen(&digest(v)?) {
            return Ok(());
        }
        let row = self.task(&v["task_id"])?;
        require(
            row["request_hash"] == v["request_hash"],
            "Requeue request hash changed",
        )?;
        let d = &row["data"];
        let r = &d["recovery"];
        let class = r.get("error_class").unwrap_or(&d["error_class"]);
        let exhausted = (["rate-limit", "network", "sandbox-failed"].contains(&s(class))
            && r["status"] == "needs-operator")
            || (!truth(&d["response_id"])
                && py_str(&d["operation_error"])
                    .to_lowercase()
                    .contains("sandbox is not active"));
        require(
            row["state"] == "failed" && (class == "request-too-large" || exhausted),
            "Only failed request-too-large or retry-exhausted transient tasks may be requeued",
        )?;
        self.restart(
            &row,
            v,
            if exhausted {
                "operator-"
            } else {
                "prompt-offload-"
            },
        )
    }
    fn failed_requeue(&mut self, v: &Value, key: &[u8]) -> Result<()> {
        require(
            !key.is_empty(),
            "Recovery verification key is not configured",
        )?;
        require(
            keys(
                v,
                &[
                    "schema_version",
                    "task_id",
                    "request_hash",
                    "failed_revision",
                    "reason",
                    "signature",
                ],
                &[],
            ) && one(&v["schema_version"]),
            "Invalid failed-task recovery request",
        )?;
        signature_type(v, true, "Recovery request signature failed")?;
        require(
            verify_envelope(v, key)?,
            "Recovery request signature failed",
        )?;
        require(nonempty(&v["reason"]), "Recovery request needs a reason")?;
        if self.seen(&digest(v)?) {
            return Ok(());
        }
        let row = self.task(&v["task_id"])?;
        require(
            row["request_hash"] == v["request_hash"],
            "Requeue request hash changed",
        )?;
        require(
            row["state"] == "failed",
            "Only failed tasks may be requeued",
        )?;
        require(
            integer(&v["failed_revision"]) && python_eq(&row["revision"], &v["failed_revision"]),
            "Failed task revision changed",
        )?;
        let effects: Vec<_> = [
            "draft_intent",
            "draft_receipt",
            "sent_receipt",
            "mathesis_delivery",
            "publication_receipt",
        ]
        .into_iter()
        .filter(|k| truth(&row["data"][k]))
        .collect();
        require(
            effects.is_empty(),
            format!(
                "Failed task already has external effects; reconcile them instead: {}",
                effects.join(", ")
            ),
        )?;
        self.restart(&row, v, "operator-")
    }
    fn backfill(&mut self, family: &str, v: &Value, key: &[u8]) -> Result<()> {
        let prior = family == "prior-work-backfill-";
        require(
            keys(
                v,
                if prior {
                    &["schema_version", "purpose", "notes", "signature"]
                } else {
                    &["schema_version", "notes", "signature"]
                },
                &[],
            ) && one(&v["schema_version"])
                && (!prior || v["purpose"] == "prior-work-backfill"),
            if prior {
                "Invalid prior-work backfill"
            } else {
                "Invalid formalization backfill"
            },
        )?;
        sources(&v["notes"])?;
        // The Python signer projects each link before computing the HMAC.
        if !key.is_empty() {
            signature_type(
                v,
                true,
                if prior {
                    "Prior-work backfill signature failed"
                } else {
                    "Formalization backfill signature failed"
                },
            )?;
        }
        let mut normalized = v.clone();
        normalized["schema_version"] = 1.into();
        require(
            verify_envelope(&normalized, key)?,
            if prior {
                "Prior-work backfill signature failed"
            } else {
                "Formalization backfill signature failed"
            },
        )?;
        if self.seen(&digest(v)?) {
            return Ok(());
        }
        for link in array(&v["notes"]) {
            let row = self.task(&link["task_id"])?;
            if !transitions::passed(&row)? || link["result_hash"] != digest(&row["data"]["result"])?
            {
                continue;
            }
            if prior {
                if ["approved", "handoff-ready", "verified"].contains(&s(&row["state"])) {
                    self.set_state(
                        &format!("prior-work-backfill:{}", s(&row["id"])),
                        link["result_hash"].clone(),
                    )?;
                }
            } else if !truth(&row["data"]["formalization_requests"]) {
                let requests = pending_requests(&row["data"]["result"])?;
                if truth(&requests) {
                    let mut data = row["data"].clone();
                    data["formalization_requests"] = requests;
                    self.update(&row, s(&row["state"]), data)?;
                }
            }
        }
        self.control(v)
    }
    fn pool_adopt(&mut self, v: &Value, key: &[u8]) -> Result<()> {
        require(
            !key.is_empty(),
            "Recovery verification key is not configured",
        )?;
        require(
            keys(
                v,
                &[
                    "schema_version",
                    "sandbox_id",
                    "workspace_id",
                    "group",
                    "reason",
                    "signature",
                ],
                &[],
            ) && one(&v["schema_version"]),
            "Invalid pool adoption request",
        )?;
        signature_type(v, true, "Pool adoption signature failed")?;
        require(verify_envelope(v, key)?, "Pool adoption signature failed")?;
        require(
            ["sandbox_id", "workspace_id", "group", "reason"]
                .iter()
                .all(|k| nonempty(&v[k])),
            "Pool adoption needs sandbox, workspace, group and reason",
        )?;
        require(
            s(&v["sandbox_id"]).starts_with("sbx_") && s(&v["workspace_id"]).starts_with("wks_"),
            "Invalid CMA identifiers",
        )?;
        require(
            array(&self.environment.config["sandbox_pool"]["groups"])
                .iter()
                .any(|g| g["name"] == v["group"]),
            format!("Unknown pool group {}", s(&v["group"])),
        )?;
        require(
            !array(&self.environment.config["sandbox_pool"]["groups"])
                .iter()
                .any(|g| g["name"] == v["group"] && g.get("host").is_some()),
            format!(
                "Cannot adopt a Sandbox into hosted group {}",
                s(&v["group"])
            ),
        )?;
        let event = digest(v)?;
        if self.seen(&event) {
            return Ok(());
        }
        let mut entries = array(&self.state("sandbox_pool")).to_vec();
        require(
            !entries.iter().any(|e| e["sandbox_id"] == v["sandbox_id"]),
            "Sandbox is already in the pool",
        )?;
        let mut cleanup = array(&self.state("sandbox_pool_cleanup")).to_vec();
        let mut entry = object([
            ("sandbox_id", v["sandbox_id"].clone()),
            ("workspace_id", v["workspace_id"].clone()),
            (
                "created_by_task",
                string(format!("operator-adopt-{}", &event[..16])),
            ),
            ("state", string("active")),
            ("idle_since", outreach_canon::float(self.now)?),
            ("agents_placed", 0.into()),
            ("group", v["group"].clone()),
        ]);
        if let Some(index) = cleanup
            .iter()
            .position(|e| e["sandbox_id"] == v["sandbox_id"])
        {
            let prior = &cleanup[index];
            // A revive-stalled Sandbox CMA has not retired may return once the
            // operator has verified that CMA completed its revive.
            let revived = prior["state"] == "failed"
                && prior["stalled"] == "revive"
                && prior["lifecycle_stall"]["reason"] == "revive"
                && !truth(&prior["corrupt"]);
            let not_retained = if revived {
                truth(&prior["cleanup"]["sandbox_retired"])
                    || truth(&prior["cleanup"]["sandbox_delete_requested"])
                    || truth(&prior["cleanup_error"])
            } else {
                prior["cleanup"]["sandbox_retired"] != false
                    || !truth(&prior["cleanup"]["reason"])
                    || truth(&prior["cleanup_error"])
            };
            let refusal = if !revived && (!truth(&prior["rotated"]) || prior["state"] != "retiring")
            {
                Some("not a rotated Sandbox")
            } else if truth(&prior["corrupt"]) || (truth(&prior["stalled"]) && !revived) {
                Some("corrupt or stalled")
            } else if not_retained {
                Some("CMA has not retained it")
            } else if self.rows("tasks").iter().any(|r| live_reference(r, prior)) {
                Some("a live Agent of ours references it")
            } else if !prior["workspace_id"].is_null() && prior["workspace_id"] != v["workspace_id"]
            {
                Some("workspace differs")
            } else {
                None
            };
            require(
                refusal.is_none(),
                format!(
                    "Sandbox is on the cleanup list: {}",
                    refusal.unwrap_or("None")
                ),
            )?;
            entry["agents_placed"] = prior.get("agents_placed").cloned().unwrap_or(0.into());
            entry["readopted"] = object([
                ("rotated", prior["rotated"].clone()),
                ("cleanup_reason", prior["cleanup"]["reason"].clone()),
            ]);
            cleanup.remove(index);
            self.set_state("sandbox_pool_cleanup", Value::Array(cleanup))?;
        }
        entries.push(entry);
        self.set_state("sandbox_pool", Value::Array(entries))?;
        self.control(v)
    }
    fn local_result(&mut self, v: &Value, key: &[u8]) -> Result<()> {
        let fields = [
            "schema_version",
            "task_id",
            "request_hash",
            "task_revision",
            "executor",
            "session_id",
            "result",
            "signature",
            "context",
        ];
        require(
            keys(v, &fields, &[])
                || keys(
                    v,
                    &[fields.as_slice(), &["takeover", "failed_execution"]].concat(),
                    &[],
                ),
            "Invalid local result envelope",
        )?;
        let takeover = truth(&v["takeover"]);
        require(
            if takeover {
                v["takeover"] == true && v["failed_execution"].is_object()
            } else {
                v.get("takeover").is_none() && v.get("failed_execution").is_none()
            },
            "Invalid local takeover binding",
        )?;
        require(
            !key.is_empty(),
            "Local result verification key is not configured",
        )?;
        signature_type(v, true, "Local result signature failed")?;
        require(verify_envelope(v, key)?, "Local result signature failed")?;
        require(
            one(&v["schema_version"])
                && v["executor"] == "local-codex"
                && nonempty(&v["session_id"]),
            "Invalid local executor/session identity",
        )?;
        require(
            v["task_id"].is_string()
                && v["request_hash"].is_string()
                && integer(&v["task_revision"])
                && v["task_revision"].as_i64().is_some_and(|n| n > 0),
            "Invalid local task identity/revision",
        )?;
        if self.seen(&digest(v)?) {
            self.task(&v["task_id"])?;
            return Ok(());
        }
        let row = self.task(&v["task_id"])?;
        require(
            row["request_hash"] == v["request_hash"],
            "Local result request hash is stale",
        )?;
        require(
            takeover || python_eq(&row["revision"], &v["task_revision"]),
            "Local result task revision is stale",
        )?;
        if takeover {
            require(
                row["state"] == "failed"
                    && row["data"]["recovery"]["suggested_exit"] == "local-codex",
                "Local takeover admission rejected: task is no longer eligible",
            )?;
            let mut identity = object([]);
            for k in [
                "agent_id",
                "operation_id",
                "response_id",
                "create_key",
                "command_key",
            ] {
                if let Some(v) = row["data"].get(k) {
                    identity[k] = v.clone();
                }
            }
            require(
                python_eq(&identity, &v["failed_execution"]),
                "Local takeover failed execution identity is stale",
            )?;
            require(
                !truth(&row["data"]["agent_id"])
                    || truth(&row["data"]["cleanup"]["deleted"])
                    || truth(&row["data"]["cleanup"]["stopped"]),
                "Local takeover admission rejected: original CMA Agent may still execute",
            )?;
        } else {
            require(
                local_executable(&row, &self.environment.config),
                "Local result admission rejected: task already started or has a result",
            )?;
        }
        let context = &v["context"];
        require(
            keys(context, &[], &["thread_inputs", "mailbox_history"]),
            "Invalid local execution context",
        )?;
        require(
            context.as_object().into_iter().flatten().all(|(k, v)| {
                v.is_object() && row["data"].get(k).is_none_or(|old| python_eq(v, old))
            }),
            "Local context cannot replace coordinator evidence",
        )?;
        let mut candidate = row.clone();
        for (k, v) in context.as_object().into_iter().flatten() {
            candidate["data"][k] = v.clone();
        }
        crate::results::validate(&v["result"], &candidate, self.environment)?;
        crate::gates::execution(
            &candidate,
            &v["result"],
            self.rows("tasks"),
            self.environment,
        )?;
        require(
            array(&v["result"]["artifacts"])
                .iter()
                .all(|a| a.get("agent_path").is_none()),
            "Local result needs preserved Release artifacts",
        )?;
        let mut presentation =
            crate::shortnote_package::presentation::inputs(s(&row["kind"]), &v["result"])?;
        for a in array(&v["result"]["artifacts"]) {
            let raw = (self.resource)(a)?;
            require(
                a["bytes"].as_u64() == Some(raw.len() as u64) && a["sha256"] == sha256(&raw),
                "Artifact readback failed",
            )?;
            if row["kind"] == "shortnote"
                && v["result"]["outcome"] == "completed"
                && a["name"] == "metadata.json"
                && crate::shortnote_package::uses_legacy_metadata(&v["result"])?
            {
                let metadata = outreach_canon::parse_unique(outreach_canon::decode_utf8(&raw)?)?;
                crate::shortnote_package::reviewed_metadata(&metadata)?;
            }
            if let Some(slot) = presentation.get_mut(s(&a["name"])) {
                *slot = string(String::from_utf8_lossy(&raw));
            }
        }
        if let Some(rules) = self.shortnote_repairs(&row, &v["result"])? {
            rules.check(&v["result"], &presentation)?;
        }
        let mut data = candidate["data"].clone();
        data["result"] = v["result"].clone();
        data["executor"] = string("local-codex");
        data["local_session_id"] = v["session_id"].clone();
        if takeover {
            data["local_takeover"] = true.into();
            data["failed_execution"] = v["failed_execution"].clone();
        }
        let state = crate::shortnote_package::presentation::admit(
            &mut data,
            &presentation,
            &row,
            self.rows("tasks"),
        )?;
        self.update(&row, state, data)?;
        self.control(v)
    }
    pub(crate) fn mathesis(&mut self, v: &Value, key: &[u8]) -> Result<()> {
        envelopes::validate_mathesis(v, key)?;
        let row = self.task(&v["task_id"])?;
        envelopes::mathesis_reviewed(&row)?;
        require(
            v["task_id"] == row["id"]
                && v["result_hash"] == digest(&row["data"]["result"])?
                && v["workflow_hash"] == row["request"]["workflow_hash"]
                && array(&row["data"]["result"]["artifacts"])
                    .iter()
                    .any(|a| python_eq(a, &v["source"])),
            "The delivery package differs from the reviewed task",
        )?;
        crate::gates::note_revisions(&row, self.rows("tasks"), &self.tables, &v["metadata"])?;
        let previous = &row["data"]["mathesis_delivery"];
        if truth(previous) {
            return require(
                python_eq(&previous["envelope"], v),
                "An attempted delivery is immutable; use a new task/version",
            );
        }
        transitions::source_gate(&row["request"], &row["data"]["result"], self.rows("tasks"))?;
        require(
            ["approved", "handoff-ready"].contains(&s(&row["state"])),
            "Mathesis task is not ready for delivery selection",
        )?;
        let mut data = row["data"].clone();
        data["mathesis_delivery"] = object([("phase", string("ready")), ("envelope", v.clone())]);
        self.update(&row, s(&row["state"]), data)
    }
    pub(crate) fn receipt(&mut self, asset: &Value) -> Result<()> {
        let identity = string(input_identity(asset)?);
        let generation = increment(self.generation)?.into();
        if !self
            .rows("input_asset_receipts")
            .iter()
            .any(|r| r["identity"] == identity)
        {
            self.rows_mut("input_asset_receipts")?
                .push(object([("identity", identity), ("generation", generation)]));
        }
        Ok(())
    }
    pub fn ingest(&mut self, assets: &[InputAsset], secret: &[u8]) -> Result<Value> {
        let mut assets: Vec<_> = assets
            .iter()
            .filter(|a| {
                s(&a.metadata["name"]).ends_with(".json")
                    && INPUT_PREFIXES
                        .iter()
                        .any(|p| s(&a.metadata["name"]).starts_with(p))
            })
            .collect();
        let present: BTreeSet<_> = assets
            .iter()
            .map(|a| canonical(&a.metadata["digest"]))
            .collect::<Result<_>>()?;
        let mut rejected = self
            .rows("pipeline_state")
            .iter()
            .find(|r| r["key"] == "ingest_rejected")
            .map(|r| r["payload"].clone())
            .unwrap_or_else(|| object([]));
        let entries = rejected
            .as_object_mut()
            .ok_or_else(|| Error::new("Invalid ingest_rejected: expected an object"))?;
        entries.retain(|sha, _| present.contains(&canonical(&string(sha)).unwrap_or_default()));
        self.rejections(&rejected)?;
        let identities: BTreeSet<_> = assets
            .iter()
            .map(|a| input_identity(&a.metadata))
            .collect::<Result<_>>()?;
        self.rows_mut("input_asset_receipts")?.retain(|r| {
            let identity = s(&r["identity"]);
            identities.contains(identity)
                || outreach_canon::parse(identity).is_ok_and(|asset| {
                    let name = s(&asset[1]);
                    name.starts_with("send-journal-") || name.starts_with("cma-journal-")
                })
        });
        for a in &assets {
            if rejected[s(&a.metadata["digest"])]["attempts"]
                .as_i64()
                .unwrap_or(0)
                >= 3
            {
                self.receipt(&a.metadata)?;
            }
        }
        let known: BTreeSet<_> = self
            .rows("input_asset_receipts")
            .iter()
            .map(|r| s(&r["identity"]).to_owned())
            .collect();
        assets.retain(|a| input_identity(&a.metadata).is_ok_and(|id| !known.contains(&id)));
        assets.sort_by_key(|a| {
            (
                INPUT_PREFIXES
                    .iter()
                    .position(|p| s(&a.metadata["name"]).starts_with(p))
                    .unwrap_or(INPUT_PREFIXES.len()),
                s(&a.metadata["name"]),
            )
        });
        let mut failed = BTreeSet::new();
        let mut errors = Vec::new();
        for a in assets {
            let name = s(&a.metadata["name"]);
            let sha = s(&a.metadata["digest"]);
            if failed.contains(sha) {
                continue;
            }
            let family = INPUT_PREFIXES
                .iter()
                .find(|p| name.starts_with(**p))
                .copied()
                .ok_or_else(|| Error::new("Unknown input family"))?;
            let result: Result<bool> = (|| {
                require(
                    sha == format!("sha256:{}", sha256(&a.raw)),
                    "Queue asset mismatch",
                )?;
                let v = decode_input(&a.raw)?;
                if secret.is_empty()
                    && ![
                        "request-",
                        "prompt-requeue-",
                        "failed-requeue-",
                        "staging-requeue-",
                        "owner-draft-close-",
                        "shortnote-reopen-",
                        "firstcontact-rederive-",
                        "pool-adopt-",
                        "independent-review-reset-",
                        "journal-resolution-",
                        "local-result-",
                    ]
                    .contains(&family)
                {
                    return Ok(false);
                }
                self.apply(family, &v, secret)?;
                Ok(true)
            })();
            match result {
                Ok(true) => self.receipt(&a.metadata)?,
                Ok(false) => {}
                Err(e) => {
                    let mut error = e.to_string().chars().take(300).collect::<String>();
                    if family == "shortnote-reopen-" && crate::shortnote_reopen::retryable(&error) {
                        failed.insert(sha.to_owned());
                    } else if truth(&a.metadata["digest"])
                        && !(family == "owner-draft-close-" && error == CLOSE_UNAVAILABLE)
                    {
                        failed.insert(sha.to_owned());
                        let attempts = increment(rejected[sha]["attempts"].as_i64().unwrap_or(0))?;
                        rejected[sha] =
                            object([("attempts", attempts.into()), ("error", string(&error))]);
                        self.rejections(&rejected)?;
                        if attempts >= 3 {
                            self.receipt(&a.metadata)?;
                        }
                        if attempts == 3 {
                            error.push_str("; giving up after 3 attempts");
                        }
                    }
                    errors.push(object([("asset", string(name)), ("error", string(error))]));
                }
            }
        }
        // Model the forced save's generation locally. An unchanged replay in
        // this same run does not publish another generation; a fresh run does.
        let version = digest(&object([
            ("events", self.rows("task_events").len().into()),
            ("control_events", self.rows("control_events").len().into()),
            (
                "receipts",
                Value::Array(self.rows("input_asset_receipts").to_vec()),
            ),
            (
                "pipeline_state",
                Value::Array(self.rows("pipeline_state").to_vec()),
            ),
        ]))?;
        if self.saved_version.as_deref() != Some(&version) {
            self.generation = increment(self.generation)?;
            self.saved_version = Some(version);
        }
        Ok(Value::Array(errors))
    }
    fn rejections(&mut self, v: &Value) -> Result<()> {
        if truth(v) {
            self.set_state("ingest_rejected", v.clone())
        } else {
            self.rows_mut("pipeline_state")?
                .retain(|r| r["key"] != "ingest_rejected");
            Ok(())
        }
    }
}
pub fn event_summary(data: &Value) -> Value {
    update_summary(data, &Value::Null)
}
fn update_summary(data: &Value, previous_receipt: &Value) -> Value {
    if (keys(data, &["review"], &[]) && data["review"].is_string())
        || (keys(data, &["decision"], &[]) && data["decision"].is_string())
    {
        return data.clone();
    }
    let mut summary = object([]);
    let remote = &data["draft_receipt"]["remote_id"];
    if !s(remote).is_empty()
        && *remote != previous_receipt["remote_id"]
        && owner_drafts::receipt_time(&data["draft_receipt"]).is_null()
    {
        summary["draft_receipt"] = object([("remote_id", remote.clone())]);
    }
    for k in [
        "reason",
        "last_error",
        "operation_id",
        "agent_id",
        "response_id",
        "create_key",
        "command_key",
        "successor",
        "continuation_id",
    ] {
        if let Some(v) = data[k].as_str() {
            summary[k] = string(v.chars().take(300).collect::<String>());
        }
    }
    for k in [
        "repair_attempts",
        "transport_retries",
        "capacity_retries",
        "credit_retries",
    ] {
        if integer(&data[k]) {
            summary[k] = data[k].clone();
        }
    }
    let verdict = if data["review"].is_object() {
        ["PASS", "BOUNCE", "HOLD"]
            .contains(&s(&data["review"]["verdict"]))
            .then_some(&data["review"]["verdict"])
    } else {
        None
    };
    if let Some(v) = verdict.or_else(|| {
        ["PASS", "BOUNCE", "HOLD"]
            .contains(&s(&data["verdict"]))
            .then_some(&data["verdict"])
    }) {
        summary["verdict"] = v.clone();
    }
    summary
}
pub fn message_id(v: &Value) -> Option<String> {
    v.as_str().filter(|s| s.contains('@')).map(|s| {
        let s = s.trim_matches(crate::text::whitespace);
        if s.starts_with('<') {
            s.into()
        } else {
            format!("<{s}>")
        }
    })
}
pub fn newer_reply(new: &Value, old: &Value) -> bool {
    if new["kind"] != old["kind"] || !["reply", "research"].contains(&s(&old["kind"])) {
        return false;
    }
    // Only these correspondence fields participate. Borrow them in the
    // same order as the packet + effective_inputs overlay so each older
    // claimant can be checked without cloning the reviewed thread bodies.
    fn target<'a>(row: &'a Value, key: &str) -> &'a Value {
        row["data"]["thread_inputs"]
            .get(key)
            .or_else(|| row["request"]["inputs"].get(key))
            .unwrap_or_else(|| {
                &fallback(&[
                    &row["data"]["packet_override"],
                    &row["data"]["result"]["packet"],
                ])[key]
            })
    }
    let thread = target(new, "thread_id");
    let latest = target(new, "latest_inbound_message_id");
    let previous = target(old, "latest_inbound_message_id");
    if !truth(thread)
        || !python_eq(thread, target(old, "thread_id"))
        || !truth(latest)
        || !truth(previous)
        || python_eq(latest, previous)
    {
        return false;
    }
    let message_time = |row: &Value, id: &Value, date_field: &str| {
        for m in array(target(new, "thread"))
            .iter()
            .chain(array(target(row, "thread")))
        {
            if python_eq(&m["internetMessageId"], id)
                && !truth(&m["isDraft"])
                && python_eq(&m["conversationId"], thread)
            {
                return crate::gates::instant_micros(&m[date_field]);
            }
        }
        let observation = target(row, "mailbox_observation");
        if python_eq(&observation["message_id"], id) {
            crate::gates::instant_micros(&observation["at"])
        } else {
            None
        }
    };
    let previous_date = if !target(old, "converted_firstcontact").is_null()
        && target(old, "reply_source_direction") == "outgoing"
    {
        "sentDateTime"
    } else {
        "receivedDateTime"
    };
    message_time(new, latest, "receivedDateTime")
        .zip(message_time(old, previous, previous_date))
        .is_some_and(|(a, b)| a > b)
}
fn live_reference(row: &Value, e: &Value) -> bool {
    let d = &row["data"];
    let c = &d["cleanup"];
    let retiring = truth(&c["deleted"])
        || truth(&c["stopped"])
        || ["stopping", "stopped", "deleting", "deleted"].contains(&s(&c["status"]))
        || (truth(&c["agent_id"]) && !truth(&c["errors"]));
    let references = (truth(&e["sandbox_id"])
        && (d["owned_sandbox_id"] == e["sandbox_id"]
            || d["sandbox_id"] == e["sandbox_id"]
            || d["pool_sandbox_id"] == e["sandbox_id"]))
        || (truth(&e["workspace_id"]) && d["workspace_id"] == e["workspace_id"]);
    references
        && ([
            "provisioning",
            "admitting",
            "running",
            "admission-unknown",
            "provision-unknown",
            "credit-wait",
        ]
        .contains(&s(&row["state"]))
            || (truth(&d["agent_id"]) && !retiring))
}
pub fn unstarted(row: &Value) -> bool {
    let mut keys = vec![
        "agent_id",
        "operation_id",
        "response_id",
        "create_body",
        "create_key",
        "command_key",
        "owned_sandbox_id",
        "response_text",
        "result",
        "review",
    ];
    if !["reply", "research"].contains(&s(&row["kind"]))
        || !truth(&row["data"]["execution_restart"])
    {
        keys.push("prompt");
    }
    !keys.iter().any(|k| row["data"].get(k).is_some())
}

/// Only an operator staging retry can reuse a local session without a prompt.
pub(crate) fn local_restart(row: &Value) -> bool {
    let data = &row["data"];
    let restart = &data["execution_restart"];
    if row["state"] != "queued" || !truth(restart) {
        return false;
    }
    if data.get("prompt").is_none() {
        return s(restart).starts_with(STAGING_RESTART_PREFIX) && unstarted(row);
    }
    // Reuse the exact handle set without cloning prompts or execution history.
    // Once prompt is removed, unstarted only checks key presence.
    let mut remaining = object([]);
    for (key, _) in data.as_object().into_iter().flatten() {
        if key != "prompt" {
            remaining[key.as_str()] = Value::Null;
        }
    }
    unstarted(&object([
        ("kind", row["kind"].clone()),
        ("data", remaining),
    ]))
}

fn local_executable(row: &Value, config: &Value) -> bool {
    (matches!(s(&row["state"]), "queued" | "credit-wait") && unstarted(row))
        || crate::sandbox_pool::local_queued(row, config)
}

/// Sort rows by declared primary key and replace time values with their global
/// dense rank. Equal times remain equal; every cross-table ordering is checked.
pub fn logical_dump(mut tables: Value) -> Result<Value> {
    if let Some(rows) = tables["tasks"]["rows"].as_array_mut() {
        for r in rows {
            if let Some(o) = r.as_object_mut() {
                o.shift_remove("_replay_queue_order");
            }
        }
    }
    if let Some(rows) = tables["task_events"]["rows"].as_array_mut() {
        for r in rows {
            if let Some(o) = r.as_object_mut() {
                o.shift_remove("_replay_raw_data");
            }
        }
    }
    let mut times = Vec::<f64>::new();
    fn visit_times(tables: &mut Value, mut visit: impl FnMut(&mut Value)) {
        for (name, table) in tables.as_object_mut().into_iter().flatten() {
            for row in table["rows"].as_array_mut().into_iter().flatten() {
                // Unknown JSON fields named 'at' are opaque data, not clocks.
                for column in ["at", "updated"] {
                    if let Some(v) = row.get_mut(column) {
                        visit(v);
                    }
                }
                if name == "tasks" {
                    for path in ["/data/reviewer_edit/at", "/data/owner_question_opened_at"] {
                        if let Some(v) = row.pointer_mut(path) {
                            visit(v);
                        }
                    }
                }
                if name == "pipeline_state"
                    && ["sandbox_pool", "sandbox_pool_cleanup"].contains(&s(&row["key"]))
                {
                    for entry in row["payload"].as_array_mut().into_iter().flatten() {
                        for path in ["/idle_since", "/rotated", "/readopted/rotated"] {
                            if let Some(v) = entry.pointer_mut(path) {
                                visit(v);
                            }
                        }
                    }
                }
            }
        }
    }
    visit_times(&mut tables, |v| {
        if let Some(n) = v.as_f64() {
            times.push(n);
        }
    });
    times.sort_by(f64::total_cmp);
    times.dedup();
    visit_times(&mut tables, |v| {
        if let Some(n) = v.as_f64() {
            *v = object([("$time_order", times.partition_point(|t| *t < n).into())]);
        }
    });
    for (_, table) in tables.as_object_mut().into_iter().flatten() {
        let pk: Vec<_> = array(&table["primary_key"])
            .iter()
            .map(|v| s(v).to_owned())
            .collect();
        if let Some(rows) = table["rows"].as_array_mut() {
            rows.sort_by(|a, b| {
                for k in &pk {
                    let order = if let (Some(a), Some(b)) = (a[k].as_i64(), b[k].as_i64()) {
                        a.cmp(&b)
                    } else if let (Some(a), Some(b)) = (a[k].as_str(), b[k].as_str()) {
                        a.cmp(b)
                    } else {
                        canonical(&a[k])
                            .unwrap_or_default()
                            .cmp(&canonical(&b[k]).unwrap_or_default())
                    };
                    if !order.is_eq() {
                        return order;
                    }
                }
                canonical(a)
                    .unwrap_or_default()
                    .cmp(&canonical(b).unwrap_or_default())
            });
        }
    }
    Ok(tables)
}

#[cfg(test)]
mod revision_tests {
    use super::*;
    const REDERIVE_KEY: &[u8] = b"synthetic-key";

    #[test]
    fn local_restart_requires_a_prompt_except_for_operator_staging() -> Result<()> {
        let cases = outreach_canon::parse(include_str!("../../../parity/local_restart.json"))?;
        for case in array(&cases) {
            let row = object([
                ("kind", string("shortnote")),
                ("state", string("queued")),
                ("data", case["data"].clone()),
            ]);
            assert_eq!(local_restart(&row), case["expected"], "{row}");
        }
        Ok(())
    }

    #[test]
    fn local_result_accepts_a_prompt_only_restart_once_and_keeps_history() -> Result<()> {
        use outreach_canon::{parse, sign_envelope};
        let env = Environment {
            config: parse(r#"{"sandbox_pool":{"local_kinds":["shortnote"]}}"#)?,
            tables: object([]),
            workflow: &|_| Ok(string("b".repeat(64))),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore()?;
        let mut request = parse(
            r#"{"schema_version":1,"id":"note","kind":"shortnote","owner":"fixture","inputs":{}}"#,
        )?;
        request["source_revision"] = string("a".repeat(40));
        request["workflow_hash"] = string("b".repeat(64));
        replay.add_task(&request)?;
        let fresh = replay.task(&request["id"])?;
        let data = parse(
            r#"{"prompt":"cached","execution_restart":"source-staging-1",
            "execution_history":[{"executor":"local-codex","local_session_id":"prior"}]}"#,
        )?;
        replay.update(&fresh, "queued", data.clone())?;
        let row = replay.task(&request["id"])?;
        assert!(!unstarted(&row));
        assert!(local_executable(&row, &env.config));
        assert!(!local_executable(&row, &object([])));
        for key in ["agent_id", "create_key"] {
            let mut retained = row.clone();
            retained["data"][key] = string("original");
            assert!(!local_executable(&retained, &env.config));
        }
        let mut envelope = parse(
            r#"{"schema_version":1,"task_id":"note","executor":"local-codex",
            "session_id":"retry","context":{},"result":{"schema_version":1,"task_id":"note",
            "outcome":"hold","report":"Synthetic review needed.","artifacts":[],"packet":null}}"#,
        )?;
        envelope["task_revision"] = row["revision"].clone();
        envelope["request_hash"] = row["request_hash"].clone();
        let signed = sign_envelope(&envelope, REDERIVE_KEY)?;
        replay.local_result(&signed, REDERIVE_KEY)?;
        let admitted = replay.task(&row["id"])?;
        assert_eq!(admitted["state"], "held");
        assert_eq!(admitted["data"]["result"], signed["result"]);
        assert_eq!(admitted["data"]["local_session_id"], "retry");
        for key in ["execution_restart", "execution_history"] {
            assert_eq!(admitted["data"][key], data[key]);
        }
        replay.local_result(&signed, REDERIVE_KEY)?;
        assert_eq!(replay.task(&row["id"])?, admitted);
        Ok(())
    }

    fn reopen_envelope(note: &Value) -> Result<Value> {
        reopen_with_reason(note, "Credit the invented lemma.")
    }

    fn reopen_with_reason(note: &Value, reason: &str) -> Result<Value> {
        outreach_canon::sign_envelope(
            &object([
                ("schema_version", 1.into()),
                ("action", string("shortnote-reopen")),
                ("task_id", note["id"].clone()),
                ("revision", note["revision"].clone()),
                ("request_hash", note["request_hash"].clone()),
                ("result_hash", string(digest(&note["data"]["result"])?)),
                ("reason", string(reason)),
            ]),
            REDERIVE_KEY,
        )
    }

    fn reopen_asset(note: &Value) -> Result<InputAsset> {
        let raw = canonical(&reopen_envelope(note)?)?.into_bytes();
        Ok(InputAsset {
            metadata: object([
                ("id", 1.into()),
                ("name", string("shortnote-reopen-invented.json")),
                ("digest", string(format!("sha256:{}", sha256(&raw)))),
            ]),
            raw,
        })
    }

    fn reopen_note() -> Result<Value> {
        let mut note = outreach_canon::parse(
            r#"{"id":"shortnote-invented","kind":"shortnote","state":"handoff-ready","revision":2,
                "request_hash":"invented","request":{"inputs":{}},"data":{
                "review":{"verdict":"PASS"},"result":{"artifacts":[{"name":"note.pdf","role":"note-pdf"}]}}}"#,
        )?;
        note["data"]["result"]["artifacts"][0]["sha256"] = string(sha256(b"invented note"));
        Ok(note)
    }

    #[test]
    fn reopened_artifacts_require_a_current_pass() -> Result<()> {
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore()?;
        let mut note = reopen_note()?;
        let artifact = |name: &str, raw: &[u8]| {
            object([("name", string(name)), ("sha256", string(sha256(raw)))])
        };
        let pdf = artifact("note.pdf", b"invented note");
        let proof = artifact("proof.lean", b"theorem invented : True := trivial");
        let obsolete = artifact("obsolete.pdf", b"obsolete");
        note["data"]["result"]["artifacts"] =
            vec![pdf.clone(), proof.clone(), obsolete.clone()].into();
        replay.rows_mut("tasks")?.push(note.clone());
        replay.apply("shortnote-reopen-", &reopen_envelope(&note)?, REDERIVE_KEY)?;
        for (state, shared, is_revision) in [
            ("handoff-ready", proof.clone(), true),
            ("approved", pdf.clone(), true),
            ("verified", pdf.clone(), false),
        ] {
            let mut successor = reopen_note()?;
            successor["id"] = string("shortnote-invented-later");
            successor["state"] = string(state);
            successor["request"]["workflow_hash"] = string("invented-workflow");
            if is_revision {
                successor["request"]["inputs"]["automation_parent"] = object([
                    ("task_id", note["id"].clone()),
                    ("result_hash", string(digest(&note["data"]["result"])?)),
                    ("purpose", string("revision")),
                ]);
            }
            successor["data"]["result"]["artifacts"] =
                vec![shared.clone(), artifact("new-file", b"revised")].into();
            successor["data"]["review"]["binding"] = object([
                ("task_id", successor["id"].clone()),
                (
                    "workflow_hash",
                    successor["request"]["workflow_hash"].clone(),
                ),
                ("result_hash", string(digest(&successor["data"]["result"])?)),
            ]);
            let packet = |file: &Value| {
                object([(
                    "attachments",
                    vec![object([
                        ("name", file["name"].clone()),
                        ("content_sha256", file["sha256"].clone()),
                    ])]
                    .into(),
                )])
            };
            let states = replay.rows("pipeline_state");
            let mut rows = replay.rows("tasks").to_vec();
            rows.push(successor.clone());
            crate::shortnote_reopen::attachment_gate(&packet(&shared), states, &rows)?;
            assert_eq!(
                crate::shortnote_reopen::attachment_gate(&packet(&obsolete), states, &rows)
                    .unwrap_err()
                    .to_string(),
                crate::shortnote_reopen::MAIL_HOLD
            );
            successor["data"]["result"]["report"] = string("Changed after PASS");
            *rows.last_mut().unwrap() = successor;
            assert_eq!(
                crate::shortnote_reopen::attachment_gate(&packet(&shared), states, &rows)
                    .unwrap_err()
                    .to_string(),
                crate::shortnote_reopen::MAIL_HOLD
            );
        }
        Ok(())
    }

    #[test]
    fn shared_shortnote_reopen_cases() -> Result<()> {
        let cases = outreach_canon::parse(include_str!("../../../parity/shortnote_reopen.json"))?;
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let attachment = outreach_canon::parse(
            r#"{"name":"invented.pdf","content_b64":"aW52ZW50ZWQgbm90ZQ=="}"#,
        )?;
        for case in array(&cases) {
            let name = s(&case["name"]);
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
            replay.restore()?;
            let mut note = reopen_note()?;
            for (key, value) in case["note"].as_object().into_iter().flatten() {
                note["data"][key] = value.clone();
            }
            if case["later_problem"] == true {
                note["request"]["inputs"]["problem_id"] = string("invented-problem");
            }
            replay.rows_mut("tasks")?.push(note.clone());
            if case["later_problem"] == true {
                let mut later = note.clone();
                later["id"] = string("shortnote-invented-later");
                replay.rows_mut("tasks")?.push(later);
            }
            if !case["mathesis_state"].is_null() {
                let mut child = outreach_canon::parse(
                    r#"{"id":"mathesis-invented","kind":"mathesis","revision":2,"request":{
                      "inputs":{"pipeline":{"note_task_id":"shortnote-invented"}}},"data":{}}"#,
                )?;
                child["state"] = case["mathesis_state"].clone();
                if case["mathesis"].is_object() {
                    child["data"] = case["mathesis"].clone();
                }
                replay.rows_mut("tasks")?.push(child);
            }
            let mut mail = outreach_canon::parse(
                r#"{"id":"reply-invented","kind":"reply","revision":2,"request":{"inputs":{}},"data":{}}"#,
            )?;
            if !case["mail_state"].is_null() {
                mail["state"] = case["mail_state"].clone();
                if case["mail"].is_object() {
                    mail["data"] = case["mail"].clone();
                }
                let mut selected = note["data"]["result"]["artifacts"][0].clone();
                selected["release_tag"] = string("outreach-task-shortnote-invented");
                match s(&case["link"]) {
                    "attachment" => {
                        mail["data"]["result"]["packet"]["attachments"] =
                            vec![attachment.clone()].into()
                    }
                    "malformed" => {
                        mail["data"]["result"]["packet"]["attachments"] =
                            vec![object([("content_b64", string("?"))])].into()
                    }
                    "selected_inputs" => {
                        mail["request"]["inputs"]["selected_inputs"] = vec![selected].into()
                    }
                    "thread_inputs" => {
                        mail["data"]["thread_inputs"]["selected_inputs"] = vec![selected].into()
                    }
                    _ => panic!("unexpected link in {name}"),
                }
                replay.rows_mut("tasks")?.push(mail.clone());
            }
            if !case["attempt"].is_null() {
                replay.tables["attempts"]["rows"] = vec![object([
                    ("item", mail["id"].clone()),
                    ("status", case["attempt"].clone()),
                ])]
                .into();
            }
            if !case["item"].is_null() {
                replay.tables["items"]["rows"] = vec![object([
                    ("id", mail["id"].clone()),
                    ("state", case["item"].clone()),
                ])]
                .into();
            }
            if case["barrier"] == true {
                replay.set_state("send-journal-quarantine:invented", object([]))?;
            }
            if case["selection"] == true {
                replay.set_state(
                    "publication-selection:invented",
                    object([
                        (
                            "package_id",
                            note["data"]["result"]["artifacts"][0]["sha256"].clone(),
                        ),
                        ("decisions", object([("doi", string("10.5555/invented"))])),
                    ]),
                )?;
            }
            let reads = std::cell::Cell::new(0);
            let inventory = |_: &BTreeSet<String>| {
                reads.set(reads.get() + 1);
                Ok(false)
            };
            replay.pending_mail_journal = Some(&inventory);
            let before = replay.tables.clone();
            let result = replay.apply("shortnote-reopen-", &reopen_envelope(&note)?, REDERIVE_KEY);
            if let Some(expected) = case["error"].as_str() {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(expected), "{name}: {error}");
                assert_eq!(
                    crate::shortnote_reopen::retryable(&error),
                    case["retryable"] == true,
                    "{name}"
                );
                assert_eq!(replay.tables, before, "{name}");
                continue;
            }
            result.unwrap_or_else(|err| panic!("{name}: {err}"));
            assert_eq!(replay.task(&note["id"])?["state"], "bounced", "{name}");
            if !case["mathesis_after"].is_null() {
                assert_eq!(
                    replay.task(&string("mathesis-invented"))?["state"],
                    case["mathesis_after"],
                    "{name}"
                );
            }
            if !case["mail_after"].is_null() {
                assert_eq!(
                    replay.task(&mail["id"])?["state"],
                    case["mail_after"],
                    "{name}"
                );
                assert_eq!(
                    reads.get(),
                    usize::from(case["link"] != "malformed"),
                    "{name}"
                );
                if case["link"] == "attachment" {
                    let packet = &mail["data"]["result"]["packet"];
                    let error = crate::shortnote_reopen::attachment_gate(
                        packet,
                        replay.rows("pipeline_state"),
                        replay.rows("tasks"),
                    )
                    .unwrap_err()
                    .to_string();
                    assert_eq!(error, crate::shortnote_reopen::MAIL_HOLD, "{name}");
                }
            }
        }
        assert!(crate::shortnote_reopen::reason(&string("\u{1c}\u{1d}\u{1e}\u{1f}")).is_err());
        Ok(())
    }

    #[test]
    fn reopen_journal_hook_retries_until_reconciled() -> Result<()> {
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let note = reopen_note()?;
        let asset = reopen_asset(&note)?;
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
        replay.restore()?;
        replay.rows_mut("tasks")?.push(note.clone());
        replay.rows_mut("tasks")?.push(outreach_canon::parse(
            r#"{"id":"reply-invented","kind":"reply","state":"queued","revision":1,
                "request":{"inputs":{"selected_inputs":[{"release_tag":"outreach-task-shortnote-invented"}]}},
                "data":{}}"#,
        )?);
        let failing = |_: &BTreeSet<String>| Err(Error::new("invented read failure"));
        let waiting = |_: &BTreeSet<String>| Ok(true);
        for (hook, expected) in [
            (None, crate::shortnote_reopen::JOURNAL_UNAVAILABLE),
            (
                Some(&failing as &PendingMailJournal<'_>),
                crate::shortnote_reopen::JOURNAL_UNAVAILABLE,
            ),
            (Some(&waiting), crate::shortnote_reopen::JOURNAL_PENDING),
        ] {
            replay.pending_mail_journal = hook;
            for _ in 0..3 {
                let errors = replay.ingest(std::slice::from_ref(&asset), REDERIVE_KEY)?;
                assert_eq!(array(&errors).len(), 1);
                assert_eq!(errors[0]["error"], expected);
                assert!(replay.state_ref("ingest_rejected").is_null());
                assert!(replay.rows("input_asset_receipts").is_empty());
                assert_eq!(replay.task(&note["id"])?["state"], "handoff-ready");
            }
        }
        replay.pending_mail_journal = Some(&|_| Ok(false));
        assert!(array(&replay.ingest(&[asset], REDERIVE_KEY)?).is_empty());
        assert_eq!(replay.task(&note["id"])?["state"], "bounced");
        Ok(())
    }

    #[test]
    fn reopen_release_hook_checks_artifact_and_checkpoint_revisions() -> Result<()> {
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let metadata = br#"{"id":"invented","revision":2}"#;
        let note_release = std::cell::RefCell::new(Value::Null);
        let read = |tag: &str| {
            assert_eq!(tag, "short-note-invented");
            Ok(note_release.borrow().clone())
        };
        let failing = |_: &str| Err(Error::new("invented read failure"));
        for source in ["artifact", "shortnote", "mathesis"] {
            let mut note = reopen_note()?;
            let checkpoint = outreach_canon::parse(
                r#"{"note_id":"invented","revision":2,"phase":"preparing"}"#,
            )?;
            let resource = |_: &Value| Ok(metadata.to_vec());
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &resource);
            replay.restore()?;
            if source == "artifact" {
                note["data"]["result"]["artifacts"][0] = object([
                    ("name", string("note-v2.json")),
                    ("bytes", metadata.len().into()),
                    ("sha256", string(sha256(metadata))),
                ]);
            } else if source == "shortnote" {
                note["data"]["publication_loop"] = checkpoint.clone();
            }
            replay.rows_mut("tasks")?.push(note.clone());
            if source == "mathesis" {
                let mut child = outreach_canon::parse(
                    r#"{"id":"mathesis-invented","kind":"mathesis","state":"handoff-ready",
                    "revision":2,"request":{"inputs":{"pipeline":{"note_task_id":"shortnote-invented"}}},
                    "data":{"cleanup":{"deleted":true}}}"#,
                )?;
                child["data"]["publication_loop"] = checkpoint;
                child["data"]["publication_loop"]["phase"] = string("pending");
                replay.rows_mut("tasks")?.push(child);
            }
            let asset = reopen_asset(&note)?;
            for (hook, expected) in [
                (None, "Short-note release inventory is unavailable"),
                (
                    Some(&failing as &NoteReleaseRead<'_>),
                    crate::shortnote_reopen::PUBLICATION_UNAVAILABLE,
                ),
            ] {
                replay.note_release = hook;
                for _ in 0..3 {
                    let errors = replay.ingest(std::slice::from_ref(&asset), REDERIVE_KEY)?;
                    assert_eq!(errors[0]["error"], expected, "{source}");
                    assert!(replay.state_ref("ingest_rejected").is_null());
                    assert!(replay.rows("input_asset_receipts").is_empty());
                }
            }
            replay.note_release = Some(&read);
            let draft = outreach_canon::parse(
                r#"{"schema_version":"short-note-state.v1","id":"invented",
                    "versions":{"2":{"record_id":77}}}"#,
            )?;
            *note_release.borrow_mut() = object([
                ("body", string(canonical(&draft)?)),
                ("assets", Value::Array(vec![])),
            ]);
            let envelope = reopen_envelope(&note)?;
            let before = replay.tables.clone();
            let error = replay
                .apply("shortnote-reopen-", &envelope, REDERIVE_KEY)
                .unwrap_err();
            assert!(
                error.to_string().contains("public record or DOI"),
                "{source}: {error}"
            );
            assert_eq!(replay.tables, before);
            let request = b"{\n  \"action\": \"publish\",\n  \"id\": \"invented\",\n  \"revision\": 2,\n  \"schema_version\": \"short-note-request.v1\"\n}\n";
            *note_release.borrow_mut() = object([
                (
                    "body",
                    string("Versioned short-note artifacts and publication receipts."),
                ),
                (
                    "assets",
                    vec![object([(
                        "name",
                        string(format!("request-{}.json", &sha256(request)[..24])),
                    )])]
                    .into(),
                ),
            ]);
            let error = replay
                .apply("shortnote-reopen-", &envelope, REDERIVE_KEY)
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("publication has already been queued"),
                "{source}: {error}"
            );
            assert_eq!(replay.tables, before);
            *note_release.borrow_mut() = Value::Null;
            assert!(
                array(&replay.ingest(&[asset], REDERIVE_KEY)?).is_empty(),
                "{source}"
            );
            assert_eq!(replay.task(&note["id"])?["state"], "bounced");
        }
        Ok(())
    }

    #[test]
    fn journal_receipt_survives_ingest_for_reopen() -> Result<()> {
        use outreach_canon::{SerializeOptions, dumps, parse, sign_envelope};
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let mut tables = parse(
            r#"{"tasks":{"rows":[
            {"id":"shortnote-invented","kind":"shortnote","state":"handoff-ready","revision":4,
             "request_hash":"invented-request","request":{"inputs":{}},
             "data":{"result":{"outcome":"completed"},"review":{"verdict":"PASS"}}},
            {"id":"reply-invented","kind":"reply","state":"awaiting-mailbox","revision":2,
             "request":{"kind":"reply","inputs":{"note_sources":[]}},"data":{}}
        ]}}"#,
        )?;
        let rows = tables["tasks"]["rows"].as_array_mut().unwrap();
        let hash = digest(&rows[0]["data"]["result"])?;
        rows[1]["request"]["inputs"]["note_sources"] = Value::Array(vec![object([
            ("task_id", string("shortnote-invented")),
            ("result_hash", string(&hash)),
        ])]);
        let envelope = sign_envelope(
            &object([
                ("schema_version", 1.into()),
                ("action", string("shortnote-reopen")),
                ("task_id", string("shortnote-invented")),
                ("revision", 4.into()),
                ("request_hash", string("invented-request")),
                ("result_hash", string(&hash)),
                ("reason", string("Credit the invented lemma.")),
            ]),
            REDERIVE_KEY,
        )?;
        // A send journal already checkpointed (receipted) by delivery.
        let journal = object([
            ("id", 77.into()),
            ("name", string("send-journal-invented.json")),
            ("digest", string(format!("sha256:{}", "a".repeat(64)))),
        ]);
        let journal_id = input_identity(&journal)?;
        let seen_ids = std::cell::RefCell::new(Vec::<bool>::new());
        let check = |known: &BTreeSet<String>| {
            seen_ids.borrow_mut().push(known.contains(&journal_id));
            Ok(!known.contains(&journal_id))
        };
        let resource = |_: &Value| Ok(vec![]);
        let raw = dumps(&envelope, SerializeOptions::default())?.into_bytes();
        let asset = InputAsset {
            metadata: object([
                ("id", 5.into()),
                ("name", string("shortnote-reopen-probe.json")),
                ("digest", string(format!("sha256:{}", sha256(&raw)))),
            ]),
            raw,
        };
        let mut replay = Replay::new(tables, 0, 1.0, &env, &resource);
        replay.restore()?;
        replay.pending_mail_journal = Some(&check);
        replay.rows_mut("input_asset_receipts")?.push(object([
            ("identity", string(&journal_id)),
            ("generation", 1.into()),
        ]));
        let mut cma = journal.clone();
        cma["name"] = string("cma-journal-invented.json");
        replay.receipt(&cma)?;
        let errors = replay.ingest(&[asset], REDERIVE_KEY)?;
        assert!(array(&errors).is_empty(), "{errors}");
        assert_eq!(*seen_ids.borrow(), vec![true]);
        assert_eq!(replay.rows("tasks")[0]["state"], "bounced");
        assert!(
            replay
                .rows("input_asset_receipts")
                .iter()
                .any(|row| { row["identity"] == input_identity(&cma).unwrap() })
        );
        Ok(())
    }

    #[test]
    fn operator_reopens_exact_note_and_replays_atomically() -> Result<()> {
        use outreach_canon::{parse, sign_envelope};
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let mut tables = parse(
            r#"{"tasks":{"rows":[
            {"id":"shortnote-invented","kind":"shortnote","state":"handoff-ready","revision":4,
             "request_hash":"invented-request","request":{"inputs":{}},
             "data":{"result":{"outcome":"completed"},"review":{"verdict":"PASS"}}},
            {"id":"mathesis-invented","kind":"mathesis","state":"queued","revision":2,
             "request":{"inputs":{"pipeline":{"note_task_id":"shortnote-invented"}}},"data":{}},
            {"id":"reply-invented","kind":"reply","state":"awaiting-mailbox","revision":2,
             "request":{"kind":"reply","inputs":{"note_sources":[]}},"data":{}}
        ]}}"#,
        )?;
        let rows = tables["tasks"]["rows"].as_array_mut().unwrap();
        let hash = digest(&rows[0]["data"]["result"])?;
        rows[2]["request"]["inputs"]["note_sources"] = Value::Array(vec![object([
            ("task_id", string("shortnote-invented")),
            ("result_hash", string(&hash)),
        ])]);
        let envelope = sign_envelope(
            &object([
                ("schema_version", 1.into()),
                ("action", string("shortnote-reopen")),
                ("task_id", string("shortnote-invented")),
                ("revision", 4.into()),
                ("request_hash", string("invented-request")),
                ("result_hash", string(&hash)),
                ("reason", string("Credit the invented lemma.")),
            ]),
            REDERIVE_KEY,
        )?;

        let mut refused = tables.clone();
        refused["tasks"]["rows"].as_array_mut().unwrap()[2]["data"]["sent_receipt"] =
            object([("remote_id", string("invented-sent"))]);
        let resource = |_: &Value| Ok(vec![]);
        let mut replay = Replay::new(refused, 0, 1.0, &env, &resource);
        replay.restore()?;
        let before = replay.tables.clone();
        let err = replay
            .apply("shortnote-reopen-", &envelope, REDERIVE_KEY)
            .unwrap_err();
        assert!(err.to_string().contains("Mail already sent"));
        assert_eq!(replay.tables, before);

        let mut replay = Replay::new(tables, 0, 1.0, &env, &resource);
        replay.restore()?;
        replay.pending_mail_journal = Some(&|_| Ok(false));
        replay.apply("shortnote-reopen-", &envelope, REDERIVE_KEY)?;
        let rows = replay.rows("tasks");
        assert_eq!(rows[0]["state"], "bounced");
        assert_eq!(
            rows[0]["data"]["review"]["operator_reopen"],
            digest(&envelope)?
        );
        assert_eq!(rows[1]["state"], "superseded");
        assert_eq!(rows[1]["data"]["reason"], envelope["reason"]);
        assert!(
            transitions::source_gate(&rows[2]["request"], &Value::Null, rows)
                .unwrap_err()
                .to_string()
                .contains("exact PASS")
        );
        let before = replay.tables.clone();
        replay.apply("shortnote-reopen-", &envelope, REDERIVE_KEY)?;
        assert_eq!(replay.tables, before);
        Ok(())
    }

    fn bounced_note(count: u8) -> Result<Value> {
        let mut note = reopen_note()?;
        note["state"] = string("bounced");
        note["request"]["inputs"]["review_revisions"] = count.into();
        note["data"]["review"] = object([
            ("verdict", string("BOUNCE")),
            ("reviewer", string("local-claude-loop")),
            ("reason", string("1. Correct the attribution.")),
        ]);
        note["data"]["result"]["artifacts"][0]["name"] = string("metadata.json");
        Ok(note)
    }

    fn reopen_preview(note: &Value, reason: &str) -> Result<Value> {
        shortnote_reopen::request(&object([
            ("operation", string("plan")),
            ("row", note.clone()),
            ("max_revisions", 3.into()),
            ("key", string(std::str::from_utf8(REDERIVE_KEY).unwrap())),
            ("envelope", reopen_with_reason(note, reason)?),
        ]))
    }

    #[test]
    fn mid_line_references_are_refused_without_rewriting_old_feedback() -> Result<()> {
        let note = bounced_note(3)?;
        let error = "Short-note reopen list numbers must start a line. Move each item to a new line \
                     or rephrase mid-line references, e.g. 'Lemma 4, its proof'.";
        for reason in [
            "Correct Lemma 4. Its proof omits a case. See item 1. above.",
            "1. Check the abstract.\n2. See item 1. above.",
            "See Lemma ٤.\tCheck its proof.",
            "1. 2. Adjacent items.",
        ] {
            assert_eq!(
                shortnote_reopen::reason(&string(reason))
                    .unwrap_err()
                    .to_string(),
                error
            );
            assert_eq!(
                reopen_preview(&note, reason).unwrap_err().to_string(),
                error
            );
        }
        let reason = "8. Correct Lemma 4. Its proof omits a case.";
        let envelope = reopen_with_reason(&note, reason)?;
        let replay = shortnote_reopen::request(&object([
            ("operation", string("plan")),
            ("key", string(std::str::from_utf8(REDERIVE_KEY).unwrap())),
            ("seen", true.into()),
            ("envelope", envelope.clone()),
        ]))?;
        assert_eq!(replay["replay"], true);
        let mut old = note["data"]["review"].clone();
        old["operator_reopen"] = string(digest(&envelope)?);
        old["operator_reason"] = string(reason);
        assert_eq!(
            shortnote_reopen::feedback(&old)["reason"],
            "Operator request\n2. Correct Lemma 4. Its proof omits a case.\n\nReview\n1. Correct the attribution."
        );
        Ok(())
    }

    #[test]
    fn exhausted_bounce_reopens_for_one_revision_and_stops_on_the_next_bounce() -> Result<()> {
        let env = Environment {
            config: object([("automation", object([("max_revisions", 3.into())]))]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| {
            panic!("An unapproved note needs no publication download")
        });
        replay.restore()?;
        let note = bounced_note(3)?;
        replay.rows_mut("tasks")?.push(note.clone());
        let schedule = |rows: &[Value]| automation::plan(rows, &[], &[], 3, false);
        assert!(schedule(replay.rows("tasks"))?.order.is_empty());

        let envelope = reopen_envelope(&note)?;
        replay.apply("shortnote-reopen-", &envelope, REDERIVE_KEY)?;
        let parent = replay.task(&note["id"])?;
        let review = &parent["data"]["review"];
        assert_eq!(parent["state"], "bounced");
        assert_eq!(parent["revision"], 3);
        assert_eq!(review["verdict"], "BOUNCE");
        assert_eq!(review["reason"], note["data"]["review"]["reason"]);
        assert_eq!(review["reviewer"], note["data"]["review"]["reviewer"]);
        assert_eq!(review["operator_reopen"], digest(&envelope)?);
        assert_eq!(review["operator_reason"], envelope["reason"]);
        assert!(replay.rows("pipeline_state").is_empty());
        let before = replay.tables.clone();
        replay.apply("shortnote-reopen-", &envelope, REDERIVE_KEY)?;
        assert_eq!(replay.tables, before);
        assert_eq!(schedule(replay.rows("tasks"))?.order, [s(&note["id"])]);
        assert_eq!(
            automation::branch(&parent, &[], 3),
            Some(automation::Branch::Revision)
        );

        // The managed coordinator registers the single candidate with this
        // parent link. Exercise the actual request, parent and review gates.
        let link = object([
            ("task_id", note["id"].clone()),
            ("result_hash", envelope["result_hash"].clone()),
            ("purpose", string("revision")),
        ]);
        let feedback = shortnote_reopen::feedback(review);
        assert_eq!(
            feedback["reason"],
            "Operator request\n2. Credit the invented lemma.\n\nReview\n1. Correct the attribution."
        );
        assert!(feedback.get("operator_reason").is_none());
        let request = envelopes::build_request(
            "shortnote",
            &object([
                ("parent", link.clone()),
                ("review", review.clone()),
                ("decision", Value::Null),
            ]),
            "invented-owner",
            object([
                ("automation_parent", link),
                ("review_revisions", 4.into()),
                ("review_feedback", feedback),
                ("previous_result", note["data"]["result"].clone()),
            ]),
            &object([
                ("source_revision", string("a".repeat(40))),
                ("workflow_hash", string("b".repeat(64))),
            ]),
        )?;
        replay.add_task(&request)?;
        let mut data = parent["data"].clone();
        data["continuation_id"] = request["id"].clone();
        replay.update(&parent, "revising", data)?;
        gates::parent(&request, replay.rows("tasks"), &env)?;
        assert!(schedule(replay.rows("tasks"))?.order.is_empty());
        let child = replay.task(&request["id"])?;
        replay.update(
            &child,
            "awaiting-review",
            object([("result", object([("task_id", child["id"].clone())]))]),
        )?;
        let child = replay.task(&request["id"])?;
        let bounce = outreach_canon::sign_envelope(
            &object([
                (
                    "binding",
                    transitions::review_binding(&child, &replay.context())?,
                ),
                ("reviewer", string("local-claude-loop")),
                ("verdict", string("BOUNCE")),
                ("reason", string("Correct the cross-reference.")),
                ("evidence_ref", string("invented:review")),
            ]),
            REDERIVE_KEY,
        )?;
        replay.apply("review-", &bounce, REDERIVE_KEY)?;
        let stopped = replay.task(&request["id"])?;
        assert_eq!(stopped["state"], "bounced");
        assert_eq!(stopped["data"]["review"], bounce);
        replay.apply("shortnote-reopen-", &envelope, REDERIVE_KEY)?;
        assert_eq!(replay.rows("tasks").len(), 2);
        assert!(schedule(replay.rows("tasks"))?.order.is_empty());
        replay.apply(
            "shortnote-reopen-",
            &reopen_envelope(&stopped)?,
            REDERIVE_KEY,
        )?;
        assert_eq!(schedule(replay.rows("tasks"))?.order, [s(&request["id"])]);
        Ok(())
    }

    #[test]
    fn operator_feedback_requires_separate_self_audit_entries() -> Result<()> {
        let cases = outreach_canon::parse(include_str!(
            "../../../parity/shortnote_reopen_feedback.json"
        ))?;
        let env = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let mut note = bounced_note(3)?;
        for case in array(&cases) {
            note["data"]["review"]["reason"] = case["review"].clone();
            let operator = s(&case["operator"]);
            if let Some(error) = case["error"].as_str() {
                assert_eq!(
                    reopen_preview(&note, operator).unwrap_err().to_string(),
                    error
                );
                let envelope = reopen_with_reason(&note, operator)?;
                let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| Ok(vec![]));
                replay.restore()?;
                replay.control(&envelope)?;
                let before = replay.tables.clone();
                replay.apply("shortnote-reopen-", &envelope, REDERIVE_KEY)?;
                assert_eq!(replay.tables, before);
                continue;
            }
            let plan = reopen_preview(&note, operator)?;
            assert_eq!(plan["writer_reason"], case["expected"]);
            assert_eq!(plan["review"]["operator_reason"], case["operator"]);
            let feedback = shortnote_reopen::feedback(&plan["review"]);
            assert_eq!(feedback["reason"], plan["writer_reason"]);
            assert!(feedback.get("operator_reason").is_none());
            let mut work = outreach_canon::parse(
                r#"{"reviews":[{"request":{"kind":"shortnote","inputs":{}},"result":{"self_audit":[]}}]}"#,
            )?;
            work["reviews"][0]["request"]["inputs"]["review_feedback"] = feedback;
            let review_items = array(&case["review_items"]);
            let operator_items = array(&case["operator_items"]);
            let total = review_items.len() + operator_items.len();
            for resolved in review_items.len()..=total {
                let audits = review_items
                    .iter()
                    .chain(operator_items)
                    .take(resolved)
                    .map(|number| {
                        object([
                            ("check", string(format!("feedback {}", s(number)))),
                            ("status", string("pass")),
                            ("note", string("note.tex:12")),
                        ])
                    })
                    .collect();
                work["reviews"][0]["result"]["self_audit"] = Value::Array(audits);
                let digest = review_digest(&work, &env)?;
                let item = &digest["items"][0];
                assert_eq!(item["feedback"], format!("feedback {resolved}/{total}"));
                let remaining = total - resolved;
                if remaining > 0 {
                    assert_eq!(
                        item["risk_flags"][0],
                        format!("feedback unresolved: {remaining}/{total}")
                    );
                } else {
                    assert!(array(&item["risk_flags"]).is_empty());
                }
            }
        }
        Ok(())
    }

    fn assert_reopen_refused(
        replay: &mut Replay<'_>,
        envelope: &Value,
        case: &str,
        expected: &str,
    ) {
        let before = replay.tables.clone();
        let err = replay
            .apply("shortnote-reopen-", envelope, REDERIVE_KEY)
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{case}: {err}");
        assert_eq!(replay.tables, before, "{case}");
    }

    #[test]
    fn bounced_reopen_requires_an_explicit_limit() -> Result<()> {
        let note = bounced_note(3)?;
        let envelope = reopen_envelope(&note)?;
        for (config, error) in [
            (object([]), "automation.max_revisions"),
            (
                object([("automation", object([]))]),
                "automation.max_revisions",
            ),
            (
                object([("automation", object([("max_revisions", Value::Null)]))]),
                "automation.max_revisions",
            ),
            (
                object([("automation", object([("max_revisions", 0.into())]))]),
                "Bound review revisions",
            ),
        ] {
            let env = Environment {
                config,
                tables: object([]),
                workflow: &|_| Ok(Value::Null),
            };
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| unreachable!());
            replay.restore()?;
            replay.rows_mut("tasks")?.push(note.clone());
            assert_reopen_refused(&mut replay, &envelope, "configured limit", error);
        }
        let mut probe = object([("operation", string("target")), ("row", note)]);
        let error = shortnote_reopen::request(&probe).unwrap_err();
        assert!(error.to_string().contains("automation.max_revisions"));
        probe["row"] = reopen_note()?;
        shortnote_reopen::request(&probe)?;
        Ok(())
    }

    #[test]
    fn bounced_reopen_checks_the_configured_limit_continuation_and_binding() -> Result<()> {
        let env = Environment {
            config: object([("automation", object([("max_revisions", 2.into())]))]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| unreachable!());
        replay.restore()?;
        let note = bounced_note(2)?;
        let envelope = reopen_envelope(&note)?;
        for (path, value, error) in [
            (
                "/request/inputs/review_revisions",
                1.into(),
                "not exhausted",
            ),
            ("/kind", string("research"), "short note"),
            ("/revision", 5.into(), "request, revision or result changed"),
            (
                "/data/result",
                object([]),
                "request, revision or result changed",
            ),
            ("/data/review/verdict", string("PASS"), "BOUNCE"),
        ] {
            let mut changed = note.clone();
            *changed.pointer_mut(path).unwrap() = value;
            *replay.rows_mut("tasks")? = vec![changed];
            assert_reopen_refused(&mut replay, &envelope, path, error);
        }
        for (field, value, error) in [
            ("continuation_id", string("shortnote-later"), "continuation"),
            ("successor", string("shortnote-later"), "no longer the head"),
            ("doi", string("10.5555/invented"), "public record or DOI"),
            (
                "publication_loop",
                object([("phase", string("pending"))]),
                "Mathesis or publication evidence",
            ),
            (
                "mathesis_delivery",
                object([("phase", string("ready"))]),
                "Mathesis or publication evidence",
            ),
            (
                "note_chain",
                object([("phase", string("pending"))]),
                "Mathesis delivery has already started",
            ),
            (
                "draft_intent",
                object([("key", string("invented"))]),
                "mail delivery evidence",
            ),
            (
                "draft_receipt",
                object([("remote_id", string("invented"))]),
                "mail delivery evidence",
            ),
            (
                "draft_revision_intent",
                object([("key", string("invented"))]),
                "mail delivery evidence",
            ),
            (
                "sent_receipt",
                object([("remote_id", string("invented"))]),
                "mail delivery evidence",
            ),
        ] {
            let mut changed = note.clone();
            changed["data"][field] = value;
            *replay.rows_mut("tasks")? = vec![changed];
            assert_reopen_refused(&mut replay, &envelope, field, error);
        }
        *replay.rows_mut("tasks")? = vec![note.clone()];
        let key = "publication-selection:invented";
        let package_id = note["data"]["result"]["artifacts"][0]["sha256"].clone();
        replay.set_state(
            key,
            object([("package_id", package_id), ("decisions", object([]))]),
        )?;
        assert_reopen_refused(&mut replay, &envelope, key, "publication selection");
        replay.clear_state(key)?;
        replay.apply("shortnote-reopen-", &envelope, REDERIVE_KEY)?;
        let reopened = replay.task(&note["id"])?;
        assert_reopen_refused(
            &mut replay,
            &reopen_envelope(&reopened)?,
            "second control",
            "already reopened",
        );
        Ok(())
    }

    #[test]
    fn bounced_reopen_refuses_downstream_evidence_without_changing_it() -> Result<()> {
        let env = Environment {
            config: object([("automation", object([("max_revisions", 3.into())]))]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let note = bounced_note(3)?;
        let envelope = reopen_envelope(&note)?;
        let id = &note["id"];
        for (table, row) in [
            (
                "attempts",
                object([("item", id.clone()), ("status", string("not-sent"))]),
            ),
            (
                "items",
                object([("id", id.clone()), ("state", string("sending"))]),
            ),
        ] {
            let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| unreachable!());
            replay.restore()?;
            replay.rows_mut("tasks")?.push(note.clone());
            replay.tables[table]["rows"] = vec![row].into();
            assert_reopen_refused(&mut replay, &envelope, table, "mail delivery evidence");
        }
        let mut replay = Replay::new(object([]), 0, 1.0, &env, &|_| unreachable!());
        replay.restore()?;
        replay.rows_mut("tasks")?.push(note.clone());
        for key in [
            "send-journal-quarantine:invented",
            "send-journal-resolved:invented",
        ] {
            replay.set_state(
                key,
                object([
                    ("task_id", id.clone()),
                    (
                        "asset",
                        object([("name", string("send-journal-invented.json"))]),
                    ),
                ]),
            )?;
            assert_reopen_refused(&mut replay, &envelope, key, "mail delivery evidence");
            replay.clear_state(key)?;
        }
        for (kind, error) in [
            ("shortnote", "no longer the head"),
            ("mathesis", "linked Mathesis task"),
            ("firstcontact", "linked mail"),
            ("reply", "linked mail"),
        ] {
            let mut child = outreach_canon::parse(
                r#"{"id":"invented-later","state":"queued","request":{"inputs":{}},"data":{}}"#,
            )?;
            child["kind"] = string(kind);
            let link = object([
                ("task_id", id.clone()),
                ("result_hash", envelope["result_hash"].clone()),
            ]);
            match kind {
                "shortnote" => {
                    child["request"]["inputs"]["automation_parent"] = link;
                    child["request"]["inputs"]["automation_parent"]["purpose"] = string("revision");
                }
                "mathesis" => child["request"]["inputs"]["pipeline"]["note_task_id"] = id.clone(),
                "firstcontact" => child["request"]["inputs"]["note_sources"] = vec![link].into(),
                "reply" => {
                    child["data"]["result"]["packet"]["attachments"] = outreach_canon::parse(
                        r#"[{"name":"invented.pdf","content_b64":"aW52ZW50ZWQgbm90ZQ=="}]"#,
                    )?;
                }
                _ => unreachable!(),
            }
            *replay.rows_mut("tasks")? = vec![note.clone(), child];
            assert_reopen_refused(&mut replay, &envelope, kind, error);
        }
        Ok(())
    }

    fn rederive_fixture() -> Result<(Environment<'static>, Value, Value)> {
        use outreach_canon::{parse, sign_envelope};
        let environment = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let tables = parse(
            r#"{"tasks":{"rows":[{"id":"group","kind":"firstcontact","state":"held","revision":2,
            "request_hash":"synthetic","request":{"inputs":{"pipeline":{"recipient_group":"posing-authors"}}},
            "data":{"reason":"Old address"}}]}}"#,
        )?;
        let envelope = sign_envelope(
            &parse(
                r#"{"schema_version":1,"action":"firstcontact-rederive","task_id":"group",
                "request_hash":"synthetic","revision":2,"reason":"Registry correction"}"#,
            )?,
            REDERIVE_KEY,
        )?;
        Ok((environment, tables, envelope))
    }

    fn assert_journal_refusal(key: &str, payload: &str) -> Result<()> {
        let (environment, tables, envelope) = rederive_fixture()?;
        let mut replay = Replay::new(tables, 0, 1.0, &environment, &|_| Ok(vec![]));
        replay.restore()?;
        replay.set_state(key, outreach_canon::parse(payload)?)?;
        let before = replay.tables.clone();
        let error = replay
            .apply("firstcontact-rederive-", &envelope, REDERIVE_KEY)
            .unwrap_err();
        assert!(error.to_string().contains("mailbox"));
        assert_eq!(replay.tables, before);
        Ok(())
    }

    #[test]
    fn firstcontact_rederive_refuses_quarantine_without_attempts() -> Result<()> {
        assert_journal_refusal(
            "send-journal-quarantine:synthetic",
            r#"{"task_id":"group","validated":true}"#,
        )
    }

    #[test]
    fn firstcontact_rederive_refuses_unidentified_quarantine() -> Result<()> {
        assert_journal_refusal(
            "send-journal-quarantine:synthetic",
            r#"{"task_id":null,"validated":false}"#,
        )
    }

    #[test]
    fn firstcontact_rederive_refuses_v1_retirement_without_task_marker() -> Result<()> {
        assert_journal_refusal(
            "send-journal-resolved:synthetic",
            r#"{"task_id":"group","validated":true,"resolution":"retired"}"#,
        )
    }

    #[test]
    fn firstcontact_rederive_refuses_v2_retirement_without_task_marker() -> Result<()> {
        assert_journal_refusal(
            "send-journal-resolved:synthetic",
            r#"{"task_id":null,"validated":false,"resolution":"retired",
                "retired_task_ids":["other","group"]}"#,
        )
    }

    #[test]
    fn firstcontact_rederive_allows_replayed_journal_for_another_task() -> Result<()> {
        let (environment, tables, envelope) = rederive_fixture()?;
        let mut replay = Replay::new(tables, 0, 1.0, &environment, &|_| Ok(vec![]));
        replay.restore()?;
        replay.set_state(
            "send-journal-resolved:other",
            outreach_canon::parse(
                r#"{"task_id":"other","validated":true,"resolution":"replayed"}"#,
            )?,
        )?;
        replay.apply("firstcontact-rederive-", &envelope, REDERIVE_KEY)?;
        assert_eq!(replay.rows("tasks")[0]["state"], "superseded");
        Ok(())
    }

    #[test]
    fn firstcontact_rederive_allows_replayed_target_and_unrelated_quarantine() -> Result<()> {
        let (environment, tables, envelope) = rederive_fixture()?;
        let mut replay = Replay::new(tables, 0, 1.0, &environment, &|_| Ok(vec![]));
        replay.restore()?;
        replay.set_state(
            "send-journal-resolved:synthetic",
            outreach_canon::parse(
                r#"{"task_id":"group","validated":true,"resolution":"replayed"}"#,
            )?,
        )?;
        replay.set_state(
            "send-journal-quarantine:other",
            outreach_canon::parse(r#"{"task_id":"other","validated":true}"#)?,
        )?;
        replay.apply("firstcontact-rederive-", &envelope, REDERIVE_KEY)?;
        assert_eq!(replay.rows("tasks")[0]["state"], "superseded");
        Ok(())
    }

    #[test]
    fn firstcontact_rederive_refuses_attempts_and_replays_once() -> Result<()> {
        let (environment, mut tables, envelope) = rederive_fixture()?;
        tables["attempts"] =
            outreach_canon::parse(r#"{"rows":[{"item":"group","status":"sending"}]}"#)?;
        let key = REDERIVE_KEY;
        let mut replay = Replay::new(tables, 0, 1.0, &environment, &|_| Ok(vec![]));
        replay.restore()?;
        let before = replay.tables.clone();
        let family = "firstcontact-rederive-";
        let error = replay.apply(family, &envelope, key).unwrap_err();
        assert!(error.to_string().contains("mailbox"));
        assert_eq!(replay.tables, before);

        replay.rows_mut("attempts")?[0]["item"] = string("other");
        replay.apply(family, &envelope, key)?;
        let row = &replay.rows("tasks")[0];
        assert_eq!(row["state"], "superseded");
        assert_eq!(row["revision"], 3);
        assert_eq!(row["data"]["reason"], "Old address");
        assert_eq!(row["data"]["rederive_reason"], "Registry correction");
        assert_eq!(replay.rows("control_events").len(), 1);
        let applied = replay.tables.clone();
        replay.apply(family, &envelope, key)?;
        assert_eq!(replay.tables, applied);
        Ok(())
    }

    #[test]
    fn superseded_conversion_records_each_predecessor_and_replans() -> Result<()> {
        use outreach_canon::parse;
        let mut fixture = parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        let tables = parse(
            r#"{
            "tasks":{"rows":[
                {"id":"invented-held","kind":"firstcontact","state":"superseded","revision":2,
                 "data":{"successor":"invented-converted","reason":"paper-author-already-contacted"}},
                {"id":"invented-duplicate","kind":"firstcontact","state":"superseded","revision":2,
                 "data":{"successor":"invented-converted","reason":"paper-author-already-contacted"}},
                {"id":"invented-converted","kind":"reply","state":"owner-draft","revision":2,
                 "data":{"thread_inputs":{"thread_id":"invented-thread","latest_inbound_message_id":"<invented-old@example.org>",
                    "reply_source_direction":"outgoing",
                    "thread":[{"conversationId":"invented-thread","internetMessageId":"<invented-old@example.org>","sentDateTime":"2026-12-01T00:00:00Z"}]}}},
                {"id":"invented-inbound","kind":"reply","state":"queued","revision":1,
                 "data":{"thread_inputs":{"thread_id":"invented-thread","latest_inbound_message_id":"<invented-new@example.org>",
                    "thread":[{"conversationId":"invented-thread","internetMessageId":"<invented-new@example.org>","receivedDateTime":"2026-12-02T00:00:00Z"}]}}}
            ]}, "task_events":{"rows":[]}
        }"#,
        )?;
        let env = Environment {
            config: fixture["config"].clone(),
            tables: fixture["tables"].clone(),
            workflow: &|_| Ok(Value::Null),
        };
        let mut replay = Replay::new(tables, 0, 1.0, &env, &|_| Ok(vec![]));
        for row in &mut replay.rows_mut("tasks")?[..2] {
            row["request"] = object([("inputs", fixture["inputs"].clone())]);
        }
        replay.rows_mut("tasks")?[2]["request"] = object([(
            "inputs",
            object([
                ("converted_firstcontact", fixture["inputs"].clone()),
                (
                    "thread_ref",
                    object([("thread_id", string("invented-older"))]),
                ),
            ]),
        )]);
        let inbound = replay.task(&string("invented-inbound"))?;
        replay.supersede(&inbound)?;
        let rows = replay.rows("tasks");
        assert_eq!(rows[2]["state"], "superseded");
        assert_eq!(rows[2]["data"]["superseded_by"], inbound["id"]);
        for row in &rows[..2] {
            assert_eq!(row["data"]["paper_held_reply_outcome"], "superseded");
            assert_eq!(row["revision"], 3);
        }
        fixture["rows"] = Value::Array(rows[..2].to_vec());
        fixture["converted_replies"] = vec![rows[2].clone()].into();
        fixture["replies"] = vec![inbound].into();
        assert!(array(&crate::paper_held::plan(&fixture)?).is_empty());
        fixture["replies"][0]["state"] = string("no-reply");
        let edits = crate::paper_held::plan(&fixture)?;
        assert_eq!(array(&edits).len(), 1);
        let selection = &edits[0]["selection"];
        assert_eq!(selection["thread_id"], "invented-older");
        assert_eq!(array(&selection["predecessors"]).len(), 2);
        fixture["converted_replies"][0]["data"]["sent_receipt"] =
            object([("id", string("invented-sent"))]);
        assert!(array(&crate::paper_held::plan(&fixture)?).is_empty());
        Ok(())
    }

    #[test]
    fn superseded_conversion_with_saved_draft_needs_confirmed_absence() -> Result<()> {
        let mut fixture =
            outreach_canon::parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        let tables = outreach_canon::parse(
            r#"{
            "tasks":{"rows":[
                {"id":"invented-held","kind":"firstcontact","state":"superseded","revision":2,
                 "data":{"successor":"invented-converted","reason":"paper-author-already-contacted"}},
                {"id":"invented-converted","kind":"reply","state":"owner-draft","revision":2,
                 "data":{"draft_receipt":{"remote_id":"invented-draft"}}}
            ]}, "task_events":{"rows":[]}
        }"#,
        )?;
        let env = Environment {
            config: fixture["config"].clone(),
            tables: fixture["tables"].clone(),
            workflow: &|_| Ok(Value::Null),
        };
        let mut replay = Replay::new(tables, 0, 1.0, &env, &|_| Ok(vec![]));
        replay.rows_mut("tasks")?[0]["request"] = object([("inputs", fixture["inputs"].clone())]);
        replay.rows_mut("tasks")?[1]["request"] = object([(
            "inputs",
            object([("converted_firstcontact", fixture["inputs"].clone())]),
        )]);
        for absent in [Value::Null, false.into(), string("true"), true.into()] {
            let reply = replay.task(&string("invented-converted"))?;
            let mut data = reply["data"].clone();
            if !absent.is_null() {
                data["stale_draft_replacement"] = object([("verified_absent", absent.clone())]);
            }
            replay.update(&reply, "superseded", data)?;
            let rows = replay.rows("tasks");
            assert_eq!(
                rows[0]["data"]["paper_held_reply_outcome"],
                if absent == true {
                    string("superseded")
                } else {
                    Value::Null
                }
            );
            fixture["rows"] = vec![rows[0].clone()].into();
            fixture["converted_replies"] = vec![rows[1].clone()].into();
            assert_eq!(
                array(&crate::paper_held::plan(&fixture)?).len(),
                usize::from(absent == true)
            );
        }
        Ok(())
    }

    #[test]
    fn owner_draft_close_ledger_times() -> Result<()> {
        use outreach_canon::{parse, sign_envelope};
        let cases = parse(include_str!("../../../parity/owner_draft_close.json"))?;
        let mut fixture = parse(include_str!("../../../parity/paper_held_conversion.json"))?;
        let environment = Environment {
            config: object([]),
            tables: object([]),
            workflow: &|_| Ok(Value::Null),
        };
        let mut observed = parse(
            r#"{"owner":"owner@example.invalid","absent":true,"sent":{
            "from":"owner@example.invalid","isDraft":false,"conversationId":"thread",
            "internetMessageId":"<later@example.invalid>"}}"#,
        )?;
        observed["sent"]["sentDateTime"] = cases["sent"].clone();
        let read = |_: &str, _: &str| Some(observed.clone());
        let key = b"synthetic-close-key";
        for case in array(&cases["cases"]) {
            let mut tables = parse(
                r#"{"tasks":{"rows":[{"id":"legacy","state":"owner-draft","revision":2,
                "data":{"owner_draft_status":"draft-missing-not-sent",
                "packet_override":{"sender":"owner@example.invalid","thread_id":"thread"}}}]},
                "task_events":{"rows":[{"id":"legacy","revision":2,"seq":1,"at":1767225000,
                "data":{"draft_receipt":{"remote_id":"replaced"}}}]}}"#,
            )?;
            let row = &mut tables["tasks"]["rows"][0];
            row["request_hash"] = string("a".repeat(64));
            row["kind"] = string("reply");
            row["request"] = object([(
                "inputs",
                object([("converted_firstcontact", fixture["inputs"].clone())]),
            )]);
            if array(&case["revisions"]).is_empty() {
                row["data"]["draft_receipt"] = case["receipt"].clone();
            } else {
                row["data"]["draft_receipt"] = object([("remote_id", string("replaced"))]);
            }
            if let Some(event) = case.get("event") {
                tables["attempts"] = parse(r#"{"rows":[{"item":"legacy","key":"original"}]}"#)?;
                let mut event = event.clone();
                event["item"] = string("legacy");
                tables["events"] = object([("rows", vec![event].into())]);
            }
            let mut predecessor = parse(
                r#"{"id":"invented-held","kind":"firstcontact","state":"superseded","revision":2,
                "data":{"successor":"legacy","reason":"paper-author-already-contacted"}}"#,
            )?;
            predecessor["request"] = object([("inputs", fixture["inputs"].clone())]);
            tables["tasks"]["rows"]
                .as_array_mut()
                .unwrap()
                .push(predecessor.clone());
            let mut replay = Replay::new(tables, 0, 2_000_000_000., &environment, &|_| Ok(vec![]));
            replay.restore()?;
            if let Some(observations) = case.get("observations") {
                replay.set_state("owner-draft-observations", observations.clone())?;
            }
            replay.close_observation = Some(&read);
            for at in array(&case["revisions"]) {
                let row = replay.rows("tasks")[0].clone();
                let time = at.as_f64().unwrap();
                replay.stage_update_times.push_back((time, time));
                let mut data = row["data"].clone();
                data["draft_receipt"] = case["receipt"].clone();
                replay.update(&row, "owner-draft", data)?;
            }
            let row = &replay.rows("tasks")[0];
            let envelope = sign_envelope(
                &object([
                    ("schema_version", 1.into()),
                    ("task_id", row["id"].clone()),
                    ("request_hash", row["request_hash"].clone()),
                    ("revision", row["revision"].clone()),
                    ("reason", string("Answered later")),
                    (
                        "superseded_by",
                        observed["sent"]["internetMessageId"].clone(),
                    ),
                ]),
                key,
            )?;
            let result = replay.apply("owner-draft-close-", &envelope, key);
            if case["closes"] == true {
                result?;
                assert_eq!(
                    replay.rows("tasks")[0]["state"],
                    "superseded",
                    "{}",
                    case["name"]
                );
                assert_eq!(replay.rows("tasks")[1], predecessor);
                fixture["rows"] = vec![predecessor].into();
                fixture["converted_replies"] = vec![replay.rows("tasks")[0].clone()].into();
                assert!(array(&crate::paper_held::plan(&fixture)?).is_empty());
            } else {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "Sent message must be later than the draft receipt",
                    "{}",
                    case["name"]
                );
                assert!(replay.rows("control_events").is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn an_old_row_cannot_overwrite_an_intervening_update() {
        let workflow = |_: &str| Ok(Value::Null);
        let environment = Environment {
            config: object([]),
            tables: object([]),
            workflow: &workflow,
        };
        let resource = |_: &Value| Ok(vec![]);
        let mut replay = Replay::new(object([]), 0, 1.0, &environment, &resource);
        replay.restore().unwrap();
        let request = object([
            ("schema_version", 1.into()),
            ("id", string("synthetic")),
            ("kind", string("reply")),
            ("owner", string("contact")),
            ("source_revision", string("a".repeat(40))),
            ("workflow_hash", string("b".repeat(64))),
            ("inputs", object([])),
        ]);
        replay.add_task(&request).unwrap();
        let old = replay.task(&request["id"]).unwrap();
        replay
            .update(&old, "held", object([("reason", string("current"))]))
            .unwrap();
        let before = replay.tables.clone();
        replay.stage_update_times.push_back((2.0, 3.0));
        assert_eq!(
            replay
                .update(&old, "superseded", object([]))
                .unwrap_err()
                .to_string(),
            "Stale task writer"
        );
        assert_eq!(replay.tables, before);
        assert_eq!(replay.stage_update_times.front(), Some(&(2.0, 3.0)));
    }
}
