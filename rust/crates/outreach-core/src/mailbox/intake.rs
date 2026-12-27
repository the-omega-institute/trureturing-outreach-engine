use super::triage::{ANNOTATIONS, Triage, category};
use super::*;
use crate::{
    formalization_requests::{check, remove},
    ingest::Replay,
    mathesis_delivery::{DeliveryPorts, StageError},
};
use indexmap::IndexMap;
use outreach_canon::{Value, canonical, digest};
use unicode_normalization::UnicodeNormalization;
const UNREGISTERED: &str = "unregistered sender, no link to our Sent";
const AUTOMATED: &str = "automated or bulk mail";
const ATTACHMENTS: &str = "unsupported thread attachments; operator selection needed";
const REFUSAL: &str = "active refusal; retained";
const AGED: &str = "older than 14 days";
const READ_FAILED: &str = "thread read failed; retained";
const REGISTERED_MACHINE: &str = "registered machine sender; operator review";
const SUPERSEDED: &str = "superseded; awaiting selected message";
const MISSING_READBACK: &str = "Inbox message missing from conversation readback; retained";
const ATTACHMENT_FAILED: &str = "thread attachment preservation failed; retained";
const ANSWERED: &str = "answered by a later Sent Items message in this conversation";
const BUDGET_REASONS: [&str; 2] = ["tick budget; retained", "bounded; retained"];
const THREAD_EVIDENCE: [&str; 2] = ["thread_has_sent", "superseded_registered"];
const INTAKE_HOLDS: [&str; 4] = [ATTACHMENTS, REFUSAL, "owner-controlled", AGED];
const ATTENTION_CATEGORIES: [&str; 5] = [
    "editorial-action",
    "service-notice",
    "linked-reply",
    "known-contact",
    "likely-contact",
];
const AGE: i64 = 14 * 86400 * 1_000_000;
const RECHECK: f64 = 21600.;
const AUDIT_SECONDS: f64 = 90. * 86400.;
const FAILURE_RECHECK: f64 = 15. * 60.;
// Keep unconfirmed backoff distinct from the six-hour isolation marker.
const AUTH_BACKOFF_LIMIT: f64 = 4. * 3600.;
const FAILURE_REPORT: f64 = 24. * 3600.;
const REPORT_FIELDS: [&str; 3] = [
    "read_error_reported_at",
    "read_mailbox_alarm_status",
    "read_transition_reported_at",
];
const UNRESOLVABLE: [&str; 3] = [
    "missing conversation identity",
    "missing Internet Message-ID",
    MISSING_READBACK,
];

#[derive(Clone)]
struct SentMessage {
    at: i64,
    id: Value,
}

impl SentMessage {
    fn new(m: &Value) -> Option<Self> {
        Some(Self {
            at: crate::gates::instant_micros(&m["sentDateTime"])?,
            id: crate::fallback(&[&m["internetMessageId"], &m["id"]]).clone(),
        })
    }
}

struct Readback {
    selected: Value,
    sent: Option<SentMessage>,
    actual_keys: BTreeSet<String>,
}

fn mailbox_failure(error: &StageError) -> Option<i64> {
    error
        .status()
        .filter(|code| matches!(code, 401 | 403 | 429))
}

fn auth_failed(row: &Value) -> bool {
    matches!(row["read_failure_status"].as_i64(), Some(401 | 403))
}

#[derive(Default)]
struct ThreadReads {
    continued_after_denial: bool,
    multiple_denials: bool,
    // One due read may disambiguate a repeated quiet denial. Taking the
    // allowance before the call leaves the pause intact on any error.
    probe_for: Option<String>,
    attempts: usize,
    successes: Vec<String>,
    // Only successes *after* the latest denial count towards the next retry.
    denied_at: BTreeMap<String, usize>,
}

impl ThreadReads {
    fn other_success(&self, conversation: &str) -> bool {
        let start = self.denied_at.get(conversation).copied().unwrap_or(0);
        self.successes[start..].iter().any(|id| id != conversation)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadKind {
    Thread,
    Attachment,
    Sent,
    Bounce { sole_pending: bool },
}

fn failure_cooldown(error: &StageError, attachment: bool) -> f64 {
    // Live Graph errors use message. Older scenario recordings use reason.
    let pagination = error.summary["type"] == "ValueError"
        && (error.summary["message"] == PAGINATION_LIMIT
            || error.summary["reason"] == PAGINATION_LIMIT);
    // Python records binascii.Error as Error with a ValueError base.
    let bad_content = attachment && error.is_a("Error") && error.is_a("ValueError");
    if matches!(error.status(), Some(400 | 404 | 410))
        || error.is_a("GateError")
        || pagination
        || bad_content
    {
        RECHECK
    } else {
        FAILURE_RECHECK
    }
}

fn last_attempt(row: &Value) -> Option<f64> {
    let time = if row["intake_reason"] == READ_FAILED {
        "checked_at"
    } else {
        "read_failed_at"
    };
    row[time].as_f64()
}

fn retry_delay(row: &Value) -> f64 {
    let delay = number(&row["read_failure_cooldown"]);
    if delay == RECHECK
        || (auth_failed(row) && (FAILURE_RECHECK..=AUTH_BACKOFF_LIMIT).contains(&delay))
    {
        return delay;
    }
    FAILURE_RECHECK
}

fn read_paused(row: &Value, now: f64) -> bool {
    last_attempt(row).is_some_and(|at| now - at < retry_delay(row))
}

fn auth_backoff(row: &Value) -> bool {
    let delay = retry_delay(row);
    delay > FAILURE_RECHECK && delay < RECHECK
}

fn repeated_refusal(row: &Value) -> bool {
    auth_failed(row)
        && retry_delay(row) != RECHECK
        && (row["read_denial_continued"].is_boolean() || row["read_quiet_retry"] == true)
}

fn incomplete_machine(row: &Value) -> bool {
    !truth(&row["receivedDateTime"]) || !truth(&row["internetMessageId"])
}

fn needs_evidence(row: &Value) -> bool {
    incomplete_machine(row) || (!truth(&row["original_recipient"]) && !truth(&row["recipient"]))
}

fn can_enrich(m: &Value, box_: &impl Mailbox) -> bool {
    truth(&m["conversationId"])
        && (truth(&m["internetMessageId"]) || truth(&m["id"]))
        && box_.supports("research_thread")
}

struct RetainedMachine<'a> {
    row: &'a Value,
    count_notice: bool,
}

fn bounce_priority(row: &Value) -> f64 {
    // Legacy report times affect ordering only, never the retry clock.
    row["read_failed_at"]
        .as_f64()
        .or_else(|| row["read_error_reported_at"].as_f64())
        .unwrap_or(f64::NEG_INFINITY)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReadPriority {
    Resume,
    Normal,
    Routine,
    AuthRetry,
    Repeat,
    Backoff,
    Isolated,
}

/// The legacy adapter passes identities, membership flags and retry clocks. A replay
/// of a retained ID belongs to the retry, even on the inclusive Inbox boundary.
pub fn intake_order<'a>(
    candidates: impl IntoIterator<Item = (&'a str, bool, bool, ReadPriority, Option<f64>)>,
    previous: impl IntoIterator<Item = &'a str>,
) -> [Vec<usize>; 4] {
    let priority: BTreeMap<_, _> = previous
        .into_iter()
        .enumerate()
        .map(|(i, key)| (key, i))
        .collect();
    let mut groups: [Vec<_>; 4] = Default::default();
    for (index, (key, registered, retained, order, attempted)) in candidates.into_iter().enumerate()
    {
        // Unregistered denials share one retry priority.
        let order = match (registered, order) {
            (false, ReadPriority::Repeat | ReadPriority::Isolated) => ReadPriority::AuthRetry,
            _ => order,
        };
        let group = match (registered, retained, order) {
            // Interrupted arrivals share group 0 with fresh registered mail.
            (_, true, ReadPriority::Resume) => 0,
            (_, _, ReadPriority::Routine) => 3,
            // A missed deadline puts even a sleeping retry back in group 1.
            (true, true, ReadPriority::Isolated | ReadPriority::Backoff)
                if !priority.contains_key(key) =>
            {
                3
            }
            (true, false, _) => 0,
            (true, true, _) => 1,
            (false, false, _) => 2,
            (false, true, _) => 3,
        };
        // Once backed off, rotate with guest failures too. Otherwise enough
        // registered denials can occupy every lead read even at the cap.
        let order = if group == 3 && order == ReadPriority::Backoff {
            ReadPriority::AuthRetry
        } else {
            order
        };
        groups[group].push((
            (group == 0 && !registered, order),
            priority.get(key).copied().unwrap_or(usize::MAX),
            attempted.unwrap_or(f64::NEG_INFINITY),
            index,
        ));
    }
    for rows in &mut groups {
        // Paused reads need not appear in the deadline list. Rotate by
        // oldest actual attempt, keeping input order for identical clocks.
        rows.sort_unstable_by(|a, b| {
            (a.0, a.1)
                .cmp(&(b.0, b.1))
                .then_with(|| a.2.total_cmp(&b.2))
                .then_with(|| a.3.cmp(&b.3))
        });
    }
    // Local dispositions (including registered AGED rows) can sort before
    // the first actual retry. Give one other read a turn, unless a repeat
    // already yielded to the deadline on the previous tick.
    if groups[0].is_empty()
        && matches!(
            groups[1]
                .iter()
                .find(|((_, order), ..)| *order == ReadPriority::Repeat),
            Some((_, usize::MAX, _, _))
        )
    {
        if !groups[2].is_empty() {
            let first = groups[2].remove(0);
            groups[0].push(first);
        } else if let Some(((_, ReadPriority::Normal | ReadPriority::Routine), ..)) =
            groups[3].first()
        {
            let first = groups[3].remove(0);
            groups[0].push(first);
        }
    }
    groups.map(|rows| rows.into_iter().map(|(_, _, _, i)| i).collect())
}

pub struct Options {
    pub absent: bool,
    pub datetime: String,
    pub binding: Value,
    pub previous: Vec<String>,
}
struct Intake<'a> {
    now: i64,
    clock: Value,
    live: Option<i64>,
    retained: BTreeMap<String, &'a Value>,
    registered: BTreeSet<String>,
    fresh_predecessors: Vec<(Value, &'static str)>,
    // Checkpoint order is observable. Replacing a row keeps its first position.
    pending: IndexMap<String, Value>,
    covered: IndexMap<String, Value>,
    exits: IndexMap<String, Value>,
    no_task: Value,
    holds: BTreeMap<String, Value>,
    notices: Vec<Value>,
    notice_keys: BTreeSet<String>,
    notice_count: i64,
    bounces: Vec<Value>,
    bounce_keys: BTreeSet<String>,
    bounce_failures: BTreeMap<String, Value>,
    triage: Triage,
    budget: i64,
    account: String,
    coverage: Option<BTreeMap<String, Vec<Value>>>,
    previous_covered: BTreeMap<String, &'a Value>,
    observations: Option<BTreeMap<String, (i64, Value)>>,
    paused_status: Option<i64>,
    reads: ThreadReads,
    retry_error: Option<StageError>,
}
fn key(m: &Value) -> String {
    canonical(&message_key(m)).unwrap_or_default()
}
fn present(mut row: Value) -> Value {
    if let Some(fields) = row.as_object_mut() {
        fields.retain(|_, v| !v.is_null());
    }
    row
}
fn number(v: &Value) -> f64 {
    v.as_f64().unwrap_or(0.)
}

// Keep every new record for one checkpoint, then roll history back to 20.
fn audit_history(previous: &Value, current: IndexMap<String, Value>) -> Value {
    let mut rows: Vec<_> = array(previous)
        .iter()
        .filter(|row| !current.contains_key(&key(row)))
        .cloned()
        .collect();
    let skip = rows
        .len()
        .saturating_sub(20_usize.saturating_sub(current.len()));
    rows.extend(current.into_values());
    Value::Array(rows.into_iter().skip(skip).collect())
}

fn local_expiry(reason: &str) -> bool {
    matches!(
        reason,
        UNREGISTERED
            | READ_FAILED
            | ATTACHMENT_FAILED
            | AUTOMATED
            | REGISTERED_MACHINE
            | SUPERSEDED
            | "editorial-action"
    ) || UNRESOLVABLE.contains(&reason)
        || BUDGET_REASONS.contains(&reason)
}

fn can_expire(reason: &str, category: &str, registered: bool, evidence: &Value) -> bool {
    reason != SUPERSEDED
        && !registered
        && evidence["sender_registered"] != true
        && !THREAD_EVIDENCE.iter().any(|&flag| truth(&evidence[flag]))
        && (matches!(category, "bulk" | "editorial-info")
            || (reason == UNREGISTERED
                && category == "person"
                && evidence["evidence_checked"] == true))
}

// Only dated inbound observations can cover a different message in the
// conversation. Keep the request and its hydrated observation paired with
// their respective thread IDs.
fn reply_observations(rows: &[Value], now: i64) -> BTreeMap<String, (i64, Value)> {
    let mut latest = BTreeMap::new();
    for task in rows
        .iter()
        .filter(|row| row["kind"] == "reply" && inbound_task_state(row, true))
    {
        let inputs = &task["request"]["inputs"];
        let hydrated = &task["data"]["thread_inputs"];
        for source in [inputs, hydrated] {
            let thread = s(crate::fallback(&[
                &source["thread_id"],
                &inputs["thread_id"],
            ]));
            if !thread.is_empty()
                && let Some(at) = crate::gates::instant_micros(&source["mailbox_observation"]["at"])
                && at <= now
            {
                let record = latest
                    .entry(thread.to_owned())
                    .or_insert_with(|| (at, task["id"].clone()));
                if at > record.0 {
                    *record = (at, task["id"].clone());
                }
            }
        }
    }
    latest
}

impl Intake<'_> {
    fn reads_paused(&self) -> bool {
        self.paused_status.is_some() && self.reads.probe_for.is_none()
    }

    fn read_thread(&mut self, box_: &mut impl Mailbox, conversation: &str) -> StageResult<Value> {
        self.reads.attempts += 1;
        let probe_for = self.reads.probe_for.take();
        let thread = box_.read(Read::Thread {
            conversation: conversation.to_owned(),
            bounce_context: None,
        })?;
        self.reads.successes.push(conversation.to_owned());
        if probe_for.is_some_and(|id| id != conversation) {
            self.paused_status = None;
        }
        Ok(thread)
    }

    fn deferral_details(&self) -> Value {
        let reason = match self.paused_status {
            Some(status) => string(format!("Thread reads paused after HTTP {status}")),
            None => string("Tick time budget exhausted"),
        };
        let mut details = object([("category_reason", reason)]);
        if matches!(self.paused_status, Some(401 | 403)) {
            details["auth_deferred"] = true.into();
        }
        details
    }

    fn failure_fields(&mut self, error: &StageError, m: &Value, kind: ReadKind) -> Value {
        let attachment = kind == ReadKind::Attachment;
        let bounce = matches!(kind, ReadKind::Bounce { .. });
        let mut failure = object([]);
        let mut cooldown = failure_cooldown(error, attachment);
        if let Some(status) = error.status() {
            failure["read_failure_status"] = status.into();
        }
        if auth_failed(&failure) {
            let conversation = s(&m["conversationId"]);
            // Failed boundary replays are retried from the historical bounce.
            let prior = if bounce {
                Some(m)
            } else {
                self.retained.get(&key(m)).copied()
            }
            .filter(|row| row["conversationId"] == m["conversationId"] && auth_failed(row));
            let changed =
                prior.is_some_and(|row| row["read_failure_status"].as_i64() != error.status());
            // An intervening healthy tick cannot reclassify a mailbox pause.
            let isolated = !changed
                && prior.is_some_and(|row| {
                    row["read_denial_continued"] == true
                        || number(&row["read_failure_cooldown"]) == RECHECK
                });
            let other_success = self.reads.other_success(conversation);
            self.reads
                .denied_at
                .insert(conversation.into(), self.reads.successes.len());
            let can_continue = match kind {
                ReadKind::Thread => true,
                ReadKind::Bounce { .. } => error.status() == Some(403),
                ReadKind::Sent | ReadKind::Attachment => prior.is_some(),
            };
            if isolated && !bounce && other_success {
                cooldown = RECHECK;
            } else if other_success
                && !changed
                && !self.reads.continued_after_denial
                && can_continue
            {
                // All bounce lookups share the one-denial allowance with threads.
                self.reads.continued_after_denial = true;
                if isolated {
                    cooldown = RECHECK;
                } else {
                    failure["read_denial_continued"] = true.into();
                }
            } else {
                self.paused_status = error.status();
                // A bounce reached on the extra read has seen no success either.
                let bounce_probe =
                    bounce && self.reads.continued_after_denial && self.reads.successes.is_empty();
                let quiet_retry = (kind == ReadKind::Thread || bounce)
                    && (self.reads.attempts == 1 || bounce_probe)
                    && !changed
                    && prior.is_some();
                let backoff = quiet_retry
                    && prior.is_some_and(|row| {
                        let already_isolated = number(&row["read_failure_cooldown"]) == RECHECK;
                        match kind {
                            // Keep established isolation. A prior continuation
                            // alone could be the start of a mailbox outage.
                            ReadKind::Thread => already_isolated,
                            ReadKind::Bounce { sole_pending } => {
                                error.status() == Some(403)
                                    && (already_isolated
                                        || row["read_quiet_retry"] == true
                                        || sole_pending && isolated)
                            }
                            ReadKind::Sent | ReadKind::Attachment => false,
                        }
                    });
                if backoff {
                    cooldown = RECHECK;
                } else {
                    // A change of status can request another lead read, but
                    // only a matching quiet retry counts toward backoff.
                    if quiet_retry {
                        failure["read_quiet_retry"] = true.into();
                        if let Some(row) = prior.filter(|row| row["read_quiet_retry"] == true) {
                            // A lone denial is our only recovery signal. Slow
                            // down when another conversation is also failing.
                            if self.reads.multiple_denials {
                                // Check for restored credentials more often than persistent 403s.
                                let limit = if error.status() == Some(401) {
                                    3600.
                                } else {
                                    AUTH_BACKOFF_LIMIT
                                };
                                cooldown = (retry_delay(row) * 2.).min(limit);
                            }
                            if kind == ReadKind::Thread {
                                self.reads.probe_for = Some(conversation.into());
                                self.reads.continued_after_denial = true;
                            }
                        }
                    }
                    if !bounce && prior.is_some() {
                        failure["read_denial_continued"] = self.reads.probe_for.is_some().into();
                    }
                }
            }
            if kind == ReadKind::Thread && cooldown == RECHECK && other_success {
                failure["read_isolation_confirmed"] = true.into();
            }
        } else if error.status() == Some(429) {
            self.paused_status = Some(429);
        }
        if attachment || bounce || cooldown == RECHECK || auth_failed(&failure) {
            failure["read_failure_cooldown"] = (cooldown as i64).into();
        }
        failure
    }

    fn report_error(&mut self, error: StageError, message: Option<&Value>, bounce: bool) {
        if self.retry_error.is_some() {
            return;
        }
        // Track only the reported error. Throttling is independent of reporting.
        if let Some(m) = message {
            let k = key(m);
            let prior = if bounce {
                Some(m)
            } else {
                self.retained.get(&k).copied()
            };
            let auth = matches!(error.status(), Some(401 | 403));
            let quiet = auth && self.reads.successes.is_empty();
            let changed = auth
                && prior.is_some_and(|p| {
                    auth_failed(p) && p["read_failure_status"].as_i64() != error.status()
                });
            let row = if bounce {
                Some(self.bounce_failures.entry(k).or_insert_with(|| object([])))
            } else {
                self.pending.get_mut(&k)
            };
            if let Some(row) = row {
                // A busy tick can release the row without rearming its
                // transition alarm. Only emitted alarms advance either clock.
                let transition = quiet
                    && prior.is_some_and(|p| {
                        (row["read_quiet_retry"] == true && p["read_quiet_retry"] != true)
                            || (bounce && p["read_denial_continued"] == true)
                    })
                    && row["read_transition_reported_at"]
                        .as_f64()
                        .is_none_or(|at| number(&self.clock) - at >= FAILURE_REPORT);
                let same_alarm = prior.is_some_and(auth_failed)
                    && row["read_mailbox_alarm_status"].as_i64() == error.status();
                let mailbox_alarm = changed || transition || quiet && !same_alarm;
                if !mailbox_alarm
                    && row["read_error_reported_at"]
                        .as_f64()
                        .is_some_and(|at| number(&self.clock) - at < FAILURE_REPORT)
                {
                    return;
                }
                row["read_error_reported_at"] = self.clock.clone();
                if transition {
                    row["read_transition_reported_at"] = self.clock.clone();
                }
                // A status change and the first confirmed pause of the new
                // cause are distinct alarms even within a day.
                if quiet && !changed {
                    row["read_mailbox_alarm_status"] = row["read_failure_status"].clone();
                } else {
                    remove(row, "read_mailbox_alarm_status");
                }
            }
        }
        self.retry_error = Some(error);
    }

    fn in_window(&self, m: &Value) -> bool {
        let Some(received) = crate::gates::instant_micros(&m["receivedDateTime"]) else {
            return false;
        };
        received <= self.now
            && (self.live.is_none_or(|v| v <= received) || self.retained.contains_key(&key(m)))
    }
    fn remember(
        &mut self,
        m: &Value,
        mut reason: &str,
        mut details: Value,
        handled: bool,
        mut extra: Value,
    ) -> StageResult<()> {
        let k = key(m);
        if !handled && self.pending.contains_key(&k) {
            return Ok(());
        }
        // A later projection of the same ID may lack the original thread.
        let prior = self.retained.get(&k);
        if !handled
            && let Some(row) = prior
            && row["conversationId"] == m["conversationId"]
            && row.get("read_error_reported_at").is_some()
        {
            merge(&mut extra, &fields(row, &REPORT_FIELDS));
        }
        for flag in THREAD_EVIDENCE {
            if truth(&m[flag]) || prior.is_some_and(|row| truth(&row[flag])) {
                extra[flag] = true.into();
            }
        }
        if reason == "owner-controlled"
            && extra.get("owner_ids").is_none()
            && m.get("owner_ids").is_some()
        {
            extra["owner_ids"] = m["owner_ids"].clone();
        }
        if matches!(reason, UNREGISTERED | SUPERSEDED | AGED) {
            for name in ["evidence_checked", "sender_registered", "aged_from"] {
                if let Some(value) = m.get(name)
                    && extra.get(name).is_none()
                {
                    extra[name] = value.clone();
                }
            }
        }
        if local_expiry(reason) && instant(&m["receivedDateTime"]) < self.now - AGE {
            let registered = self.registered.contains(&address(&m["from"]));
            let current = self.triage.classify(m, Some(reason));
            if registered || ATTENTION_CATEGORIES.contains(&s(&current["category"])) {
                details = current;
            } else if details.get("category").is_none() {
                details = if m.get("category").is_some() {
                    fields(m, &ANNOTATIONS)
                } else {
                    current
                };
            }
            if can_expire(reason, s(&details["category"]), registered, &extra) {
                return Ok(());
            }
            // An old checked_at alone does not establish a negative evidence check.
            extra["aged_from"] = string(reason);
            extra["checked_at"] = self.clock.clone();
            reason = AGED;
            details["category_reason"] = string("Inbound message is older than 14 days");
        }
        if UNRESOLVABLE.contains(&reason) {
            let expires = instant(&m["receivedDateTime"]) + AGE;
            let mut v = object([("checked_at", self.clock.clone())]);
            merge(&mut v, &extra);
            v["expires_at"] = outreach_canon::float(expires as f64 / 1e6)?;
            extra = v;
        }
        let mut annotation = if details.get("category").is_some() {
            object([])
        } else {
            self.triage.classify(m, Some(reason))
        };
        if reason == ATTACHMENTS {
            annotation["category_reason"] =
                string("Unsupported thread attachments need operator selection");
        }
        let mut row = present(fields(m, &META[..10]));
        row["intake_reason"] = string(reason);
        merge(&mut row, &annotation);
        merge(&mut row, &details);
        merge(&mut row, &extra);
        remove(&mut self.no_task, &digest(&message_key(m))?);
        if handled {
            self.pending.shift_remove(&k);
            self.exits.shift_remove(&k);
            self.covered.insert(k, row);
        } else {
            self.pending.insert(k, row);
        }
        Ok(())
    }
    fn record_exit(&mut self, m: &Value, reason: &str, evidence: Value) {
        let mut row = object([
            ("id", m["id"].clone()),
            ("internetMessageId", m["internetMessageId"].clone()),
            ("conversationId", m["conversationId"].clone()),
            ("receivedDateTime", m["receivedDateTime"].clone()),
            ("reason", string(reason)),
        ]);
        merge(&mut row, &evidence);
        self.exits.insert(key(m), row);
    }
    fn no_task(&mut self, m: &Value, reason: &str, evidence: Value) -> StageResult<()> {
        self.pending.shift_remove(&key(m));
        if instant(&m["receivedDateTime"]) >= self.now - AGE {
            let mut row = object([
                ("reason", string(reason)),
                ("receivedDateTime", m["receivedDateTime"].clone()),
                ("internetMessageId", m["internetMessageId"].clone()),
                ("remote_id", m["id"].clone()),
            ]);
            merge(&mut row, &evidence);
            self.no_task[&digest(&message_key(m))?] = row;
        } else {
            self.record_exit(m, reason, evidence);
        }
        Ok(())
    }
    fn covered(&mut self, m: &Value, r: &Replay<'_>) -> StageResult<bool> {
        let k = key(m);
        let retained = self
            .retained
            .get(&k)
            .is_some_and(|row| row["conversationId"] == m["conversationId"])
            || m["intake_reason"] == AGED;
        if let Some(identity) = crate::ingest::message_id(&m["internetMessageId"]) {
            let groups = self
                .coverage
                .get_or_insert_with(|| coverage(r.rows("tasks"), true));
            if let Some(row) = groups.get(&identity).and_then(|v| v.first()) {
                let task = row["task_id"].clone();
                self.mark_covered(m, task)?;
                return Ok(true);
            }
            if retained
                && let Some(prior) = self
                    .covered
                    .get(&k)
                    .or_else(|| self.previous_covered.get(&k).copied())
                && truth(&prior["task_id"])
            {
                self.mark_covered(m, prior["task_id"].clone())?;
                return Ok(true);
            }
        }
        // A partial readback can select an older retained message. Check the
        // latest eligible observation before staging and at the checkpoint.
        if retained
            && let Some((at, task)) = self
                .observations
                .get_or_insert_with(|| reply_observations(r.rows("tasks"), self.now))
                .get(s(&m["conversationId"]))
            && *at >= instant(&m["receivedDateTime"])
        {
            let task = task.clone();
            self.mark_covered(m, task)?;
            return Ok(true);
        }
        Ok(false)
    }
    fn mark_covered(&mut self, m: &Value, task: Value) -> StageResult<()> {
        let mut details = category(
            "covered",
            &format!("Inbound message is covered by task {}", s(&task)),
        );
        details["task_id"] = task;
        self.remember(m, "covered", details, true, object([]))
    }
    fn superseded(
        &mut self,
        m: &Value,
        prior: &Value,
        readback: &Readback,
        reason: &'static str,
        r: &Replay<'_>,
    ) -> StageResult<()> {
        if self.covered(m, r)? {
            return Ok(());
        }
        let k = key(m);
        let retained = self.retained.contains_key(&k);
        if !retained && readback.actual_keys.contains(&k) {
            // Matching and the attachment pass can still stage the selected message.
            if self.registered.contains(&address(&m["from"]))
                && !self.retained.contains_key(&canonical(&readback.selected)?)
            {
                self.fresh_predecessors.push((m.clone(), reason));
                return Ok(());
            }
            return self.no_task(m, reason, object([("selected", readback.selected.clone())]));
        }
        self.retain_predecessor(m, prior, readback)
    }
    fn retain_predecessor(
        &mut self,
        m: &Value,
        prior: &Value,
        readback: &Readback,
    ) -> StageResult<()> {
        let k = key(m);
        let present = readback.actual_keys.contains(&k);
        let mut evidence = object([]);
        if let Some(sent) = &readback.sent {
            if (present || self.retained.contains_key(&k))
                && sent.at > instant(&m["receivedDateTime"])
            {
                return self.no_task(m, ANSWERED, object([("sent", sent.id.clone())]));
            }
            evidence["thread_has_sent"] = true.into();
        }
        if !present {
            self.remember(prior, MISSING_READBACK, object([]), false, evidence)
        } else {
            evidence["checked_at"] = self.clock.clone();
            evidence["sender_registered"] = (prior["sender_registered"] == true
                || self.registered.contains(&address(&prior["from"])))
            .into();
            self.remember(prior, SUPERSEDED, object([]), false, evidence)
        }
    }
    fn defer(&mut self, m: &Value, reason: &str, details: Value) -> StageResult<()> {
        let failure = fields(
            m,
            &[
                "read_failed_at",
                "read_failure_cooldown",
                "read_failure_status",
                "read_denial_continued",
                "read_quiet_retry",
                "read_isolation_confirmed",
            ],
        );
        self.defer_with_failure(m, reason, details, failure)
    }
    fn read_failed(&mut self, m: &Value, mut failure: Value) -> StageResult<()> {
        if !self.holds.contains_key(s(&m["conversationId"]))
            && !INTAKE_HOLDS.contains(&s(&m["intake_reason"]))
            && m["intake_reason"] != SUPERSEDED
        {
            failure["checked_at"] = self.clock.clone();
            return self.remember(m, READ_FAILED, object([]), false, failure);
        }
        // Preserve the operator hold and its last successful check separately.
        failure["read_failed_at"] = self.clock.clone();
        self.defer_with_failure(m, READ_FAILED, object([]), failure)
    }
    fn defer_with_failure(
        &mut self,
        m: &Value,
        reason: &str,
        details: Value,
        mut failure: Value,
    ) -> StageResult<()> {
        if m["intake_reason"] != SUPERSEDED
            && let Some(mut hold) = self.holds.get(s(&m["conversationId"])).cloned()
        {
            merge(&mut hold, &failure);
            self.remember(m, ATTACHMENTS, object([]), false, hold)
        } else if truth(&m["intake_reason"])
            && (!m["checked_at"].is_null() || failure.get("read_failed_at").is_some())
        {
            if !m["checked_at"].is_null() {
                failure["checked_at"] = m["checked_at"].clone();
            }
            self.remember(
                m,
                s(&m["intake_reason"]),
                fields(m, &ANNOTATIONS),
                false,
                failure,
            )
        } else {
            let reason = if m["intake_reason"] == READ_FAILED {
                READ_FAILED
            } else {
                reason
            };
            self.remember(m, reason, details, false, object([]))
        }
    }
    fn excluded(&self, m: &Value) -> Option<Value> {
        let headers = headers(m);
        if triage::bulk(&address(&m["from"]), &headers).is_some() {
            let details = self.triage.classify(m, None);
            if [
                "bulk",
                "editorial-info",
                "editorial-action",
                "service-notice",
            ]
            .contains(&s(&details["category"]))
            {
                return Some(details);
            }
        }
        if headers
            .get("auto-submitted")
            .is_some_and(|v| casefold(v.split(';').next().unwrap_or("").trim()) != "no")
        {
            return Some(category("bulk", "Auto-Submitted header"));
        }
        None
    }
    fn notice(&mut self, m: &Value, count: bool) {
        if !self.notice_keys.insert(key(m)) {
            return;
        }
        self.notice_count += i64::from(count);
        let mut v = fields(
            m,
            &[
                "id",
                "internetMessageId",
                "conversationId",
                "from",
                "subject",
                "receivedDateTime",
            ],
        );
        v["intake_reason"] = string("machine_notice");
        if incomplete_machine(m)
            && let Some(report) = self.bounce_failures.get(&key(m))
        {
            merge(&mut v, report);
        }
        self.notices.push(present(v));
    }
    fn bounce(&mut self, m: &Value) {
        static DSN_FIELD: LazyLock<regex::Regex> = LazyLock::new(|| {
            crate::regex(
                r"(?im)^\s*(Final-Recipient|Original-Recipient|X-Failed-Recipients)\s*:\s*([^\n]+)",
            )
            .expect("delivery status recipient field")
        });
        if !self.bounce_keys.insert(key(m)) {
            return;
        }
        let mut v = fields(m, &META);
        let mut dsn = m["dsn_fields"]
            .as_object()
            .map(|_| m["dsn_fields"].clone())
            .unwrap_or(object([]));
        for c in DSN_FIELD.captures_iter(s(&m["body"]["content"])) {
            dsn[casefold(&c[1])] = string(c[2].trim());
        }
        if truth(&dsn) {
            v["dsn_fields"] = dsn;
        }
        let recipient = bounce_recipient(m, &self.account)
            .map(string)
            .unwrap_or_else(|| {
                crate::fallback(&[&m["original_recipient"], &m["recipient"]]).clone()
            });
        v["intake_reason"] = string("bounce");
        if (!truth(&recipient) || incomplete_machine(m))
            && let Some(report) = self.bounce_failures.get(&key(m))
        {
            merge(&mut v, report);
        }
        v["reason"] = string("bounce");
        v["recipient"] = recipient.clone();
        v["original_recipient"] = recipient;
        self.bounces.push(present(v));
    }
    fn finish_bounces(
        &mut self,
        old_machine: &mut Vec<RetainedMachine<'_>>,
        new_bounces: &[Value],
        now: f64,
        box_: &mut impl Mailbox,
        ports: &mut impl DeliveryPorts,
    ) -> StageResult<()> {
        // Retry historical recipient lookups only after current reply work.
        let enriched: BTreeMap<_, _> = new_bounces
            .iter()
            .filter(|m| bounce_recipient(m, &self.account).is_some())
            .map(|m| (key(m), m))
            .collect();
        // Last source of due reads. A repeated bounce can use an otherwise
        // unused probe after every non-repeat has had its turn.
        let repeat = |row: &Value| self.reads.probe_for.is_some() && repeated_refusal(row);
        old_machine.sort_by(|a, b| {
            repeat(a.row)
                .cmp(&repeat(b.row))
                .then_with(|| bounce_priority(a.row).total_cmp(&bounce_priority(b.row)))
        });
        let sole_pending = old_machine
            .iter()
            .filter(|item| {
                needs_evidence(item.row)
                    && can_enrich(item.row, box_)
                    && !enriched.contains_key(&key(item.row))
            })
            .take(2)
            .count()
            == 1;
        for item in old_machine.drain(..) {
            let m = item.row;
            let k = key(m);
            let result = if !needs_evidence(m) {
                m.clone()
            } else if let Some(replay) = enriched.get(&k) {
                let mut result = m.clone();
                merge(&mut result, &present((*replay).clone()));
                result
            } else if can_enrich(m, box_)
                && !self
                    .bounce_failures
                    .get(&k)
                    .is_some_and(|row| read_paused(row, now))
                && ports.allow("mailbox-intake", &digest(&message_key(m))?)
            {
                self.enrich(m, box_, sole_pending, incomplete_machine(m))?
            } else {
                m.clone()
            };
            if failure(m) || failure(&result) {
                self.bounce(&result);
            } else {
                self.notice(&result, item.count_notice);
            }
        }
        for m in new_bounces {
            self.bounce(enriched.get(&key(m)).copied().unwrap_or(m));
        }
        Ok(())
    }

    fn enrich(
        &mut self,
        m: &Value,
        box_: &mut impl Mailbox,
        sole_pending: bool,
        incomplete: bool,
    ) -> StageResult<Value> {
        if self.reads_paused() || (!incomplete && !m["body"].is_null()) || !can_enrich(m, box_) {
            return Ok(m.clone());
        }
        let k = key(m);
        let mut retry = self
            .bounce_failures
            .remove(&k)
            .map(|row| fields(&row, &REPORT_FIELDS))
            .unwrap_or_else(|| object([]));
        let thread = match self.read_thread(box_, s(&m["conversationId"])) {
            Ok(thread) => thread,
            Err(e) if !e.is_interruption() => {
                retry["read_failed_at"] = self.clock.clone();
                merge(
                    &mut retry,
                    &self.failure_fields(&e, m, ReadKind::Bounce { sole_pending }),
                );
                self.bounce_failures.insert(k, retry);
                if mailbox_failure(&e).is_some() {
                    self.report_error(e, Some(m), true);
                }
                return Ok(m.clone());
            }
            Err(e) => return Err(e),
        };
        if truth(&retry) {
            self.bounce_failures.insert(k, retry);
        }
        let mut enriched = m.clone();
        if let Some(row) = array(&thread).iter().find(|v| {
            (truth(&m["internetMessageId"]) && v["internetMessageId"] == m["internetMessageId"])
                || (truth(&m["id"]) && v["id"] == m["id"])
        }) {
            merge(&mut enriched, &present(row.clone()));
        }
        Ok(enriched)
    }
    fn stage(
        &mut self,
        selection: (&Value, &Value, Value, bool),
        r: &mut Replay<'_>,
        box_: &mut impl Mailbox,
        inputs: &mut impl attachments::Inputs,
        listings: &mut Value,
        uploads: &mut Vec<(Value, Value, Value)>,
    ) -> StageResult<()> {
        let (m, latest, mut request, upload) = selection;
        let i = &request["inputs"];
        if let Some(prior) = self.retained.get(&key(m)).copied()
            && prior["intake_reason"] == ATTACHMENT_FAILED
            && prior["conversationId"] == i["thread_id"]
            && read_paused(prior, r.now)
        {
            return self.defer(prior, ATTACHMENT_FAILED, object([]));
        }
        let identity = object([
            ("thread_id", i["thread_id"].clone()),
            (
                "latest_inbound_message_id",
                i["latest_inbound_message_id"].clone(),
            ),
        ]);
        let result = attachments::preserve(
            &mut request["inputs"]["thread"],
            r,
            &identity,
            box_,
            inputs,
            listings,
            upload,
        );
        match result {
            Ok(true) => {
                r.apply("request-", &request, b"")?;
                self.budget -= 1;
                if self.coverage.is_some() {
                    self.coverage = Some(coverage(r.rows("tasks"), true));
                }
                if let Some(observations) = self.observations.as_mut() {
                    let inputs = &request["inputs"];
                    let thread = s(&inputs["thread_id"]);
                    let at = instant(&inputs["mailbox_observation"]["at"]);
                    if observations.get(thread).is_none_or(|v| at > v.0) {
                        observations.insert(thread.to_owned(), (at, request["id"].clone()));
                    }
                }
            }
            Ok(false) => uploads.push((m.clone(), latest.clone(), request)),
            Err(error) if error.is_a("UnsupportedThreadAttachments") => {
                let hold = object([
                    ("checked_at", self.clock.clone()),
                    ("attachment_issues", error.summary["attachments"].clone()),
                ]);
                self.holds
                    .insert(s(&identity["thread_id"]).into(), hold.clone());
                self.remember(m, ATTACHMENTS, object([]), false, hold)?;
            }
            Err(error) if !error.is_interruption() => {
                let mut failure = self.failure_fields(&error, m, ReadKind::Attachment);
                failure["read_failed_at"] = self.clock.clone();
                self.remember(
                    m,
                    ATTACHMENT_FAILED,
                    object([(
                        "category_reason",
                        string(format!(
                            "Thread attachment preservation failed ({})",
                            s(&error.summary["type"])
                        )),
                    )]),
                    false,
                    failure,
                )?;
                self.report_error(error, Some(m), false);
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }
    fn uploads(
        &mut self,
        uploads: &mut Vec<(Value, Value, Value)>,
        r: &mut Replay<'_>,
        box_: &mut impl Mailbox,
        inputs: &mut impl attachments::Inputs,
        listings: &mut Value,
        ports: &mut impl DeliveryPorts,
    ) -> StageResult<()> {
        let pending = std::mem::take(uploads);
        for (m, latest, request) in pending {
            let ready = ports.allow("mailbox-intake", &digest(&message_key(&m))?);
            if self.covered(&latest, r)? {
                continue;
            }
            // The thread projection lacks the previous attachment failure.
            if (!ready || self.paused_status.is_some() || self.budget <= 0)
                && let Some(prior) = self.retained.get(&key(&m)).copied()
                && prior["conversationId"] == m["conversationId"]
                && prior["intake_reason"] == ATTACHMENT_FAILED
                && auth_failed(prior)
            {
                self.defer(prior, ATTACHMENT_FAILED, object([]))?;
                continue;
            }
            if !ready || self.paused_status.is_some() {
                self.defer(&m, BUDGET_REASONS[0], self.deferral_details())?;
            } else if self.budget <= 0 {
                self.defer(
                    &m,
                    "bounded; retained",
                    object([(
                        "category_reason",
                        string("New reply task limit reached for this tick"),
                    )]),
                )?;
            } else {
                self.stage(
                    (&m, &latest, request, true),
                    r,
                    box_,
                    inputs,
                    listings,
                    uploads,
                )?;
            }
        }
        Ok(())
    }
}

const RECIPIENT_HEADERS: [&str; 3] = [
    "final-recipient",
    "x-failed-recipients",
    "original-recipient",
];
fn bounce_patterns(email: &str) -> [regex::Regex; 4] {
    [
        format!(
            r"(?im)^\s*(?:Final-Recipient|X-Failed-Recipients|Original-Recipient)\s*:\s*(?:rfc822\s*;\s*)?<?({email})"
        ),
        format!(r"(?i)Your message to\s+<?({email})>?\s+couldn['’]t be delivered"),
        format!(r"(?i)<?({email})>?\s+wasn['’]t found at"),
        format!(r"(?i)<?({email})>?[^\n]{{0,160}}\bUser unknown\b"),
    ]
    .map(|pattern| crate::regex(&pattern).expect("bounce recipient"))
}

fn bounce_recipient(m: &Value, account: &str) -> Option<String> {
    const EMAIL: &str = r"[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}";
    static BODY_PATTERNS: LazyLock<[regex::Regex; 4]> = LazyLock::new(|| bounce_patterns(EMAIL));
    static ADDRESS: LazyLock<regex::Regex> =
        LazyLock::new(|| crate::regex(&format!("(?i){EMAIL}")).expect("recipient address"));
    let mut headers = m["dsn_fields"]
        .as_object()
        .map(|_| m["dsn_fields"].clone())
        .unwrap_or(object([]));
    for (k, v) in super::headers(m) {
        headers[k] = string(v);
    }
    let mut values = vec![];
    for k in RECIPIENT_HEADERS {
        if truth(&headers[k]) {
            values.push(s(&headers[k]).to_owned());
        }
    }
    let text = s(&m["body"]["content"]);
    for pattern in BODY_PATTERNS.iter() {
        values.extend(pattern.captures_iter(text).map(|c| c[1].to_owned()));
    }
    for value in values {
        for m_ in ADDRESS.find_iter(&value) {
            let candidate = m_.as_str().trim_matches('.').to_lowercase();
            if candidate != account.to_lowercase()
                && candidate != address(&m["from"])
                && !machine(&candidate)
            {
                return Some(candidate);
            }
        }
    }
    None
}

// Match the known address literally. Diagnostics use punctuation such as
// '=' and '/' as delimiters even though it can occur inside a local part.
fn whole_address(text: &str, address: &str) -> bool {
    if !address.contains('@') {
        return false;
    }
    let domain = |c: char| c.is_alphanumeric() || "_-".contains(c);
    let local = |c: char| domain(c) || ".+'".contains(c);
    text.match_indices(address).any(|(at, found)| {
        let before = &text[..at];
        let after = &text[at + found.len()..];
        let before = if after.starts_with('\'') {
            before.strip_suffix('\'').unwrap_or(before)
        } else {
            before
        };
        !before.ends_with(local)
            && !after.starts_with(domain)
            && !after
                .strip_prefix('.')
                .is_some_and(|tail| tail.starts_with(domain))
    })
}

/// A daemon can describe a second failure in prose or a vendor-specific
/// header. Only echoed envelope and threading fields are safe to skip.
pub(super) fn mentions_planned_recipient(m: &Value, planned: &[Value]) -> bool {
    let address_header = |name: &str| {
        ["to", "cc", "bcc", "reply-to"]
            .iter()
            .any(|key| name.trim().eq_ignore_ascii_case(key))
    };
    let envelope = |name: &str| {
        address_header(name)
            || [
                "from",
                "sender",
                "received",
                "return-path",
                "delivered-to",
                "message-id",
                "in-reply-to",
                "references",
            ]
            .iter()
            .any(|key| name.trim().eq_ignore_ascii_case(key))
    };
    static FAILURE_STATUS: LazyLock<regex::Regex> = LazyLock::new(|| {
        crate::regex(r"\b[45](?:[0-9]{2}|\.[0-9]{1,3}\.[0-9]{1,3})\b").expect("SMTP failure status")
    });
    // Treat CRLF as one break. Only a continuation of an echoed field is
    // safe to skip. Indented failure lists elsewhere are still evidence.
    let mut echo: Option<(&str, bool)> = None;
    let body = s(&m["body"]["content"])
        .lines()
        .flat_map(|line| line.split('\r'))
        .filter(|line| {
            // Remember whether the header used "> " or ">" so the quote's
            // own space cannot turn the next line of prose into a fold.
            let trimmed = line.trim_start();
            let line = if trimmed.starts_with('>') {
                trimmed
            } else {
                *line
            };
            if let Some((prefix, address_list)) = echo {
                // A continuation may omit the marker or its space.
                let rest = line
                    .strip_prefix(prefix)
                    .or_else(|| line.strip_prefix('>'))
                    .unwrap_or(line);
                if rest.starts_with([' ', '\t']) && !rest.trim().is_empty() {
                    // A recipient list can run straight into a failure report.
                    // Received trace fields can contain unrelated numbers.
                    if address_list && FAILURE_STATUS.is_match(rest) {
                        echo = None;
                        return true;
                    }
                    return false;
                }
            }
            let prefix = ["> ", ">"]
                .into_iter()
                .find(|p| line.starts_with(p))
                .unwrap_or("");
            // All whitespace prevents a header from opening. Only an ASCII
            // space or tab can continue one, as in the folding check above.
            echo = line[prefix.len()..]
                .split_once(':')
                .filter(|(name, _)| !name.starts_with(char::is_whitespace) && envelope(name))
                .map(|(name, _)| (prefix, address_header(name)));
            echo.is_none()
        });
    let headers = array(&m["internetMessageHeaders"])
        .iter()
        .filter(|h| !envelope(s(&h["name"])))
        .map(|h| s(&h["value"]));
    let dsn = m["dsn_fields"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(_, v)| s(v));
    // A server may add, remove or change a plus tag. Compare base mailboxes
    // only for notices, preserving literal matches and the reviewed plan.
    static REPORTED_TAG: LazyLock<regex::Regex> = LazyLock::new(|| {
        crate::regex(r"\+[\w.!#$%&'*+/=?^`{|}~-]*@").expect("reported recipient plus tag")
    });
    let untagged: Vec<_> = planned
        .iter()
        .filter_map(|a| {
            let (local, domain) = s(a).split_once('@')?;
            let (name, _) = local.split_once('+')?;
            (!name.is_empty()).then(|| format!("{name}@{domain}"))
        })
        .collect();
    let mentions = |text: &str| {
        planned
            .iter()
            .map(s)
            .chain(untagged.iter().map(String::as_str))
            .any(|address| whole_address(text, address))
    };
    body.chain(headers)
        .chain(dsn)
        .filter(|value| value.contains('@'))
        .any(|value| {
            let text = casefold(value);
            mentions(&text)
                || (text.contains('+') && mentions(&REPORTED_TAG.replace_all(&text, "@")))
        })
}

/// Intake prefers the first usable diagnostic. Omitting mail also requires
/// every diagnostic to identify that same whole address. In particular, an
/// additional failed Cc or a partial regex match must keep the entire notice.
pub(super) fn unique_bounce_recipient(m: &Value, account: &str) -> Option<String> {
    let recipient = bounce_recipient(m, account)?;
    let diagnostic = |name: &str| {
        RECIPIENT_HEADERS
            .iter()
            .any(|k| name.eq_ignore_ascii_case(k))
    };
    // Read each header separately. The intake map collapses duplicate names.
    let headers = array(&m["internetMessageHeaders"])
        .iter()
        .filter(|h| diagnostic(s(&h["name"])))
        .map(|h| s(&h["value"]));
    let dsn = m["dsn_fields"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(name, _)| diagnostic(name))
        .map(|(_, value)| s(value));
    let text = s(&m["body"]["content"]);
    let fields = text.lines().filter_map(|line| {
        let (key, value) = line.split_once(':')?;
        diagnostic(key.trim()).then_some(value)
    });
    // Scan complete, possibly wrapped diagnostics. Even addresses outside
    // intake's syntax (e.g. an apostrophe in a local part) can contradict
    // its candidate, but cannot establish a recipient on their own.
    static REPORTS: LazyLock<[regex::Regex; 4]> =
        LazyLock::new(|| bounce_patterns(r"[^\r\n]*@[^\r\n]*"));
    let diagnostics = REPORTS
        .iter()
        .flat_map(|pattern| pattern.find_iter(text))
        .map(|found| found.as_str());
    let mut confirmed = false;
    for value in headers.chain(dsn).chain(fields).chain(diagnostics) {
        let mut addresses = value
            .split(|c: char| c.is_whitespace() || "<>,;()".contains(c))
            .filter(|part| part.contains('@'))
            .peekable();
        addresses.peek()?;
        if value.trim_end().ends_with(',')
            || addresses.any(|a| !a.trim_end_matches('.').eq_ignore_ascii_case(&recipient))
        {
            return None;
        }
        confirmed = true;
    }
    confirmed.then_some(recipient)
}

fn history(person: &Value) -> bool {
    array(&person["records"]).iter().any(|r| {
        truth(&r["hub"]["threads"])
            || array(&r["hub"]["events"])
                .iter()
                .any(|e| e["kind"] == "sent")
    })
}
fn name_tokens(text: &str) -> Vec<String> {
    static WORD: LazyLock<regex::Regex> =
        LazyLock::new(|| crate::regex(r"[^\W\d_]+").expect("name word"));
    let normalized: String = casefold(text)
        .nfkd()
        .filter(|c| !unicode_normalization::char::is_combining_mark(*c))
        .collect();
    let mut words: Vec<_> = WORD
        .find_iter(&normalized)
        .map(|m| m.as_str().to_owned())
        .collect();
    while words
        .first()
        .is_some_and(|v| ["professor", "prof", "dr"].contains(&v.as_str()))
    {
        words.remove(0);
    }
    words
}
fn names_match(left: &str, right: &str) -> bool {
    let (a, b) = (name_tokens(left), name_tokens(right));
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a == b {
        return true;
    }
    if a.len().min(b.len()) < 2 || a.first() != b.first() || a.last() != b.last() {
        return false;
    }
    fn middle(a: &[String], b: &[String]) -> bool {
        if a.is_empty() || b.is_empty() {
            return a.iter().chain(b).all(|v| v.chars().count() == 1);
        }
        let compatible = a[0] == b[0]
            || (a[0].chars().count().min(b[0].chars().count()) == 1
                && a[0].chars().next() == b[0].chars().next());
        (compatible && middle(&a[1..], &b[1..]))
            || (a.len() > b.len() && a[0].chars().count() == 1 && middle(&a[1..], b))
            || (b.len() > a.len() && b[0].chars().count() == 1 && middle(a, &b[1..]))
    }
    middle(&a[1..a.len() - 1], &b[1..b.len() - 1])
}
fn registrable(email: &str) -> Option<String> {
    static LABEL: LazyLock<regex::Regex> =
        LazyLock::new(|| crate::regex(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$").expect("domain label"));
    let domain = email
        .rsplit_once('@')?
        .1
        .trim_end_matches('.')
        .to_lowercase();
    let labels: Vec<_> = domain.split('.').collect();
    if labels.len() < 2 || labels.iter().any(|v| !LABEL.is_match(v)) {
        return None;
    }
    let rules: BTreeSet<_> = include_str!("../../../../../managed/public_suffix_list.dat")
        .lines()
        .map(str::trim)
        .filter(|v| !v.is_empty() && !v.starts_with("//"))
        .collect();
    let mut length = 1;
    for i in 0..labels.len() {
        let suffix = labels[i..].join(".");
        if rules.contains(format!("!{suffix}").as_str()) {
            length = labels.len() - i - 1;
            break;
        }
        if rules.contains(suffix.as_str()) {
            length = length.max(labels.len() - i);
        }
        if i > 0 && rules.contains(format!("*.{suffix}").as_str()) {
            length = length.max(labels.len() - i + 1);
        }
    }
    (labels.len() > length).then(|| labels[labels.len() - length - 1..].join("."))
}
fn alias(m: &Value, sent: &Value, persons: &[Value], account: &str) -> Option<Value> {
    let mut recipients = recipients(sent);
    recipients.remove(account);
    let candidates: Vec<_> = persons
        .iter()
        .filter(|p| {
            array(&p["emails"])
                .iter()
                .any(|a| recipients.contains(s(a)))
        })
        .collect();
    let named: Vec<_> = candidates
        .iter()
        .filter(|p| names_match(s(&m["from"]["emailAddress"]["name"]), s(&p["name"])))
        .collect();
    if named.len() == 1 {
        return Some((*named[0]).clone());
    }
    if !named.is_empty() {
        return None;
    }
    let domain = registrable(&address(&m["from"]))?;
    let matching: BTreeSet<_> = recipients
        .iter()
        .filter(|a| registrable(a) == Some(domain.clone()))
        .cloned()
        .collect();
    let people: Vec<_> = candidates
        .iter()
        .filter(|p| array(&p["emails"]).iter().any(|a| matching.contains(s(a))))
        .collect();
    if people.len() == 1
        && matching
            .iter()
            .all(|a| array(&people[0]["emails"]).iter().any(|v| v == a))
    {
        Some((*people[0]).clone())
    } else {
        None
    }
}

pub fn advance(
    r: &mut Replay<'_>,
    box_: &mut impl Mailbox,
    inputs: &mut impl attachments::Inputs,
    ports: &mut impl DeliveryPorts,
    options: &Options,
) -> StageResult<()> {
    let cfg = &r.environment.config;
    if options.absent || truth(&cfg["paused"]) || !truth(&cfg["kinds"]["reply"]) {
        return Ok(());
    }
    let account = s(&box_.read(Read::VerifyOwner)?).to_owned();
    check(
        box_.settings()["reconciled"] == true,
        "Mailbox boundary is not reconciled",
    )?;
    let mut previous = r.state("mailbox");
    let live = box_.settings()["live_since"].clone();
    let replay = truth(&previous["through"]) && truth(&live) && !truth(&previous["intake_audited"]);
    let since = if replay {
        live.clone()
    } else {
        crate::fallback(&[&previous["through"], &live]).clone()
    };
    check(
        truth(&since),
        "Set the verified live Inbox start after reconciling the historical boundary",
    )?;
    let cutoff = options.datetime.replace("+00:00", "Z");
    let now = instant(&string(&cutoff));
    check(instant(&since) <= now, "Mailbox cursor is in the future")?;
    let inbox = box_.read(Read::Inbox {
        since: s(&since).into(),
        through: cutoff.clone(),
    })?;
    // All views of the retained rows, including retry and coverage lookups,
    // see the same non-null fields. Preserve first position and last value.
    for bucket in ["unmapped", "machine_notices", "bounces"] {
        if let Some(rows) = previous[bucket].as_array_mut() {
            for row in rows {
                *row = present(std::mem::take(row));
            }
        }
    }
    // Discard undated retries before they can shadow a dated Inbox copy or hold its thread.
    if let Some(rows) = previous["unmapped"].as_array_mut() {
        rows.retain(|m| !s(&m["receivedDateTime"]).is_empty());
    }
    if let Some(rows) = previous["covered"].as_array_mut() {
        let mut unique = IndexMap::new();
        for m in rows.drain(..) {
            unique.insert(key(&m), present(m));
        }
        rows.extend(unique.into_values());
    }
    let mut incoming = array(&previous["unmapped"]).to_vec();
    incoming.extend_from_slice(array(&inbox));
    let persons = crate::registry::people(&r.environment.tables)?;
    let controlled = &r.environment.tables["decisions"]["owner_controlled_threads"];
    let controlled_ids: BTreeSet<_> = persons
        .iter()
        .filter(|p| {
            array(controlled)
                .iter()
                .any(|v| casefold(s(v)) == casefold(s(&p["name"])))
                || array(&p["records"])
                    .iter()
                    .any(|v| v["owner_controlled"] == true || v["hub"]["owner_controlled"] == true)
        })
        .map(|p| s(&p["id"]))
        .collect();
    let sent = if box_.supports("sent_snapshot") {
        box_.read(Read::SentSnapshot)?
    } else {
        Value::Array(vec![])
    };
    let triage = Triage::new(
        persons.clone(),
        &account,
        cfg,
        &r.environment.tables,
        r.rows("tasks"),
        &sent,
    );
    let mut latest_sent_by_thread = BTreeMap::<_, SentMessage>::new();
    for item in array(&sent) {
        let conversation = s(&item["conversationId"]);
        if !conversation.is_empty()
            && !truth(&item["isDraft"])
            && address(&item["from"]) == account
            && let Some(sent) = SentMessage::new(item)
            && latest_sent_by_thread
                .get(conversation)
                .is_none_or(|latest| sent.at > latest.at)
        {
            latest_sent_by_thread.insert(conversation, sent);
        }
    }
    let mut no_task = object([]);
    let mut retained: Vec<_> = previous["no_task"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| {
            crate::gates::instant_micros(&v["receivedDateTime"])
                .filter(|at| *at >= now - AGE && *at <= now)
                .map(|at| (at, k.clone(), v.clone()))
        })
        .collect();
    retained.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    for (_, key, value) in retained {
        no_task[key] = value;
    }
    let mut state = Intake {
        now,
        clock: r.clock_value.clone(),
        live: truth(&live).then(|| instant(&live)),
        retained: array(&previous["unmapped"])
            .iter()
            .map(|m| (key(m), m))
            .collect(),
        registered: persons
            .iter()
            .flat_map(|p| array(&p["emails"]).iter().map(|v| s(v).to_owned()))
            .collect(),
        pending: IndexMap::new(),
        fresh_predecessors: vec![],
        covered: IndexMap::new(),
        exits: IndexMap::new(),
        no_task,
        holds: array(&previous["unmapped"])
            .iter()
            .filter(|m| {
                truth(&m["conversationId"])
                    && m["intake_reason"] == ATTACHMENTS
                    && !m["checked_at"].is_null()
                    && !m["attachment_issues"].is_null()
            })
            .map(|m| {
                (
                    s(&m["conversationId"]).into(),
                    fields(m, &["checked_at", "attachment_issues"]),
                )
            })
            .collect(),
        notices: vec![],
        notice_keys: BTreeSet::new(),
        notice_count: previous["machine_notice_count"].as_i64().unwrap_or(0),
        bounces: vec![],
        bounce_keys: BTreeSet::new(),
        bounce_failures: BTreeMap::new(),
        triage,
        budget: cfg["automation"]["max_new_tasks_per_tick"]
            .as_i64()
            .unwrap_or(4),
        account: account.clone(),
        coverage: None,
        previous_covered: array(&previous["covered"])
            .iter()
            .map(|row| (key(row), row))
            .collect(),
        observations: None,
        paused_status: None,
        reads: ThreadReads::default(),
        retry_error: None,
    };
    // Incomplete notices share historical NDR retry clocks and are never
    // counted twice. Only the legacy catch-all bucket can add to the count.
    let mut old_machine = vec![];
    for bucket in ["machine_notices", "bounces"] {
        let count_notice = bucket == "bounces";
        for m in array(&previous[bucket]) {
            if !incomplete_machine(m) && (!count_notice || !failure(m)) {
                state.notice(m, count_notice);
                continue;
            }
            if m.get("read_failed_at").is_some() || m.get("read_error_reported_at").is_some() {
                state.bounce_failures.insert(
                    key(m),
                    fields(
                        m,
                        &[
                            "read_error_reported_at",
                            "read_mailbox_alarm_status",
                            "read_transition_reported_at",
                            "read_failed_at",
                            "read_failure_status",
                            "read_failure_cooldown",
                            "read_denial_continued",
                            "read_quiet_retry",
                        ],
                    ),
                );
            }
            old_machine.push(RetainedMachine {
                row: m,
                count_notice,
            });
        }
    }
    let mut new_bounces = vec![];
    let mut denied = state
        .retained
        .values()
        .copied()
        .chain(old_machine.iter().map(|item| item.row))
        .filter(|row| auth_failed(row) && row["read_isolation_confirmed"] != true)
        .filter_map(|row| row["conversationId"].as_str());
    state.reads.multiple_denials = denied
        .next()
        .is_some_and(|first| denied.any(|id| id != first));
    incoming.retain(|m| state.in_window(m) && !truth(&m["isDraft"]));
    let identities = incoming
        .iter()
        .map(|m| digest(&message_key(m)))
        .collect::<Result<Vec<_>, _>>()?;
    let routine_rechecks: BTreeSet<_> = state
        .retained
        .iter()
        .filter_map(|(k, m)| {
            if m["intake_reason"] == SUPERSEDED {
                return Some(k.clone());
            }
            if m["intake_reason"] != "owner-controlled"
                || latest_sent_by_thread
                    .get(s(&m["conversationId"]))
                    .is_some_and(|sent| sent.at > instant(&m["receivedDateTime"]))
            {
                return None;
            }
            let owners = array(&m["owner_ids"]);
            let controlled = if owners.is_empty() {
                // Legacy rows can still establish a directly controlled sender.
                let sender = address(&m["from"]);
                persons.iter().any(|p| {
                    controlled_ids.contains(s(&p["id"]))
                        && array(&p["emails"]).iter().any(|a| a == &sender)
                })
            } else {
                owners.iter().any(|id| controlled_ids.contains(s(id)))
            };
            controlled.then(|| k.clone())
        })
        .collect();
    let [fresh, retries, arrivals, retained] = intake_order(
        incoming.iter().zip(&identities).map(|(m, id)| {
            let k = key(m);
            let prior = state.retained.get(&k).copied();
            (
                id.as_str(),
                state.registered.contains(&address(&m["from"])),
                state.retained.contains_key(&k)
                    || state.holds.contains_key(s(&m["conversationId"])),
                match prior {
                    _ if routine_rechecks.contains(&k) => ReadPriority::Routine,
                    Some(row)
                        if auth_failed(row) && number(&row["read_failure_cooldown"]) == RECHECK =>
                    {
                        ReadPriority::Isolated
                    }
                    Some(row) if auth_backoff(row) => ReadPriority::Backoff,
                    Some(row) if auth_failed(row) && row["read_denial_continued"].is_boolean() => {
                        ReadPriority::Repeat
                    }
                    Some(row) if auth_failed(row) => ReadPriority::AuthRetry,
                    Some(row) if row["auth_deferred"] == true => ReadPriority::Resume,
                    _ => ReadPriority::Normal,
                },
                prior.filter(|row| auth_failed(row)).and_then(last_attempt),
            )
        }),
        options.previous.iter().map(String::as_str),
    );
    let fresh_registered: BTreeSet<_> = fresh
        .iter()
        .filter(|&&i| state.registered.contains(&address(&incoming[i]["from"])))
        .map(|&i| key(&incoming[i]))
        .filter(|k| !state.retained.contains_key(k))
        .collect();
    let fresh_end = fresh.len();
    let registered_end = fresh_end + retries.len();
    let arrivals_end = registered_end + arrivals.len();
    let others = arrivals.into_iter().chain(retained);
    let unregistered: Vec<_> = fresh
        .iter()
        .copied()
        .chain(others.clone())
        .filter(|&i| !state.registered.contains(&address(&incoming[i]["from"])))
        .map(|i| incoming[i].clone())
        .collect();
    let mut subject_index = super::subjects::Index::new();
    let mut uploads = vec![];
    let mut listings = object([]);
    let mut seen: BTreeMap<String, Readback> = BTreeMap::new();
    let mut failed_threads = BTreeMap::<String, Value>::new();
    let mut awaiting_readback = BTreeMap::<&str, IndexMap<String, &Value>>::new();
    let mut order = fresh.into_iter().chain(retries).chain(others).enumerate();
    let mut waiting_for_success = std::collections::VecDeque::new();
    let mut after_bounces = false;
    loop {
        let i = if let Some((index, i)) = order.next() {
            if [fresh_end, registered_end, arrivals_end].contains(&index) {
                state.uploads(&mut uploads, r, box_, inputs, &mut listings, ports)?;
            }
            i
        } else {
            // Even the last historical lookup can be the first successful
            // read. Revisit sleeping rows at most once.
            if !after_bounces {
                state.uploads(&mut uploads, r, box_, inputs, &mut listings, ports)?;
                state.finish_bounces(&mut old_machine, &new_bounces, r.now, box_, ports)?;
                after_bounces = true;
            }
            let Some(i) = waiting_for_success.pop_front() else {
                break;
            };
            i
        };
        let m = std::mem::take(&mut incoming[i]);
        let k = message_key(&m);
        let identity = &identities[i];
        if state.no_task.get(identity).is_some() {
            continue;
        }
        // Local dispositions must still make progress after the last timed read.
        let failed = failure(&m);
        let row_key = key(&m);
        let prior = state
            .retained
            .get(&row_key)
            .copied()
            .filter(|row| row["conversationId"] == m["conversationId"])
            .unwrap_or(&m);
        let reason = s(&prior["intake_reason"]);
        if !failed && reason == AGED {
            let checked = prior
                .get("checked_at")
                .filter(|v| v.is_number())
                .unwrap_or(&r.clock_value);
            if r.now - number(checked) < AUDIT_SECONDS {
                state.remember(
                    prior,
                    AGED,
                    fields(prior, &ANNOTATIONS),
                    false,
                    object([("checked_at", checked.clone())]),
                )?;
            } else {
                state.record_exit(
                    prior,
                    "90-day AGED retention limit",
                    object([("aged_from", prior["aged_from"].clone())]),
                );
            }
            continue;
        }
        let conversation = s(&m["conversationId"]);
        if !failed && reason == SUPERSEDED {
            if state.covered(prior, r)? {
                continue;
            }
            if let Some(answer) = latest_sent_by_thread.get(conversation)
                && answer.at > instant(&prior["receivedDateTime"])
            {
                state.no_task(prior, ANSWERED, object([("sent", answer.id.clone())]))?;
                continue;
            }
        }
        if !failed && !INTAKE_HOLDS.contains(&reason) && triage::confirmation(s(&m["subject"])) {
            let editorial = state.triage.classify(&m, Some(""));
            if editorial["category"] == "editorial-action" {
                state.remember(&m, "editorial-action", editorial, false, object([]))?;
                continue;
            }
        }
        if !failed {
            let sender = address(&m["from"]);
            if machine(&sender) {
                if state.registered.contains(&sender) {
                    if INTAKE_HOLDS.contains(&reason) {
                        state.defer(prior, reason, object([]))?;
                    } else {
                        state.remember(prior, REGISTERED_MACHINE, object([]), false, object([]))?;
                    }
                    continue;
                }
                if !ATTENTION_CATEGORIES.contains(&s(&prior["category"]))
                    && !INTAKE_HOLDS.contains(&reason)
                    && !THREAD_EVIDENCE.iter().any(|&flag| truth(&prior[flag]))
                {
                    let counted = truth(&previous["through"])
                        && reason.is_empty()
                        && instant(&m["receivedDateTime"]) <= instant(&previous["through"]);
                    state.notice(&m, !counted);
                    continue;
                }
            }
            let old = instant(&m["receivedDateTime"]) < now - AGE;
            if old && local_expiry(reason) {
                state.remember(prior, reason, object([]), false, object([]))?;
                continue;
            }
            if let Some(details) = state.excluded(&m) {
                if INTAKE_HOLDS.contains(&reason) {
                    state.defer(prior, reason, object([]))?;
                    continue;
                }
                let reason = match reason {
                    "" | "tick budget; retained" | "bounded; retained" => AUTOMATED,
                    other => other,
                };
                state.remember(&m, reason, details, false, object([]))?;
                continue;
            }
            // A completed read needs no additional budget for other rows.
            if let Some(readback) = seen.get(conversation) {
                if readback.selected != k && !state.pending.contains_key(&row_key) {
                    state.superseded(
                        &m,
                        prior,
                        readback,
                        "another incoming message selected for this conversation",
                        r,
                    )?;
                }
                continue;
            }
            if state.pending.get(&row_key).is_some_and(|row| {
                row["intake_reason"] == MISSING_READBACK
                    && row["conversationId"] == m["conversationId"]
            }) {
                continue;
            }
            if let Some(failure) = failed_threads.get(conversation) {
                state.read_failed(prior, failure.clone())?;
                continue;
            }
            if !conversation.is_empty()
                && let Some(&row) = state.retained.get(&row_key)
                && row["conversationId"] == m["conversationId"]
            {
                awaiting_readback
                    .entry(s(&row["conversationId"]))
                    .or_default()
                    .insert(row_key.clone(), row);
            }
            // A recovery can wake a speculative retry after the short interval.
            // Confirmed six-hour isolation always keeps its own clock.
            let waiting = reason == READ_FAILED
                && auth_failed(prior)
                && prior["read_isolation_confirmed"] != true
                && ((retry_delay(prior) == RECHECK
                    && state.registered.contains(&address(&prior["from"])))
                    || (auth_backoff(prior)
                        && last_attempt(prior).is_some_and(|at| r.now - at >= FAILURE_RECHECK)));
            if read_paused(prior, r.now) && !(waiting && state.reads.other_success(conversation)) {
                if waiting && !after_bounces {
                    incoming[i] = m;
                    waiting_for_success.push_back(i);
                } else {
                    state.defer(prior, BUDGET_REASONS[0], object([]))?;
                }
                continue;
            }
            if reason == SUPERSEDED && state.holds.contains_key(conversation) {
                state.defer(prior, BUDGET_REASONS[0], object([]))?;
                continue;
            }
            if routine_rechecks.contains(&row_key)
                && !prior["checked_at"].is_null()
                && r.now - number(&prior["checked_at"]) < RECHECK
            {
                state.defer(prior, reason, object([]))?;
                continue;
            }
        }
        // A boundary replay can supply a recipient, but must not move a
        // previously failed lookup ahead of untried historical bounces.
        if failed && state.bounce_failures.contains_key(&row_key) {
            new_bounces.push(m);
            continue;
        }
        let ready = ports.allow("mailbox-intake", identity);
        if failed {
            new_bounces.push(if ready {
                state.enrich(&m, box_, false, false)?
            } else {
                m
            });
            continue;
        }
        if !ready
            || state.reads_paused()
            || state.reads.probe_for.is_some() && repeated_refusal(prior)
        {
            state.defer(prior, BUDGET_REASONS[0], state.deferral_details())?;
            continue;
        }
        if address(&m["from"]) == account {
            state.no_task(&m, "mailbox owner is the sender", object([]))?;
            continue;
        }
        let checked = number(&prior["checked_at"]);
        if UNRESOLVABLE.contains(&reason)
            && !prior["checked_at"].is_null()
            && r.now - checked < RECHECK
        {
            state.defer(prior, reason, object([]))?;
            continue;
        }
        let conversation = conversation.to_owned();
        if conversation.is_empty() {
            state.remember(
                &m,
                "missing conversation identity",
                object([]),
                false,
                object([]),
            )?;
            continue;
        }
        if let Some(hold) = state.holds.get(&conversation).cloned()
            && r.now - number(&hold["checked_at"]) < RECHECK
        {
            state.remember(&m, ATTACHMENTS, object([]), false, hold)?;
            continue;
        }
        if state.budget <= 0 {
            state.defer(
                prior,
                "bounded; retained",
                object([(
                    "category_reason",
                    string("New reply task limit reached for this tick"),
                )]),
            )?;
            continue;
        }
        let changed = reason == UNREGISTERED
            && (prior["sender_registered"] == true)
                != state.registered.contains(&address(&prior["from"]));
        if [UNREGISTERED, REFUSAL].contains(&reason)
            && !prior["checked_at"].is_null()
            && r.now - checked < RECHECK
            && !changed
        {
            if reason == UNREGISTERED
                && instant(&m["receivedDateTime"]) >= now - AGE
                && state.covered(&m, r)?
            {
                continue;
            }
            state.defer(prior, reason, object([]))?;
            continue;
        }
        let thread = match state.read_thread(box_, &conversation) {
            Ok(v) => v,
            Err(e) if e.is_a("UnsupportedThreadAttachments") => {
                let hold = object([
                    ("checked_at", r.clock_value.clone()),
                    ("attachment_issues", e.summary["attachments"].clone()),
                ]);
                state.holds.insert(conversation.clone(), hold.clone());
                state.remember(&m, ATTACHMENTS, object([]), false, hold)?;
                continue;
            }
            Err(e)
                if !e.is_interruption()
                    && (e.is_a("OSError") || e.is_a("HTTPException") || e.is_a("ValueError")) =>
            {
                let failure = state.failure_fields(&e, prior, ReadKind::Thread);
                failed_threads.insert(conversation, failure.clone());
                state.read_failed(prior, failure)?;
                state.report_error(e, Some(prior), false);
                continue;
            }
            Err(e) => return Err(e),
        };
        state.holds.remove(&conversation);
        let actual: Vec<_> = array(&thread)
            .iter()
            .filter(|v| {
                !truth(&v["isDraft"])
                    && state.in_window(v)
                    && address(&v["from"]) != account
                    && !failure(v)
                    && !machine(&address(&v["from"]))
                    && state.excluded(v).is_none()
            })
            .cloned()
            .collect();
        let sent: Vec<_> = array(&thread)
            .iter()
            .filter(|v| !truth(&v["isDraft"]) && address(&v["from"]) == account)
            .collect();
        let mut evidence = object([]);
        if !sent.is_empty() {
            evidence["thread_has_sent"] = true.into();
        }
        let actual_keys: BTreeSet<_> = actual.iter().map(key).collect();
        let latest = actual
            .iter()
            .rev()
            .max_by_key(|v| instant(&v["receivedDateTime"]))
            .cloned()
            .unwrap_or(Value::Null);
        let selected_prior = state
            .retained
            .get(&key(&latest))
            .copied()
            .filter(|row| row["conversationId"] == m["conversationId"]);
        // A missing successor still gives us the predecessor's recheck.
        // Only reuse this partial read when the selection cannot stage.
        if !actual_keys.contains(&row_key)
            && !selected_prior.is_some_and(|row| row["intake_reason"] == SUPERSEDED)
        {
            state.remember(&m, MISSING_READBACK, object([]), false, evidence)?;
            continue;
        }
        let latest_key = message_key(&latest);
        if actual.iter().any(|v| {
            message_key(v) != latest_key && state.registered.contains(&address(&v["from"]))
        }) {
            evidence["superseded_registered"] = true.into();
        }
        let latest_sent = sent
            .iter()
            .rev()
            .filter(|v| truth(&v["sentDateTime"]))
            .max_by_key(|v| instant(&v["sentDateTime"]))
            .copied();
        let answer = latest_sent.and_then(SentMessage::new);
        let newest = latest_sent_by_thread
            .get(conversation.as_str())
            .filter(|snapshot| answer.as_ref().is_none_or(|m| snapshot.at > m.at))
            .cloned()
            .or_else(|| answer.clone());
        let readback = seen.entry(conversation.clone()).or_insert(Readback {
            selected: latest_key,
            sent: newest,
            actual_keys,
        });
        // A later group can complete a read after an earlier cooldown was queued.
        for (earlier_key, earlier) in awaiting_readback
            .remove(conversation.as_str())
            .into_iter()
            .flatten()
        {
            let earlier_id = message_key(earlier);
            if earlier_id == k || state.pending.shift_remove(&earlier_key).is_none() {
                continue;
            }
            if earlier_id != readback.selected {
                state.superseded(
                    earlier,
                    earlier,
                    readback,
                    "another incoming message selected for this conversation",
                    r,
                )?;
            }
        }
        if k != readback.selected {
            state.superseded(
                &m,
                prior,
                readback,
                "newer incoming message selected for this conversation",
                r,
            )?;
        }
        // A partial recheck can omit the successor. It cannot make a
        // previously superseded message eligible for a reply again.
        if let Some(prior) = selected_prior {
            if prior["intake_reason"] == AGED {
                continue;
            }
            if prior["intake_reason"] == SUPERSEDED {
                state.superseded(
                    &latest,
                    prior,
                    readback,
                    "newer incoming message selected for this conversation",
                    r,
                )?;
                continue;
            }
        }
        let sender = address(&latest["from"]);
        if !truth(&latest["internetMessageId"]) {
            state.remember(
                &latest,
                "missing Internet Message-ID",
                object([]),
                false,
                evidence,
            )?;
            continue;
        }
        if state.covered(&latest, r)? {
            continue;
        }
        let mut person = persons
            .iter()
            .find(|p| array(&p["emails"]).iter().any(|a| a == &sender))
            .cloned();
        let mut linked = Value::Null;
        let mut evidence_checked = true;
        if person.is_none() && box_.supports("match_inbound_sent") {
            match if box_.supports("native_matching") {
                subject_index.link(
                    (&latest, &options.datetime, identity),
                    (&persons, &mut state.triage.subjects, &unregistered),
                    r,
                    box_,
                    ports,
                )
            } else {
                box_.read(Read::MatchSent {
                    message: latest.clone(),
                    persons: persons.clone(),
                    datetime: options.datetime.clone(),
                    subjects: state.triage.subjects.clone(),
                })
            } {
                Ok(v) => {
                    linked = v;
                    if !linked.is_null() {
                        person = Some(linked["person"].clone());
                    }
                }
                Err(e) if e.is_a("SentSubjectsDeferred") => {
                    state.remember(
                        &latest,
                        s(&e.summary["intake_reason"]),
                        object([("category_reason", e.summary["message"].clone())]),
                        false,
                        evidence,
                    )?;
                    continue;
                }
                Err(e) if !e.is_interruption() => {
                    if mailbox_failure(&e).is_some() {
                        evidence["checked_at"] = r.clock_value.clone();
                        merge(
                            &mut evidence,
                            &state.failure_fields(&e, &latest, ReadKind::Sent),
                        );
                        state.remember(&latest, READ_FAILED, object([]), false, evidence)?;
                        state.report_error(e, Some(&latest), false);
                        continue;
                    }
                    evidence_checked = false;
                }
                Err(e) => return Err(e),
            }
        }
        let known = person.as_ref().is_some_and(history) && sent.is_empty();
        if person.is_none() || (sent.is_empty() && !known && linked.is_null()) {
            if instant(&latest["receivedDateTime"]) >= now - AGE && state.covered(&latest, r)? {
                continue;
            }
            let details = if person.is_some() {
                object([(
                    "category_reason",
                    string("Registered sender has no current thread Sent mail or registry history"),
                )])
            } else {
                object([])
            };
            evidence["checked_at"] = r.clock_value.clone();
            evidence["evidence_checked"] = evidence_checked.into();
            evidence["sender_registered"] = state.registered.contains(&sender).into();
            state.remember(&latest, UNREGISTERED, details, false, evidence)?;
            continue;
        }
        let person = person.unwrap_or(Value::Null);
        if let Some(sent) = &answer
            && sent.at > instant(&latest["receivedDateTime"])
        {
            state.no_task(&latest, ANSWERED, object([("sent", sent.id.clone())]))?;
            continue;
        }
        let mut contacts = contacts(array(&thread), &account);
        let subject_link = linked["match"] == "subject-within-90-days";
        let linked_contacts = if linked.is_null() {
            BTreeSet::new()
        } else {
            recipients(&linked["sent"])
        };
        if subject_link {
            contacts.extend(linked_contacts.clone());
            contacts.remove(&account);
        }
        let mut owners: Vec<_> = persons
            .iter()
            .filter(|p| array(&p["emails"]).iter().any(|a| contacts.contains(s(a))))
            .map(|p| p["id"].clone())
            .collect();
        if !owners.contains(&person["id"]) {
            owners.push(person["id"].clone());
        }
        owners.sort_by(|a, b| s(a).cmp(s(b)));
        owners.dedup();
        if owners.iter().any(|id| controlled_ids.contains(s(id))) {
            for inbound in &actual {
                let inbound_key = key(inbound);
                // A new linked alias takes the hold. Its registered Inbox
                // predecessors keep their own superseded disposition.
                if !linked.is_null()
                    && selected_prior.is_none()
                    && fresh_registered.contains(&inbound_key)
                {
                    continue;
                }
                if message_key(inbound) != readback.selected
                    && let Some(prior) = state.retained.get(&inbound_key).copied()
                {
                    if prior["intake_reason"] != AGED
                        && !state.pending.contains_key(&inbound_key)
                        && message_key(inbound) != k
                    {
                        state.superseded(
                            inbound,
                            prior,
                            readback,
                            "another incoming message selected for this conversation",
                            r,
                        )?;
                    }
                    continue;
                }
                if latest_sent.is_none_or(|v| {
                    instant(&inbound["receivedDateTime"]) >= instant(&v["sentDateTime"])
                }) {
                    state.remember(
                        inbound,
                        "owner-controlled",
                        object([]),
                        false,
                        object([
                            ("checked_at", r.clock_value.clone()),
                            ("owner_ids", Value::Array(owners.clone())),
                        ]),
                    )?;
                }
            }
            continue;
        }
        let mut details = if !linked.is_null() {
            let mut v = category("linked-reply", "Linked to our Sent message");
            v["contact_id"] = person["id"].clone();
            if truth(&linked["task_id"]) {
                v["task_id"] = linked["task_id"].clone();
            }
            v
        } else {
            object([])
        };
        let mut all_contacts = contacts.clone();
        all_contacts.extend(linked_contacts);
        all_contacts.remove(&account);
        if state.triage.blocked(
            &all_contacts,
            &owners,
            s(&latest["from"]["emailAddress"]["name"]),
        ) {
            details["category_reason"] = string("Active table-3 refusal in the conversation");
            state.remember(
                &latest,
                REFUSAL,
                details,
                false,
                object([("checked_at", r.clock_value.clone())]),
            )?;
            continue;
        }
        if instant(&latest["receivedDateTime"]) < now - AGE {
            details["category_reason"] = string("Inbound message is older than 14 days");
            state.remember(
                &latest,
                AGED,
                details,
                false,
                object([("checked_at", r.clock_value.clone())]),
            )?;
            continue;
        }
        if state.covered(&latest, r)? {
            continue;
        }
        let link = object([
            ("thread_id", string(&conversation)),
            (
                "latest_inbound_message_id",
                latest["internetMessageId"].clone(),
            ),
        ]);
        let mut i = link.clone();
        i["automation_contract"] = 1.into();
        if let Some(sent) = latest_sent {
            i["latest_sent_message_id"] = sent["internetMessageId"].clone();
        }
        i["thread"] = thread;
        i["owner_ids"] = Value::Array(owners);
        i["user_decision_ever"] = false.into();
        let introduced = crate::delivery::mathesis::introduced(
            &i["thread"],
            &account,
            crate::delivery::mathesis::base_url(&r.environment.config),
        );
        i["mathesis_introduced"] = if truth(&introduced) {
            introduced
        } else {
            false.into()
        };
        i["mailbox_observation"] = object([
            ("email", string(&sender)),
            ("at", latest["receivedDateTime"].clone()),
            ("message_id", latest["internetMessageId"].clone()),
            (
                "evidence_ref",
                string(format!("graph:inbox:{}", s(&latest["id"]))),
            ),
        ]);
        let mut instructions = format!(
            "Read the complete current thread. Decide whether any reply is needed. Complete useful research, ask genuine user decisions, preserve user drafts and classify confirmed independent publication for automatic manuscript preparation. Return exact routing. {}",
            include_str!("../reply_owner_rule.txt").trim_end_matches('\n')
        );
        if known {
            let context = if box_.supports("sent_messages_to") {
                match box_.read(Read::SentTo(sender.clone())) {
                    Ok(value) => value,
                    Err(e) if !e.is_interruption() => {
                        if let Some(status) = mailbox_failure(&e) {
                            state.paused_status = Some(status);
                            state.report_error(e, None, false);
                        }
                        Value::Null
                    }
                    Err(e) => return Err(e),
                }
            } else {
                Value::Null
            };
            i["prior_context"] = if truth(&context) {
                context
            } else {
                string("registry-only")
            };
            instructions = format!(
                "This is a new conversation from a known correspondent. The current conversation has no Sent item; use the prior context when present and the registry when it is registry-only. {instructions}"
            );
        }
        if !linked.is_null() {
            i["linked_sent_message_id"] = linked["sent"]["internetMessageId"].clone();
            if let Some(alias) = if subject_link {
                None
            } else {
                alias(&latest, &linked["sent"], &persons, &account)
            } {
                i["registry_proposal_hint"] = object([
                    ("email", string(&sender)),
                    ("name", alias["name"].clone()),
                    ("contact_id", alias["id"].clone()),
                    (
                        "evidence_ref",
                        string(format!("graph:inbox:{}", s(&latest["id"]))),
                    ),
                    (
                        "reason",
                        string(
                            "Incoming sender matches a recipient of our linked Sent message; register this alias after review.",
                        ),
                    ),
                ]);
                instructions = format!(
                    "The sender address is an unregistered alias linked to our Sent message. Preserve the reply task for the registered owner and return routing.registry_proposal with this exact alias and evidence so the operator can register it. {instructions}"
                );
            } else {
                instructions = format!(
                    "The unregistered sender is linked to our Sent message, but cannot be uniquely matched to a recipient. Preserve the reply task for the registered owner; do not infer an alias from the task owner. {instructions}"
                );
            }
        }
        i["instructions"] = string(instructions);
        let request =
            crate::envelopes::build_request("reply", &link, s(&person["id"]), i, &options.binding)?;
        if r.rows("tasks").iter().any(|v| v["id"] == request["id"]) {
            let mut details = category("covered", "Inbound message already has an intake task");
            details["task_id"] = request["id"].clone();
            state.remember(&latest, "covered", details, true, object([]))?;
        } else {
            state.stage(
                (&latest, &latest, request, false),
                r,
                box_,
                inputs,
                &mut listings,
                &mut uploads,
            )?;
        }
    }
    state.uploads(&mut uploads, r, box_, inputs, &mut listings, ports)?;
    // Another priority group can stage a covering reply after the retained row.
    let mut candidates: Vec<_> = state
        .pending
        .iter()
        .filter(|(k, m)| m["intake_reason"] == AGED || state.retained.contains_key(*k))
        .map(|(k, m)| (k.clone(), m.clone()))
        .collect();
    let mut included: BTreeSet<_> = candidates.iter().map(|(k, _)| k.clone()).collect();
    for row in array(&previous["unmapped"]) {
        let k = key(row);
        if included.insert(k.clone()) && state.in_window(row) && !truth(&row["isDraft"]) {
            candidates.push((k, row.clone()));
        }
    }
    for (_, m) in candidates {
        state.covered(&m, r)?;
    }
    for (m, reason) in std::mem::take(&mut state.fresh_predecessors) {
        let k = key(&m);
        if state.pending.contains_key(&k) || state.covered.contains_key(&k) {
            continue;
        }
        let readback = &seen[s(&m["conversationId"])];
        let selected = canonical(&readback.selected)?;
        if state.pending.get(&selected).is_some_and(|row| {
            row["conversationId"] == m["conversationId"]
                && !state.registered.contains(&address(&row["from"]))
        }) {
            state.retain_predecessor(&m, &m, readback)?;
        } else {
            state.no_task(
                &m,
                reason,
                object([("selected", readback.selected.clone())]),
            )?;
        }
    }
    // A local lead can consume no read. Only a successful different
    // conversation after this tick's repeated denial proves isolation.
    for (k, row) in &mut state.pending {
        let id = s(&row["conversationId"]);
        if failed_threads.contains_key(id)
            && state.reads.other_success(id)
            && auth_failed(row)
            && state.retained.get(k).is_some_and(|prior| {
                prior["conversationId"] == row["conversationId"]
                    && prior["read_quiet_retry"] == true
                    && prior["read_failure_status"] == row["read_failure_status"]
            })
        {
            row["read_failure_cooldown"] = (RECHECK as i64).into();
            row["read_isolation_confirmed"] = true.into();
            remove(row, "read_denial_continued");
            remove(row, "read_quiet_retry");
        }
    }
    // Canonical identity also orders the [conversation, time] fallback against
    // string IDs. Reserve space for undated evidence before trimming old dates.
    state
        .notices
        .sort_by_cached_key(|m| (s(&m["receivedDateTime"]).to_owned(), key(m)));
    if state.notices.len() > 20 {
        let undated = state
            .notices
            .partition_point(|m| s(&m["receivedDateTime"]).is_empty())
            .min(20);
        state
            .notices
            .drain(undated..undated + state.notices.len() - 20);
    }
    let exits = audit_history(&previous["exit_audit"], state.exits);
    let mut payload = object([
        ("through", string(cutoff)),
        ("account", string(account)),
        (
            "unmapped",
            Value::Array(state.pending.into_values().collect()),
        ),
        ("bounce_count", state.bounces.len().into()),
        ("bounces", Value::Array(state.bounces)),
        ("intake_audited", true.into()),
        ("no_task", state.no_task),
        (
            "covered",
            audit_history(&previous["covered"], state.covered),
        ),
        ("machine_notice_count", state.notice_count.into()),
        ("machine_notices", Value::Array(state.notices)),
    ]);
    if truth(&exits) {
        payload["exit_audit"] = exits;
    }
    r.set_state("mailbox", payload)?;
    ports.save(&r.tables)?;
    state.retry_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod regressions;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_address_rejects_every_proper_prefix_and_suffix() {
        let address = "fern-new@example.invalid";
        assert!(whole_address(address, address));
        for (at, _) in address.char_indices().skip(1) {
            let (prefix, suffix) = address.split_at(at);
            assert!(!whole_address(address, prefix), "{prefix}");
            assert!(!whole_address(address, suffix), "{suffix}");
        }
    }

    #[test]
    fn diagnostic_punctuation_delimits_a_planned_address() {
        let address = "briar@example.invalid";
        for c in '!'..='~' {
            let extends_local = c.is_ascii_alphanumeric() || "._-+'".contains(c);
            assert_eq!(
                whole_address(&format!("user{c}{address}"), address),
                !extends_local,
                "{c}"
            );
        }
    }

    #[test]
    fn smtp_failures_break_address_header_folds_only() {
        let planned = [string("briar@example.invalid")];
        let mentions = |header: &str, continuation: &str| {
            let mut notice = object([]);
            notice["body"]["content"] = string(format!(
                "{header}: old@example.invalid,\r\n\t{continuation} briar@example.invalid"
            ));
            mentions_planned_recipient(&notice, &planned)
        };
        for status in ["421", "552", "4.4.1", "5.2.2", "smtp; 5.7.123"] {
            for header in ["To", "CC", "Bcc", "Reply-To", "> Cc"] {
                assert!(mentions(header, status), "{header}, {status}");
            }
            assert!(!mentions("Received", status), "{status}");
        }
        for text in ["", "250", "2451", "5100"] {
            assert!(!mentions("To", text), "{text}");
        }
        let mut notice = object([]);
        notice["body"]["content"] = string("To: old@example.invalid\n\u{a0}briar@example.invalid");
        assert!(mentions_planned_recipient(&notice, &planned));
    }

    #[test]
    fn omitting_a_bounce_requires_consistent_diagnostics_across_line_breaks() {
        let account = "sender@example.invalid";
        let old = "old@example.invalid";
        let mut notice = object([]);
        notice["from"]["emailAddress"]["address"] = string("postmaster@example.invalid");
        notice["dsn_fields"]["final-recipient"] = string(format!("rfc822; {old}"));
        for address in [old, "briar@example.invalid", "fin'old@example.invalid"] {
            for report in [
                format!("Your message to\r\n<{address}> couldn’t be delivered."),
                format!("{address}\nwasn't found at example.invalid."),
                format!("550 5.1.1 <{address}>... User unknown"),
                format!("X-Failed-Recipients: {address}"),
            ] {
                // A quoted original can name another correspondent without
                // reporting a failure for them.
                notice["body"]["content"] = string(format!("{report}\nTo: celyn@example.invalid"));
                assert_eq!(bounce_recipient(&notice, account).as_deref(), Some(old));
                assert_eq!(
                    unique_bounce_recipient(&notice, account).as_deref(),
                    (address == old).then_some(old),
                    "{report}"
                );
            }
        }
    }

    #[test]
    fn intake_order_prioritizes_previous_deferrals_within_each_group() {
        use ReadPriority::*;
        let groups = intake_order(
            [
                ("old-alias", false, true, Normal),
                ("old-known", true, true, Normal),
                ("fresh", true, false, Normal),
                ("alias", false, false, Normal),
                ("retry", true, true, Normal),
                ("delayed", false, true, Normal),
                ("next", true, false, Normal),
                ("visitor", false, false, Normal),
                ("owner", true, true, Routine),
                ("denied", true, true, AuthRetry),
                ("paused-alias", false, true, Resume),
                ("paused-known", true, true, Resume),
                ("denied-alias", false, true, AuthRetry),
            ]
            .map(|(key, registered, retained, priority)| {
                (key, registered, retained, priority, None)
            }),
            [
                "denied",
                "owner",
                "delayed",
                "visitor",
                "retry",
                "old-known",
                "absent",
            ],
        );
        assert_eq!(
            groups,
            [
                vec![11, 2, 6, 10],
                vec![4, 1, 9],
                vec![7, 3],
                vec![5, 0, 8, 12]
            ]
        );
    }

    #[test]
    fn intake_order_keeps_both_observations_of_a_retained_boundary_id() {
        let retained = BTreeSet::from(["replay", "retry"]);
        let candidates = ["retry", "replay", "fresh", "replay"];
        let groups = intake_order(
            candidates.map(|id| (id, true, retained.contains(id), ReadPriority::Normal, None)),
            ["replay"],
        );
        assert_eq!(groups, [vec![2], vec![1, 3, 0], vec![], vec![]]);
    }

    #[test]
    fn expiry_requires_a_completed_check_or_an_informational_category() {
        let checked = object([
            ("evidence_checked", true.into()),
            ("sender_registered", false.into()),
        ]);
        let registered = object([
            ("evidence_checked", true.into()),
            ("sender_registered", true.into()),
        ]);
        // Legacy alias, known sender without history, later registration, service notice.
        assert!(!can_expire(UNREGISTERED, "person", false, &object([])));
        assert!(!can_expire(
            UNREGISTERED,
            "known-contact",
            true,
            &registered
        ));
        assert!(!can_expire(UNREGISTERED, "person", true, &checked));
        assert!(!can_expire(AUTOMATED, "service-notice", false, &object([])));
        assert!(can_expire(UNREGISTERED, "person", false, &checked));
        assert!(!can_expire(UNREGISTERED, "likely-contact", false, &checked));
        for category in ["bulk", "editorial-info"] {
            assert!(can_expire(AUTOMATED, category, false, &object([])));
            assert!(!can_expire(AUTOMATED, category, true, &object([])));
        }
        for flag in THREAD_EVIDENCE {
            let mut linked = checked.clone();
            linked[flag] = true.into();
            assert!(!can_expire(UNREGISTERED, "person", false, &linked));
        }
    }

    #[test]
    fn legacy_http_client_errors_without_recorded_bases_are_recoverable() {
        let error = |name: &str| StageError {
            summary: object([("type", string(name))]),
        };
        for kind in [
            "IncompleteRead",
            "RemoteDisconnected",
            "NotConnected",
            "InvalidURL",
            "UnknownProtocol",
            "UnknownTransferEncoding",
            "UnimplementedFileMode",
            "ImproperConnectionState",
            "CannotSendRequest",
            "CannotSendHeader",
            "ResponseNotReady",
            "BadStatusLine",
            "LineTooLong",
        ] {
            assert!(error(kind).is_a("HTTPException"), "{kind}");
            assert!(error(kind).is_a("Exception"), "{kind}");
        }
        for parent in [
            "OSError",
            "ConnectionError",
            "ConnectionResetError",
            "BadStatusLine",
        ] {
            assert!(error("RemoteDisconnected").is_a(parent), "{parent}");
        }
        assert!(error("CannotSendRequest").is_a("ImproperConnectionState"));
        assert!(!error("IncompleteRead").is_a("OSError"));
        assert!(!error("HTTPError").is_a("HTTPException"));
    }
}
