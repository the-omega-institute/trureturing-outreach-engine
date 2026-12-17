//! Discovery checkpoints. Starting a read does not spend an ambiguity attempt.
use super::{MAX_DISCOVERY_ATTEMPTS, RETRYABLE, deposition_id, pending};
use crate::{Error, Result, Value, gates::instant_micros, object, zenodo::Failure};

pub const SCHEMA: &str = "outreach.discovery.v1";
pub const CANDIDATE_SCHEMA: &str = "outreach.discovery-candidate.v1";
// Whole-discovery ceiling. The host reserves the creation window first.
const DISCOVERY_MS: u64 = 8 * 60 * 1000;
const MIN_DISCOVERY_MS: u64 = 60_000;
const INTERRUPTIONS_PER_ATTEMPT: u64 = 6;

pub(super) fn terminal(reason: &Value) -> bool {
    matches!(
        reason.as_str(),
        Some("newversion_draft_rejected" | "identity_mismatch" | "verification" | "ambiguous")
    )
}

/// Classify a saved candidate's fresh GET, never an observation of absence.
/// The adapter supplies the same normalized identity comparison as for a page.
/// Inherited draft metadata requires the existing parent and ownership gate.
pub fn candidate(input: &Value) -> &'static str {
    let record = &input["record"];
    let Some(id) = deposition_id(&input["candidate_id"]) else {
        return "identity_mismatch";
    };
    if deposition_id(&record["id"]) != Some(id) {
        return "identity_mismatch";
    }
    let matches = input["identity_matches"] == true;
    match record["submitted"].as_bool() {
        Some(true) if matches => "published",
        Some(false) if matches => "draft",
        Some(false)
            if super::newversion_candidate(
                &input["prior"],
                record,
                &input["original_record_id"],
                &input["versions"],
                input["revision"].as_str().unwrap_or_default(),
                input["note_id"].as_str().unwrap_or_default(),
            ) == super::NewversionDraft::Adopt =>
        {
            "draft"
        }
        _ => "identity_mismatch",
    }
}

fn counter(entry: &Value, key: &str) -> Option<u64> {
    entry.get(key).map_or(Some(0), Value::as_u64)
}

fn attempts(entry: &Value) -> Option<u64> {
    let attempts = counter(entry, "discovery_attempts")?;
    let discovery = &entry["discovery"];
    // Legacy workers charged at the start, including a job cancellation.
    let prepaid = discovery["reason"] == "running" && discovery["count_on_finish"] != true;
    Some(attempts.saturating_sub(u64::from(prepaid)))
}

pub(super) struct Resume {
    pub attempts: u64,
    pub transients: u64,
    pub interruptions: u64,
}

// Scheduling observes the missing finish before the next begin can persist it.
// Both paths must project exactly the same counters from the durable receipt.
pub(super) fn resume(entry: &Value) -> Option<Resume> {
    let old = &entry["discovery"];
    let mut counts = Resume {
        attempts: attempts(entry)?,
        transients: counter(entry, "discovery_transient_failures")?,
        interruptions: 0,
    };
    if old["reason"] == "running" && old["count_on_finish"] == true {
        counts.transients = counts.transients.saturating_add(1);
        counts.interruptions = counter(old, "interruptions")?.saturating_add(1);
        if counts
            .interruptions
            .is_multiple_of(INTERRUPTIONS_PER_ATTEMPT)
        {
            counts.attempts = counts.attempts.saturating_add(1);
        }
    }
    Some(counts)
}

fn remove(entry: &mut Value, key: &str) {
    entry.as_object_mut().unwrap().shift_remove(key);
}

fn begin(entry: &mut Value, mut detail: Value, stamp: &Value) -> Result<()> {
    let counts = resume(entry).ok_or_else(|| Error::new("Invalid discovery counts"))?;
    let old = &entry["discovery"];
    let previous = if old["reason"] == "running" || terminal(&old["previous_reason"]) {
        old.get("previous_reason")
    } else {
        old.get("reason")
    };
    if let Some(reason) = previous {
        detail["previous_reason"] = reason.clone();
    }
    for key in ["candidate_id", "error_class", "resume_after_cap"] {
        if let Some(value) = old.get(key) {
            detail[key] = value.clone();
        }
    }
    if counts.interruptions > 0 {
        detail["interruptions"] = counts.interruptions.into();
        detail["error_class"] = Failure::Timeout.class();
        entry["discovery_transient_failures"] = counts.transients.into();
    }
    if counts.attempts >= MAX_DISCOVERY_ATTEMPTS && super::allows_extra_read(entry) {
        detail["resume_after_cap"] = true.into();
    }
    if pending(entry) {
        entry["discovery_pending"] = true.into();
    } else {
        remove(entry, "discovery_pending");
    }
    detail["reason"] = "running".into();
    detail["count_on_finish"] = true.into();
    entry["discovery_attempts"] = counts.attempts.into();
    entry["discovery_attempted_at"] = stamp.clone();
    entry["discovery"] = detail;
    Ok(())
}

fn finish(entry: &mut Value, mut detail: Value, stamp: &Value, count_attempt: bool) -> Result<()> {
    let reason = detail["reason"].as_str().unwrap_or_default();
    let failure = match reason {
        "deadline" => Some(Failure::Timeout),
        "read_error" => Some(Failure::parse(&detail["error_class"]).unwrap_or(Failure::Reducer)),
        "newversion_waiting_inventory" => Failure::parse(&detail["error_class"]),
        _ => None,
    };
    let retryable = RETRYABLE.contains(&reason);
    let keep_empty = matches!(reason, "empty" | "too_young" | "newversion_no_draft");
    let success = reason.is_empty();
    let count = attempts(entry).ok_or_else(|| Error::new("Invalid discovery attempts"))?;
    if let Some(error) = failure {
        detail["error_class"] = error.class();
    }
    if failure.is_some_and(Failure::transient) {
        if let Some(id) = detail
            .get("candidate_id")
            .or_else(|| entry["discovery"].get("candidate_id"))
        {
            detail["candidate_id"] = deposition_id(id)
                .ok_or_else(|| Error::new("Invalid discovery candidate"))?
                .into();
        }
        let failures = counter(entry, "discovery_transient_failures")
            .ok_or_else(|| Error::new("Invalid transient count"))?;
        entry["discovery_transient_failures"] = failures.saturating_add(1).into();
        entry["discovery_attempted_at"] = stamp.clone();
        if terminal(&entry["discovery"]["previous_reason"]) {
            detail["previous_reason"] = entry["discovery"]["previous_reason"].clone();
        }
        if count >= MAX_DISCOVERY_ATTEMPTS && entry["discovery"]["resume_after_cap"] == true {
            detail["resume_after_cap"] = true.into();
        }
    } else {
        remove(&mut detail, "candidate_id");
        remove(entry, "discovery_transient_failures");
        if count_attempt {
            entry["discovery_attempts"] = count.saturating_add(1).into();
        }
    }
    if retryable && !terminal(&detail["previous_reason"]) {
        entry["discovery_pending"] = true.into();
    } else {
        remove(entry, "discovery_pending");
    }
    if count_attempt && !keep_empty && !success {
        remove(entry, "discovery_empty_at");
    }
    if !success {
        entry["phase"] = "needs_attention".into();
    }
    entry["discovery"] = detail;
    Ok(())
}

/// The host supplies clocks, existing evidence and the observed outcome.
/// This reducer never creates a deposition or grants a write permit.
pub fn request(input: &Value) -> Result<Value> {
    let mut entry = input["entry"].clone();
    let detail = input["discovery"].clone();
    let stamp = &input["observed_at"];
    if !entry.is_object() || !detail.is_object() || instant_micros(stamp).is_none() {
        return Err(Error::new("Invalid discovery checkpoint"));
    }
    let mut budget = input
        .get("remaining_ms")
        .map_or(Some(DISCOVERY_MS), Value::as_u64)
        .ok_or_else(|| Error::new("Invalid discovery clock"))?
        .min(DISCOVERY_MS);
    match input["operation"].as_str() {
        // No read was started. Leave even a prior running receipt untouched.
        Some("begin") if budget < MIN_DISCOVERY_MS => budget = 0,
        Some("begin") => begin(&mut entry, detail, stamp)?,
        Some("finish") if entry["discovery"]["reason"] == "running" => {
            finish(&mut entry, detail, stamp, true)?
        }
        // A complete inventory authorized creation, but the host could no
        // longer fit the POST. Keep the original empty clock and retry.
        Some("defer")
            if entry["discovery"]["reason"] == "running"
                && matches!(
                    detail["reason"].as_str(),
                    Some("empty" | "newversion_no_draft")
                ) =>
        {
            finish(&mut entry, detail, stamp, false)?
        }
        Some("post") => finish(&mut entry, detail, stamp, false)?,
        _ => return Err(Error::new("Invalid discovery operation")),
    }
    if let Some(id) = entry["discovery"].get("candidate_id")
        && deposition_id(id).is_none()
    {
        return Err(Error::new("Invalid discovery candidate"));
    }
    Ok(object([
        ("schema", SCHEMA.into()),
        ("entry", entry),
        ("budget_ms", budget.into()),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::creation_recovery::due;
    use outreach_canon::parse;

    fn checkpoint(entry: Value, operation: &str, detail: &str) -> Value {
        let response = request(&object([
            ("operation", operation.into()),
            ("entry", entry),
            ("discovery", parse(detail).unwrap()),
            ("observed_at", "2026-02-01T00:00:00Z".into()),
            ("remaining_ms", 60_000.into()),
        ]))
        .unwrap();
        assert_eq!(response["budget_ms"], 60_000);
        response["entry"].clone()
    }

    fn start(count: u64) -> Value {
        checkpoint(
            object([
                ("phase", "creating".into()),
                ("requested_at", "2026-01-01T00:00:00Z".into()),
                ("discovery_attempts", count.into()),
            ]),
            "begin",
            "{}",
        )
    }

    #[test]
    fn short_job_budget_defers_before_begin_and_never_mutates_the_receipt() {
        let entry = start(2);
        for (remaining, expected) in [(0, 0), (59_999, 0), (60_000, 60_000), (900_000, 480_000)] {
            let response = request(&object([
                ("operation", "begin".into()),
                ("entry", entry.clone()),
                ("discovery", object([])),
                ("observed_at", "2026-02-02T00:00:00Z".into()),
                ("remaining_ms", remaining.into()),
            ]))
            .unwrap();
            assert_eq!(response["budget_ms"], expected);
            if expected == 0 {
                assert_eq!(response["entry"], entry);
            } else {
                assert_eq!(response["entry"]["discovery_transient_failures"], 1);
            }
        }
    }

    #[test]
    fn deferring_a_ready_creation_preserves_the_empty_witness_and_attempt_count() {
        for reason in ["empty", "newversion_no_draft"] {
            let mut entry = start(5);
            let empty = "2026-01-01T01:00:00Z";
            entry["discovery_empty_at"] = empty.into();
            for _ in 0..2 {
                entry = checkpoint(entry, "defer", &format!(r#"{{"reason":"{reason}"}}"#));
                assert_eq!(entry["discovery_attempts"], 5);
                assert_eq!(entry["discovery_empty_at"], empty);
                assert!(entry.get("creation_retry_attempted_at").is_none());
                assert!(entry.get("discovery_transient_failures").is_none());
                assert!(pending(&entry));
                entry = checkpoint(entry, "begin", "{}");
            }
            let failed = checkpoint(entry, "finish", r#"{"reason":"page_cap"}"#);
            assert_eq!(failed["discovery_attempts"], 6);
        }
    }

    #[test]
    fn interruption_after_a_timeout_uses_the_shared_transient_count() {
        let timed_out = checkpoint(start(0), "finish", r#"{"reason":"deadline"}"#);
        let interrupted = checkpoint(timed_out, "begin", "{}");
        assert!(!due(
            &interrupted,
            Some(3600),
            &"2026-02-01T01:59:59Z".into()
        ));
        assert!(due(
            &interrupted,
            Some(3600),
            &"2026-02-01T02:00:00Z".into()
        ));
        let resumed = checkpoint(interrupted, "begin", "{}");
        assert_eq!(resumed["discovery_transient_failures"], 2);
        assert_eq!(resumed["discovery"]["interruptions"], 1);
        assert_eq!(resumed["discovery_attempts"], 0);
    }

    #[test]
    fn unfinished_reads_back_off_from_the_start_and_count_once_on_resume() {
        for attempts in [0, 5] {
            let mut entry = start(attempts);
            entry["discovery"]["candidate_id"] = "77".into();
            for (index, hours) in [1, 2, 4, 8, 16].into_iter().enumerate() {
                let before = format!("2026-02-01T{:02}:59:59.999999Z", hours - 1);
                let ready = format!("2026-02-01T{hours:02}:00:00Z");
                assert!(!due(&entry, Some(3600), &before.into()));
                assert!(due(&entry, Some(3600), &ready.into()));
                entry = checkpoint(entry, "begin", "{}");
                assert_eq!(entry["discovery_transient_failures"], index + 1);
                assert_eq!(entry["discovery_attempts"], attempts);
                assert_eq!(entry["discovery"]["error_class"], "timeout");
                assert_eq!(entry["discovery"]["candidate_id"], "77");
            }
            assert!(!due(&entry, Some(3600), &"2026-02-01T23:59:59Z".into()));
            assert_eq!(
                due(&entry, Some(3600), &"2026-02-02T00:00:00Z".into()),
                attempts == 0
            );
            let resumed = checkpoint(entry, "begin", "{}");
            assert_eq!(resumed["discovery_attempts"], attempts + 1);
            assert_eq!(resumed["discovery_transient_failures"], 6);
            let failed = checkpoint(resumed, "finish", r#"{"reason":"deadline"}"#);
            assert_eq!(failed["discovery_attempts"], attempts + 1);
            assert_eq!(failed["discovery_transient_failures"], 7);
            assert!(failed["discovery"].get("interruptions").is_none());
        }
    }

    #[test]
    fn interruptions_preserve_the_previous_reason_without_bypassing_its_fences() {
        for reason in [
            "empty",
            "page_cap",
            "ambiguous",
            "newversion_draft_rejected",
        ] {
            let mut entry = start(0);
            entry["phase"] = "needs_attention".into();
            entry["discovery"] = object([("reason", reason.into())]);
            for _ in 0..2 {
                entry = checkpoint(entry, "begin", "{}");
            }
            assert_eq!(entry["discovery"]["previous_reason"], reason);
            assert_eq!(entry["discovery"]["error_class"], "timeout");
            assert!(!due(&entry, Some(3600), &"2026-02-01T01:59:59Z".into()));
            assert_eq!(
                due(&entry, Some(3600), &"2026-02-01T02:00:00Z".into()),
                matches!(reason, "empty" | "page_cap")
            );
            let ended = checkpoint(entry, "finish", r#"{"reason":"page_cap"}"#);
            assert_eq!(ended["discovery_attempts"], 1);
            assert!(ended.get("discovery_transient_failures").is_none());
        }
    }

    #[test]
    fn a_resume_handle_only_admits_the_same_reverified_candidate() {
        let mut input = parse(
            r#"{"candidate_id":"2","identity_matches":true,
            "record":{"id":2,"submitted":false}}"#,
        )
        .unwrap();
        assert_eq!(candidate(&input), "draft");
        input["record"]["submitted"] = true.into();
        assert_eq!(candidate(&input), "published");
        input["candidate_id"] = 3.into();
        assert_eq!(candidate(&input), "identity_mismatch");
        input["candidate_id"] = 2.into();
        input["identity_matches"] = false.into();
        assert_eq!(candidate(&input), "identity_mismatch");
        input["record"]["submitted"] = false.into();
        assert_eq!(candidate(&input), "identity_mismatch");
    }

    #[test]
    fn transient_endings_have_a_separate_capped_streak_and_no_empty_witness() {
        let mut entry = start(5);
        for (index, detail) in [
            r#"{"reason":"deadline","page":2,"candidate_id":1}"#,
            r#"{"reason":"read_error","error_class":429}"#,
            r#"{"reason":"read_error","error_class":500}"#,
            r#"{"reason":"read_error","error_class":599}"#,
            r#"{"reason":"read_error","error_class":"timeout"}"#,
            r#"{"reason":"read_error","error_class":"reset"}"#,
            r#"{"reason":"deadline"}"#,
        ]
        .into_iter()
        .enumerate()
        {
            entry["discovery_empty_at"] = "2026-01-02T00:00:00Z".into();
            entry = checkpoint(entry, "finish", detail);
            assert_eq!(entry["discovery_attempts"], 5);
            assert_eq!(entry["discovery_transient_failures"], index + 1);
            assert_eq!(entry["discovery"]["candidate_id"], "1");
            assert!(entry.get("discovery_empty_at").is_none());
            assert!(entry.get("record_id").is_none());
            assert!(entry.get("creation_retry_attempted_at").is_none());
            assert!(pending(&entry));
            if index >= 5 {
                assert!(!due(&entry, Some(3600), &"2026-02-01T23:59:59Z".into()));
            }
            assert!(due(&entry, Some(3600), &"2026-02-02T00:00:00Z".into()));
            entry = checkpoint(entry, "begin", "{}");
        }
        for reason in [
            "duplicate",
            "duplicate_conflict",
            "page_cap",
            "malformed",
            "identity_mismatch",
            "ambiguous",
            "read_error",
        ] {
            let ended = checkpoint(
                entry.clone(),
                "finish",
                &format!(r#"{{"reason":"{reason}"}}"#),
            );
            assert_eq!(ended["discovery_attempts"], 6);
            assert!(ended.get("discovery_transient_failures").is_none());
            assert!(!due(&ended, Some(3600), &"2026-02-03T00:00:00Z".into()));
        }
    }

    #[test]
    fn legacy_cancellation_is_refunded_once_and_terminal_rejections_survive_timeouts() {
        let mut entry = start(6);
        entry["discovery"] = parse(r#"{"reason":"running"}"#).unwrap();
        assert!(due(&entry, Some(3600), &"2026-02-02T00:00:00Z".into()));
        for _ in 0..2 {
            entry = checkpoint(entry, "begin", "{}");
            assert_eq!(entry["discovery_attempts"], 5);
        }
        entry["phase"] = "needs_attention".into();
        for reason in [
            "newversion_draft_rejected",
            "identity_mismatch",
            "verification",
            "ambiguous",
        ] {
            entry["discovery"] = object([("reason", reason.into())]);
            let running = checkpoint(entry.clone(), "begin", "{}");
            let failed = checkpoint(running, "finish", r#"{"reason":"deadline"}"#);
            assert!(!pending(&failed));
            assert!(failed.get("discovery_pending").is_none());
            assert!(!due(&failed, Some(3600), &"2026-02-02T00:00:00Z".into()));
            let retry = checkpoint(failed, "begin", "{}");
            assert_eq!(retry["discovery"]["previous_reason"], reason);
        }
    }

    #[test]
    fn transient_during_a_legacy_exception_preserves_only_existing_read_permission() {
        for (reason, expected) in [
            ("newversion_waiting_inventory", true),
            ("read_error", false),
        ] {
            let mut entry = start(8);
            entry["phase"] = "needs_attention".into();
            entry["discovery"] = object([("reason", reason.into())]);
            let running = checkpoint(entry, "begin", "{}");
            let failed = checkpoint(running, "finish", r#"{"reason":"deadline"}"#);
            assert_eq!(
                due(&failed, Some(3600), &"2026-02-02T00:00:00Z".into()),
                expected
            );
            assert!(failed.get("creation_retry_attempted_at").is_none());
        }
    }
}
