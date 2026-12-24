//! Creation reconciliation with one guarded retry for either creation path.
use crate::{Value, gates::instant_micros, object, zenodo::Failure};

pub mod discovery;

const MAX_DISCOVERY_ATTEMPTS: u64 = 6;
const MAX_BACKOFF_SECONDS: u64 = 86_400;

#[derive(Debug, PartialEq, Eq)]
pub enum NewversionDraft {
    Read { path: String, record_id: String },
    ReadParent { path: String, record_id: String },
    Adopt,
    NoDraft,
    Rejected,
    Malformed,
}

fn deposition_id(value: &Value) -> Option<String> {
    let id = match value {
        Value::String(id) => id.clone(),
        Value::Number(id) => id.to_string(),
        _ => return None,
    };
    (!id.is_empty() && !id.starts_with('0') && id.bytes().all(|b| b.is_ascii_digit())).then_some(id)
}

/// Only ambiguous upload PUTs warrant an extra GET. Every observation must
/// identify the retained deposition before it can authorize further writes.
pub fn readback(input: &Value) -> &'static str {
    let Some(expected) = deposition_id(&input["entry"]["record_id"]) else {
        return "reject";
    };
    if let Some(failure) = input.get("failure") {
        return match (input["zenodo_request"].as_str(), Failure::parse(failure)) {
            (
                Some("deposition-metadata" | "bucket-file"),
                Some(Failure::Http(502 | 504) | Failure::Timeout),
            ) => "read",
            _ => "reject",
        };
    }
    let record = &input["record"];
    if deposition_id(&record["id"]) != Some(expected) {
        return "reject";
    }
    match record["submitted"].as_bool() {
        Some(false) => "upload",
        Some(true) => "verify",
        None => "reject",
    }
}

fn same_concept(prior: &Value, draft: &Value) -> bool {
    let mut matched = false;
    for key in ["conceptrecid", "conceptdoi"] {
        let identity = |record: &Value| match &record[key] {
            Value::String(value) if !value.is_empty() => Some(value.clone()),
            Value::Number(value) => Some(value.to_string()),
            _ => None,
        };
        if let (Some(prior), Some(draft)) = (identity(prior), identity(draft)) {
            // A matching identifier cannot override another explicit conflict.
            if prior != draft {
                return false;
            }
            matched = true;
        }
    }
    matched
}

fn adoptable_draft(
    prior: &Value,
    draft: &Value,
    versions: &Value,
    revision: &str,
    note_id: &str,
) -> bool {
    let Some(id) = deposition_id(&draft["id"]) else {
        return false;
    };
    let Some(versions) = versions.as_object() else {
        return false;
    };
    draft["submitted"] == false
        && deposition_id(&prior["id"]) != Some(id.clone())
        && same_concept(prior, draft)
        && has_note_keyword(draft, note_id)
        && !versions.iter().any(|(number, entry)| {
            number != revision && deposition_id(&entry["record_id"]) == Some(id.clone())
        })
}

fn has_note_keyword(record: &Value, note_id: &str) -> bool {
    record["metadata"]["keywords"]
        .as_array()
        .is_some_and(|keywords| {
            keywords.contains(&Value::from(format!("trureturing-note:{note_id}")))
        })
}

fn latest_draft_id(prior: &Value) -> Result<Option<String>, ()> {
    let links = &prior["links"];
    if !links.is_null() && !links.is_object() {
        return Err(());
    }
    let latest = &links["latest_draft"];
    if latest.is_null() {
        return Ok(None);
    }
    let path = latest.as_str().ok_or(())?;
    let (_, id) = path
        .trim_end_matches('/')
        .rsplit_once("/deposit/depositions/")
        .ok_or(())?;
    deposition_id(&id.into()).map(Some).ok_or(())
}

/// The same gate applies to POST bodies, inventory rows and explicit recovery.
/// The parent always comes from a fresh GET of the retained published ID.
pub fn newversion_candidate(
    parent: &Value,
    draft: &Value,
    original_id: &Value,
    versions: &Value,
    revision: &str,
    note_id: &str,
) -> NewversionDraft {
    let Some(original_id) = deposition_id(original_id) else {
        return NewversionDraft::Malformed;
    };
    let latest = match latest_draft_id(parent) {
        Ok(latest) => latest,
        Err(()) => return NewversionDraft::Malformed,
    };
    if deposition_id(&parent["id"]) != Some(original_id.clone())
        || parent["submitted"] != true
        || !has_note_keyword(parent, note_id)
        || latest.is_some_and(|id| id != original_id && Some(id) != deposition_id(&draft["id"]))
        || !adoptable_draft(parent, draft, versions, revision, note_id)
    {
        return NewversionDraft::Rejected;
    }
    NewversionDraft::Adopt
}

/// Return every distinct qualifying ID. The caller must reject ambiguity and
/// reread the selected draft and parent before persisting an adoption.
pub fn inventory_drafts(
    parent: &Value,
    rows: &Value,
    original_id: &Value,
    versions: &Value,
    revision: &str,
    note_id: &str,
) -> Vec<String> {
    let mut ids = Vec::new();
    for row in rows.as_array().into_iter().flatten() {
        if newversion_candidate(parent, row, original_id, versions, revision, note_id)
            == NewversionDraft::Adopt
        {
            let id = deposition_id(&row["id"]).unwrap();
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    ids
}

/// Legacy docs describe a parent response, but Zenodo-RDM returns the draft
/// itself (including a latest_draft link to itself). A distinct POST response
/// needs a fresh read of the retained published handle before concept matching;
/// it must never supply its own concept anchor.
pub fn newversion_response(
    response: &Value,
    parent: Option<&Value>,
    original_id: &Value,
    versions: &Value,
    revision: &str,
    note_id: &str,
) -> NewversionDraft {
    let (Some(original_id), Some(response_id)) =
        (deposition_id(original_id), deposition_id(&response["id"]))
    else {
        return NewversionDraft::Malformed;
    };
    if response_id == original_id {
        return newversion_draft(response, None, versions, revision, note_id);
    }
    if response["submitted"] != false {
        return NewversionDraft::Rejected;
    }
    let Some(parent) = parent else {
        return NewversionDraft::ReadParent {
            path: format!("/deposit/depositions/{original_id}"),
            record_id: original_id,
        };
    };
    newversion_candidate(
        parent,
        response,
        &original_id.into(),
        versions,
        revision,
        note_id,
    )
}

/// Reconcile the original deposition's documented latest_draft handle. Mutable
/// title/version metadata can still describe the prior revision after newversion.
/// NoDraft requests inventory reconciliation; it never authorizes a POST.
/// Read failures belong to the port and never establish absence.
pub fn newversion_draft(
    prior: &Value,
    draft: Option<&Value>,
    versions: &Value,
    revision: &str,
    note_id: &str,
) -> NewversionDraft {
    let Some(prior_id) = deposition_id(&prior["id"]) else {
        return NewversionDraft::Malformed;
    };
    let latest_id = match latest_draft_id(prior) {
        Ok(Some(id)) => id,
        Ok(None) => return NewversionDraft::NoDraft,
        Err(()) => return NewversionDraft::Malformed,
    };
    if latest_id == prior_id {
        return NewversionDraft::NoDraft;
    }
    let path = prior["links"]["latest_draft"].as_str().unwrap();
    let Some(draft) = draft else {
        return NewversionDraft::Read {
            path: path.into(),
            record_id: latest_id,
        };
    };
    if !versions.is_object() {
        return NewversionDraft::Malformed;
    }
    if deposition_id(&draft["id"]) != Some(latest_id) {
        return NewversionDraft::Rejected;
    }
    newversion_candidate(prior, draft, &prior_id.into(), versions, revision, note_id)
}

#[derive(Debug, PartialEq, Eq)]
pub enum EmptyCreation {
    ObserveEmpty,
    TooYoung,
    NeedFullInventory,
    Retry,
    RetryConsumed,
    Fenced,
    NewversionDraftRejected,
    Malformed,
}

/// Coverage is supplied by the inventory port only after all selected listings
/// have completed. A narrowed published-canary query alone cannot permit a POST.
pub struct CreationInventory {
    pub complete: bool,
    pub full: bool,
    pub draft_candidates: u64,
    pub published_candidates: u64,
    pub note_id: String,
    /// Unique keywords from every unsubmitted row, before revision matching or
    /// page deduplication. An orphan can still carry the prior revision's title.
    pub unsubmitted_keywords: Vec<String>,
}

/// Both first-version and new-version retries use the same revision-local
/// clocks and marker. Retry obliges the caller to save that marker durably
/// before invoking the original creation port; it does not perform a write.
pub fn empty_creation(
    entry: &Value,
    prior: Option<&Value>,
    inventory: &CreationInventory,
    recovery_seconds: Option<u64>,
    observed_at: &Value,
) -> EmptyCreation {
    if !entry["record_id"].is_null()
        || !inventory.complete
        || inventory.draft_candidates != 0
        || inventory.published_candidates != 0
    {
        return EmptyCreation::Fenced;
    }
    if let Some(prior) = prior {
        if prior["submitted"] != true
            || inventory
                .unsubmitted_keywords
                .contains(&format!("trureturing-note:{}", inventory.note_id))
            || entry["discovery"]["reason"] == "newversion_draft_rejected"
            || entry["discovery"]["previous_reason"] == "newversion_draft_rejected"
        {
            return EmptyCreation::NewversionDraftRejected;
        }
        // With no draft body, this policy only resolves the handle. A distinct
        // handle requires reading and adoption/rejection, never a retry POST.
        match newversion_draft(prior, None, &Value::Null, "", "") {
            NewversionDraft::NoDraft => {}
            NewversionDraft::Malformed => return EmptyCreation::Malformed,
            _ => return EmptyCreation::NewversionDraftRejected,
        }
    }
    // Presence, even of an invalid/null marker, consumes the retry. Fail closed.
    if entry.get("creation_retry_attempted_at").is_some() {
        return EmptyCreation::RetryConsumed;
    }
    let Some(delay) = recovery_seconds.filter(|n| *n >= 1800) else {
        return EmptyCreation::Malformed;
    };
    let (Some(now), Some(requested)) = (
        instant_micros(observed_at),
        instant_micros(&entry["requested_at"]),
    ) else {
        return EmptyCreation::Malformed;
    };
    let Some(empty) = entry.get("discovery_empty_at") else {
        return EmptyCreation::ObserveEmpty;
    };
    let Some(empty) = instant_micros(empty) else {
        return EmptyCreation::Malformed;
    };
    if [requested, empty]
        .iter()
        .any(|stamp| i128::from(now) - i128::from(*stamp) < i128::from(delay) * 1_000_000)
    {
        return EmptyCreation::TooYoung;
    }
    if !inventory.full {
        return EmptyCreation::NeedFullInventory;
    }
    EmptyCreation::Retry
}

const RETRYABLE: &[&str] = &[
    "page_cap",
    "duplicate",
    "duplicate_conflict",
    "read_error",
    "deadline",
    "malformed",
    "empty",
    "too_young",
    "retry_consumed",
    "newversion_no_draft",
    "newversion_waiting_inventory",
];

/// Legacy prior_lookup can resume reads only for the old no-draft signature.
/// This supplies neither an empty observation nor permission for a POST.
pub fn pending(entry: &Value) -> bool {
    let discovery = &entry["discovery"];
    let reason = discovery["reason"].as_str();
    if entry["phase"] == "needs_attention" && discovery.is_object() {
        if reason == Some("running") {
            if discovery.get("previous_reason").is_some() {
                let reason = discovery["previous_reason"].as_str();
                reason.is_some_and(|r| RETRYABLE.contains(&r))
                    || (reason == Some("prior_lookup")
                        && entry["discovery_pending"] == true
                        && entry.get("creation_retry_attempted_at").is_none())
            } else {
                entry["discovery_pending"] == true
            }
        } else if reason == Some("prior_lookup") {
            discovery["draft_candidates"].as_u64() == Some(0)
                && discovery["published_candidates"].as_u64() == Some(0)
                && discovery["pages"].as_u64().is_some_and(|n| n >= 2)
                && discovery["skipped_submitted"]
                    .as_u64()
                    .is_some_and(|n| n >= 1)
                && entry.get("creation_retry_attempted_at").is_none()
        } else if discovery::terminal(&discovery["previous_reason"]) {
            false
        } else {
            discovery.get("reason").is_none() || reason.is_some_and(|r| RETRYABLE.contains(&r))
        }
    } else {
        false
    }
}

fn backoff(delay: u64, count: u64) -> u64 {
    delay
        .saturating_mul(1u64 << count.saturating_sub(1).min(32))
        .min(MAX_BACKOFF_SECONDS)
}

fn elapsed(now: i64, last: i64, seconds: u64) -> bool {
    i128::from(now) - i128::from(last) >= i128::from(seconds) * 1_000_000
}

/// Legacy receipts have no typed class. Accept only the exact previous
/// ZenodoHTTPError format, never arbitrary substrings of an exception.
fn legacy_upload_failure(delivery: &Value) -> Option<Failure> {
    let message = delivery["error"].as_str()?;
    let (method, code) = message
        .strip_prefix("Zenodo ")?
        .strip_suffix("; retained the receipt for recovery")?
        .split_once(" returned HTTP ")?;
    if !matches!(method, "GET" | "PUT" | "DELETE" | "POST")
        || code.len() != 3
        || !code.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some(Failure::Http(code.parse().ok()?))
}

fn upload_failures(entry: &Value, delivery: &Value) -> Option<u64> {
    if delivery["status"] != "failed"
        || delivery["action"] != "publish"
        || entry["phase"] != "uploading"
        || !entry["publication"].is_null()
    {
        return None;
    }
    let id = deposition_id(&entry["record_id"])?;
    if delivery.get("zenodo_class").is_none() {
        return legacy_upload_failure(delivery)?.transient().then_some(1);
    }
    let failures = delivery["zenodo_transient_failures"].as_u64()?;
    (failures > 0
        && Failure::parse(&delivery["zenodo_class"])?.transient()
        && deposition_id(&delivery["zenodo_record_id"]) == Some(id))
    .then_some(failures)
}

/// A replacement delivery receipt carries the streak for this exact request
/// and deposition only. A different failure ends the streak.
pub fn delivery_failure(entry: &Value, previous: &Value, class: &Value, request: &Value) -> Value {
    let Some(failure) = Failure::parse(class) else {
        return object([]);
    };
    let mut fields = object([("zenodo_class", failure.class())]);
    if !request.is_null() {
        fields["zenodo_request"] = match request.as_str() {
            Some(
                "deposition-metadata"
                | "deposition-file-delete"
                | "bucket-file"
                | "publish"
                | "newversion"
                | "create"
                | "read",
            ) => request.clone(),
            _ => "other".into(),
        };
    }
    if failure.transient()
        && entry["phase"] == "uploading"
        && deposition_id(&entry["record_id"]).is_some()
        && entry["publication"].is_null()
    {
        let failures = upload_failures(entry, previous).unwrap_or(0);
        fields["zenodo_transient_failures"] = failures.saturating_add(1).into();
        fields["zenodo_record_id"] = entry["record_id"].clone();
    }
    fields
}

fn scheduled(
    entry: &Value,
    delivery: &Value,
    recovery_seconds: Option<u64>,
    observed_at: &Value,
) -> bool {
    if entry["phase"] != "uploading" {
        return due(entry, recovery_seconds, observed_at);
    }
    let (Some(count), Some(delay), Some(now), Some(last), Some(requested)) = (
        upload_failures(entry, delivery),
        recovery_seconds.filter(|n| *n >= 1800),
        instant_micros(observed_at),
        instant_micros(&delivery["updated_at"]),
        instant_micros(&entry["requested_at"]),
    ) else {
        return false;
    };
    if let Some(retry) = entry.get("creation_retry_attempted_at")
        && !instant_micros(retry).is_some_and(|t| elapsed(now, t, delay))
    {
        return false;
    }
    elapsed(now, requested, delay) && elapsed(now, last, backoff(delay, count))
}

fn effective_reason(discovery: &Value) -> Option<&str> {
    if discovery["reason"] == "running" {
        discovery["previous_reason"].as_str()
    } else {
        discovery["reason"].as_str()
    }
}

// Carry a previously granted exception through interruptions without giving
// a manual read of an exhausted ordinary receipt a new scheduled budget.
fn allows_extra_read(entry: &Value) -> bool {
    let discovery = &entry["discovery"];
    let reason = effective_reason(discovery);
    if !pending(entry) {
        return false;
    }
    if reason == Some("newversion_waiting_inventory") {
        return true;
    }
    if entry.get("creation_retry_attempted_at").is_some() {
        return false;
    }
    if reason == Some("prior_lookup") {
        return true;
    }
    let no_candidates = discovery["draft_candidates"].as_u64() == Some(0)
        && discovery["published_candidates"].as_u64() == Some(0)
        && discovery["pages"].as_u64().is_some_and(|n| n >= 2);
    no_candidates
        && match reason {
            Some("duplicate" | "duplicate_conflict") => entry["discovery_pending"] == true,
            Some("empty" | "too_young" | "newversion_no_draft") => {
                instant_micros(&entry["discovery_empty_at"]).is_some()
            }
            _ => false,
        }
}

/// Some revisions have both a normal and an explicit recovery request.
/// Only the latest failed upload can resume automatically. Replaying a sibling
/// must not evade its clock or a later permanent refusal.
pub fn admission(input: &Value) -> Option<bool> {
    let entry = &input["entry"];
    let delay = input["recovery_seconds"].as_u64();
    let now = &input["observed_at"];
    if entry["phase"] != "uploading" {
        return (matches!(
            entry["phase"].as_str(),
            Some("creating" | "needs_attention")
        ) && entry["record_id"].is_null())
        .then(|| due(entry, delay, now));
    }
    let mut latest = None;
    for (name, delivery) in input["deliveries"].as_object()? {
        if delivery["revision"] != input["revision"]
            || delivery["action"] != "publish"
            || delivery["status"] != "failed"
        {
            continue;
        }
        let Some(at) = instant_micros(&delivery["updated_at"]) else {
            return Some(false);
        };
        if latest.is_none_or(|(last, _, _)| at > last) {
            latest = Some((at, name, delivery));
        }
    }
    let (_, name, delivery) = latest?;
    Some(input["request_name"].as_str() == Some(name) && scheduled(entry, delivery, delay, now))
}

pub fn due(entry: &Value, recovery_seconds: Option<u64>, observed_at: &Value) -> bool {
    let Some(delay) = recovery_seconds.filter(|n| *n >= 1800) else {
        return false;
    };
    let Some(now) = instant_micros(observed_at) else {
        return false;
    };
    let discovery = &entry["discovery"];
    let reason = effective_reason(discovery);
    let pending = pending(entry);
    if (entry["phase"] != "creating" && !pending) || !entry["record_id"].is_null() {
        return false;
    }
    let Some(counts) = discovery::resume(entry) else {
        return false;
    };
    let Some(mut requested) = instant_micros(&entry["requested_at"]) else {
        return false;
    };
    if let Some(retry) = entry.get("creation_retry_attempted_at") {
        let Some(retry) = instant_micros(retry) else {
            return false;
        };
        requested = requested.max(retry);
    }
    let empty = entry.get("discovery_empty_at").map(instant_micros);
    if pending {
        match empty {
            Some(Some(stamp)) => requested = requested.max(stamp),
            Some(None) => return false,
            None => {}
        }
    }
    // Successful empty inventories have a separate clock obligation. Old read
    // failures cannot permanently strand this later, successful observation.
    // The existing reconciler must still repeat the inventories and enforce its
    // single durable replacement-creation marker before any POST.
    let extra_read = allows_extra_read(entry);
    let waiting_on_clock =
        matches!(reason, Some("empty" | "too_young" | "newversion_no_draft")) && extra_read;
    // Legacy overlap failures predate identity-aware page deduplication.
    // Re-admit only an empty-candidate read, under the same grace clocks, so an
    // exhausted old budget cannot strand it. This supplies no empty observation or POST
    // authority. Identity-matching conflicts still fence the reconciler.
    let legacy = matches!(
        reason,
        Some("duplicate" | "duplicate_conflict" | "prior_lookup")
    ) && extra_read;
    let transient = counts.interruptions > 0
        || counts.transients > 0
            && matches!(
                reason,
                Some("read_error" | "deadline" | "newversion_waiting_inventory")
            )
            && Failure::parse(&discovery["error_class"]).is_some_and(Failure::transient);
    if counts.attempts >= MAX_DISCOVERY_ATTEMPTS
        && !extra_read
        && !((transient || discovery["reason"] == "running")
            && discovery["resume_after_cap"] == true)
    {
        return false;
    }
    if transient || discovery["reason"] == "running" || counts.attempts > 0 {
        let Some(last) = instant_micros(&entry["discovery_attempted_at"]) else {
            return false;
        };
        if last > now {
            return false;
        }
        if transient || !waiting_on_clock {
            let wait = if transient {
                backoff(delay, counts.transients)
            } else if legacy {
                delay
            } else {
                backoff(delay, counts.attempts)
            };
            if !elapsed(now, last, wait) {
                return false;
            }
        }
    }
    elapsed(now, requested, delay)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object;
    use outreach_canon::CanonValue;

    fn parse(raw: &str) -> Value {
        CanonValue::parse(raw).unwrap().into_value()
    }

    #[test]
    fn only_ambiguous_upload_puts_admit_a_read() {
        let entry = object([("record_id", u64::MAX.into())]);
        for request in [
            "deposition-metadata",
            "bucket-file",
            "deposition-file-delete",
            "create",
            "publish",
            "newversion",
            "read",
            "other",
        ] {
            let put = matches!(request, "deposition-metadata" | "bucket-file");
            for (failure, ambiguous) in [
                (502.into(), true),
                (504.into(), true),
                ("timeout".into(), true),
                (429.into(), false),
                (500.into(), false),
                (503.into(), false),
                ("reset".into(), false),
                ("reducer".into(), false),
            ] {
                let input = object([
                    ("entry", entry.clone()),
                    ("zenodo_request", request.into()),
                    ("failure", failure),
                ]);
                assert_eq!(
                    readback(&input),
                    if put && ambiguous { "read" } else { "reject" }
                );
            }
        }
    }

    #[test]
    fn delivery_request_is_optional_and_never_copies_unknown_labels() {
        let fields = |request| delivery_failure(&Value::Null, &Value::Null, &504.into(), &request);
        assert_eq!(fields(Value::Null), object([("zenodo_class", 504.into())]));
        assert_eq!(fields("publish".into())["zenodo_request"], "publish");
        assert_eq!(fields("files/opaque".into())["zenodo_request"], "other");
    }

    #[test]
    fn uploads_need_a_transient_failure_for_the_same_retained_handle() {
        let entry =
            parse(r#"{"phase":"uploading","record_id":1,"requested_at":"2026-01-01T00:00:00Z"}"#);
        let mut delivery = parse(
            r#"{"status":"failed","action":"publish","updated_at":"2026-01-01T01:00:00Z",
            "error":"Zenodo PUT returned HTTP 504; retained the receipt for recovery"}"#,
        );
        let due_at = |d: &Value, at: &str| scheduled(&entry, d, Some(3600), &at.into());
        assert!(!due_at(&delivery, "2026-01-01T01:59:59.999999Z"));
        assert!(due_at(&delivery, "2026-01-01T02:00:00Z"));
        for error in [
            "Zenodo PUT returned HTTP 403; retained the receipt for recovery",
            "Zenodo PUT returned HTTP 429; retained the receipt for recovery extra",
            "unrelated timeout",
        ] {
            let mut invalid = delivery.clone();
            invalid["error"] = error.into();
            assert!(!due_at(&invalid, "2026-01-02T02:00:00Z"));
        }
        let fields = delivery_failure(&entry, &delivery, &"reset".into(), &"bucket-file".into());
        assert_eq!(fields["zenodo_request"], "bucket-file");
        delivery
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert_eq!(delivery["zenodo_transient_failures"], 2);
        assert!(!due_at(&delivery, "2026-01-01T02:59:59Z"));
        assert!(due_at(&delivery, "2026-01-01T03:00:00Z"));
        for (key, value) in [
            ("updated_at", "invalid".into()),
            ("action", "promote".into()),
            ("status", "dispatched".into()),
            ("zenodo_class", 403.into()),
            ("zenodo_record_id", 2.into()),
            ("zenodo_transient_failures", false.into()),
        ] {
            let mut invalid = delivery.clone();
            invalid[key] = value;
            assert!(!due_at(&invalid, "2026-01-02T02:00:00Z"));
        }
        delivery["zenodo_transient_failures"] = u64::MAX.into();
        assert!(!due_at(&delivery, "2026-01-02T00:59:59Z"));
        assert!(due_at(&delivery, "2026-01-02T01:00:00Z"));
    }

    #[test]
    fn newversion_uses_the_original_handle_and_accepts_inherited_metadata() {
        let prior = parse(
            r#"{"id":1,"submitted":true,"metadata":{"keywords":["trureturing-note:example-note"]},"conceptrecid":"100","links":{"latest_draft":"https://zenodo.org/api/deposit/depositions/2"}}"#,
        );
        let draft = parse(
            r#"{"id":"2","conceptrecid":100,"submitted":false,"metadata":{"keywords":["trureturing-note:example-note"],"version":"1","title":"Prior example"}}"#,
        );
        let versions = parse(r#"{"1":{"record_id":1},"2":{"phase":"creating"}}"#);
        assert_eq!(
            newversion_draft(&prior, None, &versions, "2", "example-note"),
            NewversionDraft::Read {
                path: "https://zenodo.org/api/deposit/depositions/2".into(),
                record_id: "2".into(),
            }
        );
        assert_eq!(
            newversion_draft(&prior, Some(&draft), &versions, "2", "example-note"),
            NewversionDraft::Adopt
        );
    }

    #[test]
    fn rdm_post_returns_the_new_draft_with_a_self_latest_draft_link() {
        let parent = parse(
            r#"{"id":2,"conceptrecid":"100","submitted":true,"metadata":{"keywords":["trureturing-note:example-note"]},"links":{"latest_draft":"/deposit/depositions/2"}}"#,
        );
        let response = parse(
            r#"{"id":8,"conceptrecid":100,"submitted":false,"state":"unsubmitted","metadata":{"title":"Prior example","keywords":["trureturing-note:example-note"]},"links":{"latest_draft":"https://zenodo.org/api/deposit/depositions/8"}}"#,
        );
        let versions = parse(
            r#"{"2":{"record_id":2,"publication":{}},"7":{"phase":"creating","creation_retry_attempted_at":"2026-12-08T12:00:00Z"}}"#,
        );
        // The old parent-only interpretation loses the successful POST.
        assert_eq!(
            newversion_draft(&response, None, &versions, "7", "example-note"),
            NewversionDraft::NoDraft
        );
        assert_eq!(
            newversion_response(&response, None, &2.into(), &versions, "7", "example-note"),
            NewversionDraft::ReadParent {
                path: "/deposit/depositions/2".into(),
                record_id: "2".into(),
            }
        );
        for links in [Value::Null, parse("{}"), response["links"].clone()] {
            let mut response = response.clone();
            response["links"] = links;
            assert_eq!(
                newversion_response(
                    &response,
                    Some(&parent),
                    &2.into(),
                    &versions,
                    "7",
                    "example-note"
                ),
                NewversionDraft::Adopt
            );
        }
        for (key, value) in [
            ("id", 2.into()),
            ("conceptrecid", "999".into()),
            ("conceptrecid", Value::Null),
            ("submitted", true.into()),
            (
                "metadata",
                parse(r#"{"keywords":["trureturing-note:other"]}"#),
            ),
        ] {
            let mut changed = response.clone();
            changed[key] = value;
            assert_ne!(
                newversion_response(
                    &changed,
                    Some(&parent),
                    &2.into(),
                    &versions,
                    "7",
                    "example-note"
                ),
                NewversionDraft::Adopt
            );
        }
        let assigned = parse(r#"{"3":{"record_id":8},"7":{}}"#);
        assert_eq!(
            newversion_response(
                &response,
                Some(&parent),
                &2.into(),
                &assigned,
                "7",
                "example-note"
            ),
            NewversionDraft::Rejected
        );
        for (key, value) in [
            ("id", 999.into()),
            ("submitted", false.into()),
            ("metadata", parse("{}")),
        ] {
            let mut changed = parent.clone();
            changed[key] = value;
            assert_eq!(
                newversion_response(
                    &response,
                    Some(&changed),
                    &2.into(),
                    &versions,
                    "7",
                    "example-note"
                ),
                NewversionDraft::Rejected
            );
        }
    }

    fn concept_decision(prior_identity: &str, draft_identity: &str) -> NewversionDraft {
        let mut prior = parse(
            r#"{"id":1,"submitted":true,"metadata":{"keywords":["trureturing-note:example-note"]},"links":{"latest_draft":"/deposit/depositions/2"}}"#,
        );
        let mut draft = parse(
            r#"{"id":2,"submitted":false,"metadata":{"keywords":["trureturing-note:example-note"],"version":"1"}}"#,
        );
        prior
            .as_object_mut()
            .unwrap()
            .extend(parse(prior_identity).as_object().unwrap().clone());
        draft
            .as_object_mut()
            .unwrap()
            .extend(parse(draft_identity).as_object().unwrap().clone());
        newversion_draft(
            &prior,
            Some(&draft),
            &parse(r#"{"2":{}}"#),
            "2",
            "example-note",
        )
    }

    #[test]
    fn post_and_inventory_share_the_strict_parent_gate() {
        let parent = parse(
            r#"{"id":2,"submitted":true,"conceptrecid":100,"conceptdoi":"10.5281/zenodo.100","metadata":{"keywords":["trureturing-note:example-note"]}}"#,
        );
        let draft = parse(
            r#"{"id":8,"submitted":false,"conceptrecid":"100","conceptdoi":"10.5281/zenodo.100","metadata":{"keywords":["trureturing-note:example-note"],"version":"2"}}"#,
        );
        let versions = parse(
            r#"{"2":{"record_id":2},"7":{"phase":"needs_attention","discovery_pending":true}}"#,
        );
        for (links, expected) in [
            ("null", NewversionDraft::Adopt),
            ("{}", NewversionDraft::Adopt),
            (r#"{"latest_draft":null}"#, NewversionDraft::Adopt),
            (
                r#"{"latest_draft":"/deposit/depositions/2"}"#,
                NewversionDraft::Adopt,
            ),
            (
                r#"{"latest_draft":"/deposit/depositions/8"}"#,
                NewversionDraft::Adopt,
            ),
            (
                r#"{"latest_draft":"/deposit/depositions/77"}"#,
                NewversionDraft::Rejected,
            ),
            (r#"{"latest_draft":77}"#, NewversionDraft::Malformed),
            (
                r#"{"latest_draft":"/records/8/draft"}"#,
                NewversionDraft::Malformed,
            ),
        ] {
            let mut parent = parent.clone();
            parent["links"] = parse(links);
            assert_eq!(
                newversion_response(
                    &draft,
                    Some(&parent),
                    &2.into(),
                    &versions,
                    "7",
                    "example-note"
                ),
                expected
            );
            let ids = inventory_drafts(
                &parent,
                &Value::Array(vec![draft.clone(), draft.clone()]),
                &2.into(),
                &versions,
                "7",
                "example-note",
            );
            assert_eq!(
                ids,
                if expected == NewversionDraft::Adopt {
                    vec!["8"]
                } else {
                    vec![]
                }
            );
        }
        let mut second = draft.clone();
        second["id"] = 9.into();
        assert_eq!(
            inventory_drafts(
                &parent,
                &Value::Array(vec![draft.clone(), second]),
                &2.into(),
                &versions,
                "7",
                "example-note"
            ),
            ["8", "9"]
        );
        for (key, value) in [
            ("submitted", true.into()),
            ("submitted", Value::Null),
            ("conceptrecid", 999.into()),
            ("conceptdoi", "10.5281/zenodo.999".into()),
            ("metadata", object([])),
        ] {
            let mut changed = draft.clone();
            changed[key] = value;
            assert_eq!(
                newversion_candidate(&parent, &changed, &2.into(), &versions, "7", "example-note"),
                NewversionDraft::Rejected
            );
        }
        for (key, value) in [
            ("id", 77.into()),
            ("submitted", false.into()),
            ("metadata", object([])),
        ] {
            let mut changed = parent.clone();
            changed[key] = value;
            assert_eq!(
                newversion_candidate(&changed, &draft, &2.into(), &versions, "7", "example-note"),
                NewversionDraft::Rejected
            );
        }
        let mut assigned = versions;
        assigned["3"] = object([("record_id", "8".into()), ("phase", "superseded".into())]);
        assert_eq!(
            newversion_candidate(&parent, &draft, &2.into(), &assigned, "7", "example-note"),
            NewversionDraft::Rejected
        );
    }

    #[test]
    fn newversion_accepts_conceptrecid_only() {
        assert_eq!(
            concept_decision(r#"{"conceptrecid":"100"}"#, r#"{"conceptrecid":100}"#),
            NewversionDraft::Adopt
        );
    }

    #[test]
    fn newversion_accepts_conceptdoi_only() {
        assert_eq!(
            concept_decision(
                r#"{"conceptdoi":"10.5281/zenodo.100"}"#,
                r#"{"conceptdoi":"10.5281/zenodo.100"}"#
            ),
            NewversionDraft::Adopt
        );
    }

    #[test]
    fn newversion_rejects_conflicting_conceptdoi_even_when_conceptrecid_matches() {
        assert_eq!(
            concept_decision(
                r#"{"conceptrecid":"100","conceptdoi":"10.5281/zenodo.100"}"#,
                r#"{"conceptrecid":"100","conceptdoi":"10.5281/zenodo.200"}"#,
            ),
            NewversionDraft::Rejected
        );
    }

    #[test]
    fn newversion_requires_a_nonempty_matching_concept_pair() {
        for (prior, draft) in [
            ("{}", "{}"),
            (
                r#"{"conceptrecid":"","conceptdoi":""}"#,
                r#"{"conceptrecid":"","conceptdoi":""}"#,
            ),
            (
                r#"{"conceptrecid":"100"}"#,
                r#"{"conceptdoi":"10.5281/zenodo.100"}"#,
            ),
        ] {
            assert_eq!(concept_decision(prior, draft), NewversionDraft::Rejected);
        }
        assert_eq!(
            concept_decision(
                r#"{"conceptrecid":"100","conceptdoi":"10.5281/zenodo.100"}"#,
                r#"{"conceptrecid":100,"conceptdoi":"10.5281/zenodo.100"}"#,
            ),
            NewversionDraft::Adopt
        );
    }

    #[test]
    fn newversion_rejects_submitted_cross_concept_or_already_assigned_drafts() {
        let prior = parse(
            r#"{"id":1,"submitted":true,"metadata":{"keywords":["trureturing-note:example-note"]},"conceptrecid":"100","links":{"latest_draft":"/deposit/depositions/2"}}"#,
        );
        let draft = parse(
            r#"{"id":2,"conceptrecid":"100","submitted":false,"metadata":{"keywords":["trureturing-note:example-note"]}}"#,
        );
        let versions = parse(r#"{"1":{"record_id":1},"3":{"phase":"creating"}}"#);
        for (key, value) in [
            ("id", Value::from(3)),
            ("submitted", Value::from(true)),
            ("submitted", Value::Null),
            ("conceptrecid", Value::from("200")),
            ("conceptrecid", Value::Null),
        ] {
            let mut changed = draft.clone();
            changed[key] = value;
            assert_eq!(
                newversion_draft(&prior, Some(&changed), &versions, "3", "example-note"),
                NewversionDraft::Rejected
            );
        }
        let assigned = parse(
            r#"{"1":{"record_id":1},"2":{"record_id":"2","phase":"superseded"},"3":{"phase":"creating"}}"#,
        );
        assert_eq!(
            newversion_draft(&prior, Some(&draft), &assigned, "3", "example-note"),
            NewversionDraft::Rejected
        );
        let mut no_concept = prior.clone();
        no_concept["conceptrecid"] = Value::Null;
        assert_eq!(
            newversion_draft(&no_concept, Some(&draft), &versions, "3", "example-note"),
            NewversionDraft::Rejected
        );
    }

    #[test]
    fn newversion_distinguishes_no_draft_from_malformed_handles() {
        for links in [
            "null",
            "{}",
            r#"{"latest_draft":null}"#,
            r#"{"latest_draft":"/deposit/depositions/1"}"#,
            r#"{"latest_draft":"https://zenodo.org/api/deposit/depositions/1"}"#,
        ] {
            let mut prior = parse(r#"{"id":1}"#);
            prior["links"] = parse(links);
            assert_eq!(
                newversion_draft(&prior, None, &Value::Null, "2", "example-note"),
                NewversionDraft::NoDraft
            );
        }
        for links in [r#"[]"#, r#"{"latest_draft":42}"#, r#"{"latest_draft":""}"#] {
            let mut prior = parse(r#"{"id":1}"#);
            prior["links"] = parse(links);
            assert_eq!(
                newversion_draft(&prior, None, &Value::Null, "2", "example-note"),
                NewversionDraft::Malformed
            );
        }
    }

    fn complete_empty() -> CreationInventory {
        CreationInventory {
            complete: true,
            full: true,
            draft_candidates: 0,
            published_candidates: 0,
            note_id: "example-note".into(),
            unsubmitted_keywords: vec![],
        }
    }

    #[test]
    fn both_creation_paths_require_two_spaced_observations_and_full_coverage() {
        let prior =
            parse(r#"{"id":1,"submitted":true,"links":{"latest_draft":"/deposit/depositions/1"}}"#);
        for prior in [None, Some(&prior)] {
            let mut entry = parse(r#"{"requested_at":"2026-01-01T00:00:00Z"}"#);
            let decide = |entry: &Value, inventory: &CreationInventory, now: &str| {
                empty_creation(entry, prior, inventory, Some(3600), &now.into())
            };
            assert_eq!(
                decide(&entry, &complete_empty(), "2026-02-01T00:00:00Z"),
                EmptyCreation::ObserveEmpty
            );
            entry["discovery_empty_at"] = "2026-02-01T00:00:00Z".into();
            assert_eq!(
                decide(&entry, &complete_empty(), "2026-02-01T00:59:59.999999Z"),
                EmptyCreation::TooYoung
            );
            let mut narrowed = complete_empty();
            narrowed.full = false;
            assert_eq!(
                decide(&entry, &narrowed, "2026-02-01T01:00:00Z"),
                EmptyCreation::NeedFullInventory
            );
            assert_eq!(
                decide(&entry, &complete_empty(), "2026-02-01T01:00:00Z"),
                EmptyCreation::Retry
            );
            entry["requested_at"] = "2026-02-01T00:30:00Z".into();
            assert_eq!(
                decide(&entry, &complete_empty(), "2026-02-01T01:00:00Z"),
                EmptyCreation::TooYoung
            );
        }
    }

    #[test]
    fn incomplete_inventory_and_candidates_never_establish_absence() {
        let entry = waiting();
        for inventory in [
            CreationInventory {
                complete: false,
                ..complete_empty()
            },
            CreationInventory {
                draft_candidates: 1,
                ..complete_empty()
            },
            CreationInventory {
                published_candidates: 1,
                ..complete_empty()
            },
        ] {
            assert_eq!(
                empty_creation(
                    &entry,
                    None,
                    &inventory,
                    Some(3600),
                    &"2026-12-01T00:00:00Z".into()
                ),
                EmptyCreation::Fenced
            );
        }
        let mut known = entry.clone();
        known["record_id"] = 2.into();
        assert_eq!(
            empty_creation(
                &known,
                None,
                &complete_empty(),
                Some(3600),
                &"2026-12-01T00:00:00Z".into()
            ),
            EmptyCreation::Fenced
        );
    }

    #[test]
    fn inventory_note_keyword_fences_newversion_retry_without_revision_identity() {
        let prior = parse(r#"{"id":1,"submitted":true}"#);
        let mut inventory = complete_empty();
        inventory.unsubmitted_keywords = vec!["trureturing-note:other-note".into()];
        let entry = waiting();
        let decide = |entry: &Value, prior: Option<&Value>, inventory: &CreationInventory| {
            empty_creation(
                entry,
                prior,
                inventory,
                Some(3600),
                &"2026-12-01T00:00:00Z".into(),
            )
        };
        assert_eq!(
            decide(&entry, Some(&prior), &inventory),
            EmptyCreation::Retry
        );
        inventory
            .unsubmitted_keywords
            .push("trureturing-note:example-note".into());
        assert_eq!(
            decide(&entry, Some(&prior), &inventory),
            EmptyCreation::NewversionDraftRejected
        );
        // This evidence has no candidate for the current revision and may
        // belong to another concept. Both first and later observations park.
        let mut first = entry.clone();
        first
            .as_object_mut()
            .unwrap()
            .shift_remove("discovery_empty_at");
        assert_eq!(
            decide(&first, Some(&prior), &inventory),
            EmptyCreation::NewversionDraftRejected
        );
        assert_eq!(decide(&entry, None, &inventory), EmptyCreation::Retry);
        let mut parked = entry;
        parked["discovery"]["reason"] = "newversion_draft_rejected".into();
        assert!(!pending(&parked));
    }

    #[test]
    fn retry_requires_a_published_prior_and_absent_or_back_pointing_handle() {
        let entry = waiting();
        for (prior, expected) in [
            (r#"{"id":1,"submitted":true}"#, EmptyCreation::Retry),
            (
                r#"{"id":1,"submitted":true,"links":{"latest_draft":"/deposit/depositions/1"}}"#,
                EmptyCreation::Retry,
            ),
            (
                r#"{"id":1,"submitted":true,"links":{"latest_draft":"/deposit/depositions/2"}}"#,
                EmptyCreation::NewversionDraftRejected,
            ),
            (
                r#"{"id":1,"submitted":false}"#,
                EmptyCreation::NewversionDraftRejected,
            ),
            (r#"{"id":1}"#, EmptyCreation::NewversionDraftRejected),
            (
                r#"{"id":1,"submitted":true,"links":{"latest_draft":42}}"#,
                EmptyCreation::Malformed,
            ),
        ] {
            assert_eq!(
                empty_creation(
                    &entry,
                    Some(&parse(prior)),
                    &complete_empty(),
                    Some(3600),
                    &"2026-12-01T00:00:00Z".into()
                ),
                expected
            );
        }
        let prior = parse(r#"{"id":1,"submitted":true}"#);
        for discovery in [
            r#"{"reason":"newversion_draft_rejected"}"#,
            r#"{"reason":"running","previous_reason":"newversion_draft_rejected"}"#,
        ] {
            let mut rejected = entry.clone();
            rejected["discovery"] = parse(discovery);
            assert_eq!(
                empty_creation(
                    &rejected,
                    Some(&prior),
                    &complete_empty(),
                    Some(3600),
                    &"2026-12-01T00:00:00Z".into()
                ),
                EmptyCreation::NewversionDraftRejected
            );
        }
    }

    #[test]
    fn any_durable_retry_marker_fences_a_second_post_and_invalid_clocks_fail_closed() {
        let original = waiting();
        let prior = parse(r#"{"id":1,"submitted":true}"#);
        for prior in [None, Some(&prior)] {
            let decide = |entry: &Value| {
                empty_creation(
                    entry,
                    prior,
                    &complete_empty(),
                    Some(3600),
                    &"2026-12-01T00:00:00Z".into(),
                )
            };
            for marker in [
                Value::Null,
                true.into(),
                "invalid".into(),
                "2026-11-30T00:00:00Z".into(),
            ] {
                let mut entry = original.clone();
                entry["creation_retry_attempted_at"] = marker;
                assert_eq!(decide(&entry), EmptyCreation::RetryConsumed);
            }
            for key in ["requested_at", "discovery_empty_at"] {
                for stamp in [Value::Null, "invalid".into(), "2026-11-30T00:00:00".into()] {
                    let mut entry = original.clone();
                    entry[key] = stamp;
                    assert_eq!(decide(&entry), EmptyCreation::Malformed);
                }
            }
        }
    }

    #[test]
    fn old_no_draft_prior_lookup_can_resume_reads_without_supplying_an_empty_observation() {
        let mut entry = waiting();
        entry
            .as_object_mut()
            .unwrap()
            .shift_remove("discovery_empty_at");
        entry
            .as_object_mut()
            .unwrap()
            .shift_remove("discovery_pending");
        entry["discovery"]["reason"] = "prior_lookup".into();
        entry["discovery"]["skipped_submitted"] = 1.into();
        assert!(pending(&entry));
        assert!(!due(&entry, Some(3600), &"2026-11-30T22:14:59Z".into()));
        assert!(due(&entry, Some(3600), &"2026-11-30T22:15:00Z".into()));
        assert_eq!(
            empty_creation(
                &entry,
                None,
                &complete_empty(),
                Some(3600),
                &"2026-12-01T00:00:00Z".into()
            ),
            EmptyCreation::ObserveEmpty
        );
        for (key, value) in [
            ("draft_candidates", 1),
            ("published_candidates", 1),
            ("pages", 1),
            ("skipped_submitted", 0),
        ] {
            let mut changed = entry.clone();
            changed["discovery"][key] = value.into();
            assert!(!pending(&changed));
            assert!(!due(&changed, Some(3600), &"2026-12-01T00:00:00Z".into()));
        }
        entry["discovery_pending"] = true.into();
        entry["discovery"] = parse(r#"{"reason":"running","previous_reason":"prior_lookup"}"#);
        assert!(due(&entry, Some(3600), &"2026-12-01T00:00:00Z".into()));
    }

    #[test]
    fn no_draft_empty_observation_uses_the_existing_scheduler_clock_exception() {
        let mut entry = waiting();
        entry["discovery"]["reason"] = "newversion_no_draft".into();
        assert!(!due(&entry, Some(3600), &"2026-11-30T21:29:59Z".into()));
        assert!(due(&entry, Some(3600), &"2026-11-30T21:30:00Z".into()));
    }

    fn waiting() -> Value {
        CanonValue::parse(r#"{"phase":"needs_attention","requested_at":"2026-11-05T00:00:00Z",
            "discovery_attempts":8,"discovery_attempted_at":"2026-11-30T21:15:00Z",
            "discovery_empty_at":"2026-11-30T20:30:00Z","discovery_pending":true,
            "discovery":{"reason":"too_young","draft_candidates":0,"published_candidates":0,"pages":2}}"#).unwrap().into_value()
    }
    #[test]
    fn an_exhausted_old_budget_cannot_strand_a_successful_empty_inventory_clock() {
        let state = waiting();
        assert!(!due(
            &state,
            Some(3600),
            &Value::from("2026-11-30T21:29:59.999999Z")
        ));
        assert!(due(
            &state,
            Some(3600),
            &Value::from("2026-11-30T21:30:00Z")
        ));
        assert_eq!(
            state,
            waiting(),
            "scheduling must not mutate the original handle"
        );
    }
    #[test]
    fn ambiguous_failed_or_incomplete_discovery_cannot_acquire_the_clock_exception() {
        for (path, value) in [
            ("reason", Value::from("read_error")),
            ("reason", Value::from("identity_mismatch")),
            ("reason", Value::from("verification")),
            ("draft_candidates", Value::from(1)),
            ("published_candidates", Value::from(1)),
            ("pages", Value::from(1)),
        ] {
            let mut state = waiting();
            state["discovery"][path] = value;
            assert!(!due(
                &state,
                Some(3600),
                &Value::from("2026-12-02T00:00:00Z")
            ));
        }
        for (key, value) in [
            ("record_id", Value::from(123)),
            (
                "creation_retry_attempted_at",
                Value::from("2026-11-29T00:00:00Z"),
            ),
            ("discovery_empty_at", Value::from("2026-11-30T20:30:00")),
            ("discovery_attempts", Value::from(true)),
            ("discovery_attempts", Value::from(-1)),
            (
                "discovery_attempted_at",
                Value::from("2027-01-01T00:00:00Z"),
            ),
        ] {
            let mut state = waiting();
            state[key] = value;
            assert!(!due(
                &state,
                Some(3600),
                &Value::from("2026-12-02T00:00:00Z")
            ));
        }
        assert!(!due(&waiting(), None, &Value::from("2026-12-02T00:00:00Z")));
    }
    #[test]
    fn ordinary_failed_reads_keep_the_original_backoff_and_six_attempt_bound() {
        let mut state = waiting();
        state["discovery"]["reason"] = Value::from("read_error");
        state["discovery_attempts"] = Value::from(2);
        assert!(!due(
            &state,
            Some(3600),
            &Value::from("2026-11-30T23:14:59Z")
        ));
        assert!(due(
            &state,
            Some(3600),
            &Value::from("2026-11-30T23:15:00Z")
        ));
        state["discovery_attempts"] = Value::from(6);
        assert!(!due(
            &state,
            Some(3600),
            &Value::from("2026-12-02T00:00:00Z")
        ));
    }

    #[test]
    fn legacy_overlap_budget_resumes_reads_after_the_same_grace_clocks() {
        for reason in ["duplicate", "duplicate_conflict"] {
            assert_repaired_overlap_clocks(reason);
        }
    }

    fn assert_repaired_overlap_clocks(reason: &str) {
        let mut state = waiting();
        state["discovery"]["reason"] = reason.into();
        state["discovery_attempts"] = 13.into();
        state
            .as_object_mut()
            .unwrap()
            .shift_remove("discovery_empty_at");
        assert!(!due(&state, Some(3600), &"2026-11-30T22:14:59Z".into()));
        assert!(due(&state, Some(3600), &"2026-11-30T22:15:00Z".into()));
        let original = state.clone();
        assert!(due(&state, Some(1800), &"2026-11-30T21:45:00Z".into()));
        assert_eq!(
            state, original,
            "read admission must not change the receipt"
        );
        let mut interrupted = state.clone();
        interrupted["discovery"]["reason"] = "running".into();
        interrupted["discovery"]["previous_reason"] = reason.into();
        assert!(due(
            &interrupted,
            Some(3600),
            &"2026-11-30T22:15:00Z".into()
        ));
        for key in ["requested_at", "discovery_empty_at"] {
            let mut recent = state.clone();
            recent[key] = "2026-11-30T22:00:00Z".into();
            assert!(!due(&recent, Some(3600), &"2026-11-30T22:59:59Z".into()));
            assert!(due(&recent, Some(3600), &"2026-11-30T23:00:00Z".into()));
        }
        for (key, value) in [
            ("reason", "read_error".into()),
            ("reason", "identity_mismatch".into()),
            ("reason", "ambiguous".into()),
            ("draft_candidates", 1.into()),
            ("published_candidates", 1.into()),
            ("pages", 1.into()),
        ] {
            let mut unsafe_state = state.clone();
            unsafe_state["discovery"][key] = value;
            assert!(!due(
                &unsafe_state,
                Some(3600),
                &"2026-12-02T00:00:00Z".into()
            ));
        }
        for (key, value) in [
            ("record_id", 123.into()),
            ("creation_retry_attempted_at", "2026-11-29T00:00:00Z".into()),
            ("discovery_pending", false.into()),
            ("discovery_empty_at", "invalid".into()),
            ("discovery_attempted_at", "invalid".into()),
            ("discovery_attempted_at", "2027-01-01T00:00:00Z".into()),
        ] {
            let mut unsafe_state = state.clone();
            unsafe_state[key] = value;
            assert!(!due(
                &unsafe_state,
                Some(3600),
                &"2026-12-02T00:00:00Z".into()
            ));
        }
    }
}
