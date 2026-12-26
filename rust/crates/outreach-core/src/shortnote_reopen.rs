//! Policy for an operator's signed return of an exact short note to its writer.
use crate::digest::feedback_points;
use crate::ingest::unstarted;
use crate::{array, automation, gates, object, s, string, text, truth, validation::require};
use outreach_canon::{
    EnvelopeKind, Result, SerializeOptions, Value, digest, dumps, parse_unique, sha256,
    verify_typed_envelope,
};

pub const SCHEMA: &str = "outreach.shortnote-reopen.v1";
pub const MAIL_HOLD: &str = "Attached short note was reopened and needs a fresh PASS";
pub(crate) const JOURNAL_UNAVAILABLE: &str = "Mail delivery journal is unavailable";
pub(crate) const JOURNAL_PENDING: &str =
    "Mail delivery journal needs reconciliation before reopening";
pub(crate) const PUBLICATION_UNAVAILABLE: &str = "Short-note publication evidence is unavailable";
const RELEASE_UNAVAILABLE: &str = "Short-note release inventory is unavailable";
const EXECUTION_PENDING: &str = "Linked Mathesis execution needs reconciliation before reopening";
const MAIL_PENDING: &str = "Mail delivery or an owner draft needs reconciliation before reopening";
pub(crate) const ARTIFACT_PREFIX: &str = "shortnote-reopen-artifacts:";
const REASON_LIMIT: usize = 300;

pub fn retryable(error: &str) -> bool {
    [
        JOURNAL_UNAVAILABLE,
        JOURNAL_PENDING,
        PUBLICATION_UNAVAILABLE,
        RELEASE_UNAVAILABLE,
        EXECUTION_PENDING,
        MAIL_PENDING,
    ]
    .contains(&error)
}

fn starts_line(reason: &str, offset: usize) -> bool {
    reason[..offset]
        .chars()
        .rev()
        .take_while(|&c| !text::line_break(c))
        .all(text::whitespace)
}

pub fn reason(value: &Value) -> Result<()> {
    let reason = s(value);
    require(
        !reason.trim_matches(text::whitespace).is_empty() && reason.chars().count() <= REASON_LIMIT,
        "Short-note reopen needs a reason of 1 to 300 characters",
    )?;
    // The separator before the review also makes a final "N." a feedback point.
    require(
        feedback_points(&format!("{reason}\n")).all(|point| starts_line(reason, point.start())),
        "Short-note reopen list numbers must start a line. Move each item to a new line \
         or rephrase mid-line references, e.g. 'Lemma 4, its proof'.",
    )
}

fn target(row: &Value, max_revisions: &Value) -> Result<()> {
    let data = &row["data"];
    require(
        row["kind"] == "shortnote"
            && ((row["state"] == "handoff-ready" && data["review"]["verdict"] == "PASS")
                || (row["state"] == "bounced" && data["review"]["verdict"] == "BOUNCE")),
        "Short-note reopen requires a handoff-ready short note with PASS or an exhausted short note with BOUNCE",
    )?;
    require(
        !truth(&data["continuation_id"]) && !truth(&data["successor"]),
        "Short note is no longer the head of its result line (existing continuation or successor)",
    )?;
    if row["state"] == "bounced" {
        require(
            !truth(&data["review"]["operator_reopen"]),
            "Short note is already reopened for revision",
        )?;
        require(
            !max_revisions.is_null(),
            "Reopening a bounced short note requires a configured automation.max_revisions",
        )?;
        let limit = automation::revision_limit(max_revisions)?;
        require(
            automation::revisions_exhausted(row, limit),
            "Short-note review revisions are not exhausted. Automatic revision is still available.",
        )?;
    }
    Ok(())
}

fn reopened_review(row: &Value, envelope: &Value, event: &str) -> Result<Value> {
    let previous = &row["data"]["review"];
    let mut review = if row["state"] == "bounced" {
        let mut review = previous.clone();
        // The original signature covers the unmodified review in control_events.
        if let Some(fields) = review.as_object_mut()
            && fields.shift_remove("signature").is_some()
        {
            review["signed_review_hash"] = string(digest(previous)?);
        }
        review["operator_reason"] = envelope["reason"].clone();
        review
    } else {
        object([
            ("verdict", string("BOUNCE")),
            ("reason", envelope["reason"].clone()),
            ("reviewer", string("operator")),
            ("binding", previous["binding"].clone()),
        ])
    };
    review["operator_reopen"] = string(event);
    Ok(review)
}

// The digest's \d accepts every Unicode decimal digit. Each contiguous run
// consists of one or more ordered sets of 0..9.
fn ascii_digit(digit: char) -> char {
    if digit.is_ascii_digit() {
        return digit;
    }
    static DECIMAL: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| crate::regex(r"\d").expect("decimal digit"));
    let code = u32::from(digit);
    let mut start = code;
    while let Some(prev) = char::from_u32(start - 1)
        && DECIMAL.is_match(prev.encode_utf8(&mut [0; 4]))
    {
        start -= 1;
    }
    char::from(b'0' + ((code - start) % 10) as u8)
}

// Compare and increment decimal labels as strings. A review number is text,
// with no machine-integer bound, and must never wrap back to an earlier item.
fn next_point(number: &mut String) {
    let prefix = number.trim_end_matches('9').len();
    let zeros = number.len() - prefix;
    number.truncate(prefix);
    let digit = number.pop().unwrap_or('0');
    number.push(char::from(digit as u8 + 1));
    number.extend(std::iter::repeat_n('0', zeros));
}

fn numbered_feedback(review: &str, operator: &str) -> String {
    // Count the review verbatim and keep it last. Appending whitespace would
    // turn a trailing reference like "see Section 2." into a feedback point.
    let mut number = feedback_points(review)
        .map(|m| {
            m.as_str()
                .chars()
                .map(ascii_digit)
                .skip_while(|&c| c == '0')
                .collect::<String>()
        })
        .max_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)))
        .unwrap_or_default();
    let mut combined = String::from("Operator request\n");
    let mut cursor = 0;
    // Older accepted requests may contain inline mathematical references.
    for point in
        feedback_points(&format!("{operator}\n")).filter(|p| starts_line(operator, p.start()))
    {
        combined.push_str(&operator[cursor..point.start()]);
        next_point(&mut number);
        combined.push_str(&number);
        cursor = point.end();
    }
    if cursor == 0 {
        next_point(&mut number);
        combined.push_str(&number);
        combined.push_str(". ");
    }
    combined.push_str(&operator[cursor..]);
    combined.push_str("\n\nReview\n");
    combined.push_str(review);
    combined
}

/// Only the writer's feedback combines the two reasons. Keep the review
/// attributed to its original reviewer in the ledger.
pub(crate) fn feedback(review: &Value) -> Value {
    let mut feedback = review.clone();
    if truth(&review["operator_reopen"])
        && let Some(fields) = feedback.as_object_mut()
        && let Some(Value::String(reason)) = fields.shift_remove("operator_reason")
    {
        feedback["reason"] = string(numbered_feedback(s(&review["reason"]), &reason));
    }
    feedback
}

fn check_bounced_delivery(row: &Value, evidence: &Evidence<'_>) -> Result<()> {
    let data = &row["data"];
    require(
        !truth(&data["mathesis_delivery"]) && !truth(&data["publication_loop"]),
        "Bounced short note has Mathesis or publication evidence",
    )?;
    require(
        ![
            "draft_intent",
            "draft_receipt",
            "draft_revision_intent",
            "sent_receipt",
        ]
        .iter()
        .any(|key| truth(&data[*key]))
            && !evidence.attempts.iter().any(|a| a["item"] == row["id"])
            && !evidence.items.iter().any(|item| item["id"] == row["id"])
            && !evidence
                .journals
                .iter()
                .any(|entry| entry["task_id"] == row["id"]),
        "Bounced short note has mail delivery evidence",
    )
}

pub(crate) fn authorize(envelope: &Value, key: &[u8]) -> Result<String> {
    require(!key.is_empty(), "Review key is not configured")?;
    require(
        verify_typed_envelope(envelope, key, EnvelopeKind::ShortnoteReopen)?,
        "Invalid short-note reopen request or signature",
    )?;
    digest(envelope)
}

fn selected_link(row: &Value, note: &Value) -> bool {
    let tag = format!("outreach-task-{}", s(&note["id"]));
    [
        &row["request"]["inputs"]["selected_inputs"],
        &row["data"]["thread_inputs"]["selected_inputs"],
    ]
    .into_iter()
    .flat_map(array)
    .any(|input| input["release_tag"] == tag)
}

fn linked(row: &Value, note: &Value, hash: &str, mathesis: bool) -> Result<bool> {
    Ok(declared_link(row, note, hash, mathesis)? || selected_link(row, note))
}

fn declared_link(row: &Value, note: &Value, hash: &str, mathesis: bool) -> Result<bool> {
    let inputs = &row["request"]["inputs"];
    let pipeline = &inputs["pipeline"];
    let matches = |id: &Value, bound: &Value| {
        id == &note["id"] && (mathesis || bound.is_null() || bound == hash)
    };
    Ok(
        matches(&pipeline["note_task_id"], &pipeline["note_result_hash"])
            || matches(
                &inputs["automation_parent"]["task_id"],
                &inputs["automation_parent"]["result_hash"],
            )
            || inputs["note"]["task_id"] == note["id"]
            || (inputs["note"].is_object()
                && match row["_embedded_note_hash"].as_str() {
                    Some(projected) => projected == hash,
                    None => digest(&inputs["note"])? == hash,
                })
            || [
                &inputs["note_sources"],
                &row["data"]["result"]["note_sources"],
            ]
            .into_iter()
            .flat_map(array)
            .any(|link| matches(&link["task_id"], &link["result_hash"])),
    )
}

fn attachment_link(row: &Value, note: &Value) -> bool {
    let data = &row["data"];
    let packet = data
        .get("packet_override")
        .filter(|p| truth(p))
        .unwrap_or(&data["result"]["packet"]);
    let artifacts = array(&note["data"]["result"]["artifacts"]);
    !artifacts.is_empty()
        && [packet, &data["draft_revision_intent"]["packet"]]
            .into_iter()
            .flat_map(|packet| array(&packet["attachments"]))
            .any(|attachment| {
                gates::attachment_hash(attachment)
                    .is_ok_and(|hash| artifacts.iter().any(|artifact| artifact["sha256"] == hash))
            })
}

fn check_delivery(row: &Value) -> Result<()> {
    let data = &row["data"];
    let delivery = &data["mathesis_delivery"];
    let has_publication = [
        &data["doi"],
        &data["public_record"],
        &data["publication_receipt"],
        &data["publication_loop"]["doi"],
        &data["result"]["doi"],
        &data["result"]["public_record"],
        &delivery["public_link"],
        &delivery["envelope"]["metadata"]["doi"],
        &delivery["collection_envelope"]["metadata"]["doi"],
    ]
    .into_iter()
    .any(truth);
    require(
        !has_publication,
        "Short-note version already has a public record or DOI",
    )?;
    let publication = &data["publication_loop"];
    require(
        publication["phase"] != "queued" && !truth(&publication["request"]),
        "Short-note publication has already been queued",
    )?;
    require(
        row["state"] != "verified"
            && (!truth(delivery) || delivery["phase"] == "ready")
            && !truth(&delivery["request_hash"])
            && !truth(&delivery["receipt"])
            && !truth(&data["note_chain"]),
        "Mathesis delivery has already started",
    )
}

fn retired(data: &Value, pool: &[Value]) -> bool {
    truth(&data["cleanup"]["deleted"])
        && (!truth(&data["owned_sandbox_id"])
            || truth(&data["pool_sandbox_id"])
            || pool
                .iter()
                .any(|entry| entry["sandbox_id"] == data["owned_sandbox_id"])
            || truth(&data["cleanup"]["sandbox_retired"]))
}

fn check_execution(row: &Value, pool: &[Value]) -> Result<()> {
    let data = &row["data"];
    require(
        !crate::collection::active(&row["state"])
            && !s(&row["state"]).ends_with("-unknown")
            && (!truth(&data["agent_id"]) && !truth(&data["owned_sandbox_id"])
                || retired(data, pool))
            && !array(&data["execution_history"]).iter().any(|entry| {
                truth(&entry["agent_id"])
                    && entry["agent_id"] != data["agent_id"]
                    && !retired(entry, pool)
            }),
        EXECUTION_PENDING,
    )
}

pub(crate) struct Plan {
    pub review: Value,
    pub mathesis: Vec<Value>,
    pub mail: Vec<Value>,
    pub mail_linked: bool,
    pub publication_identities: Vec<Value>,
    pub artifacts: Value,
}

pub(crate) fn publication_artifact(row: &Value) -> Option<&Value> {
    if row["state"] == "bounced" {
        return None;
    }
    let artifacts = array(&row["data"]["result"]["artifacts"]);
    artifacts
        .iter()
        .find(|a| {
            let name = s(&a["name"]);
            name.starts_with("note-v") && name.ends_with(".json")
        })
        .or_else(|| artifacts.iter().find(|a| a["name"] == "metadata.json"))
}

fn publication_metadata(artifact: &Value, raw: &str) -> Result<Value> {
    require(
        artifact["sha256"] == sha256(raw.as_bytes())
            && artifact["bytes"].as_u64() == Some(raw.len() as u64),
        "Short-note publication identity differs from the reviewed artifact",
    )?;
    let value = parse_unique(raw)?;
    let metadata = value.get("metadata").unwrap_or(&value);
    publication_identity(metadata)
}

fn publication_identity(metadata: &Value) -> Result<Value> {
    let id = s(&metadata["id"]);
    require(
        !id.is_empty()
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && metadata["revision"].as_u64().is_some_and(|n| n > 0),
        "Invalid short-note publication identity",
    )?;
    Ok(object([
        ("id", metadata["id"].clone()),
        ("revision", metadata["revision"].clone()),
    ]))
}

fn add_checkpoint(row: &Value, identities: &mut Vec<Value>) -> Result<()> {
    let checkpoint = &row["data"]["publication_loop"];
    if truth(&checkpoint["note_id"]) && truth(&checkpoint["revision"]) {
        let identity = publication_identity(&object([
            ("id", checkpoint["note_id"].clone()),
            ("revision", checkpoint["revision"].clone()),
        ]))?;
        if !identities.contains(&identity) {
            identities.push(identity);
        }
    }
    Ok(())
}

pub(crate) fn check_public_release(metadata: &Value, release: &Value) -> Result<()> {
    if release.is_null() {
        return Ok(());
    }
    let body = s(&release["body"]).trim();
    if body != "Versioned short-note artifacts and publication receipts." {
        let state = parse_unique(body)?;
        require(
            state["schema_version"] == "short-note-state.v1"
                && state["id"] == metadata["id"]
                && state["versions"].is_object(),
            "Private release receipt identity mismatch",
        )?;
        let version = crate::py_str(&metadata["revision"]);
        let entry = &state["versions"][version.as_str()];
        require(
            !truth(&entry["publication"]) && !truth(&entry["doi"]) && !truth(&entry["record_id"]),
            "Short-note version already has a public record or DOI",
        )?;
    }
    let request = object([
        ("schema_version", string("short-note-request.v1")),
        ("id", metadata["id"].clone()),
        ("action", string("publish")),
        ("revision", metadata["revision"].clone()),
    ]);
    let raw = dumps(
        &request,
        SerializeOptions {
            sort_keys: true,
            indent: Some("  "),
            ..SerializeOptions::default()
        },
    )? + "\n";
    let name = format!("request-{}.json", &sha256(raw.as_bytes())[..24]);
    require(release["assets"].is_array(), RELEASE_UNAVAILABLE)?;
    require(
        !array(&release["assets"])
            .iter()
            .any(|asset| asset["name"] == name),
        "Short-note publication has already been queued",
    )
}

pub(crate) fn check_publication(
    row: &Value,
    mut identities: Vec<Value>,
    resource: &dyn Fn(&Value) -> Result<Vec<u8>>,
    release: Option<&crate::ingest::NoteReleaseRead<'_>>,
) -> Result<()> {
    if let Some(artifact) = publication_artifact(row) {
        let raw =
            resource(artifact).map_err(|_| outreach_canon::Error::new(PUBLICATION_UNAVAILABLE))?;
        let metadata = publication_metadata(
            artifact,
            std::str::from_utf8(&raw)
                .map_err(|_| outreach_canon::Error::new("Invalid reviewed publication identity"))?,
        )?;
        if !identities.contains(&metadata) {
            identities.push(metadata);
        }
    }
    for metadata in identities {
        let tag = format!("short-note-{}", s(&metadata["id"]));
        let read = release.ok_or_else(|| outreach_canon::Error::new(RELEASE_UNAVAILABLE))?;
        let observed =
            read(&tag).map_err(|_| outreach_canon::Error::new(PUBLICATION_UNAVAILABLE))?;
        check_public_release(&metadata, &observed)?;
    }
    Ok(())
}

pub(crate) fn attachment_gate(packet: &Value, states: &[Value], rows: &[Value]) -> Result<()> {
    let attachments = array(&packet["attachments"]);
    if attachments.is_empty() {
        return Ok(());
    }
    let versions: Vec<_> = states
        .iter()
        .filter(|state| s(&state["key"]).starts_with(ARTIFACT_PREFIX))
        .map(|state| &state["payload"])
        .collect();
    if versions.is_empty() {
        return Ok(());
    }
    for item in attachments {
        let hash = gates::attachment_hash(item)?;
        if !versions
            .iter()
            .any(|version| array(&version["sha256"]).iter().any(|sha| sha == &hash))
        {
            continue;
        }
        let mut passed = false;
        for row in rows {
            if row["kind"] == "shortnote"
                && ["approved", "handoff-ready", "verified"].contains(&s(&row["state"]))
                && array(&row["data"]["result"]["artifacts"])
                    .iter()
                    .any(|artifact| artifact["sha256"] == hash)
                && crate::transitions::review_current(row, &row["request"]["workflow_hash"])?
            {
                passed = true;
                break;
            }
        }
        require(passed, MAIL_HOLD)?;
    }
    Ok(())
}

pub(crate) struct Evidence<'a> {
    pub max_revisions: &'a Value,
    pub rows: &'a [Value],
    pub states: &'a [Value],
    pub attempts: &'a [Value],
    pub items: &'a [Value],
    pub journals: &'a [Value],
}

pub(crate) fn supersede(row: &Value, envelope: &Value) -> Result<Value> {
    let mut data = row["data"].clone();
    let fields = data
        .as_object_mut()
        .ok_or_else(|| outreach_canon::Error::new("Invalid Mathesis task data"))?;
    if let Some(delivery) = fields.shift_remove("mathesis_delivery") {
        data["superseded_mathesis_delivery"] = delivery;
    }
    for (key, value) in supersede_fields(row, envelope).as_object().unwrap() {
        data[key] = value.clone();
    }
    Ok(data)
}

fn supersede_fields(row: &Value, envelope: &Value) -> Value {
    let mut data = object([
        ("reason", envelope["reason"].clone()),
        ("reopened_note_task_id", envelope["task_id"].clone()),
    ]);
    if let Some(delivery) = row["data"].get("mathesis_delivery") {
        data["superseded_mathesis_delivery"] = delivery.clone();
    }
    data
}

fn check_mail(
    other: &Value,
    attached: bool,
    evidence: &Evidence<'_>,
    barrier: &Value,
    plan: &mut Plan,
) -> Result<()> {
    plan.mail_linked = true;
    let id = &other["id"];
    let mail = &other["data"];
    require(
        other["state"] != "verified"
            && !truth(&mail["sent_receipt"])
            && !evidence
                .items
                .iter()
                .any(|item| item["id"] == *id && item["state"] == "verified"),
        "Mail already sent this short-note version",
    )?;
    require(
        !truth(&mail["draft_intent"])
            && !truth(&mail["draft_receipt"])
            && !truth(&mail["draft_revision_intent"])
            && !evidence.attempts.iter().any(|attempt| {
                attempt["item"] == *id && !["rejected", "not-sent"].contains(&s(&attempt["status"]))
            })
            && barrier["block_all"] != true
            && !array(&barrier["blocked_tasks"]).contains(id),
        MAIL_PENDING,
    )?;
    // Declared sources already wait at the exact-PASS source gate.
    // Legacy attachment-only mail needs an explicit hold.
    if attached
        && [
            "awaiting-mailbox",
            "owner-draft",
            "approved",
            "awaiting-review",
        ]
        .contains(&s(&other["state"]))
    {
        plan.mail.push(id.clone());
    }
    Ok(())
}

pub(crate) fn plan(
    row: &Value,
    envelope: &Value,
    event: &str,
    evidence: Evidence<'_>,
) -> Result<Plan> {
    // Apply today's input rules only to new controls, after the replay check.
    reason(&envelope["reason"])?;
    target(row, evidence.max_revisions)?;
    let data = &row["data"];
    let hash = crate::note_chain::result_hash(row)?;
    require(
        row["id"] == envelope["task_id"]
            && row["revision"].is_i64()
            && row["revision"] == envelope["revision"]
            && row["request_hash"] == envelope["request_hash"]
            && data["result"].is_object()
            && envelope["result_hash"] == hash,
        "Short-note request, revision or result changed",
    )?;
    check_delivery(row)?;
    let bounced = row["state"] == "bounced";
    if bounced {
        check_bounced_delivery(row, &evidence)?;
    }
    // Only a previously approved version can leave an attachment hold.
    let hashes = if bounced {
        vec![]
    } else {
        array(&data["result"]["artifacts"])
            .iter()
            .filter_map(|a| a["sha256"].as_str().map(string))
            .collect()
    };
    let ids = gates::problem_ids(row);
    let mut later = false;
    let mut plan = Plan {
        review: reopened_review(row, envelope, event)?,
        mathesis: vec![],
        mail: vec![],
        mail_linked: false,
        publication_identities: vec![],
        artifacts: object([
            ("task_id", row["id"].clone()),
            ("result_hash", string(&hash)),
            ("sha256", Value::Array(hashes)),
        ]),
    };
    add_checkpoint(row, &mut plan.publication_identities)?;
    let pool = evidence
        .states
        .iter()
        .find(|entry| entry["key"] == "sandbox_pool")
        .map_or(&[][..], |entry| array(&entry["payload"]));
    let barrier = crate::send_journal::barrier(evidence.journals, false);
    let mut attachment_candidates = Vec::new();
    for other in evidence.rows {
        if other["id"] == row["id"] {
            later = true;
            continue;
        }
        match s(&other["kind"]) {
            "shortnote" => require(
                !linked(other, row, &hash, true)?
                    && (!later || ids.is_disjoint(&gates::problem_ids(other))),
                "Short note is no longer the head of its result line",
            )?,
            "mathesis" if linked(other, row, &hash, true)? => {
                require(!bounced, "Bounced short note has a linked Mathesis task")?;
                check_execution(other, pool)?;
                check_delivery(other)?;
                add_checkpoint(other, &mut plan.publication_identities)?;
                if other["state"] != "superseded"
                    && ((other["state"] == "queued" && unstarted(other))
                        || retired(&other["data"], pool))
                {
                    plan.mathesis.push(other["id"].clone());
                }
            }
            "reply" | "firstcontact" => {
                let declared = declared_link(other, row, &hash, false)?;
                let attached = !declared && selected_link(other, row);
                if declared || attached {
                    require(!bounced, "Bounced short note has linked mail")?;
                    check_mail(other, attached, &evidence, &barrier, &mut plan)?;
                } else {
                    attachment_candidates.push(other);
                }
            }
            _ => {}
        }
    }
    for state in evidence.states {
        let selection = &state["payload"];
        let has_doi = truth(&selection["decisions"]["doi"]);
        if s(&state["key"]).starts_with("publication-selection:")
            && (has_doi || (bounced && selection["package_id"].is_string()))
            && array(&data["result"]["artifacts"])
                .iter()
                .any(|a| a["sha256"] == selection["package_id"])
        {
            require(
                !has_doi,
                "Short-note version already has a public record or DOI",
            )?;
            require(!bounced, "Bounced short note has a publication selection")?;
        }
    }
    for other in attachment_candidates {
        if attachment_link(other, row) {
            require(!bounced, "Bounced short note has linked mail")?;
            check_mail(other, true, &evidence, &barrier, &mut plan)?;
        }
    }
    Ok(plan)
}

pub fn request(input: &Value) -> Result<Value> {
    if input["operation"] == "attachment-gate" {
        attachment_gate(
            &input["packet"],
            array(&input["states"]),
            array(&input["rows"]),
        )?;
        return Ok(Value::Null);
    }
    if input["operation"] == "reason" {
        reason(&input["reason"])?;
        return Ok(Value::Null);
    }
    if input["operation"] == "target" {
        target(&input["row"], &input["max_revisions"])?;
        return Ok(Value::Null);
    }
    if input["operation"] == "feedback" {
        return Ok(feedback(&input["review"]));
    }
    if input["operation"] == "publication-identity" {
        let metadata = publication_metadata(&input["artifact"], s(&input["raw"]))?;
        return Ok(metadata);
    }
    if input["operation"] == "public-release" {
        check_public_release(&input["metadata"], &input["release"])?;
        return Ok(Value::Null);
    }
    let envelope = &input["envelope"];
    let event = authorize(envelope, s(&input["key"]).as_bytes())?;
    if input["seen"] == true {
        return Ok(object([("replay", true.into())]));
    }
    let plan = plan(
        &input["row"],
        envelope,
        &event,
        Evidence {
            max_revisions: &input["max_revisions"],
            rows: array(&input["rows"]),
            states: array(&input["states"]),
            attempts: array(&input["attempts"]),
            items: array(&input["items"]),
            journals: array(&input["journals"]),
        },
    )?;
    let mathesis = plan
        .mathesis
        .iter()
        .map(|id| {
            let row = array(&input["rows"])
                .iter()
                .find(|r| r["id"] == *id)
                .ok_or_else(|| outreach_canon::Error::new("Unknown Mathesis task"))?;
            Ok(object([
                ("id", id.clone()),
                ("data", supersede_fields(row, envelope)),
            ]))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(object([
        ("writer_reason", feedback(&plan.review)["reason"].clone()),
        ("review", plan.review),
        ("mathesis", Value::Array(mathesis)),
        ("mail", Value::Array(plan.mail)),
        ("mail_linked", plan.mail_linked.into()),
        ("mail_hold", string(MAIL_HOLD)),
        ("publication_identities", plan.publication_identities.into()),
        ("artifacts", plan.artifacts),
        (
            "publication_artifact",
            publication_artifact(&input["row"])
                .cloned()
                .unwrap_or(Value::Null),
        ),
    ]))
}
