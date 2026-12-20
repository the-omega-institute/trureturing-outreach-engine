//! Policy for an operator's signed return of an exact short note to its writer.
use crate::ingest::unstarted;
use crate::{array, gates, object, s, string, truth, validation::require};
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

pub fn reason(value: &Value) -> Result<()> {
    require(
        value.as_str().is_some_and(|reason| {
            !reason.trim_matches(crate::text::whitespace).is_empty()
                && reason.chars().count() <= REASON_LIMIT
        }),
        "Short-note reopen needs a reason of 1 to 300 characters",
    )
}

pub fn target(row: &Value) -> Result<()> {
    require(
        row["kind"] == "shortnote"
            && row["state"] == "handoff-ready"
            && row["data"]["review"]["verdict"] == "PASS",
        "Short-note reopen requires a handoff-ready short note with PASS",
    )
}

pub(crate) fn authorize(envelope: &Value, key: &[u8]) -> Result<String> {
    require(!key.is_empty(), "Review key is not configured")?;
    require(
        verify_typed_envelope(envelope, key, EnvelopeKind::ShortnoteReopen)?,
        "Invalid short-note reopen request or signature",
    )?;
    reason(&envelope["reason"])?;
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
        for version in &versions {
            if !array(&version["sha256"]).iter().any(|sha| sha == &hash) {
                continue;
            }
            let current = rows.iter().find(|row| row["id"] == version["task_id"]);
            let passed = match current {
                Some(row) => {
                    ["approved", "handoff-ready", "verified"].contains(&s(&row["state"]))
                        && crate::transitions::review_current(
                            row,
                            &row["request"]["workflow_hash"],
                        )?
                        && version["result_hash"] == crate::note_chain::result_hash(row)?
                }
                None => false,
            };
            require(passed, MAIL_HOLD)?;
        }
    }
    Ok(())
}

pub(crate) struct Evidence<'a> {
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

pub(crate) fn plan(
    row: &Value,
    envelope: &Value,
    event: &str,
    evidence: Evidence<'_>,
) -> Result<Plan> {
    target(row)?;
    let data = &row["data"];
    let hash = crate::note_chain::result_hash(row)?;
    require(
        row["revision"].is_i64()
            && row["revision"] == envelope["revision"]
            && row["request_hash"] == envelope["request_hash"]
            && envelope["result_hash"] == hash,
        "Short-note request, revision or result changed",
    )?;
    require(
        !truth(&data["continuation_id"]) && !truth(&data["successor"]),
        "Short note is no longer the head of its result line",
    )?;
    check_delivery(row)?;
    let ids = gates::problem_ids(row);
    let mut later = false;
    let mut plan = Plan {
        review: object([
            ("verdict", string("BOUNCE")),
            ("reason", envelope["reason"].clone()),
            ("reviewer", string("operator")),
            ("binding", data["review"]["binding"].clone()),
            ("operator_reopen", string(event)),
        ]),
        mathesis: vec![],
        mail: vec![],
        mail_linked: false,
        publication_identities: vec![],
        artifacts: object([
            ("task_id", row["id"].clone()),
            ("result_hash", string(&hash)),
            (
                "sha256",
                array(&data["result"]["artifacts"])
                    .iter()
                    .filter_map(|a| a["sha256"].as_str().map(string))
                    .collect::<Vec<_>>()
                    .into(),
            ),
        ]),
    };
    add_checkpoint(row, &mut plan.publication_identities)?;
    let pool = evidence
        .states
        .iter()
        .find(|entry| entry["key"] == "sandbox_pool")
        .map_or(&[][..], |entry| array(&entry["payload"]));
    let barrier = crate::send_journal::barrier(evidence.journals, false);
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
                let attached =
                    !declared && (selected_link(other, row) || attachment_link(other, row));
                if !declared && !attached {
                    continue;
                }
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
                            attempt["item"] == *id
                                && !["rejected", "not-sent"].contains(&s(&attempt["status"]))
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
            }
            _ => {}
        }
    }
    for state in evidence.states {
        let selection = &state["payload"];
        if s(&state["key"]).starts_with("publication-selection:")
            && truth(&selection["decisions"]["doi"])
            && array(&data["result"]["artifacts"])
                .iter()
                .any(|a| a["sha256"] == selection["package_id"])
        {
            return Err(outreach_canon::Error::new(
                "Short-note version already has a public record or DOI",
            ));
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
        target(&input["row"])?;
        return Ok(Value::Null);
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
