//! Direct exact-PASS collection. The serialized coordinator supplies immutable
//! bytes and transport observations; this reducer owns policy and recovery.
use crate::{
    Environment, array, builders, envelopes, gates, ingest, mathesis_delivery as delivery, object,
    publication, s, shortnote_package, string, truth,
    validation::{hex, require},
};
use outreach_canon::{Result, Value, digest, parse_unique, sha256};

pub const SCHEMA: &str = "outreach.note-chain.v1";
mod blocked;
mod projection;
mod scope;
mod telemetry;
pub(crate) use projection::{previous_matches, result_hash};
pub use scope::{plan, rescope};
pub use telemetry::{policy, refusal_counts, report};

pub fn validate_config(config: &Value) -> Result<()> {
    if let Some(section) = config.get("note_chain") {
        require(section.is_object(), "note_chain must be an object")?;
        for key in ["enabled", "mathesis", "firstcontact"] {
            if let Some(value) = section.get(key) {
                require(
                    value.is_boolean() || (key == "mathesis" && value == "shadow"),
                    format!(
                        "note_chain.{key} must be a boolean{}",
                        if key == "mathesis" { " or shadow" } else { "" }
                    ),
                )?;
            }
        }
    }
    Ok(())
}
pub fn enabled(config: &Value) -> bool {
    config["note_chain"]["enabled"] == true
        && (config["note_chain"]["mathesis"] == true || shadow(config))
}
pub fn shadow(config: &Value) -> bool {
    config["note_chain"]["mathesis"] == "shadow"
}
/// Ownership survives disabling: a frozen version must never spawn a second executor.
pub fn owns(row: &Value) -> bool {
    let claim = &row["data"]["note_chain"];
    row["kind"] == "shortnote"
        && claim["schema"] == SCHEMA
        && claim["workflow_hash"] == row["request"]["workflow_hash"]
        && result_hash(row).is_ok_and(|h| claim["result_hash"] == h)
}
fn stage<T>(result: delivery::StageResult<T>) -> Result<T> {
    result.map_err(|e| outreach_canon::Error::new(s(&e.summary["reason"])))
}
fn edit(row: &Value, data: Value, state: &str) -> Value {
    object([
        ("id", row["id"].clone()),
        ("revision", row["revision"].clone()),
        ("state", string(state)),
        ("data", data),
    ])
}
fn response(
    input: &Value,
    edits: Vec<Value>,
    reservation: Value,
    effect: Value,
    reason: &str,
) -> Result<Value> {
    Ok(object([
        ("schema", string(SCHEMA)),
        ("snapshot_hash", string(digest(&input["snapshot"])?)),
        ("edits", Value::Array(edits)),
        ("reservation", reservation),
        ("effect", effect),
        ("reason", string(reason)),
        ("blocked", Value::Null),
        ("shadow", Value::Null),
    ]))
}
fn effect(kind: &str, payload: Value) -> Value {
    object([("kind", string(kind)), ("payload", payload)])
}
fn coordinate(envelope: &Value) -> Result<String> {
    let m = &envelope["metadata"];
    Ok(format!(
        "mathesis-collection:{}",
        digest(&Value::Array(vec![
            m["producer"].clone(),
            m["work_id"].clone(),
            m["version"].clone()
        ]))?
    ))
}
fn descriptor(row: &Value, a: &Value) -> Result<()> {
    require(
        a["release_tag"] == format!("outreach-task-{}", s(&row["id"]))
            && crate::regex(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$")?.is_match(s(&a["name"]))
            && hex(&a["sha256"], 64)
            && a["bytes"]
                .as_u64()
                .is_some_and(|n| n > 0 && n <= 30 * 1024 * 1024),
        "Invalid immutable reviewed artifact descriptor",
    )
}
fn bytes(row: &Value, a: &Value, resource: &dyn Fn(&Value) -> Result<Vec<u8>>) -> Result<Vec<u8>> {
    descriptor(row, a)?;
    let raw = resource(a)?;
    require(
        a["bytes"].as_u64() == Some(raw.len() as u64) && a["sha256"] == sha256(&raw),
        "Artifact differs from exact PASS bytes",
    )?;
    Ok(raw)
}
fn json(raw: &[u8]) -> Result<Value> {
    parse_unique(
        std::str::from_utf8(raw)
            .map_err(|_| outreach_canon::Error::new("Invalid reviewed UTF-8"))?,
    )
}
pub(super) fn exact(row: &Value, secret: &[u8]) -> Result<()> {
    let r = &row["data"]["result"];
    let review = &row["data"]["review"];
    require(
        row["kind"] == "shortnote"
            && ["approved", "handoff-ready", "verified"].contains(&s(&row["state"]))
            && row["request"]["inputs"]["note_round"] != "draft"
            && r["outcome"] == "completed"
            && review["verdict"] == "PASS"
            && review["binding"]["task_id"] == row["id"]
            && review["binding"]["result_hash"] == result_hash(row)?
            && review["binding"]["workflow_hash"] == row["request"]["workflow_hash"],
        "Short note requires its exact final PASS binding",
    )?;
    envelopes::validate_review(review, secret)?;
    require(
        row["data"]["hold_kind"] != "archive-only"
            && r["value_assessment"]["verdict"] != "trivial"
            && r["formalization_gaps"].is_array()
            && ["incremental", "substantial"].contains(&s(&r["value_assessment"]["verdict"])),
        "Archive-only, trivial or incomplete closure blocks the note chain",
    )?;
    crate::validation::value_assessment(r, true)?;
    Ok(())
}
fn gate(
    row: &Value,
    rows: &[Value],
    states: &Value,
    env: &Environment<'_>,
    secret: &[u8],
) -> Result<()> {
    exact(row, secret)?;
    require(
        env.config["paused"] == false
            && env.config["kinds"]["mathesis"] == true
            && env.config["mathesis"]["mode"] == "deliver"
            && env.config["mathesis"]["test_only"] != true,
        "Mathesis delivery is inactive",
    )?;
    gates::pipeline(&row["request"], rows, env)?;
    gates::parent(&row["request"], rows, env)?;
    gates::owner(&row["request"], env)?;
    // Existing revision policy needs the table-shaped snapshot, including sent evidence.
    gates::note_revisions(row, rows, states, &Value::Null)?;
    Ok(())
}
pub fn legacy_source(child: &Value, row: &Value) -> bool {
    let inputs = &child["request"]["inputs"];
    child["kind"] == "mathesis"
        && (inputs["pipeline"]["note_task_id"] == row["id"]
            || array(&inputs["note_sources"])
                .iter()
                .any(|link| link["task_id"] == row["id"])
            || inputs["automation_parent"]["task_id"] == row["id"])
}
pub fn legacy_exact(child: &Value, row: &Value) -> bool {
    let inputs = &child["request"]["inputs"];
    let hash = &row["data"]["review"]["binding"]["result_hash"];
    (inputs["pipeline"]["note_task_id"] == row["id"]
        && inputs["pipeline"]["note_result_hash"] == *hash)
        || array(&inputs["note_sources"])
            .iter()
            .any(|link| link["task_id"] == row["id"] && link["result_hash"] == *hash)
        || (inputs["automation_parent"]["task_id"] == row["id"]
            && inputs["automation_parent"]["result_hash"] == *hash)
}
/// Transport errors do not invent a new intent. The next tick repeats the same
/// immutable POST or readback; definitive version conflicts remain held.
pub fn reduce(
    input: &Value,
    resource: &dyn Fn(&Value) -> Result<Vec<u8>>,
    secret: &[u8],
) -> Result<Value> {
    require(
        input["schema"] == SCHEMA && input["snapshot"].is_object(),
        "Invalid note-chain request",
    )?;
    let config = &input["snapshot"]["config"];
    validate_config(config)?;
    if !enabled(config) {
        return response(input, vec![], Value::Null, Value::Null, "disabled");
    }
    let rows = array(&input["snapshot"]["rows"]);
    let row = rows
        .iter()
        .find(|r| r["id"] == input["task_id"])
        .ok_or_else(|| outreach_canon::Error::new("Unknown note task"))?;
    // A frozen claim survives true -> shadow. Report its original handle without
    // downloading, revalidating or implying that another delivery would occur.
    if shadow(config) && (owns(row) || truth(&row["data"]["mathesis_delivery"])) {
        let envelope = &row["data"]["mathesis_delivery"]["envelope"];
        let metadata = object([
            ("id", envelope["metadata"]["work_id"].clone()),
            ("revision", envelope["metadata"]["version"].clone()),
        ]);
        let mut value = response(input, vec![], Value::Null, Value::Null, "claimed")?;
        value["shadow"] = blocked::summary(row, &metadata, "claimed", envelope);
        return Ok(value);
    }
    let cached = &input["snapshot"]["blocked"][s(&row["id"])];
    if blocked::unchanged(input, cached, secret)? {
        let mut value = response(input, vec![], Value::Null, Value::Null, "blocked unchanged")?;
        if shadow(config) {
            value["shadow"] = cached["shadow"].clone();
        }
        return Ok(value);
    }
    if shadow(config) && input["observation"]["unavailable"] == true {
        let mut value = response(
            input,
            vec![],
            Value::Null,
            Value::Null,
            "Observation unavailable",
        )?;
        value["shadow"] =
            blocked::summary(row, &Value::Null, "Observation unavailable", &Value::Null);
        return Ok(value);
    }
    let mut context = blocked::Context::default();
    match advance(input, row, rows, resource, secret, &mut context) {
        Ok(value) => Ok(value),
        Err(error) => blocked::refused(input, row, &context, &error.to_string(), secret),
    }
}
fn advance(
    input: &Value,
    row: &Value,
    rows: &[Value],
    resource: &dyn Fn(&Value) -> Result<Vec<u8>>,
    secret: &[u8],
    context: &mut blocked::Context,
) -> Result<Value> {
    let snapshot = &input["snapshot"];
    let config = &snapshot["config"];
    let is_shadow = shadow(config);
    let old = &row["data"]["note_chain"];
    if truth(old) && !owns(row) {
        let reason = "Claim hashes changed; current version belongs to the normal path; retain original intent";
        require(!is_shadow, reason)?;
        let mut data = row["data"].clone();
        if old["hold_reason"] == reason {
            return response(input, vec![], Value::Null, Value::Null, reason);
        }
        data["note_chain"]["hold_reason"] = string(reason);
        return response(
            input,
            vec![edit(row, data, s(&row["state"]))],
            Value::Null,
            Value::Null,
            reason,
        );
    }
    let children: Vec<_> = rows
        .iter()
        .filter(|r| legacy_source(r, row) && r["state"] != "superseded")
        .collect();
    require(
        children.iter().all(|r| {
            legacy_exact(r, row)
                && r["state"] == "queued"
                && ingest::unstarted(r)
                && !truth(&r["data"]["mathesis_delivery"])
        }),
        "Legacy executor retains its original handles",
    )?;
    // A late legacy derivation is retired before any further chain effect,
    // including after delivery. Never discard uncertain provider handles.
    if owns(row) && !children.is_empty() && !is_shadow {
        let edits = children
            .iter()
            .map(|child| {
                let mut data = child["data"].clone();
                data["note_chain_successor"] = row["id"].clone();
                edit(child, data, "superseded")
            })
            .collect();
        return response(
            input,
            edits,
            Value::Null,
            Value::Null,
            "late legacy child superseded",
        );
    }
    let workflow = |_: &str| Ok(row["request"]["workflow_hash"].clone());
    let env = Environment {
        config: config.clone(),
        tables: snapshot["tables"].clone(),
        workflow: &workflow,
    };
    gate(row, rows, &snapshot["ledger_tables"], &env, secret)?;
    let table = &env.tables["decisions"];
    let decision = &table["short_note_publication"];
    require(
        decision["enabled"] == true
            && truth(&decision["decision_ref"])
            && decision["purpose"] == "publication"
            && truth(&decision["processing_consent"])
            && decision["make_public_after_acceptance"] == true,
        "No standing publication authorization",
    )?;
    let policy = &env.tables["author_policy"];
    require(
        decision["ai_disclosure"]["level"] == "assisted"
            && ["with_lean", "without_lean"].iter().all(|v| {
                truth(&policy[format!("locked_statement_{v}")])
                    && decision["ai_disclosure"][format!("statement_{v}")]
                        == policy[format!("locked_statement_{v}")]
            }),
        "Standing disclosure differs from locked policy",
    )?;
    let (excluded, _) = stage(publication::exclusion(
        row,
        rows,
        table,
        decision,
        &Value::Null,
    ))?;
    require(excluded.is_none(), excluded.unwrap_or("Publication held"))?;
    if owns(row) && old["phase"] == "delivered" && !is_shadow {
        context.cacheable = false;
        let delivery = &row["data"]["mathesis_delivery"];
        if delivery["public_link"]["phase"] == "queued" {
            return response(input, vec![], Value::Null, Value::Null, "delivered");
        }
        if input["observation"]["public_link"]["phase"] == "queued" {
            let mut data = row["data"].clone();
            data["mathesis_delivery"]["public_link"] = input["observation"]["public_link"].clone();
            return response(
                input,
                vec![edit(row, data, s(&row["state"]))],
                Value::Null,
                Value::Null,
                "delivered",
            );
        }
        let envelope = &delivery["envelope"];
        stage(delivery::collection_receipt(
            &delivery["receipt"],
            &envelope["metadata"],
        ))?;
        gates::note_revisions(row, rows, &snapshot["ledger_tables"], &envelope["metadata"])?;
        return response(
            input,
            vec![],
            Value::Null,
            crate::note_chain_persistence::authorize(
                input,
                "queue-public-link",
                object([
                    ("envelope", envelope.clone()),
                    ("receipt", delivery["receipt"].clone()),
                ]),
            )?,
            "",
        );
    }
    if owns(row) && old["phase"] == "conflict" {
        require(!is_shadow, "version conflict held")?;
        return response(
            input,
            vec![],
            Value::Null,
            Value::Null,
            "version conflict held",
        );
    }
    require(
        owns(row) || !truth(&row["data"]["mathesis_delivery"]),
        "Existing selection takes precedence",
    )?;

    let artifacts = array(&row["data"]["result"]["artifacts"]);
    let manifests: Vec<_> = artifacts
        .iter()
        .filter(|a| {
            a["name"] == "handoff.json"
                || crate::regex(r"^note-v[1-9][0-9]*\.json$")
                    .is_ok_and(|re| re.is_match(s(&a["name"])))
                || a["name"] == "metadata.json"
        })
        .collect();
    let primary: Vec<_> = manifests
        .iter()
        .filter(|a| a["name"] != "metadata.json")
        .copied()
        .collect();
    let manifest = if primary.is_empty() {
        require(
            manifests.len() == 1,
            "Select one reviewed metadata manifest",
        )?;
        manifests[0]
    } else {
        require(primary.len() == 1, "Select one reviewed metadata manifest")?;
        primary[0]
    };
    let mut needed = vec![manifest.clone()];
    for role in ["note-pdf", "source-archive"] {
        let selected: Vec<_> = artifacts.iter().filter(|a| a["role"] == role).collect();
        require(
            selected.len() == 1,
            "Select one exact reviewed PDF/source ZIP pair",
        )?;
        needed.push(selected[0].clone());
    }
    needed.extend(
        artifacts
            .iter()
            .filter(|a| {
                a["role"] == "evidence"
                    && [".md", ".txt"]
                        .iter()
                        .any(|suffix| s(&a["name"]).ends_with(suffix))
            })
            .cloned(),
    );
    let mut missing = vec![];
    for a in &needed {
        descriptor(row, a)?;
        if resource(a).is_err() {
            missing.push(a.clone());
        } else {
            context.cacheable = false;
            bytes(row, a, resource)?;
            context.cacheable = true;
        }
    }
    if !missing.is_empty() {
        return response(
            input,
            vec![],
            Value::Null,
            effect("download", Value::Array(missing)),
            "",
        );
    }
    let manifest_value = json(&bytes(row, manifest, resource)?)?;
    let raw_metadata = if manifest["name"] == "metadata.json" {
        &manifest_value
    } else if manifest["name"] == "handoff.json" {
        require(
            manifest_value["schema_version"] == "outreach-mathesis-handoff.v1"
                && manifest_value["private_correspondence_included"] == false,
            "Scientific-only handoff required",
        )?;
        &manifest_value["source_note"]
    } else {
        require(
            manifest_value["schema_version"] == "short-note.v1",
            "Invalid reviewed note manifest",
        )?;
        &manifest_value["metadata"]
    };
    let (metadata, _) = shortnote_package::reviewed_metadata(raw_metadata)?;
    context.metadata = metadata.clone();
    if let Some(requested) = scope::after_metadata(snapshot, row, &metadata) {
        return response(input, vec![], Value::Null, effect("rescope", requested), "");
    }
    // Include metadata-only problem IDs on every attempt, including replay.
    let revision_metadata = object([(
        "origin",
        object([("problem_ids", metadata["problem_ids"].clone())]),
    )]);
    gates::note_revisions(row, rows, &snapshot["ledger_tables"], &revision_metadata)?;

    let pdf = &needed[1];
    let source = &needed[2];
    require(
        s(&pdf["name"]).ends_with(".pdf") && s(&source["name"]).ends_with(".zip"),
        "Missing reviewed PDF/source ZIP",
    )?;
    if manifest["name"] != "metadata.json" {
        let pair = shortnote_package::handoff_pair(
            &row["data"]["result"]["artifacts"],
            &manifest_value["files"],
        )?;
        require(
            pair.0 == s(&pdf["name"])
                && pair.1 == s(&source["name"])
                && manifest_value["files"][s(&pdf["name"])] == pdf["sha256"]
                && manifest_value["files"][s(&source["name"])] == source["sha256"],
            "Manifest differs from reviewed file hashes",
        )?;
    }
    let (excluded, _) = stage(publication::exclusion(
        row, rows, table, decision, &metadata,
    ))?;
    require(excluded.is_none(), excluded.unwrap_or("Publication held"))?;
    for artifact in [manifest, pdf, source] {
        if let Some(captures) =
            crate::regex(r"^(?:note-v([0-9]+)\.(?:json|pdf)|source-v([0-9]+)\.zip)$")?
                .captures(s(&artifact["name"]))
        {
            let revision = captures
                .get(1)
                .or_else(|| captures.get(2))
                .and_then(|m| m.as_str().parse::<u64>().ok());
            require(
                revision == metadata["revision"].as_u64(),
                "Reviewed filename differs from metadata revision",
            )?;
        }
    }
    let prior = builders::prior_work(row, &|a| bytes(row, a, resource))?;
    require(
        ["first-known", "prior-exists"].contains(&s(&prior["verdict"]))
            && prior["oracle_pro_check"] == true
            && truth(&prior["oracle_response_ref"])
            && truth(&prior["evidence"]),
        "Explicit first-known/prior-exists prior-work evidence required",
    )?;
    let package = object([
        ("metadata", metadata.clone()),
        ("pdf", pdf.clone()),
        ("source", source.clone()),
    ]);
    let package_hash = digest(&package)?;
    require(
        input["observation"]["rejected_package"] != package_hash,
        "Reviewed package failed scientific-only/privacy validation",
    )?;
    if input["observation"]["validated_package"] != package_hash {
        return response(
            input,
            vec![],
            Value::Null,
            effect("validate-package", package),
            "",
        );
    }
    let mut previous = None;
    if !owns(row) {
        for other in rows {
            let d = &other["data"]["mathesis_delivery"];
            let envelope = d.get("collection_envelope").unwrap_or(&d["envelope"]);
            let m = &envelope["metadata"];
            // Packaging may still be running before it has any envelope. A
            // known earlier source for this stable note is a pending predecessor.
            if other["kind"] == "mathesis"
                && other["state"] != "superseded"
                && d["phase"] != "delivered"
                && !truth(m)
            {
                let prior_source = rows.iter().any(|parent| {
                    parent["id"] != row["id"]
                        && legacy_source(other, parent)
                        && (parent["data"]["publication_loop"]["note_id"] == metadata["id"]
                            || array(&snapshot["ledger_tables"]["pipeline_state"]["rows"])
                                .iter()
                                .any(|state| {
                                    state["key"] == format!("note-coverage:{}", s(&parent["id"]))
                                        && result_hash(parent)
                                            .is_ok_and(|h| state["payload"]["result_hash"] == h)
                                        && state["payload"]["note_id"] == metadata["id"]
                                }))
                });
                require(
                    !prior_source,
                    "Pending legacy predecessor must finish first",
                )?;
            }
            if m["work_id"] != metadata["id"] {
                continue;
            }
            if m["schema"] == "mathesis.manuscript-delivery.v1" {
                require(
                    d["phase"] == "delivered",
                    "Pending legacy version must finish first",
                )?;
                require(
                    m["version"] != crate::py_str(&metadata["revision"]),
                    "Historical manuscript version already selected",
                )?;
                continue;
            }
            require(
                d["phase"] == "delivered",
                "Pending collected version must finish first",
            )?;
            stage(delivery::collection_receipt(&d["receipt"], m))?;
            let v = m["version"]
                .as_u64()
                .ok_or_else(|| outreach_canon::Error::new("Invalid collected version"))?;
            require(
                metadata["revision"].as_u64().is_some_and(|n| v < n),
                "Collection version already selected; never redeliver",
            )?;
            previous = Some(previous.map_or(v, |p: u64| p.max(v)));
        }
    }
    let mut selected = row.clone();
    let mut claim = if owns(row) {
        old.clone()
    } else {
        object([
            ("schema", string(SCHEMA)),
            ("result_hash", string(result_hash(row)?)),
            ("workflow_hash", row["request"]["workflow_hash"].clone()),
            ("phase", string("reserved")),
        ])
    };
    selected["data"]["note_chain"] = claim.clone();
    let envelope = if owns(row) {
        row["data"]["mathesis_delivery"]["envelope"].clone()
    } else {
        let mut choices = decision.clone();
        choices["source_file"] = source["name"].clone();
        choices["collection_previous_version"] = previous.map(Value::from).unwrap_or(Value::Null);
        builders::mathesis(
            &selected,
            &object([
                ("kind", string("short_note")),
                ("source_note", metadata.clone()),
                ("private_correspondence_included", false.into()),
            ]),
            &choices,
            &prior,
            secret,
            &env,
        )?
    };
    envelopes::validate_mathesis(&envelope, secret)?;
    require(
        !crate::regex(r"\.lean(?:$|[?#])")?.is_match(s(&metadata["evidence_url"]))
            || truth(&envelope["metadata"]["paper"]["lean"]),
        "Lean evidence requires a pinned public GitHub source reference",
    )?;
    require(
        envelope["result_hash"] == claim["result_hash"]
            && envelope["workflow_hash"] == claim["workflow_hash"],
        "Frozen selection differs from claim",
    )?;
    let request_hash = delivery::collection_request_hash(&envelope)?;
    let key = coordinate(&envelope)?;
    let reservation = &snapshot["reservations"][&key];
    require(
        !truth(reservation)
            || (reservation["request_hash"] == request_hash && reservation["task_id"] == row["id"]),
        "Collection version has a conflicting reservation",
    )?;
    if is_shadow {
        let mut value = response(input, vec![], Value::Null, Value::Null, "would-deliver")?;
        value["shadow"] = blocked::summary(row, &metadata, "would-deliver", &envelope);
        value["blocked"] = blocked::record(
            input,
            row,
            &metadata,
            "would-deliver",
            value["shadow"].clone(),
            secret,
        )?;
        return Ok(value);
    }
    context.cacheable = false;
    if !owns(row) {
        claim["request_hash"] = string(&request_hash);
        let mut data = row["data"].clone();
        data["note_chain"] = claim;
        data["mathesis_delivery"] = object([
            ("phase", string("pending")),
            ("envelope", envelope.clone()),
            ("request_hash", string(&request_hash)),
        ]);
        let mut edits = vec![edit(row, data, s(&row["state"]))];
        for child in children {
            let mut data = child["data"].clone();
            data["note_chain_successor"] = row["id"].clone();
            edits.push(edit(child, data, "superseded"));
        }
        return response(
            input,
            edits,
            object([
                ("key", string(key)),
                (
                    "value",
                    object([
                        ("request_hash", string(request_hash)),
                        ("task_id", row["id"].clone()),
                    ]),
                ),
            ]),
            Value::Null,
            "reserved",
        );
    }
    require(
        reservation["request_hash"] == request_hash && claim["request_hash"] == request_hash,
        "Missing original reservation",
    )?;
    let mut data = row["data"].clone();
    if input["observation"]["post_http_status"] == 409 {
        data["note_chain"]["phase"] = string("conflict");
        return response(
            input,
            vec![edit(row, data, s(&row["state"]))],
            Value::Null,
            Value::Null,
            "Mathesis version conflict held",
        );
    }
    let receipt = &data["mathesis_delivery"]["receipt"];
    if !truth(receipt) {
        if truth(&input["observation"]["receipt"]) {
            stage(delivery::collection_receipt(
                &input["observation"]["receipt"],
                &envelope["metadata"],
            ))?;
            data["mathesis_delivery"]["receipt"] = input["observation"]["receipt"].clone();
            data["note_chain"]["phase"] = string("readback");
            return response(
                input,
                vec![edit(row, data, s(&row["state"]))],
                object([
                    ("key", string(&key)),
                    (
                        "value",
                        object([
                            ("request_hash", string(&request_hash)),
                            ("task_id", row["id"].clone()),
                            ("receipt", input["observation"]["receipt"].clone()),
                        ]),
                    ),
                ]),
                Value::Null,
                "receipt recorded",
            );
        }
        // The adapter must acknowledge the exact closed snapshot after forced
        // persistence. A new reservation response never includes a POST effect.
        return response(
            input,
            vec![],
            Value::Null,
            crate::note_chain_persistence::authorize(input, "post", envelope)?,
            "",
        );
    }
    stage(delivery::collection_receipt(receipt, &envelope["metadata"]))?;
    if !truth(&input["observation"]["paper"]) {
        return response(
            input,
            vec![],
            Value::Null,
            effect("readback", envelope["metadata"].clone()),
            "",
        );
    }
    stage(delivery::validate_collected_paper(
        &input["observation"]["paper"],
        &envelope["metadata"],
    ))?;
    for kind in ["pdf", "source"] {
        let raw = resource(&object([("observation", string(format!("public:{kind}")))]))?;
        require(
            sha256(&raw) == envelope["metadata"]["review"][format!("{kind}_sha256")],
            "Public bytes differ from exact PASS",
        )?;
    }
    data["mathesis_delivery"]["phase"] = string("delivered");
    data["mathesis_delivery"]["collected_paper"] = input["observation"]["paper"].clone();
    data["note_chain"]["phase"] = string("delivered");
    response(
        input,
        vec![edit(row, data, s(&row["state"]))],
        Value::Null,
        Value::Null,
        "delivered",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shadow_is_the_only_non_boolean_mode() {
        for mode in [true.into(), false.into(), string("shadow")] {
            assert!(
                validate_config(&object([("note_chain", object([("mathesis", mode)]))])).is_ok()
            );
        }
        for mode in [1.into(), Value::Null, string("yes"), object([])] {
            assert!(
                validate_config(&object([("note_chain", object([("mathesis", mode)]))])).is_err()
            );
        }
        assert!(
            validate_config(&object([(
                "note_chain",
                object([("enabled", string("shadow"))])
            )]))
            .is_err()
        );
    }
    #[test]
    fn claim_hashes_control_legacy_execution_even_when_disabled() -> Result<()> {
        let mut row = object([
            ("id", string("synthetic-note")),
            ("kind", string("shortnote")),
            ("request", object([("workflow_hash", string("workflow"))])),
            ("data", object([("result", object([]))])),
        ]);
        row["data"]["note_chain"] = object([
            ("schema", string(SCHEMA)),
            ("result_hash", string(digest(&row["data"]["result"])?)),
            ("workflow_hash", string("workflow")),
            ("phase", string("reserved")),
        ]);
        assert!(owns(&row));
        let child = object([
            ("kind", string("mathesis")),
            (
                "inputs",
                object([(
                    "note_sources",
                    Value::Array(vec![object([
                        ("task_id", row["id"].clone()),
                        ("result_hash", string(digest(&row["data"]["result"])?)),
                    ])]),
                )]),
            ),
        ]);
        let error =
            crate::transitions::source_gate(&child, &Value::Null, &[row.clone()]).unwrap_err();
        assert!(error.to_string().contains("Direct note chain owns"));
        let mut changed = row.clone();
        changed["data"]["result"]["report"] = string("new result");
        assert!(!owns(&changed));
        row["request"]["workflow_hash"] = string("new workflow");
        assert!(!owns(&row));
        Ok(())
    }
}
