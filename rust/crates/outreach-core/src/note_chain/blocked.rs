//! Durable refusals live outside tasks: shadow never claims a task or changes
//! its revision. Hash the exact dependency projection, never our own cache.
use super::*;

pub(super) struct Context {
    pub metadata: Value,
    pub cacheable: bool,
}
impl Default for Context {
    fn default() -> Self {
        Self {
            metadata: Value::Null,
            cacheable: true,
        }
    }
}

fn config(config: &Value) -> Value {
    object([
        ("paused", config["paused"].clone()),
        ("mathesis_enabled", config["kinds"]["mathesis"].clone()),
        ("mode", config["mathesis"]["mode"].clone()),
        ("test_only", config["mathesis"]["test_only"].clone()),
        (
            "note_chain",
            object([
                ("enabled", config["note_chain"]["enabled"].clone()),
                ("mathesis", config["note_chain"]["mathesis"].clone()),
            ]),
        ),
        (
            "identity",
            object([(
                "direct_display_decision_ref",
                config["identity"]["direct_display_decision_ref"].clone(),
            )]),
        ),
    ])
}
pub(super) fn inputs(snapshot: &Value, secret: &[u8]) -> Result<String> {
    digest(&object([
        ("rules", string("note-chain-blocked.v1")),
        ("engine_revision", snapshot["engine_revision"].clone()),
        ("config", config(&snapshot["config"])),
        // Revisions and timestamps acknowledge writes; they are not gate inputs.
        (
            "rows",
            Value::Array(
                array(&snapshot["rows"])
                    .iter()
                    .map(|row| {
                        let mut value = object([
                            ("id", row["id"].clone()),
                            ("kind", row["kind"].clone()),
                            ("owner", row["owner"].clone()),
                            ("state", row["state"].clone()),
                            ("request", row["request"].clone()),
                            ("data", row["data"].clone()),
                        ]);
                        if let Some(hashes) = row.get("_note_chain_projection") {
                            value["_note_chain_projection"] = hashes.clone();
                        }
                        value
                    })
                    .collect(),
            ),
        ),
        ("tables", snapshot["tables"].clone()),
        ("states", snapshot["ledger_tables"].clone()),
        ("reservations", snapshot["reservations"].clone()),
        ("review_key_hash", string(sha256(secret))),
    ]))
}
pub(super) fn unchanged(input: &Value, cached: &Value, secret: &[u8]) -> Result<bool> {
    Ok(cached["inputs_hash"].is_string()
        && cached["inputs_hash"] == inputs(&input["snapshot"], secret)?)
}

// Only fixed categories enter public logs. Gate diagnostics and signed records
// belong in the private artifact and cache, even when a diagnostic quotes input.
fn public_reason(reason: &str) -> &'static str {
    let text = reason.to_lowercase();
    for (needles, code) in [
        (&["observation unavailable"][..], "observation-unavailable"),
        (&["private", "privacy", "scientific-only"][..], "privacy"),
        (&["prior-work", "prior work"][..], "prior-work"),
        (&["joint"][..], "joint-work"),
        (&["hold", "superseded"][..], "family-hold"),
        (
            &["publication authorization", "disclosure"][..],
            "publication-decision",
        ),
        (&["delivery is inactive"][..], "deliver-mode"),
        (&["owner", "author", "consent"][..], "owner-authorship"),
        (
            &["legacy", "selection", "version", "reservation"][..],
            "existing-executor",
        ),
        (&["pass", "binding", "signature"][..], "review-binding"),
    ] {
        if needles.iter().any(|word| text.contains(word)) {
            return code;
        }
    }
    "validation"
}
pub(super) fn summary_id(value: &Value) -> Value {
    let Some(id) = value.as_str() else {
        return Value::Null;
    };
    if crate::regex(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$").is_ok_and(|r| r.is_match(s(value))) {
        value.clone()
    } else {
        // Task IDs accepted by the legacy ledger include Unicode and leading
        // punctuation. Keep them distinct without exposing arbitrary text in
        // summaries. The prefix is itself safe, so normalization is idempotent.
        string(format!("sha256:{}", sha256(id.as_bytes())))
    }
}
pub(super) fn summary(row: &Value, metadata: &Value, reason: &str, envelope: &Value) -> Value {
    object([
        ("note_id", summary_id(&row["id"])),
        (
            "outcome",
            string(
                if ["would-deliver", "claimed", "deferred"].contains(&reason) {
                    reason
                } else {
                    "refused"
                },
            ),
        ),
        (
            "reason",
            string(
                if ["would-deliver", "claimed", "deferred"].contains(&reason) {
                    ""
                } else {
                    public_reason(reason)
                },
            ),
        ),
        ("work_id", summary_id(&metadata["id"])),
        (
            "version",
            metadata["revision"]
                .as_u64()
                .map(Value::from)
                .unwrap_or(Value::Null),
        ),
        (
            "predecessor",
            envelope["metadata"]["previous_version"].clone(),
        ),
        ("envelope", envelope.clone()),
    ])
}
pub(super) fn refused(
    input: &Value,
    row: &Value,
    context: &Context,
    reason: &str,
    secret: &[u8],
) -> Result<Value> {
    let mut value = response(input, vec![], Value::Null, Value::Null, reason)?;
    let summary = summary(row, &context.metadata, reason, &Value::Null);
    if shadow(&input["snapshot"]["config"]) {
        value["shadow"] = summary.clone();
    }
    if context.cacheable {
        value["blocked"] = record(input, row, &context.metadata, reason, summary, secret)?;
    }
    Ok(value)
}

pub(super) fn record(
    input: &Value,
    row: &Value,
    metadata: &Value,
    reason: &str,
    summary: Value,
    secret: &[u8],
) -> Result<Value> {
    let mut identifiers = scope::identities(row, &input["snapshot"]);
    identifiers.extend(publication::identities(row, metadata));
    identifiers.extend(
        array(&input["snapshot"]["scope"]["identifiers"])
            .iter()
            .map(|id| s(id).to_owned()),
    );
    Ok(object([
        (
            "key",
            string(format!("note-chain-blocked:{}", s(&row["id"]))),
        ),
        (
            "value",
            object([
                ("inputs_hash", string(inputs(&input["snapshot"], secret)?)),
                (
                    "engine_revision",
                    input["snapshot"]["engine_revision"].clone(),
                ),
                ("result_hash", string(crate::note_chain::result_hash(row)?)),
                ("review_hash", string(digest(&row["data"]["review"])?)),
                ("claim_hash", string(digest(&row["data"]["note_chain"])?)),
                ("workflow_hash", row["request"]["workflow_hash"].clone()),
                (
                    "identifiers",
                    Value::Array(identifiers.into_iter().map(string).collect()),
                ),
                ("reason", string(reason)),
                ("shadow", summary),
            ]),
        ),
    ]))
}
