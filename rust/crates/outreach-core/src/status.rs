use crate::*;
pub struct StatusDetails {
    pub tasks: Vec<Value>,
    pub pipeline_state: Vec<outreach_model::PipelineEntry>,
}
pub struct StatusInput {
    pub now: f64,
    pub rows: Vec<Value>,
    pub counts: Value,
    pub counts_by_kind: Value,
    pub sources: Vec<Value>,
    pub source_notes: i64,
    pub derived_tasks: i64,
    pub baseline: Value,
    pub rejected: Value,
    pub connector_errors: Value,
    pub pool_operator_checks: Value,
    pub pool: Value,
    pub pool_rows: Vec<Value>,
    pub task_cleanup_checks: Vec<Value>,
    pub old_questions: i64,
    pub reply_holding: Value,
    pub note_chain_refusals: Vec<Value>,
    pub details: Option<StatusDetails>,
}
pub fn status(input: StatusInput, env: &Environment) -> Result<Value> {
    if env.config.get("paused").is_none() {
        return Err(Error::new("Missing paused"));
    }
    let mut waits = Value::Object(Default::default());
    let mut detailed_waits = Vec::new();
    let mut waiting = 0;
    if !env.tables["contacts"]["contacts"].is_array() {
        return Err(Error::new("Missing contacts list"));
    }
    for source in &input.sources {
        if !truth(&source["baseline"]) && !truth(&source["task_id"]) {
            waiting += 1;
        }
        if !truth(&source["task_id"]) {
            continue;
        }
        if source["state"].is_null() {
            return Err(Error::new("Unknown task"));
        }
        if !["approved", "handoff-ready", "verified"].contains(&s(&source["state"])) {
            continue;
        }
        let contacts: Vec<_> = array(&env.tables["contacts"]["contacts"])
            .iter()
            .filter(|p| array(&p["problem_ids"]).contains(&source["result_id"]))
            .collect();
        let reasons = if contacts.is_empty() {
            detailed_waits.push(object([
                ("result_id", source["result_id"].clone()),
                (
                    "reason",
                    string("No verified author contact registered for this result"),
                ),
            ]));
            vec!["No verified author contact registered for this result".to_owned()]
        } else {
            let mut reasons = Vec::new();
            let persons = registry::people(&env.tables)?;
            for p in contacts {
                let found =
                    registry::preflight(s(&p["email"]), s(&p["name"]), &env.tables, &persons)?;
                if !found.is_empty() {
                    let address = registry::email(&p["email"])?;
                    let person = persons.iter().find(|person| {
                        array(&person["emails"])
                            .iter()
                            .any(|email| s(email) == address)
                    });
                    detailed_waits.push(object([
                        ("result_id", source["result_id"].clone()),
                        (
                            "contact_id",
                            person.map(|p| p["id"].clone()).unwrap_or(Value::Null),
                        ),
                        ("reason", string(found.join(", "))),
                    ]));
                    reasons.push(found.join(", "));
                }
            }
            reasons
        };
        for reason in reasons {
            let n = waits[&reason].as_i64().unwrap_or(0);
            waits[reason] = (n + 1).into();
        }
    }
    let wait_count: i64 = waits
        .as_object()
        .unwrap()
        .values()
        .map(|v| v.as_i64().unwrap())
        .sum();
    let feedback = if env.config["mailbox_adapter"] == "microsoft-graph" {
        format!(
            "microsoft-graph configured; {}",
            if truth(&env.config["paused"]) {
                "production paused"
            } else {
                "per-message live receipts required"
            }
        )
    } else {
        "unconfigured; requires actual sent/thread receipts".into()
    };
    // Python preserves the native validator's reason order. An absent cache
    // bypasses the validator and remains {}, rather than eleven zero counts.
    let refusals = if input.note_chain_refusals.is_empty() {
        object([])
    } else {
        crate::note_chain::refusal_counts(&object([(
            "cached",
            Value::Array(input.note_chain_refusals),
        )]))?
    };
    let mut pipeline = object([
        ("baseline", input.baseline),
        ("observed_results", input.sources.len().into()),
        ("new_results_waiting", waiting.into()),
        ("source_notes", input.source_notes.into()),
        ("derived_tasks", input.derived_tasks.into()),
    ]);
    if let Some(details) = input.details {
        use outreach_model::PipelineKey;
        let mut issues = Vec::new();
        let mut checks = object([]);
        let mut backfill = object([]);
        let mut migration = object([
            ("pending", 0.into()),
            ("withdrawn", 0.into()),
            ("redelivered", 0.into()),
            ("skipped", 0.into()),
            ("skipped_reasons", object([])),
        ]);
        for entry in details.pipeline_state {
            let value = entry.payload.into_value();
            match entry.key {
                PipelineKey::PriorWorkIssue(_) => issues.push(value),
                PipelineKey::PriorWorkCheck(key) => checks[key] = value,
                PipelineKey::PriorWorkBackfill(key) => backfill[key] = value,
                PipelineKey::MathesisLegacyMigration => migration = value,
                _ => {}
            }
        }
        pipeline["outreach_waits"] = Value::Array(detailed_waits);
        pipeline["mailbox_feedback"] = string(feedback);
        let evidence_failures = checks
            .as_object()
            .unwrap()
            .values()
            .filter(|check| check.get("last_error").is_some())
            .count();
        return Ok(object([
            ("schema_version", 1.into()),
            ("paused", env.config["paused"].clone()),
            ("tasks", Value::Array(details.tasks)),
            ("note_chain_refusals", refusals),
            ("admission_errors", Value::Array(vec![])),
            ("connector_errors", Value::Array(vec![])),
            ("prior_work_issues", Value::Array(issues)),
            ("prior_work_checks", checks),
            (
                "prior_work_evidence_failure_count",
                evidence_failures.into(),
            ),
            ("prior_work_backfill", backfill),
            (
                "open_owner_questions_over_2_days",
                input.old_questions.into(),
            ),
            ("counts", input.counts),
            ("pipeline", pipeline),
            ("mathesis_legacy_migration", migration),
            ("lanes", lanes::summary(&input.rows, env)?),
            (
                "sandbox_pool",
                sandbox_pool::summary(array(&input.pool), &input.pool_rows, &env.config),
            ),
            ("sandbox_pool_operator_checks", input.pool_operator_checks),
            (
                "task_cleanup_operator_checks",
                Value::Array(input.task_cleanup_checks),
            ),
        ]));
    }
    pipeline["outreach_wait_count"] = wait_count.into();
    pipeline["outreach_waits_by_reason"] = waits;
    pipeline["mailbox_feedback"] = string(feedback);
    let mut admission = Vec::new();
    let mut rejected_count = 0;
    if let Some(entries) = input.rejected.as_object() {
        for (sha, entry) in entries {
            let mut item = object([("digest", string(sha))]);
            item.as_object_mut().unwrap().extend(
                entry
                    .as_object()
                    .ok_or_else(|| Error::new("Invalid rejection"))?
                    .clone(),
            );
            admission.push(item);
            if entry["attempts"].as_f64().unwrap_or(0.0) >= 3.0 {
                rejected_count += 1;
            }
        }
    }
    let mut output = object([
        ("schema_version", 1.into()),
        ("paused", env.config["paused"].clone()),
        (
            "reply_holding",
            object(
                [
                    "stalled_conversations",
                    "pool_entries",
                    "uncovered_messages",
                    "uncovered_gated_messages",
                    "triage_tasks_staged",
                    "escalations_staged",
                    "owner_visible_escalations",
                    "phase_incomplete",
                ]
                .map(|key| {
                    (
                        key,
                        if (truth(&input.reply_holding["counts"]["stale"])
                            && key != "phase_incomplete")
                            || ([
                                "stalled_conversations",
                                "pool_entries",
                                "uncovered_messages",
                                "uncovered_gated_messages",
                            ]
                            .contains(&key)
                                && truth(&input.reply_holding["counts"]["phase_incomplete"])
                                && input.reply_holding["counts"].get(key).is_none())
                        {
                            Value::Null
                        } else {
                            input.reply_holding["counts"][key]
                                .as_i64()
                                .unwrap_or(0)
                                .into()
                        },
                    )
                }),
            ),
        ),
        ("note_chain_refusals", refusals),
        ("counts", input.counts.clone()),
        ("counts_by_kind", input.counts_by_kind),
        ("lanes", lanes::summary(&input.rows, env)?),
        (
            "sandbox_pool",
            sandbox_pool::summary(array(&input.pool), &input.pool_rows, &env.config),
        ),
        ("pipeline", pipeline),
        (
            "open_owner_questions_over_2_days",
            input.old_questions.into(),
        ),
        (
            "errors",
            object([
                (
                    "failed",
                    input.counts.get("failed").cloned().unwrap_or(0.into()),
                ),
                (
                    "held",
                    input.counts.get("held").cloned().unwrap_or(0.into()),
                ),
                ("ingest_rejected", rejected_count.into()),
            ]),
        ),
        ("admission_errors", Value::Array(admission)),
        ("connector_errors", input.connector_errors),
        ("sandbox_pool_operator_checks", input.pool_operator_checks),
        (
            "task_cleanup_operator_checks",
            Value::Array(input.task_cleanup_checks),
        ),
    ]);
    if crate::engagements::present(&env.tables) {
        // Insert in the same position as Python's compact status.
        output.as_object_mut().expect("status object").shift_insert(
            2,
            "overdue_engagements".into(),
            crate::engagements::health(&env.tables, input.now),
        );
    }
    Ok(output)
}
