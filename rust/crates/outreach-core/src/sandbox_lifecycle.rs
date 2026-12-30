//! Bounded lifecycle health and replacement quota recovery. The coordinator
//! supplies observations and persists decisions; this policy performs no I/O.
use crate::{
    Value, array, gates::instant_micros, object, s, sandbox_pool::remove, string,
    tick_budget::PoolHealthWindow, truth,
};
use outreach_canon::{Error, Result, float, sha256};
pub mod cleanup;

pub const REVIVE_STALL_SECONDS: u64 = 7200;
const HEALTH_CHECK_AFTER: u64 = 6;

/// Replace the streaks on each completed health pass. A different Sandbox
/// cannot inherit a streak via pool position, and a recovered or removed
/// Sandbox automatically leaves the watch list. Only the display ID is short.
pub(crate) fn health_deferrals(deferred: &[Value], previous: &Value, checks: &Value) -> Value {
    let mut streaks = object([]);
    let mut checks: Vec<_> = array(checks)
        .iter()
        .filter(|item| item["check"]["kind"] != "cma-sandbox-health")
        .cloned()
        .collect();
    let mut longest = 0;
    for id in deferred {
        let hash = sha256(s(id).as_bytes());
        if streaks.get(&hash).is_some() {
            continue;
        }
        let streak = previous[&hash].as_u64().unwrap_or(0).saturating_add(1);
        streaks[&hash] = streak.into();
        longest = longest.max(streak);
        if streak >= HEALTH_CHECK_AFTER {
            // Health alerts never bind or acknowledge a cleanup action.
            checks.push(object([
                ("sandbox_hash", string(&hash[..10])),
                ("check", object([
                    ("kind", string("cma-sandbox-health")),
                    ("streak", streak.into()),
                    ("reason", string("Repeated pool health deferrals. Check CMA latency and the tick budget.")),
                ])),
            ]));
        }
    }
    let count = streaks.as_object().expect("health streaks").len();
    let diagnostic = if count > 0 {
        string(format!("pool-health-deferred {count} max_streak={longest}"))
    } else {
        Value::Null
    };
    object([
        ("streaks", streaks),
        ("checks", Value::Array(checks)),
        ("diagnostic", diagnostic),
    ])
}

pub fn stall_seconds(config: &Value) -> Result<u64> {
    match config.get("revive_stall_seconds") {
        None => Ok(REVIVE_STALL_SECONDS),
        Some(v) => v.as_u64().filter(|n| *n > 0).ok_or_else(|| {
            Error::new("sandbox_pool.revive_stall_seconds must be a positive integer")
        }),
    }
}

fn timestamp(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .filter(|n| n.is_finite())
        .or_else(|| instant_micros(value).map(|n| n as f64 / 1_000_000.))
}

pub fn retire_allowed(sandbox: &Value) -> bool {
    let lifecycle = &sandbox["lifecycle"];
    let actions = lifecycle["result"]
        .get("actions")
        .unwrap_or(&lifecycle["actions"]);
    array(actions).iter().any(|v| v == "retire")
}

pub fn observe(entry: &Value, sandbox: &Value, now: f64, bound: u64) -> Result<Value> {
    let mut entry = entry.clone();
    let lifecycle = &sandbox["lifecycle"];
    let operation = lifecycle
        .get("operation")
        .or_else(|| sandbox.get("operation"))
        .unwrap_or(&Value::Null);
    let reviving = sandbox["status"] == "reviving" || operation["purpose"] == "revive";
    let pending = reviving
        && lifecycle["result"]["state"] == "recoverable_pending"
        && lifecycle["result"]["continuing"] == true;
    // Production keeps historical interruption metadata on healthy Sandboxes.
    // Its persistence matters only while the current revive is incomplete.
    let interrupted = reviving && truth(&lifecycle["interruption"]);
    // A drained entry cannot return to admission. Refresh only its action gate
    // while the existing task-failure and ownership reconciliation completes.
    if entry["lifecycle_stall"]["broken"] == true {
        entry["lifecycle_stall"]["retire_allowed"] = retire_allowed(sandbox).into();
        return Ok(entry);
    }
    if !pending && !interrupted {
        remove(&mut entry, "lifecycle_stall");
        return Ok(entry);
    }
    let reason = if pending {
        "revive"
    } else {
        "lifecycle_interruption"
    };
    let previous = &entry["lifecycle_stall"];
    let operation_id = operation
        .get("id")
        .unwrap_or(&lifecycle["result"]["operation_id"]);
    let same = previous["reason"] == reason && previous["operation_id"] == *operation_id;
    // A phase change does not restart the operation's deadline. Only the
    // documented interruption timestamp may supply a missing operation time.
    let started = timestamp(&operation["started_at"]).or_else(|| {
        interrupted
            .then(|| timestamp(&lifecycle["interruption"]["detected_at"]))
            .flatten()
    });
    let since = started
        .or_else(|| same.then(|| timestamp(&previous["since"])).flatten())
        .unwrap_or(now);
    entry["lifecycle_stall"] = object([
        ("reason", string(reason)),
        ("operation_id", operation_id.clone()),
        ("since", float(since)?),
        ("broken", (now - since >= bound as f64).into()),
        ("retire_allowed", retire_allowed(sandbox).into()),
    ]);
    Ok(entry)
}

/// One replacement reservation per drained Sandbox; group identity survives
/// removal from the active pool and the cleanup list. No task handles change.
pub fn replacement(records: &Value, entry: &Value) -> Value {
    let mut records = array(records).to_vec();
    if !records
        .iter()
        .any(|r| r["sandbox_id"] == entry["sandbox_id"])
    {
        records.push(object([
            ("sandbox_id", entry["sandbox_id"].clone()),
            ("group", entry["group"].clone()),
        ]));
    }
    Value::Array(records)
}

pub fn create_due(records: &Value, group: &Value, now: f64) -> bool {
    !array(records)
        .iter()
        .any(|r| r["group"] == *group && timestamp(&r["next_at"]).is_some_and(|at| now < at))
}

/// Classify once per health snapshot; task retirement retains its original
/// Agent handle even when a failed Sandbox has left the admission pool.
pub fn retire_sandboxes(entries: &Value, failed: &Value) -> Value {
    let mut ids = std::collections::BTreeSet::new();
    for entry in
        array(failed)
            .iter()
            .chain(array(entries).iter().filter(|e| {
                e["state"] == "failed" || truth(&e["stalled"]) || truth(&e["lifecycle_stall"])
            }))
    {
        if truth(&entry["sandbox_id"]) {
            ids.insert(s(&entry["sandbox_id"]).to_owned());
        }
    }
    Value::Array(ids.into_iter().map(string).collect())
}

/// A slow observation spends time, not a refusal attempt or a new lifecycle key.
pub fn retire_backoff(cleanup: &Value, now: f64) -> Result<Value> {
    let mut cleanup = cleanup.clone();
    let previous = cleanup["retire_backoff_seconds"].as_u64().unwrap_or(0);
    let seconds = previous.saturating_mul(2).clamp(900, 21600);
    cleanup["retire_backoff_seconds"] = seconds.into();
    cleanup["next_at"] = float(now + seconds as f64)?;
    Ok(cleanup)
}

pub fn quota_waiting(row: &Value) -> bool {
    row["data"]["recovery"]["kind"] == "sandbox-replacement-quota"
        && row["data"]["recovery"]["status"] == "retry-scheduled"
        && !truth(&row["data"]["operation_id"])
        && !truth(&row["data"]["agent_id"])
}

pub fn quota(
    records: &Value,
    checks: &Value,
    group: &Value,
    now: f64,
    reason: &str,
) -> Result<Value> {
    let mut records = array(records).to_vec();
    let mut checks = array(checks).to_vec();
    let mut handled = false;
    for record in records.iter_mut().filter(|r| r["group"] == *group) {
        handled = true;
        let attempts = record["attempts"].as_u64().unwrap_or(0).saturating_add(1);
        record["attempts"] = attempts.into();
        record["next_at"] =
            float(now + (60u64 * (1u64 << attempts.saturating_sub(1).min(6))).min(3600) as f64)?;
        let check = object([
            ("kind", string("cma-sandbox-replacement")),
            ("reason", string(reason)),
            ("http_status", 429.into()),
            ("retry_at", record["next_at"].clone()),
        ]);
        checks.retain(|c| {
            !(c["sandbox_id"] == record["sandbox_id"]
                && c["check"]["kind"] == "cma-sandbox-replacement")
        });
        checks.push(object([
            ("sandbox_id", record["sandbox_id"].clone()),
            ("group", group.clone()),
            ("check", check),
        ]));
    }
    Ok(object([
        ("handled", handled.into()),
        ("replacements", Value::Array(records)),
        ("checks", Value::Array(checks)),
    ]))
}

pub fn clear(records: &Value, checks: &Value, group: &Value) -> Value {
    let mut records = array(records).to_vec();
    let ids: Vec<_> = records
        .iter()
        .filter(|r| r["group"] == *group)
        .map(|r| r["sandbox_id"].clone())
        .collect();
    records.retain(|r| r["group"] != *group);
    let checks = array(checks)
        .iter()
        .filter(|c| {
            !(ids.contains(&c["sandbox_id"]) && c["check"]["kind"] == "cma-sandbox-replacement")
        })
        .cloned()
        .collect();
    object([
        ("replacements", Value::Array(records)),
        ("checks", Value::Array(checks)),
    ])
}

pub fn request(input: &Value) -> Result<Value> {
    let now = input["now"].as_f64().unwrap_or(0.);
    match s(&input["operation"]) {
        "health-window" => {
            let limit = input["limit"]
                .as_f64()
                .ok_or_else(|| Error::new("Missing pool health deadline"))?;
            let cap = PoolHealthWindow::call_cap(&input["config"])?;
            Ok(match PoolHealthWindow::with_call_cap(now, limit, cap) {
                Some(window) => object([
                    ("deadline", float(window.deadline)?),
                    ("call_seconds", float(window.call_seconds)?),
                    ("slow_seconds", float(PoolHealthWindow::SLOW_SECONDS)?),
                ]),
                None => Value::Null,
            })
        }
        "health-deferrals" => Ok(health_deferrals(
            array(&input["deferred"]),
            &input["streaks"],
            &input["checks"],
        )),
        "local-checks" => {
            let checks: Vec<_> = array(&input["keys"])
                .iter()
                .enumerate()
                .map(|(i, key)| {
                    crate::admission::LocalCheck::new(
                        key.as_i64().unwrap_or(0),
                        s(&input["kinds"][i]),
                    )
                })
                .collect();
            Ok(crate::admission::local_turns(
                &checks,
                input["after"].as_i64().unwrap_or(0),
                input["letter_after"].as_i64().unwrap_or(0),
            )
            .into())
        }
        "local-probe" => {
            Ok(
                crate::admission::local_probe(&input["block"], &input["task"], &input["config"])
                    .unwrap_or(Value::Null),
            )
        }
        "group-config" => Ok(
            match crate::sandbox_pool::group_config(&input["config"], &input["kinds"]) {
                Ok((limits, kinds)) => object([("limits", limits), ("kind_groups", kinds)]),
                Err(error) => object([("error", error.summary["reason"].clone())]),
            },
        ),
        "validate" => {
            PoolHealthWindow::call_cap(&input["config"])?;
            Ok(stall_seconds(&input["config"])?.into())
        }
        "observe" => observe(
            &input["entry"],
            &input["sandbox"],
            now,
            stall_seconds(&input["config"])?,
        ),
        "retire-allowed" => Ok(retire_allowed(&input["sandbox"]).into()),
        "replacement" => Ok(replacement(&input["replacements"], &input["entry"])),
        "create-due" => Ok(create_due(&input["replacements"], &input["group"], now).into()),
        "retire-sandboxes" => Ok(retire_sandboxes(&input["entries"], &input["failed"])),
        "retire-backoff" => retire_backoff(&input["cleanup"], now),
        "retire-rearm" => {
            Ok(cleanup::rearm(&input["cleanup"], &input["agent"]).unwrap_or(Value::Null))
        }
        "retire-probe" => {
            let c = &input["cleanup"];
            let Some(next) = cleanup::rearm(c, &input["agent"]) else {
                return Ok(c.clone());
            };
            cleanup::probe(c, next, &input["view"], &input["sandbox"], now)
        }
        "retire-suffix" => Ok(string(cleanup::retry_suffix(&input["cleanup"]))),
        "resume-agent-requests" => {
            cleanup::resume_agent_requests(&input["cleanup"], &input["requests"])
        }
        "retire-not-ready" => Ok(cleanup::not_ready(&input["error"]).into()),
        "retire-wait" => Ok(cleanup::wait(&input["agent"], &input["sandbox"]).into()),
        "sandbox-wait-check" => {
            Ok(
                cleanup::sandbox_wait_check(s(&input["sandbox"]), &input["started"], now)
                    .unwrap_or(Value::Null),
            )
        }
        "retire-wait-error" => cleanup::wait_error(
            input["result"].clone(),
            &input["cleanup"],
            s(&input["sandbox"]),
            truth(&input["gone"]),
            now,
        ),
        "retire-outcome" => cleanup::outcome(
            &input["cleanup"],
            input["result"].clone(),
            &input["agent"],
            truth(&input["owned"]),
            input["sweep"].as_str(),
            now,
        ),
        "quota-waiting" => Ok(quota_waiting(&input["task"]).into()),
        "source-staging-retry" => Ok(
            crate::task_writes::source_staging_retry(&input["task"], now)
                .map_or(Value::Null, Value::from),
        ),
        "create-attempt" => {
            let mut data = input["task"]["data"].clone();
            if quota_waiting(&input["task"]) {
                data["pool_create_started_at"] = float(now)?;
                remove(&mut data, "recovery");
                remove(&mut data, "last_error");
            }
            Ok(data)
        }
        "quota" => {
            let mut result = if input["status"] == 429
                && input["task"]["data"]["pool_create"] == true
                && !truth(&input["task"]["data"]["operation_id"])
                && !truth(&input["task"]["data"]["agent_id"])
            {
                quota(
                    &input["replacements"],
                    &input["checks"],
                    &input["group"],
                    now,
                    s(&input["reason"]),
                )?
            } else {
                object([("handled", false.into())])
            };
            if result["handled"] == true {
                let mut task = input["task"].clone();
                let record = array(&result["replacements"])
                    .iter()
                    .find(|r| r["group"] == input["group"])
                    .expect("handled replacement");
                task["state"] = string("provision-unknown");
                task["data"]["last_error"] = input["reason"].clone();
                task["data"]["recovery"] = object([
                    ("kind", string("sandbox-replacement-quota")),
                    ("scope", string("observation")),
                    ("error_class", string("rate-limit")),
                    ("status", string("retry-scheduled")),
                    ("retry_state", string("provisioning")),
                    (
                        "reason",
                        string("Replacement quota refused; reconcile the original create key"),
                    ),
                    ("next_at", record["next_at"].clone()),
                ]);
                result["task"] = task;
            }
            Ok(result)
        }
        "clear" => Ok(clear(
            &input["replacements"],
            &input["checks"],
            &input["group"],
        )),
        _ => Err(Error::new("Invalid Sandbox lifecycle operation")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn json(raw: &str) -> Value {
        outreach_canon::CanonValue::parse(raw).unwrap().into_value()
    }

    #[test]
    fn health_streaks_count_passes_and_clear_only_the_recovered_alerts() {
        let existing = json(r#"[{"sandbox_id":"sbx_a","check":{"kind":"cma-sandbox-cleanup"}}]"#);
        let mut state = object([("checks", existing.clone())]);
        let hash = sha256(b"sbx_a");
        let deferred = [string("sbx_a"), string("sbx_a")];
        for pass in 1..=7 {
            state = health_deferrals(&deferred, &state["streaks"], &state["checks"]);
            assert_eq!(state["streaks"], object([(&hash, pass.into())]));
            assert_eq!(
                state["diagnostic"],
                format!("pool-health-deferred 1 max_streak={pass}")
            );
            assert_eq!(array(&state["checks"]).len(), 1 + usize::from(pass >= 6));
            if pass >= 6 {
                assert_eq!(state["checks"][1]["sandbox_hash"], &hash[..10]);
                assert_eq!(state["checks"][1]["check"]["streak"], pass);
            }
        }
        state = health_deferrals(&[string("sbx_b")], &state["streaks"], &state["checks"]);
        assert_eq!(state["diagnostic"], "pool-health-deferred 1 max_streak=1");
        assert!(state["streaks"].get(&hash).is_none());
        assert_eq!(state["checks"], existing);
    }
    fn reviving() -> Value {
        json(
            r#"{"status":"reviving","lifecycle":{"operation":{"id":"op_synthetic","purpose":"revive","started_at":1000},"result":{"state":"recoverable_pending","continuing":true,"actions":["retire"]}}}"#,
        )
    }

    #[test]
    fn slow_retire_backoff_keeps_handles_and_caps_at_six_hours() {
        let mut cleanup = json(
            r#"{"agent_id":"agt_synthetic","deleted":false,"cleanup_attempts":0,"delete_outcome":"accepted"}"#,
        );
        for seconds in [900, 1800, 3600, 7200, 14400, 21600, 21600] {
            cleanup = request(&object([
                ("operation", string("retire-backoff")),
                ("cleanup", cleanup),
                ("now", 1000.into()),
            ]))
            .unwrap();
            assert_eq!(cleanup["retire_backoff_seconds"], seconds);
            assert_eq!(cleanup["next_at"], (1000 + seconds) as f64);
            assert_eq!(cleanup["cleanup_attempts"], 0);
            assert_eq!(cleanup["agent_id"], "agt_synthetic");
            assert_eq!(cleanup["delete_outcome"], "accepted");
            assert_eq!(cleanup["deleted"], false);
        }
    }

    #[test]
    fn retire_backoff_covers_failed_cleanup_and_stalled_sandboxes_only() {
        let result = request(&json(
            r#"{"operation":"retire-sandboxes","entries":[
            {"sandbox_id":"sbx_healthy","state":"active"},
            {"sandbox_id":"sbx_failed","state":"failed"},
            {"sandbox_id":"sbx_stalled","stalled":"revive"},
            {"sandbox_id":"sbx_lifecycle","lifecycle_stall":{"broken":false}}],
            "failed":[{"sandbox_id":"sbx_cleanup","state":"retiring"},
                      {"sandbox_id":"sbx_failed","state":"failed"}]}"#,
        ))
        .unwrap();
        assert_eq!(
            result,
            json(r#"["sbx_cleanup","sbx_failed","sbx_lifecycle","sbx_stalled"]"#)
        );
    }

    #[test]
    fn revive_deadline_requires_continuing_pending_evidence() {
        let entry = object([]);
        assert_eq!(
            observe(&entry, &reviving(), 8199., 7200).unwrap()["lifecycle_stall"]["broken"],
            false
        );
        assert_eq!(
            observe(&entry, &reviving(), 8200., 7200).unwrap()["lifecycle_stall"]["broken"],
            true
        );
        for (key, value) in [("state", string("succeeded")), ("continuing", false.into())] {
            let mut view = reviving();
            view["lifecycle"]["result"][key] = value;
            assert!(
                observe(&entry, &view, 9000., 7200)
                    .unwrap()
                    .get("lifecycle_stall")
                    .is_none()
            );
        }
        let mut view = reviving();
        view["status"] = string("paused");
        view["lifecycle"]["operation"]["started_at"] = string("1970-01-01T00:16:40Z");
        assert_eq!(
            observe(&entry, &view, 8200., 7200).unwrap()["lifecycle_stall"]["broken"],
            true
        );
    }

    #[test]
    fn incomplete_revive_interruption_clock_survives_restore_and_recovery() {
        let view = json(
            r#"{"status":"reviving","lifecycle":{"interruption":{"cause":"runtime_unavailable"}}}"#,
        );
        let first = observe(&object([]), &view, 1000., 7200).unwrap();
        assert_eq!(
            observe(&first, &view, 8199., 7200).unwrap()["lifecycle_stall"]["broken"],
            false
        );
        let recovered = observe(&first, &json(r#"{"status":"active"}"#), 8100., 7200).unwrap();
        assert!(recovered.get("lifecycle_stall").is_none());
        assert_eq!(
            observe(&recovered, &view, 8200., 7200).unwrap()["lifecycle_stall"]["since"],
            8200.
        );
        assert_eq!(
            observe(&first, &view, 8200., 7200).unwrap()["lifecycle_stall"]["broken"],
            true
        );
    }

    #[test]
    fn live_cma_shapes_keep_healthy_capacity_and_bound_both_revive_phases() {
        let views = json(include_str!(
            "../../../../managed/tests/fixtures/cma/sandbox-lifecycle.json"
        ));
        let now = timestamp(&string("2026-12-04T01:16:29Z")).unwrap();
        for name in [
            "healthy_active_plain",
            "healthy_active_with_old_interruption",
        ] {
            let mut entry = object([]);
            for age in [0., 7199., 7200., 30. * 86400., 365. * 86400.] {
                entry = observe(&entry, &views[name], now + age, 7200).unwrap();
                assert!(entry.get("lifecycle_stall").is_none());
            }
        }
        for status in ["active", "paused", "pausing"] {
            let mut view = views["healthy_active_with_old_interruption"].clone();
            view["status"] = status.into();
            assert!(
                observe(&object([]), &view, now, 7200)
                    .unwrap()
                    .get("lifecycle_stall")
                    .is_none()
            );
        }
        for name in ["stuck_reviving_a", "stuck_reviving_b"] {
            let view = &views[name];
            let started = timestamp(&view["lifecycle"]["operation"]["started_at"]).unwrap();
            let waiting = observe(&object([]), view, started + 7199., 7200).unwrap();
            assert_eq!(waiting["lifecycle_stall"]["broken"], false);
            assert_eq!(waiting["lifecycle_stall"]["since"], float(started).unwrap());
            let broken = observe(&waiting, view, started + 7200., 7200).unwrap();
            assert_eq!(broken["lifecycle_stall"]["broken"], true);
            assert_eq!(broken["lifecycle_stall"]["retire_allowed"], true);
        }
        let mut view = views["stuck_reviving_a"].clone();
        let started = timestamp(&view["lifecycle"]["operation"]["started_at"]).unwrap();
        let waiting = observe(&object([]), &view, started + 7199., 7200).unwrap();
        view["lifecycle"]["operation"]["phase"] = "checkpoint_verification".into();
        // Later result and interruption times must not shift the operation bound.
        view["lifecycle"]["result"]["started_at"] = float(started + 7199.).unwrap();
        view["lifecycle"]["interruption"]["detected_at"] = float(started + 7199.).unwrap();
        assert_eq!(
            observe(&waiting, &view, started + 7200., 7200).unwrap()["lifecycle_stall"]["broken"],
            true
        );
    }

    #[test]
    fn live_fields_take_precedence_and_only_documented_interruption_time_counts() {
        let mut view = reviving();
        // A compatibility operation must never override a nested operation.
        view["operation"] = json(r#"{"purpose":"other","started_at":9000}"#);
        assert_eq!(
            observe(&object([]), &view, 8200., 7200).unwrap()["lifecycle_stall"]["broken"],
            true
        );
        let nested = view["lifecycle"]["operation"].clone();
        remove(&mut view["lifecycle"], "operation");
        view["operation"] = nested;
        view["status"] = "paused".into();
        assert_eq!(
            observe(&object([]), &view, 8200., 7200).unwrap()["lifecycle_stall"]["broken"],
            true
        );

        let mut view = json(
            r#"{"status":"reviving","lifecycle":{
            "interruption":{"detected_at":"1970-01-01T00:16:40Z"}}}"#,
        );
        assert_eq!(
            observe(&object([]), &view, 8200., 7200).unwrap()["lifecycle_stall"]["broken"],
            true
        );
        remove(&mut view["lifecycle"]["interruption"], "detected_at");
        view["lifecycle"]["interruption"]["started_at"] = 1000.into();
        view["lifecycle"]["interruption"]["at"] = 1000.into();
        assert_eq!(
            observe(&object([]), &view, 8200., 7200).unwrap()["lifecycle_stall"]["since"],
            8200.
        );

        let mut view = reviving();
        view["lifecycle"]["actions"] = json(r#"["retire"]"#);
        view["lifecycle"]["result"]["actions"] = json("[]");
        assert!(!retire_allowed(&view));
        remove(&mut view["lifecycle"]["result"], "actions");
        assert!(retire_allowed(&view));
        view["lifecycle"]["result"]["actions"] = "retire".into();
        assert!(!retire_allowed(&view));
    }

    #[test]
    fn invalid_or_future_time_waits_and_changed_operation_resets_missing_time() {
        let mut view = reviving();
        for time in [Value::Null, string("invalid"), 9000.into()] {
            view["lifecycle"]["operation"]["started_at"] = time;
            let first = observe(&object([]), &view, 8200., 7200).unwrap();
            assert_eq!(first["lifecycle_stall"]["broken"], false);
        }
        view["lifecycle"]["operation"]["started_at"] = Value::Null;
        let first = observe(&object([]), &view, 1000., 7200).unwrap();
        view["lifecycle"]["operation"]["id"] = string("op_synthetic_new");
        assert_eq!(
            observe(&first, &view, 9000., 7200).unwrap()["lifecycle_stall"]["broken"],
            false
        );
    }

    #[test]
    fn retire_gate_refreshes_on_drained_entries_and_config_is_strict() {
        let first = observe(&object([]), &reviving(), 8200., 7200).unwrap();
        let retained = observe(
            &first,
            &json(r#"{"status":"active","lifecycle":{"actions":[]}}"#),
            8300.,
            7200,
        )
        .unwrap();
        assert_eq!(retained["lifecycle_stall"]["broken"], true);
        assert_eq!(retained["lifecycle_stall"]["retire_allowed"], false);
        assert!(!retire_allowed(&json(
            r#"{"lifecycle":{"actions":"retire"}}"#
        )));
        for value in [0.into(), (-1).into(), true.into(), 1.5.into(), string("30")] {
            assert!(stall_seconds(&object([("revive_stall_seconds", value)])).is_err());
        }
        assert_eq!(stall_seconds(&object([])).unwrap(), 7200);
    }

    #[test]
    fn quota_backoff_is_group_scoped_capped_and_preserves_original_task() {
        let entry = json(r#"{"sandbox_id":"sbx_synthetic","group":"notes"}"#);
        let records = replacement(&Value::Null, &entry);
        assert_eq!(replacement(&records, &entry), records);
        let task = json(
            r#"{"state":"provisioning","data":{"pool_create":true,"create_key":"original-synthetic-key","create_body":{"name":"synthetic-work"}}}"#,
        );
        let mut input = object([
            ("operation", string("quota")),
            ("status", 429.into()),
            ("task", task.clone()),
            ("replacements", records),
            ("checks", Value::Array(vec![])),
            ("group", string("notes")),
            ("now", 1000.into()),
            ("reason", string("Synthetic quota exhausted")),
        ]);
        for attempt in 0..9 {
            let result = request(&input).unwrap();
            assert_eq!(result["handled"], true);
            let record = &result["replacements"][0];
            let next = record["next_at"].as_f64().unwrap();
            assert_eq!(
                next,
                1000. + (60u64 * (1u64 << attempt.min(6))).min(3600) as f64
            );
            assert!(!create_due(
                &result["replacements"],
                &string("notes"),
                next - 1.
            ));
            assert!(create_due(
                &result["replacements"],
                &string("mail"),
                next - 1.
            ));
            assert!(quota_waiting(&result["task"]));
            let accepted = request(&object([
                ("operation", string("create-attempt")),
                ("task", result["task"].clone()),
                ("now", 10000.into()),
            ]))
            .unwrap();
            assert_eq!(accepted["pool_create_started_at"], 10000.);
            assert!(accepted.get("recovery").is_none());
            assert_eq!(
                result["task"]["data"]["create_body"],
                task["data"]["create_body"]
            );
            assert_eq!(
                result["task"]["data"]["create_key"],
                task["data"]["create_key"]
            );
            assert_eq!(array(&result["checks"]).len(), 1);
            input["replacements"] = result["replacements"].clone();
            input["checks"] = result["checks"].clone();
        }
        input["task"]["data"]["operation_id"] = string("op_unreconciled");
        assert_eq!(request(&input).unwrap()["handled"], false);
        let cleared = clear(&input["replacements"], &input["checks"], &string("notes"));
        assert!(array(&cleared["replacements"]).is_empty());
        assert!(array(&cleared["checks"]).is_empty());
    }
}
