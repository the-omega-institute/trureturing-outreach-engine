//! Shared refusal policy for task retirement and owned-Agent sweeps.
use crate::{Value, array, object, s, sandbox_pool::remove, string, truth};
use outreach_canon::{Result, float};

const BOUNDED: &str =
    "Agent or owned Sandbox retirement did not complete after three bounded attempts";
const TRANSIENT_LIMIT: u64 = 12;
const ROUTING: &str = "Sandbox GET returned an unclassified 404; verify CMA routing/resource shape";
pub const WAIT_SECONDS: f64 = 86400.;

/// A retiring observation can follow a lost DELETE response. Waiting for
/// completion has its own deadline and never consumes a refusal attempt.
pub fn sandbox_wait_check(id: &str, started: &Value, now: f64) -> Option<Value> {
    (now - started.as_f64()? >= WAIT_SECONDS).then(|| {
        object([
            ("kind", string("cma-sandbox-cleanup")),
            ("sandbox_id", string(id)),
            (
                "reason",
                string("Sandbox cleanup is still pending after 24 hours of observation"),
            ),
        ])
    })
}

pub fn sandbox_check(id: &str, gone: bool) -> Value {
    object([
        ("kind", string("cma-sandbox-cleanup")),
        ("sandbox_id", string(id)),
        (
            "reason",
            string(if gone {
                "Sandbox is already gone; verify its Agents manually"
            } else {
                ROUTING
            }),
        ),
    ])
}

pub fn wait_error(
    mut result: Value,
    previous: &Value,
    id: &str,
    gone: bool,
    now: f64,
) -> Result<Value> {
    // An empty error list would imply that the stop succeeded and free a slot.
    result["errors"] = previous["errors"].clone();
    result["operator_check"] = sandbox_check(id, gone);
    if !gone {
        result["next_at"] = float(now + crate::sandbox_pool::RETAINED_RECHECK_SECONDS)?;
    }
    Ok(result)
}

pub fn not_ready_body(body: &Value) -> bool {
    // Legacy rows can contain serialized JSON, plain text or a clipped body.
    let parsed = body
        .as_str()
        .and_then(|raw| outreach_canon::parse(raw).ok());
    let body = parsed.as_ref().unwrap_or(body);
    if let Some(code) = body["code"]
        .as_str()
        .or_else(|| body["error"]["code"].as_str())
    {
        return code == "agent_not_ready";
    }
    [
        body,
        &body["title"],
        &body["type"],
        &body["detail"],
        &body["error"],
    ]
    .iter()
    .any(|v| s(v).contains("agent_not_ready"))
}

pub fn not_ready(error: &Value) -> bool {
    if error["status"] != 409 || !matches!(s(&error["action"]), "stop" | "delete") {
        return false;
    }
    error["agent_not_ready"]
        .as_bool()
        .unwrap_or_else(|| not_ready_body(&error["error"]))
}

fn only_not_ready(c: &Value) -> bool {
    !array(&c["errors"]).is_empty()
        && array(&c["errors"]).iter().all(not_ready)
        && ![
            "cleanup_error",
            "sandbox_delete_error",
            "observation_error",
            "transport_error",
            "stop_transport_error",
            "delete_transport_error",
            "sandbox_transport_error",
        ]
        .iter()
        .any(|key| truth(&c[*key]))
}

/// A prior acknowledgement stays bound to the retry key. Only the old task
/// refusal check can migrate, once, with no outstanding write.
pub fn rearm(c: &Value, agent: &Value) -> Option<Value> {
    let check = &c["operator_check"];
    // A routing check interrupts a wait. Resume the same retry key and budget.
    if check["kind"] == "cma-sandbox-cleanup"
        && check["reason"] == ROUTING
        && c["agent_id"] == *agent
        && !truth(&c["deleted"])
        && !truth(&c["delete_outcome"])
        && !truth(&c["stop_outcome"])
    {
        let mut next = c.clone();
        remove(&mut next, "operator_check");
        remove(&mut next, "next_at");
        return Some(next);
    }
    if check["kind"] != "cma-agent-cleanup"
        || check["reason"] != BOUNDED
        || [c, check]
            .iter()
            .any(|v| v.get("agent_id").is_some_and(|id| id != agent))
        || truth(&check["agents"])
        || truth(&c["deleted"])
        || truth(&c["delete_outcome"])
        || truth(&c["stop_outcome"])
        || truth(&c["not_ready_rearmed"])
        || truth(&c["not_ready_retries"])
        || !only_not_ready(c)
    {
        return None;
    }
    let mut next = c.clone();
    for key in ["operator_check", "cleanup_started_at", "next_at"] {
        remove(&mut next, key);
    }
    next["not_ready_rearmed"] = true.into();
    next["cleanup_attempts"] = 0.into();
    Some(next)
}

pub fn retry_suffix(c: &Value) -> String {
    let mut suffix = String::new();
    if truth(&c["not_ready_rearmed"]) {
        suffix.push_str("-rearm");
    }
    if let Some(count) = c["not_ready_retries"].as_u64().filter(|n| *n > 0) {
        suffix += &format!("-ready-{count}");
    }
    if let Some(count) = c["cleanup_attempts"].as_u64().filter(|n| *n > 0) {
        suffix += &format!("-retry-{count}");
    }
    suffix
}

/// A sweep can time out after an Agent write but before its observation, or
/// while moving on to another Agent. An empty inventory cannot close those
/// handles. Rebuild only the pending observations, preserving refusal counts.
pub fn resume_agent_requests(previous: &Value, requests: &Value) -> Result<Value> {
    let mut result = previous.clone();
    let mut agents = array(&result["agent_cleanup"]).to_vec();
    let requests = requests
        .as_object()
        .ok_or_else(|| outreach_canon::Error::new("Invalid pending Agent requests"))?;
    for (id, request) in requests {
        let action = s(&request["action"]);
        crate::validation::require(
            !id.is_empty()
                && matches!(action, "stop" | "delete")
                && !s(&request["key"]).is_empty()
                && request["accepted"].is_boolean(),
            "Invalid pending Agent cleanup request",
        )?;
        let agent = if let Some(index) = agents.iter().position(|v| v["agent_id"] == *id) {
            &mut agents[index]
        } else {
            agents.push(object([("agent_id", string(id))]));
            agents.last_mut().expect("new observation")
        };
        agent["deleted"] = false.into();
        remove(agent, "gone");
        remove(agent, "status");
        agent[&format!("{action}_key")] = request["key"].clone();
        agent[&format!("{action}_outcome")] = if request["accepted"] == true {
            "accepted".into()
        } else {
            "uncertain".into()
        };
    }
    result["agent_cleanup"] = Value::Array(agents);
    Ok(result)
}

pub fn terminal(status: &Value) -> bool {
    matches!(
        s(status),
        "failed" | "terminal" | "completed" | "cancelled" | "canceled"
    )
}

pub fn needs_sandbox(agent: &Value) -> bool {
    agent["status"] == "stopped" || terminal(&agent["status"])
}

/// Failed reads and inconclusive observations retain the original check and
/// refusal budget. Only a positive observation can consume the single re-arm.
pub fn probe(c: &Value, next: Value, agent: &Value, sandbox: &Value, now: f64) -> Result<Value> {
    if agent["status"] == "ready" || (needs_sandbox(agent) && sandbox["status"] == "active") {
        return Ok(next);
    }
    let mut held = c.clone();
    if agent["status"] == "deleted" {
        remove(&mut held, "operator_check");
        remove(&mut held, "next_at");
        held["status"] = "gone".into();
        held["deleted"] = true.into();
        held["stopped"] = true.into();
        held["gone"] = true.into();
        held["cleanup_attempts"] = 0.into();
    } else if sandbox["status"] == "gone"
        && let Some(id) = sandbox["id"].as_str()
    {
        held["operator_check"] = sandbox_check(id, true);
        remove(&mut held, "next_at");
    } else {
        held["next_at"] = float(now + crate::sandbox_pool::RETAINED_RECHECK_SECONDS)?;
    }
    Ok(held)
}

/// A terminal Sandbox cannot revive. Let normal retirement reconcile it.
pub fn wait(agent: &Value, sandbox: &Value) -> bool {
    !(matches!(
        s(&agent["status"]),
        "ready" | "deleted" | "deleting" | "stopping"
    ) || matches!(s(&sandbox["status"]), "active" | "retired" | "failed")
        || (sandbox.is_null() && agent["status"] == "stopped"))
}

pub fn outcome(
    previous: &Value,
    mut result: Value,
    agent: &Value,
    owned: bool,
    sweep: Option<&str>,
    now: f64,
) -> Result<Value> {
    let unfinished = !truth(&result["deleted"]) || (owned && !truth(&result["sandbox_retired"]));
    let inflight = !truth(&result["deleted"]) && result["delete_outcome"] == "accepted";
    let transient = !truth(&result["deleted"]) && !inflight && only_not_ready(&result);
    remove(&mut result, "not_ready_pending");
    let failed = unfinished
        && !transient
        && (truth(&result["errors"])
            || truth(&result["cleanup_error"])
            || truth(&result["sandbox_delete_error"]));
    let attempts = previous["cleanup_attempts"]
        .as_u64()
        .unwrap_or(0)
        .saturating_add(failed.into());
    result["cleanup_attempts"] = attempts.into();
    for field in [
        "not_ready_rearmed",
        "not_ready_retries",
        "retire_backoff_seconds",
    ] {
        if let Some(v) = previous.get(field) {
            result[field] = v.clone();
        }
    }
    if !unfinished || inflight || truth(&result["operator_check"]) {
        return Ok(result);
    }
    let reason = if transient {
        let count = previous["not_ready_retries"].as_u64().unwrap_or(0);
        if count < TRANSIENT_LIMIT {
            result["not_ready_pending"] = true.into();
            result["not_ready_retries"] = (count + 1).into();
            result["next_at"] = float(now + [300., 600., 1200.][count.min(2) as usize])?;
            return Ok(result);
        }
        remove(&mut result, "next_at");
        "Agent retirement still blocked by agent_not_ready after 12 retries"
    } else if attempts < 3 {
        return Ok(result);
    } else if sweep.is_some() {
        "Agent cleanup did not complete after three bounded attempts"
    } else {
        BOUNDED
    };
    let mut check = object([
        ("kind", string("cma-agent-cleanup")),
        ("reason", string(reason)),
    ]);
    if let Some(id) = sweep {
        check["agents"] = Value::Array(vec![agent.clone()]);
        check["sandbox_id"] = string(id);
    } else {
        check["agent_id"] = agent.clone();
    }
    result["operator_check"] = check;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::parse;

    fn legacy() -> Value {
        let mut c = parse(
            r#"{"agent_id":"agt_a","cleanup_started_at":1,"next_at":20,
            "cleanup_attempts":3,"operator_check_acknowledged":"ack",
            "operator_check":{"kind":"cma-agent-cleanup","agent_id":"agt_a"},
            "errors":[{"action":"delete","status":409,"error":{"code":"agent_not_ready"}}]}"#,
        )
        .unwrap();
        c["operator_check"]["reason"] = BOUNDED.into();
        c
    }

    #[test]
    fn only_original_unresolved_refusals_can_rearm_once() {
        let agent = &string("agt_a");
        let c = legacy();
        let mut next = rearm(&c, agent).unwrap();
        assert_eq!(next["operator_check_acknowledged"], "ack");
        assert_eq!(next["cleanup_attempts"], 0);
        for absent in ["operator_check", "cleanup_started_at", "next_at"] {
            assert!(next.get(absent).is_none());
        }
        next["operator_check"] = c["operator_check"].clone();
        assert!(rearm(&next, agent).is_none());
        for key in [
            "deleted",
            "delete_outcome",
            "stop_outcome",
            "not_ready_rearmed",
            "not_ready_retries",
            "cleanup_error",
            "sandbox_delete_error",
            "observation_error",
            "transport_error",
            "stop_transport_error",
            "delete_transport_error",
            "sandbox_transport_error",
        ] {
            let mut blocked = c.clone();
            blocked[key] = true.into();
            assert!(rearm(&blocked, agent).is_none(), "{key}");
        }
        for key in ["agent_id", "kind", "reason", "agents"] {
            let mut blocked = c.clone();
            blocked["operator_check"][key] = "other".into();
            assert!(rearm(&blocked, agent).is_none(), "{key}");
        }
        let mut other = c.clone();
        other["agent_id"] = "other".into();
        assert!(rearm(&other, agent).is_none());
        other = c.clone();
        other["errors"] = Value::Array(vec![]);
        assert!(rearm(&other, agent).is_none());
        for (key, value) in [
            ("status", 400.into()),
            ("action", "get".into()),
            ("error", "other".into()),
        ] {
            let mut mixed = c.clone();
            let mut refusal = c["errors"][0].clone();
            refusal[key] = value;
            mixed["errors"].as_array_mut().unwrap().push(refusal);
            assert!(rearm(&mixed, agent).is_none(), "{key}");
        }
    }

    #[test]
    fn legacy_and_structured_refusals_respect_explicit_codes() {
        for body in [
            r#"{"error":{"code":"agent_not_ready"}}"#,
            r#"{"type":"urn:agent_not_ready"}"#,
            r#"{"title":"agent_not_ready"}"#,
            r#"{"code":"agent_not_ready","detail":"clipped"#,
            "409: agent_not_ready",
        ] {
            assert!(not_ready_body(&string(body)), "{body}");
        }
        assert!(!not_ready_body(&string(
            r#"{"code":"other","detail":"agent_not_ready"}"#
        )));
    }

    #[test]
    fn rearm_and_transient_wait_have_distinct_admission_rules() {
        let c = legacy();
        let next = rearm(&c, &string("agt_a")).unwrap();
        let status = |s: &str| object([("status", string(s))]);
        for agent in [
            "stopped",
            "failed",
            "terminal",
            "completed",
            "cancelled",
            "canceled",
        ] {
            let agent = status(agent);
            assert!(wait(&agent, &status("reviving")));
            for sandbox in ["active", "failed", "retired"] {
                assert!(!wait(&agent, &status(sandbox)));
                let result = probe(&c, next.clone(), &agent, &status(sandbox), 100.).unwrap();
                assert_eq!(truth(&result["not_ready_rearmed"]), sandbox == "active");
            }
        }
        assert!(!wait(&status("ready"), &Value::Null));
        assert!(!wait(&status("stopped"), &Value::Null));
        assert!(wait(&status("paused"), &Value::Null));
        for agent in [status("paused"), Value::Null, status("stopped")] {
            let held = probe(&c, next.clone(), &agent, &Value::Null, 100.).unwrap();
            assert_eq!(held["next_at"].as_f64(), Some(21700.));
            assert_eq!(held["operator_check"], c["operator_check"]);
            assert_eq!(held["cleanup_attempts"], 3);
        }
        assert_eq!(
            probe(&c, next, &status("ready"), &Value::Null, 100.).unwrap()["not_ready_rearmed"],
            true
        );
    }
}
