//! Terminal response classification and same-conversation continuation intents.
use crate::{Value, array, object, s, string, truth};
use outreach_canon::{Result, digest, float};
use regex::Regex;
use std::sync::LazyLock;

const PROMPT: &str = "The previous turn failed on the platform side. Inspect the conversation and worktree, including deliverables/ and staged inputs. Keep completed work. Do not repeat side-effecting steps. Continue the original task from where it stopped and return the final result in the required format.";

pub fn classify(error: &Value) -> &'static str {
    static HTTP: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)\bHTTP(?:\s+Error)?\s*:?\s*(\d{3})\b").unwrap());
    static LARGE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\b413\b|\b(?:request(?: body)?|payload|input|prompt)(?: is)?[ _-]too[ _-]large\b|\bcontext[ _-]length[ _-]exceeded\b").unwrap()
    });
    let code = s(&error["code"]).to_lowercase();
    let message = s(&error["message"]).to_lowercase();
    let contains = |terms: &[&str]| terms.iter().any(|term| message.contains(term));
    let turn = code == "agent_turn_failed";
    if code == "insufficient_credits"
        || turn && contains(&["insufficient_credits", "402 payment required"])
    {
        return "credit";
    }
    if matches!(
        code.as_str(),
        "rate_limit_exceeded"
            | "rate_limit_error"
            | "upstream_rate_limited"
            | "upstream_unavailable"
            | "upstream_timeout"
            | "input_not_written"
            | "agent_command_queue_timeout"
    ) || turn
        && contains(&[
            "429 too many requests",
            "rate limit",
            "rate_limit",
            "billing settlement is busy",
            "security_readiness_unavailable",
            "503 service unavailable",
        ])
    {
        return "rate-limit";
    }
    if turn || matches!(code.as_str(), "" | "http_error") {
        let status = error
            .get("http_status")
            .unwrap_or(&error["status"])
            .as_i64()
            .or_else(|| HTTP.captures(&message)?[1].parse().ok());
        if matches!(status, Some(401 | 408 | 429 | 500 | 502 | 503 | 504)) {
            return "rate-limit";
        }
    }
    let continuation = turn
        || matches!(
            code.as_str(),
            "runtime_lost" | "provider_turn_failed" | "agent_turn_no_progress"
        );
    if code == "agent_log_capacity_exceeded"
        || LARGE.is_match(&code)
        || error.get("http_status").unwrap_or(&error["status"]) == 413
        || (continuation || matches!(code.as_str(), "" | "http_error")) && LARGE.is_match(&message)
    {
        return "request-too-large";
    }
    if turn
        && contains(&[
            "stream disconnected",
            "transport error",
            "network error",
            "connection reset",
            "connection aborted",
            "connection lost",
            "broken pipe",
            "unexpected eof",
            "error sending request for url",
            "error trying to connect",
            "dns error",
        ])
    {
        return "network";
    }
    if continuation {
        "turn-failed"
    } else {
        "unknown"
    }
}

/// Decide whether the original conversation can still take a continuation.
/// An unrelated conflict is left to the normal admission handler.
pub fn admission(observation: &Value, recovery: &Value) -> Value {
    if let Some(status) = observation.get("agent_status") {
        match s(status) {
            "paused" | "ready" => return string("continue"),
            "stopped" | "deleted" | "failed" => (),
            _ => return string("defer"),
        }
    } else {
        let body = &observation["body"];
        let code = body["error"].get("code").unwrap_or(&body["code"]);
        if observation["http_status"] != 409 || code != "agent_command_not_admissible" {
            return string("unhandled");
        }
    }
    let reason = string("Original Agent retired; correction context requires local takeover");
    let mut decision = recovery.clone();
    decision["status"] = string("needs-operator");
    decision["reason"] = reason.clone();
    decision["suggested_exit"] = string("local-codex");
    object([("reason", reason), ("recovery", decision)])
}

/// Return only changed fields. A new execution has new response handles even
/// when an operator requeues the exact same immutable request.
pub fn plan(data: &Value, response: &Value, recovery: &Value, now: f64) -> Result<Value> {
    let error = &response["error"];
    if response["status"] != "failed"
        || classify(error) != "turn-failed"
        || array(&data["runtime_guard"]["controls"])
            .iter()
            .any(|c| c["kind"] == "cancel")
    {
        return Ok(Value::Null);
    }
    let limit = recovery["turn_continue_max_attempts"].as_u64().unwrap_or(2);
    let attempts = data["turn_continuations"].as_u64().unwrap_or(0);
    let mut decision = object([
        ("error_class", string("turn-failed")),
        ("attempts", attempts.into()),
        ("status", string("needs-operator")),
        ("suggested_exit", string("rewrite-task")),
    ]);
    let mut fields = object([
        ("response_status", string("failed")),
        ("response_error", error.clone()),
    ]);
    let state = if attempts >= limit {
        decision["reason"] = string("CMA turn continuation limit reached");
        fields["reason"] = decision["reason"].clone();
        "failed"
    } else if s(&data["agent_id"]).is_empty()
        || s(&data["response_id"]).is_empty()
        || truth(&data["cleanup"]["deleted"])
        || truth(&data["cleanup"]["stopped"])
    {
        decision["reason"] = string("Original CMA conversation unavailable for continuation");
        decision["suggested_exit"] = string("local-codex");
        fields["reason"] = decision["reason"].clone();
        "failed"
    } else {
        let n = attempts + 1;
        let source = digest(&Value::Array(vec![
            data["agent_id"].clone(),
            data["response_id"].clone(),
        ]))?;
        let mut commands = array(&data["turn_commands"]).to_vec();
        commands.push(object([
            (
                "command_key",
                string(format!("outreach-command-{source}-turn-continue-{n}")),
            ),
            ("source_response_id", data["response_id"].clone()),
            ("error", error.clone()),
            ("prompt", string(PROMPT)),
        ]));
        fields["turn_commands"] = Value::Array(commands);
        fields["turn_continuations"] = n.into();
        decision["attempts"] = n.into();
        decision["status"] = string("retry-scheduled");
        decision["next_at"] = float(now + if n == 1 { 120. } else { 600. })?;
        decision["reason"] = string("Continue the failed turn on the original CMA Agent");
        "admitting"
    };
    fields["recovery"] = decision;
    Ok(object([("state", string(state)), ("fields", fields)]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_codes_do_not_require_provider_diagnostics() {
        for (code, class) in [
            ("insufficient_credits", "credit"),
            ("upstream_rate_limited", "rate-limit"),
            ("upstream_unavailable", "rate-limit"),
            ("upstream_timeout", "rate-limit"),
            ("runtime_lost", "turn-failed"),
            ("provider_turn_failed", "turn-failed"),
            ("agent_turn_no_progress", "turn-failed"),
            ("agent_log_capacity_exceeded", "request-too-large"),
            ("context_length_exceeded", "request-too-large"),
            ("owner_budget_exhausted", "unknown"),
            ("approval_denied", "unknown"),
        ] {
            let error = object([("code", string(code.to_uppercase()))]);
            assert_eq!(classify(&error), class, "{code}");
        }
        assert_eq!(
            classify(&object([("http_status", 413.into())])),
            "request-too-large"
        );
    }

    #[test]
    fn only_specific_admission_conflicts_retire_the_conversation() {
        let refusal = |status: u16, code: &str| {
            admission(
                &object([
                    ("http_status", status.into()),
                    (
                        "body",
                        object([("error", object([("code", string(code))]))]),
                    ),
                ]),
                &object([]),
            )
        };
        let code = "agent_command_not_admissible";
        assert_eq!(
            refusal(409, code)["recovery"]["suggested_exit"],
            "local-codex"
        );
        assert_eq!(refusal(409, "admission_paused"), "unhandled");
        assert_eq!(refusal(502, code), "unhandled");
    }

    #[test]
    fn specific_turn_failures_take_precedence() {
        for (message, class) in [
            ("402 Payment Required", "credit"),
            ("429 Too Many Requests", "rate-limit"),
            ("Billing settlement is busy", "rate-limit"),
            ("security_readiness_unavailable", "rate-limit"),
            ("HTTP Error 502: Bad Gateway", "rate-limit"),
            ("413 Payload Too Large", "request-too-large"),
            ("stream disconnected", "network"),
            ("The Agent run failed.", "turn-failed"),
        ] {
            let error = object([
                ("code", string("agent_turn_failed")),
                ("message", string(message)),
            ]);
            assert_eq!(classify(&error), class);
        }
    }
}
