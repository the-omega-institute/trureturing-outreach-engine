//! Authoritative business outcome for a delivery adapter's private JSON receipt.
use crate::{
    Result, Value, array, object,
    zenodo::{Failure, rate},
};
use outreach_canon::Error;

/// Manual diagnostics do not execute a delivery. Read the event inside the
/// process, rather than interpolating private note selection in printed YAML.
pub fn assesses_event(event: &Value) -> bool {
    let action = event["inputs"]["action"].as_str().unwrap_or("drain");
    match action {
        "notes" => event["inputs"]["note_action"] == "publish",
        "drain" | "publish" | "sync" | "verify" | "verify-feed" | "tick" => true,
        _ => false,
    }
}

fn count(v: &Value, name: &str) -> Result<usize> {
    v.get(name).map_or(Ok(0), |v| {
        v.as_array()
            .map(Vec::len)
            .ok_or_else(|| Error::new(format!("delivery {name} must be an array")))
    })
}
/// Project aggregate counts and allowlisted transport classes only. Never use
/// a provider's exception text, response body or private receipt as a label.
pub fn assess(value: &Value) -> Result<Value> {
    if !value.is_object() {
        return Err(Error::new("delivery result must be an object"));
    }
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new("delivery status is missing"))?;
    let failed = count(value, "failed")?;
    let attention = count(value, "needs_attention")?;
    let cooldown = value.get("zenodo_cooldown_until");
    if cooldown.is_some_and(|t| rate::utc(t).is_none()) {
        return Err(Error::new("Invalid Zenodo cooldown"));
    }
    let healthy = cooldown.is_none()
        && failed == 0
        && attention == 0
        && value.get("ready") != Some(&Value::Bool(false))
        && matches!(
            status,
            "idle"
                | "deployed"
                | "dispatch_accepted"
                | "published"
                | "verified"
                | "healthy"
                | "ok"
                | "queued"
                | "staged"
        );
    let mut result = object([
        ("schema", "outreach.delivery-outcome.v1".into()),
        (
            "state",
            if healthy { "healthy" } else { "unresolved" }.into(),
        ),
        ("failed", failed.into()),
        ("needs_attention", attention.into()),
    ]);
    if let Some(until) = cooldown {
        result["zenodo_cooldown_until"] = until.clone();
    }
    let mut classes = Vec::new();
    for item in array(&value["failed"])
        .iter()
        .chain(array(&value["zenodo_diagnostics"]))
    {
        if let Some(error) = Failure::parse(&item["zenodo_class"])
            && !classes.contains(&error.class())
        {
            classes.push(error.class());
        }
    }
    if !classes.is_empty() {
        result["zenodo_classes"] = classes.into();
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::CanonValue;
    fn result(s: &str) -> Value {
        assess(&CanonValue::parse(s).unwrap().into_value()).unwrap()
    }
    #[test]
    fn attention_is_not_success_and_private_handles_never_escape() {
        let r = result(
            r#"{"status":"needs_attention","processed":0,"failed":[],"needs_attention":[{"id":"PRIVATE","request":"SECRET"}]}"#,
        );
        assert_eq!(r["state"], "unresolved");
        assert_eq!(r["needs_attention"], 1);
        assert!(!format!("{r:?}").contains("PRIVATE"));
        assert!(!format!("{r:?}").contains("SECRET"));
    }
    #[test]
    fn successful_process_with_failed_items_is_unresolved() {
        assert_eq!(
            result(r#"{"status":"idle","failed":[{}]}"#)["state"],
            "unresolved"
        );
    }
    #[test]
    fn cooldown_alone_is_unresolved_and_malformed_time_is_never_public() {
        let mut receipt = object([("status", "idle".into())]);
        receipt["zenodo_cooldown_until"] = "2026-12-18T01:00:00Z".into();
        let blocked = assess(&receipt).unwrap();
        assert_eq!(blocked["state"], "unresolved");
        assert_eq!(
            blocked["zenodo_cooldown_until"],
            receipt["zenodo_cooldown_until"]
        );
        for bad in [
            "private",
            "2026-12-18\n01:00:00Z",
            "2026-12-18T01:00:00Z\nprivate",
        ] {
            receipt["zenodo_cooldown_until"] = bad.into();
            assert!(assess(&receipt).is_err());
        }
    }

    #[test]
    fn zenodo_adapter_outcome_vectors() {
        let cases = outreach_canon::parse(include_str!("../../../vectors/zenodo.json")).unwrap();
        for case in array(&cases["vectors"]) {
            let mut input = object([
                ("observed_at", case["now"].clone()),
                ("state", case["state"].clone()),
            ]);
            if let Some(status) = case.get("status") {
                let mut response = object([
                    ("method", "GET".into()),
                    ("path", "/deposit/depositions/123".into()),
                    ("status", status.clone()),
                ]);
                for (key, raw) in case["headers"].as_object().unwrap() {
                    response["headers"][key.to_ascii_lowercase()] = raw.clone();
                }
                input["response"] = response;
            }
            let plan = rate::request(&input).unwrap();
            assert_eq!(
                plan["state"]["not_before"],
                case["expected"]["zenodo_cooldown_until"]
            );
            let mut receipt = object([("status", "dispatch_accepted".into())]);
            if let Some(diagnostic) = plan.get("diagnostic") {
                receipt["zenodo_diagnostics"] = vec![diagnostic.clone()].into();
            }
            if plan["stop"] == true {
                receipt["status"] = "needs_attention".into();
                if let Some(status) = case.get("status") {
                    receipt["failed"] = vec![object([("zenodo_class", status.clone())])].into();
                    receipt["needs_attention"] = vec![object([])].into();
                }
                receipt["zenodo_cooldown_until"] = plan["zenodo_cooldown_until"].clone();
            }
            assert_eq!(assess(&receipt).unwrap(), case["expected"]);
        }
    }
    #[test]
    fn public_classes_are_rebuilt_from_a_closed_vocabulary() {
        let receipt = result(
            r#"{"status":"needs_attention","failed":[
            {"zenodo_class":504,"error":"private"},{"zenodo_class":"timeout"},
            {"zenodo_class":504},{"zenodo_class":"reset"},{"zenodo_class":"reducer"},
            {"zenodo_class":"private"},{"zenodo_class":600},{"zenodo_class":"429\nprivate"},
            {"zenodo_class":true},{"zenodo_class":{"message":"private"}}]}"#,
        );
        assert_eq!(receipt["state"], "unresolved");
        assert_eq!(
            receipt["zenodo_classes"],
            outreach_canon::parse(r#"[504,"timeout","reset","reducer"]"#).unwrap()
        );
        assert!(!format!("{receipt:?}").contains("private"));
    }
    #[test]
    fn successful_empty_drain_and_deployment_are_healthy() {
        for status in ["idle", "deployed", "dispatch_accepted"] {
            assert_eq!(
                result(&format!(
                    r#"{{"status":"{status}","failed":[],"needs_attention":[]}}"#
                ))["state"],
                "healthy"
            );
        }
    }
    #[test]
    fn unknown_and_pending_states_do_not_claim_success() {
        for status in ["new-provider-state", "verification_pending", "failed"] {
            assert_eq!(
                result(&format!(r#"{{"status":"{status}"}}"#))["state"],
                "unresolved"
            );
        }
    }
    #[test]
    fn private_read_only_selection_does_not_claim_delivery() {
        for action in ["status", "doctor", "reserve", "promote"] {
            assert!(!assesses_event(
                &CanonValue::parse(&format!(r#"{{"inputs":{{"action":"{action}"}}}}"#))
                    .unwrap()
                    .into_value()
            ));
        }
        assert!(!assesses_event(
            &CanonValue::parse(r#"{"inputs":{"action":"notes","note_action":"status"}}"#)
                .unwrap()
                .into_value()
        ));
        assert!(assesses_event(
            &CanonValue::parse(r#"{"inputs":{"action":"notes","note_action":"publish"}}"#)
                .unwrap()
                .into_value()
        ));
        assert!(assesses_event(
            &CanonValue::parse("{}").unwrap().into_value()
        ));
    }
    #[test]
    fn malformed_receipts_fail_closed() {
        for s in ["[]", "{}", r#"{"status":"idle","failed":1}"#] {
            assert!(assess(&CanonValue::parse(s).unwrap().into_value()).is_err());
        }
    }
}
