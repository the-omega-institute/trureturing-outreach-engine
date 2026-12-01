//! Admission to a read/reconcile pass, never authorization to create a deposit.
use crate::{Value, gates::instant_micros};

const RETRYABLE: &[&str] = &[
    "page_cap",
    "duplicate",
    "duplicate_conflict",
    "read_error",
    "malformed",
    "empty",
    "too_young",
    "retry_consumed",
    "newversion_waiting_inventory",
];

pub fn due(entry: &Value, recovery_seconds: Option<u64>, observed_at: &Value) -> bool {
    let Some(delay) = recovery_seconds.filter(|n| *n >= 1800) else {
        return false;
    };
    let Some(now) = instant_micros(observed_at) else {
        return false;
    };
    let discovery = &entry["discovery"];
    let mut reason = discovery["reason"].as_str();
    let pending = if entry["phase"] == "needs_attention" && discovery.is_object() {
        if reason == Some("running") {
            if discovery.get("previous_reason").is_some() {
                reason = discovery["previous_reason"].as_str();
                reason.is_some_and(|r| RETRYABLE.contains(&r))
            } else {
                entry["discovery_pending"] == true
            }
        } else {
            discovery.get("reason").is_none() || reason.is_some_and(|r| RETRYABLE.contains(&r))
        }
    } else {
        false
    };
    if (entry["phase"] != "creating" && !pending) || !entry["record_id"].is_null() {
        return false;
    }
    let attempts = match entry.get("discovery_attempts") {
        Some(value) => match value.as_u64() {
            Some(n) => n,
            None => return false,
        },
        None => 0,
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
    let waiting_on_clock = matches!(reason, Some("empty" | "too_young"))
        && pending
        && matches!(empty, Some(Some(_)))
        && discovery["draft_candidates"].as_u64() == Some(0)
        && discovery["published_candidates"].as_u64() == Some(0)
        && discovery["pages"].as_u64().is_some_and(|n| n >= 2)
        && entry.get("creation_retry_attempted_at").is_none();
    // Legacy overlap failures predate identity-aware page deduplication.
    // Re-admit only an empty-candidate read, under the same grace clocks, so an
    // exhausted old budget cannot strand it. This supplies no empty observation or POST
    // authority. Identity-matching conflicts still fence the reconciler.
    let repaired_overlap = matches!(reason, Some("duplicate" | "duplicate_conflict"))
        && pending
        && entry["discovery_pending"] == true
        && discovery["draft_candidates"].as_u64() == Some(0)
        && discovery["published_candidates"].as_u64() == Some(0)
        && discovery["pages"].as_u64().is_some_and(|n| n >= 2)
        && entry.get("creation_retry_attempted_at").is_none();
    if attempts >= 6
        && reason != Some("newversion_waiting_inventory")
        && !waiting_on_clock
        && !repaired_overlap
    {
        return false;
    }
    if attempts > 0 {
        let Some(last) = instant_micros(&entry["discovery_attempted_at"]) else {
            return false;
        };
        if last > now {
            return false;
        }
        if !waiting_on_clock {
            let backoff = if repaired_overlap {
                delay
            } else {
                delay
                    .saturating_mul(1u64 << (attempts - 1).min(32))
                    .min(86400)
            };
            if i128::from(now) - i128::from(last) < i128::from(backoff) * 1_000_000 {
                return false;
            }
        }
    }
    i128::from(now) - i128::from(requested) >= i128::from(delay) * 1_000_000
}

#[cfg(test)]
mod tests {
    use super::*;
    use outreach_canon::CanonValue;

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
