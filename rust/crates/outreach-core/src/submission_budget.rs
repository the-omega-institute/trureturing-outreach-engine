//! Submission accounting from immutable attempt history. `calls` remains a
//! monotone attempt identity, including attempts that never created mail.
use crate::{array, object, s, string, truth, validation::require};
use outreach_canon::{Result, Value};

pub const MAX_SUBMISSIONS: u64 = 3;
pub const MAX_CLEAN_ABORTS: usize = 3;
pub const CLEAN_ABORT_WINDOW: f64 = 86400.;
pub const BACKOFF_REASON: &str = "Clean pre-send abort backoff; three clean aborts within 24 hours";

pub fn usage(attempt: &Value, events: &[Value], now: f64) -> Result<Value> {
    let calls = attempt["calls"].as_u64().unwrap_or(0);
    let intents: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, e)| e["action"] == "send-intent")
        .collect();
    require(
        intents.len() as u64 <= calls,
        "Attempt history exceeds call identity",
    )?;
    // Old events have no call number. Complete histories start at one; after
    // journal restoration missing older attempts remain charged. Never invent
    // a clean abort for a gap in the saved history.
    let first = calls.saturating_sub(intents.len() as u64).saturating_add(1);
    let mut clean = Vec::new();
    for (offset, (start, intent)) in intents.iter().enumerate() {
        let call = first + offset as u64;
        let end = intents.get(offset + 1).map_or(events.len(), |(i, _)| *i);
        let history = &events[*start + 1..end];
        let mut aborted = false;
        let mut not_sent = false;
        let mut cleaned_at = None;
        let mut draft_or_send = false;
        for e in history {
            let data = &e["data"];
            draft_or_send |= e["action"] == "send-call" || truth(&data["draft_id"]);
            if e["action"] == "send-aborted"
                && data["key"] == intent["data"]["key"]
                && data.get("draft_id") == Some(&Value::Null)
                && truth(&data["evidence"])
            {
                aborted = true;
            }
            if aborted && e["action"] == "not-sent" && data["status"] == "not-sent" {
                not_sent = true;
            }
            if not_sent
                && e["action"] == "draft-cleaned"
                && data["calls"].as_u64() == Some(call)
                && truth(&data["evidence"])
                && cleaned_at.is_none()
            {
                cleaned_at = e["at"].as_f64();
            }
        }
        if !draft_or_send && let Some(at) = cleaned_at {
            clean.push(at);
        }
    }
    let crossed = events.iter().any(|e| e["action"] == "send-call");
    let charged = (calls - clean.len() as u64).max(u64::from(crossed));
    let mut recent: Vec<_> = clean
        .iter()
        .copied()
        .filter(|at| *at > now - CLEAN_ABORT_WINDOW)
        .collect();
    recent.sort_by(f64::total_cmp);
    let retry_at = if recent.len() >= MAX_CLEAN_ABORTS {
        Some(recent[recent.len() - MAX_CLEAN_ABORTS] + CLEAN_ABORT_WINDOW)
    } else {
        None
    };
    Ok(object([
        ("charged", charged.into()),
        ("clean_aborts", (clean.len() as u64).into()),
        ("retry_at", retry_at.map_or(Value::Null, Value::from)),
        (
            "reason",
            string(if charged >= MAX_SUBMISSIONS {
                "Submission budget exhausted"
            } else if retry_at.is_some() {
                BACKOFF_REASON
            } else {
                ""
            }),
        ),
    ]))
}

pub fn request(input: &Value) -> Result<Value> {
    let mut events = array(&input["events"]).to_vec();
    // SQLite's adapter returns JSON columns as strings; replay owns values.
    for event in &mut events {
        if event["data"].is_string() {
            event["data"] = outreach_canon::CanonValue::parse(s(&event["data"]))?.into_value();
        }
    }
    usage(
        &input["attempt"],
        &events,
        input["at"].as_f64().unwrap_or(0.),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn history(calls: u64) -> (Value, Vec<Value>) {
        let mut events = vec![];
        for call in 1..=calls {
            for (action, data) in [
                ("send-intent", object([("key", string("synthetic-key"))])),
                (
                    "send-aborted",
                    object([
                        ("key", string("synthetic-key")),
                        ("draft_id", Value::Null),
                        ("evidence", string("Pre-send expiry")),
                    ]),
                ),
                ("not-sent", object([("status", string("not-sent"))])),
                (
                    "draft-cleaned",
                    object([
                        ("calls", call.into()),
                        ("evidence", string("Original draft absent")),
                    ]),
                ),
            ] {
                events.push(object([
                    ("action", string(action)),
                    ("data", data),
                    ("at", (1000. + call as f64).into()),
                ]));
            }
        }
        (object([("calls", calls.into())]), events)
    }

    #[test]
    fn clean_aborts_back_off_then_release_at_the_exact_window_boundary() {
        let (attempt, events) = history(3);
        let budget = usage(&attempt, &events, 1100.).unwrap();
        assert_eq!(budget["charged"], 0);
        assert_eq!(budget["clean_aborts"], 3);
        assert_eq!(budget["retry_at"], 87401.);
        assert_eq!(budget["reason"], BACKOFF_REASON);
        assert_eq!(usage(&attempt, &events, 87401.).unwrap()["reason"], "");
    }

    #[test]
    fn incomplete_misbound_and_draft_creating_histories_stay_charged() {
        let (attempt, clean) = history(1);
        for remove in 0..4 {
            let mut events = clean.clone();
            events.remove(remove);
            assert_eq!(usage(&attempt, &events, 10000.).unwrap()["charged"], 1);
        }
        for (index, field, value) in [
            (1, "draft_id", string("synthetic-draft")),
            (1, "key", string("other-attempt")),
            (3, "calls", 2.into()),
            (3, "evidence", string("")),
        ] {
            let mut events = clean.clone();
            events[index]["data"][field] = value;
            assert_eq!(usage(&attempt, &events, 10000.).unwrap()["charged"], 1);
        }
        let mut reordered = clean.clone();
        reordered.swap(2, 3);
        assert_eq!(usage(&attempt, &reordered, 10000.).unwrap()["charged"], 1);
    }

    #[test]
    fn later_receipt_cannot_refund_a_cleaned_attempt_and_unknown_gaps_stay_charged() {
        let (attempt, mut events) = history(3);
        events.push(object([
            ("action", string("send-call")),
            ("data", object([])),
        ]));
        assert_eq!(usage(&attempt, &events, 90000.).unwrap()["charged"], 1);
        assert_eq!(
            usage(&object([("calls", 4.into())]), &[], 90000.).unwrap()["charged"],
            4
        );
        // An isolated restored fourth intent cannot excuse three missing calls.
        let (_, events) = history(1);
        assert_eq!(
            usage(&object([("calls", 4.into())]), &events, 90000.).unwrap()["charged"],
            4
        );
    }

    #[test]
    fn free_aborts_do_not_raise_the_bound_on_actual_submissions() {
        let (attempt, mut events) = history(6);
        for call in 3..6 {
            events[call * 4 + 1]["data"]["draft_id"] = string("synthetic-draft");
        }
        let budget = usage(&attempt, &events, 90000.).unwrap();
        assert_eq!(budget["charged"], 3);
        assert_eq!(budget["clean_aborts"], 3);
        assert_eq!(budget["reason"], "Submission budget exhausted");
    }
}
