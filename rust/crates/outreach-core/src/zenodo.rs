//! Zenodo transport policy. The host supplies elapsed time and applies the
//! returned delay and socket timeout to the original request.

use crate::{Error, Result, Value, object};

pub mod rate;

pub const REQUEST_SCHEMA: &str = "outreach.zenodo-request.v1";
pub const WINDOWS_SCHEMA: &str = "outreach.zenodo-windows.v1";
const REQUEST_MS: u64 = 90_000;
const GET_ATTEMPT_MS: u64 = 30_000;
const RETRY_AFTER_CAP: u64 = 20;

/// Minimum time to start a publication operation. File changes can resume on
/// the same draft. Reserve the readback(s) needed to reconcile a POST as well.
pub fn windows() -> Value {
    object([
        ("schema", WINDOWS_SCHEMA.into()),
        ("request_ms", REQUEST_MS.into()),
        // A malformed first parent read can require another parent GET,
        // a draft GET and a final check of the parent after the POST.
        ("newversion_ms", (5 * REQUEST_MS).into()),
        ("publish_ms", (2 * REQUEST_MS).into()),
    ])
}

/// Only this closed vocabulary may leave the private receipt boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Failure {
    Http(u16),
    Timeout,
    Reset,
    Reducer,
}

impl Failure {
    pub(crate) fn parse(value: &Value) -> Option<Self> {
        match value.as_str() {
            Some("timeout") => Some(Self::Timeout),
            Some("reset") => Some(Self::Reset),
            Some("reducer") => Some(Self::Reducer),
            _ => match value.as_u64()? {
                code @ 100..=599 => Some(Self::Http(code as u16)),
                _ => None,
            },
        }
    }

    pub(crate) fn class(self) -> Value {
        match self {
            Self::Http(code) => code.into(),
            Self::Timeout => "timeout".into(),
            Self::Reset => "reset".into(),
            Self::Reducer => "reducer".into(),
        }
    }

    pub(crate) fn transient(self) -> bool {
        matches!(
            self,
            Self::Http(429 | 500..=599) | Self::Timeout | Self::Reset
        )
    }
}

fn retry_after(raw: &str) -> Option<u64> {
    let seconds = raw.trim();
    if seconds.is_empty() || !seconds.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(
        seconds
            .parse::<u64>()
            .unwrap_or(u64::MAX)
            .min(RETRY_AFTER_CAP),
    )
}

/// A delay is never an authorization to run past either deadline. The caller
/// also bounds the actual I/O by the absolute deadline after sleeping.
fn plan(
    method: &str,
    failures: u64,
    failure: Option<Failure>,
    header: Option<&str>,
    elapsed_ms: u64,
    remaining_ms: Option<u64>,
) -> Option<(u64, u64)> {
    let delay = match (failures, failure) {
        (0, None) => 0,
        // A 429 is transient for recovery, but exhausts this entire run.
        (_, Some(Failure::Http(429))) => return None,
        (1..=2, Some(error)) if method == "GET" && error.transient() => {
            let backoff = 1u64 << (failures - 1);
            1000 * backoff.max(header.and_then(retry_after).unwrap_or(0))
        }
        _ => return None,
    };
    let available = REQUEST_MS
        .saturating_sub(elapsed_ms)
        .min(remaining_ms.unwrap_or(u64::MAX))
        .saturating_sub(delay);
    let timeout = if method == "GET" {
        available.min(GET_ATTEMPT_MS)
    } else {
        available
    };
    (timeout > 0).then_some((delay, timeout))
}

pub fn request(input: &Value) -> Result<Value> {
    let method = input["method"]
        .as_str()
        .ok_or_else(|| Error::new("Missing method"))?;
    let failures = input["failures"]
        .as_u64()
        .ok_or_else(|| Error::new("Missing attempt"))?;
    let elapsed = input["elapsed_ms"]
        .as_u64()
        .ok_or_else(|| Error::new("Invalid elapsed time"))?;
    let remaining = input
        .get("remaining_ms")
        .map(|v| {
            v.as_u64()
                .ok_or_else(|| Error::new("Invalid remaining time"))
        })
        .transpose()?;
    let failure = Failure::parse(&input["failure"]);
    let (delay, timeout) = if input["probe"] == true && (method != "GET" || failures > 0) {
        (0, 0)
    } else {
        plan(
            method,
            failures,
            failure,
            input["retry_after"].as_str(),
            elapsed,
            remaining,
        )
        .unwrap_or_default()
    };
    Ok(object([
        ("schema", REQUEST_SCHEMA.into()),
        ("delay_ms", delay.into()),
        ("timeout_ms", timeout.into()),
        ("request_ms", REQUEST_MS.into()),
        ("transient", failure.is_some_and(Failure::transient).into()),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_get_can_replay_a_transient_request() {
        for failure in [
            Failure::Http(503),
            Failure::Http(500),
            Failure::Http(501),
            Failure::Http(504),
            Failure::Http(599),
            Failure::Timeout,
            Failure::Reset,
        ] {
            assert!(failure.transient());
            assert_eq!(
                plan("GET", 1, Some(failure), None, 0, None),
                Some((1000, 30000))
            );
            assert_eq!(
                plan("GET", 2, Some(failure), None, 0, None),
                Some((2000, 30000))
            );
            assert_eq!(plan("GET", 3, Some(failure), None, 0, None), None);
            for method in ["POST", "PUT", "DELETE"] {
                assert_eq!(plan(method, 1, Some(failure), Some("1"), 0, None), None);
            }
        }
        assert!(Failure::Http(429).transient());
        assert_eq!(
            plan("GET", 1, Some(Failure::Http(429)), Some("1"), 0, None),
            None
        );
        for failure in [Failure::Http(403), Failure::Http(404), Failure::Reducer] {
            assert!(!failure.transient());
            assert_eq!(plan("GET", 1, Some(failure), None, 0, None), None);
        }
    }

    #[test]
    fn retry_after_and_both_deadlines_bound_sleep_and_io_together() {
        let retry = |header, elapsed, left| {
            plan(
                "GET",
                1,
                Some(Failure::Http(503)),
                Some(header),
                elapsed,
                left,
            )
        };
        for invalid in ["-4", "tomorrow", "2e3", "1.2", ""] {
            assert_eq!(retry(invalid, 0, None), Some((1000, 30000)));
        }
        assert_eq!(retry(" 7 ", 0, None), Some((7000, 30000)));
        assert_eq!(
            retry("999999999999999999999999", 0, None),
            Some((20000, 30000))
        );
        assert_eq!(retry("2", 87000, None), Some((2000, 1000)));
        assert_eq!(retry("3", 87000, None), None);
        assert_eq!(retry("2", 100, Some(2200)), Some((2000, 200)));
        assert_eq!(retry("2", 100, Some(2000)), None);
        assert_eq!(plan("GET", 0, None, None, 0, Some(0)), None);
        assert_eq!(plan("PUT", 0, None, None, 0, None), Some((0, 90000)));
    }
}
