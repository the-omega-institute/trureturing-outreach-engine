//! Live I/O for existing core ports. Nothing starts a tick or discovers a ledger.
//! The caller supplies verified installation settings, admission and persistence.
//! Native transports are opt-in; unit tests use synthetic, offline transports.
pub mod credentials;
pub mod delivery;
pub mod github;
pub mod http;
mod local;
pub mod local_run;
pub mod mathesis;
pub mod shortnotes;
#[cfg(test)]
mod tests;

use outreach_canon::{SerializeOptions, Value, dumps};
use outreach_core::{
    mathesis_delivery::{StageError, StageResult},
    object, string,
};

pub(crate) fn error(kind: &str, reason: &str) -> StageError {
    let mut summary = object([("type", string(kind))]);
    // managed.mathesis_delivery.error_summary: only ValueError subclasses
    // include a bounded, whitespace-normalized reason.
    if (StageError {
        summary: summary.clone(),
    })
    .is_a("ValueError")
    {
        let reason = compact(reason, 200);
        if !reason.is_empty() {
            summary["reason"] = string(reason);
        }
    }
    StageError { summary }
}
pub(crate) fn compact(value: &str, limit: usize) -> String {
    value
        .split(|c: char| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(limit)
        .collect()
}
pub(crate) fn check(ok: bool, kind: &str, reason: &str) -> StageResult<()> {
    if ok { Ok(()) } else { Err(error(kind, reason)) }
}
pub(crate) fn encoded(value: &Value) -> StageResult<Vec<u8>> {
    Ok((dumps(
        value,
        SerializeOptions {
            indent: Some("  "),
            sort_keys: true,
            ensure_ascii: false,
            ..Default::default()
        },
    )? + "\n")
        .into_bytes())
}
pub(crate) fn matches(pattern: &str, value: &str) -> bool {
    regex::Regex::new(pattern).is_ok_and(|r| r.is_match(value))
}
pub(crate) fn io_error(e: std::io::Error) -> StageError {
    // Paths and subprocess stderr can contain correspondence or credentials.
    let kind = match e.kind() {
        std::io::ErrorKind::NotFound => "FileNotFoundError",
        std::io::ErrorKind::PermissionDenied => "PermissionError",
        std::io::ErrorKind::TimedOut => "TimeoutError",
        _ => "OSError",
    };
    error(kind, "Local adapter I/O failed")
}
