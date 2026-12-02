//! Microsoft Graph adapters. Construction performs no I/O; no scheduled entry
//! point or ledger writer is enabled by this crate. JSON enters through canon.
#![forbid(unsafe_code)]
mod graph;
mod html_text;
mod mailbox;
mod mime;
pub mod presentation;
mod storage;
pub use graph::{
    Credentials, EnvironmentCredentials, Graph, HttpRequest, HttpResponse, HttpTransport,
    LiveRuntime, LiveTransport, Runtime, TransportError,
};
pub use mailbox::GraphMailbox;
use outreach_canon::{SerializeOptions, Value, dumps};
use outreach_core::mathesis_delivery::{StageError, StageResult};
use std::collections::BTreeSet;
pub use storage::{CommandOutput, Commands, ContactStore, LiveCommands, ReleaseInputs};

fn s(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}
fn array(v: &Value) -> &[Value] {
    v.as_array().map(Vec::as_slice).unwrap_or(&[])
}
fn object<const N: usize>(pairs: [(&str, Value); N]) -> Value {
    let mut out = Value::Object(Default::default());
    for (k, v) in pairs {
        out[k] = v;
    }
    out
}
fn error(kind: &str, message: &str) -> StageError {
    StageError {
        summary: object([("type", kind.into()), ("message", message.into())]),
    }
}
fn check(ok: bool, message: &str) -> StageResult<()> {
    if ok {
        Ok(())
    } else {
        Err(error("GateError", message))
    }
}
fn json(v: &Value) -> StageResult<Vec<u8>> {
    Ok(dumps(
        v,
        SerializeOptions {
            ensure_ascii: false,
            ..Default::default()
        },
    )?
    .into_bytes())
}
fn lower(text: &str) -> String {
    outreach_core::lower(text.trim())
}
fn folded(text: &str) -> String {
    outreach_core::casefold(text.trim())
}
fn address(v: &Value) -> String {
    lower(s(&v["emailAddress"]["address"]))
}
fn recipients(v: &Value) -> BTreeSet<String> {
    array(&v["toRecipients"])
        .iter()
        .chain(array(&v["ccRecipients"]))
        .map(address)
        .filter(|a| !a.is_empty())
        .collect()
}
fn header(v: &Value, name: &str) -> Vec<String> {
    array(&v["internetMessageHeaders"])
        .iter()
        .filter(|h| lower(s(&h["name"])) == name)
        .map(|h| s(&h["value"]).trim().to_owned())
        .collect()
}
fn quote(text: &str) -> String {
    encode(text, false)
}
fn encode(text: &str, form: bool) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            b' ' if form => out.push('+'),
            _ => {
                use std::fmt::Write;
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}
fn query(pairs: &[(&str, String)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", encode(k, true), encode(v, true)))
        .collect::<Vec<_>>()
        .join("&")
}
fn stamp(at: f64) -> StageResult<String> {
    check(
        at.is_finite() && (-62_135_596_800.0..253_402_300_800.0).contains(&at),
        "Invalid mailbox timestamp",
    )?;
    Ok(outreach_core::mailbox::utc_stamp_micros(
        (at * 1_000_000.).round_ties_even() as i64,
    ))
}

fn instant(v: &Value) -> i64 {
    outreach_core::gates::instant_micros(v).unwrap_or(i64::MIN)
}

fn checked_instant(v: &Value) -> StageResult<i64> {
    outreach_core::gates::instant_micros(v).ok_or_else(|| {
        error(
            "GateError",
            "Invalid mailbox timestamp; a timezone is required",
        )
    })
}

/// Like Python's max: retain the first row on ties, and validate every key.
fn latest_message<'a>(
    rows: impl Iterator<Item = &'a Value>,
    field: &str,
) -> StageResult<Option<&'a Value>> {
    let mut latest = None;
    let mut maximum = i64::MIN;
    for row in rows {
        let at = checked_instant(&row[field])?;
        if latest.is_none() || at > maximum {
            latest = Some(row);
            maximum = at;
        }
    }
    Ok(latest)
}
