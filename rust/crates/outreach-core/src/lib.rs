//! Pure read-only operator views. Adapters supply data, configuration and time.
pub mod admission;
pub mod automation;
pub mod builders;
pub mod cma;
pub mod collection;
pub mod creation_diagnostics;
pub mod creation_recovery;
pub mod delivery;
pub mod delivery_outcome;
pub mod deposition_inventory;
mod digest;
pub mod engagements;
pub mod envelopes;
mod exceptions;
pub mod gates;
pub mod ingest;
pub mod inputs_bundle;
mod lanes;
pub mod local_pool;
pub mod mathesis_delivery;
pub mod operator_snapshot;
pub mod paper_held;
pub mod persistence;
pub mod publication;
mod registry;
mod reply_holding;
pub mod results;
mod reviews;
pub mod sandbox_lifecycle;
pub mod sandbox_memory;
pub mod sandbox_pool;
pub mod send_journal;
pub use outreach_model::cma_journal;
pub mod sent_events;
pub mod shortnote_package;
pub mod snapshot_retention;
mod status;
pub mod submission_budget;
pub mod submission_sync;
pub mod task_writes;
mod text;
pub mod tick_budget;
pub mod transitions;
pub mod turn_recovery;
pub mod validation;
pub mod zenodo;
pub use digest::review_digest;
pub use exceptions::{exceptions, render_exceptions};
pub use lanes::linked as linked_contacts;
pub use lanes::summary as lane_summary;
pub use lanes::validate as validate_lanes;
use outreach_canon::{Error, Result, Value};
pub use reviews::{reviewable, reviews};
pub use status::{StatusDetails, StatusInput, status};
pub const OWNER_QUESTION_AGE: f64 = 2.0 * 86400.0;
pub use registry::{
    check_supersessions, firstcontact_alternates, people as registry_people,
    reply_refusal as registry_reply_refusal,
};
pub use text::{casefold, lower, py_str, truth};

pub fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
pub fn array(value: &Value) -> &[Value] {
    value.as_array().map(Vec::as_slice).unwrap_or(&[])
}
pub fn s(value: &Value) -> &str {
    value.as_str().unwrap_or("")
}
pub fn fallback<'a>(values: &[&'a Value]) -> &'a Value {
    values
        .iter()
        .copied()
        .find(|v| truth(v))
        .unwrap_or(&Value::Null)
}
pub fn string(value: impl Into<String>) -> Value {
    Value::String(value.into())
}
pub fn regex(pattern: &str) -> Result<regex::Regex> {
    regex::Regex::new(pattern).map_err(|e| Error::new(format!("Unsupported registry regex: {e}")))
}
/// Filesystem-free environment. Table values and workflow hashes are supplied
/// by the CLI; empty tables are explicit fixtures, never silent I/O fallbacks.
pub struct Environment<'a> {
    pub config: Value,
    pub tables: Value,
    pub workflow: &'a dyn Fn(&str) -> Result<Value>,
}

pub mod formalization_requests;
pub mod mailbox;
pub mod note_chain;
mod note_chain_persistence;
pub mod prior_work_evidence;
pub mod prior_work_issues;
pub mod shortnote_reopen;
pub mod source_notes;
