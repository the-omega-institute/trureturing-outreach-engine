//! Admission for operator-run Codex. The caller supplies an ordered, read-only
//! selection and current worker handles. A memory sample admits at most one extra.
use outreach_canon::Value;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

pub const MAX_FAILURES: u8 = 3;
const TRANSIENT_SIGN_IN: &str =
    "Microsoft requires interactive sign-in; no mailbox operation was attempted";
const PRESERVE_FAILURE: &str = "Result validation or artifact preservation failed";

/// Only complete structural diagnostics from publication.py and its metadata
/// validator are eligible. Interpolated keys are simple identifiers and
/// members are basenames with package extensions, never paths or URLs.
fn package_reason(message: &str) -> Option<&str> {
    static STRUCTURE: LazyLock<Regex> = LazyLock::new(|| {
        let key = r"[A-Za-z_][A-Za-z0-9_-]{0,39}";
        let member = r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}\.(?:json|pdf|zip|tex|lean|md|txt|bib)";
        let list = |item: &str| format!(r"\[(?:'{item}'(?:, '{item}')*)?\]");
        let keys = list(key);
        let members = list(member);
        Regex::new(&format!(
            r"\A(?:metadata\.json: missing fields {keys}; unknown fields {keys}|Duplicate JSON key: {key}|Invalid JSON constant: (?:NaN|Infinity|-Infinity)|handoff\.json: expected exactly one (?:note-pdf|source-archive) artifact; found {members}|handoff\.json: (?:note-pdf|source-archive) member {member} must be \.(?:pdf|zip)|handoff\.json: missing (?:note-pdf|source-archive) member {member}|note-v[1-9][0-9]*\.json (?:must contain an object|must include metadata and files|files must contain a member/hash object)|(?:note-v[0-9]+\.pdf|source-v[0-9]+\.zip) does not match metadata revision [0-9]+|The (?:handoff|reviewed note) package differs: sha256 mismatch for member {member})\z"
        )).unwrap()
    });
    if message.len() > 128 || message.contains(char::is_control) {
        return None;
    }
    if matches!(
        message,
        "metadata.json must contain an object"
            | "handoff.json must contain an object"
            | "handoff.json files must contain a member/hash object"
            | "Select a safe reviewed artifact name"
            | "The package file is not an unambiguous reviewed artifact"
            | "Preserve the task source identity"
            | "Invalid scientific artifact size"
            | "Select a scientific-only handoff"
            | "Select exactly one reviewed note revision"
            | "Invalid reviewed note manifest"
            | "Await the reviewed PDF/source ZIP package"
            | "Await the canonical reviewed PDF/source ZIP package"
            | "Unexpected or missing fields: expected abstract, creators, evidence_url, id, license, problem_ids, revision, summary, title, topic"
            | "Unexpected or missing fields: expected name"
            | "Revision must be a positive integer"
            | "Expected a stable lowercase problem/note ID"
            | "Expected distinct explicit problem IDs"
            | "A conjecture note needs an explicit problem ID"
            | "Expected nonempty text"
            | "Expected a public HTTPS URL without whitespace or controls"
            | "Expected a public HTTPS URL without credentials"
            | "Invalid public HTTPS hostname"
            | "Provide the actual manuscript authors"
            | "Unsafe or duplicate source archive path"
            | "Source archive contains private mail or build state"
            | "Source archive contains mail, logs or binary working data"
            | "Source archive contains internal correspondence records"
            | "Source archive needs LaTeX and must expand to at most 64 MiB"
            | "Corrupt source archive"
            | "Each selected file must exist and be at most 30 MiB"
            | "The note must be a compiled PDF"
    ) || STRUCTURE.is_match(message)
    {
        return Some(message);
    }
    None
}

pub fn package_repair_prompt(message: &str) -> String {
    let reason = package_reason(message).unwrap_or(PRESERVE_FAILURE);
    format!(
        "Package repair required (InvalidPackage): {reason}. Fix only the package and reuse existing deliverables wherever they are otherwise complete. If previous-result.json is present, use it as the prior result. For metadata.json, use exactly the fields of scripts/short_notes/metadata.example.json; put any other information in evidence.md. Update result.json and the selected artifact references, sizes and SHA-256 hashes to match the repaired files."
    )
}

pub fn package_retry_prompt(marker: &Value) -> Option<String> {
    (marker["stage"] == "preserve" && marker["exception_class"] == "InvalidPackage")
        .then(|| package_repair_prompt(marker["message"].as_str().unwrap_or("")))
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Candidate {
    pub id: String,
    pub revision: u64,
}

pub fn valid_origin(origin: &str) -> bool {
    static ORIGIN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[a-z0-9_]{1,40}\.py:[0-9]{1,6} [A-Za-z_][A-Za-z0-9_]{0,63}$").unwrap()
    });
    ORIGIN.is_match(origin)
}

pub fn graph_access_origin(origin: &str) -> bool {
    valid_origin(origin)
        && origin.starts_with("credentials.py:")
        && origin.ends_with(" graph_access")
}

pub fn valid_msal_error(code: &str) -> bool {
    (1..=64).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
}

/// Match only credential acquisition. Renewal and mailbox identity gates are ordinary failures.
pub fn credential_unavailable(failure: &Value) -> bool {
    if failure["stage"] != "prepare" || !failure["origin"].as_str().is_some_and(graph_access_origin)
    {
        return false;
    }
    match failure["exception_class"].as_str() {
        Some("GateError") => failure["message"] == TRANSIENT_SIGN_IN,
        Some(
            "KeychainError" | "ConnectionError" | "ConnectTimeout" | "ReadTimeout" | "Timeout"
            // urllib3's ConnectionError aliases ProtocolError. NewConnectionError
            // and NameResolutionError are subclasses of ConnectTimeoutError.
            | "ProtocolError" | "TimeoutError" | "ConnectTimeoutError" | "ReadTimeoutError"
            | "NewConnectionError" | "NameResolutionError",
        ) => true,
        _ => false,
    }
}

pub fn transient_marker(marker: &Value) -> bool {
    if let Some(flag) = marker.get("transient") {
        return flag == true;
    }
    // Earlier markers projected both gates to the same message. Only this
    // source location identified the old sign-in gate.
    credential_unavailable(marker)
        || (marker["stage"] == "prepare"
            && marker["exception_class"] == "GateError"
            && marker["origin"] == "credentials.py:215 graph_access"
            && marker["message"] == "Task preparation failed")
}

/// Exception text can contain a whole prompt, a command or a signed URL.
/// Project known reasons and bounded numeric facts, never copy an unknown tail.
pub fn failure_message(stage: &str, class: &str, message: &str) -> String {
    if class == "InvalidPackage" {
        return package_reason(message)
            .unwrap_or(PRESERVE_FAILURE)
            .to_owned();
    }
    static GITHUB: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:gh api|gh release (?:create|delete-asset|download|edit|upload|view)|GitHub) (?:HTTP [1-5][0-9]{2}|already_exists|release not found|no assets match|operation failed)\b").unwrap()
    });
    static STATUS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)\bHTTP ([1-5][0-9]{2})\b").unwrap());
    static JSON: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^Invalid JSON at line [0-9]{1,9} column [0-9]{1,9}$").unwrap()
    });
    if class == "JSONDecodeError" && JSON.is_match(message) {
        return message.to_owned();
    }
    if let Some(m) = GITHUB.find(message) {
        return m.as_str().to_owned();
    }
    for reason in [
        "Workflow changed",
        "A local executor is already running this task",
        "Run directory belongs to an obsolete task revision",
        "Remote result binding is missing",
        "Remote result identity changed",
        "Remote cleanup unconfirmed",
        "Remote run interrupted",
        "Remote Codex timed out",
        "Remote task is already reserved",
        "Remote Codex failed",
        "Unsafe remote root",
        "NyxID exec command contains a blocked pattern",
        "Codex output checksum mismatch",
        "nyxid is missing from the remote login PATH",
        "Remote NyxID state directory is missing",
        "Local Codex interrupted",
        "Missing Codex session id",
        "Packet escapes deliverables/",
        "Invalid CMA result contract",
        "Wrong CMA result identity",
        "Missing research judgment",
        "Missing artifact list",
        "Too many task artifacts",
        "Invalid artifact reference",
        "Invalid artifact identity",
        "Artifacts must belong to this task release",
        "Invalid artifact filename",
        "Invalid artifact checksum",
        "Invalid artifact size",
        "Invalid Agent artifact path or size",
        "Duplicate task artifact name",
        "Short note needs source and PDF",
        "Short-note value assessment needs a valid verdict and concrete reasons",
        "formalization_gaps must be a list",
        "Invalid formalization gap",
        "Local artifact escapes deliverables/",
        "Local artifact size mismatch",
        "Local artifact checksum mismatch",
        "Artifact readback failed",
        "Existing immutable asset differs",
        "GitHub release operation failed",
        "Configure the local reviewer-only key file",
    ] {
        if message.starts_with(reason) {
            return reason.to_owned();
        }
    }
    if let Some(status) = STATUS.captures(message) {
        return format!("HTTP {}", &status[1]);
    }
    match class {
        "TimeoutError" | "TimeoutExpired" => "Operation timed out",
        "FileNotFoundError" => "Required file missing",
        "PermissionError" => "Permission denied",
        "JSONDecodeError" => "Invalid JSON",
        _ => match stage {
            "prepare" => "Task preparation failed",
            "parse" => "Result parsing failed",
            "preserve" => PRESERVE_FAILURE,
            "stage" => "Result signing or staging failed",
            "cleanup" => "Remote cleanup unconfirmed",
            _ => "Remote execution failed",
        },
    }
    .to_owned()
}

pub struct Pool {
    minimum: usize,
    maximum: usize,
    threshold: u8,
    retry_after: BTreeMap<Candidate, u64>,
}

pub struct Step {
    pub start: Vec<String>,
    pub free: Option<u8>,
}

impl Pool {
    pub fn new(minimum: usize, maximum: usize, threshold: u8) -> Option<Self> {
        (minimum > 0 && minimum <= maximum && threshold <= 100).then(|| Self {
            minimum,
            maximum,
            threshold,
            retry_after: BTreeMap::new(),
        })
    }

    pub fn step(
        &mut self,
        now: u64,
        ordered: impl Iterator<Item = Candidate>,
        active: &BTreeSet<String>,
        failed: &[Candidate],
        memory: impl FnOnce() -> Option<u8>,
    ) -> Step {
        // A failed gate or busy external executor must not starve later rows.
        self.retry_after.retain(|_, at| *at > now);
        for id in failed {
            self.retry_after.insert(id.clone(), now.saturating_add(300));
        }
        let mut seen = active.clone();
        let mut candidates = ordered
            .filter(|task| !self.retry_after.contains_key(task) && seen.insert(task.id.clone()))
            .map(|task| task.id)
            .peekable();
        let mut step = Step {
            start: vec![],
            free: None,
        };
        if active.len() >= self.maximum || candidates.peek().is_none() {
            return step;
        }
        step.free = memory().filter(|p| *p <= 100);
        if step.free.is_some_and(|p| p < self.threshold) {
            return step;
        }
        if active.len() < self.minimum {
            step.start
                .extend(candidates.take(self.minimum - active.len()));
        } else if step.free.is_some_and(|p| p > self.threshold) {
            step.start.extend(candidates.take(1));
        }
        step
    }
}

pub fn free_percent(output: &str) -> Option<u8> {
    let mut readings = output.lines().filter_map(|line| {
        line.trim()
            .strip_prefix("System-wide memory free percentage:")
    });
    let value = readings
        .next()?
        .trim()
        .strip_suffix('%')?
        .parse::<u8>()
        .ok()?;
    (value <= 100 && readings.next().is_none()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{object, string};

    #[test]
    fn transient_sign_in_matches_python() {
        let source = include_str!("../../../../managed/credentials.py");
        let definition = format!("TRANSIENT_SIGN_IN = '{TRANSIENT_SIGN_IN}'");
        assert!(source.lines().any(|line| line == definition));
    }

    #[test]
    fn network_cooldown_is_specific_to_graph_preparation() {
        for class in [
            "ConnectionError",
            "ConnectTimeout",
            "ReadTimeout",
            "Timeout",
            "ProtocolError",
            "TimeoutError",
            "ConnectTimeoutError",
            "ReadTimeoutError",
            "NewConnectionError",
            "NameResolutionError",
        ] {
            let mut failure = object([
                ("stage", string("prepare")),
                ("origin", string("credentials.py:234 graph_access")),
                ("exception_class", string(class)),
            ]);
            assert!(credential_unavailable(&failure), "{class}");
            failure["stage"] = string("remote");
            assert!(!credential_unavailable(&failure), "{class}");
            failure["stage"] = string("prepare");
            for origin in ["credentials.py:234 request", "other.py:234 graph_access"] {
                failure["origin"] = string(origin);
                assert!(!credential_unavailable(&failure), "{class}");
            }
        }
    }

    #[test]
    fn msal_codes_are_bounded_ascii_only() {
        assert!(valid_msal_error("_"));
        assert!(valid_msal_error(&"a".repeat(64)));
        for invalid in ["", "a\n", "a0", "A", "a-b", "a b", &"a".repeat(65)] {
            assert!(!valid_msal_error(invalid));
        }
    }

    #[test]
    fn failure_messages_keep_only_operational_facts() {
        let private = "https://fixture:password@example.invalid/?token=ghp_example\n\
                       Bearer synthetic_token\rprivate prompt";
        for (input, expected) in [
            (
                "Local artifact checksum mismatch",
                "Local artifact checksum mismatch",
            ),
            (
                "Invalid CMA result contract: unexpected keys",
                "Invalid CMA result contract",
            ),
            ("gh release upload HTTP 503", "gh release upload HTTP 503"),
            (
                "GitHub release operation failed: (HTTP 429)",
                "GitHub release operation failed",
            ),
            ("provider response (HTTP 429)", "HTTP 429"),
            (
                "Invalid CMA result contract: unexpected HTTP 404 in input",
                "Invalid CMA result contract",
            ),
            ("", "Result validation or artifact preservation failed"),
        ] {
            let message = format!("{input} {private}{}", "a".repeat(4096));
            let reason = failure_message("preserve", "RuntimeError", &message);
            assert_eq!(reason, expected);
            assert!(reason.len() <= 128);
            assert!(!reason.contains(char::is_control));
        }
    }

    #[test]
    fn package_failure_messages_keep_complete_structural_reasons() {
        for reason in [
            "metadata.json: missing fields []; unknown fields ['coverage', 'source_url']",
            "metadata.json: missing fields ['title']; unknown fields []",
            "metadata.json must contain an object",
            "Duplicate JSON key: invented_field",
            "handoff.json: expected exactly one note-pdf artifact; found ['invented-note.pdf']",
            "handoff.json: missing source-archive member invented-source.zip",
            "handoff.json: note-pdf member invented-source.zip must be .pdf",
            "note-v2.json must include metadata and files",
            "note-v2.pdf does not match metadata revision 1",
            "The reviewed note package differs: sha256 mismatch for member invented-note.pdf",
            "Invalid reviewed note manifest",
        ] {
            assert_eq!(
                failure_message("preserve", "InvalidPackage", reason),
                reason
            );
        }
    }

    #[test]
    fn package_failure_messages_reject_private_or_unbounded_text() {
        let long = format!(
            "metadata.json: missing fields []; unknown fields ['{}', '{}', '{}']",
            "a".repeat(39),
            "b".repeat(39),
            "c".repeat(39)
        );
        for reason in [
            "metadata.json: missing fields []; unknown fields ['invented@example.org']",
            "metadata.json: missing fields []; unknown fields ['https://example.org']",
            "metadata.json: missing fields []; unknown fields ['invented private note text']",
            "metadata.json: missing fields []; unknown fields ['x']\n",
            "metadata.json: missing fields []; unknown fields ['x']\u{7f}",
            "metadata.json must contain an object (HTTP 503)",
            "Duplicate JSON key: invented@example.org",
            "handoff.json: missing note-pdf member /invented-note.pdf",
            "handoff.json: missing note-pdf member example.org",
            "Invalid reviewed note manifest\rprivate text",
            "Invalid JSON at line 1 column 1",
            &long,
        ] {
            assert_eq!(
                failure_message("preserve", "InvalidPackage", reason),
                PRESERVE_FAILURE
            );
        }
    }

    #[test]
    fn only_preserve_package_failures_supply_repair_prompts() {
        let reason = "metadata.json: missing fields []; unknown fields ['coverage', 'source_url']";
        let mut marker = object([
            ("stage", string("preserve")),
            ("exception_class", string("InvalidPackage")),
            ("message", string(reason)),
        ]);
        let repair = package_retry_prompt(&marker).unwrap();
        assert_eq!(repair.matches(reason).count(), 1);
        assert!(repair.contains("scripts/short_notes/metadata.example.json"));
        assert!(repair.contains("evidence.md"));
        assert!(repair.contains("reuse existing deliverables"));
        marker["message"] = string("https://example.org/private-note");
        assert!(!package_retry_prompt(&marker).unwrap().contains("https://"));
        marker["stage"] = string("prepare");
        assert!(package_retry_prompt(&marker).is_none());
        marker["stage"] = string("preserve");
        marker["exception_class"] = string("ValueError");
        assert!(package_retry_prompt(&marker).is_none());
    }

    #[test]
    fn origin_accepts_only_bounded_source_locations() {
        for valid in [
            "control.py:123 validate_result",
            &format!("{}.py:123456 _{}", "a".repeat(40), "b".repeat(63)),
        ] {
            assert!(valid_origin(valid));
        }
        for invalid in [
            "/private/control.py:1 validate",
            "control.py:1 validate\n",
            "control.py:1 <lambda>",
            "control.py:1 1validate",
            "control.py:1234567 validate",
            "Control.py:1 validate",
            &format!("{}.py:1 validate", "a".repeat(41)),
            &format!("control.py:1 {}", "b".repeat(65)),
        ] {
            assert!(!valid_origin(invalid));
        }
    }

    fn task(id: &str, revision: u64) -> Candidate {
        Candidate {
            id: id.to_owned(),
            revision,
        }
    }

    #[test]
    fn ordered_floor_then_one_per_measurement_with_cap_and_replacement() {
        assert!(Pool::new(0, 2, 35).is_none());
        assert!(Pool::new(2, 1, 35).is_none());
        assert!(Pool::new(1, 1, 101).is_none());
        let mut pool = Pool::new(2, 3, 35).unwrap();
        let list = || {
            ["mail", "mail", "note", "next", "last"]
                .into_iter()
                .map(|id| task(id, 1))
        };
        let mut active = BTreeSet::new();
        let low = pool.step(0, list(), &active, &[], || Some(34));
        assert_eq!(low.free, Some(34));
        assert!(low.start.is_empty());
        let floor = pool.step(0, list(), &active, &[], || None);
        assert_eq!(floor.start, ["mail", "note"]);
        active.extend(floor.start);
        for pressure in [None, Some(34), Some(35), Some(120)] {
            assert!(
                pool.step(1, list(), &active, &[], || pressure)
                    .start
                    .is_empty()
            );
        }
        let extra = pool.step(2, list(), &active, &[], || Some(36));
        assert_eq!(extra.start, ["next"]);
        active.extend(extra.start);
        assert!(
            pool.step(3, list(), &active, &[], || panic!())
                .start
                .is_empty()
        );
        active.remove("note");
        active.remove("mail");
        assert_eq!(
            pool.step(4, list(), &active, &[task("mail", 1)], || Some(35))
                .start,
            ["note"]
        );
        let next_revision = [task("mail", 1), task("mail", 2)].into_iter();
        assert_eq!(
            pool.step(5, next_revision, &active, &[], || None).start,
            ["mail"]
        );
        assert!(
            pool.step(303, list().take(1), &active, &[], || panic!())
                .start
                .is_empty()
        );
        assert_eq!(
            pool.step(304, list(), &active, &[], || Some(80)).start,
            ["mail"]
        );
    }

    #[test]
    fn pressure_is_unambiguous_and_bounded() {
        let prefix = "System-wide memory free percentage: ";
        assert_eq!(
            free_percent(&format!("Pages active: 14\n{prefix}35%\n")),
            Some(35)
        );
        for s in [
            "",
            "unknown",
            "101%",
            "42",
            "36%\nSystem-wide memory free percentage: 12%",
        ] {
            assert_eq!(free_percent(&format!("{prefix}{s}")), None);
        }
    }
}
