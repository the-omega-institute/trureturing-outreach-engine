use outreach_canon::{SerializeOptions, Value, canonical, dumps};
use outreach_core::{array, casefold, mathesis_delivery::StageError, object, s};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProblemKind {
    FileCapacity,
    FileDeferred,
    FileRuntimeNotReady,
    Gone,
    Refused,
    Transport,
    Deadline,
    Invalid,
    AdmissionUnknown,
    WriteUncertain,
}

/// Provider bodies are private observations, never suitable for public logging.
/// Display/Debug deliberately expose only the classification and HTTP status.
pub struct Error {
    pub status: Option<u16>,
    pub body: Value,
    pub kind: ProblemKind,
    /// False for validation, credential, deadline and local setup failures.
    /// Transports must clear this when they know no request could be sent.
    pub request_may_have_been_sent: bool,
}
pub type Result<T> = std::result::Result<T, Error>;
impl Error {
    pub(crate) fn invalid(reason: &str) -> Self {
        Self {
            status: None,
            body: object([("detail", reason.into())]),
            kind: ProblemKind::Invalid,
            request_may_have_been_sent: false,
        }
    }
    pub(crate) fn deadline() -> Self {
        Self {
            status: None,
            body: Value::Null,
            kind: ProblemKind::Deadline,
            request_may_have_been_sent: false,
        }
    }
    pub(crate) fn sanitized(mut self, token: Option<&str>) -> Self {
        scrub(&mut self.body, token);
        self
    }
    pub(crate) fn transport() -> Self {
        Self {
            status: None,
            body: Value::Null,
            kind: ProblemKind::Transport,
            request_may_have_been_sent: true,
        }
    }
    pub(crate) fn admission_unknown() -> Self {
        Self {
            status: None,
            body: Value::Null,
            kind: ProblemKind::AdmissionUnknown,
            request_may_have_been_sent: true,
        }
    }
    pub(crate) fn refused(status: u16, body: Value) -> Self {
        let text = casefold(&canonical(&body).unwrap_or_default());
        let gone = status == 410
            || (status != 404 && gone_marker(&text, false))
            || (status == 404 && gone_marker(&problem_text(&body), true));
        let kind = if gone {
            ProblemKind::Gone
        } else if text.contains("file_runtime_not_ready") {
            ProblemKind::FileRuntimeNotReady
        } else if text.contains("file_capacity") {
            ProblemKind::FileCapacity
        } else {
            ProblemKind::Refused
        };
        Self {
            status: Some(status),
            body,
            kind,
            request_may_have_been_sent: true,
        }
    }
    pub(crate) fn before_send(mut self) -> Self {
        self.request_may_have_been_sent = false;
        self
    }
    pub(crate) fn after_send(mut self) -> Self {
        self.request_may_have_been_sent = true;
        self
    }
    pub(crate) fn uncertain_write(&self) -> bool {
        self.request_may_have_been_sent
            && (self.status.is_none() || matches!(self.status, Some(502 | 504)))
    }
    pub(crate) fn for_method(mut self, method: &str) -> Self {
        // Gateway failures cannot establish whether a write reached CMA, even
        // if the gateway body contains a provider-looking gone marker.
        if method != "GET" && matches!(self.status, Some(502 | 504)) {
            self.kind = ProblemKind::WriteUncertain;
        }
        self
    }
    pub(crate) fn observation(&self, action: &str) -> Value {
        object([
            ("action", action.into()),
            (
                "status",
                self.status.map(Value::from).unwrap_or(Value::Null),
            ),
            (
                "error",
                dumps(
                    &self.body,
                    SerializeOptions {
                        ensure_ascii: false,
                        sort_keys: true,
                        ..Default::default()
                    },
                )
                .unwrap_or_default()
                .chars()
                .take(500)
                .collect::<String>()
                .into(),
            ),
        ])
    }
}
fn problem_text(v: &Value) -> String {
    match v {
        Value::Object(o) => o
            .iter()
            .filter(|(k, _)| !["status", "http_status"].contains(&k.as_str()))
            .map(|(_, v)| problem_text(v))
            .collect::<Vec<_>>()
            .join(" "),
        Value::Array(_) => array(v)
            .iter()
            .map(problem_text)
            .collect::<Vec<_>>()
            .join(" "),
        _ => casefold(s(v)),
    }
}
fn gone_marker(text: &str, resource: bool) -> bool {
    [
        "agent_not_found",
        "agent not found",
        "agent gone",
        "agent_gone",
        "agent retired",
        "sandbox_not_found",
        "sandbox not found",
        "sandbox_gone",
        "sandbox gone",
        "sandbox_retired",
        "sandbox retired",
    ]
    .iter()
    .any(|m| text.contains(m))
        || (resource && text.contains("resource_not_found"))
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self.kind {
            ProblemKind::FileCapacity | ProblemKind::FileDeferred => "file_capacity",
            ProblemKind::FileRuntimeNotReady => "file_runtime_not_ready",
            ProblemKind::Gone => "gone",
            ProblemKind::Refused => "refused",
            ProblemKind::Transport => "transport",
            ProblemKind::Deadline => "deadline",
            ProblemKind::Invalid => "invalid",
            ProblemKind::AdmissionUnknown => "admission_unknown",
            ProblemKind::WriteUncertain => "write_uncertain",
        };
        write!(f, "CMA {kind} (HTTP {:?})", self.status)
    }
}
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for Error {}
impl From<outreach_canon::Error> for Error {
    fn from(_: outreach_canon::Error) -> Self {
        Self::invalid("Invalid CMA JSON")
    }
}
impl From<Error> for StageError {
    fn from(e: Error) -> Self {
        let kind = match e.kind {
            ProblemKind::Invalid => "ValueError",
            ProblemKind::Transport => "URLError",
            ProblemKind::Deadline => "TimeoutError",
            ProblemKind::FileDeferred => "ArtifactDeferred",
            _ => "CMARequestError",
        };
        Self {
            summary: object([
                ("type", kind.into()),
                (
                    "http_status",
                    e.status.map(Value::from).unwrap_or(Value::Null),
                ),
                ("reason", e.to_string().into()),
                ("body_text", canonical(&e.body).unwrap_or_default().into()),
                (
                    "request_may_have_been_sent",
                    e.request_may_have_been_sent.into(),
                ),
                ("body", e.body),
            ]),
        }
    }
}

fn scrub(value: &mut Value, token: Option<&str>) {
    use base64::{Engine, engine::general_purpose::STANDARD};
    match value {
        Value::Object(o) => {
            for (k, v) in o {
                if [
                    "authorization",
                    "access_token",
                    "refresh_token",
                    "token",
                    "password",
                    "secret",
                    "cookie",
                ]
                .contains(&k.to_ascii_lowercase().as_str())
                {
                    *v = "[redacted]".into();
                } else {
                    scrub(v, token);
                }
            }
        }
        Value::Array(a) => {
            for v in a {
                scrub(v, token);
            }
        }
        Value::String(s) => {
            if let Some(token) = token.filter(|t| !t.is_empty()) {
                for secret in [
                    token.to_owned(),
                    STANDARD.encode(token),
                    crate::client::encode(token),
                    token
                        .bytes()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>(),
                ] {
                    *s = s.replace(&secret, "[redacted]");
                }
            }
        }
        _ => {}
    }
}
