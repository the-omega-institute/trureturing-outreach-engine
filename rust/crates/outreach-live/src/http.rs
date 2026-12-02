//! HTTP transport policy is supplied with each request; there are no retries.
//! curl is only a byte transport. Rust owns endpoints, encodings and receipts.
use crate::{check, error, io_error, local::Scratch};
use outreach_canon::{Value, decode_input};
use outreach_core::{
    mathesis_delivery::{StageError, StageResult},
    object, string,
};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::PathBuf,
    process::{Command, Stdio},
    sync::mpsc,
    time::Duration,
};

// Deliberately no Debug: requests may contain credentials and scientific files.
pub struct Request {
    pub url: String,
    pub method: &'static str,
    pub headers: BTreeMap<String, String>,
    pub body: Option<Vec<u8>>,
    pub timeout_seconds: u64,
    pub follow_redirects: bool,
    pub read_limit: Option<usize>,
}
pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
}
pub trait Transport {
    fn send(&mut self, request: Request) -> StageResult<Response>;
}

pub struct Curl {
    pub temporary_root: PathBuf,
}
impl Transport for Curl {
    fn send(&mut self, request: Request) -> StageResult<Response> {
        check(
            request.url.starts_with("https://") && !request.url.contains(['\r', '\n', '\0']),
            "GateError",
            "Use a verified HTTPS endpoint",
        )?;
        let scratch = Scratch::new(&self.temporary_root)?;
        let headers = scratch.path().join("headers");
        let mut command = Command::new("curl");
        // --disable is first: never inherit ~/.curlrc redirects/retries/logging.
        command
            .args([
                "--disable",
                "--silent",
                "--globoff",
                "--http1.1",
                "--path-as-is",
                "--proto",
                "=https",
                "--proto-redir",
                "=https",
                "--retry",
                "0",
                "--connect-timeout",
            ])
            .arg(request.timeout_seconds.to_string())
            .args(["--request", request.method, "--dump-header"])
            .arg(&headers)
            .args(["--config", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if request.follow_redirects {
            command.arg("--location");
        }
        if let Some(body) = &request.body {
            command
                .arg("--data-binary")
                .arg(format!("@{}", scratch.write("body", body)?.display()));
        }
        // Pass sensitive headers through stdin, never argv or temporary files.
        fn quoted(value: &str) -> String {
            value.replace('\\', "\\\\").replace('"', "\\\"")
        }
        let mut config = format!("url = \"{}\"\n", quoted(&request.url));
        // urllib does not advertise curl's */* Accept header.
        config.push_str("header = \"Accept:\"\nheader = \"Expect:\"\nheader = \"Accept-Encoding: identity\"\nheader = \"Connection: close\"\n");
        if request.body.is_none() && matches!(request.method, "POST" | "PUT" | "PATCH") {
            config.push_str("header = \"Content-Length: 0\"\n");
        }
        for (name, value) in &request.headers {
            check(
                !name.contains(['\r', '\n', '\0']) && !value.contains(['\r', '\n', '\0']),
                "GateError",
                "Invalid HTTP header",
            )?;
            config.push_str(&format!(
                "header = \"{}: {}\"\n",
                quoted(name),
                quoted(value)
            ));
        }
        let mut child = command.spawn().map_err(io_error)?;
        let written = child
            .stdin
            .take()
            .ok_or_else(|| error("OSError", "Missing transport input"))?
            .write_all(config.as_bytes());
        if let Err(e) = written {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io_error(e));
        }
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| error("OSError", "Missing transport output"))?;
        // urllib's timeout is a socket inactivity timeout, not a total request
        // deadline. Reset the wait after each unbuffered transport read.
        let mut body = Vec::new();
        let result = std::thread::scope(|scope| {
            let (sender, receiver) = mpsc::sync_channel(1);
            scope.spawn(move || {
                let mut stdout = stdout;
                loop {
                    let mut buffer = vec![0; 16 * 1024];
                    let result = stdout.read(&mut buffer).map(|n| {
                        buffer.truncate(n);
                        buffer
                    });
                    let done =
                        result.as_ref().is_err() || result.as_ref().is_ok_and(|b| b.is_empty());
                    if sender.send(result).is_err() || done {
                        break;
                    }
                }
            });
            let result = loop {
                match receiver.recv_timeout(Duration::from_secs(request.timeout_seconds)) {
                    Ok(Ok(buffer)) if buffer.is_empty() => break Ok(()),
                    Ok(Ok(buffer)) => {
                        let take = request
                            .read_limit
                            .map_or(buffer.len(), |n| (n + 1 - body.len()).min(buffer.len()));
                        body.extend_from_slice(&buffer[..take]);
                        if request.read_limit.is_some_and(|n| body.len() > n) {
                            break Ok(());
                        }
                    }
                    Ok(Err(e)) => break Err(io_error(e)),
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        break Err(error("TimeoutError", "HTTP transport failed"));
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        break Err(error("URLError", "HTTP transport failed"));
                    }
                }
            };
            drop(receiver);
            if result.is_err() || request.read_limit.is_some_and(|n| body.len() > n) {
                let _ = child.kill();
            }
            result
        });
        let status = child.wait().map_err(io_error)?;
        result?;
        if !status.success() && request.read_limit.is_none_or(|n| body.len() <= n) {
            return Err(error(
                if status.code() == Some(28) {
                    "TimeoutError"
                } else {
                    "URLError"
                },
                "HTTP transport failed",
            ));
        }
        let raw = std::fs::read_to_string(headers).map_err(io_error)?;
        let code = raw
            .lines()
            .filter(|line| line.starts_with("HTTP/"))
            .filter_map(|line| line.split_whitespace().nth(1)?.parse().ok())
            .next_back()
            .ok_or_else(|| error("URLError", "Missing HTTP response status"))?;
        Ok(Response { status: code, body })
    }
}

pub(crate) fn success(response: Response, secret: Option<&str>) -> StageResult<Vec<u8>> {
    if (200..300).contains(&response.status) {
        return Ok(response.body);
    }
    let mut summary = object([
        ("type", string("HTTPError")),
        ("http_status", Value::from(response.status)),
    ]);
    // managed/mathesis_delivery.py:160–179: only bounded problem code/title.
    if let Ok(problem) = decode_input(&response.body[..response.body.len().min(16384)]) {
        for key in ["code", "title"] {
            if let Some(value) = problem[key].as_str() {
                let value = redact(value, secret);
                summary[key] = string(
                    value
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ")
                        .chars()
                        .take(160)
                        .collect::<String>(),
                );
            }
        }
    }
    Err(StageError { summary })
}
fn redact(value: &str, token: Option<&str>) -> String {
    let mut value = value.to_owned();
    if let Some(token) = token {
        let hex = token
            .bytes()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let variants = [
            token.to_owned(),
            quote(token, false),
            quote(token, true),
            canonical_string(token),
            crate::mathesis::base64(token.as_bytes()),
            hex.to_uppercase(),
            hex,
        ];
        for variant in variants {
            if !variant.is_empty() {
                value = value.replace(&variant, "[REDACTED]");
            }
        }
    }
    for pattern in [
        r#"(?i)\b(bearer|basic)\s+[^\s\"'<>]+"#,
        r#"(?i)(access_token|token|api_key|password)=[^&\s\"']+"#,
    ] {
        if let Ok(regex) = regex::Regex::new(pattern) {
            value = regex.replace_all(&value, "[REDACTED]").into_owned();
        }
    }
    value
}
fn canonical_string(value: &str) -> String {
    outreach_canon::canonical(&Value::String(value.into()))
        .unwrap_or_default()
        .trim_matches('"')
        .to_owned()
}
pub(crate) fn json(raw: &[u8]) -> StageResult<Value> {
    decode_input(raw).map_err(|_| error("JSONDecodeError", "Invalid provider JSON response"))
}
pub(crate) fn quote(value: &str, plus: bool) -> String {
    let mut result = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            result.push(byte as char);
        } else if byte == b' ' && plus {
            result.push('+');
        } else {
            result.push_str(&format!("%{byte:02X}"));
        }
    }
    result
}
