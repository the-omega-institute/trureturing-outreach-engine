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
    pub has_location: bool,
}
pub trait Transport {
    fn send(&mut self, request: Request) -> StageResult<Response>;
}

pub struct Curl {
    pub temporary_root: PathBuf,
}
impl Transport for Curl {
    fn send(&mut self, request: Request) -> StageResult<Response> {
        self.send_with(request, Command::new("curl"))
    }
}
impl Curl {
    fn send_with(&mut self, request: Request, mut command: Command) -> StageResult<Response> {
        check(
            request.url.starts_with("https://") && !request.url.contains(['\r', '\n', '\0']),
            "GateError",
            "Use a verified HTTPS endpoint",
        )?;
        let scratch = Scratch::new(&self.temporary_root)?;
        let headers = scratch.path().join("headers");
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
            .args(["--speed-limit", "1", "--speed-time"])
            .arg(request.timeout_seconds.to_string())
            .args(["--request", request.method, "--dump-header"])
            .arg(&headers)
            .args(["--config", "-"])
            .env_remove("MATHESIS_ACCESS_TOKEN")
            .env_remove("CMA_ACCESS_TOKEN")
            .env_remove("GH_TOKEN")
            // urllib's ProxyHandler does not use an all-schemes proxy.
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if request.follow_redirects {
            command.args(["--location", "--max-redirs", "10"]);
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
        // curl monitors upload and download progress, including the wait for
        // response headers. stdout alone cannot observe those operations; this
        // longer watchdog is only a backstop for a stuck transport process.
        let watchdog = Duration::from_secs(request.timeout_seconds.saturating_mul(10).max(300));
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
                match receiver.recv_timeout(watchdog) {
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
        let mut code = None;
        let mut has_location = false;
        for line in raw.lines() {
            if line.starts_with("HTTP/") {
                code = line.split_whitespace().nth(1).and_then(|n| n.parse().ok());
                has_location = false;
            } else if line
                .split_once(':')
                .is_some_and(|(name, _)| name.eq_ignore_ascii_case("location"))
            {
                has_location = true;
            }
        }
        Ok(Response {
            status: code.ok_or_else(|| error("URLError", "Missing HTTP response status"))?,
            body,
            has_location,
        })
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
                summary[key] = string(crate::compact(&value, 160));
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
        let mut variants = vec![
            token.to_owned(),
            quote(token, false),
            quote(token, true),
            canonical_string(token),
            crate::mathesis::base64(token.as_bytes()),
            hex.to_uppercase(),
            hex,
        ];
        variants.sort_by_key(|v| std::cmp::Reverse(v.len()));
        for variant in variants {
            if !variant.is_empty() {
                value = value.replace(&variant, "[REDACTED]");
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn curl_transport_bounds_progress_and_redirects_without_inheriting_credentials_or_all_proxy() {
        let scratch = Scratch::new(&std::env::temp_dir()).unwrap();
        let script = scratch.write("curl.py", br#"import os,sys,time
from pathlib import Path
args=sys.argv[1:]
assert args[0]=='--disable'
assert args[args.index('--speed-limit')+1]=='1'
assert args[args.index('--speed-time')+1]=='1'
assert args[args.index('--connect-timeout')+1]=='1'
assert '--max-time' not in args
assert args[args.index('--max-redirs')+1]=='10'
assert '--location' in args
assert all(k not in os.environ for k in ('MATHESIS_ACCESS_TOKEN','CMA_ACCESS_TOKEN','GH_TOKEN','ALL_PROXY','all_proxy'))
assert 'Authorization: Bearer synthetic-header' in sys.stdin.read()
body=Path(args[args.index('--data-binary')+1][1:]).read_bytes()
assert body==b'upload'
# Upload and server processing can progress without any response stdout.
time.sleep(1.2)
Path(args[args.index('--dump-header')+1]).write_text('HTTP/1.1 200 Connection established\r\nLocation: proxy-only\r\n\r\nHTTP/1.1 302 Found\r\nLocation: /next\r\n\r\nHTTP/1.1 200 OK\r\n\r\n')
sys.stdout.buffer.write(b'checked')
"#).unwrap();
        let mut command = Command::new("python3.12");
        command.arg("-P").arg(script);
        for key in [
            "MATHESIS_ACCESS_TOKEN",
            "CMA_ACCESS_TOKEN",
            "GH_TOKEN",
            "ALL_PROXY",
            "all_proxy",
        ] {
            command.env(key, "synthetic-unused-secret");
        }
        let response = Curl {
            temporary_root: std::env::temp_dir(),
        }
        .send_with(
            Request {
                url: "https://example.invalid".into(),
                method: "POST",
                headers: BTreeMap::from([(
                    "Authorization".into(),
                    "Bearer synthetic-header".into(),
                )]),
                body: Some(b"upload".to_vec()),
                timeout_seconds: 1,
                follow_redirects: true,
                read_limit: None,
            },
            command,
        )
        .unwrap();
        assert_eq!(response.status, 200);
        assert!(!response.has_location);
        assert_eq!(response.body, b"checked");
    }
}
