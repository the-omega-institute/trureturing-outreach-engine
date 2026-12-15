//! No redirects, no implicit retries, no replacement operation keys.
use crate::{Error, Result};
use outreach_canon::{Value, parse};
use outreach_core::{object, s};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    process::{Command, Stdio},
    sync::mpsc,
    time::Duration,
};

pub const MAX_JSON_BYTES: u64 = 45 * 1024 * 1024;
const MAX_SSE_BYTES: usize = 1024 * 1024;

pub enum Route {
    Direct {
        base: String,
        token: String,
    },
    Proxy {
        service: String,
        via_service: Option<String>,
    },
}
/// Deliberately has no Debug implementation: direct routes contain a secret.
pub struct Request {
    pub route: Route,
    pub path: String,
    pub method: &'static str,
    pub key: Option<String>,
    pub body: Option<Vec<u8>>,
    pub stream: bool,
    pub timeout: Duration,
}
pub struct Response {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}
pub trait Transport: Sync {
    /// Errors after a request may have been sent retain uncertainty. Failures
    /// known to precede sending must set request_may_have_been_sent to false.
    fn execute(&self, request: Request) -> Result<Response>;
}
/// Wall/monotonic clocks belong to the composing coordinator. Remaining budget
/// is sampled before every I/O and retry, including sequential file reads.
pub trait TimePort: Sync {
    fn monotonic(&self) -> f64;
    fn remaining(&self) -> Option<Duration>;
    /// Starting/retrying a file read may also be bounded by a stage slice.
    /// An already-started I/O uses only `remaining` (the unit deadline).
    fn file_start_remaining(&self) -> Option<Duration> {
        self.remaining()
    }
    fn sleep(&self, delay: Duration);
}
pub struct UnboundedTime;
impl TimePort for UnboundedTime {
    #[allow(clippy::disallowed_methods)]
    fn monotonic(&self) -> f64 {
        static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        ORIGIN
            .get_or_init(std::time::Instant::now)
            .elapsed()
            .as_secs_f64()
    }
    fn remaining(&self) -> Option<Duration> {
        None
    }
    fn sleep(&self, delay: Duration) {
        std::thread::sleep(delay);
    }
}
pub(crate) fn timeout(time: &impl TimePort, default: u64) -> Result<Duration> {
    let d = time.remaining().map_or(Duration::from_secs(default), |d| {
        d.min(Duration::from_secs(default))
    });
    if d.is_zero() {
        Err(Error::deadline())
    } else {
        Ok(d)
    }
}

/// Credential lookup is separate from request execution. The default reads only
/// CMA_ACCESS_TOKEN; NyxID retains custody when it is absent.
pub trait Credentials: Sync {
    fn access_token(&self) -> Result<Option<String>>;
}
pub struct EnvironmentCredentials;
impl Credentials for EnvironmentCredentials {
    fn access_token(&self) -> Result<Option<String>> {
        match std::env::var("CMA_ACCESS_TOKEN") {
            Ok(token) => Ok((!token.is_empty()).then_some(token)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(Error::invalid("Invalid CMA credential environment")),
        }
    }
}

/// Rust owns request construction, bounded observation and cleanup. Direct HTTPS
/// uses curl, proxy requests use the documented NyxID CLI. No shell is invoked;
/// bearer tokens enter curl through private stdin, never process arguments.
pub struct LiveTransport;
impl LiveTransport {
    pub fn new() -> Result<Self> {
        Ok(Self)
    }
    fn direct_command(
        r: &Request,
        base: &str,
        token: &str,
    ) -> Result<(Command, String, Option<tempfile::NamedTempFile>)> {
        let mut config = format!(
            "header = {}\n",
            curl_quote(&format!("Authorization: Bearer {token}"))?
        );
        config.push_str("header = \"User-Agent: trureturing-outreach/managed\"\n");
        config.push_str(&format!(
            "header = {}\n",
            curl_quote(if r.stream {
                "Accept: text/event-stream"
            } else {
                "Accept: application/json"
            })?
        ));
        if let Some(key) = &r.key {
            config.push_str(&format!(
                "header = {}\n",
                curl_quote(&format!("Idempotency-Key: {key}"))?
            ));
        }
        let mut file = None;
        let mut q = Command::new("curl");
        q.args([
            "--disable",
            "--globoff",
            "--silent",
            "--show-error",
            "--no-location",
            "--no-buffer",
            "--http1.1",
            "--suppress-connect-headers",
            "--proto",
            "=https",
            "--proto-redir",
            "=https",
            "--max-redirs",
            "0",
            "--max-time",
            &r.timeout.as_secs_f64().to_string(),
            "--request",
            r.method,
            "--include",
            "--config",
            "-",
        ]);
        if let Some(body) = &r.body {
            let mut f =
                tempfile::NamedTempFile::new().map_err(|_| Error::transport().before_send())?;
            f.write_all(body)
                .map_err(|_| Error::transport().before_send())?;
            q.args([
                "--header",
                "Content-Type: application/json",
                "--data-binary",
            ])
            .arg(format!("@{}", f.path().display()));
            file = Some(f);
        } else if r.method == "POST" {
            config.push_str("header = \"Content-Length: 0\"\n");
        }
        q.arg(format!("{base}{}", r.path));
        Ok((q, config, file))
    }
    fn direct(&self, r: Request, base: &str, token: &str) -> Result<Response> {
        let (mut q, config, file) = Self::direct_command(&r, base, token)?;
        let mut child = q
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| Error::transport().before_send())?;
        let write = child
            .stdin
            .take()
            .ok_or_else(Error::transport)
            .and_then(|mut i| {
                i.write_all(config.as_bytes())
                    .map_err(|_| Error::transport())
            });
        if let Err(e) = write {
            let _ = child.kill();
            let _ = child.wait();
            return Err(e);
        }
        let stdout = child.stdout.take().ok_or_else(Error::transport)?;
        let (tx, rx) = mpsc::sync_channel(1);
        let stream = r.stream;
        let reader = std::thread::spawn(move || {
            let _ = tx.send(read_http(BufReader::new(stdout), stream));
        });
        let result = rx.recv_timeout(r.timeout);
        // An admission observer may close early without cancelling the turn.
        // Nonstream reads reach EOF only once curl exits; retain its exit code.
        if stream || result.is_err() || matches!(&result, Ok(Err(_))) {
            let _ = child.kill();
        }
        let exit = child.wait().map_err(|_| Error::transport());
        let _ = reader.join();
        drop(file);
        let response = result
            .map_err(|_| {
                if stream {
                    Error::admission_unknown()
                } else {
                    Error::transport()
                }
            })?
            .map_err(Error::after_send)?;
        if !stream && !exit?.success() {
            return Err(Error::transport());
        }
        Ok(response)
    }
    fn proxy(&self, r: Request, service: &str, via: Option<&str>) -> Result<Response> {
        let mut q = Command::new("nyxid");
        q.args([
            "proxy",
            "request",
            service,
            r.path.trim_start_matches('/'),
            "--method",
            r.method,
            "--output",
            "json",
        ]);
        if let Some(via) = via {
            q.args(["--via-service", via]);
        }
        if let Some(key) = &r.key {
            q.args(["--header", &format!("Idempotency-Key:{key}")]);
        }
        let mut file = None;
        if let Some(body) = &r.body {
            let mut f =
                tempfile::NamedTempFile::new().map_err(|_| Error::transport().before_send())?;
            f.write_all(body)
                .map_err(|_| Error::transport().before_send())?;
            q.arg("--data")
                .arg(format!("@{}", f.path().display()))
                .args(["--header", "Content-Type:application/json"]);
            file = Some(f);
        } else if r.method == "POST" {
            q.args(["--header", "Content-Length:0"]);
        }
        if r.stream {
            q.arg("--stream");
        }
        let mut child = q
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| Error::transport().before_send())?;
        let stdout = child.stdout.take().ok_or_else(Error::transport)?;
        let (tx, rx) = mpsc::sync_channel(1);
        let stream = r.stream;
        let reader = std::thread::spawn(move || {
            let result = if stream {
                read_admission(BufReader::new(stdout))
                    .and_then(|v| Ok(outreach_canon::canonical(&v)?.into_bytes()))
            } else {
                read_json_bytes(stdout)
            };
            let _ = tx.send(result);
        });
        let result = rx.recv_timeout(r.timeout);
        // Closing the observer never cancels the server-owned response. Always
        // reap our local CLI and reader, including timeout and refusal paths.
        if stream || result.is_err() || matches!(&result, Ok(Err(_))) {
            let _ = child.kill();
        }
        let exit = child.wait().map_err(|_| Error::transport());
        let _ = reader.join();
        drop(file);
        let body = result
            .map_err(|_| {
                if stream {
                    Error::admission_unknown()
                } else {
                    Error::transport()
                }
            })?
            .map_err(Error::after_send)?;
        let status = parse_json(&body)
            .ok()
            .and_then(|v| v["status"].as_u64())
            .filter(|n| *n >= 400)
            .and_then(|n| u16::try_from(n).ok())
            .unwrap_or(200);
        if status < 400 && !stream && !exit?.success() {
            return Err(Error::transport());
        }
        Ok(Response {
            status,
            headers: BTreeMap::new(),
            body,
        })
    }
}
impl Transport for LiveTransport {
    fn execute(&self, r: Request) -> Result<Response> {
        let Request {
            route,
            path,
            method,
            key,
            body,
            stream,
            timeout,
        } = r;
        let request = Request {
            route: Route::Proxy {
                service: String::new(),
                via_service: None,
            },
            path,
            method,
            key,
            body,
            stream,
            timeout,
        };
        match route {
            Route::Direct { base, token } => self.direct(request, &base, &token),
            Route::Proxy {
                service,
                via_service,
            } => self.proxy(request, &service, via_service.as_deref()),
        }
    }
}
fn curl_quote(value: &str) -> Result<String> {
    if value.contains(['\r', '\n', '\0']) {
        return Err(Error::invalid("Invalid CMA header"));
    }
    Ok(format!(
        "\"{}\"",
        value.replace('\\', "\\\\").replace('\"', "\\\"")
    ))
}
fn read_http(mut r: impl BufRead, stream: bool) -> Result<Response> {
    // curl --include supplies HTTP/1.1 headers. Interim responses are consumed;
    // proxy CONNECT headers are suppressed by curl itself.
    let (status, headers) = loop {
        let mut status_line = String::new();
        r.by_ref()
            .take(8193)
            .read_line(&mut status_line)
            .map_err(|_| Error::transport())?;
        if status_line.len() > 8192 || !status_line.starts_with("HTTP/") {
            return Err(Error::transport());
        }
        let status = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|v| v.parse::<u16>().ok())
            .ok_or_else(Error::transport)?;
        let mut headers = BTreeMap::<String, String>::new();
        let mut size = status_line.len();
        loop {
            let mut line = String::new();
            let n = r
                .by_ref()
                .take(65537usize.saturating_sub(size) as u64)
                .read_line(&mut line)
                .map_err(|_| Error::transport())?;
            size += n;
            if n == 0 || size > 65536 {
                return Err(Error::transport());
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((key, value)) = line.split_once(':') {
                headers.insert(key.trim().to_ascii_lowercase(), value.trim().into());
            }
        }
        if !(100..200).contains(&status) {
            break (status, headers);
        }
    };
    let body = if stream && status < 300 {
        if headers
            .get("x-cma-response-id")
            .is_some_and(|v| !v.is_empty())
        {
            vec![]
        } else {
            outreach_canon::canonical(&read_admission(r)?)?.into_bytes()
        }
    } else {
        read_json_bytes(r)?
    };
    Ok(Response {
        status,
        headers,
        body,
    })
}
pub(crate) fn parse_json(raw: &[u8]) -> Result<Value> {
    let text = std::str::from_utf8(raw).map_err(|_| Error::invalid("Invalid CMA UTF-8"))?;
    if text.trim().is_empty() {
        Ok(object([]))
    } else {
        Ok(parse(text)?)
    }
}
fn read_json_bytes(r: impl Read) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    r.take(MAX_JSON_BYTES + 1)
        .read_to_end(&mut body)
        .map_err(|_| Error::transport())?;
    if body.len() as u64 > MAX_JSON_BYTES {
        return Err(Error::invalid("CMA response exceeds JSON size limit"));
    }
    Ok(body)
}
fn read_admission(mut r: impl BufRead) -> Result<Value> {
    let mut captured = Vec::new();
    loop {
        let mut line = Vec::new();
        let n = r
            .by_ref()
            .take((MAX_SSE_BYTES - captured.len() + 1) as u64)
            .read_until(b'\n', &mut line)
            .map_err(|_| Error::admission_unknown())?;
        captured.extend_from_slice(&line);
        if captured.len() > MAX_SSE_BYTES || n == 0 {
            break;
        }
        if let Some(data) = line.strip_prefix(b"data:")
            && let Ok(event) = parse_json(data)
            && event["type"] == "response.created"
            && !s(&event["response"]["id"]).is_empty()
        {
            return Ok(object([
                ("response_id", event["response"]["id"].clone()),
                ("command_id", event["command_id"].clone()),
            ]));
        }
    }
    if let Ok(body) = parse_json(&captured)
        && let Some(status) = body["status"]
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .filter(|n| *n >= 400)
    {
        return Err(Error::refused(status, body));
    }
    Err(Error::admission_unknown())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProblemKind;
    use std::io::Cursor;

    #[test]
    fn admission_reads_only_durable_creation_and_excludes_progress() {
        let raw=b"event: progress\ndata: {bad}\ndata: {\"type\":\"response.output_text.delta\",\"response\":{\"id\":\"wrong\"}}\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_original\"},\"command_id\":\"cmd_original\"}\n";
        let receipt = read_admission(Cursor::new(raw)).unwrap();
        assert_eq!(receipt["response_id"], "resp_original");
        assert_eq!(receipt["command_id"], "cmd_original");
        assert_eq!(
            read_admission(Cursor::new(b"data: [DONE]\n"))
                .unwrap_err()
                .kind,
            ProblemKind::AdmissionUnknown
        );
        let e = read_admission(Cursor::new(br#"{"status":429,"code":"capacity"}"#)).unwrap_err();
        assert_eq!(e.status, Some(429));
        let oversized = vec![b'x'; MAX_SSE_BYTES + 1];
        assert_eq!(
            read_admission(Cursor::new(oversized)).unwrap_err().kind,
            ProblemKind::AdmissionUnknown
        );
    }
    #[test]
    fn direct_http_retains_admission_headers_and_falls_back_to_sse() {
        let raw=b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nX-CMA-Response-ID: resp_original\r\nX-CMA-Command-ID: cmd_original\r\n\r\n";
        let r = read_http(Cursor::new(raw), true).unwrap();
        assert_eq!(r.headers["x-cma-response-id"], "resp_original");
        assert!(r.body.is_empty());
        let raw=b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_original\"}}\n";
        assert_eq!(
            parse_json(&read_http(Cursor::new(raw), true).unwrap().body).unwrap()["response_id"],
            "resp_original"
        );
        let raw=b"HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\n\r\n{\"code\":\"file_capacity\"}";
        let r = read_http(Cursor::new(raw), false).unwrap();
        assert_eq!(r.status, 409);
        assert_eq!(parse_json(&r.body).unwrap()["code"], "file_capacity");
        assert!(read_http(Cursor::new(b"HTTP/1.1 200 OK\r\nTruncated"), false).is_err());
    }
    #[test]
    fn curl_config_escapes_values_and_refuses_header_injection() {
        assert_eq!(
            curl_quote("Bearer \\\"value").unwrap(),
            "\"Bearer \\\\\\\"value\""
        );
        for value in ["bad\rheader", "bad\nheader", "bad\0header"] {
            assert!(curl_quote(value).is_err());
        }
    }
    #[test]
    fn bodyless_post_has_zero_content_length_and_curl_disables_globbing() {
        let r = Request {
            route: Route::Direct {
                base: String::new(),
                token: String::new(),
            },
            path: "/api/v1/sandboxes/sbx_a/pause".into(),
            method: "POST",
            key: Some("original".into()),
            body: None,
            stream: false,
            timeout: Duration::from_secs(30),
        };
        let (command, config, body) =
            LiveTransport::direct_command(&r, "https://cma.example.invalid", "synthetic").unwrap();
        assert!(command.get_args().any(|arg| arg == "--globoff"));
        assert!(config.contains("header = \"Content-Length: 0\"\n"));
        assert!(body.is_none());
        let r = Request { method: "GET", ..r };
        let (_, config, _) =
            LiveTransport::direct_command(&r, "https://cma.example.invalid", "synthetic").unwrap();
        assert!(!config.contains("Content-Length"));
    }
}
