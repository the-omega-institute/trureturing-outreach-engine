//! HTTP bytes only. Rust owns authentication, retries and policy. Curl supplies
//! TLS/HTTP; no gh/Python pipeline or implicit retry/auth store is involved.
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub struct Request {
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub timeout: Option<Duration>,
    pub max_response_bytes: Option<u64>,
    pub follow_download_redirects: bool,
}
pub struct Response {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}
impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}
#[derive(Clone, Copy, Debug)]
pub enum Failure {
    Network,
    Timeout,
    TooLarge,
    InvalidRequest,
    InvalidResponse,
}
impl Failure {
    pub(crate) fn retryable_network(self) -> bool {
        // urllib.error.URLError is retried; a socket TimeoutError escapes the
        // Python helper and must not silently gain another attempt here.
        matches!(self, Self::Network)
    }
    pub(crate) fn class(self, proxy: bool) -> &'static str {
        match self {
            Self::Timeout => {
                if proxy {
                    "TimeoutError"
                } else {
                    "TimeoutExpired"
                }
            }
            Self::Network => {
                if proxy {
                    "URLError"
                } else {
                    "RuntimeError"
                }
            }
            Self::TooLarge | Self::InvalidRequest | Self::InvalidResponse => "ValueError",
        }
    }
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Network => {
                "GitHub transport failed; reconcile the original operation before retrying a write"
            }
            Self::Timeout => "GitHub transport deadline reached",
            Self::TooLarge => "GitHub response exceeds the selected byte budget",
            Self::InvalidRequest => "Invalid GitHub HTTP request",
            Self::InvalidResponse => "Invalid GitHub HTTP response",
        }
    }
}
pub trait Transport {
    fn execute(&mut self, request: &Request) -> Result<Response, Failure>;
}
/// Explicit host observation: the transport never reads a process clock.
pub trait Monotonic {
    fn now(&mut self) -> Duration;
}
/// Supply a private scratch directory; body/header files are mode 0600 and
/// removed on every return. Credentials travel solely in curl's stdin config,
/// never argv, environment overrides, filenames, stderr or error messages.
/// This backend requires curl >= 8.4 (streaming --max-filesize enforcement).
pub struct Http<C> {
    scratch: PathBuf,
    clock: C,
    program: PathBuf,
}
impl<C: Monotonic> Http<C> {
    pub fn new(scratch: &Path, clock: C) -> Result<Self, Failure> {
        let metadata = scratch
            .symlink_metadata()
            .map_err(|_| Failure::InvalidRequest)?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(Failure::InvalidRequest);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(Failure::InvalidRequest);
            }
        }
        let version = Command::new("curl")
            .args(["-q", "--version"])
            .env_remove("GH_TOKEN")
            .env_remove("GITHUB_TOKEN")
            .env_remove("CMA_ACCESS_TOKEN")
            .output()
            .map_err(|_| Failure::InvalidRequest)?;
        if !version.status.success() || !supported_curl(&version.stdout) {
            return Err(Failure::InvalidRequest);
        }
        Ok(Self {
            scratch: scratch.into(),
            clock,
            program: "curl".into(),
        })
    }
    fn once(&mut self, request: &Request) -> Result<Response, Failure> {
        super::https_parts(&request.url).map_err(|_| Failure::InvalidRequest)?;
        if !["GET", "POST", "PUT", "PATCH", "DELETE"].contains(&request.method.as_str()) {
            return Err(Failure::InvalidRequest);
        }
        let (header_path, header_file) = Scratch::new(&self.scratch)?;
        drop(header_file);
        let (body_path, mut body_file) = Scratch::new(&self.scratch)?;
        body_file
            .write_all(&request.body)
            .map_err(|_| Failure::InvalidRequest)?;
        drop(body_file);
        let mut config = format!(
            "url = {}\nrequest = {}\n",
            quoted(&request.url)?,
            quoted(&request.method)?
        );
        for (key, value) in &request.headers {
            if !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                return Err(Failure::InvalidRequest);
            }
            config.push_str(&format!(
                "header = {}\n",
                quoted(&format!("{key}: {value}"))?
            ));
        }
        let mut command = Command::new(&self.program);
        // Curl has no reason to inherit the coordinator's provider secrets.
        for key in [
            "GH_TOKEN",
            "GITHUB_TOKEN",
            "CMA_ACCESS_TOKEN",
            "OUTREACH_DATA_TOKEN",
            "OUTREACH_GRAPH_ACCESS_TOKEN",
            "MATHESIS_ACCESS_TOKEN",
            "OUTREACH_REVIEW_KEY",
            "OUTREACH_NYX_SESSION",
            "OUTREACH_GRAPH_CACHE",
            "OUTREACH_NOTE_REQUEST",
            "ZENODO_TOKEN",
            "PAGES_TOKEN",
        ] {
            command.env_remove(key);
        }
        command
            .args([
                "-q",
                "--config",
                "-",
                "--silent",
                "--globoff",
                "--path-as-is",
                "--proto",
                "=https",
                "--retry",
                "0",
                "--dump-header",
            ])
            .arg(&header_path.0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(timeout) = request.timeout {
            if timeout.is_zero() {
                return Err(Failure::Timeout);
            }
            command
                .arg("--max-time")
                .arg(timeout.as_secs_f64().to_string());
        }
        if let Some(limit) = request.max_response_bytes {
            // Error bodies need their own allowance so a small binary request
            // receiving a 5xx still reaches the adapter's retry classifier.
            command
                .arg("--max-filesize")
                .arg(limit.max(64 * 1024).to_string());
        }
        if !request.body.is_empty() || ["POST", "PUT", "PATCH"].contains(&request.method.as_str()) {
            command.arg("--data-binary").arg(format!(
                "@{}",
                body_path.0.to_str().ok_or(Failure::InvalidRequest)?
            ));
        }
        let mut child = command.spawn().map_err(|_| Failure::Network)?;
        let written = child
            .stdin
            .take()
            .ok_or(Failure::InvalidRequest)
            .and_then(|mut input| {
                input
                    .write_all(config.as_bytes())
                    .map_err(|_| Failure::Network)
            });
        if written.is_err() {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Failure::Network);
        }
        let output = child.wait_with_output().map_err(|_| Failure::Network)?;
        if !output.status.success() {
            return Err(match output.status.code() {
                Some(28) => Failure::Timeout,
                Some(63) => Failure::TooLarge,
                _ => Failure::Network,
            });
        }
        let headers = std::fs::read(&header_path.0).map_err(|_| Failure::InvalidResponse)?;
        let (status, headers) = parse_headers(&headers)?;
        if (200..300).contains(&status)
            && request
                .max_response_bytes
                .is_some_and(|n| output.stdout.len() as u64 > n)
        {
            return Err(Failure::TooLarge);
        }
        Ok(Response {
            status,
            headers,
            body: output.stdout,
        })
    }
}
impl<C: Monotonic> Transport for Http<C> {
    fn execute(&mut self, request: &Request) -> Result<Response, Failure> {
        let started = self.clock.now();
        let timeout = request.timeout;
        let mut redirected;
        let mut current = request;
        for _ in 0..=5 {
            if let Some(limit) = timeout {
                let elapsed = self
                    .clock
                    .now()
                    .checked_sub(started)
                    .ok_or(Failure::Timeout)?;
                let remaining = limit
                    .checked_sub(elapsed)
                    .filter(|d| !d.is_zero())
                    .ok_or(Failure::Timeout)?;
                // Every redirect shares the original request's total deadline.
                let bounded = Request {
                    method: current.method.clone(),
                    url: current.url.clone(),
                    headers: current.headers.clone(),
                    body: current.body.clone(),
                    timeout: Some(remaining),
                    max_response_bytes: current.max_response_bytes,
                    follow_download_redirects: current.follow_download_redirects,
                };
                let response = self.once(&bounded)?;
                if [301, 302, 303, 307, 308].contains(&response.status)
                    && current.follow_download_redirects
                {
                    redirected = download_redirect(
                        current,
                        response
                            .header("location")
                            .ok_or(Failure::InvalidResponse)?,
                    )?;
                    current = &redirected;
                    continue;
                }
                return Ok(response);
            }
            let response = self.once(current)?;
            if [301, 302, 303, 307, 308].contains(&response.status)
                && current.follow_download_redirects
            {
                let location = response
                    .header("location")
                    .ok_or(Failure::InvalidResponse)?;
                redirected = download_redirect(current, location)?;
                current = &redirected;
            } else {
                return Ok(response);
            }
        }
        Err(Failure::InvalidResponse)
    }
}
fn supported_curl(bytes: &[u8]) -> bool {
    let version = std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.split_whitespace().nth(1));
    let parts: Vec<_> = version
        .unwrap_or("")
        .split('.')
        .filter_map(|p| p.parse::<u32>().ok())
        .collect();
    parts.len() >= 2 && (parts[0], parts[1]) >= (8, 4)
}
fn quoted(value: &str) -> Result<String, Failure> {
    if value.chars().any(|c| c.is_control()) {
        return Err(Failure::InvalidRequest);
    }
    Ok(format!(
        "\"{}\"",
        value.replace('\\', "\\\\").replace('"', "\\\"")
    ))
}
static SEQUENCE: AtomicU64 = AtomicU64::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new(root: &Path) -> Result<(Self, File), Failure> {
        loop {
            let path = root.join(format!(
                "github-{}-{}",
                std::process::id(),
                SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ));
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            match options.open(&path) {
                Ok(file) => return Ok((Self(path), file)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => return Err(Failure::InvalidRequest),
            }
        }
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
fn parse_headers(bytes: &[u8]) -> Result<(u16, BTreeMap<String, String>), Failure> {
    let text = std::str::from_utf8(bytes).map_err(|_| Failure::InvalidResponse)?;
    let mut status = None;
    let mut headers = BTreeMap::new();
    // Includes proxy CONNECT / informational blocks. The final block is the
    // provider response; never use a preceding 200 as the receipt.
    for line in text.lines() {
        if line.starts_with("HTTP/") {
            status = line
                .split_whitespace()
                .nth(1)
                .and_then(|n| n.parse::<u16>().ok());
            headers.clear();
        } else if let Some((key, value)) = line.split_once(':') {
            let key = key.to_ascii_lowercase();
            let value = value.trim().to_owned();
            headers
                .entry(key)
                .and_modify(|old: &mut String| {
                    old.push_str(", ");
                    old.push_str(&value);
                })
                .or_insert(value);
        }
    }
    Ok((status.ok_or(Failure::InvalidResponse)?, headers))
}
/// Strip authorization permanently on a cross-origin signed download redirect.
/// Writes and NyxID requests never enter this path.
pub fn download_redirect(request: &Request, location: &str) -> Result<Request, Failure> {
    let (source, _) = super::https_parts(&request.url).map_err(|_| Failure::InvalidRequest)?;
    let url = if location.starts_with('/') && !location.starts_with("//") {
        format!("https://{source}{location}")
    } else {
        location.into()
    };
    let (target, _) = super::https_parts(&url).map_err(|_| Failure::InvalidResponse)?;
    if request.method != "GET" || !request.follow_download_redirects {
        return Err(Failure::InvalidResponse);
    }
    let mut headers = request.headers.clone();
    if !source.eq_ignore_ascii_case(target) {
        headers.retain(|key, _| {
            !["authorization", "cookie", "proxy-authorization"]
                .iter()
                .any(|v| key.eq_ignore_ascii_case(v))
        });
    }
    Ok(Request {
        method: request.method.clone(),
        url,
        headers,
        body: Vec::new(),
        timeout: request.timeout,
        max_response_bytes: request.max_response_bytes,
        follow_download_redirects: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn final_header_block_and_repeated_links_are_parsed_without_connect_receipt() {
        let (status, headers) = parse_headers(b"HTTP/1.1 200 Connection established\r\n\r\nHTTP/2 103 Early Hints\r\nlink: ignored\r\n\r\nHTTP/2 429\r\nRetry-After: 60\r\nLink: <https://api.github.com/a?page=2>; rel=\"next\"\r\nLink: <https://api.github.com/a?page=3>; rel=\"last\"\r\n\r\n").unwrap();
        assert_eq!(status, 429);
        assert_eq!(headers["retry-after"], "60");
        assert!(headers["link"].contains("next\", <https://api.github.com/a?page=3>"));
        assert!(!headers["link"].contains("ignored"));
    }
    #[test]
    fn curl_config_quotes_and_version_gate_are_checked_offline() {
        assert_eq!(
            quoted("https://example.invalid/\"quoted\"").unwrap(),
            "\"https://example.invalid/\\\"quoted\\\"\""
        );
        for input in ["header\ninjection", "header\rvalue", "nul\0"] {
            assert!(quoted(input).is_err());
        }
        assert!(supported_curl(b"curl 8.4.0 tls"));
        assert!(supported_curl(b"curl 9.0.0 tls"));
        assert!(!supported_curl(b"curl 8.3.9 tls"));
        assert!(!supported_curl(b"invalid"));
    }
    #[test]
    fn scratch_files_are_private_exclusive_and_removed_on_drop() {
        let root = std::env::temp_dir();
        let (scratch, file) = Scratch::new(&root).unwrap();
        let path = scratch.0.clone();
        assert!(path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        }
        drop(file);
        drop(scratch);
        assert!(!path.exists());
    }
    #[cfg(unix)]
    #[test]
    fn real_process_boundary_uses_stdin_and_strips_redirect_credentials_without_network() {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        struct Directory(PathBuf);
        impl Drop for Directory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        struct Clock;
        impl Monotonic for Clock {
            fn now(&mut self) -> Duration {
                Duration::ZERO
            }
        }
        let root = Directory(std::env::temp_dir().join(format!(
            "github-transport-test-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        )));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root.0)
            .unwrap();
        let program = root.0.join("curl-fake");
        std::fs::write(&program, r##"#!/bin/sh
set -eu
root=${0%/*}
if test -f "$root/config-one"; then capture="$root/config-two"; else capture="$root/config-one"; fi
cat > "$capture"
for arg in "$@"; do
  case "$arg" in *synthetic-credential*|*https://*) exit 90;; esac
done
while test "$#" -gt 0; do
  case "$1" in --dump-header) shift; headers=$1;; esac
  shift
done
if test "$capture" = "$root/config-one"; then
  printf 'HTTP/2 302\r\nLocation: https://release-assets.githubusercontent.com/bytes\r\n\r\n' > "$headers"
else
  printf 'HTTP/2 200\r\nContent-Length: 3\r\n\r\n' > "$headers"
  printf abc
fi
"##).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut http = Http {
            scratch: root.0.clone(),
            clock: Clock,
            program,
        };
        let request = Request {
            method: "GET".into(),
            url: "https://api.github.com/repos/o/r/releases/assets/7".into(),
            headers: BTreeMap::from([(
                "Authorization".into(),
                "token synthetic-credential".into(),
            )]),
            body: vec![],
            timeout: Some(Duration::from_secs(30)),
            max_response_bytes: Some(3),
            follow_download_redirects: true,
        };
        let response = http.execute(&request).unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"abc");
        let one = std::fs::read_to_string(root.0.join("config-one")).unwrap();
        let two = std::fs::read_to_string(root.0.join("config-two")).unwrap();
        assert!(one.contains("token synthetic-credential"));
        assert!(!two.contains("synthetic-credential"));
        assert_eq!(
            std::fs::read_dir(&root.0).unwrap().count(),
            3,
            "all transient body/header files removed"
        );
    }
}
