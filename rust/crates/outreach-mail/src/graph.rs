use crate::*;
use std::collections::BTreeMap;
use std::{ffi::OsString, path::PathBuf};
pub const BASE: &str = "https://graph.microsoft.com/v1.0";
#[cfg(test)]
mod live_tests;

/// Secrets deliberately have no Debug/Serialize implementation. Runtime custody
/// exports OUTREACH_GRAPH_ACCESS_TOKEN (managed/mailbox.py:1166-1174).
pub trait Credentials {
    fn access_token(&mut self) -> StageResult<String>;
}
pub struct EnvironmentCredentials;
impl Credentials for EnvironmentCredentials {
    fn access_token(&mut self) -> StageResult<String> {
        std::env::var("OUTREACH_GRAPH_ACCESS_TOKEN")
            .ok()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| error("GateError", "A live Graph access token is not configured"))
    }
}
/// Both clock and retry waits are explicit. The production composition supplies
/// its clock; neither adapter nor pure core discovers wall time.
pub trait Runtime {
    fn now(&mut self) -> f64;
    fn sleep(&mut self, seconds: u64);
    fn random_byte(&mut self) -> StageResult<u8>;
    fn before_next_page(&mut self) -> bool {
        true
    }
}
pub struct HttpRequest {
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: Option<Vec<u8>>,
    pub timeout_seconds: u64,
}
pub struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportError {
    Timeout,
    Connection,
    Redirect,
}
pub trait HttpTransport {
    fn execute(&mut self, request: HttpRequest) -> Result<HttpResponse, TransportError>;
}
/// No redirects, including session URLs; errors never retain URLs or credentials.
pub struct LiveTransport {
    curl: PathBuf,
    environment: BTreeMap<OsString, OsString>,
}
impl LiveTransport {
    pub fn new() -> StageResult<Self> {
        let curl = std::env::var_os("PATH")
            .into_iter()
            .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
            .map(|directory| directory.join("curl"))
            .find(|path| {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    path.metadata()
                        .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
                }
                #[cfg(not(unix))]
                {
                    path.is_file()
                }
            })
            .and_then(|path| path.canonicalize().ok())
            .ok_or_else(|| error("OSError", "curl executable was not found"))?;
        Ok(Self {
            curl,
            environment: proxy_ca_environment(std::env::vars_os()),
        })
    }
}
fn proxy_ca_environment(
    variables: impl Iterator<Item = (OsString, OsString)>,
) -> BTreeMap<OsString, OsString> {
    const ALLOWED: &[&str] = &[
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "CURL_CA_BUNDLE",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
    ];
    variables
        .filter(|(key, _)| key.to_str().is_some_and(|k| ALLOWED.contains(&k)))
        .collect()
}
impl HttpTransport for LiveTransport {
    fn execute(&mut self, request: HttpRequest) -> Result<HttpResponse, TransportError> {
        use std::io::Write;
        use std::process::{Command, Stdio};
        let escape = |value: &str| value.replace('\\', "\\\\").replace('"', "\\\"");
        if request.url.contains(['\r', '\n', '\0'])
            || request
                .headers
                .iter()
                .any(|(k, v)| k.contains(['\r', '\n', '\0']) || v.contains(['\r', '\n', '\0']))
        {
            return Err(TransportError::Connection);
        }
        let mut config = format!("url = \"{}\"\n", escape(&request.url));
        for (k, v) in request.headers {
            config.push_str(&format!("header = \"{}: {}\"\n", escape(&k), escape(&v)));
        }
        if request.body.is_some() {
            config.push_str("data-binary = \"@-\"\n");
        }
        // stdin carries arbitrary binary bodies. curl's separate config input
        // keeps the URL/bearer out of argv; only that config touches disk.
        let config = crate::storage::PrivateFile::new(config.as_bytes())
            .map_err(|_| TransportError::Connection)?;
        let mut child = Command::new(&self.curl)
            .env_clear()
            .envs(&self.environment)
            .args([
                "--disable",
                "--silent",
                "--globoff",
                "--show-error",
                "--include",
                "--suppress-connect-headers",
                "--http1.1",
                "--proto",
                "=https",
                "--connect-timeout",
                &request.timeout_seconds.to_string(),
                "--speed-limit",
                "1",
                "--speed-time",
                &request.timeout_seconds.to_string(),
                "--max-time",
                &request
                    .timeout_seconds
                    .saturating_mul(60)
                    .max(3600)
                    .to_string(),
                "--request",
                &request.method,
                "--config",
            ])
            .arg(&config.path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| TransportError::Connection)?;
        let mut stdin = child.stdin.take().expect("piped curl stdin");
        // Drain stdout while writing so early responses cannot fill the pipe.
        let writer =
            std::thread::spawn(move || request.body.map_or(Ok(()), |body| stdin.write_all(&body)));
        let output = child
            .wait_with_output()
            .map_err(|_| TransportError::Connection);
        let write = writer.join();
        let output = output?;
        if output.status.code() == Some(28) {
            return Err(TransportError::Timeout);
        }
        if !output.status.success() || !matches!(write, Ok(Ok(()))) {
            return Err(TransportError::Connection);
        }
        parse_response(&output.stdout)
    }
}
fn parse_response(mut raw: &[u8]) -> Result<HttpResponse, TransportError> {
    loop {
        let split = raw
            .windows(4)
            .position(|v| v == b"\r\n\r\n")
            .ok_or(TransportError::Connection)?;
        let header = std::str::from_utf8(&raw[..split]).map_err(|_| TransportError::Connection)?;
        let mut lines = header.split("\r\n");
        let status = lines
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or(TransportError::Connection)?;
        raw = &raw[split + 4..];
        if (100..200).contains(&status) {
            continue;
        }
        if (300..400).contains(&status) {
            return Err(TransportError::Redirect);
        }
        let headers = lines
            .filter_map(|l| {
                l.split_once(':')
                    .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_owned()))
            })
            .collect();
        return Ok(HttpResponse {
            status,
            headers,
            body: raw.to_vec(),
        });
    }
}
pub struct Graph<T, C, R> {
    pub(crate) transport: T,
    credentials: C,
    token: Option<String>,
    pub(crate) runtime: R,
}
impl<T: HttpTransport, C: Credentials, R: Runtime> Graph<T, C, R> {
    pub fn new(transport: T, credentials: C, runtime: R) -> Self {
        Self {
            transport,
            credentials,
            token: None,
            runtime,
        }
    }
    pub fn into_parts(self) -> (T, C, R) {
        (self.transport, self.credentials, self.runtime)
    }
    pub(crate) fn request(
        &mut self,
        path: &str,
        method: &str,
        body: Option<&Value>,
    ) -> StageResult<Value> {
        let bytes = self.request_bytes(path, method, body)?;
        decode(&bytes)
    }
    pub(crate) fn request_bytes(
        &mut self,
        path: &str,
        method: &str,
        body: Option<&Value>,
    ) -> StageResult<Vec<u8>> {
        self.request_body_type(path, method, body, false)
    }
    pub(crate) fn request_html(&mut self, path: &str) -> StageResult<Value> {
        decode(&self.request_body_type(path, "GET", None, true)?)
    }
    fn request_body_type(
        &mut self,
        path: &str,
        method: &str,
        body: Option<&Value>,
        html: bool,
    ) -> StageResult<Vec<u8>> {
        check(
            path.starts_with('/') && !path.starts_with("//") && !path.contains(".."),
            "Use a Graph path on the configured origin",
        )?;
        let mut headers = self.headers()?;
        headers.insert(
            "Prefer".into(),
            format!(
                "outlook.body-content-type=\"{}\", IdType=\"ImmutableId\"",
                if html { "html" } else { "text" }
            ),
        );
        if path.split_once('?').is_some_and(|(_, query)| {
            query.split('&').any(|pair| {
                pair.split_once('=')
                    .is_some_and(|(k, v)| percent_decoded(k) == "$search" && !v.is_empty())
            })
        }) {
            headers.insert("ConsistencyLevel".into(), "eventual".into());
        }
        let raw = body.map(json).transpose()?;
        if raw.is_some() {
            headers.insert("Content-Type".into(), "application/json".into());
        }
        // Python ignores Retry-After here, and does NOT retry HTTP 429 or writes.
        let attempts = if method == "GET" { 3 } else { 1 };
        for attempt in 0..attempts {
            let response = self.transport.execute(HttpRequest {
                method: method.into(),
                url: format!("{BASE}{path}"),
                headers: headers.clone(),
                body: raw.clone(),
                timeout_seconds: 60,
            });
            let retry = matches!(&response, Err(TransportError::Timeout))
                || matches!(&response,Ok(r) if [502,503,504].contains(&r.status));
            if retry && attempt + 1 < attempts {
                self.runtime.sleep(2 * (attempt + 1));
                continue;
            }
            return successful(response).map(|r| r.body);
        }
        unreachable!("bounded retry loop")
    }
    fn headers(&mut self) -> StageResult<BTreeMap<String, String>> {
        if self.token.is_none() {
            self.token = Some(self.credentials.access_token()?);
        }
        let token = self.token.as_deref().expect("loaded credential");
        check(
            !token.is_empty() && !token.contains(['\r', '\n']),
            "A live Graph access token is not configured",
        )?;
        Ok(BTreeMap::from([
            ("Authorization".into(), format!("Bearer {token}")),
            ("User-Agent".into(), "trureturing-outreach/managed".into()),
        ]))
    }
    pub(crate) fn mime(&mut self, raw: Vec<u8>) -> StageResult<Value> {
        let mut headers = self.headers()?;
        headers.insert("Content-Type".into(), "text/plain".into());
        headers.insert("Prefer".into(), "IdType=\"ImmutableId\"".into());
        let response = successful(self.transport.execute(HttpRequest {
            method: "POST".into(),
            url: format!("{BASE}/me/messages"),
            headers,
            body: Some(raw),
            timeout_seconds: 30,
        }))?;
        decode(&response.body)
    }
    pub(crate) fn pages(&mut self, initial: &str) -> StageResult<Vec<Value>> {
        self.pages_with_admission(initial, false)
    }
    pub(crate) fn pages_with_admission(
        &mut self,
        initial: &str,
        admit: bool,
    ) -> StageResult<Vec<Value>> {
        let mut path = initial.to_owned();
        let mut rows = vec![];
        for _ in 0..200 {
            let page = self.request(&path, "GET", None)?;
            check(page["value"].is_array(), "Invalid Graph page")?;
            rows.extend_from_slice(array(&page["value"]));
            let link = s(&page["@odata.nextLink"]);
            if link.is_empty() {
                return Ok(rows);
            }
            check(
                link.starts_with(&format!("{BASE}/")),
                "Graph pagination changed origin",
            )?;
            if admit && !self.runtime.before_next_page() {
                return Err(error("DraftsScanDeferred", "Drafts scan deferred"));
            }
            path = link[BASE.len()..].to_owned();
        }
        Err(error(
            "ValueError",
            "Mailbox scan incomplete; preserve the cursor and inspect pagination",
        ))
    }
    pub(crate) fn upload(
        &mut self,
        url: &str,
        method: &str,
        chunk: Option<&[u8]>,
        offset: usize,
        size: usize,
    ) -> StageResult<(u16, Value)> {
        validate_upload(url)?;
        let mut headers = BTreeMap::new();
        if let Some(chunk) = chunk {
            headers.insert("Content-Type".into(), "application/octet-stream".into());
            headers.insert("Content-Length".into(), chunk.len().to_string());
            headers.insert(
                "Content-Range".into(),
                format!("bytes {offset}-{}/{size}", offset + chunk.len() - 1),
            );
        }
        let result = self.transport.execute(HttpRequest {
            method: method.into(),
            url: url.into(),
            headers,
            body: chunk.map(<[u8]>::to_vec),
            timeout_seconds: 60,
        });
        let response = match result {
            Ok(r) if (200..300).contains(&r.status) => r,
            Ok(r) => return Err(upload_error(Some(r.status))),
            Err(TransportError::Redirect) => {
                return Err(error(
                    "GateError",
                    "Graph attachment upload redirect refused",
                ));
            }
            Err(_) => return Err(upload_error(None)),
        };
        let state = if response.status == 201 {
            object([])
        } else {
            decode(&response.body)
                .map_err(|_| error("GateError", "Invalid Graph attachment upload response"))?
        };
        Ok((response.status, state))
    }
}
fn decode(raw: &[u8]) -> StageResult<Value> {
    if raw.iter().all(u8::is_ascii_whitespace) {
        return Ok(object([]));
    }
    let text = std::str::from_utf8(raw)
        .map_err(|_| error("UnicodeDecodeError", "Invalid Graph JSON encoding"))?;
    outreach_canon::parse(text).map_err(|_| error("JSONDecodeError", "Invalid Graph JSON response"))
}
fn successful(result: Result<HttpResponse, TransportError>) -> StageResult<HttpResponse> {
    match result {
        Ok(r) if (200..300).contains(&r.status) => Ok(r),
        Ok(r) => {
            let mut e = error(
                "HTTPError",
                &format!("Graph request failed (HTTP {})", r.status),
            );
            e.summary["http_status"] = r.status.into();
            // Preserve the numeric Retry-After for caller scheduling, without
            // repeating an uncertain effect or changing Python's retry policy.
            if let Some(delay) = r
                .headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("retry-after"))
                .and_then(|(_, v)| v.parse::<u64>().ok())
            {
                e.summary["retry_after"] = delay.into();
            }
            Err(e)
        }
        Err(e) => Err(error(
            match e {
                TransportError::Timeout => "TimeoutError",
                TransportError::Connection => "URLError",
                TransportError::Redirect => "RuntimeError",
            },
            "Graph request failed",
        )),
    }
}
fn upload_error(status: Option<u16>) -> StageError {
    let mut e = error(
        "_UploadRequestError",
        "Graph attachment upload request failed",
    );
    e.summary["http_status"] = status.map(Value::from).unwrap_or(Value::Null);
    e
}
pub(crate) fn retryable_upload(e: &StageError) -> bool {
    e.summary["type"] == "_UploadRequestError"
        && (e.summary["http_status"].is_null()
            || [408, 416, 429, 500, 502, 503, 504]
                .into_iter()
                .any(|s| e.summary["http_status"] == s))
}
fn percent_decoded(raw: &str) -> String {
    let mut out = vec![];
    let mut bytes = raw.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let a = bytes.next();
            let c = bytes.next();
            if let (Some(a), Some(c)) = (a, c) {
                let hex = |b: u8| (b as char).to_digit(16);
                if let (Some(a), Some(c)) = (hex(a), hex(c)) {
                    out.push((a * 16 + c) as u8);
                } else {
                    return String::new();
                }
            } else {
                return String::new();
            }
        } else {
            out.push(if b == b'+' { b' ' } else { b });
        }
    }
    String::from_utf8(out).unwrap_or_default()
}
fn validate_upload(url: &str) -> StageResult<()> {
    check(
        !url.bytes().any(|b| b <= 32 || b == 127 || b == b'\\'),
        "Invalid Graph attachment upload URL",
    )?;
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| error("GateError", "Invalid Graph attachment upload URL"))?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let (host, port) = authority
        .split_once(':')
        .map_or((authority, None), |(h, p)| (h, Some(p)));
    let host = host.to_ascii_lowercase();
    let domains = [
        "outlook.office.com",
        "outlook.office365.com",
        "graph.microsoft.com",
        "outlook.office365.us",
        "outlook-dod.office365.us",
        "graph.microsoft.us",
        "dod-graph.microsoft.us",
        "partner.outlook.cn",
        "microsoftgraph.chinacloudapi.cn",
    ];
    check(
        scheme.eq_ignore_ascii_case("https")
            && port.is_none_or(|p| p.parse::<u16>() == Ok(443))
            && !authority.contains('@')
            && url.split_once('#').is_none_or(|(_, f)| f.is_empty())
            && domains
                .iter()
                .any(|d| host == *d || host.ends_with(&format!(".{d}"))),
        "Graph attachment upload URL must use HTTPS on an allowed Microsoft host",
    )
}

/// OS waits and entropy with an explicit caller-owned wall clock. Supplying a
/// closure does not start a tick or enable a provider operation.
pub struct LiveRuntime<F> {
    clock: F,
}
impl<F: FnMut() -> f64> LiveRuntime<F> {
    pub fn new(clock: F) -> Self {
        Self { clock }
    }
}
impl<F: FnMut() -> f64> Runtime for LiveRuntime<F> {
    fn now(&mut self) -> f64 {
        (self.clock)()
    }
    fn sleep(&mut self, seconds: u64) {
        std::thread::sleep(std::time::Duration::from_secs(seconds));
    }
    fn random_byte(&mut self) -> StageResult<u8> {
        use std::io::Read;
        let mut byte = [0];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut byte))
            .map_err(|_| error("OSError", "Mailbox entropy unavailable"))?;
        Ok(byte[0])
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn curl_response_parser_discards_interim_headers_and_refuses_redirects() {
        let response=parse_response(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{}").expect("response");
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"{}");
        assert!(matches!(
            parse_response(b"HTTP/1.1 302 Found\r\nLocation: https://evil.example\r\n\r\n"),
            Err(TransportError::Redirect)
        ));
        assert!(parse_response(b"not a response").is_err());
    }
    #[test]
    fn session_url_cannot_exfiltrate_bearer_or_follow_redirects() {
        for url in [
            "http://outlook.office.com/u",
            "https://outlook.office.com.evil.example/u",
            "https://user:secret@outlook.office.com/u",
            "https://outlook.office.com:444/u",
            "https://outlook.office.com/u#x",
            "https://outlook.office.com/\nsecret",
            "https://outlook.office.com\\@evil.example/u",
        ] {
            assert!(validate_upload(url).is_err());
        }
        assert!(validate_upload("https://outlook.office.com/u?session=synthetic").is_ok());
        assert!(validate_upload("https://sub.outlook.office365.us/u").is_ok());
    }
}
