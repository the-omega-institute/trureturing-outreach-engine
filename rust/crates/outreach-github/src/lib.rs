//! Live GitHub adapters; inert until explicitly composed by a host.
//! No ledger ownership, credential discovery outside the selected environment
//! port, Python subprocess, or scheduled entry point is provided here.
mod catalog;
mod encoding;
mod releases;
pub mod transport;

use encoding::{base64_decode, base64_encode};
use outreach_canon::{Value, canonical, parse};
use outreach_core::mathesis_delivery::{StageError, StageResult};
use outreach_core::{object, string};
use std::collections::BTreeMap;
use std::time::Duration;
use transport::{Request, Response, Transport};

const RETRY_DELAYS: [u64; 2] = [2, 5];

pub use releases::{Asset, ByteRange, CoordinatorReleases, Releases};

/// Deliberately no Debug or Display: credentials and request bodies must never
/// enter error/log output. The same is true of Request and Response.
pub struct Secret(String);
impl Secret {
    pub fn new(value: String) -> StageResult<Self> {
        if value.is_empty() || !value.bytes().all(|b| (33..127).contains(&b)) {
            return Err(error("ValueError", "Invalid GitHub credential"));
        }
        Ok(Self(value))
    }
}
pub trait Credentials {
    fn token(&self) -> StageResult<Secret>;
    fn available(&self) -> bool;
}
/// Actions exports GH_TOKEN from OUTREACH_DATA_TOKEN; issue filing uses the
/// renewed CMA_ACCESS_TOKEN. No local gh authentication-store fallback.
pub enum EnvironmentCredentials {
    GitHub,
    NyxId,
}
impl EnvironmentCredentials {
    fn key(&self) -> &'static str {
        match self {
            Self::GitHub => "GH_TOKEN",
            Self::NyxId => "CMA_ACCESS_TOKEN",
        }
    }
}
impl Credentials for EnvironmentCredentials {
    fn token(&self) -> StageResult<Secret> {
        Secret::new(
            std::env::var(self.key())
                .map_err(|_| error("ValueError", "GitHub connection unavailable"))?,
        )
    }
    fn available(&self) -> bool {
        std::env::var(self.key()).is_ok_and(|v| !v.is_empty())
    }
}

/// All waiting and deadline measurement is delegated to the hosting runtime.
/// `timeout` mirrors tick.artifact_io_timeout: None means no artifact deadline.
pub trait Runtime {
    fn timeout(&mut self, default: Option<Duration>) -> StageResult<Option<Duration>>;
    fn sleep(&mut self, duration: Duration) -> StageResult<()>;
    /// Used only for catalog date validation, never read from the system clock.
    fn today(&self) -> i64;
}

pub struct Proxy {
    origin: String,
    service: String,
    user_service_id: String,
}
impl Proxy {
    /// Values come from settings('credentials') and settings('github'), just as
    /// managed.credentials.SecretStore.github does; no deployment is hardcoded.
    pub fn new(origin: &str, service: &str, user_service_id: &str) -> StageResult<Self> {
        let (_, path) = https_parts(origin)?;
        if !["", "/"].contains(&path) || service.is_empty() || user_service_id.is_empty() {
            return Err(error("ValueError", "Invalid NyxID proxy configuration"));
        }
        Ok(Self {
            origin: origin.trim_end_matches('/').into(),
            service: service.into(),
            user_service_id: user_service_id.into(),
        })
    }
}

pub struct GitHub<T, C, R> {
    transport: T,
    credentials: C,
    runtime: R,
    proxy: Option<Proxy>,
}
#[derive(Clone, Copy)]
enum Retry {
    Never,
    ReadOnly,
    ProxyRead,
}
impl<T: Transport, C: Credentials, R: Runtime> GitHub<T, C, R> {
    pub fn direct(transport: T, credentials: C, runtime: R) -> Self {
        Self {
            transport,
            credentials,
            runtime,
            proxy: None,
        }
    }
    pub fn nyxid(transport: T, credentials: C, runtime: R, proxy: Proxy) -> Self {
        Self {
            transport,
            credentials,
            runtime,
            proxy: Some(proxy),
        }
    }
    pub fn into_parts(self) -> (T, C, R) {
        (self.transport, self.credentials, self.runtime)
    }
    fn url(&self, path: &str, upload: bool) -> StageResult<String> {
        // Only locally assembled endpoints enter here; never a provider Link URL.
        if path.starts_with('/') || path.contains(['#', '\r', '\n']) {
            return Err(error("ValueError", "Invalid GitHub endpoint"));
        }
        if let Some(proxy) = &self.proxy {
            if upload {
                return Err(error(
                    "ValueError",
                    "Binary uploads require the GitHub credential",
                ));
            }
            Ok(format!(
                "{}/api/v1/proxy/s/{}/{}{}_nyxid_via={}",
                proxy.origin,
                segment(&proxy.service),
                path,
                if path.contains('?') { "&" } else { "?" },
                segment(&proxy.user_service_id)
            ))
        } else {
            Ok(format!(
                "https://{}/{path}",
                if upload {
                    "uploads.github.com"
                } else {
                    "api.github.com"
                }
            ))
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn request(
        &mut self,
        method: &str,
        path: &str,
        body: Vec<u8>,
        content_type: &str,
        retry: Retry,
        upload: bool,
        limit: Option<u64>,
        range: Option<ByteRange>,
    ) -> StageResult<Response> {
        let url = self.url(path, upload)?;
        let token = self.credentials.token()?;
        let mut headers = BTreeMap::from([
            ("Authorization".into(), format!("token {}", token.0)),
            ("Accept".into(), "application/vnd.github.v3+json".into()),
            ("User-Agent".into(), "trureturing-outreach/github".into()),
        ]);
        if self.proxy.is_some() {
            headers.insert("Authorization".into(), format!("Bearer {}", token.0));
            headers.remove("Accept");
            headers.insert(
                "User-Agent".into(),
                "trureturing-outreach/credentials".into(),
            );
        }
        if !content_type.is_empty() {
            headers.insert("Content-Type".into(), content_type.into());
        }
        if let Some(range) = range {
            headers.insert(
                "Range".into(),
                format!("bytes={}-{}", range.start, range.end),
            );
        }
        if content_type == "application/octet-stream" && method == "GET" {
            headers.remove("Content-Type");
            headers.insert("Accept".into(), "application/octet-stream".into());
        }
        for delay in RETRY_DELAYS.into_iter().map(Some).chain([None]) {
            let default = self.proxy.as_ref().map(|_| Duration::from_secs(30));
            let timeout = self.runtime.timeout(default)?;
            let result = self.transport.execute(&Request {
                method: method.into(),
                url: url.clone(),
                headers: headers.clone(),
                body: body.clone(),
                timeout,
                max_response_bytes: limit,
                follow_download_redirects: method == "GET"
                    && content_type == "application/octet-stream",
            });
            let again = match (&result, retry) {
                (Ok(response), Retry::ReadOnly) if method == "GET" && body.is_empty() => {
                    (500..600).contains(&response.status)
                }
                (Err(failure), Retry::ReadOnly) if method == "GET" && body.is_empty() => {
                    failure.retryable_network()
                }
                (Ok(response), Retry::ProxyRead) => [502, 503, 504].contains(&response.status),
                (Err(failure), Retry::ProxyRead) => failure.retryable_network(),
                _ => false,
            };
            if again && let Some(delay) = delay {
                let delay = self
                    .runtime
                    .timeout(Some(Duration::from_secs(delay)))?
                    .unwrap_or(Duration::from_secs(delay));
                self.runtime.sleep(delay)?;
                continue;
            }
            return result
                .map_err(|failure| error(failure.class(self.proxy.is_some()), failure.reason()));
        }
        unreachable!("bounded attempts always return")
    }
    fn checked(&self, response: Response, diagnostic: &str) -> StageResult<Response> {
        if (200..300).contains(&response.status) {
            return Ok(response);
        }
        let mut summary = object([
            (
                "type",
                string(
                    if self.proxy.is_some() && (300..400).contains(&response.status) {
                        "RuntimeError"
                    } else if self.proxy.is_some() {
                        "HTTPError"
                    } else {
                        "RuntimeError"
                    },
                ),
            ),
            ("status", response.status.into()),
            ("http_status", response.status.into()),
            (
                "diagnostic",
                string(format!("{diagnostic} HTTP {}", response.status)),
            ),
        ]);
        if self.proxy.is_some() && (300..400).contains(&response.status) {
            // Python's NoRedirect raises RuntimeError, not HTTPError. The
            // core must keep the connector-unavailable classification here.
            summary
                .as_object_mut()
                .expect("object")
                .shift_remove("http_status");
        }
        // Known GitHub codes affect reconciliation/retention. Keep only the
        // fixed classification, never copy the provider's message or field text.
        if response.status == 422
            && let Ok(body) = decode(&response.body)
        {
            if body["errors"]
                .as_array()
                .is_some_and(|errors| errors.iter().any(|e| e["code"] == "already_exists"))
            {
                summary["code"] = string("already_exists");
            }
            if body["errors"].as_array().is_some_and(|errors| {
                errors
                    .iter()
                    .any(|e| e["field"] == "file_count" && e["code"] == "limited")
            }) {
                summary["code"] = string("file_count limited");
            }
        }
        // Preserve actionable rate-limit evidence, never echo provider messages,
        // URLs, credentials, arbitrary headers or response bodies.
        for (header, field) in [
            ("retry-after", "retry_after"),
            ("x-ratelimit-reset", "rate_reset"),
            ("x-ratelimit-remaining", "rate_remaining"),
        ] {
            if let Some(value) = response.header(header).and_then(|v| v.parse::<u64>().ok()) {
                summary[field] = value.into();
            }
        }
        Err(StageError { summary })
    }
    fn json(
        &mut self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        missing: bool,
        diagnostic: &str,
    ) -> StageResult<Value> {
        let retry = if self.proxy.is_some() && ["GET", "PUT"].contains(&method) {
            Retry::ProxyRead
        } else {
            Retry::Never
        };
        self.json_retry(method, path, body, missing, diagnostic, retry)
    }
    fn json_retry(
        &mut self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        missing: bool,
        diagnostic: &str,
        retry: Retry,
    ) -> StageResult<Value> {
        let raw = body
            .map(canonical)
            .transpose()?
            .unwrap_or_default()
            .into_bytes();
        let response = self.request(
            method,
            path,
            raw,
            if body.is_some() {
                "application/json"
            } else {
                ""
            },
            retry,
            false,
            None,
            None,
        )?;
        if missing && response.status == 404 {
            return Ok(Value::Null);
        }
        let response = self.checked(response, diagnostic)?;
        if response.body.iter().all(u8::is_ascii_whitespace) {
            return Ok(object([]));
        }
        decode(&response.body)
    }
}

/// GitHub issues intentionally uses the NyxID route from SecretStore, not the
/// direct data token. Creation is never retried, including a lost response.
pub struct Issues<T, C, R>(GitHub<T, C, R>);
impl<T: Transport, C: Credentials, R: Runtime> Issues<T, C, R> {
    pub fn new(transport: T, credentials: C, runtime: R, proxy: Proxy) -> Self {
        Self(GitHub::nyxid(transport, credentials, runtime, proxy))
    }
    pub fn into_parts(self) -> (T, C, R) {
        self.0.into_parts()
    }
    fn post(&mut self, payload: &Value) -> StageResult<Value> {
        self.0.json(
            "POST",
            outreach_core::formalization_requests::ISSUES,
            Some(payload),
            false,
            "GitHub issues",
        )
    }
}
impl<T: Transport, C: Credentials, R: Runtime> outreach_core::formalization_requests::GitHubIssues
    for Issues<T, C, R>
{
    fn available(&self) -> bool {
        self.0.credentials.available()
    }
    fn page(&mut self, page: usize) -> StageResult<Value> {
        if !(1..1000).contains(&page) {
            return Err(error(
                "ValueError",
                "GitHub issue inventory exceeds the scan limit",
            ));
        }
        self.0.json(
            "GET",
            &format!(
                "{}?state=all&sort=created&direction=asc&per_page=100&page={page}",
                outreach_core::formalization_requests::ISSUES
            ),
            None,
            false,
            "GitHub issues",
        )
    }
    fn create(
        &mut self,
        intent: outreach_core::persistence::Persisted<
            outreach_core::formalization_requests::IssueIntent,
        >,
    ) -> StageResult<Value> {
        self.post(&intent.intent().payload)
    }
}

fn error(class: &str, reason: &str) -> StageError {
    StageError {
        summary: object([("type", string(class)), ("reason", string(reason))]),
    }
}
fn decode(bytes: &[u8]) -> StageResult<Value> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| error("UnicodeDecodeError", "GitHub response is not UTF-8"))?;
    parse(text).map_err(|_| error("JSONDecodeError", "Invalid GitHub JSON response"))
}
fn segment(value: &str) -> String {
    let mut encoded = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            encoded.push(char::from(b));
        } else {
            use std::fmt::Write;
            let _ = write!(encoded, "%{b:02X}");
        }
    }
    encoded
}
fn https_parts(value: &str) -> StageResult<(&str, &str)> {
    if value
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || "<>\"\\".contains(c))
    {
        return Err(error("ValueError", "Invalid HTTPS URL"));
    }
    let rest = value
        .strip_prefix("https://")
        .ok_or_else(|| error("ValueError", "Expected HTTPS URL"))?;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..end];
    if authority.is_empty()
        || authority.contains('@')
        || !authority
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-:[]".contains(&b))
    {
        return Err(error("ValueError", "Invalid HTTPS authority"));
    }
    Ok((authority, &rest[end..]))
}
fn repository(repo: &str) -> StageResult<String> {
    let parts: Vec<_> = repo.split('/').collect();
    if parts.len() != 2
        || parts.iter().any(|s| {
            s.is_empty()
                || *s == "."
                || *s == ".."
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
    {
        return Err(error("ValueError", "Expected owner/repository"));
    }
    Ok(format!("repos/{repo}"))
}
