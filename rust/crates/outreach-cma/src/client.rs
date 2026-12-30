use crate::{
    Error, Result,
    transport::{Credentials, Request, Route, TimePort, Transport, parse_json, timeout},
};
use outreach_canon::{SerializeOptions, Value, dumps};
use outreach_core::{
    cma::{self, Agents},
    mathesis_delivery::StageResult,
    object,
    persistence::Persisted,
    s,
    sandbox_pool::{AgentResources, CmaPool, HealthOutcome, LifecycleIntent, RetirementIntent},
    tick_budget::PoolHealthWindow,
};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

pub struct Config {
    pub token_base_url: String,
    pub proxy_base_url: String,
    pub base_override: Option<String>,
    pub service: String,
    pub via_service: Option<String>,
    /// Per-Agent file read workers, default 1. Raising this requires measured
    /// evidence from CMA: concurrent reads cause file_capacity (2026-11-08).
    /// Python's ARTIFACT_WORKERS=4 applies to Release upload/readback only.
    pub file_workers: usize,
}
impl Config {
    /// The caller resolves installation settings with the engine/data location
    /// contract. Credentials never come from these public settings.
    pub fn from_settings(settings: &Value) -> Result<Self> {
        let config = Self {
            token_base_url: s(&settings["token_base_url"]).into(),
            proxy_base_url: s(&settings["proxy_base_url"]).into(),
            base_override: std::env::var("CMA_BASE_URL").ok().filter(|s| !s.is_empty()),
            service: "cma".into(),
            via_service: None,
            file_workers: 1,
        };
        config.validate()?;
        Ok(config)
    }
    fn validate(&self) -> Result<()> {
        if !(1..=16).contains(&self.file_workers) {
            return Err(Error::invalid("Invalid CMA file concurrency"));
        }
        Ok(())
    }
    fn validate_direct_origin(&self) -> Result<()> {
        let base = self.base_override.as_ref().unwrap_or(&self.token_base_url);
        let origin = base
            .strip_prefix("https://")
            .ok_or_else(|| Error::invalid("CMA requires HTTPS"))?;
        let host = origin.split('/').next().unwrap_or_default();
        if host.is_empty()
            || host.contains('@')
            || base.contains(['?', '#', '\r', '\n', '\"', '\\'])
        {
            return Err(Error::invalid(
                "CMA requires an HTTPS origin without credentials",
            ));
        }
        Ok(())
    }
}
// A complete sweep borrows the client mutably. Its individual request helpers
// use &self and are shared with concurrent artifact reads outside health.
pub(crate) struct HealthIo {
    window: PoolHealthWindow,
    outcome: Mutex<HealthOutcome>,
}
impl HealthIo {
    fn outcome(&self) -> MutexGuard<'_, HealthOutcome> {
        self.outcome.lock().expect("health outcome")
    }
}

pub struct Cma<T, C, P> {
    pub(crate) health: Option<HealthIo>,
    pub(crate) transport: T,
    pub(crate) credentials: C,
    pub(crate) time: P,
    pub(crate) config: Config,
    // Python collects Agents serially too. Serialize complete batches, including
    // retries, even if a caller shares this adapter between threads/Agents.
    pub(crate) artifact_reads: std::sync::Mutex<()>,
}
impl<T: Transport, C: Credentials, P: TimePort> Cma<T, C, P> {
    pub fn new(config: Config, transport: T, credentials: C, time: P) -> Result<Self> {
        config.validate()?;
        if credentials
            .access_token()
            .map_err(Error::before_send)?
            .is_some()
        {
            config.validate_direct_origin()?;
        }
        Ok(Self {
            transport,
            credentials,
            time,
            config,
            artifact_reads: std::sync::Mutex::new(()),
            health: None,
        })
    }
    pub(crate) fn request(
        &self,
        path: &str,
        method: &'static str,
        body: Option<&Value>,
        key: Option<&str>,
        stream: bool,
    ) -> Result<Value> {
        self.request_bounded(path, method, body, key, stream, None)
    }
    fn request_bounded(
        &self,
        path: &str,
        method: &'static str,
        body: Option<&Value>,
        key: Option<&str>,
        stream: bool,
        cap: Option<std::time::Duration>,
    ) -> Result<Value> {
        let started = self.time.monotonic();
        if !path.starts_with("/api/") || path.contains("..") || path.contains(['\r', '\n', '#']) {
            return Err(Error::invalid("Use the documented CMA API path"));
        }
        if method != "GET" && key.is_none_or(str::is_empty) {
            return Err(Error::invalid(
                "Every CMA write needs its original idempotency key",
            ));
        }
        if key.is_some_and(|k| k.contains(['\r', '\n'])) {
            return Err(Error::invalid("Invalid CMA idempotency key"));
        }
        let token = self
            .credentials
            .access_token()
            .map_err(Error::before_send)?;
        let direct = token.is_some();
        let route = if let Some(token) = &token {
            self.config.validate_direct_origin()?;
            Route::Direct {
                base: self
                    .config
                    .base_override
                    .as_ref()
                    .unwrap_or(&self.config.token_base_url)
                    .trim_end_matches('/')
                    .into(),
                token: token.clone(),
            }
        } else {
            Route::Proxy {
                service: self.config.service.clone(),
                via_service: self.config.via_service.clone(),
            }
        };
        let body = body
            .map(|v| {
                dumps(
                    v,
                    SerializeOptions {
                        ensure_ascii: false,
                        ..Default::default()
                    },
                )
                .map(String::into_bytes)
            })
            .transpose()?;
        let normal = timeout(
            &self.time,
            if method == "GET" && path.ends_with("/resources") {
                2
            } else if stream {
                25
            } else if direct {
                30
            } else {
                35
            },
        )?;
        let now = self.time.monotonic();
        let mut bounded = cap.map_or(normal, |cap| {
            normal.min(cap.saturating_sub(Duration::from_secs_f64((now - started).max(0.))))
        });
        if let Some(health) = &self.health {
            if health.outcome().timed_out {
                return Err(Error::deadline());
            }
            bounded = bounded.min(Duration::from_secs_f64(health.window.timeout(now)));
        }
        if bounded.is_zero() {
            return Err(Error::deadline());
        }
        if method != "GET"
            && let Some(health) = &self.health
        {
            health.outcome().write_started = true;
        }
        let response = self.transport.execute(Request {
            route,
            path: path.into(),
            method,
            key: key.map(str::to_owned),
            body,
            stream,
            timeout: bounded,
        });
        if let Some(health) = &self.health {
            let finished = self.time.monotonic();
            let mut outcome = health.outcome();
            outcome.cma_seconds += finished - started;
            if finished - now >= bounded.as_secs_f64()
                || matches!(&response, Ok(v) if matches!(v.status, 408 | 504))
                || matches!(&response, Err(e) if e.kind == crate::ProblemKind::Deadline
                    || matches!(e.status, Some(408 | 504)))
            {
                outcome.timed_out = true;
                return Err(Error::deadline().after_send());
            }
        }
        let response = response.map_err(|e| e.for_method(method).sanitized(token.as_deref()))?;
        if (300..400).contains(&response.status) {
            return Err(Error::invalid("CMA credentials cannot follow redirects").after_send());
        }
        if response.status >= 400 {
            let body = parse_json(&response.body).unwrap_or_else(|_| {
                let raw = String::from_utf8_lossy(&response.body);
                if response.status == 409 && raw.contains("agent_not_ready") {
                    return object([("code", "agent_not_ready".into())]);
                }
                object([
                    ("status", response.status.into()),
                    ("detail", raw.chars().take(500).collect::<String>().into()),
                ])
            });
            return Err(Error::refused(response.status, body)
                .for_method(method)
                .sanitized(token.as_deref()));
        }
        if stream
            && let Some(id) = response
                .headers
                .get("x-cma-response-id")
                .filter(|id| !id.is_empty())
        {
            return Ok(object([
                ("response_id", id.as_str().into()),
                (
                    "command_id",
                    response
                        .headers
                        .get("x-cma-command-id")
                        .map(|s| s.as_str().into())
                        .unwrap_or(Value::Null),
                ),
            ]));
        }
        let value = parse_json(&response.body).map_err(Error::after_send)?;
        if let Some(status) = value["status"]
            .as_u64()
            .and_then(|s| u16::try_from(s).ok())
            .filter(|s| *s >= 400)
        {
            if let Some(health) = &self.health
                && matches!(status, 408 | 504)
            {
                health.outcome().timed_out = true;
                return Err(Error::deadline().after_send());
            }
            return Err(Error::refused(status, value)
                .for_method(method)
                .sanitized(token.as_deref()));
        }
        if stream && s(&value["response_id"]).is_empty() {
            return Err(Error::admission_unknown());
        }
        Ok(value)
    }
    pub fn discover(&self) -> Result<Value> {
        self.get("/api/v2")
    }
    pub(crate) fn get(&self, path: &str) -> Result<Value> {
        self.request(path, "GET", None, None, false)
    }
    pub(crate) fn write(
        &self,
        path: &str,
        method: &'static str,
        body: Option<&Value>,
        key: &str,
    ) -> Result<Value> {
        let result = self.request(path, method, body, Some(key), false);
        if let Some(health) = &self.health
            && let Some(handle) = path.strip_prefix("/api/v1/agents/")
            && (result.is_ok() || result.as_ref().is_err_and(|e| e.uncertain_write()))
        {
            let (id, action) = handle
                .strip_suffix("/stop")
                .map_or((handle, "delete"), |id| (id, "stop"));
            health.outcome().agent_requests.insert(
                id.into(),
                object([
                    ("action", action.into()),
                    ("key", key.into()),
                    ("accepted", result.is_ok().into()),
                ]),
            );
        }
        result
    }
    pub fn sandbox_of(&self, agent: &str) -> Result<String> {
        let agent = self.get(&format!("/api/v1/agents/{}", id(agent)?))?;
        let sandbox = s(&agent["sandbox"]["id"]);
        if !sandbox.starts_with("sbx_") {
            return Err(Error::invalid("Missing original Agent Sandbox identity"));
        }
        Ok(sandbox.into())
    }
    pub fn sandboxes(&self, cursor: Option<&str>) -> Result<Value> {
        self.get(&format!(
            "/api/v1/sandboxes{}",
            cursor
                .map(|v| format!("?cursor={}", encode(v)))
                .unwrap_or_default()
        ))
    }
    pub fn workspaces(&self, sandbox: &str) -> Result<Value> {
        self.get(&format!("/api/v1/sandboxes/{}/workspaces", id(sandbox)?))
    }
    /// Best-effort telemetry. Callers must never propagate this endpoint with
    /// `?` or let absent measurements fail a tick.
    pub fn resource_observation(&self, agent: &str) -> AgentResources {
        let v = match id(agent)
            .and_then(|agent| self.get(&format!("/api/v1/agents/{agent}/resources")))
        {
            Ok(v) => v,
            Err(e) if matches!(e.status, Some(404 | 410 | 422)) => {
                return AgentResources::Unavailable {
                    status: e.status.unwrap_or(404),
                };
            }
            Err(e) => return AgentResources::Unknown { status: e.status },
        };
        outreach_core::sandbox_memory::resource_observation(&v)
    }
}
impl<T: Transport, C: Credentials, P: TimePort> CmaPool for Cma<T, C, P> {
    fn begin_health(&mut self, window: PoolHealthWindow) {
        self.health = Some(HealthIo {
            window,
            outcome: Mutex::default(),
        });
    }
    fn end_health(&mut self) -> HealthOutcome {
        let Some(health) = self.health.take() else {
            return HealthOutcome::default();
        };
        let mut outcome = health.outcome.into_inner().expect("health outcome");
        outcome.timed_out |= self.time.monotonic() >= health.window.deadline;
        outcome
    }
    fn poll_time(&mut self) -> StageResult<(f64, Option<f64>)> {
        Ok((
            self.time.monotonic(),
            self.time.remaining().map(|left| left.as_secs_f64()),
        ))
    }
    fn poll_sleep(&mut self, seconds: f64) -> StageResult<()> {
        self.time.sleep(std::time::Duration::from_secs_f64(seconds));
        Ok(())
    }
    fn sandbox_with_timeout(&mut self, id_: &str, seconds: f64) -> StageResult<Value> {
        Ok(self.request_bounded(
            &format!("/api/v1/sandboxes/{}", id(id_)?),
            "GET",
            None,
            None,
            false,
            Some(std::time::Duration::from_secs_f64(seconds)),
        )?)
    }
    fn sandbox(&mut self, id_: &str) -> StageResult<Value> {
        Ok(self.get(&format!("/api/v1/sandboxes/{}", id(id_)?))?)
    }
    fn resources(&mut self, agent: &str) -> AgentResources {
        self.resource_observation(agent)
    }
    fn lifecycle(&mut self, permit: Persisted<LifecycleIntent>) -> StageResult<Value> {
        let i = permit.intent();
        if !["pause", "revive"].contains(&i.action.as_str()) {
            return Err(Error::invalid("Invalid Sandbox lifecycle action").into());
        }
        Ok(self.write(
            &format!("/api/v1/sandboxes/{}/{}", id(&i.sandbox)?, i.action),
            "POST",
            None,
            &i.key,
        )?)
    }
    fn retire_sandbox(&mut self, permit: Persisted<RetirementIntent>) -> StageResult<Value> {
        let i = permit.intent();
        Ok(self.cleanup_sandbox(crate::retirement::Sweep {
            agent: None,
            sandbox: &i.sandbox,
            key: &i.key,
            previous: &i.previous,
            dead_ok: true,
            finished: &i.finished,
            task_ids: &i.task_ids,
            max_deletions: Some(i.max_agent_deletions),
            sweep_owned: true,
            now: &i.now,
        })?)
    }
}
impl<T: Transport, C: Credentials, P: TimePort> Agents for Cma<T, C, P> {
    fn create(&mut self, p: Persisted<cma::CreateIntent>) -> StageResult<Value> {
        let i = p.intent();
        Ok(self.write("/api/v1/agents", "POST", Some(&i.body), &i.key)?)
    }
    fn message(&mut self, p: Persisted<cma::MessageIntent>) -> StageResult<Value> {
        let i = p.intent();
        id(&i.agent)?;
        Ok(self.request(
            "/api/v2/responses",
            "POST",
            Some(&object([
                ("conversation", i.agent.as_str().into()),
                ("input", i.prompt.clone()),
                ("stream", true.into()),
            ])),
            Some(&i.key),
            true,
        )?)
    }
    fn control(&mut self, p: Persisted<cma::ControlIntent>) -> StageResult<Value> {
        let i = p.intent();
        Ok(self.write(
            &format!(
                "/api/v2/agents/{}/responses/{}/controls",
                id(&i.agent)?,
                id(&i.response)?
            ),
            "POST",
            Some(&i.body),
            &i.key,
        )?)
    }
    fn stop(&mut self, p: Persisted<cma::AgentIntent>) -> StageResult<Value> {
        let i = p.intent();
        Ok(self.write(
            &format!("/api/v1/agents/{}/stop", id(&i.agent)?),
            "POST",
            Some(&object([])),
            &i.key,
        )?)
    }
    fn delete(&mut self, p: Persisted<cma::AgentIntent>) -> StageResult<Value> {
        let i = p.intent();
        Ok(self.write(
            &format!("/api/v1/agents/{}", id(&i.agent)?),
            "DELETE",
            None,
            &i.key,
        )?)
    }
    fn retire(&mut self, p: Persisted<cma::RetireIntent>) -> StageResult<Value> {
        Ok(self.retire_task(p.intent())?)
    }
    fn operation(&mut self, operation: &str) -> StageResult<Value> {
        Ok(self.get(&format!("/api/v1/agent-lifecycle/{}", id(operation)?))?)
    }
    fn agent(&mut self, agent: &str) -> StageResult<Value> {
        Ok(self.get(&format!("/api/v1/agents/{}", id(agent)?))?)
    }
    fn agent_with_timeout(&mut self, agent: &str, seconds: f64) -> StageResult<Value> {
        Ok(self.request_bounded(
            &format!("/api/v1/agents/{}", id(agent)?),
            "GET",
            None,
            None,
            false,
            Some(std::time::Duration::from_secs_f64(seconds)),
        )?)
    }
    fn agent_sandbox(&mut self, sandbox: &str) -> StageResult<Value> {
        CmaPool::sandbox(self, sandbox)
    }
    fn response(&mut self, response: &str) -> StageResult<Value> {
        Ok(self.get(&format!("/api/v2/responses/{}", id(response)?))?)
    }
    fn controls(&mut self, agent: &str, response: &str) -> StageResult<Value> {
        Ok(self.get(&format!(
            "/api/v2/agents/{}/responses/{}/controls",
            id(agent)?,
            id(response)?
        ))?)
    }
    fn artifacts(&mut self, agent: &str, artifacts: &[cma::Artifact]) -> StageResult<Vec<Vec<u8>>> {
        Ok(self.read_artifacts_for_collection(agent, artifacts)?)
    }
}
pub(crate) fn id(id: &str) -> Result<&str> {
    if id.is_empty()
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
    {
        return Err(Error::invalid("Invalid CMA resource handle"));
    }
    Ok(id)
}
/// urllib.parse.urlencode uses quote_plus and encodes path separators.
pub(crate) fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'.' | b'~' => {
                out.push(char::from(b))
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
