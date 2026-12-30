//! All network paths cross this gate. Mutation bytes reach only the recorder.
//! A blocked write returns an error, never a fabricated provider receipt.
use super::{Clock, collection::TaskTables, error};
use outreach_canon::{Value, sha256};
use outreach_core::{array, mathesis_delivery::StageResult, object, s, string};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Default)]
pub struct Recorder(Arc<Mutex<Record>>);
#[derive(Default)]
struct Record {
    stage: String,
    task: String,
    actions: Vec<Value>,
    reads: Vec<Value>,
    tasks: Vec<String>,
    checkpoint: Option<Checkpoint>,
    first_effect: Option<Checkpoint>,
    failures: Vec<Value>,
    operation: Option<String>,
}
#[derive(Clone)]
pub(super) enum Checkpoint {
    Stage(Value),
    Task(TaskTables),
}
impl Checkpoint {
    pub(super) fn restore(self, tables: &mut Value) {
        match self {
            Self::Stage(before) => *tables = before,
            Self::Task(before) => before.restore(tables),
        }
    }
}
impl Recorder {
    pub fn operation(&self, key: Option<&str>) {
        self.0.lock().expect("recorder").operation = key.map(str::to_owned);
    }
    pub fn begin_stage(&self, stage: &str, tables: &Value) {
        let mut r = self.0.lock().expect("recorder");
        r.stage = stage.into();
        r.task.clear();
        r.first_effect = None;
        r.checkpoint = Some(Checkpoint::Stage(tables.clone()));
        r.tasks = array(&tables["tasks"]["rows"])
            .iter()
            .map(|r| s(&r["id"]).into())
            .collect();
    }
    pub(super) fn begin_task(&self, id: &Value, tables: &Value) {
        let mut r = self.0.lock().expect("recorder");
        r.stage = "advance".into();
        r.task = s(id).into();
        r.first_effect = None;
        r.checkpoint = Some(Checkpoint::Task(TaskTables::capture(id, tables)));
        r.tasks = vec![s(id).into()];
    }
    pub fn checkpoint(&self, tables: &Value) {
        let mut r = self.0.lock().expect("recorder");
        r.checkpoint = Some(match &r.checkpoint {
            Some(Checkpoint::Task(before)) => Checkpoint::Task(before.refresh(tables)),
            _ => Checkpoint::Stage(tables.clone()),
        });
    }
    pub(super) fn first_effect(&self) -> Option<Checkpoint> {
        self.0.lock().expect("recorder").first_effect.clone()
    }
    pub fn required_failure_count(&self) -> usize {
        self.0
            .lock()
            .expect("recorder")
            .failures
            .iter()
            .filter(|v| v["optional"] != true)
            .count()
    }
    pub fn failures(&self) -> Vec<Value> {
        self.0.lock().expect("recorder").failures.clone()
    }
    pub fn context(&self, stage: &str, task: &str) {
        let mut r = self.0.lock().expect("recorder");
        r.stage = stage.into();
        if task != "inventory" {
            r.task = r
                .tasks
                .iter()
                .filter(|id| task == id.as_str() || task.starts_with(&format!("{id}-")))
                .max_by_key(|id| id.len())
                .cloned()
                .unwrap_or_else(|| task.into());
        }
    }
    pub fn record(
        &self,
        provider: &str,
        endpoint: &str,
        method: &str,
        key: Option<&str>,
        body: &[u8],
    ) {
        let mut r = self.0.lock().expect("recorder");
        let category = match provider {
            "graph" if endpoint.ends_with("/send") || endpoint.ends_with("/sendMail") => "sends",
            "graph" => "deliveries",
            "mathesis" => "mathesis-deliveries",
            "cma" if method == "DELETE" || endpoint.ends_with("/stop") => "retirements",
            "cma"
                if key
                    .or(r.operation.as_deref())
                    .is_some_and(|k| k.starts_with("outreach-repair-")) =>
            {
                "repairs"
            }
            "cma" => "admissions",
            "github" if r.stage == "advance" => "collections",
            "github" if r.stage == "mathesis" => "publications",
            "github" if r.stage == "formalization-requests" || r.stage == "prior-work-issues" => {
                "issues"
            }
            _ => "artifacts",
        };
        let action = object([
            ("stage", string(&r.stage)),
            ("category", string(category)),
            ("task_id", string(&r.task)),
            ("provider", string(provider)),
            ("endpoint", string(endpoint)),
            ("method", string(method)),
            (
                "idempotency_key",
                key.or(r.operation.as_deref())
                    .map(string)
                    .unwrap_or(Value::Null),
            ),
            ("body_sha256", string(sha256(body))),
            ("body_bytes", body.len().into()),
            ("sent", false.into()),
            ("receipt", Value::Null),
        ]);
        if method == "GET" {
            r.reads.push(action);
        } else {
            if r.first_effect.is_none() {
                r.first_effect = r.checkpoint.clone();
            }
            r.actions.push(action);
        }
    }
    pub fn failed(&self, kind: &str) {
        self.read_failed(kind, false);
    }
    fn read_failed(&self, kind: &str, optional: bool) {
        let mut r = self.0.lock().expect("recorder");
        let v = object([
            ("stage", string(&r.stage)),
            ("task_id", string(&r.task)),
            ("reason", string(kind)),
        ]);
        let mut v = v;
        if optional {
            v["optional"] = true.into();
        }
        r.failures.push(v);
    }
    pub fn actions(&self) -> Vec<Value> {
        self.0.lock().expect("recorder").actions.clone()
    }
    pub fn reads(&self) -> Vec<Value> {
        self.0.lock().expect("recorder").reads.clone()
    }
}

pub struct WireRequest {
    pub provider: &'static str,
    pub endpoint: String,
    pub method: String,
    pub key: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub timeout: Option<std::time::Duration>,
    pub limit: Option<u64>,
    pub redirects: bool,
}
pub struct WireResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}
pub trait ReadTransport {
    fn get(&mut self, request: WireRequest) -> StageResult<WireResponse>;
}

/// Read evidence is explicit, keyed by exact provider/URL. Missing observations
/// fail closed; an empty inventory is never substituted for a missing GET.
pub struct Observations(pub Value);
impl ReadTransport for Observations {
    fn get(&mut self, request: WireRequest) -> StageResult<WireResponse> {
        use base64::Engine;
        let matches: Vec<_> = array(&self.0)
            .iter()
            .filter(|r| {
                r["provider"] == request.provider
                    && r["endpoint"] == request.endpoint
                    && r["method"] == "GET"
            })
            .collect();
        if matches.len() != 1 {
            return Err(error("ShadowReadMissing"));
        }
        let r = matches[0];
        let body = if let Some(raw) = r["body_base64"].as_str() {
            base64::engine::general_purpose::STANDARD
                .decode(raw)
                .map_err(|_| error("ShadowReadInvalid"))?
        } else {
            outreach_canon::canonical(&r["json"])?.into_bytes()
        };
        let status = r["status"]
            .as_u64()
            .filter(|s| (100..=599).contains(s))
            .ok_or_else(|| error("ShadowReadInvalid"))?;
        Ok(WireResponse {
            status: status as u16,
            body,
            headers: r["headers"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| (k.clone(), s(v).into()))
                .collect(),
        })
    }
}
/// Live reads use the merged GitHub HTTP backend for byte exchange. The merged
/// CMA/Graph/Mathesis adapters still construct/validate their own full requests.
pub struct LiveReads<T = outreach_github::transport::Http<Clock>> {
    pub http: T,
    pub file_contents: bool,
}
impl<T: outreach_github::transport::Transport> ReadTransport for LiveReads<T> {
    fn get(&mut self, r: WireRequest) -> StageResult<WireResponse> {
        use outreach_github::transport::Request;
        if r.method != "GET" {
            return Err(error("ShadowWriteSuppressed"));
        }
        if r.provider == "cma" && r.endpoint.contains("/files/content?") && !self.file_contents {
            return Err(error("ShadowFileContentReadsDisabled"));
        }
        let v = self
            .http
            .execute(&Request {
                method: r.method,
                url: r.endpoint,
                headers: r.headers,
                body: r.body,
                timeout: r.timeout,
                max_response_bytes: r.limit,
                follow_download_redirects: r.redirects,
            })
            .map_err(|failure| {
                if r.provider == "cma"
                    && matches!(failure, outreach_github::transport::Failure::Timeout)
                {
                    error("TimeoutError")
                } else {
                    error("ShadowReadFailed")
                }
            })?;
        Ok(WireResponse {
            status: v.status,
            headers: v.headers,
            body: v.body,
        })
    }
}
pub enum Reads {
    Offline(Observations),
    Live(LiveReads),
}
impl ReadTransport for Reads {
    fn get(&mut self, r: WireRequest) -> StageResult<WireResponse> {
        match self {
            Self::Offline(t) => t.get(r),
            Self::Live(t) => t.get(r),
        }
    }
}
#[derive(Clone)]
pub struct Guard<T> {
    pub reader: Arc<Mutex<T>>,
    pub recorder: Recorder,
}
impl<T: ReadTransport> Guard<T> {
    pub fn exchange(&self, r: WireRequest) -> StageResult<WireResponse> {
        self.recorder.record(
            r.provider,
            &r.endpoint,
            &r.method,
            r.key.as_deref(),
            &r.body,
        );
        if r.method != "GET" {
            return Err(error("ShadowWriteSuppressed"));
        }
        // Resource telemetry is optional evidence; keep the failure visible
        // without invalidating healthy pool/collection projections.
        let optional = r.provider == "cma"
            && r.endpoint
                .rsplit_once("/api/v1/agents/")
                .and_then(|(_, tail)| tail.strip_suffix("/resources"))
                .is_some_and(|agent| !agent.is_empty() && !agent.contains('/'));
        let result = self
            .reader
            .lock()
            .map_err(|_| error("ShadowReadFailed"))?
            .get(r);
        if let Err(e) = &result {
            self.recorder.read_failed(s(&e.summary["type"]), optional);
        }
        result
    }
}
impl<T> Clone for Wire<T> {
    fn clone(&self) -> Self {
        Self(Guard {
            reader: self.0.reader.clone(),
            recorder: self.0.recorder.clone(),
        })
    }
}
pub struct Wire<T>(pub Guard<T>);
impl<T: ReadTransport> outreach_github::transport::Transport for Wire<T> {
    fn execute(
        &mut self,
        r: &outreach_github::transport::Request,
    ) -> Result<outreach_github::transport::Response, outreach_github::transport::Failure> {
        let v = self
            .0
            .exchange(WireRequest {
                provider: "github",
                endpoint: r.url.clone(),
                method: r.method.clone(),
                key: None,
                headers: r.headers.clone(),
                body: r.body.clone(),
                timeout: r.timeout,
                limit: r.max_response_bytes,
                redirects: r.follow_download_redirects,
            })
            .map_err(|_| outreach_github::transport::Failure::InvalidRequest)?;
        Ok(outreach_github::transport::Response {
            status: v.status,
            headers: v.headers,
            body: v.body,
        })
    }
}
impl<T: ReadTransport> outreach_mail::HttpTransport for Wire<T> {
    fn execute(
        &mut self,
        r: outreach_mail::HttpRequest,
    ) -> Result<outreach_mail::HttpResponse, outreach_mail::TransportError> {
        let key = r
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("x-outreach-attempt"))
            .map(|(_, v)| v.clone());
        let v = self
            .0
            .exchange(WireRequest {
                provider: "graph",
                endpoint: r.url,
                method: r.method,
                key,
                headers: r.headers,
                body: r.body.unwrap_or_default(),
                timeout: Some(std::time::Duration::from_secs(r.timeout_seconds)),
                limit: None,
                redirects: false,
            })
            .map_err(|_| outreach_mail::TransportError::Connection)?;
        Ok(outreach_mail::HttpResponse {
            status: v.status,
            headers: v.headers,
            body: v.body,
        })
    }
}
impl<T: ReadTransport> outreach_live::http::Transport for Wire<T> {
    fn send(
        &mut self,
        r: outreach_live::http::Request,
    ) -> StageResult<outreach_live::http::Response> {
        let v = self.0.exchange(WireRequest {
            provider: "mathesis",
            endpoint: r.url,
            method: r.method.into(),
            key: None,
            headers: r.headers,
            body: r.body.unwrap_or_default(),
            timeout: Some(std::time::Duration::from_secs(r.timeout_seconds)),
            limit: r.read_limit.map(|v| v as u64),
            redirects: r.follow_redirects,
        })?;
        Ok(outreach_live::http::Response {
            status: v.status,
            has_location: v.headers.keys().any(|k| k.eq_ignore_ascii_case("location")),
            body: v.body,
        })
    }
}
impl<T: ReadTransport + Send> outreach_cma::transport::Transport for Wire<T> {
    fn execute(
        &self,
        r: outreach_cma::transport::Request,
    ) -> outreach_cma::Result<outreach_cma::transport::Response> {
        let endpoint = match r.route {
            outreach_cma::transport::Route::Direct { base, token } => (base + &r.path, Some(token)),
            outreach_cma::transport::Route::Proxy { .. } => return Err(cma_error()),
        };
        let mut headers = BTreeMap::from([(
            "Authorization".into(),
            format!("Bearer {}", endpoint.1.unwrap_or_default()),
        )]);
        if let Some(key) = &r.key {
            headers.insert("Idempotency-Key".into(), key.clone());
        }
        let v = self
            .0
            .exchange(WireRequest {
                provider: "cma",
                endpoint: endpoint.0,
                method: r.method.into(),
                key: r.key,
                headers,
                body: r.body.unwrap_or_default(),
                timeout: Some(r.timeout),
                limit: Some(outreach_cma::transport::MAX_JSON_BYTES),
                redirects: false,
            })
            .map_err(|e| {
                let mut error = cma_error();
                if e.is_a("TimeoutError") || e.is_a("TimeoutExpired") {
                    error.kind = outreach_cma::ProblemKind::Deadline;
                }
                error
            })?;
        Ok(outreach_cma::transport::Response {
            status: v.status,
            headers: v.headers,
            body: v.body,
        })
    }
}
fn cma_error() -> outreach_cma::Error {
    outreach_cma::Error {
        status: None,
        body: object([]),
        kind: outreach_cma::ProblemKind::Invalid,
        request_may_have_been_sent: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct GetOnly {
        calls: usize,
    }
    impl ReadTransport for GetOnly {
        fn get(&mut self, r: WireRequest) -> StageResult<WireResponse> {
            assert_eq!(r.method, "GET", "effect escaped shadow fence");
            self.calls += 1;
            Ok(WireResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: vec![],
            })
        }
    }
    #[test]
    fn cma_connect_timeout_survives_the_shadow_read_boundary() {
        use outreach_cma::transport::{Request, Route, Transport};
        use outreach_github::transport::{self, Failure};
        struct TimedOut;
        impl transport::Transport for TimedOut {
            fn execute(&mut self, _: &transport::Request) -> Result<transport::Response, Failure> {
                Err(Failure::Timeout)
            }
        }
        let reader = LiveReads {
            http: TimedOut,
            file_contents: false,
        };
        let wire = Wire(Guard {
            reader: Arc::new(Mutex::new(reader)),
            recorder: Recorder::default(),
        });
        let result = wire.execute(Request {
            route: Route::Direct {
                base: "https://example.invalid".into(),
                token: "synthetic".into(),
            },
            path: "/api/v1/sandboxes/sbx_timeout".into(),
            method: "GET",
            body: None,
            stream: false,
            key: None,
            timeout: std::time::Duration::from_secs(15),
        });
        assert!(matches!(result, Err(e) if e.kind == outreach_cma::ProblemKind::Deadline));
    }
    #[test]
    fn live_file_content_reads_require_explicit_opt_in() {
        struct Http(usize);
        impl outreach_github::transport::Transport for Http {
            fn execute(
                &mut self,
                _: &outreach_github::transport::Request,
            ) -> Result<outreach_github::transport::Response, outreach_github::transport::Failure>
            {
                self.0 += 1;
                Ok(outreach_github::transport::Response {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: vec![],
                })
            }
        }
        let mut live = LiveReads {
            http: Http(0),
            file_contents: false,
        };
        for opt_in in [false, true] {
            live.file_contents = opt_in;
            let result = live.get(WireRequest {
                provider: "cma",
                endpoint: "https://example.invalid/api/v1/agents/agt_a/files/content?path=file"
                    .into(),
                method: "GET".into(),
                key: None,
                headers: BTreeMap::new(),
                body: vec![],
                timeout: None,
                limit: None,
                redirects: false,
            });
            assert_eq!(result.is_ok(), opt_in);
            if let Err(e) = result {
                assert_eq!(e.summary["type"], "ShadowFileContentReadsDisabled");
            }
        }
        assert_eq!(live.http.0, 1);
    }
    #[test]
    fn transport_cannot_send_any_mutation_and_records_exact_bytes() {
        let reader = Arc::new(Mutex::new(GetOnly { calls: 0 }));
        let recorder = Recorder::default();
        recorder.context("delivery", "synthetic-task");
        let guard = Guard {
            reader: reader.clone(),
            recorder: recorder.clone(),
        };
        for method in ["POST", "PUT", "PATCH", "DELETE", "HEAD", "GET"] {
            let result = guard.exchange(WireRequest {
                provider: "graph",
                endpoint: "https://example.invalid/exact?x=1".into(),
                method: method.into(),
                key: Some("original-key".into()),
                headers: BTreeMap::new(),
                body: b"exact-body".to_vec(),
                timeout: None,
                limit: None,
                redirects: false,
            });
            assert_eq!(result.is_ok(), method == "GET");
        }
        assert_eq!(reader.lock().unwrap().calls, 1);
        let actions = recorder.actions();
        assert_eq!(actions.len(), 5);
        assert_eq!(actions[0]["body_sha256"], sha256(b"exact-body"));
        assert_eq!(actions[0]["idempotency_key"], "original-key");
        assert_eq!(actions[0]["task_id"], "synthetic-task");
        assert!(
            actions
                .iter()
                .all(|a| a["sent"] == false && a["receipt"].is_null())
        );
    }
    #[test]
    fn all_merged_adapter_transports_cross_the_same_get_only_gate() {
        let reader = Arc::new(Mutex::new(GetOnly { calls: 0 }));
        let recorder = Recorder::default();
        recorder.context("delivery", "task");
        let mut wire = Wire(Guard {
            reader: reader.clone(),
            recorder: recorder.clone(),
        });
        let url = "https://example.invalid/original";
        assert!(
            outreach_mail::HttpTransport::execute(
                &mut wire,
                outreach_mail::HttpRequest {
                    method: "POST".into(),
                    url: url.into(),
                    headers: BTreeMap::new(),
                    body: Some(b"mime".to_vec()),
                    timeout_seconds: 30,
                }
            )
            .is_err()
        );
        assert!(
            outreach_github::transport::Transport::execute(
                &mut wire,
                &outreach_github::transport::Request {
                    method: "PATCH".into(),
                    url: url.into(),
                    headers: BTreeMap::new(),
                    body: b"pointer".to_vec(),
                    timeout: None,
                    max_response_bytes: None,
                    follow_download_redirects: false,
                }
            )
            .is_err()
        );
        assert!(
            outreach_live::http::Transport::send(
                &mut wire,
                outreach_live::http::Request {
                    method: "PUT",
                    url: url.into(),
                    headers: BTreeMap::new(),
                    body: Some(b"collection".to_vec()),
                    timeout_seconds: 60,
                    follow_redirects: false,
                    read_limit: None,
                }
            )
            .is_err()
        );
        assert!(
            outreach_cma::transport::Transport::execute(
                &wire,
                outreach_cma::transport::Request {
                    route: outreach_cma::transport::Route::Direct {
                        base: "https://example.invalid".into(),
                        token: "secret".into()
                    },
                    path: "/api/v1/agents/original".into(),
                    method: "DELETE",
                    key: Some("original-delete-key".into()),
                    body: None,
                    stream: false,
                    timeout: std::time::Duration::from_secs(30),
                }
            )
            .is_err()
        );
        assert_eq!(reader.lock().unwrap().calls, 0);
        let actions = recorder.actions();
        assert_eq!(actions.len(), 4);
        assert_eq!(actions[3]["idempotency_key"], "original-delete-key");
        assert!(
            !outreach_canon::canonical(&Value::Array(actions))
                .unwrap()
                .contains("secret")
        );
    }
}
