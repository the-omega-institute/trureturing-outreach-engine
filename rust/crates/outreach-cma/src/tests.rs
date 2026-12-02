use super::*;
use crate::transport::*;
use outreach_canon::{Value, canonical, parse, sha256};
use outreach_core::{
    cma::Artifact,
    object,
    sandbox_pool::{AgentResources, CmaPool},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn json(s: &str) -> Value {
    parse(s).unwrap()
}
fn response(v: Value) -> Response {
    Response {
        status: 200,
        headers: BTreeMap::new(),
        body: canonical(&v).unwrap().into_bytes(),
    }
}
struct TestCredentials(bool);
impl Credentials for TestCredentials {
    fn access_token(&self) -> Result<Option<String>> {
        Ok(self.0.then(|| "synthetic-test-token".into()))
    }
}
#[derive(Default)]
struct Clock {
    sleeps: Mutex<Vec<Duration>>,
    remaining: Option<Duration>,
}
impl TimePort for Clock {
    fn remaining(&self) -> Option<Duration> {
        self.remaining
    }
    fn sleep(&self, d: Duration) {
        self.sleeps.lock().unwrap().push(d);
    }
}
#[derive(Debug)]
struct Call {
    path: String,
    method: &'static str,
    key: Option<String>,
    body: Option<Value>,
    stream: bool,
    timeout: Duration,
    direct: bool,
}
struct Fake {
    replies: Mutex<VecDeque<Result<Response>>>,
    calls: Mutex<Vec<Call>>,
}
impl Fake {
    fn new(replies: Vec<Result<Response>>) -> Self {
        Self {
            replies: Mutex::new(replies.into()),
            calls: Mutex::new(vec![]),
        }
    }
    fn values(values: &[&str]) -> Self {
        Self::new(values.iter().map(|s| Ok(response(json(s)))).collect())
    }
}
impl Transport for Fake {
    fn execute(&self, r: Request) -> Result<Response> {
        let direct = matches!(&r.route, Route::Direct { .. });
        match &r.route {
            Route::Direct { base, token } => {
                assert_eq!(base, "https://cma.example.invalid");
                assert!(!token.is_empty());
            }
            Route::Proxy {
                service,
                via_service,
            } => {
                assert_eq!(service, "cma");
                assert_eq!(via_service.as_deref(), Some("custodian"));
            }
        }
        self.calls.lock().unwrap().push(Call {
            path: r.path,
            method: r.method,
            key: r.key,
            body: r
                .body
                .map(|b| parse(std::str::from_utf8(&b).unwrap()).unwrap()),
            stream: r.stream,
            timeout: r.timeout,
            direct,
        });
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected provider call")
    }
}
fn config(workers: usize) -> Config {
    Config {
        token_base_url: "https://cma.example.invalid".into(),
        proxy_base_url: "https://proxy.example.invalid".into(),
        base_override: None,
        service: "cma".into(),
        via_service: Some("custodian".into()),
        file_workers: workers,
    }
}
fn client(fake: Fake) -> Cma<Fake, TestCredentials, Clock> {
    Cma::new(config(4), fake, TestCredentials(true), Clock::default()).unwrap()
}
fn request_body() -> Value {
    object([
        ("name", "outreach-example".into()),
        ("prompt", "数学".into()),
    ])
}

#[test]
fn request_contract_and_original_keys_for_both_credential_routes() {
    for direct in [true, false] {
        let c = Cma::new(
            config(4),
            Fake::values(&["{}", "{}", "{}"]),
            TestCredentials(direct),
            Clock::default(),
        )
        .unwrap();
        c.write(
            "/api/v1/agents",
            "POST",
            Some(&request_body()),
            "original-create",
        )
        .unwrap();
        c.write(
            "/api/v1/agents/agt_a/stop",
            "POST",
            Some(&object([])),
            "original-stop",
        )
        .unwrap();
        c.write("/api/v1/agents/agt_a", "DELETE", None, "original-delete")
            .unwrap();
        let calls = c.transport.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|c| c.key.as_deref().unwrap())
                .collect::<Vec<_>>(),
            ["original-create", "original-stop", "original-delete"]
        );
        assert_eq!(calls[0].body, Some(request_body()));
        assert_eq!(calls[1].body, Some(object([])));
        assert_eq!(calls[2].body, None);
        assert_eq!(calls[2].method, "DELETE");
        assert_eq!(calls[0].direct, direct);
        assert!(!calls[0].stream);
        assert_eq!(
            calls[0].timeout,
            Duration::from_secs(if direct { 30 } else { 35 })
        );
    }
}
#[test]
fn writes_require_keys_and_unsafe_paths_fail_before_transport() {
    let c = client(Fake::values(&[]));
    for (path, key) in [
        ("/api/v1/agents", None),
        ("/api/v1/../secret", Some("key")),
        ("https://evil.invalid/api/v1", Some("key")),
    ] {
        assert!(c.request(path, "POST", None, key, false).is_err());
    }
    assert!(c.transport.calls.lock().unwrap().is_empty());
    let mut conf = config(4);
    conf.token_base_url = "http://cma.example.invalid".into();
    assert!(
        Cma::new(
            conf,
            Fake::values(&[]),
            TestCredentials(true),
            Clock::default()
        )
        .is_err()
    );
}
#[test]
fn errors_classify_problem_bodies_without_disclosing_them() {
    for (status, body, kind) in [
        (
            409,
            r#"{"code":"file_capacity"}"#,
            ProblemKind::FileCapacity,
        ),
        (
            422,
            r#"{"detail":"file_runtime_not_ready"}"#,
            ProblemKind::FileRuntimeNotReady,
        ),
        (404, r#"{"status":404}"#, ProblemKind::Refused),
        (
            404,
            r#"{"error":{"code":"agent_not_found"}}"#,
            ProblemKind::Gone,
        ),
        (410, r#"{}"#, ProblemKind::Gone),
        (429, r#"{"status":429}"#, ProblemKind::Refused),
    ] {
        let e = Error::refused(status, json(body));
        assert_eq!(e.kind, kind);
        let stage: outreach_core::mathesis_delivery::StageError = e.into();
        assert_eq!(stage.status(), Some(i64::from(status)));
    }
    let e = Error::refused(500, json(r#"{"detail":"private-provider-content"}"#));
    assert!(!format!("{e:?} {e}").contains("private-provider-content"));
}
#[test]
fn operation_observation_and_resource_metrics_do_not_change_admission() {
    use outreach_core::cma::Agents;
    let mut c = client(Fake::values(&[
        r#"{"id":"op_original","status":"running"}"#,
        r#"{"memory_bytes_used":12,"memory_bytes_limit":100,"memory_bytes_peak":30,"kills":2,"allocation_failures":1,"cpu_millis_limit":900}"#,
    ]));
    assert_eq!(c.operation("op_original").unwrap()["status"], "running");
    let AgentResources::Available(r) = c.resources("agt_a").unwrap() else {
        panic!()
    };
    assert_eq!(
        (
            r.memory_bytes_used,
            r.memory_bytes_limit,
            r.memory_bytes_peak,
            r.kills,
            r.allocation_failures,
            r.cpu_millis_limit
        ),
        (12, 100, 30, 2, 1, 900)
    );
    assert_eq!(
        c.transport.calls.lock().unwrap()[1].path,
        "/api/v1/agents/agt_a/resources"
    );
    assert!(
        c.transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.method == "GET")
    );
    for status in [404, 422] {
        let c = client(Fake::new(vec![Ok(Response {
            status,
            headers: BTreeMap::new(),
            body: b"{}".to_vec(),
        })]));
        assert_eq!(
            c.resource_observation("agt_retired").unwrap(),
            AgentResources::Unavailable { status }
        );
    }
    let c = client(Fake::values(&[r#"{"memory_bytes_used":true}"#]));
    assert!(c.resource_observation("agt_a").is_err());
}
fn artifact(path: &str) -> Artifact {
    Artifact {
        path: path.into(),
        bytes: 3,
        sha256: sha256(b"abc"),
    }
}
fn file_record(path: &str) -> Value {
    object([
        (
            "path",
            format!("cma/workspace/.worktrees/wt-1/{path}").into(),
        ),
        ("size_bytes", 3.into()),
        ("sha256", sha256(b"abc").into()),
        ("content_base64", "YWJj".into()),
    ])
}
const WORKTREE: &str = r#"{"worktree":{"path":"/home/cma/workspace/.worktrees/wt-1"}}"#;
#[test]
fn all_file_receipts_are_required_and_path_traversal_never_reaches_transport() {
    let good = file_record("deliverables/résult.txt");
    let c = client(Fake::new(vec![
        Ok(response(json(WORKTREE))),
        Ok(response(good.clone())),
    ]));
    assert_eq!(
        c.read_artifacts("agt_a", &[artifact("deliverables/résult.txt")])
            .unwrap(),
        vec![b"abc".to_vec()]
    );
    assert_eq!(
        c.transport.calls.lock().unwrap()[1].path,
        "/api/v1/agents/agt_a/files/content?path=cma%2Fworkspace%2F.worktrees%2Fwt-1%2Fdeliverables%2Fr%C3%A9sult.txt&max_bytes=3"
    );
    for (key, value) in [
        ("path", "elsewhere".into()),
        ("size_bytes", 4.into()),
        ("sha256", "0".repeat(64).into()),
        ("content_base64", "ZGVm".into()),
        ("content_base64", "Y WJj".into()),
        ("content_base64", "YWJj!!!!".into()),
    ] {
        let mut bad = good.clone();
        bad[key] = value;
        let c = client(Fake::new(vec![
            Ok(response(json(WORKTREE))),
            Ok(response(bad)),
        ]));
        assert!(
            c.read_artifacts("agt_a", &[artifact("deliverables/résult.txt")])
                .is_err(),
            "{key}"
        );
    }
    for path in [
        "",
        "../secret",
        "/home/secret",
        "a//b",
        "a/./b",
        "a/../../b",
    ] {
        let c = client(Fake::values(&[]));
        assert!(c.read_artifacts("agt_a", &[artifact(path)]).is_err());
        assert!(c.transport.calls.lock().unwrap().is_empty());
    }
    for path in ["/etc/data", "relative/data", "/home/a/../data"] {
        let c = client(Fake::new(vec![Ok(response(object([(
            "worktree",
            object([("path", path.into())]),
        )])))]));
        assert!(c.read_artifacts("agt_a", &[artifact("a")]).is_err());
    }
}
#[test]
fn file_capacity_retries_only_twice_and_runtime_not_ready_returns_original_problem() {
    let refusal = || {
        Ok(Response {
            status: 409,
            headers: BTreeMap::new(),
            body: br#"{"code":"file_capacity"}"#.to_vec(),
        })
    };
    let c = client(Fake::new(vec![
        Ok(response(json(WORKTREE))),
        refusal(),
        refusal(),
        Ok(response(file_record("a"))),
    ]));
    c.read_artifacts("agt_a", &[artifact("a")]).unwrap();
    assert_eq!(
        *c.time.sleeps.lock().unwrap(),
        [Duration::from_secs(3), Duration::from_secs(10)]
    );
    let c = client(Fake::new(vec![
        Ok(response(json(WORKTREE))),
        refusal(),
        refusal(),
        refusal(),
    ]));
    assert_eq!(
        c.read_artifacts("agt_a", &[artifact("a")])
            .unwrap_err()
            .kind,
        ProblemKind::FileCapacity
    );
    assert_eq!(c.transport.calls.lock().unwrap().len(), 4);
    let c = client(Fake::new(vec![
        Ok(response(json(WORKTREE))),
        Ok(Response {
            status: 422,
            headers: BTreeMap::new(),
            body: br#"{"code":"file_runtime_not_ready"}"#.to_vec(),
        }),
    ]));
    assert_eq!(
        c.read_artifacts("agt_a", &[artifact("a")])
            .unwrap_err()
            .kind,
        ProblemKind::FileRuntimeNotReady
    );
    assert!(c.time.sleeps.lock().unwrap().is_empty());
    let c = Cma::new(
        config(4),
        Fake::new(vec![Ok(response(json(WORKTREE))), refusal()]),
        TestCredentials(true),
        Clock {
            remaining: Some(Duration::from_secs(2)),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(c.read_artifacts("agt_a", &[artifact("a")]).is_err());
    assert!(c.time.sleeps.lock().unwrap().is_empty());
}
struct Concurrent {
    barrier: Barrier,
    active: AtomicUsize,
    peak: AtomicUsize,
    reads: AtomicUsize,
}
impl Transport for Concurrent {
    fn execute(&self, r: Request) -> Result<Response> {
        if !r.path.contains("/files/content?") {
            return Ok(response(json(WORKTREE)));
        }
        let n = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(n, Ordering::SeqCst);
        self.barrier.wait(); // first pair cannot complete without real overlap
        let index = self.reads.fetch_add(1, Ordering::SeqCst);
        self.active.fetch_sub(1, Ordering::SeqCst);
        assert!(index < 8);
        let start = r.path.find("%2Ff").unwrap() + 4;
        let path = format!("f{}", &r.path[start..r.path.find("&max_bytes").unwrap()]);
        use base64::{Engine, engine::general_purpose::STANDARD};
        let raw = format!("{}xx", path.strip_prefix('f').unwrap());
        let mut record = file_record(&path);
        record["sha256"] = sha256(raw.as_bytes()).into();
        record["content_base64"] = STANDARD.encode(raw).into();
        Ok(response(record))
    }
}
#[test]
fn one_result_reads_files_concurrently_with_a_hard_worker_bound() {
    let t = Concurrent {
        barrier: Barrier::new(2),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        reads: AtomicUsize::new(0),
    };
    let c = Cma::new(config(2), t, TestCredentials(true), Clock::default()).unwrap();
    let artifacts = (0..8)
        .map(|i| Artifact {
            path: format!("f{i}"),
            bytes: 3,
            sha256: sha256(format!("{i}xx").as_bytes()),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        c.read_artifacts("agt_a", &artifacts).unwrap(),
        (0..8)
            .map(|i| format!("{i}xx").into_bytes())
            .collect::<Vec<_>>()
    );
    assert_eq!(c.transport.peak.load(Ordering::SeqCst), 2);
}
#[test]
fn retirement_requests_then_confirms_later_without_sleep_or_repeating_accepted_writes() {
    let c = client(Fake::values(&[
        r#"{"status":"ready"}"#,
        r#"{"status":"stopping"}"#,
        r#"{"status":"stopping"}"#,
        r#"{"status":"stopped"}"#,
        r#"{"status":"deleted"}"#,
        r#"{"status":"stopped"}"#,
        r#"{"status":"deleted"}"#,
    ]));
    let run = |p: &Value| {
        c.retire_agent("agt_a", "original", None, None, p, &100.into())
            .unwrap()
    };
    let a = run(&object([]));
    assert_eq!(a["stop_outcome"], "accepted");
    assert_eq!(a["deleted"], false);
    let b = run(&a);
    assert_eq!(b["status"], "stopping");
    let d = run(&b);
    assert_eq!(d["delete_outcome"], "accepted");
    assert_eq!(d["deleted"], false);
    let e = run(&d);
    assert_eq!(e["deleted"], false);
    let f = run(&e);
    assert_eq!(f["deleted"], true);
    let calls = c.transport.calls.lock().unwrap();
    let writes = calls
        .iter()
        .filter(|c| c.method != "GET")
        .collect::<Vec<_>>();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0].key.as_deref(), Some("original-stop"));
    assert_eq!(writes[1].key.as_deref(), Some("original-delete"));
    assert!(c.time.sleeps.lock().unwrap().is_empty());
}
#[test]
fn accepted_delete_observes_unlisted_handle_and_24_hour_check_clears_on_gone() {
    let c = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"stopped"}"#))),
        Ok(Response {
            status: 404,
            headers: BTreeMap::new(),
            body: br#"{"status":404}"#.to_vec(),
        }),
        Ok(Response {
            status: 404,
            headers: BTreeMap::new(),
            body: br#"{"code":"agent_not_found"}"#.to_vec(),
        }),
    ]));
    let previous = json(r#"{"delete_outcome":"accepted","cleanup_started_at":0}"#);
    let a = c
        .retire_agent("agt_a", "original", None, None, &previous, &86400.into())
        .unwrap();
    assert!(a["operator_check"].is_object());
    let b = c
        .retire_agent("agt_a", "original", None, None, &a, &86401.into())
        .unwrap();
    assert_eq!(b["deleted"], false);
    assert!(b["operator_check"].is_object());
    let d = c
        .retire_agent("agt_a", "original", None, None, &b, &86402.into())
        .unwrap();
    assert_eq!(d["deleted"], true);
    assert!(d.get("operator_check").is_none());
    assert!(
        c.transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.method == "GET")
    );
}
fn sweep<'a>(
    previous: &'a Value,
    finished: &'a BTreeSet<String>,
    tasks: &'a BTreeSet<String>,
    now: &'a Value,
) -> crate::retirement::Sweep<'a> {
    crate::retirement::Sweep {
        agent: None,
        sandbox: "sbx_a",
        key: "original",
        previous,
        dead_ok: true,
        finished,
        task_ids: tasks,
        max_deletions: Some(8),
        sweep_owned: true,
        now,
    }
}
#[test]
fn sandbox_retirement_preserves_foreign_agents_workspaces_and_uncertain_keys() {
    let empty = BTreeSet::new();
    let previous = object([]);
    let now = 100.into();
    let c = client(Fake::values(&[
        r#"{"status":"active"}"#,
        r#"{"items":[{"id":"agt_foreign","name":"human","status":"ready"}]}"#,
    ]));
    let r = c
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &now))
        .unwrap();
    assert_eq!(r["foreign_agents"], json(r#"["agt_foreign"]"#));
    assert!(r["operator_check"].is_object());
    assert!(
        c.transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.method == "GET")
    );
    let c = client(Fake::values(&[
        r#"{"status":"active"}"#,
        r#"{"items":[]}"#,
        r#"{"items":[{},{}]}"#,
    ]));
    assert_eq!(
        c.cleanup_sandbox(sweep(&previous, &empty, &empty, &now))
            .unwrap()["sandbox_retired"],
        false
    );
    let c = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"active"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"items":[{}]}"#))),
        Err(Error::transport()),
        Ok(response(json(r#"{"status":"retiring"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"items":[{}]}"#))),
        Ok(response(json(r#"{"status":"active"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"items":[{}]}"#))),
        Ok(response(object([]))),
        Ok(response(json(r#"{"status":"retired"}"#))),
    ]));
    let a = c
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &now))
        .unwrap();
    assert_eq!(a["sandbox_delete_requested"], true);
    let b = c.cleanup_sandbox(sweep(&a, &empty, &empty, &now)).unwrap();
    assert_eq!(b["sandbox_retired"], false);
    let d = c.cleanup_sandbox(sweep(&b, &empty, &empty, &now)).unwrap();
    assert_eq!(d["sandbox_delete_outcome"], "accepted");
    assert_eq!(
        c.cleanup_sandbox(sweep(&d, &empty, &empty, &now)).unwrap()["sandbox_retired"],
        true
    );
    let calls = c.transport.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter_map(|c| c.key.as_deref())
            .collect::<Vec<_>>(),
        ["original-sandbox-delete", "original-sandbox-delete"]
    );
}
#[test]
fn saved_accepted_cleanup_is_reconciled_when_retired_sandbox_inventory_omits_it() {
    let previous = json(
        r#"{"agent_cleanup":[{"agent_id":"agt_a","delete_outcome":"accepted","cleanup_started_at":0}]}"#,
    );
    let c = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"retired"}"#))),
        Ok(Response {
            status: 404,
            headers: BTreeMap::new(),
            body: br#"{"code":"agent_not_found"}"#.to_vec(),
        }),
    ]));
    let empty = BTreeSet::new();
    let r = c
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &100.into()))
        .unwrap();
    assert_eq!(r["sandbox_retired"], true);
    assert_eq!(r["agent_cleanup"][0]["deleted"], true);
    assert_eq!(
        c.transport.calls.lock().unwrap()[1].path,
        "/api/v1/agents/agt_a"
    );
}
#[test]
fn full_dead_inventory_pages_are_bounded_and_pending_cursor_prevents_sandbox_delete() {
    let mut replies = vec![Ok(response(json(r#"{"status":"active"}"#)))];
    for n in 0..21 {
        replies.push(Ok(response(object([
            ("items", Value::Array(vec![])),
            ("next", format!("cursor {n}").into()),
        ]))));
    }
    let c = client(Fake::new(replies));
    let empty = BTreeSet::new();
    let r = c
        .cleanup_sandbox(sweep(&object([]), &empty, &empty, &100.into()))
        .unwrap();
    assert_eq!(r["agent_inventory_pending"], true);
    let calls = c.transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 22);
    assert!(calls.last().unwrap().path.ends_with("cursor=cursor+19"));
    assert!(calls.iter().all(|c| c.method == "GET"));
}

#[test]
fn uncertain_agent_writes_replay_original_key_without_spending_refusal_attempts() {
    let c = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"ready"}"#))),
        Err(Error::transport()),
        Ok(response(json(r#"{"status":"ready"}"#))),
        Ok(response(json(r#"{"status":"stopped"}"#))),
        Ok(response(json(r#"{"status":"stopped"}"#))),
        Err(Error::transport()),
        Ok(response(json(r#"{"status":"stopped"}"#))),
        Ok(response(object([]))),
        Ok(response(json(r#"{"status":"deleted"}"#))),
    ]));
    let a = c
        .retire_agent("agt_a", "original", None, None, &object([]), &100.into())
        .unwrap();
    assert_eq!(a["stop_outcome"], "uncertain");
    let b = c
        .retire_agent(
            "agt_a",
            "replacement-must-not-be-used",
            None,
            None,
            &a,
            &101.into(),
        )
        .unwrap();
    assert_eq!(b["stop_outcome"], "accepted");
    let d = c
        .retire_agent("agt_a", "original", None, None, &b, &102.into())
        .unwrap();
    assert_eq!(d["delete_outcome"], "uncertain");
    let e = c
        .retire_agent(
            "agt_a",
            "replacement-must-not-be-used",
            None,
            None,
            &d,
            &103.into(),
        )
        .unwrap();
    assert_eq!(e["delete_outcome"], "accepted");
    let f = c
        .retire_agent("agt_a", "original", None, None, &e, &104.into())
        .unwrap();
    assert_eq!(f["deleted"], true);
    let calls = c.transport.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter_map(|c| c.key.as_deref())
            .collect::<Vec<_>>(),
        [
            "original-stop",
            "original-stop",
            "original-delete",
            "original-delete"
        ]
    );
    assert!(c.time.sleeps.lock().unwrap().is_empty());
}
#[test]
fn cleanup_refusals_have_three_attempt_budget_but_observations_do_not() {
    let mut replies = vec![];
    for _ in 0..3 {
        replies.push(Ok(response(json(r#"{"status":"active"}"#))));
        replies.push(Ok(response(json(
            r#"{"items":[{"id":"agt_a","status":"failed"}]}"#,
        ))));
        replies.push(Ok(Response {
            status: 409,
            headers: BTreeMap::new(),
            body: br#"{"code":"agent_not_ready"}"#.to_vec(),
        }));
        replies.push(Ok(Response {
            status: 409,
            headers: BTreeMap::new(),
            body: br#"{"code":"retry_later"}"#.to_vec(),
        }));
    }
    let c = client(Fake::new(replies));
    let empty = BTreeSet::new();
    let owned = ["agt_a".to_owned()].into_iter().collect();
    let mut r = object([]);
    for _ in 0..3 {
        r = c
            .cleanup_sandbox(sweep(&r, &owned, &empty, &100.into()))
            .unwrap();
    }
    assert_eq!(r["agent_cleanup"][0]["cleanup_attempts"], 3);
    assert!(r["operator_check"].is_object());
    let calls = c.transport.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|c| c.method == "DELETE")
            .filter_map(|c| c.key.as_deref())
            .collect::<Vec<_>>(),
        [
            "original-agent-agt_a-delete",
            "original-agent-agt_a-retry-1-delete",
            "original-agent-agt_a-retry-2-delete"
        ]
    );
}

#[test]
fn result_order_is_input_order_and_finished_partial_reads_never_escape_failure() {
    let good = file_record("a");
    let c = Cma::new(
        config(1),
        Fake::new(vec![
            Ok(response(json(WORKTREE))),
            Ok(response(good)),
            Ok(response(object([]))),
        ]),
        TestCredentials(true),
        Clock::default(),
    )
    .unwrap();
    assert!(
        c.read_artifacts("agt_a", &[artifact("a"), artifact("b")])
            .is_err()
    );
    assert_eq!(c.transport.calls.lock().unwrap().len(), 3);
}
#[test]
fn retiring_stops_at_agent_budget_and_retains_unknown_foreign_work() {
    let c = client(Fake::values(&[
        r#"{"status":"active"}"#,
        r#"{"items":[{"id":"agt_a","status":"ready"},{"id":"agt_b","status":"ready"}]}"#,
    ]));
    let owned = ["agt_a".into(), "agt_b".into()].into_iter().collect();
    let empty = BTreeSet::new();
    let prev = object([]);
    let now = 100.into();
    let mut i = sweep(&prev, &owned, &empty, &now);
    i.max_deletions = Some(0);
    let r = c.cleanup_sandbox(i).unwrap();
    assert_eq!(r["_agent_deletions"], 0);
    assert_eq!(r["owned_agents_pending"], json(r#"["agt_a","agt_b"]"#));
    let c = client(Fake::values(&[
        r#"{"status":"active"}"#,
        r#"{"items":[{"status":"working"}]}"#,
    ]));
    let r = c
        .cleanup_sandbox(sweep(&prev, &empty, &empty, &now))
        .unwrap();
    assert_eq!(r["sandbox_retired"], false);
    assert!(r["operator_check"].is_object());
    assert_eq!(c.transport.calls.lock().unwrap().len(), 2);
}
#[test]
fn task_cleanup_reconciles_owned_sandbox_for_routing_404_but_never_sweeps_other_task() {
    use outreach_core::cma::RetireIntent;
    let c = client(Fake::new(vec![
        Ok(Response {
            status: 404,
            headers: BTreeMap::new(),
            body: br#"{"status":404}"#.to_vec(),
        }),
        Ok(response(json(r#"{"status":"active"}"#))),
        Ok(response(json(
            r#"{"items":[{"id":"agt_other","name":"outreach-other","status":"working"}]}"#,
        ))),
    ]));
    let r = c
        .retire_task(&RetireIntent {
            agent: "agt_original".into(),
            key: "original".into(),
            owned_sandbox: Some("sbx_a".into()),
            sweep_owned: false,
            task_ids: ["other".into()].into_iter().collect(),
            previous: object([]),
            now: 100.into(),
        })
        .unwrap();
    assert_eq!(r["status"], "routing-404");
    assert!(r["operator_check"].is_object());
    assert!(r.get("_agent_deletions").is_none());
    assert!(
        c.transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.method == "GET")
    );
}

/// A synthetic saver records that the actual core forced-save fence precedes
/// provider invocation. This exercises CmaPool through core, not a raw helper.
struct Saver {
    saved: std::sync::Arc<AtomicUsize>,
}
impl outreach_core::mathesis_delivery::DeliveryServices for Saver {
    fn ledger_tag(&self) -> &str {
        "synthetic"
    }
    fn save_forced(
        &mut self,
        tables: &Value,
    ) -> outreach_core::mathesis_delivery::StageResult<outreach_core::persistence::SavedSnapshot>
    {
        self.saved.fetch_add(1, Ordering::SeqCst);
        Ok(outreach_core::persistence::SavedSnapshot {
            generation: 1,
            digest: outreach_canon::digest(tables)?,
        })
    }
    fn save(&mut self, _: &Value) -> outreach_core::mathesis_delivery::StageResult<()> {
        Ok(())
    }
    fn source(
        &mut self,
        _: &Value,
    ) -> outreach_core::mathesis_delivery::StageResult<outreach_core::mathesis_delivery::SourceFile>
    {
        unreachable!()
    }
    fn allow(&mut self, _: &str, _: &str) -> bool {
        true
    }
    fn queue_public_link(
        &mut self,
        _: outreach_core::persistence::Persisted<outreach_core::mathesis_delivery::LinkIntent>,
    ) -> outreach_core::mathesis_delivery::StageResult<Value> {
        unreachable!()
    }
}
struct FencedTransport {
    saved: std::sync::Arc<AtomicUsize>,
    fake: Fake,
}
impl Transport for FencedTransport {
    fn execute(&self, r: Request) -> Result<Response> {
        assert_eq!(self.saved.load(Ordering::SeqCst), 1);
        self.fake.execute(r)
    }
}
#[test]
fn actual_pool_lifecycle_consumes_the_core_checkpointed_intent() {
    use outreach_core::{
        Environment, ingest::Replay, persistence::Ledger, sandbox_pool::SandboxPool,
    };
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &|_| Ok(Value::Null),
    };
    let mut replay = Replay::new(
        object([
            ("tasks", object([("rows", Value::Array(vec![]))])),
            ("pipeline_state", object([("rows", Value::Array(vec![]))])),
        ]),
        0,
        100.,
        &env,
        &|_| unreachable!(),
    );
    let mut pool = SandboxPool::restored(json(
        r#"{"entries":[{"sandbox_id":"sbx_a","state":"active"}],"failed":[],"available":["sbx_a"],"attempted":[],"observed":{"sbx_a":{"status":"active"}}}"#,
    ));
    let saved = std::sync::Arc::new(AtomicUsize::new(0));
    let mut ledger = Ledger::new(Saver {
        saved: saved.clone(),
    });
    let t = FencedTransport {
        saved,
        fake: Fake::values(&[r#"{"status":"pausing"}"#]),
    };
    let mut c = Cma::new(config(4), t, TestCredentials(true), Clock::default()).unwrap();
    pool.transition(&mut replay, &mut c, &mut ledger, "sbx_a", "pause")
        .unwrap();
    let calls = c.transport.fake.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].path, "/api/v1/sandboxes/sbx_a/pause");
    assert_eq!(calls[0].key.as_deref(), Some("outreach-pool-pause-sbx_a-1"));
    assert_eq!(calls[0].body, None);
    assert_eq!(pool.runtime["entries"][0]["state"], "pausing");
}

#[test]
fn credential_echoes_are_redacted_before_private_errors_cross_into_core() {
    let c=client(Fake::new(vec![Ok(Response {status:409,headers:BTreeMap::new(),body:br#"{"code":"file_capacity","detail":"synthetic-test-token","token":"synthetic-proxy-secret"}"#.to_vec()})]));
    let e = c.get("/api/v1/agents/agt_a").unwrap_err();
    assert_eq!(e.kind, ProblemKind::FileCapacity);
    let stage: outreach_core::mathesis_delivery::StageError = e.into();
    let text = canonical(&stage.summary).unwrap();
    assert!(!text.contains("synthetic-test-token"));
    assert!(!text.contains("synthetic-proxy-secret"));
    assert!(text.contains("file_capacity"));
    let c = Cma::new(
        config(4),
        Fake::values(&[]),
        TestCredentials(true),
        Clock {
            remaining: Some(Duration::ZERO),
            ..Default::default()
        },
    )
    .unwrap();
    let stage: outreach_core::mathesis_delivery::StageError =
        c.get("/api/v1/agents/agt_a").unwrap_err().into();
    assert!(stage.is_a("TimeoutError"));
    assert!(c.transport.calls.lock().unwrap().is_empty());
}
