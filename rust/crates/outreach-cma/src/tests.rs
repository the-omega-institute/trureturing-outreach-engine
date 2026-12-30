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
    fn monotonic(&self) -> f64 {
        self.sleeps
            .lock()
            .unwrap()
            .iter()
            .sum::<Duration>()
            .as_secs_f64()
    }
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
    Cma::new(config(1), fake, TestCredentials(true), Clock::default()).unwrap()
}

#[test]
fn pool_poll_uses_injected_clock_and_caps_direct_and_proxy_reads() {
    for direct in [true, false] {
        for (cap, remaining, expected) in [(7., None, 7.), (60., Some(3.), 3.), (0., None, 0.)] {
            let mut c = Cma::new(
                config(1),
                Fake::values(&[r#"{"status":"reviving"}"#]),
                TestCredentials(direct),
                Clock {
                    remaining: remaining.map(Duration::from_secs_f64),
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(c.poll_time().unwrap(), (0., remaining));
            c.poll_sleep(5.).unwrap();
            assert_eq!(c.poll_time().unwrap().0, 5.);
            let result = c.sandbox_with_timeout("sbx_test", cap);
            let calls = c.transport.calls.lock().unwrap();
            if expected == 0. {
                assert!(result.is_err());
                assert!(calls.is_empty());
            } else {
                assert_eq!(result.unwrap()["status"], "reviving");
                assert_eq!(calls[0].timeout, Duration::from_secs_f64(expected));
                assert_eq!(calls[0].method, "GET");
                assert!(calls[0].key.is_none());
            }
        }
    }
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
            config(1),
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
    let mut conf = config(1);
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
fn operation_observation_and_resource_metrics_use_bounded_gets() {
    use outreach_core::cma::Agents;
    let mut c = client(Fake::values(&[
        r#"{"id":"op_original","status":"running"}"#,
        r#"{"sandbox_id":"sbx_test","memory_bytes_used":12,"memory_bytes_limit":100,"memory_bytes_peak":30,"kills":2,"allocation_failures":1,"cpu_millis_limit":900}"#,
    ]));
    assert_eq!(c.operation("op_original").unwrap()["status"], "running");
    let AgentResources::Available(r) = c.resources("agt_a") else {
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
        (Some(12), Some(100), Some(30), Some(2), Some(1), Some(900))
    );
    assert_eq!(
        c.transport.calls.lock().unwrap()[1].path,
        "/api/v1/agents/agt_a/resources"
    );
    assert_eq!(
        c.transport.calls.lock().unwrap()[1].timeout,
        Duration::from_secs(2)
    );
    assert!(
        c.transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|c| c.method == "GET")
    );
    for status in [404, 410, 422] {
        let c = client(Fake::new(vec![Ok(Response {
            status,
            headers: BTreeMap::new(),
            body: b"{}".to_vec(),
        })]));
        assert_eq!(
            c.resource_observation("agt_retired"),
            AgentResources::Unavailable { status }
        );
    }
    let c = client(Fake::values(&[r#"{"memory_bytes_used":true}"#]));
    assert_eq!(
        c.resource_observation("agt_a"),
        AgentResources::Unknown { status: None }
    );
}
#[test]
fn resources_allow_null_fields_and_never_fail_a_tick() {
    let mut c = client(Fake::values(&[
        r#"{"sandbox_id":"sbx_test","memory_bytes_used":null,"memory_bytes_limit":null,"memory_bytes_peak":null,"kills":null,"allocation_failures":null,"cpu_millis_limit":null}"#,
    ]));
    let AgentResources::Available(r) = c.resources("agt_a") else {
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
        (None, None, None, None, None, None)
    );
    for status in [500, 502, 503, 504] {
        let mut c = client(Fake::new(vec![Ok(Response {
            status,
            headers: BTreeMap::new(),
            body: b"server failure".to_vec(),
        })]));
        assert_eq!(
            c.resources("agt_a"),
            AgentResources::Unknown {
                status: Some(status)
            }
        );
    }
    for body in [
        b"{bad".to_vec(),
        b"[]".to_vec(),
        br#"{"memory_bytes_used":0,"memory_bytes_limit":100,"memory_bytes_peak":null,"cpu_millis_limit":null,"kills":null,"allocation_failures":null}"#.to_vec(),
        br#"{"kills":-1}"#.to_vec(),
        br#"{"memory_bytes_used":0,"memory_bytes_limit":100,"memory_bytes_peak":null,"cpu_millis_limit":null,"kills":null}"#.to_vec(),
    ] {
        let mut c = client(Fake::new(vec![Ok(Response {
            status: 200,
            headers: BTreeMap::new(),
            body,
        })]));
        assert_eq!(
            c.resources("agt_a"),
            AgentResources::Unknown { status: None }
        );
    }
    let mut c = client(Fake::new(vec![Err(Error::transport())]));
    assert_eq!(
        c.resources("agt_a"),
        AgentResources::Unknown { status: None }
    );
    assert_eq!(
        c.resources("invalid/agent"),
        AgentResources::Unknown { status: None }
    );
}

#[test]
fn only_the_selected_transport_origin_is_required() {
    let mut direct = config(1);
    direct.proxy_base_url.clear();
    client_with_config(direct, true).discover().unwrap();
    let mut proxy = config(1);
    proxy.token_base_url.clear();
    proxy.proxy_base_url.clear(); // NyxID owns the service origin.
    proxy.base_override = Some("http://unused.invalid".into());
    client_with_config(proxy, false).discover().unwrap();
    let mut overridden = config(1);
    overridden.token_base_url.clear();
    overridden.base_override = Some("https://cma.example.invalid".into());
    client_with_config(overridden, true).discover().unwrap();
}
fn client_with_config(config: Config, direct: bool) -> Cma<Fake, TestCredentials, Clock> {
    Cma::new(
        config,
        Fake::values(&["{}"]),
        TestCredentials(direct),
        Clock::default(),
    )
    .unwrap()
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
        config(1),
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
#[test]
fn sequential_reads_per_agent_and_across_agents_by_default() {
    let settings = Config::from_settings(&object([])).unwrap();
    assert_eq!(settings.file_workers, 1);
    let c = client(Fake::new(
        (0..2)
            .flat_map(|_| {
                [
                    Ok(response(json(WORKTREE))),
                    Ok(response(file_record("a"))),
                    Ok(response(file_record("b"))),
                ]
            })
            .collect(),
    ));
    let start = Barrier::new(2);
    std::thread::scope(|scope| {
        for agent in ["agt_a", "agt_b"] {
            let c = &c;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                assert_eq!(
                    c.read_artifacts(agent, &[artifact("a"), artifact("b")])
                        .unwrap(),
                    vec![b"abc".to_vec(), b"abc".to_vec()]
                );
            });
        }
    });
    let calls = c.transport.calls.lock().unwrap();
    for batch in calls.chunks_exact(3) {
        let agent_path = &batch[0].path;
        assert!(!agent_path.contains("files/content"));
        assert!(
            batch[1]
                .path
                .starts_with(&format!("{agent_path}/files/content?"))
        );
        assert!(batch[1].path.contains("%2Fa&"));
        assert!(
            batch[2]
                .path
                .starts_with(&format!("{agent_path}/files/content?"))
        );
        assert!(batch[2].path.contains("%2Fb&"));
    }
    assert_ne!(calls[0].path, calls[3].path);
}

#[test]
fn abort_on_first_failure_or_exhausted_file_capacity() {
    for status in [409, 429, 422] {
        let capacity = status != 422;
        let failure = || {
            Ok(Response {
                status,
                headers: BTreeMap::new(),
                body: if capacity {
                    br#"{"code":"file_capacity"}"#.to_vec()
                } else {
                    br#"{"code":"file_runtime_not_ready"}"#.to_vec()
                },
            })
        };
        let mut replies = vec![Ok(response(json(WORKTREE))), failure()];
        if capacity {
            replies.extend([failure(), failure()]);
        }
        let c = client(Fake::new(replies));
        let e = c
            .read_artifacts("agt_a", &[artifact("a"), artifact("b"), artifact("c")])
            .unwrap_err();
        assert_eq!(
            e.kind,
            if capacity {
                ProblemKind::FileCapacity
            } else {
                ProblemKind::FileRuntimeNotReady
            }
        );
        let calls = c.transport.calls.lock().unwrap();
        assert_eq!(calls.len(), if capacity { 4 } else { 2 });
        assert!(calls[1..].iter().all(|call| call.path.contains("%2Fa&")));
    }
    let c = client(Fake::new(vec![
        Ok(response(json(WORKTREE))),
        Ok(response(object([]))),
    ]));
    assert!(
        c.read_artifacts("agt_a", &[artifact("a"), artifact("b")])
            .is_err()
    );
    assert_eq!(c.transport.calls.lock().unwrap().len(), 2);
}

#[test]
fn artifact_batch_bytes_are_bounded_before_any_read() {
    let c = client(Fake::values(&[]));
    let mut a = artifact("a");
    a.bytes = 30 * 1024 * 1024;
    assert!(c.read_artifacts("agt_a", &[a, artifact("b")]).is_err());
    assert!(c.transport.calls.lock().unwrap().is_empty());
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
fn stalled_retirement_requires_fresh_action_before_inventory_or_deletion() {
    let empty = BTreeSet::new();
    let previous = json(r#"{"require_retire_action":true}"#);
    let now = 100.into();
    let c = client(Fake::values(&[
        r#"{"status":"reviving","lifecycle":{"result":{"actions":[]},"actions":["retire"]}}"#,
    ]));
    let retained = c
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &now))
        .unwrap();
    assert_eq!(retained["sandbox_retired"], false);
    assert_eq!(
        retained["reason"],
        "CMA lifecycle does not advertise retire"
    );
    assert_eq!(c.transport.calls.lock().unwrap().len(), 1);
    let c = client(Fake::values(&[
        r#"{"status":"reviving","lifecycle":{"result":{"actions":["observe","retire"]}}}"#,
        r#"{"items":[{"id":"agt_synthetic_foreign","status":"ready"}]}"#,
    ]));
    let retained = c
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &now))
        .unwrap();
    assert_eq!(retained["sandbox_retired"], false);
    assert!(retained["operator_check"].is_object());
    assert!(
        c.transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| call.method == "GET")
    );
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
fn accepted_sandbox_delete_followed_by_gone_completes_without_operator_check() {
    for status in [404, 410] {
        let c = client(Fake::new(vec![
            Ok(response(json(r#"{"status":"active"}"#))),
            Ok(response(json(r#"{"items":[]}"#))),
            Ok(response(json(r#"{"items":[{}]}"#))),
            Ok(response(object([]))),
            Ok(Response {
                status,
                headers: BTreeMap::new(),
                body: br#"{"code":"sandbox_not_found"}"#.to_vec(),
            }),
        ]));
        let empty = BTreeSet::new();
        let a = c
            .cleanup_sandbox(sweep(&object([]), &empty, &empty, &100.into()))
            .unwrap();
        assert_eq!(a["sandbox_delete_outcome"], "accepted");
        let b = c
            .cleanup_sandbox(sweep(&a, &empty, &empty, &101.into()))
            .unwrap();
        assert_eq!(b["sandbox_retired"], true);
        assert_eq!(b["sandbox_gone"], true);
        assert!(b.get("operator_check").is_none());
        assert_eq!(c.transport.calls.lock().unwrap().len(), 5);
    }
}

#[test]
fn accepted_sandbox_delete_still_active_replays_original_key_until_wait_bound() {
    let mut replies = vec![];
    for _ in 0..2 {
        replies.extend(
            Fake::values(&[
                r#"{"status":"active"}"#,
                r#"{"items":[]}"#,
                r#"{"items":[{}]}"#,
                r#"{}"#,
            ])
            .replies
            .into_inner()
            .unwrap(),
        );
    }
    replies.extend(
        Fake::values(&[
            r#"{"status":"active"}"#,
            r#"{"items":[]}"#,
            r#"{"items":[{}]}"#,
        ])
        .replies
        .into_inner()
        .unwrap(),
    );
    let c = client(Fake::new(replies));
    let empty = BTreeSet::new();
    let a = c
        .cleanup_sandbox(sweep(&object([]), &empty, &empty, &100.into()))
        .unwrap();
    let replay_at = 101.into();
    let mut i = sweep(&a, &empty, &empty, &replay_at);
    i.key = "replacement-must-not-be-used";
    let b = c.cleanup_sandbox(i).unwrap();
    assert_eq!(b["sandbox_delete_started_at"], 100);
    assert!(b.get("operator_check").is_none());
    assert!(b.get("sandbox_delete_attempts").is_none());
    let d = c
        .cleanup_sandbox(sweep(&b, &empty, &empty, &86500.into()))
        .unwrap();
    assert!(d["operator_check"].is_object());
    let calls = c.transport.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter_map(|c| c.key.as_deref())
            .collect::<Vec<_>>(),
        ["original-sandbox-delete", "original-sandbox-delete"]
    );
    assert!(c.time.sleeps.lock().unwrap().is_empty());
}

#[test]
fn gateway_write_failures_keep_original_keys_and_deterministic_sandbox_refusal_clears_them() {
    for status in [502, 504] {
        for action in ["stop", "delete"] {
            let state = if action == "stop" { "ready" } else { "stopped" };
            let c = client(Fake::new(vec![
                Ok(response(object([("status", state.into())]))),
                Ok(Response {
                    status,
                    headers: BTreeMap::new(),
                    body: br#"{"code":"agent_not_found"}"#.to_vec(),
                }),
                Ok(response(object([("status", state.into())]))),
                Ok(response(object([]))),
            ]));
            let a = c
                .retire_agent("agt_a", "original", None, None, &object([]), &100.into())
                .unwrap();
            assert_eq!(a[format!("{action}_outcome")], "uncertain");
            assert_eq!(a[format!("{action}_key")], format!("original-{action}"));
            c.retire_agent("agt_a", "replacement", None, None, &a, &101.into())
                .unwrap();
            let calls = c.transport.calls.lock().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter_map(|c| c.key.as_deref())
                    .collect::<Vec<_>>(),
                [format!("original-{action}"), format!("original-{action}")]
            );
        }
        let mut replies = vec![];
        for code in [status, 422] {
            replies.extend(
                Fake::values(&[
                    r#"{"status":"active"}"#,
                    r#"{"items":[]}"#,
                    r#"{"items":[{}]}"#,
                ])
                .replies
                .into_inner()
                .unwrap(),
            );
            replies.push(Ok(Response {
                status: code,
                headers: BTreeMap::new(),
                body: b"{}".to_vec(),
            }));
        }
        let c = client(Fake::new(replies));
        let empty = BTreeSet::new();
        let a = c
            .cleanup_sandbox(sweep(&object([]), &empty, &empty, &100.into()))
            .unwrap();
        assert_eq!(a["sandbox_delete_outcome"], "uncertain");
        let replay_at = 101.into();
        let mut i = sweep(&a, &empty, &empty, &replay_at);
        i.key = "replacement";
        let b = c.cleanup_sandbox(i).unwrap();
        for key in [
            "sandbox_delete_outcome",
            "sandbox_delete_key",
            "sandbox_transport_error",
        ] {
            assert!(b.get(key).is_none());
        }
        assert_eq!(b["sandbox_delete_requested"], false);
        assert_eq!(b["sandbox_delete_attempts"], 1);
        assert_eq!(
            c.transport
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter_map(|c| c.key.as_deref())
                .collect::<Vec<_>>(),
            ["original-sandbox-delete", "original-sandbox-delete"]
        );
    }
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
fn slot_is_live(cleanup: &Value) -> bool {
    outreach_core::sandbox_pool::live_reference(
        &object([
            ("state", "completed".into()),
            (
                "data",
                object([
                    ("agent_id", "agt_a".into()),
                    ("pool_sandbox_id", "sbx_a".into()),
                    ("cleanup", cleanup.clone()),
                ]),
            ),
        ]),
        &object([("sandbox_id", "sbx_a".into())]),
    )
}

#[test]
fn uncertain_stop_and_failed_followup_get_keep_the_pool_slot_occupied() {
    let c = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"ready"}"#))),
        Err(Error::transport()),
        Err(Error::transport()),
        Ok(response(json(r#"{"status":"stopping"}"#))),
    ]));
    let a = c
        .retire_agent("agt_a", "original", None, None, &object([]), &100.into())
        .unwrap();
    assert_eq!(a["stop_outcome"], "uncertain");
    assert!(a["errors"].as_array().unwrap().is_empty());
    assert!(slot_is_live(&a));
    let b = c
        .retire_agent("agt_a", "replacement", None, None, &a, &101.into())
        .unwrap();
    assert_eq!(b["stop_outcome"], "uncertain");
    assert_eq!(b["stop_key"], "original-stop");
    assert!(b["observation_error"].is_object());
    assert!(slot_is_live(&b));
    let d = c
        .retire_agent("agt_a", "replacement", None, None, &b, &102.into())
        .unwrap();
    assert_eq!(d["status"], "stopping");
    assert!(!slot_is_live(&d));
    assert_eq!(
        c.transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.method != "GET")
            .count(),
        1
    );
}

struct CredentialsFailAfterInit(AtomicUsize);
impl Credentials for CredentialsFailAfterInit {
    fn access_token(&self) -> Result<Option<String>> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(Some("synthetic-test-token".into()))
        } else {
            Err(Error::transport())
        }
    }
}
#[test]
fn stop_errors_before_sending_return_err_and_preserve_old_cleanup() {
    let prior = json(r#"{"cleanup_started_at":10,"transport_retries":2}"#);
    let saved = prior.clone();
    let listed = json(r#"{"status":"working"}"#);
    let c = Cma::new(
        config(1),
        Fake::values(&[]),
        TestCredentials(true),
        Clock {
            remaining: Some(Duration::ZERO),
            ..Default::default()
        },
    )
    .unwrap();
    let e = c
        .retire_agent(
            "agt_a",
            "original",
            Some(&listed),
            None,
            &prior,
            &100.into(),
        )
        .unwrap_err();
    assert_eq!(e.kind, ProblemKind::Deadline);
    assert!(!e.request_may_have_been_sent);
    assert!(c.transport.calls.lock().unwrap().is_empty());
    let c = client(Fake::values(&[]));
    let e = c
        .retire_agent(
            "agt_a",
            "invalid\nkey",
            Some(&listed),
            None,
            &prior,
            &100.into(),
        )
        .unwrap_err();
    assert_eq!(e.kind, ProblemKind::Invalid);
    assert!(!e.request_may_have_been_sent);
    assert!(c.transport.calls.lock().unwrap().is_empty());
    let c = Cma::new(
        config(1),
        Fake::values(&[]),
        CredentialsFailAfterInit(AtomicUsize::new(0)),
        Clock::default(),
    )
    .unwrap();
    let e = c
        .retire_agent(
            "agt_a",
            "original",
            Some(&listed),
            None,
            &prior,
            &100.into(),
        )
        .unwrap_err();
    assert!(!e.request_may_have_been_sent);
    assert!(c.transport.calls.lock().unwrap().is_empty());
    let c = client(Fake::new(vec![Err(Error::transport().before_send())]));
    assert!(
        c.retire_agent(
            "agt_a",
            "original",
            Some(&listed),
            None,
            &prior,
            &100.into()
        )
        .is_err()
    );
    assert_eq!(prior, saved);
    assert!(slot_is_live(&prior));
}

#[test]
fn deterministic_refusals_clear_uncertainty_and_pinned_agent_keys() {
    for action in ["stop", "delete"] {
        for status in [400, 403, 409, 422] {
            let prior = object([
                (&format!("{action}_outcome"), "uncertain".into()),
                (&format!("{action}_key"), "original-key".into()),
                (&format!("{action}_transport_error"), object([])),
            ]);
            let c = client(Fake::new(vec![
                Ok(response(object([(
                    "status",
                    if action == "stop" { "ready" } else { "stopped" }.into(),
                )]))),
                Ok(Response {
                    status,
                    headers: BTreeMap::new(),
                    body: b"{}".to_vec(),
                }),
            ]));
            let r = c
                .retire_agent("agt_a", "new", None, None, &prior, &100.into())
                .unwrap();
            for suffix in ["outcome", "key", "transport_error"] {
                assert!(r.get(format!("{action}_{suffix}")).is_none());
            }
            assert_eq!(r["errors"][0]["status"], status);
        }
    }
}
#[test]
fn sweep_waits_through_revive_then_retries_the_original_agent() {
    let mut replies = vec![];
    for (now, status) in [
        (0, "paused"),
        (100, "paused"),
        (300, "paused"),
        (900, "ready"),
    ] {
        replies.push(Ok(response(json(r#"{"status":"reviving"}"#))));
        replies.push(Ok(response(json(
            r#"{"items":[{"id":"agt_a","status":"paused"}]}"#,
        ))));
        match now {
            0 => replies.push(Ok(Response {
                status: 409,
                headers: BTreeMap::new(),
                body: br#"{"code":"agent_not_ready"}"#.to_vec(),
            })),
            100 => (),
            _ => {
                replies.push(Ok(response(object([("status", status.into())]))));
                if status == "ready" {
                    replies.push(Ok(response(json(r#"{"status":"stopping"}"#))));
                }
            }
        }
    }
    let c = client(Fake::new(replies));
    let empty = BTreeSet::new();
    let owned = ["agt_a".to_owned()].into_iter().collect();
    let mut r = object([]);
    for (now, retries) in [(0, 1), (100, 1), (300, 2), (900, 2)] {
        r = c
            .cleanup_sandbox(sweep(&r, &owned, &empty, &now.into()))
            .unwrap();
        assert_eq!(r["agent_cleanup"][0]["cleanup_attempts"], 0);
        assert_eq!(r["agent_cleanup"][0]["not_ready_retries"], retries);
        assert_eq!(r["_agent_deletions"], i64::from(now != 100));
        assert!(r.get("operator_check").is_none());
    }
    assert_eq!(r["agent_cleanup"][0]["stop_outcome"], "accepted");
    let calls = c.transport.calls.lock().unwrap();
    assert_eq!(calls.iter().filter(|c| c.method == "POST").count(), 2);
    assert_eq!(
        calls
            .iter()
            .filter(|c| c.path.ends_with("/sandboxes/sbx_a"))
            .count(),
        4
    );
}

#[test]
fn sweep_verifies_a_still_listed_gone_agent() {
    let c = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"active"}"#))),
        Ok(response(json(
            r#"{"items":[{"id":"agt_a","status":"paused"}]}"#,
        ))),
        Ok(response(json(r#"{"status":"stopping"}"#))),
    ]));
    let prior = json(r#"{"agent_cleanup":[{"agent_id":"agt_a","deleted":true,"gone":true}]}"#);
    let r = c
        .cleanup_sandbox(sweep(
            &prior,
            &BTreeSet::from(["agt_a".into()]),
            &BTreeSet::new(),
            &300.into(),
        ))
        .unwrap();
    assert_eq!(r["agent_cleanup"][0]["deleted"], false);
    assert_eq!(r["sandbox_retired"], false);
    let calls = c.transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].method, "GET");
    assert!(calls[2].path.ends_with("/agents/agt_a"));
}

#[test]
fn task_wait_uses_saved_sandbox_and_handles_missing_sandbox_locally() {
    for owned in [None, Some("sbx_a".to_owned())] {
        for (status, body, gone) in [
            (200, r#"{"status":"reviving"}"#, false),
            (404, r#"{"detail":"Not Found"}"#, false),
            (404, r#"{"code":"sandbox_not_found"}"#, true),
            (410, "{}", true),
        ] {
            let sandbox = Response {
                status,
                headers: BTreeMap::new(),
                body: body.as_bytes().to_vec(),
            };
            let c = client(Fake::new(vec![
                Ok(response(json(r#"{"status":"stopped"}"#))),
                Ok(sandbox),
            ]));
            let i = outreach_core::cma::RetireIntent {
                agent: "agt_a".into(),
                key: "key".into(),
                owned_sandbox: owned.clone(),
                sweep_owned: false,
                task_ids: BTreeSet::new(),
                now: 300.into(),
                previous: json(
                    r#"{"not_ready_pending":true,"observation_sandbox_id":"sbx_pool",
                    "errors":[{"action":"delete","status":409,"error":"agent_not_ready"}]}"#,
                ),
            };
            let r = c.retire_task(&i).unwrap();
            assert_eq!(r["deleted"], false);
            assert_eq!(r["status"], "stopped");
            assert!(r.get("sandbox_retired").is_none());
            assert_eq!(r["errors"], i.previous["errors"]);
            if gone {
                assert_eq!(
                    r["operator_check"]["reason"],
                    "Sandbox is already gone; verify its Agents manually"
                );
                assert!(r.get("next_at").is_none());
            } else if status == 404 {
                assert!(
                    r["operator_check"]["reason"]
                        .as_str()
                        .unwrap()
                        .contains("unclassified 404; verify CMA routing")
                );
                assert_eq!(r["next_at"].as_f64(), Some(21900.));
            } else {
                assert!(r.get("operator_check").is_none());
            }
            let calls = c.transport.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            assert!(calls.iter().all(|c| c.method == "GET"));
            assert!(
                calls[1]
                    .path
                    .ends_with(owned.as_deref().unwrap_or("sbx_pool"))
            );
        }
    }
}

#[test]
fn provider_classification_precedes_truncation_and_terminal_stop_is_benign() {
    for body in [
        format!(
            r#"{{"detail":"{}","error":{{"code":"agent_not_ready"}}}}"#,
            "x".repeat(600)
        ),
        format!("{} agent_not_ready", "x".repeat(600)),
        r#"{"type":"urn:agent_not_ready"}"#.into(),
        r#"{"title":"agent_not_ready"}"#.into(),
    ] {
        let refusal = || {
            Ok(Response {
                status: 409,
                headers: BTreeMap::new(),
                body: body.as_bytes().to_vec(),
            })
        };
        let c = client(Fake::new(vec![
            Ok(response(json(r#"{"status":"failed"}"#))),
            refusal(),
            refusal(),
        ]));
        let r = c
            .retire_agent("agt_a", "key", None, None, &object([]), &100.into())
            .unwrap();
        let errors = r["errors"].as_array().unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0]["action"], "delete");
        assert_eq!(errors[0]["agent_not_ready"], true);
        assert!(errors[0]["error"].as_str().unwrap().len() <= 500);
    }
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

#[derive(Clone, Default)]
struct HealthClock {
    now: std::sync::Arc<AtomicUsize>,
    deferred: Vec<String>,
    diagnostics: Vec<String>,
}
impl TimePort for HealthClock {
    fn monotonic(&self) -> f64 {
        self.now.load(Ordering::Relaxed) as f64
    }
    fn remaining(&self) -> Option<Duration> {
        None
    }
    fn sleep(&self, _: Duration) {
        panic!("pool health must not poll")
    }
}
impl outreach_core::sandbox_pool::HealthRuntime for HealthClock {
    fn time_and_limit(&self) -> (f64, f64) {
        (self.monotonic(), 23.)
    }
    fn defer_health(&mut self, id: &str) {
        self.deferred.push(id.into());
    }
    fn health_diagnostic(&mut self, line: &str) {
        self.diagnostics.push(line.into());
    }
}
struct SlowInventory {
    clock: HealthClock,
    fake: Fake,
}
impl Transport for SlowInventory {
    fn execute(&self, request: Request) -> Result<Response> {
        let seconds = request.timeout.as_secs().min(7);
        self.clock
            .now
            .fetch_add(seconds as usize, Ordering::Relaxed);
        self.fake.execute(request)
    }
}

#[test]
fn pool_health_deadline_in_inventory_defers_the_sweep_and_skips_later_units() {
    use outreach_core::{
        Environment, ingest::Replay, mathesis_delivery::DeliveryServices, persistence::Ledger,
        sandbox_pool::SandboxPool,
    };
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &|_| Ok(Value::Null),
    };
    let original = json(
        r#"[{"sandbox_id":"sbx_a","state":"failed","agents_placed":1},
                            {"sandbox_id":"sbx_b","state":"failed","agents_placed":1}]"#,
    );
    let mut replay = Replay::new(
        json(r#"{"tasks":{"rows":[]},"pipeline_state":{"rows":[]}}"#),
        0,
        100.,
        &env,
        &|_| unreachable!(),
    );
    let mut pool = SandboxPool::restored(object([
        ("entries", Value::Array(vec![])),
        ("failed", original.clone()),
    ]));
    let saved = std::sync::Arc::new(AtomicUsize::new(0));
    let mut ledger = Ledger::new(Saver {
        saved: saved.clone(),
    });
    let mut clock = HealthClock::default();
    let transport = SlowInventory {
        clock: clock.clone(),
        fake: Fake::values(&[
            r#"{"status":"failed"}"#,
            r#"{"status":"failed"}"#,
            r#"{"items":[],"next":"page-2"}"#,
            r#"{"items":[]}"#,
            r#"{"status":"active"}"#,
        ]),
    };
    let mut cma = Cma::new(config(1), transport, TestCredentials(false), clock.clone()).unwrap();
    pool.health_with_budget(&mut replay, &mut cma, &mut ledger, &[], Some(&mut clock))
        .unwrap();
    assert_eq!(clock.monotonic(), 23.);
    assert_eq!(clock.deferred, ["sbx_a", "sbx_b"]);
    assert_eq!(
        clock.diagnostics,
        [
            format!(
                "pool-health-slow sandbox={} 23.000s cma=23.000s save=0.000s",
                &sha256(b"sbx_a")[..10]
            ),
            "pool-health-deferred 2 max_streak=1".to_owned(),
        ]
    );
    assert_eq!(pool.runtime["failed"], original);
    assert_eq!(pool.runtime["errors"], json("[]"));
    assert_eq!(saved.load(Ordering::SeqCst), 1);
    let state = &replay.tables["pipeline_state"]["rows"];
    let failed = outreach_core::array(state)
        .iter()
        .find(|v| v["key"] == "sandbox_pool_cleanup")
        .unwrap();
    assert_eq!(failed["payload"], original);
    assert!(
        !outreach_core::array(state)
            .iter()
            .any(|v| v["key"] == "sandbox_retired_sbx_a")
    );
    ledger.save_forced(&replay.tables).unwrap();
    assert_eq!(saved.load(Ordering::SeqCst), 2);
    // Outside health the normal proxy timeout applies again.
    cma.sandbox("sbx_c").unwrap();
    let calls = cma.transport.fake.calls.lock().unwrap();
    assert!(calls.iter().all(|c| c.method == "GET"));
    assert_eq!(
        calls
            .iter()
            .map(|c| c.timeout.as_secs())
            .collect::<Vec<_>>(),
        [15, 15, 9, 2, 35]
    );
}

#[test]
fn deferred_live_work_refreshes_idle_grace_across_two_ticks() {
    use outreach_core::{
        Environment, ingest::Replay, persistence::Ledger, sandbox_pool::SandboxPool,
    };
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &|_| Ok(Value::Null),
    };
    let tables = json(
        r#"{"tasks":{"rows":[]},"pipeline_state":{"rows":[
        {"key":"sandbox_pool","payload":[{"sandbox_id":"sbx_used","state":"active",
         "agents_placed":1,"idle_since":0}]}]}}"#,
    );
    let config = json(r#"{"max_sandboxes":2,"agents_per_sandbox":6,"health_call_seconds":4}"#);
    let rows = [json(
        r#"{"id":"one","state":"running","kind":"research",
                         "data":{"sandbox_id":"sbx_used","agent_id":"agt_one"}}"#,
    )];
    let mut replay = Replay::new(tables, 0, 1000., &env, &|_| unreachable!());
    let mut ledger = Ledger::new(Saver {
        saved: Default::default(),
    });
    let mut clock = HealthClock::default();
    let mut cma = client(Fake::new(vec![
        Err(Error::deadline()),
        Ok(response(json(r#"{"status":"active"}"#))),
    ]));
    let open = |replay: &mut Replay<'_>| {
        SandboxPool::new(replay, &config, &object([]), json("[]"), 0, 600.).unwrap()
    };
    let mut pool = open(&mut replay);
    pool.health_with_budget(&mut replay, &mut cma, &mut ledger, &rows, Some(&mut clock))
        .unwrap();
    assert_eq!(clock.deferred, ["sbx_used"]);
    assert_eq!(pool.runtime["entries"][0]["idle_since"], 1000.);
    assert_eq!(pool.runtime["available"], json("[]"));
    assert_eq!(pool.runtime["observed"], object([]));
    replay.now = 1010.;
    replay.clock_value = 1010.into();
    pool.idle(&mut replay, &mut cma, &mut ledger, &rows)
        .unwrap();
    // The task finishes just after this last local observation.
    let mut replay = Replay::new(replay.tables, 1, 1510., &env, &|_| unreachable!());
    let mut pool = open(&mut replay);
    assert_eq!(pool.runtime["entries"][0]["idle_since"], 1010);
    pool.health_with_budget(&mut replay, &mut cma, &mut ledger, &[], Some(&mut clock))
        .unwrap();
    pool.idle(&mut replay, &mut cma, &mut ledger, &[]).unwrap();
    assert_eq!(pool.runtime["entries"][0]["idle_since"], 1010);
    assert_eq!(pool.runtime["available"], json(r#"["sbx_used"]"#));
    assert_eq!(pool.runtime["failed"], json("[]"));
    let calls = cma.transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|c| c.method == "GET" && c.timeout == Duration::from_secs(4))
    );
}

#[test]
fn health_does_not_apply_a_late_gone_result_after_a_sandbox_write() {
    use outreach_core::{
        Environment, ingest::Replay, persistence::Ledger, sandbox_pool::SandboxPool,
    };
    struct Cutoff(std::cell::Cell<f64>, Vec<String>);
    impl outreach_core::sandbox_pool::HealthRuntime for Cutoff {
        fn time_and_limit(&self) -> (f64, f64) {
            // The provider replies just in time. The caller no longer has
            // a work window when it returns to apply the cleanup result.
            (self.0.replace(23.), 23.)
        }
        fn defer_health(&mut self, id: &str) {
            self.1.push(id.into());
        }
    }
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &|_| Ok(Value::Null),
    };
    let mut replay = Replay::new(
        json(r#"{"tasks":{"rows":[]},"pipeline_state":{"rows":[]}}"#),
        0,
        100.,
        &env,
        &|_| unreachable!(),
    );
    let mut pool = SandboxPool::restored(json(
        r#"{"entries":[],"failed":[{
        "sandbox_id":"sbx_cutoff","state":"failed","agents_placed":1,
        "cleanup_intent":{"key":"original"},"cleanup":{"sandbox_retired":false}}]}"#,
    ));
    let original = pool.runtime["failed"].clone();
    let mut clock = Cutoff(0.0.into(), vec![]);
    let mut ledger = Ledger::new(Saver {
        saved: Default::default(),
    });
    let mut cma = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(Response {
            status: 410,
            headers: BTreeMap::new(),
            body: vec![],
        }),
    ]));
    pool.health_with_budget(&mut replay, &mut cma, &mut ledger, &[], Some(&mut clock))
        .unwrap();
    assert_eq!(clock.1, ["sbx_cutoff"]);
    assert_eq!(cma.transport.calls.lock().unwrap()[4].method, "DELETE");
    assert_eq!(pool.runtime["failed"], original);
    assert_eq!(pool.runtime["agent_cleanup_remaining"], 0);
}

#[test]
fn health_timeout_in_agent_observation_is_not_a_cleanup_attempt() {
    use outreach_core::tick_budget::PoolHealthWindow;
    let mut cma = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(Response {
            status: 504,
            headers: BTreeMap::new(),
            body: br#"{"code":"agent_gone"}"#.to_vec(),
        }),
    ]));
    cma.begin_health(PoolHealthWindow::plan(0., 10.).unwrap());
    let previous =
        json(r#"{"agent_cleanup":[{"agent_id":"agt_one","delete_outcome":"accepted"}]}"#);
    let empty = BTreeSet::new();
    let error = cma
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &100.into()))
        .unwrap_err();
    assert_eq!(error.kind, ProblemKind::Deadline);
    let outcome = cma.end_health();
    assert!(outcome.timed_out);
    assert!(!outcome.write_started);
    let calls = cma.transport.calls.lock().unwrap();
    assert_eq!(calls[2].path, "/api/v1/agents/agt_one");
    assert!(calls.iter().all(|c| c.timeout == Duration::from_secs(10)));
}

#[test]
fn health_sweep_resumes_accepted_agent_even_if_it_vanishes_from_inventory() {
    use outreach_core::{
        Environment, ingest::Replay, persistence::Ledger, sandbox_pool::SandboxPool,
    };
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &|_| Ok(Value::Null),
    };
    let mut replay = Replay::new(
        json(r#"{"tasks":{"rows":[]},"pipeline_state":{"rows":[]}}"#),
        0,
        100.,
        &env,
        &|_| unreachable!(),
    );
    let mut pool = SandboxPool::restored(json(
        r#"{"entries":[],"failed":[{
        "sandbox_id":"sbx_a","state":"failed","agents_placed":2,
        "cleanup_intent":{"key":"original"},"cleanup":{"sandbox_retired":false}}]}"#,
    ));
    let mut ledger = Ledger::new(Saver {
        saved: Default::default(),
    });
    let mut clock = HealthClock::default();
    let mut cma = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(
            r#"{"items":[
            {"id":"agt_one","name":"outreach-one","status":"stopped"},
            {"id":"agt_two","name":"outreach-two","status":"stopped"}]}"#,
        ))),
        Ok(response(json(r#"{"status":"stopped"}"#))),
        Ok(response(json(r#"{"status":"accepted"}"#))),
        Err(Error::deadline()),
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"status":"stopped"}"#))),
    ]));
    let rows = [
        json(r#"{"id":"one","state":"failed","data":{}}"#),
        json(r#"{"id":"two","state":"failed","data":{}}"#),
    ];
    pool.health_with_budget(&mut replay, &mut cma, &mut ledger, &rows, Some(&mut clock))
        .unwrap();
    assert_eq!(clock.deferred, ["sbx_a"]);
    let entry = &pool.runtime["failed"][0];
    assert_eq!(entry["cleanup"], json(r#"{"sandbox_retired":false}"#));
    assert_eq!(
        entry["cleanup_intent"]["agent_requests"]["agt_one"],
        json(r#"{"action":"delete","accepted":true,"key":"original-agent-agt_one-delete"}"#)
    );
    clock.deferred.clear();
    pool.health_with_budget(&mut replay, &mut cma, &mut ledger, &rows, Some(&mut clock))
        .unwrap();
    let entry = &pool.runtime["failed"][0];
    assert!(clock.deferred.is_empty());
    assert!(entry["cleanup_intent"].get("agent_requests").is_none());
    assert_eq!(
        entry["cleanup"]["agent_cleanup"][0]["delete_outcome"],
        "accepted"
    );
    assert_eq!(entry["cleanup"]["sandbox_retired"], false);
    let calls = cma.transport.calls.lock().unwrap();
    assert_eq!(calls.iter().filter(|v| v.method != "GET").count(), 1);
    assert_eq!(calls.last().unwrap().path, "/api/v1/agents/agt_one");
}

#[test]
fn retiring_after_refusal_uses_the_numbered_key_then_waits_for_completion() {
    use outreach_core::tick_budget::PoolHealthWindow;
    let mut cma = client(Fake::values(&[
        r#"{"status":"retiring"}"#,
        r#"{"items":[]}"#,
        r#"{"items":[]}"#,
        r#"{}"#,
        r#"{"status":"retiring"}"#,
        r#"{"items":[]}"#,
        r#"{"items":[]}"#,
    ]));
    let empty = BTreeSet::new();
    // A failed inventory read while retiring could also set the legacy
    // requested flag. An old cleanup clock must not hide the refusal.
    let mut previous = json(
        r#"{"sandbox_delete_requested":true,"sandbox_delete_attempts":1,
            "cleanup_started_at":100,"sandbox_delete_error":{"status":409}}"#,
    );
    for now in [90_000, 90_100] {
        cma.begin_health(PoolHealthWindow::plan(0., 40.).unwrap());
        previous = cma
            .cleanup_sandbox(sweep(&previous, &empty, &empty, &now.into()))
            .unwrap();
        assert_eq!(cma.end_health().write_started, now == 90_000);
        assert_eq!(previous["sandbox_delete_requested"], true);
        assert_eq!(previous["sandbox_delete_started_at"], 90_000);
        assert!(previous.get("operator_check").is_none());
        assert!(previous.get("sandbox_delete_error").is_none());
    }
    let calls = cma.transport.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter_map(|c| c.key.as_deref())
            .collect::<Vec<_>>(),
        ["original-sandbox-delete-retry-1"]
    );
}

#[test]
fn health_lost_delete_is_reconciled_by_status_without_another_write() {
    use outreach_core::tick_budget::PoolHealthWindow;
    let mut cma = client(Fake::new(vec![
        Ok(response(json(r#"{"status":"failed"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(Response {
            status: 504,
            headers: BTreeMap::new(),
            body: br#"{"code":"sandbox_gone"}"#.to_vec(),
        }),
        Ok(response(json(r#"{"status":"retiring"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"status":"retiring"}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
        Ok(response(json(r#"{"items":[]}"#))),
    ]));
    let previous = json(r#"{"sandbox_retired":false}"#);
    let empty = BTreeSet::new();
    let window = PoolHealthWindow::plan(0., 40.).unwrap();
    cma.begin_health(window);
    let error = cma
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &100.into()))
        .unwrap_err();
    assert_eq!(error.kind, ProblemKind::Deadline);
    let outcome = cma.end_health();
    assert!(outcome.timed_out && outcome.write_started);
    cma.begin_health(window);
    let reconciled = cma
        .cleanup_sandbox(sweep(&previous, &empty, &empty, &200.into()))
        .unwrap();
    let outcome = cma.end_health();
    assert!(!outcome.timed_out && !outcome.write_started);
    assert_eq!(reconciled["sandbox_retired"], false);
    assert_eq!(reconciled["sandbox_delete_started_at"], 200);
    assert!(reconciled.get("operator_check").is_none());
    cma.begin_health(window);
    let stuck = cma
        .cleanup_sandbox(sweep(&reconciled, &empty, &empty, &86600.into()))
        .unwrap();
    assert!(!cma.end_health().write_started);
    assert_eq!(stuck["operator_check"]["kind"], "cma-sandbox-cleanup");
    assert_eq!(stuck["sandbox_retired"], false);
    let calls = cma.transport.calls.lock().unwrap();
    assert_eq!(calls.iter().filter(|r| r.method == "DELETE").count(), 1);
    assert_eq!(calls[3].key.as_deref(), Some("original-sandbox-delete"));
    assert!(calls.iter().all(|c| c.timeout == Duration::from_secs(15)));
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
    let mut c = Cma::new(config(1), t, TestCredentials(true), Clock::default()).unwrap();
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
        config(1),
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
