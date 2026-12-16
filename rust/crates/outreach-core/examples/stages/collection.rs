//! Language-neutral adapter observations; no expected rows drive these fakes.
use super::super::{Fake, Script, bytes, file};
use outreach_canon::Value;
use outreach_core::{
    array,
    cma::*,
    collection::{self, Artifacts, Runtime},
    ingest::Replay,
    mathesis_delivery::{DeliveryPorts, SourceFile, StageResult},
    object,
    persistence::Persisted,
    s, string,
};
use std::{cell::RefCell, rc::Rc};
struct AgentsFake(Fake, Option<(u64, String)>);
impl AgentsFake {
    fn read(&mut self, path: String) -> StageResult<Value> {
        self.0
            .call("request", vec![string(path)], object([]))
            .map_err(|mut e| {
                if let Some(status) = e.summary["http_status"].as_u64() {
                    let text = s(&e.summary["body_text"]);
                    let body = outreach_canon::parse(text).unwrap_or_else(|_| string(text));
                    e.summary["cma_gone"] =
                        resource_gone(status as u16, &body, &text.to_lowercase()).into();
                }
                e
            })
    }
}
impl Agents for AgentsFake {
    fn create(&mut self, _: Persisted<CreateIntent>) -> StageResult<Value> {
        unreachable!()
    }
    fn message(&mut self, p: Persisted<MessageIntent>) -> StageResult<Value> {
        self.0.0.borrow_mut().depend(&p);
        let i = p.intent();
        self.0
            .call(
                "admit",
                vec![string(&i.agent), i.prompt.clone(), string(&i.key)],
                object([]),
            )
            .map_err(|mut e| {
                if let Ok(body) = outreach_canon::parse(s(&e.summary["body_text"])) {
                    e.summary["body"] = body;
                }
                e
            })
    }
    fn control(&mut self, _: Persisted<ControlIntent>) -> StageResult<Value> {
        unreachable!()
    }
    fn stop(&mut self, _: Persisted<AgentIntent>) -> StageResult<Value> {
        unreachable!()
    }
    fn delete(&mut self, _: Persisted<AgentIntent>) -> StageResult<Value> {
        unreachable!()
    }
    fn retire(&mut self, p: Persisted<RetireIntent>) -> StageResult<Value> {
        let i = p.intent();
        if i.key.starts_with("outreach-retire-history-") {
            if self.1.as_ref().is_none_or(|(generation, digest)| {
                *generation != p.generation() || digest != p.snapshot_digest()
            }) {
                self.0.0.borrow_mut().failure = true;
            }
        } else {
            self.0.0.borrow_mut().depend(&p);
        }
        self.0.call(
            "retire",
            vec![
                string(&i.agent),
                string(&i.key),
                i.owned_sandbox.as_ref().map(string).unwrap_or(Value::Null),
            ],
            object([("previous", i.previous.clone()), ("now", i.now.clone())]),
        )
    }
    fn operation(&mut self, _: &str) -> StageResult<Value> {
        unreachable!()
    }
    fn agent(&mut self, id: &str) -> StageResult<Value> {
        self.read(format!("/api/v1/agents/{id}"))
    }
    fn agent_with_timeout(&mut self, id: &str, seconds: f64) -> StageResult<Value> {
        assert!(seconds > 0. && seconds <= 30.);
        self.agent(id)
    }
    fn agent_sandbox(&mut self, id: &str) -> StageResult<Value> {
        self.read(format!("/api/v1/sandboxes/{id}"))
    }
    fn response(&mut self, id: &str) -> StageResult<Value> {
        self.0.call("response", vec![string(id)], object([]))
    }
    fn controls(&mut self, _: &str, _: &str) -> StageResult<Value> {
        unreachable!()
    }
    fn artifacts(&mut self, id: &str, artifacts: &[Artifact]) -> StageResult<Vec<Vec<u8>>> {
        artifacts
            .iter()
            .map(|a| {
                self.0
                    .call(
                        "artifact",
                        vec![
                            string(id),
                            string(&a.path),
                            a.bytes.into(),
                            string(&a.sha256),
                        ],
                        object([]),
                    )
                    .map(|v| bytes(&v["$bytes"]))
            })
            .collect()
    }
}
struct Files {
    fake: Fake,
    repo: Option<String>,
}
impl Artifacts for Files {
    fn repo(&self) -> Option<&str> {
        self.repo.as_deref()
    }
    fn preserve(&mut self, a: &Value, raw: &[u8]) -> StageResult<()> {
        self.fake.call(
            "preserve_task",
            vec![
                file(&SourceFile {
                    name: s(&a["name"]).into(),
                    bytes: raw.to_vec(),
                }),
                a["release_tag"].clone(),
            ],
            object([]),
        )?;
        Ok(())
    }
    fn read(&mut self, a: &Value) -> StageResult<Vec<u8>> {
        let e = self.fake.0.borrow_mut().call(
            "releases",
            "run",
            vec![
                string("release"),
                string("download"),
                a["release_tag"].clone(),
                string("--repo"),
                self.repo.as_ref().map(string).unwrap_or(Value::Null),
                string("--pattern"),
                a["name"].clone(),
                string("--dir"),
                object([("$directory", true.into())]),
            ],
            object([]),
        )?;
        Ok(bytes(&e["download"]["base64"]))
    }
}
struct Time {
    script: Rc<RefCell<Script>>,
    tick: bool,
    limit: f64,
    observations: Vec<Value>,
    pending: Vec<String>,
    exhausted: bool,
    resume: Value,
    stages: Vec<String>,
    history: usize,
    queued_elapsed: Option<f64>,
    last_save: f64,
    trace_order: bool,
}
impl Runtime for Time {
    fn now(&self) -> f64 {
        self.script.borrow().clock
    }
    fn limit(&self) -> f64 {
        self.limit
    }
    fn tick(&self) -> bool {
        self.tick
    }
    fn defer(&mut self, key: &str) {
        if self.tick {
            if self.now() >= self.limit && !self.exhausted {
                self.exhausted = true;
                if let Some(i) = self.stages.iter().position(|s| s == "advance") {
                    self.resume =
                        string(&self.stages[if i + 1 == self.stages.len() { i } else { i + 1 }]);
                }
            }
            if !self.pending.iter().any(|v| v == key) {
                self.observations
                    .push(Value::Array(vec![string("defer"), string(key)]));
                self.pending.push(key.into());
            }
        }
    }
    fn artifact_deadline(&mut self, deadline: Option<f64>) {
        self.observations.push(Value::Array(vec![
            string("artifact_deadline"),
            deadline
                .map(|v| outreach_canon::float(v).expect("deadline"))
                .unwrap_or(Value::Null),
        ]));
    }
    fn begin_task(&mut self, row: &Value, _: &Value) {
        if self.trace_order && (!self.tick || self.now() < self.limit) {
            self.observations
                .push(Value::Array(vec![string("visit"), row["id"].clone()]));
        }
        if self.tick && self.now() < self.limit {
            self.pending.retain(|v| v != s(&row["id"]));
        }
        if row["id"] == "queued"
            && self.now() < self.limit
            && let Some(at) = self.queued_elapsed
        {
            let now = self.now();
            self.script.borrow_mut().clock = now.max(at);
        }
    }
    fn last_artifact_save(&self) -> Option<f64> {
        Some(self.last_save)
    }
    fn artifact_saved(&mut self, at: f64) {
        self.last_save = at;
    }
    fn history_slot(&mut self) -> bool {
        let allowed = self.history > 0;
        self.history = self.history.saturating_sub(1);
        self.observations
            .push(Value::Array(vec![string("history_slot"), allowed.into()]));
        allowed
    }
}
pub(crate) fn run(
    r: &mut Replay<'_>,
    case: &Value,
    script: Rc<RefCell<Script>>,
    p: &mut impl DeliveryPorts,
) -> StageResult<Value> {
    let row = r
        .rows("tasks")
        .iter()
        .find(|r| r["id"] == case["task_id"])
        .expect("scenario row")
        .clone();
    let mut agents = AgentsFake(
        Fake(script.clone(), "cma".into()),
        case.get("saved_input").map(|v| {
            (
                v["generation"].as_u64().unwrap_or(0),
                s(&v["digest"]).into(),
            )
        }),
    );
    let mut files = Files {
        fake: Fake(script.clone(), "releases".into()),
        repo: case["adapter_attributes"]["releases"]["repo"]
            .as_str()
            .map(str::to_owned),
    };
    script.borrow_mut().clock = case["clock_start"].as_f64().unwrap_or(0.);
    let mut rt = Time {
        script,
        tick: case.get("tick_seconds").is_some(),
        limit: case["tick_seconds"].as_f64().unwrap_or(f64::INFINITY),
        observations: vec![],
        pending: vec![],
        exhausted: false,
        resume: Value::Null,
        stages: case
            .get("stages")
            .map(|v| array(v).iter().map(|v| s(v).to_owned()).collect())
            .unwrap_or_else(|| vec!["advance".into(), "delivery".into()]),
        history: 6,
        queued_elapsed: case["queued_elapsed"].as_f64(),
        last_save: case["clock_start"].as_f64().unwrap_or(0.),
        trace_order: case["trace_order"] == true,
    };
    if ["collect", "retire", "advance"].contains(&s(&case["operation"])) {
        p.save(&r.tables)?;
    }
    let admission_pool = if case.get("pool_available").is_some() {
        let config = &r.environment.config["sandbox_pool"];
        let (limits, kinds) =
            outreach_core::sandbox_pool::group_config(config, &r.environment.config["kinds"])?;
        Some(object([
            (
                "entries",
                r.rows("pipeline_state")
                    .iter()
                    .find(|row| row["key"] == "sandbox_pool")
                    .map(|row| row["payload"].clone())
                    .unwrap_or(Value::Null),
            ),
            ("available", case["pool_available"].clone()),
            ("agents_per_sandbox", config["agents_per_sandbox"].clone()),
            (
                "reserve_review_slots",
                case.get("reserve_review_slots")
                    .cloned()
                    .unwrap_or(0.into()),
            ),
            ("group_limits", limits),
            ("kind_groups", kinds),
            (
                "group_hosts",
                Value::Object(
                    array(&config["groups"])
                        .iter()
                        .filter_map(|g| {
                            g.get("host")
                                .map(|host| (s(&g["name"]).to_owned(), host.clone()))
                        })
                        .collect(),
                ),
            ),
            (
                "group_caps",
                Value::Object(
                    array(&config["groups"])
                        .iter()
                        .filter_map(|g| {
                            g.get("agents_per_sandbox")
                                .map(|cap| (s(&g["name"]).to_owned(), cap.clone()))
                        })
                        .collect(),
                ),
            ),
            ("correspondence", Value::Array(vec![])),
        ]))
    } else {
        None
    };
    let options = collection::Options {
        admission_pool,
        artifact_workers: case["constants"]["managed.control.ARTIFACT_WORKERS"]
            .as_u64()
            .unwrap_or(4) as usize,
        collect_results: case["operation"] != "retire",
        repair_results: case["operation"] != "collect",
        retire_tasks: case["operation"] != "collect",
        ..Default::default()
    };
    match s(&case["operation"]) {
        "classify" => {
            return Ok(string(outreach_core::turn_recovery::classify(
                &case["provider"]["response_error"],
            )));
        }
        "advance" | "collect" | "retire" => {
            collection::advance(r, &mut agents, &mut files, p, &mut rt, &options)?
        }
        "repair" => {
            collection::queue_repair(
                r,
                p,
                &row,
                &array(&case["ignore_owners"])
                    .iter()
                    .map(|v| s(v).to_owned())
                    .collect(),
            )?;
        }
        "ack" => collection::acknowledge(
            r,
            &case["envelope"],
            case["secret"].as_str().unwrap_or("secret").as_bytes(),
        )?,
        "slot" => {
            let python_record_live =
                outreach_core::sandbox_pool::live_reference(&row, &case["entry"]);
            let mut rust_row = row.clone();
            if let Some(cleanup) = case.get("rust_cleanup") {
                // Map the Python transport-exception record to the Rust adapter's
                // uncertain-stop record. Both must retain the same occupied slot.
                assert!(row["data"]["cleanup"].get("agent_id").is_none());
                assert_eq!(cleanup["agent_id"], row["data"]["agent_id"]);
                assert_eq!(cleanup["errors"], Value::Array(vec![]));
                assert_eq!(cleanup["stop_outcome"], "uncertain");
                rust_row["data"]["cleanup"] = cleanup.clone();
                let rust_record_live =
                    outreach_core::sandbox_pool::live_reference(&rust_row, &case["entry"]);
                assert!(python_record_live && rust_record_live);
                assert_eq!(rust_record_live, python_record_live);
                assert_eq!(rust_record_live, case["expected_result"] == true);
            }
            return Ok(
                outreach_core::sandbox_pool::live_reference(&rust_row, &case["entry"]).into(),
            );
        }
        _ => unreachable!(),
    }
    let tick_state = if rt.tick {
        object([
            (
                "pending",
                if rt.pending.is_empty() {
                    object([])
                } else {
                    object([(
                        "advance",
                        Value::Array(rt.pending.iter().map(string).collect()),
                    )])
                },
            ),
            ("exhausted", rt.exhausted.into()),
            ("resume", rt.resume),
        ])
    } else {
        Value::Null
    };
    if Value::Array(rt.observations.clone()) != case["runtime"] || tick_state != case["tick_state"]
    {
        if std::env::var_os("OUTREACH_SCENARIO_DEBUG").is_some() {
            eprintln!(
                "runtime actual={:?} expected={:?} tick actual={:?} expected={:?}",
                rt.observations, case["runtime"], tick_state, case["tick_state"]
            );
        }
        // Runtime records participate in the same strict parity result.
        return Err(outreach_core::mathesis_delivery::StageError {
            summary: object([
                ("type", string("AssertionError")),
                ("message", string("Collection runtime differs")),
            ]),
        });
    }
    Ok(Value::Null)
}
