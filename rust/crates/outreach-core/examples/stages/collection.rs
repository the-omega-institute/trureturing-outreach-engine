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
struct AgentsFake(Fake);
impl Agents for AgentsFake {
    fn create(&mut self, _: Persisted<CreateIntent>) -> StageResult<Value> {
        unreachable!()
    }
    fn message(&mut self, p: Persisted<MessageIntent>) -> StageResult<Value> {
        self.0.0.borrow_mut().depend(&p);
        let i = p.intent();
        self.0.call(
            "admit",
            vec![string(&i.agent), i.prompt.clone(), string(&i.key)],
            object([]),
        )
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
        self.0.0.borrow_mut().depend(&p);
        let i = p.intent();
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
        self.0.call(
            "request",
            vec![string(format!("/api/v1/agents/{id}"))],
            object([]),
        )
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
struct Time(Rc<RefCell<Script>>, bool, f64);
impl Runtime for Time {
    fn now(&self) -> f64 {
        self.0.borrow().clock
    }
    fn limit(&self) -> f64 {
        self.2
    }
    fn tick(&self) -> bool {
        self.1
    }
    fn defer(&mut self, _: &str) {}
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
    let mut agents = AgentsFake(Fake(script.clone(), "cma".into()));
    let mut files = Files {
        fake: Fake(script.clone(), "releases".into()),
        repo: case["adapter_attributes"]["releases"]["repo"]
            .as_str()
            .map(str::to_owned),
    };
    let mut rt = Time(
        script,
        case.get("tick_seconds").is_some(),
        case["tick_seconds"].as_f64().unwrap_or(f64::INFINITY),
    );
    if ["collect", "retire", "advance"].contains(&s(&case["operation"])) {
        p.save(&r.tables)?;
    }
    let options = collection::Options {
        artifact_workers: case["constants"]["managed.control.ARTIFACT_WORKERS"]
            .as_u64()
            .unwrap_or(4) as usize,
        ..Default::default()
    };
    match s(&case["operation"]) {
        "advance" => collection::advance(r, &mut agents, &mut files, p, &mut rt, &options)?,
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
            return Ok(outreach_core::sandbox_pool::live_reference(&row, &case["entry"]).into());
        }
        "retire" => collection::retire(r, &mut agents, p, &row)?,
        "collect" => {
            agents.agent(s(&row["data"]["agent_id"]))?;
            collection::collect_task(r, &mut agents, &mut files, p, &mut rt, &row, &options)?;
        }
        _ => unreachable!(),
    }
    Ok(Value::Null)
}
