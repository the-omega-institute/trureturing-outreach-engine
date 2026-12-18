//! Synthetic observations only; all queue transitions run in the production core.
use outreach_canon::{Error, Result, Value};
use outreach_core::{
    admission::{self, Binding, Gates, Workflows},
    array,
    ingest::Replay,
    mathesis_delivery::{StageError, StageResult},
    object, s, string,
    task_writes::{Edit, WORKFLOW_CHANGED},
};
use std::collections::{BTreeMap, BTreeSet};

struct Pins<'a>(&'a Value);
impl Workflows for Pins<'_> {
    fn single_checkout(&self) -> bool {
        self.0["policy_revision"].is_null()
    }
    fn current(&mut self, _: &str) -> Result<String> {
        Ok(s(&self.0["workflow"]).into())
    }
    fn pinned(&mut self, request: &Value) -> Result<Option<String>> {
        Ok(self.0["pin_workflows"][s(&request["source_revision"])]
            .as_str()
            .map(str::to_owned))
    }
    fn legacy(&mut self, _: &str, _: &str) -> Result<Option<String>> {
        Ok(self.0["legacy_workflow"].as_str().map(str::to_owned))
    }
    fn binding(&mut self, _: &str) -> Result<Binding> {
        let source = s(&self.0["revision"]);
        let workflow = self.0["pin_workflows"][source]
            .as_str()
            .ok_or_else(|| Error::new("Synthetic workflow commit unavailable"))?;
        Ok(Binding {
            source: source.into(),
            policy: self.0["policy_revision"].as_str().map(str::to_owned),
            workflow: workflow.into(),
        })
    }
}
struct Slots<'a>(&'a Value, &'a outreach_core::Environment<'a>);
impl Gates for Slots<'_> {
    fn remaining_seconds(&mut self) -> Option<f64> {
        self.0["tick_seconds"].as_f64()
    }
    fn slot(&mut self, row: &Value, _: &[Value]) -> Result<bool> {
        Ok(!array(&self.0["slot_blocked"]).contains(&row["id"]))
    }
    fn queued(&mut self, row: &Value, rows: &[Value]) -> Result<()> {
        outreach_core::gates::parent(&row["request"], rows, self.1)?;
        outreach_core::results::firstcontact_gate(&row["request"], self.1)
    }
}
pub fn run(replay: &mut Replay<'_>, case: &Value) -> StageResult<Value> {
    let mut execute = || -> Result<Value> {
        let mut last = String::new();
        for step in array(&case["steps"]) {
            let id = if step["id"] == "$last" {
                &last
            } else {
                s(&step["id"])
            };
            let row = replay
                .rows("tasks")
                .iter()
                .find(|r| r["id"] == id)
                .cloned()
                .ok_or_else(|| Error::new("Unknown task"))?;
            let expected = row["revision"].as_i64().unwrap_or(0);
            match s(&step["op"]) {
                "repin" => {
                    let successor = replay.write_task(Edit::Repin {
                        id,
                        expected,
                        workflow: s(&step["workflow"]),
                        source: s(&step["source"]),
                        policy: step["policy"].as_str(),
                        reason: step["reason"].as_str().unwrap_or(WORKFLOW_CHANGED),
                    })?;
                    last = s(&successor["id"]).into();
                }
                "update" => {
                    replay.write_task(Edit::Update {
                        id,
                        expected,
                        state: s(&step["state"]),
                        data: step["data"].clone(),
                    })?;
                }
                _ => return Err(Error::new("unknown admission setup step")),
            }
        }
        let mut slots = Slots(case, replay.environment);
        admission::admit(
            replay,
            &mut Pins(case),
            &mut slots,
            &BTreeSet::new(),
            &array(&case["previous_units"]["advance"])
                .iter()
                .enumerate()
                .map(|(index, id)| (s(id).to_owned(), index))
                .collect::<BTreeMap<_, _>>(),
        )
        .map(Value::Array)
    };
    execute().map_err(|e| StageError {
        summary: object([
            (
                "type",
                string(
                    if e.to_string() == "Synthetic workflow commit unavailable" {
                        "ValueError"
                    } else {
                        "GateError"
                    },
                ),
            ),
            ("message", string(e.to_string())),
        ]),
    })
}
