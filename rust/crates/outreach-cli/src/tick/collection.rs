//! Task artifact storage and deadline projection for the pure collection stage.
use super::budget::AdvanceBudget;
use super::*;
use outreach_core::collection::{Artifacts, Runtime};

/// Collection changes one task, appends events, and updates only these state
/// keys and the event sequence. Keep unrelated rows out of per-task snapshots.
#[derive(Clone)]
pub(super) struct TaskTables {
    id: Value,
    task: Vec<(usize, Value)>,
    events: usize,
    states: Vec<(usize, Value)>,
    sequence: Vec<(usize, Value)>,
}
impl TaskTables {
    pub(super) fn capture(id: &Value, tables: &Value) -> Self {
        let selected = |table: &str, matches: &dyn Fn(&Value) -> bool| {
            array(&tables[table]["rows"])
                .iter()
                .enumerate()
                .filter(|(_, row)| matches(row))
                .map(|(index, row)| (index, row.clone()))
                .collect()
        };
        Self {
            id: id.clone(),
            task: selected("tasks", &|row| row["id"] == *id),
            events: array(&tables["task_events"]["rows"]).len(),
            states: selected("pipeline_state", &|row| Self::state_key(id, &row["key"])),
            sequence: selected("sqlite_sequence", &|row| row["name"] == "task_events"),
        }
    }
    fn state_key(id: &Value, key: &Value) -> bool {
        key == "sandbox_pool"
            || key == "credit_block"
            || s(key)
                .strip_prefix("recheck:result:")
                .or_else(|| s(key).strip_prefix("recheck:retire:"))
                == Some(s(id))
    }
    pub(super) fn refresh(&self, tables: &Value) -> Self {
        Self::capture(&self.id, tables)
    }
    pub(super) fn restore(self, tables: &mut Value) {
        let restore = |tables: &mut Value,
                       table: &str,
                       saved: Vec<(usize, Value)>,
                       matches: &dyn Fn(&Value) -> bool| {
            if let Some(rows) = tables[table]["rows"].as_array_mut() {
                rows.retain(|row| !matches(row));
                for (index, row) in saved {
                    rows.insert(index.min(rows.len()), row);
                }
            }
        };
        restore(tables, "tasks", self.task, &|row| row["id"] == self.id);
        if let Some(events) = tables["task_events"]["rows"].as_array_mut() {
            events.truncate(self.events);
        }
        restore(tables, "pipeline_state", self.states, &|row| {
            Self::state_key(&self.id, &row["key"])
        });
        restore(tables, "sqlite_sequence", self.sequence, &|row| {
            row["name"] == "task_events"
        });
    }
}
pub(super) struct Files<T> {
    pub releases: Releases<T>,
    pub repo: String,
}
impl<T: ReadTransport> Artifacts for Files<T> {
    fn repo(&self) -> Option<&str> {
        Some(&self.repo)
    }
    fn preserve(&mut self, artifact: &Value, bytes: &[u8]) -> StageResult<()> {
        self.releases.preserve_task_files(
            s(&artifact["release_tag"]),
            &[SourceFile {
                name: s(&artifact["name"]).into(),
                bytes: bytes.to_vec(),
            }],
        )?;
        Ok(())
    }
    fn read(&mut self, artifact: &Value) -> StageResult<Vec<u8>> {
        Ok(self
            .releases
            .download(s(&artifact["release_tag"]), s(&artifact["name"]))?
            .bytes)
    }
}
pub(super) struct Time {
    pub clock: Clock,
    pub budget: Arc<Mutex<Budget>>,
    pub history_remaining: usize,
    pub started: f64,
    pub last_save: Option<f64>,
    pub result_seconds: f64,
    pub unit_seconds: f64,
    pub admission_pool: Option<Value>,
    pub recorder: Recorder,
    pub gaps: Vec<Value>,
    pub boundary: Option<Boundary>,
}
pub(super) struct Boundary {
    before: TaskTables,
    task: Vec<Value>,
    failures: usize,
    budget: AdvanceBudget,
    history_remaining: usize,
    last_save: Option<f64>,
}
impl outreach_core::sandbox_pool::HealthRuntime for Time {
    fn time_and_limit(&self) -> (f64, f64) {
        (self.now(), self.limit())
    }
    fn defer_health(&mut self, id: &str) {
        self.budget.lock().expect("budget").defer("pool-health", id);
    }
    fn checkpoint_seconds(&self) -> f64 {
        *self
            .clock
            .checkpoint_seconds
            .lock()
            .expect("checkpoint time")
    }
    fn health_diagnostic(&mut self, line: &str) {
        use std::io::Write;
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    }
}
impl Runtime for Time {
    fn now(&self) -> f64 {
        self.clock.elapsed()
    }
    fn limit(&self) -> f64 {
        self.budget
            .lock()
            .expect("budget")
            .limit(self.clock.elapsed())
    }
    fn tick(&self) -> bool {
        true
    }
    fn history_slot(&mut self) -> bool {
        if self.history_remaining == 0 {
            false
        } else {
            self.history_remaining -= 1;
            true
        }
    }
    fn last_artifact_save(&self) -> Option<f64> {
        self.last_save
    }
    fn artifact_saved(&mut self, at: f64) {
        self.last_save = Some(at);
    }
    fn artifact_deadline(&mut self, deadline: Option<f64>) {
        *self.clock.artifact_deadline.lock().expect("deadline") = deadline;
        *self.clock.artifact_start_deadline.lock().expect("deadline") =
            deadline.map(|d| d.min(self.limit()));
    }
    fn defer(&mut self, key: &str) {
        let mut b = self.budget.lock().expect("budget");
        let now = self.clock.elapsed();
        if now >= b.limit(now) {
            b.allow("advance", key, now);
            return;
        }
        b.defer("advance", key);
    }
    fn begin_task(&mut self, row: &Value, tables: &Value) {
        let task_id = row.get("history_task").unwrap_or(&row["id"]);
        self.boundary = Some(Boundary {
            before: TaskTables::capture(task_id, tables),
            task: array(&tables["tasks"]["rows"])
                .iter()
                .filter(|r| r["id"] == *task_id)
                .cloned()
                .collect(),
            failures: self.recorder.required_failure_count(),
            budget: self.budget.lock().expect("budget").begin_advance(),
            history_remaining: self.history_remaining,
            last_save: self.last_save,
        });
        self.recorder.begin_task(task_id, tables);
    }
    fn end_task(&mut self, tables: &mut Value, outcome: &StageResult<()>) -> bool {
        let Some(before) = self.boundary.take() else {
            return false;
        };
        let failed_read = self.recorder.required_failure_count() > before.failures;
        let effect = self.recorder.first_effect();
        let rolled_back = failed_read || effect.is_some();
        if rolled_back {
            if failed_read {
                before.before.restore(tables);
            } else {
                effect.expect("effect").restore(tables);
            }
            self.budget
                .lock()
                .expect("budget")
                .restore_advance(before.budget);
            self.history_remaining = before.history_remaining;
            self.last_save = before.last_save;
            self.gaps.push(gap(
                if failed_read {
                    "advance-reads"
                } else {
                    "advance-effects"
                },
                &before.task,
                if failed_read {
                    "Required GET evidence is unavailable for this task"
                } else {
                    "Dependent path stops at its recorded request; provider receipt is unobserved"
                },
            ));
        } else if let Err(e) = outcome {
            self.gaps.push(gap(
                "advance-observation",
                &before.task,
                s(&e.summary["type"]),
            ));
        }
        rolled_back
    }
}

/// Isolate each task's dependent path at its own effect/read boundary. A blocked
/// stop cannot discard another task's already validated collection or repair.
pub(super) fn run<T: ReadTransport + Send>(
    replay: &mut Replay<'_>,
    cma: &mut impl outreach_core::cma::Agents,
    files: &mut Files<T>,
    ports: &mut impl outreach_core::mathesis_delivery::DeliveryPorts,
    runtime: &mut Time,
    recorder: &Recorder,
    gaps: &mut Vec<Value>,
) -> StageResult<()> {
    runtime.recorder = recorder.clone();
    runtime
        .budget
        .lock()
        .expect("budget")
        .pending
        .insert("advance".into(), vec![]);
    recorder.begin_stage("advance", &replay.tables);
    ports.save_forced(&replay.tables)?;
    let options = outreach_core::collection::Options {
        stage_started: Some(runtime.started),
        result_seconds: runtime.result_seconds,
        unit_seconds: runtime.unit_seconds,
        admission_pool: runtime.admission_pool.clone(),
        ..Default::default()
    };
    let outcome = outreach_core::collection::advance(replay, cma, files, ports, runtime, &options);
    gaps.append(&mut runtime.gaps);
    recorder.begin_stage("advance", &replay.tables);
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime(seconds: f64) -> Time {
        let mut budget = Budget::new(0., seconds, 30., &Value::Null).unwrap();
        budget.stages = vec!["advance".into(), "delivery".into()];
        budget.enter("advance");
        Time {
            clock: Clock::new(0., true),
            budget: Arc::new(Mutex::new(budget)),
            history_remaining: 6,
            started: 0.,
            last_save: Some(0.),
            result_seconds: 120.,
            unit_seconds: 240.,
            admission_pool: None,
            recorder: Recorder::default(),
            gaps: vec![],
            boundary: None,
        }
    }

    #[test]
    fn io_deadline_and_exhaustion_match_python_tick_ports() {
        // Execute the production Python runtime before evaluating the Rust ports.
        let python = std::process::Command::new("python3.12")
            .args([
                "-c",
                r#"
import json
from managed.tick import Tick, artifact_io_budget, artifact_io_timeout
clock=lambda:0.0
tick=Tick(30,clock=clock)
with artifact_io_budget(clock,240):
 timeout=artifact_io_timeout(180.0)
 start=min(tick.limit(),240)
tick=Tick(0,clock=clock);tick.stages=['advance','delivery'];tick.current='advance'
tick.allow('advance','task')
print(json.dumps([timeout,start,tick.pending,tick.exhausted,tick.resume]))
"#,
            ])
            .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."))
            .output()
            .unwrap();
        assert!(
            python.status.success(),
            "{}",
            String::from_utf8_lossy(&python.stderr)
        );
        let expected = outreach_canon::parse(std::str::from_utf8(&python.stdout).unwrap()).unwrap();
        let mut time = runtime(30.);
        time.artifact_deadline(Some(240.));
        let timeout =
            outreach_github::Runtime::timeout(&mut time.clock, Some(Duration::from_secs(180)))
                .unwrap()
                .unwrap();
        let start = outreach_cma::transport::TimePort::file_start_remaining(&time.clock).unwrap();
        assert_eq!(
            outreach_cma::transport::TimePort::remaining(&time.clock),
            Some(Duration::from_secs(240))
        );
        let mut exhausted = runtime(0.);
        exhausted.defer("task");
        let budget = exhausted.budget.lock().unwrap();
        assert_eq!(
            Value::Array(vec![
                float(timeout.as_secs_f64()).unwrap(),
                float(start.as_secs_f64()).unwrap(),
                budget.deferred()["units"].clone(),
                budget.exhausted.into(),
                budget.deferred()["resume"].clone(),
            ]),
            expected
        );
    }

    #[test]
    fn failed_read_and_suppressed_effect_restore_all_task_runtime_state() {
        for failed_read in [false, true] {
            let mut time = runtime(0.);
            time.budget
                .lock()
                .unwrap()
                .pending
                .insert("advance".into(), vec!["saved".into()]);
            let before = outreach_canon::parse(
                r#"{
                "tasks":{"rows":[{"id":"other","data":{"validated":true}},
                    {"id":"task","data":{}}]},
                "task_events":{"rows":[{"id":"other","seq":1}]},
                "pipeline_state":{"rows":[{"key":"unrelated","payload":42},
                    {"key":"credit_block","payload":{"probe_task":"task"}},
                    {"key":"sandbox_pool","payload":[]}]},
                "sqlite_sequence":{"rows":[{"name":"task_events","seq":1},
                    {"name":"other","seq":7}]}
            }"#,
            )
            .unwrap();
            let mut tables = before.clone();
            time.begin_task(&object([("id", string("task"))]), &tables);
            assert!(time.history_slot());
            time.artifact_saved(40.);
            time.defer("task");
            tables["tasks"]["rows"][1]["data"]["observed"] = true.into();
            tables["task_events"]["rows"]
                .as_array_mut()
                .unwrap()
                .push(object([("id", string("task")), ("seq", 2.into())]));
            tables["sqlite_sequence"]["rows"][0]["seq"] = 2.into();
            tables["pipeline_state"]["rows"]
                .as_array_mut()
                .unwrap()
                .remove(1);
            tables["pipeline_state"]["rows"]
                .as_array_mut()
                .unwrap()
                .push(object([
                    ("key", string("recheck:result:task")),
                    ("payload", 1800.into()),
                ]));
            let mut expected = before;
            if failed_read {
                time.recorder.failed("ShadowReadMissing");
            } else {
                // A forced save retains validated pre-effect changes for this
                // task without copying another task or its historical events.
                time.recorder.checkpoint(&tables);
                expected = tables.clone();
                time.recorder.record(
                    "cma",
                    "https://example.invalid/stop",
                    "POST",
                    Some("original"),
                    b"",
                );
            }
            tables["tasks"]["rows"][1]["data"]["unobserved"] = true.into();
            tables["task_events"]["rows"]
                .as_array_mut()
                .unwrap()
                .push(object([("id", string("task")), ("seq", 3.into())]));
            tables["sqlite_sequence"]["rows"][0]["seq"] = 3.into();
            tables["pipeline_state"]["rows"][1]["payload"] = string("unobserved");
            assert!(time.end_task(&mut tables, &Ok(())));
            assert_eq!(tables, expected);
            assert_eq!(time.history_remaining, 6);
            assert_eq!(time.last_save, Some(0.));
            let budget = time.budget.lock().unwrap();
            assert_eq!(budget.pending["advance"], ["saved"]);
            assert!(!budget.exhausted);
            assert_eq!(budget.resume, None);
            assert!(budget.unit.is_empty());
        }
    }
}
