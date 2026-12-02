//! Task artifact storage and deadline projection for the pure collection stage.
use super::*;
use outreach_core::collection::{Artifacts, Runtime};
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
    pub recorder: Recorder,
    pub gaps: Vec<Value>,
    pub boundary: Option<Boundary>,
}
pub(super) struct Boundary {
    before: Value,
    task: Vec<Value>,
    failures: usize,
    budget: Budget,
    history_remaining: usize,
    last_save: Option<f64>,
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
        let pending = b.pending.entry("advance".into()).or_default();
        if !pending.iter().any(|v| v == key) {
            pending.push(key.into());
        }
    }
    fn begin_task(&mut self, row: &Value, tables: &Value) {
        let task_id = row.get("history_task").unwrap_or(&row["id"]);
        self.boundary = Some(Boundary {
            before: tables.clone(),
            task: array(&tables["tasks"]["rows"])
                .iter()
                .filter(|r| r["id"] == *task_id)
                .cloned()
                .collect(),
            failures: self.recorder.failures().len(),
            budget: self.budget.lock().expect("budget").clone(),
            history_remaining: self.history_remaining,
            last_save: self.last_save,
        });
        self.recorder.begin_stage("advance", tables);
    }
    fn end_task(&mut self, tables: &mut Value, outcome: &StageResult<()>) -> bool {
        let Some(before) = self.boundary.take() else {
            return false;
        };
        let failed_read = self.recorder.failures().len() > before.failures;
        let effect = self.recorder.first_effect();
        let rolled_back = failed_read || effect.is_some();
        if rolled_back {
            *tables = if failed_read {
                before.before
            } else {
                effect.expect("effect")
            };
            *self.budget.lock().expect("budget") = before.budget;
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
            let before = object([("tasks", object([("rows", Value::Array(vec![]))]))]);
            let mut tables = before.clone();
            time.begin_task(&object([("id", string("task"))]), &tables);
            assert!(time.history_slot());
            time.artifact_saved(40.);
            time.defer("task");
            tables["changed"] = true.into();
            if failed_read {
                time.recorder.failed("ShadowReadMissing");
            } else {
                time.recorder.record(
                    "cma",
                    "https://example.invalid/stop",
                    "POST",
                    Some("original"),
                    b"",
                );
            }
            assert!(time.end_task(&mut tables, &Ok(())));
            assert_eq!(tables, before);
            assert_eq!(time.history_remaining, 6);
            assert_eq!(time.last_save, Some(0.));
            let budget = time.budget.lock().unwrap();
            assert_eq!(budget.pending["advance"], ["saved"]);
            assert!(!budget.exhausted);
            assert_eq!(budget.resume, None);
        }
    }
}
