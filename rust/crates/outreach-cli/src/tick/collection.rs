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
    }
    fn defer(&mut self, key: &str) {
        let mut b = self.budget.lock().expect("budget");
        let pending = b.pending.entry("advance".into()).or_default();
        if !pending.iter().any(|v| v == key) {
            pending.push(key.into());
        }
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
    let ids: Vec<_> = outreach_core::admission::dispatch_order(
        replay.rows("tasks"),
        &replay.environment.config,
        &Default::default(),
        &Default::default(),
        &Default::default(),
    )
    .into_iter()
    .filter(|r| truth(&r["data"]["agent_id"]) || truth(&r["data"]["execution_history"]))
    .map(|r| r["id"].clone())
    .collect();
    for id in ids {
        let before = replay.tables.clone();
        let failures = recorder.failures().len();
        recorder.begin_stage("advance", &before);
        ports.save_forced(&replay.tables)?;
        let stage_started = runtime.started;
        let result_seconds = runtime.result_seconds;
        let unit_seconds = runtime.unit_seconds;
        let result = outreach_core::collection::advance(
            replay,
            cma,
            files,
            ports,
            runtime,
            &outreach_core::collection::Options {
                stage_started: Some(stage_started),
                result_seconds,
                unit_seconds,
                task_ids: Some([s(&id).to_owned()].into_iter().collect()),
                ..Default::default()
            },
        );
        let task = before["tasks"]["rows"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|r| r["id"] == id)
            .cloned()
            .collect::<Vec<_>>();
        if let Some(saved) = recorder.first_effect() {
            replay.tables = saved;
            gaps.push(gap(
                "advance-effects",
                &task,
                "Dependent path stops at its recorded request; provider receipt is unobserved",
            ));
        }
        if recorder.failures().len() > failures {
            replay.tables = before;
            gaps.push(gap(
                "advance-reads",
                &task,
                "Required GET evidence is unavailable for this task",
            ));
        } else if let Err(e) = result {
            gaps.push(gap("advance-observation", &task, s(&e.summary["type"])));
        }
    }
    recorder.begin_stage("advance", &replay.tables);
    Ok(())
}
