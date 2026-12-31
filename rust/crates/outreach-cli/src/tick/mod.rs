//! Shadow composition. There is intentionally no live writer entry point here.
//! A shadow checkpoint acknowledges only an owned memory model; every provider
//! mutation crosses a recorder that refuses to send or invent a receipt.
pub mod budget;
mod collection;
pub mod compare;
mod mail;
pub mod transport;
use budget::Budget;
use outreach_canon::{Result, Value, canonical, digest, float, sha256};
use outreach_core::{
    Environment, array,
    ingest::Replay,
    mathesis_delivery::{self as md, DeliveryServices, SourceFile, StageError, StageResult},
    object,
    persistence::{Ledger, Persisted, SavedSnapshot},
    publication::GitHubReleases,
    s, string, truth,
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use transport::{Guard, ReadTransport, Recorder, Wire};

pub(crate) fn error(kind: &str) -> StageError {
    StageError {
        summary: object([("type", string(kind))]),
    }
}
#[derive(Clone)]
pub struct Clock {
    started: Instant,
    wall: f64,
    frozen: bool,
    artifact_deadline: Arc<Mutex<Option<f64>>>,
    artifact_start_deadline: Arc<Mutex<Option<f64>>>,
    checkpoint_seconds: Arc<Mutex<f64>>,
}
impl Clock {
    #[allow(clippy::disallowed_methods)]
    pub fn new(wall: f64, frozen: bool) -> Self {
        Self {
            started: Instant::now(),
            wall,
            frozen,
            artifact_deadline: Arc::new(Mutex::new(None)),
            artifact_start_deadline: Arc::new(Mutex::new(None)),
            checkpoint_seconds: Arc::default(),
        }
    }
    pub fn elapsed(&self) -> f64 {
        if self.frozen {
            0.
        } else {
            self.started.elapsed().as_secs_f64()
        }
    }
    pub fn wall(&self) -> f64 {
        self.wall + self.elapsed()
    }
}
impl outreach_github::transport::Monotonic for Clock {
    fn now(&mut self) -> Duration {
        Duration::from_secs_f64(self.elapsed())
    }
}
impl outreach_github::Runtime for Clock {
    fn timeout(&mut self, default: Option<Duration>) -> StageResult<Option<Duration>> {
        if let Some(deadline) = *self.artifact_deadline.lock().expect("deadline") {
            let left = deadline - self.elapsed();
            if left <= 0. {
                return Err(error("TimeoutError"));
            }
            let left = Duration::from_secs_f64(left);
            Ok(Some(default.map_or(left, |v| v.min(left))))
        } else {
            Ok(default)
        }
    }
    fn sleep(&mut self, duration: Duration) -> StageResult<()> {
        if !self.frozen {
            std::thread::sleep(duration);
        }
        Ok(())
    }
    fn today(&self) -> i64 {
        719_163 + (self.wall / 86400.).floor() as i64
    }
}
impl outreach_mail::Runtime for Clock {
    fn now(&mut self) -> f64 {
        self.wall()
    }
    fn sleep(&mut self, seconds: u64) {
        if !self.frozen {
            std::thread::sleep(Duration::from_secs(seconds));
        }
    }
    fn random_byte(&mut self) -> StageResult<u8> {
        Ok(0)
    } // never transmits MIME
}
impl outreach_cma::transport::TimePort for Clock {
    fn monotonic(&self) -> f64 {
        self.elapsed()
    }
    fn remaining(&self) -> Option<Duration> {
        self.artifact_deadline
            .lock()
            .expect("deadline")
            .map(|deadline| Duration::from_secs_f64((deadline - self.elapsed()).max(0.)))
    }
    fn file_start_remaining(&self) -> Option<Duration> {
        self.artifact_start_deadline
            .lock()
            .expect("deadline")
            .map(|deadline| Duration::from_secs_f64((deadline - self.elapsed()).max(0.)))
    }
    fn sleep(&self, delay: Duration) {
        if !self.frozen {
            std::thread::sleep(delay);
        }
    }
}
#[derive(Clone)]
pub struct Identity {
    pub live: bool,
    pub key: &'static str,
}
impl Identity {
    fn token(&self) -> StageResult<String> {
        if self.live {
            std::env::var(self.key)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| error("CredentialUnavailable"))
        } else {
            Ok("synthetic-shadow-credential".into())
        }
    }
}
impl outreach_github::Credentials for Identity {
    fn token(&self) -> StageResult<outreach_github::Secret> {
        outreach_github::Secret::new(self.token()?)
    }
    fn available(&self) -> bool {
        !self.live || std::env::var(self.key).is_ok_and(|v| !v.is_empty())
    }
}
impl outreach_mail::Credentials for Identity {
    fn access_token(&mut self) -> StageResult<String> {
        self.token()
    }
}
impl outreach_cma::transport::Credentials for Identity {
    fn access_token(&self) -> outreach_cma::Result<Option<String>> {
        self.token().map(Some).map_err(|_| outreach_cma::Error {
            status: None,
            body: Value::Null,
            kind: outreach_cma::ProblemKind::Invalid,
            request_may_have_been_sent: false,
        })
    }
}
impl outreach_live::credentials::Credentials for Identity {
    fn mathesis(&mut self) -> StageResult<outreach_live::credentials::Secret> {
        if self.live {
            outreach_live::credentials::Credentials::mathesis(
                &mut outreach_live::credentials::Environment,
            )
        } else {
            outreach_live::credentials::Secret::new(self.token()?)
        }
    }
}

type Releases<T> = outreach_github::Releases<Wire<T>, Identity, Clock>;
fn releases<T: ReadTransport>(
    wire: Wire<T>,
    clock: &Clock,
    live: bool,
    repo: &str,
    branch: &str,
) -> StageResult<Releases<T>> {
    outreach_github::Releases::new(
        wire.clone(),
        Identity {
            live,
            key: "GH_TOKEN",
        },
        clock.clone(),
        repo,
        branch,
    )
}
pub struct Store<T>(Releases<T>);
impl<T: ReadTransport> outreach_live::github::ReleaseStore for Store<T> {
    fn release(&mut self, tag: &str) -> StageResult<Value> {
        self.0.release(tag)
    }
    fn download(&mut self, tag: &str, name: &str) -> StageResult<SourceFile> {
        self.0.download(tag, name)
    }
    fn upload_link(
        &mut self,
        permit: Persisted<md::LinkIntent>,
        tag: &str,
        file: SourceFile,
    ) -> StageResult<()> {
        self.0.upload_reading_link(permit, tag, &file)?;
        Ok(())
    }
    fn save_link_receipt(
        &mut self,
        _: outreach_live::shortnotes::QueuedLink,
        _: &str,
        _: &Value,
    ) -> StageResult<()> {
        Err(error("ShadowLinkCoverageGap"))
    }
}
impl<T: ReadTransport> outreach_core::prior_work_issues::Evidence for Store<T> {
    fn download(&mut self, row: &Value, name: &str) -> StageResult<SourceFile> {
        let artifact = array(&row["data"]["result"]["artifacts"])
            .iter()
            .find(|v| v["name"] == name)
            .ok_or_else(|| error("ArtifactMissing"))?;
        let file = self.0.download(s(&artifact["release_tag"]), name)?;
        if artifact["sha256"] != sha256(&file.bytes)
            || artifact["bytes"].as_u64() != Some(file.bytes.len() as u64)
        {
            return Err(error("ArtifactMismatch"));
        }
        Ok(file)
    }
}
struct Inputs<T>(Releases<T>);
impl<T: ReadTransport> outreach_core::mailbox::attachments::Inputs for Inputs<T> {
    fn assets(&mut self, tag: &str) -> StageResult<Value> {
        let release = self.0.release(tag)?;
        Ok(Value::Object(
            array(&release["assets"])
                .iter()
                .map(|a| (s(&a["name"]).into(), a.clone()))
                .collect(),
        ))
    }
    fn download(&mut self, tag: &str, name: &str) -> StageResult<Vec<u8>> {
        Ok(self.0.download(tag, name)?.bytes)
    }
    fn upload(
        &mut self,
        files: Vec<outreach_core::mailbox::attachments::InputFile>,
        tag: &str,
        _: &mut Value,
    ) -> StageResult<()> {
        for f in &files {
            if f.reference["name"] != f.file.name
                || f.reference["bytes"].as_u64() != Some(f.file.bytes.len() as u64)
                || f.reference["sha256"] != sha256(&f.file.bytes)
            {
                return Err(error("AttachmentMismatch"));
            }
        }
        self.0
            .preserve_task_files(tag, &files.into_iter().map(|f| f.file).collect::<Vec<_>>())?;
        Ok(())
    }
}
/// This adapter never writes the source snapshot, a working SQLite database or
/// a control Release. Virtual save observations cannot escape this composition.
struct MemoryServices<T> {
    catalog: Value,
    budget: Arc<Mutex<Budget>>,
    recorder: Recorder,
    clock: Clock,
    releases: Store<T>,
    saves: Vec<Value>,
    generation: u64,
}
impl<T: ReadTransport> DeliveryServices for MemoryServices<T> {
    fn ledger_tag(&self) -> &str {
        "outreach-control"
    }
    fn save_forced(&mut self, tables: &Value) -> StageResult<SavedSnapshot> {
        let started = self.clock.elapsed();
        self.recorder.checkpoint(tables);
        self.generation += 1;
        let hash = digest(tables)?;
        self.saves.push(object([
            ("virtual", true.into()),
            ("logical_sha256", string(&hash)),
        ]));
        *self
            .clock
            .checkpoint_seconds
            .lock()
            .expect("checkpoint time") += self.clock.elapsed() - started;
        Ok(SavedSnapshot {
            generation: self.generation,
            digest: hash,
        })
    }
    fn save(&mut self, _: &Value) -> StageResult<()> {
        Ok(())
    }
    fn source(&mut self, descriptor: &Value) -> StageResult<SourceFile> {
        outreach_live::github::source(&mut self.releases, descriptor)
    }
    fn allow(&mut self, lane: &str, key: &str) -> bool {
        let mut b = self.budget.lock().expect("budget");
        self.recorder.context(&b.current, key);
        b.allow(lane, key, self.clock.elapsed())
    }
    fn previous(&self, lane: &str) -> Vec<String> {
        self.budget
            .lock()
            .expect("budget")
            .previous
            .get(lane)
            .cloned()
            .unwrap_or_default()
    }
    fn queue_public_link(&mut self, permit: Persisted<md::LinkIntent>) -> StageResult<Value> {
        outreach_live::shortnotes::queue_public_link(&mut self.releases, &mut self.catalog, permit)
    }
}
struct Contacts {
    original: String,
    current: String,
    recorder: Recorder,
}
impl outreach_core::sent_events::ContactTables for Contacts {
    fn render(&mut self, contacts: &Value) -> StageResult<()> {
        self.current = digest(contacts)?;
        Ok(())
    }
    fn needs_push(&mut self) -> StageResult<bool> {
        Ok(self.original != self.current)
    }
    fn commit_tables(
        &mut self,
        _: Persisted<outreach_core::sent_events::ContactIntent>,
    ) -> StageResult<()> {
        self.recorder.failed("ShadowContactCommitCoverageGap");
        Err(error("ShadowContactCommitCoverageGap"))
    }
}
impl outreach_core::delivery::MailRegistry for Contacts {
    fn register(&mut self, _: &Value) -> StageResult<Option<Value>> {
        self.recorder.failed("ShadowContactRegistrationCoverageGap");
        Err(error("ShadowContactRegistrationCoverageGap"))
    }
}
pub struct Options {
    pub now: f64,
    pub seconds: f64,
    pub grace: f64,
    pub pool_idle_seconds: f64,
    pub result_seconds: f64,
    pub result_unit_seconds: f64,
    pub caps: BTreeMap<String, f64>,
    pub live_reads: bool,
    pub generation: i64,
    pub engine: PathBuf,
    pub root: PathBuf,
    pub revision: String,
    pub policy_revision: Option<String>,
    pub secret: Vec<u8>,
    pub repo: String,
    pub branch: String,
}
fn state(tables: &Value, key: &str) -> Value {
    array(&tables["pipeline_state"]["rows"])
        .iter()
        .find(|r| r["key"] == key)
        .map(|r| r["payload"].clone())
        .unwrap_or(Value::Null)
}
fn set_state(tables: &mut Value, key: &str, payload: Value) {
    let rows = tables["pipeline_state"]["rows"]
        .as_array_mut()
        .expect("restored state table");
    let value = object([("key", string(key)), ("payload", payload)]);
    if let Some(i) = rows.iter().position(|r| r["key"] == key) {
        rows[i] = value;
    } else {
        rows.push(value);
    }
}
fn gap(stage: &str, tasks: &[Value], reason: &str) -> Value {
    gap_ids(
        stage,
        tasks.iter().map(|r| r["id"].clone()).collect(),
        reason,
    )
}
fn gap_ids(stage: &str, ids: Vec<Value>, reason: &str) -> Value {
    object([
        ("stage", string(stage)),
        ("reason", string(reason)),
        ("task_ids", Value::Array(ids)),
    ])
}
fn task_identity(table: &str, row: &Value) -> Value {
    if table == "tasks" || table == "task_events" {
        row["id"].clone()
    } else {
        outreach_core::fallback(&[
            &row["task_id"],
            &row["payload"]["task_id"],
            &row["envelope"]["task_id"],
        ])
        .clone()
    }
}
/// Compare persisted cells independently of the clock normalization in offline
/// scenario dumps. Only hashes and state/revision/operation identities escape.
pub fn changes(before: &Value, after: &Value, stage: &str) -> Result<Vec<Value>> {
    let mut changes = vec![];
    let names: std::collections::BTreeSet<_> = before
        .as_object()
        .into_iter()
        .flatten()
        .chain(after.as_object().into_iter().flatten())
        .map(|(k, _)| k.as_str())
        .collect();
    for table in names {
        if table == "sqlite_sequence" {
            continue;
        }
        let old = array(&before[table]["rows"]);
        let new = array(&after[table]["rows"]);
        let keys = array(
            after[table]
                .get("primary_key")
                .unwrap_or(&before[table]["primary_key"]),
        );
        let identity = |r: &Value| -> Result<String> {
            canonical(&Value::Array(
                keys.iter().map(|k| r[s(k)].clone()).collect(),
            ))
        };
        let old: BTreeMap<_, _> = old
            .iter()
            .map(|r| Ok((identity(r)?, r)))
            .collect::<Result<_>>()?;
        let new: BTreeMap<_, _> = new
            .iter()
            .map(|r| Ok((identity(r)?, r)))
            .collect::<Result<_>>()?;
        for key in old
            .keys()
            .chain(new.keys())
            .collect::<std::collections::BTreeSet<_>>()
        {
            let a = old.get(key).copied().unwrap_or(&Value::Null);
            let b = new.get(key).copied().unwrap_or(&Value::Null);
            if row_digest(a)? == row_digest(b)? {
                continue;
            }
            let id = task_identity(table, if b.is_null() { a } else { b });
            changes.push(object([
                ("stage", string(stage)),
                ("table", string(table)),
                ("key", string(key)),
                ("task_id", id),
                ("before_sha256", string(row_digest(a)?)),
                ("after_sha256", string(row_digest(b)?)),
                ("before_state", a["state"].clone()),
                ("after_state", b["state"].clone()),
                ("before_revision", a["revision"].clone()),
                ("after_revision", b["revision"].clone()),
                ("handles_before", handles(a)),
                ("handles_after", handles(b)),
            ]));
        }
    }
    Ok(changes)
}
pub fn row_digest(row: &Value) -> Result<String> {
    let mut row = row.clone();
    if let Some(m) = row.as_object_mut() {
        m.retain(|key, _| !key.starts_with("_replay_"));
    }
    digest(&row)
}
pub fn inventory(tables: &Value) -> Result<Vec<Value>> {
    let mut output = vec![];
    for (table, model) in tables.as_object().into_iter().flatten() {
        if table == "sqlite_sequence" {
            continue;
        }
        let keys = array(&model["primary_key"]);
        for row in array(&model["rows"]) {
            output.push(object([
                ("table", string(table)),
                (
                    "key",
                    string(canonical(&Value::Array(
                        keys.iter().map(|k| row[s(k)].clone()).collect(),
                    ))?),
                ),
                ("sha256", string(row_digest(row)?)),
                ("task_id", task_identity(table, row)),
                ("state", row["state"].clone()),
                ("revision", row["revision"].clone()),
                ("handles", handles(row)),
            ]));
        }
    }
    Ok(output)
}
fn handles(value: &Value) -> Value {
    fn visit(v: &Value, path: &str, out: &mut Value) {
        if let Some(m) = v.as_object() {
            for (k, v) in m {
                let path = format!("{path}/{k}");
                if [
                    "agent_id",
                    "response_id",
                    "operation_id",
                    "create_key",
                    "admit_key",
                    "idempotency_key",
                    "attempt_key",
                    "command_key",
                    "stop_key",
                    "delete_key",
                    "retire_key",
                    "remote_id",
                    "submission_id",
                    "manuscript_id",
                    "internetMessageId",
                ]
                .contains(&k.as_str())
                {
                    out[&path] = v.clone();
                } else {
                    visit(v, &path, out);
                }
            }
        } else if let Some(a) = v.as_array() {
            for (i, v) in a.iter().enumerate() {
                visit(v, &format!("{path}/{i}"), out);
            }
        }
    }
    let mut out = object([]);
    visit(value, "", &mut out);
    out
}
pub fn run<T: ReadTransport + Send>(
    tables: Value,
    env: &Environment<'_>,
    reader: T,
    options: &Options,
) -> StageResult<Value> {
    outreach_core::validate_lanes(&env.config)?;
    let clock = Clock::new(options.now, !options.live_reads);
    let mut b = Budget::new(
        0.,
        options.seconds,
        options.grace,
        &state(&tables, "tick_deferred"),
    )?;
    let backlog = outreach_core::delivery::sendable_backlog(&Replay::new(
        tables.clone(),
        options.generation,
        options.now,
        env,
        &|_| {
            Err(outreach_canon::Error::new(
                "No resource read during budget planning",
            ))
        },
    ))?;
    b.configure(
        &env.config,
        array(&tables["tasks"]["rows"]),
        &options.caps,
        backlog,
    )?;
    let plan = b.plan()?;
    let rotation = b.stages.clone();
    let budget = Arc::new(Mutex::new(b));
    let recorder = Recorder::default();
    let wire = Wire(Guard {
        reader: Arc::new(Mutex::new(reader)),
        recorder: recorder.clone(),
    });
    let make_release = || {
        releases(
            wire.clone(),
            &clock,
            options.live_reads,
            &options.repo,
            &options.branch,
        )
    };
    let mut ports = Ledger::new(MemoryServices {
        catalog: env.tables["publications"].clone(),
        budget: budget.clone(),
        recorder: recorder.clone(),
        clock: clock.clone(),
        releases: Store(make_release()?),
        saves: vec![],
        generation: options.generation.max(0) as u64,
    });
    let resource_store = std::cell::RefCell::new(Store(make_release()?));
    let resource = |descriptor: &Value| {
        outreach_live::github::source(&mut *resource_store.borrow_mut(), descriptor)
            .map(|f| f.bytes)
            .map_err(|_| outreach_canon::Error::new("Reviewed resource unavailable"))
    };
    let mut replay = Replay::new(tables, options.generation, options.now, env, &resource);
    let research = |request: &Value| {
        crate::policy::shortnote_workflow(&options.root, &options.engine, request)
    };
    replay.shortnote_workflow = Some(&research);
    let note_release = |tag: &str| {
        outreach_live::github::ReleaseStore::release(&mut *resource_store.borrow_mut(), tag)
            .map_err(|_| outreach_canon::Error::new("Short-note release inventory is unavailable"))
    };
    replay.note_release = Some(&note_release);
    let pending_mail_journal = |known: &std::collections::BTreeSet<String>| {
        resource_store
            .borrow_mut()
            .0
            .has_unseen_mail_journal(known)
            .map_err(|_| outreach_canon::Error::new("Mail delivery journal is unavailable"))
    };
    replay.pending_mail_journal = Some(&pending_mail_journal);
    let mut gh = make_release()?;
    let mut inputs = Inputs(make_release()?);
    let mut evidence = Store(make_release()?);
    let mut notes = outreach_live::shortnotes::Notes {
        releases: Store(make_release()?),
        validators: outreach_live::shortnotes::PythonValidators {
            engine_root: options.engine.clone(),
            temporary_root: std::env::temp_dir(),
            python: "python3.12".into(),
        },
    };
    let mut settings = env.config["mailbox"].clone();
    settings["mathesis_base_url"] = outreach_core::delivery::mathesis::base_url(&env.config).into();
    for (key, value) in outreach_mail::presentation::mail_settings(&env.config)?
        .as_object()
        .expect("mail settings")
    {
        settings[key] = value.clone();
    }
    settings["reconciled"] =
        env.tables["operations"]["processing_boundary"]["mailbox_reconciled"].clone();
    let mailbox = outreach_mail::GraphMailbox::new(
        outreach_mail::Graph::new(
            wire.clone(),
            Identity {
                live: options.live_reads,
                key: "OUTREACH_GRAPH_ACCESS_TOKEN",
            },
            clock.clone(),
        ),
        settings,
    )?;
    let mut mailbox = mail::Mailbox {
        inner: mailbox,
        recorder: recorder.clone(),
    };
    let mut mathesis = outreach_live::mathesis::Mathesis::new(
        wire.clone(),
        Identity {
            live: options.live_reads,
            key: "MATHESIS_ACCESS_TOKEN",
        },
        s(&env.config["mathesis"]["base_url"]),
        s(&env.config["mathesis"]["base_url"]),
        s(&env.config["credentials"]["nyx_owner"]),
    )?;
    let proxy = outreach_github::Proxy::new(
        s(&env.config["credentials"]["nyx_base_url"]),
        s(&env.config["github"]["service"]),
        s(&env.config["github"]["user_service_id"]),
    )?;
    let mut issues = outreach_github::Issues::new(
        wire.clone(),
        Identity {
            live: options.live_reads,
            key: "CMA_ACCESS_TOKEN",
        },
        clock.clone(),
        proxy,
    );
    let cma_config = outreach_cma::Config::from_settings(&env.config["cma"])
        .map_err(|_| error("InvalidCmaSettings"))?;
    let mut cma = outreach_cma::Cma::new(
        cma_config,
        wire.clone(),
        Identity {
            live: options.live_reads,
            key: "CMA_ACCESS_TOKEN",
        },
        clock.clone(),
    )
    .map_err(|_| error("InvalidCmaSettings"))?;
    let mut collected_files = collection::Files {
        releases: make_release()?,
        repo: options.repo.clone(),
    };
    let mut collection_time = collection::Time {
        clock: clock.clone(),
        budget: budget.clone(),
        history_remaining: 6,
        started: 0.,
        last_save: None,
        result_seconds: options.result_seconds,
        unit_seconds: options.result_unit_seconds,
        admission_pool: None,
        recorder: recorder.clone(),
        gaps: vec![],
        boundary: None,
    };
    let mut contacts = env.tables["contacts"].clone();
    let mut store = Contacts {
        original: digest(&contacts)?,
        current: digest(&contacts)?,
        recorder: recorder.clone(),
    };
    let mut stages = vec![];
    let mut gaps = vec![];
    let mut transitions = vec![];
    let names: Vec<_> = [
        "ingest",
        "oracle-capacity",
        "mailbox-intake",
        "reply-holding",
        "pipeline",
    ]
    .into_iter()
    .map(str::to_owned)
    .chain(rotation)
    .chain(
        ["owner-drafts", "final-save"]
            .into_iter()
            .map(str::to_owned),
    )
    .collect();
    let mut delivered = md::StageOptions {
        attempted: Some(Default::default()),
        ..Default::default()
    };

    let absent = env.config["mailbox_adapter"] != "microsoft-graph";
    let datetime = outreach_core::mailbox::utc_stamp_micros((options.now * 1_000_000.) as i64);
    for name in names {
        budget.lock().expect("budget").enter(&name);
        recorder.begin_stage(&name, &replay.tables);
        let before = replay.tables.clone();
        let start = recorder.actions().len();
        let missing_start = recorder.required_failure_count();
        let gap_start = gaps.len();
        let result: StageResult<()> = (|| {
            match name.as_str() {
                "ingest" => {
                    replay.restore()?;
                    gaps.push(gap(
                        &name,
                        replay.rows("tasks"),
                        "Workflow/home-recipient compatibility migrations remain uncovered",
                    ));
                    let release = gh.release("outreach-control")?;
                    let mut assets = vec![];
                    for value in array(&release["assets"]) {
                        let name = s(&value["name"]);
                        if name.ends_with(".json")
                            && outreach_core::ingest::INPUT_PREFIXES
                                .iter()
                                .any(|p| name.starts_with(p))
                        {
                            let asset = outreach_github::Asset::from_inventory(value)?;
                            let raw = gh.download_observed_asset("outreach-control", &asset)?;
                            assets.push(outreach_core::ingest::InputAsset {
                                metadata: value.clone(),
                                raw,
                            });
                        }
                    }
                    replay.ingest(&assets, &options.secret)?;
                    ports.save_forced(&replay.tables)?;
                }
                "oracle-capacity" => {
                    if ports.allow("setup", "oracle-capacity") {
                        gaps.push(gap(
                            &name,
                            &[],
                            "Oracle-capacity read adapter is not composed",
                        ));
                    }
                }
                "pipeline" => {
                    if ports.allow("pipeline", "reconcile") {
                        gaps.push(gap(
                            &name,
                            replay.rows("tasks"),
                            "Pipeline reconciliation coordinator policy is not ported/composed",
                        ));
                    }
                }
                "mailbox-intake" => {
                    if !absent && ports.allow("mailbox-intake", "mailbox") {
                        // Keep previous for ordering, rebuild pending from denied units.
                        if !truth(&env.config["paused"]) && truth(&env.config["kinds"]["reply"]) {
                            budget
                                .lock()
                                .expect("budget")
                                .pending
                                .remove("mailbox-intake");
                        }
                        outreach_core::mailbox::advance(
                            &mut replay,
                            &mut mailbox,
                            &mut inputs,
                            &mut ports,
                            &outreach_core::mailbox::Options {
                                absent,
                                datetime: datetime.clone(),
                                binding: object([
                                    ("source_revision", string(&options.revision)),
                                    (
                                        "policy_revision",
                                        options
                                            .policy_revision
                                            .as_ref()
                                            .map(string)
                                            .unwrap_or(Value::Null),
                                    ),
                                ]),
                                previous: ports_previous(&budget, "mailbox-intake"),
                            },
                        )?;
                    }
                }
                "advance" => {
                    collection_time.started = clock.elapsed();
                    collection_time.last_save = Some(clock.elapsed());
                    collection_time.history_remaining = 6;
                    let config = if truth(&env.config["sandbox_pool"]) {
                        env.config["sandbox_pool"].clone()
                    } else {
                        object([
                            ("max_sandboxes", 1.into()),
                            ("agents_per_sandbox", 1.into()),
                        ])
                    };
                    let mut p = outreach_core::sandbox_pool::SandboxPool::new(
                        &mut replay,
                        &config,
                        &env.config["kinds"],
                        Value::Array(
                            outreach_core::linked_contacts(array(&before["tasks"]["rows"]), env)?
                                .into_iter()
                                .map(string)
                                .collect(),
                        ),
                        i64::from(
                            !truth(&env.config["paused"])
                                && truth(&env.config["automation"]["enabled"])
                                && env.config["independent_review"]["enabled"] == true,
                        ),
                        options.pool_idle_seconds,
                    )?;
                    let rows = replay.rows("tasks").to_vec();
                    budget.lock().expect("budget").pending.remove("pool-health");
                    let health = p.health_with_budget(
                        &mut replay,
                        &mut cma,
                        &mut ports,
                        &rows,
                        Some(&mut collection_time),
                    );
                    // Do not clear the pool's boundary when starting task-local
                    // projections. Dependent work requires its read evidence.
                    if recorder.first_effect().is_some() {
                        return Ok(());
                    }
                    if recorder.required_failure_count() > missing_start {
                        replay.tables = before.clone();
                        gaps.push(gap("pool-health-reads", replay.rows("tasks"), "Pool health evidence is unavailable; dependent advance work is deferred"));
                        return Ok(());
                    }
                    health?;
                    collection_time.admission_pool =
                        truth(&env.config["sandbox_pool"]).then(|| p.runtime.clone());
                    collection::run(
                        &mut replay,
                        &mut cma,
                        &mut collected_files,
                        &mut ports,
                        &mut collection_time,
                        &recorder,
                        &mut gaps,
                    )?;
                    let local: Vec<_> = replay
                        .rows("tasks")
                        .iter()
                        .filter(|r| outreach_core::sandbox_pool::local_queued(r, &env.config))
                        .map(|r| r["id"].clone())
                        .collect();
                    if !local.is_empty() {
                        gaps.push(gap_ids(
                            "local-admission-checks",
                            local,
                            "Local workflow repins, policy holds and answer supersession remain uncovered",
                        ));
                    }
                    let uncovered: Vec<_> = replay
                        .rows("tasks")
                        .iter()
                        .filter(|r| {
                            (outreach_core::collection::active(&r["state"])
                                && !truth(&r["data"]["completed_response"])
                                && !(["admitting", "admission-unknown"].contains(&s(&r["state"]))
                                    && truth(&r["data"]["repairs"])))
                                || (r["state"] == "queued"
                                    && !outreach_core::sandbox_pool::local_queued(r, &env.config))
                        })
                        .cloned()
                        .collect();
                    if !uncovered.is_empty() {
                        let correspondence =
                            outreach_core::linked_contacts(replay.rows("tasks"), env)?;
                        let quota_lanes = outreach_core::lane_summary(replay.rows("tasks"), env)?
                            .as_object()
                            .map(|lanes| lanes.keys().cloned().collect())
                            .unwrap_or_default();
                        let deferred = ports_previous(&budget, "advance")
                            .into_iter()
                            .enumerate()
                            .map(|(index, id)| (id, index))
                            .collect();
                        let mut uncovered = uncovered;
                        for row in &mut uncovered {
                            row["queue_order"] = replay.queue_order(row)?;
                        }
                        let uncovered = outreach_core::admission::dispatch_order(
                            &uncovered,
                            &env.config,
                            &correspondence,
                            &deferred,
                            &quota_lanes,
                        );
                        gaps.push(gap("execution-admission", &uncovered, "Credit/execution recovery, admission gates, prompt preparation and creation remain uncovered"));
                    }
                    let rows = replay.rows("tasks").to_vec();
                    // Task retirement observed live references before stopping
                    // them. Carry that runtime forward into the same pool's idle
                    // pass so it cannot overwrite the refreshed idle clock.
                    p.runtime["entries"] = state(&replay.tables, "sandbox_pool");
                    let before_idle = replay.tables.clone();
                    let idle_failures = recorder.required_failure_count();
                    let idle = p.idle(&mut replay, &mut cma, &mut ports, &rows);
                    if recorder.required_failure_count() > idle_failures {
                        replay.tables = before_idle;
                        gaps.push(gap("pool-idle-reads", replay.rows("tasks"), "Pool idle evidence is unavailable; prior task projections are retained"));
                        recorder.begin_stage("advance", &replay.tables);
                    } else {
                        idle?;
                    }
                    p.report_memory(&mut replay, &rows)?;
                }
                "delivery" => {
                    // Replay the complete immutable inventory before mail work,
                    // including boundaries newer than the restored snapshot.
                    let mut known: std::collections::BTreeSet<_> = replay
                        .rows("input_asset_receipts")
                        .iter()
                        .filter_map(|r| r["identity"].as_str().map(str::to_owned))
                        .collect();
                    for row in replay.rows("pipeline_state") {
                        let identity = || outreach_canon::input_identity(&row["payload"]["asset"]);
                        if s(&row["key"]).starts_with("send-journal-quarantine:") {
                            known.remove(&identity()?);
                        } else if s(&row["key"]).starts_with("send-journal-resolved:")
                            && row["payload"]["resolution"] == "retired"
                        {
                            known.insert(identity()?);
                        }
                    }
                    let journal_receipts = if absent {
                        vec![]
                    } else {
                        gh.journal_receipts(&known)?
                    };
                    outreach_core::delivery::advance(
                        &mut replay,
                        &mut mailbox,
                        &mut store,
                        &mut ports,
                        &outreach_core::delivery::Options {
                            absent,
                            queue_now: clock.wall(),
                            previous: ports_previous(&budget, "delivery"),
                            journal_receipts,
                        },
                    )?;
                }
                "sent-events" => {
                    outreach_core::sent_events::advance(
                        &mut replay,
                        &mut contacts,
                        &mut mailbox,
                        &mut store,
                        &mut ports,
                        &datetime,
                        &outreach_core::sent_events::Options {
                            absent,
                            max_pages: None,
                        },
                    )?;
                }
                "mathesis" => {
                    delivered.previous = ports_previous(&budget, "mathesis");
                    md::advance_with_options(
                        &mut replay,
                        &mut mathesis,
                        &mut ports,
                        &options.secret,
                        &mut delivered,
                    )?;
                    outreach_core::publication::advance(
                        &mut replay,
                        &mut gh,
                        &mut notes,
                        &mut ports,
                        &options.secret,
                        &outreach_core::publication::Options {
                            previous: ports_previous(&budget, "publication"),
                        },
                    )?;
                    delivered.again = true;
                    md::advance_with_options(
                        &mut replay,
                        &mut mathesis,
                        &mut ports,
                        &options.secret,
                        &mut delivered,
                    )?;
                }
                "formalization-requests" => outreach_core::formalization_requests::advance(
                    &mut replay,
                    &mut issues,
                    &mut ports,
                )?,
                "prior-work-issues" => outreach_core::prior_work_issues::advance(
                    &mut replay,
                    &mut issues,
                    &mut evidence,
                    &mut ports,
                )?,
                "final-save" => {
                    let deferred = budget.lock().expect("budget").deferred();
                    if truth(&deferred["units"]) || truth(&deferred["resume"]) {
                        set_state(&mut replay.tables, "tick_deferred", deferred);
                    } else if let Some(rows) =
                        replay.tables["pipeline_state"]["rows"].as_array_mut()
                    {
                        rows.retain(|r| r["key"] != "tick_deferred");
                    }
                }
                _ => gaps.push(gap(
                    &name,
                    replay.rows("tasks"),
                    "Coordinator policy is not ported/composed; phase is explicitly uncovered",
                )),
            }
            Ok(())
        })();
        let stopped_at_effect = recorder.first_effect();
        if let Some(tables) = stopped_at_effect {
            // Adapter errors caused by suppression are not production effects.
            // Carry only the intent checkpoint into later independent phases.
            tables.restore(&mut replay.tables);
            gaps.push(gap(&name,replay.rows("tasks"),"Dependent path truncated at suppressed write; post-write receipts and transitions were not simulated"));
        }
        if recorder.required_failure_count() > missing_start && name != "advance" {
            replay.tables = before.clone();
            gaps.push(gap(&name,replay.rows("tasks"),"Missing/failed GET observation; no provider failure or downstream transition is inferred from unavailable shadow evidence"));
        }
        let delta = changes(&before, &replay.tables, &name)?;
        transitions.extend(delta);
        let status = if recorder.required_failure_count() > missing_start {
            "unavailable-read"
        } else if recorder.actions().len() > start {
            "truncated-at-effect"
        } else if let Err(ref e) = result {
            s(&e.summary["type"])
        } else if gaps.len() > gap_start {
            "partial"
        } else {
            "evaluated"
        };
        if status != "evaluated"
            && status != "truncated-at-effect"
            && status != "unavailable-read"
            && !(name == "advance" && status == "partial")
        {
            gaps.push(gap(&name, replay.rows("tasks"), status));
        }
        stages.push(object([
            ("stage", string(&name)),
            ("status", string(status)),
            (
                "intended_requests",
                (recorder.actions().len() - start).into(),
            ),
        ]));
        budget.lock().expect("budget").finish_stage();
    }
    let actions = recorder.actions();
    let task_reports: Vec<_> = replay
        .rows("tasks")
        .iter()
        .map(|row| {
            let id = &row["id"];
            object([
                ("task_id", id.clone()),
                (
                    "actions",
                    Value::Array(
                        actions
                            .iter()
                            .filter(|a| a["task_id"] == *id)
                            .cloned()
                            .collect(),
                    ),
                ),
                (
                    "transitions",
                    Value::Array(
                        transitions
                            .iter()
                            .filter(|a| a["task_id"] == *id)
                            .cloned()
                            .collect(),
                    ),
                ),
                (
                    "uncovered_stages",
                    Value::Array(
                        gaps.iter()
                            .filter(|g| array(&g["task_ids"]).contains(id))
                            .map(|g| g["stage"].clone())
                            .collect(),
                    ),
                ),
            ])
        })
        .collect();
    Ok(object([
        ("schema_version", string("outreach-shadow.v1")),
        ("mode", string("shadow")),
        ("complete", false.into()),
        ("production_switch_ready", false.into()),
        ("now", float(options.now)?),
        ("snapshot_generation", options.generation.into()),
        (
            "input_sha256",
            string(digest(&object([
                ("config", env.config.clone()),
                ("tables", env.tables.clone()),
            ]))?),
        ),
        ("budget", plan),
        ("stages", Value::Array(stages)),
        ("coverage_gaps", Value::Array(gaps)),
        ("actions", Value::Array(actions)),
        ("tasks", Value::Array(task_reports)),
        ("reads", Value::Array(recorder.reads())),
        ("read_failures", Value::Array(recorder.failures())),
        ("transitions", Value::Array(transitions)),
        (
            "virtual_checkpoints",
            Value::Array(ports.services().saves.clone()),
        ),
        (
            "expected_python_differences",
            Value::Array(vec![
                string(
                    "Shadow has virtual saves and no job save reserve. It models rotation on unit denial only. Python can also advance the rotation at a nested check_work cutoff.",
                ),
                string(
                    "CMA reads enforce 45 MiB JSON/64 KiB header bounds and a 30 MiB aggregate artifact batch; Python has broader/unbounded reads",
                ),
                string(
                    "GitHub upload completion requires exact asset-ID readback with uploaded state, name, size and SHA-256",
                ),
                string("GitHub inventories paginate completely and refuse duplicate IDs/names"),
                string(
                    "Merged CMA retirement observes accepted stop/delete on later invocations and retains uncertain keys/slots; Python may poll within the original call",
                ),
                string(
                    "Shadow stops at the first effect boundary on each dependent path; provider receipts and subsequent effects are unobserved",
                ),
            ]),
        ),
    ]))
}
fn ports_previous(b: &Arc<Mutex<Budget>>, lane: &str) -> Vec<String> {
    b.lock()
        .expect("budget")
        .previous
        .get(lane)
        .cloned()
        .unwrap_or_default()
}
