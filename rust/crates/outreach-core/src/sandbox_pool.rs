//! Offline CMA pool. Placement counts are telemetry; admission switches never
//! enter the retirement predicate. CMA owns its bounded stop-before-delete
//! protocol; retirement receives the original checkpointed handle and ownership.
use crate::mathesis_delivery::{DeliveryPorts, StageError, StageResult};
use crate::persistence::Persisted;
use crate::sandbox_lifecycle;
use crate::tick_budget::PoolHealthWindow;
use crate::{array, ingest::Replay, object, s, string, truth, validation::require};
use outreach_canon::Value;
use outreach_model::TaskKind;
use std::collections::BTreeSet;

pub const HEALTHY: [&str; 4] = ["active", "paused", "pausing", "reviving"];
pub const RETAINED_RECHECK_SECONDS: f64 = 21600.;
pub const STALLED_SECONDS: f64 = 7200.;
pub const RETIRE_STALLED_SECONDS: f64 = 43200.;
pub const CAPACITY_BLOCK_SECONDS: f64 = 7200.;
pub const POOL_WAIT_SECONDS: f64 = 1800.;
pub const AGENT_CLEANUP_PER_TICK: i64 = 8;

pub fn admission_reserve(config: &Value) -> outreach_canon::Result<u64> {
    let seconds = default(config, "admission_reserve_seconds", 150.into());
    seconds.as_u64().filter(|&n| n > 0).ok_or_else(|| {
        outreach_canon::Error::new(
            "sandbox_pool.admission_reserve_seconds must be a positive integer",
        )
    })
}

/// Admission only. Active execution and historical cleanup retain their handles.
pub fn local_queued(row: &Value, config: &Value) -> bool {
    row["state"] == "queued"
        && array(&config["sandbox_pool"]["local_kinds"]).contains(&row["kind"])
        && (crate::ingest::unstarted(row) || crate::ingest::local_restart(row))
}

pub(crate) fn queued_kind(row: &Value, linked: bool) -> &str {
    if linked || (row["kind"] == "research" && row["request"]["inputs"]["kind_tag"] == "triage") {
        "reply"
    } else {
        s(&row["kind"])
    }
}
pub struct PoolFailure {
    pub workspace: Value,
    pub corrupt: Value,
    pub rotated: Value,
    pub stalled: Value,
    pub group: Value,
}
pub struct LifecycleIntent {
    pub sandbox: String,
    pub action: String,
    pub key: String,
}
pub struct RetirementIntent {
    pub sandbox: String,
    pub key: String,
    pub previous: Value,
    pub finished: BTreeSet<String>,
    pub task_ids: BTreeSet<String>,
    pub max_agent_deletions: i64,
    pub now: Value,
}

/// The shadow coordinator has a monotonic clock. Recorded stage replays
/// instead supply their original admission decisions through DeliveryPorts.
pub trait HealthRuntime {
    fn time_and_limit(&self) -> (f64, f64);
    fn defer_health(&mut self, id: &str);
    fn health_diagnostic(&mut self, _line: &str) {}
    fn checkpoint_seconds(&self) -> f64 {
        0.
    }
}

#[derive(Default)]
pub struct HealthOutcome {
    pub timed_out: bool,
    pub write_started: bool,
    pub cma_seconds: f64,
    pub agent_requests: std::collections::BTreeMap<String, Value>,
}

/// Retirement implementations must stop Agents before deleting them, reconcile
/// accepted deletes by their original IDs, retain foreign work, and return
/// bounded ownership sweeps/operator checks.
pub trait CmaPool {
    /// Bind all nested requests, including inventory pages, to this window.
    fn begin_health(&mut self, _window: PoolHealthWindow) {}
    fn end_health(&mut self) -> HealthOutcome {
        HealthOutcome::default()
    }
    fn sandbox(&mut self, id: &str) -> StageResult<Value>;
    /// Monotonic seconds and the remaining tick allowance, if bounded.
    fn poll_time(&mut self) -> StageResult<(f64, Option<f64>)>;
    fn poll_sleep(&mut self, seconds: f64) -> StageResult<()>;
    /// The adapter must bound the complete read (including retries) by seconds.
    fn sandbox_with_timeout(&mut self, id: &str, seconds: f64) -> StageResult<Value>;
    /// Sandbox-wide measurements reached through an Agent handle. This is
    /// optional admission evidence. Never fail a
    /// tick or propagate telemetry with `?`; handle Unknown as missing evidence.
    fn resources(&mut self, _agent: &str) -> AgentResources {
        AgentResources::Unknown { status: None }
    }
    fn lifecycle(&mut self, intent: Persisted<LifecycleIntent>) -> StageResult<Value>;
    fn retire_sandbox(&mut self, intent: Persisted<RetirementIntent>) -> StageResult<Value>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentResources {
    Available(SandboxResources),
    /// The resource endpoint returns 404/410/422 for retired Sandboxes. This does
    /// not establish deletion of the Agent or authorize any cleanup write.
    Unavailable {
        status: u16,
    },
    /// Transport, server or decoding failure; retain a fresh saved limit or use
    /// fixed admission when no fresh reading exists.
    Unknown {
        status: Option<u16>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxResources {
    pub sandbox_id: Option<String>,
    pub memory_bytes_used: Option<u64>,
    pub memory_bytes_limit: Option<u64>,
    pub memory_bytes_peak: Option<u64>,
    pub kills: Option<u64>,
    pub allocation_failures: Option<u64>,
    pub cpu_millis_limit: Option<u64>,
}
pub(crate) fn remove(v: &mut Value, key: &str) {
    if let Some(o) = v.as_object_mut() {
        o.shift_remove(key);
    }
}
fn num(v: &Value) -> f64 {
    v.as_f64().unwrap_or(0.)
}
fn count(v: &Value) -> i64 {
    v.as_i64().unwrap_or(0)
}
fn list(v: &Value) -> Vec<Value> {
    array(v).to_vec()
}
fn default(v: &Value, key: &str, fallback: Value) -> Value {
    v.get(key).cloned().unwrap_or(fallback)
}
fn active(v: &Value) -> bool {
    [
        "provisioning",
        "admitting",
        "running",
        "admission-unknown",
        "provision-unknown",
        "credit-wait",
    ]
    .contains(&s(v))
}
fn runs(row: &Value) -> Vec<Value> {
    let mut result = list(&row["data"]["hosted_review_history"]);
    if row["data"]["hosted_review"].is_object() {
        result.insert(0, row["data"]["hosted_review"].clone());
    }
    result
}
fn live(run: &Value) -> bool {
    let c = &run["cleanup"];
    truth(&run["create_key"])
        && !truth(&run["cleanup_complete"])
        && !truth(&c["stopped"])
        && !truth(&c["deleted"])
        && !["stopping", "stopped", "deleting", "deleted"].contains(&s(&c["status"]))
        && run["phase"] != "not_started"
}
pub fn references(data: &Value, entry: &Value) -> bool {
    ["sandbox_id", "pool_sandbox_id", "owned_sandbox_id"]
        .iter()
        .any(|k| data[*k] == entry["sandbox_id"])
        || (truth(&entry["workspace_id"]) && data["workspace_id"] == entry["workspace_id"])
}
pub fn live_reference(row: &Value, entry: &Value) -> bool {
    if runs(row).iter().any(|r| live(r) && references(r, entry)) {
        return true;
    }
    execution_live_reference(row, entry)
}
fn execution_live_reference(row: &Value, entry: &Value) -> bool {
    let d = &row["data"];
    let c = &d["cleanup"];
    let retiring = truth(&c["deleted"])
        || truth(&c["stopped"])
        || ["stopping", "stopped", "deleting", "deleted"].contains(&s(&c["status"]))
        || (truth(&c["agent_id"]) && !truth(&c["errors"]) && c["stop_outcome"] != "uncertain");
    references(d, entry) && (active(&row["state"]) || (truth(&d["agent_id"]) && !retiring))
}
fn live_data(row: &Value, entry: &Value) -> Vec<Value> {
    let mut data: Vec<_> = runs(row)
        .into_iter()
        .filter(|v| live(v) && references(v, entry))
        .collect();
    if execution_live_reference(row, entry) {
        data.push(row["data"].clone());
    }
    data
}
pub fn memory_live_agents(rows: &[Value], entry: &Value) -> u64 {
    count_live_agents(rows, entry)
}
fn count_live_agents<'a>(rows: impl IntoIterator<Item = &'a Value>, entry: &Value) -> u64 {
    let mut identities = BTreeSet::new();
    for row in rows {
        for (index, data) in live_data(row, entry).iter().enumerate() {
            let identity = ["agent_id", "create_key"]
                .iter()
                .find(|key| truth(&data[**key]))
                .map(|key| ((*key).to_owned(), s(&data[*key]).to_owned()))
                .unwrap_or_else(|| ("reservation".into(), format!("{}:{index}", s(&row["id"]))));
            identities.insert(identity);
        }
    }
    identities.len() as u64
}
pub fn summary(entries: &[Value], rows: &[Value], config: &Value) -> Value {
    let mut kinds = object([]);
    for kind in array(&config["sandbox_pool"]["local_kinds"]) {
        kinds[s(kind)] = Value::Null;
    }
    let mut names = Vec::new();
    for group in array(&config["sandbox_pool"]["groups"]) {
        names.push(group["name"].clone());
        for kind in array(&group["kinds"]) {
            kinds[s(kind)] = group["name"].clone();
        }
    }
    let pool = SandboxPool::restored(object([
        ("group_limits", object([("summary", 1.into())])),
        ("kind_groups", kinds),
    ]));
    for name in rows
        .iter()
        .map(|row| pool.group(row))
        .chain(entries.iter().map(|entry| entry["group"].clone()))
    {
        if truth(&name) && !names.contains(&name) {
            names.push(name);
        }
    }
    Value::Array(
        entries
            .iter()
            .map(|entry| {
                let mut result = object([
                    ("sandbox_id", entry["sandbox_id"].clone()),
                    ("state", default(entry, "state", string("unknown"))),
                ]);
                if let Some(group) = entry.get("group") {
                    result["group"] = group.clone();
                }
                result["live_agents"] = memory_live_agents(rows, entry).into();
                if !names.is_empty() {
                    result["live_agents_by_group"] = object([]);
                }
                for group in &names {
                    result["live_agents_by_group"][s(group)] = count_live_agents(
                        rows.iter().filter(|row| pool.group(row) == *group),
                        entry,
                    )
                    .into();
                }
                result["idle_since"] = entry["idle_since"].clone();
                result
            })
            .collect(),
    )
}
pub(crate) fn observe_entries(
    entries: &mut Value,
    rows: &[Value],
    now: &Value,
    may_initialize: impl Fn(&Value) -> bool,
) {
    for e in entries.as_array_mut().into_iter().flatten() {
        // A local execution restarts the grace period even without a CMA
        // response. Only an empty legacy entry needs permission to initialize.
        if rows.iter().any(|row| live_reference(row, e))
            || (e.get("idle_since").is_none() && may_initialize(&e["sandbox_id"]))
        {
            e["idle_since"] = now.clone();
        }
    }
}
pub fn placements(rows: &[Value], entry: &Value) -> i64 {
    let mut count = 0;
    for row in rows {
        let mut groups: Vec<BTreeSet<(String, String)>> = vec![];
        let mut matched = false;
        let mut pending = vec![row["data"].clone()];
        pending.extend(runs(row));
        while let Some(d) = pending.pop() {
            if !d.is_object() {
                continue;
            }
            pending.extend(list(&d["execution_history"]));
            pending.extend(list(&d["sandbox_failure_history"]));
            if !references(&d, entry) {
                continue;
            }
            matched = true;
            let mut ids: BTreeSet<_> = ["agent_id", "create_key", "operation_id"]
                .iter()
                .filter(|k| truth(&d[**k]))
                .map(|k| ((*k).into(), s(&d[*k]).into()))
                .collect();
            if truth(&d["cleanup"]["agent_id"]) {
                ids.insert(("agent_id".into(), s(&d["cleanup"]["agent_id"]).into()));
            }
            if ids.is_empty() {
                continue;
            }
            while let Some(i) = groups.iter().position(|g| !g.is_disjoint(&ids)) {
                ids.extend(groups.remove(i));
            }
            groups.push(ids);
        }
        count += if groups.is_empty() {
            i64::from(matched)
        } else {
            groups.len() as i64
        };
    }
    count
}
fn ledger_agents(rows: &[Value]) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for r in rows {
        let d = &r["data"];
        let mut history = vec![d.clone()];
        for k in [
            "execution_history",
            "sandbox_failure_history",
            "admission_history",
        ] {
            history.extend(list(&d[k]));
        }
        history.push(d["credit_recovery"].clone());
        history.extend(runs(r));
        for d in history {
            for a in [&d["agent_id"], &d["cleanup"]["agent_id"]] {
                if truth(a) {
                    found.insert(s(a).into());
                }
            }
        }
    }
    found
}
/// The serialized state is an offline restart boundary, never a live ledger.
pub struct SandboxPool {
    pub runtime: Value,
}
impl SandboxPool {
    pub fn restored(runtime: Value) -> Self {
        Self { runtime }
    }
    pub fn new(
        replay: &mut Replay<'_>,
        config: &Value,
        kinds: &Value,
        correspondence: Value,
        reserve: i64,
        idle: f64,
    ) -> StageResult<Self> {
        let max = count(&config["max_sandboxes"]);
        let agents = count(&config["agents_per_sandbox"]);
        require(max > 0, "sandbox_pool.max_sandboxes must be positive")?;
        require(
            agents > 0 && agents <= 16,
            "sandbox_pool.agents_per_sandbox must be between 1 and 16",
        )?;
        for k in ["rotate_after_agents", "quota_blocked_max_agents_placed"] {
            require(
                count(&default(config, k, 1.into())) > 0,
                format!("sandbox_pool.{k} must be a positive integer"),
            )?;
        }
        admission_reserve(config)?;
        let wait = default(config, "revive_wait_seconds", 60.into());
        require(
            wait.as_u64().is_some(),
            "sandbox_pool.revive_wait_seconds must be a non-negative integer",
        )?;
        require(
            idle.is_finite() && idle >= 0.,
            "Invalid pool idle pause seconds",
        )?;
        let (limits, kg) = group_config(config, kinds)?;
        sandbox_lifecycle::stall_seconds(config)?;
        PoolHealthWindow::call_cap(config)?;
        if let Some(memory) = config.get("memory_admission") {
            crate::sandbox_memory::Config::parse(memory)?.validate_fixed(agents as u64)?;
        }
        let mut pool = Self {
            runtime: object([
                ("correspondence", correspondence),
                ("max_sandboxes", max.into()),
                ("agents_per_sandbox", agents.into()),
                (
                    "reserve_review_slots",
                    reserve.min((agents - 1).max(0)).into(),
                ),
                ("group_limits", limits),
                ("kind_groups", kg),
                ("idle_seconds", outreach_canon::float(idle)?),
                ("entries", Value::Array(list(&replay.state("sandbox_pool")))),
                (
                    "failed",
                    Value::Array(list(&replay.state("sandbox_pool_cleanup"))),
                ),
            ]),
        };
        if let Some(wait) = config.get("revive_wait_seconds") {
            pool.runtime["revive_wait_seconds"] = wait.clone();
        }
        for (field, key) in [
            ("group_hosts", "host"),
            ("group_caps", "agents_per_sandbox"),
        ] {
            let mut values = object([]);
            for group in array(&config["groups"]) {
                if let Some(value) = group.get(key) {
                    values[s(&group["name"])] = value.clone();
                }
            }
            if truth(&values) {
                pool.runtime[field] = values;
            }
        }
        for key in ["revive_stall_seconds", "health_call_seconds"] {
            if let Some(bound) = config.get(key) {
                pool.runtime["lifecycle_config"][key] = bound.clone();
            }
        }
        if let Some(memory) = config.get("memory_admission") {
            pool.runtime["memory_config"] = memory.clone();
            pool.runtime["memory_states"] = object([]);
            pool.runtime["memory_placed"] = object([]);
        }
        for key in ["entries", "failed"] {
            for e in pool.runtime[key].as_array_mut().into_iter().flatten() {
                if e.get("agents_placed").is_none() {
                    e["agents_placed"] = placements(replay.rows("tasks"), e).into();
                }
                remove(e, "draining");
            }
        }
        if truth(&pool.runtime["group_limits"]) {
            pool.migrate(replay)?;
        }
        pool.write(replay)?;
        for (k, v) in [
            ("available", Value::Array(vec![])),
            ("observed", object([])),
            ("attempted", Value::Array(vec![])),
            ("errors", Value::Array(vec![])),
            ("agent_cleanup_remaining", AGENT_CLEANUP_PER_TICK.into()),
        ] {
            pool.runtime[k] = v;
        }
        Ok(pool)
    }
    fn entries(&self) -> &[Value] {
        array(&self.runtime["entries"])
    }
    fn failed(&self) -> &[Value] {
        array(&self.runtime["failed"])
    }
    fn grouped(&self) -> bool {
        truth(&self.runtime["group_limits"])
    }
    fn write(&self, r: &mut Replay<'_>) -> StageResult<()> {
        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
        r.set_state("sandbox_pool_cleanup", self.runtime["failed"].clone())?;
        if !r.state("sandbox_pool_memory").is_null() {
            r.set_state("sandbox_pool_memory", self.memory_saved(r))?;
        }
        Ok(())
    }

    fn memory_saved(&self, r: &Replay<'_>) -> Value {
        let ids: BTreeSet<_> = self
            .entries()
            .iter()
            .chain(self.failed())
            .map(|entry| s(&entry["sandbox_id"]))
            .collect();
        let mut saved = r.state("sandbox_pool_memory");
        if let Some(values) = saved.as_object_mut() {
            values.retain(|id, _| ids.contains(id.as_str()));
            saved
        } else {
            object([])
        }
    }
    fn entry(&self, id: &str) -> Value {
        self.entries()
            .iter()
            .chain(self.failed())
            .find(|e| e["sandbox_id"] == id)
            .cloned()
            .unwrap_or(Value::Null)
    }
    fn put(&mut self, e: Value) {
        for key in ["entries", "failed"] {
            if let Some(a) = self.runtime[key].as_array_mut()
                && let Some(i) = a.iter().position(|x| x["sandbox_id"] == e["sandbox_id"])
            {
                a[i] = e;
                return;
            }
        }
    }
    fn in_pool(&self, id: &str) -> bool {
        self.entries().iter().any(|e| e["sandbox_id"] == id)
    }
    fn in_failed(&self, id: &str) -> bool {
        self.failed().iter().any(|e| e["sandbox_id"] == id)
    }
    fn local_queued(&self, row: &Value) -> bool {
        row["state"] == "queued"
            && self.runtime["kind_groups"]
                .get(s(&row["kind"]))
                .is_some_and(Value::is_null)
            && (crate::ingest::unstarted(row) || crate::ingest::local_restart(row))
    }
    pub fn group(&self, row: &Value) -> Value {
        if row.is_null()
            || self.local_queued(row)
            || (!self.grouped() && !truth(&self.runtime["kind_groups"]))
        {
            return Value::Null;
        }
        let triage = row["kind"] == "research" && row["request"]["inputs"]["kind_tag"] == "triage";
        if row["state"] == "queued" {
            let linked = array(&self.runtime["correspondence"]).contains(&row["id"])
                || self.runtime["correspondence"].get(s(&row["id"])).is_some();
            let group = &self.runtime["kind_groups"][queued_kind(row, linked)];
            // A retained CMA intent can outlive its group. Prefer its original
            // group, then the ordinary route or the first owning group.
            if self.runtime["kind_groups"]
                .get(s(&row["kind"]))
                .is_some_and(Value::is_null)
            {
                let limits = &self.runtime["group_limits"];
                let data = &row["data"];
                for saved in std::iter::once(data).chain(array(&data["execution_history"]).last()) {
                    if limits.get(s(&saved["pool_group"])).is_some() {
                        return saved["pool_group"].clone();
                    }
                }
                if group.is_null()
                    && let Some((name, _)) = limits
                        .as_object()
                        .into_iter()
                        .flatten()
                        .find(|(_, cap)| count(cap) > 0)
                {
                    return string(name);
                }
            }
            group.clone()
        } else if truth(&row["data"]["pool_group"]) {
            row["data"]["pool_group"].clone()
        } else if triage {
            self.runtime["kind_groups"]["reply"].clone()
        } else {
            self.runtime["kind_groups"][s(&row["kind"])].clone()
        }
    }
    fn host_group(&self, group: &Value) -> Value {
        default(&self.runtime["group_hosts"], s(group), group.clone())
    }
    fn sandbox_group(&self, row: &Value) -> Value {
        self.host_group(&self.group(row))
    }
    fn group_room(&self, group: &Value, entry: &Value, rows: &[Value]) -> bool {
        let Some(cap) = self.runtime["group_caps"].get(s(group)) else {
            return true;
        };
        (count_live_agents(rows.iter().filter(|row| self.group(row) == *group), entry) as i64)
            < cap.as_i64().unwrap_or(i64::MAX)
    }
    fn load(&self, entry: &Value, rows: &[Value]) -> i64 {
        if self.runtime.get("memory_config").is_some()
            || truth(&self.runtime["group_hosts"])
            || truth(&self.runtime["group_caps"])
        {
            memory_live_agents(rows, entry) as i64
        } else {
            rows.iter().filter(|row| live_reference(row, entry)).count() as i64
        }
    }
    fn migrate(&mut self, r: &mut Replay<'_>) -> StageResult<()> {
        let limits = self.runtime["group_limits"].clone();
        let names: Vec<_> = limits
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, v)| count(v) > 0)
            .map(|(k, _)| k.clone())
            .collect();
        let mut untagged: Vec<_> = self
            .entries()
            .iter()
            .filter(|e| !truth(&e["group"]))
            .cloned()
            .collect();
        untagged.sort_by_key(|e| (count(&e["agents_placed"]), s(&e["sandbox_id"]).to_owned()));
        let counts: Vec<_> = names
            .iter()
            .map(|n| {
                self.entries()
                    .iter()
                    .filter(|e| e["group"] == n.as_str())
                    .count() as i64
            })
            .collect();
        let mut destinations: Vec<_> = names
            .iter()
            .zip(&counts)
            .filter(|(_, c)| **c == 0)
            .map(|(n, _)| n.clone())
            .collect();
        for (n, c) in names.iter().zip(&counts) {
            for _ in 0..(count(&limits[n]) - (*c).max(1)).max(0) {
                destinations.push(n.clone());
            }
        }
        for (e, n) in untagged.iter_mut().zip(&destinations) {
            e["group"] = string(n);
            self.put(e.clone());
        }
        let mut remaining: Vec<_> = untagged.into_iter().skip(destinations.len()).collect();
        remaining.extend(self.failed().to_vec());
        for mut e in remaining {
            if !truth(&e["group"]) {
                let group = r
                    .rows("tasks")
                    .iter()
                    .find(|row| row["id"] == e["created_by_task"])
                    .map(|row| self.sandbox_group(row))
                    .filter(truth)
                    .unwrap_or_else(|| string(&names[0]));
                e["group"] = group;
                self.put(e);
            }
        }
        let capacity = r.state("sandbox_pool_capacity");
        if capacity.get("capacity_blocked_at").is_some() {
            let mut groups = object([]);
            for n in names {
                groups[&n] = capacity["capacity_blocked_at"].clone();
            }
            r.set_state("sandbox_pool_capacity", object([("groups", groups)]))?;
        }
        Ok(())
    }
    pub fn creation_waiting(&self, row: &Value, now: f64) -> bool {
        active(&row["state"])
            && truth(&row["data"]["pool_create"])
            && !truth(&row["data"]["workspace_id"])
            && (sandbox_lifecycle::quota_waiting(row)
                || now
                    - num(&default(
                        &row["data"],
                        "pool_create_started_at",
                        row["updated"].clone(),
                    ))
                    < POOL_WAIT_SECONDS)
    }
    pub fn creation_stalled(&self, row: &Value, now: f64) -> bool {
        active(&row["state"])
            && !sandbox_lifecycle::quota_waiting(row)
            && truth(&row["data"]["pool_create"])
            && !truth(&row["data"]["workspace_id"])
            && now
                - num(&default(
                    &row["data"],
                    "pool_create_started_at",
                    row["updated"].clone(),
                ))
                >= POOL_WAIT_SECONDS
    }
    pub fn capacity_blocked(&self, r: &Replay<'_>, rows: &[Value], group: &Value) -> bool {
        let capacity = r.state("sandbox_pool_capacity");
        let at = if self.grouped() {
            &capacity["groups"][s(group)]
        } else {
            &capacity["capacity_blocked_at"]
        };
        let elapsed = r.now - num(at);
        (!at.is_null() && (0. ..CAPACITY_BLOCK_SECONDS).contains(&elapsed))
            || rows.iter().any(|row| {
                self.sandbox_group(row) == *group
                    && (self.creation_stalled(row, r.now)
                        || (self.creation_waiting(row, r.now)
                            && count(&row["data"]["capacity_retries"]) > 0))
            })
    }
    pub fn capacity_failure(
        &self,
        r: &mut Replay<'_>,
        row: &Value,
        clear: bool,
    ) -> StageResult<()> {
        let mut cap = r.state("sandbox_pool_capacity");
        if clear && truth(&r.state("sandbox_pool_replacements")) {
            let result = sandbox_lifecycle::clear(
                &r.state("sandbox_pool_replacements"),
                &r.state("sandbox_pool_operator_checks"),
                &self.sandbox_group(row),
            );
            r.set_state("sandbox_pool_replacements", result["replacements"].clone())?;
            r.set_state("sandbox_pool_operator_checks", result["checks"].clone())?;
        }
        if !cap.is_object() {
            cap = object([]);
        }
        if !self.grouped() {
            cap = if clear {
                object([])
            } else {
                object([("capacity_blocked_at", r.clock_value.clone())])
            };
        } else {
            let group = self.sandbox_group(row);
            if group.is_null() {
                return Ok(());
            }
            if !cap["groups"].is_object() {
                cap["groups"] = object([]);
            }
            if clear {
                if cap["groups"].get(s(&group)).is_none() {
                    return Ok(());
                }
                remove(&mut cap["groups"], s(&group));
            } else {
                cap["groups"][s(&group)] = r.clock_value.clone();
            }
        }
        r.set_state("sandbox_pool_capacity", cap)?;
        Ok(())
    }
    pub fn replacement_quota(
        &self,
        r: &mut Replay<'_>,
        ports: &mut impl DeliveryPorts,
        row: &Value,
        status: &Value,
        reason: &Value,
    ) -> StageResult<bool> {
        let result = sandbox_lifecycle::request(&object([
            ("operation", string("quota")),
            ("task", row.clone()),
            ("status", status.clone()),
            ("reason", reason.clone()),
            ("group", self.sandbox_group(row)),
            ("now", r.clock_value.clone()),
            ("replacements", r.state("sandbox_pool_replacements")),
            ("checks", r.state("sandbox_pool_operator_checks")),
        ]))?;
        if result["handled"] != true {
            return Ok(false);
        }
        r.set_state("sandbox_pool_replacements", result["replacements"].clone())?;
        r.set_state("sandbox_pool_operator_checks", result["checks"].clone())?;
        r.update(
            row,
            s(&result["task"]["state"]),
            result["task"]["data"].clone(),
        )?;
        ports.save(&r.tables)?;
        Ok(true)
    }
    fn discard_available(&mut self, id: &str) {
        if let Some(a) = self.runtime["available"].as_array_mut() {
            a.retain(|v| *v != id);
        }
        remove(&mut self.runtime["observed"], id);
    }
    fn available(&mut self, id: &str) {
        let a = self.runtime["available"]
            .as_array_mut()
            .expect("pool available set");
        if !a.iter().any(|v| v == id) {
            a.push(string(id));
            a.sort_by(|a, b| s(a).cmp(s(b)));
        }
    }
    pub fn failed_entry(
        &mut self,
        r: &mut Replay<'_>,
        ports: &mut impl DeliveryPorts,
        id: &str,
        failure: PoolFailure,
    ) -> StageResult<Value> {
        let PoolFailure {
            workspace,
            corrupt,
            rotated,
            stalled,
            group,
        } = failure;
        let mut e = self.entry(id);
        if e.is_null() {
            e = object([("sandbox_id", string(id)), ("workspace_id", workspace)]);
        }
        e["state"] = string(if truth(&rotated) {
            "retiring"
        } else {
            "failed"
        });
        if self.grouped() && !truth(&e["group"]) {
            e["group"] = if truth(&group) {
                self.host_group(&group)
            } else {
                string(
                    self.runtime["group_limits"]
                        .as_object()
                        .expect("group map")
                        .iter()
                        .find(|(_, limit)| count(limit) > 0)
                        .map(|(name, _)| name)
                        .expect("owning group"),
                )
            };
        }
        for (k, v) in [
            ("corrupt", corrupt),
            ("rotated", rotated),
            ("stalled", stalled),
        ] {
            if truth(&v) {
                e[k] = v;
            }
        }
        self.runtime["entries"]
            .as_array_mut()
            .expect("entries")
            .retain(|x| x["sandbox_id"] != id);
        self.discard_available(id);
        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
        if let Some(i) = self.failed().iter().position(|x| x["sandbox_id"] == id) {
            self.runtime["failed"][i] = e.clone();
        } else {
            self.runtime["failed"]
                .as_array_mut()
                .expect("failed")
                .push(e.clone());
        }
        r.set_state("sandbox_pool_cleanup", self.runtime["failed"].clone())?;
        ports.save(&r.tables)?;
        Ok(e)
    }
    fn observe_live(&mut self, r: &mut Replay<'_>, rows: &[Value]) -> StageResult<()> {
        // The shadow keeps health-pass deferrals here. Python's tick.pending
        // also includes lifecycle transitions deferred later on the same lane.
        let deferred = self.runtime["health_deferred"].clone();
        observe_entries(&mut self.runtime["entries"], rows, &r.clock_value, |id| {
            !array(&deferred).contains(id)
        });
        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
        Ok(())
    }
    fn last_healthy(&self, e: &Value) -> bool {
        if !self.grouped() {
            return false;
        }
        for peer in self.entries() {
            if peer["sandbox_id"] == e["sandbox_id"] {
                return true;
            }
            if peer["group"] == e["group"]
                && HEALTHY.contains(&s(&peer["state"]))
                && HEALTHY.contains(&s(
                    &self.runtime["observed"][s(&peer["sandbox_id"])]["status"],
                ))
            {
                return false;
            }
        }
        true
    }
    fn busy(&self, r: &Replay<'_>, rows: &[Value], group: &Value) -> StageResult<bool> {
        for row in rows
            .iter()
            .filter(|row| !self.local_queued(row) && self.sandbox_group(row) == *group)
        {
            if row["state"] == "queued" || active(&row["state"]) {
                return Ok(true);
            }
            let d = &row["data"];
            let effect = [
                "sent_receipt",
                "draft_receipt",
                "draft_intent",
                "delivery_attempt",
                "mathesis_delivery",
                "publication_receipt",
                "handoff_receipt",
                "submission_receipt",
                "stale_draft_conflict",
            ]
            .iter()
            .any(|k| truth(&d[*k]))
                || d["publication_loop"]["phase"] == "queued"
                || truth(&d["publication_loop"]["request"])
                || r.rows("attempts").iter().any(|a| a["item"] == row["id"]);
            if crate::reviewable(row)? && !effect {
                return Ok(true);
            }
            if !effect
                && [
                    "approved",
                    "awaiting-mailbox",
                    "owner-draft",
                    "handoff-ready",
                    "submission-ready",
                ]
                .contains(&s(&row["state"]))
                && crate::transitions::review_current(row, &row["request"]["workflow_hash"])?
                && !crate::reviews::matches_workflow(
                    row,
                    &(r.environment.workflow)(s(&row["kind"]))?,
                )
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn rotate_empty(
        &mut self,
        r: &mut Replay<'_>,
        ports: &mut impl DeliveryPorts,
        id: &str,
        rows: &[Value],
    ) -> StageResult<bool> {
        let mut e = self.entry(id);
        if rows.iter().any(|row| live_reference(row, &e)) {
            return Ok(false);
        }
        let group = if self.grouped() || truth(&self.runtime["kind_groups"]) {
            e["group"].clone()
        } else {
            Value::Null
        };
        if !group.is_null() && !truth(&self.runtime["group_limits"][s(&group)]) {
            self.failed_entry(
                r,
                ports,
                id,
                PoolFailure {
                    workspace: e["workspace_id"].clone(),
                    corrupt: Value::Null,
                    rotated: string("group-removed"),
                    stalled: Value::Null,
                    group: Value::Null,
                },
            )?;
            return Ok(true);
        }
        if self.last_healthy(&e) {
            return Ok(false);
        }
        if self.busy(r, rows, &group)? {
            e["idle_since"] = r.clock_value.clone();
            self.put(e);
            return Ok(false);
        }
        if e["state"] == "active" && !truth(&e["intent"]) && self.capacity_blocked(r, rows, &group)
        {
            return Ok(false);
        }
        let reason = match s(&e["state"]) {
            "paused" => "paused",
            "active" | "pausing" => "idle",
            _ => return Ok(false),
        };
        if r.now - num(&e["idle_since"]) < num(&self.runtime["idle_seconds"]) {
            return Ok(false);
        }
        self.failed_entry(
            r,
            ports,
            id,
            PoolFailure {
                workspace: e["workspace_id"].clone(),
                corrupt: Value::Null,
                rotated: string(reason),
                stalled: Value::Null,
                group: Value::Null,
            },
        )?;
        Ok(true)
    }
    fn error(&mut self, r: &mut Replay<'_>, id: &str, e: &StageError) -> StageResult<()> {
        self.runtime["errors"]
            .as_array_mut()
            .expect("errors")
            .push(object([
                ("sandbox_id", string(id)),
                (
                    "error",
                    string(format!(
                        "{}: {}",
                        s(&e.summary["type"]),
                        error_text(e).chars().take(300).collect::<String>()
                    )),
                ),
            ]));
        r.set_state("sandbox_pool_errors", self.runtime["errors"].clone())?;
        Ok(())
    }
    fn cleanup_entry(
        &mut self,
        r: &mut Replay<'_>,
        cma: &mut impl CmaPool,
        ports: &mut impl DeliveryPorts,
        id: &str,
        status: &Value,
        rows: &[Value],
    ) -> StageResult<()> {
        let mut e = self.entry(id);
        let c = &e["cleanup"];
        let unresolved = truth(&e["cleanup_intent"]["agent_requests"])
            || array(&c["agent_cleanup"])
                .iter()
                .any(|a| !truth(&a["deleted"]));
        let dead = (status == "retired" && unresolved)
            || status == "failed"
            || (truth(&e["corrupt"]) && status == "active")
            || ((truth(&e["stalled"]) || truth(&e["rotated"])) && status != "retired")
            || (self.in_failed(id)
                && ["failed", "retiring"].contains(&s(&e["state"]))
                && status != "retired");
        if dead && !rows.iter().any(|row| live_reference(row, &e)) {
            if truth(&e["lifecycle_stall"])
                && status != "retired"
                && e["lifecycle_stall"]["retire_allowed"] != true
            {
                return Ok(());
            }
            if !ports.allow("pool-health", id) {
                return Ok(());
            }
            if e.get("cleanup_intent").is_none() {
                e["cleanup_intent"] =
                    object([("key", string(format!("outreach-pool-retire-{id}")))]);
            }
            self.put(e.clone());
            r.set_state("sandbox_pool_cleanup", self.runtime["failed"].clone())?;
            let budget = count(&self.runtime["agent_cleanup_remaining"]);
            let key = format!(
                "{}{}",
                s(&e["cleanup_intent"]["key"]),
                if truth(&e["operator_check_acknowledged"]) {
                    format!("-ack-{}", s(&e["operator_check_acknowledged"]))
                } else {
                    String::new()
                }
            );
            let mut previous = if truth(&e["cleanup"]) {
                e["cleanup"].clone()
            } else {
                object([])
            };
            if let Some(requests) = e["cleanup_intent"].get("agent_requests") {
                previous = sandbox_lifecycle::cleanup::resume_agent_requests(&previous, requests)?;
            }
            if truth(&e["lifecycle_stall"]) {
                previous["require_retire_action"] = true.into();
            }
            let intent = RetirementIntent {
                sandbox: id.into(),
                key,
                previous,
                finished: ledger_agents(rows),
                task_ids: rows.iter().map(|r| s(&r["id"]).into()).collect(),
                max_agent_deletions: budget,
                now: r.clock_value.clone(),
            };
            e["cleanup"] = cma.retire_sandbox(Persisted::save(intent, ports, &r.tables)?)?;
            remove(&mut e["cleanup_intent"], "agent_requests");
            if truth(&e["cleanup"]["sandbox_transport_error"]) {
                let detail = default(
                    &e["cleanup"]["sandbox_transport_error"],
                    "error",
                    string("transport failure"),
                );
                self.runtime["errors"]
                    .as_array_mut()
                    .expect("errors")
                    .push(object([
                        ("sandbox_id", string(id)),
                        (
                            "error",
                            string(s(&detail).chars().take(300).collect::<String>()),
                        ),
                    ]));
                r.set_state("sandbox_pool_errors", self.runtime["errors"].clone())?;
            }
            let processed = e["cleanup"]
                .get("_agent_deletions")
                .map(count)
                .unwrap_or_else(|| budget.min(array(&e["cleanup"]["agent_cleanup"]).len() as i64));
            remove(&mut e["cleanup"], "_agent_deletions");
            self.runtime["agent_cleanup_remaining"] = (budget - processed).max(0).into();
            if e["cleanup"].get("agent_sweep_version").is_none() {
                e["cleanup"]["agent_sweep_version"] = 1.into();
            }
            e["cleanup_checked_at"] = r.clock_value.clone();
            remove(&mut e, "cleanup_error");
            let mut checks = list(&r.state("sandbox_pool_operator_checks"));
            checks.retain(|x| {
                x["sandbox_id"] != id || x["check"]["kind"] == "cma-sandbox-replacement"
            });
            if truth(&e["cleanup"]["operator_check"]) {
                e["operator_check"] = e["cleanup"]["operator_check"].clone();
                checks.push(object([
                    ("sandbox_id", string(id)),
                    ("check", e["operator_check"].clone()),
                ]));
            } else {
                remove(&mut e, "operator_check");
            }
            r.set_state("sandbox_pool_operator_checks", Value::Array(checks))?;
            self.put(e);
        } else if !["failed", "retiring"].contains(&s(status))
            && !dead
            && !truth(&c["operator_check"])
        {
            r.set_state(&format!("sandbox_retired_{id}"), e)?;
            self.runtime["failed"]
                .as_array_mut()
                .expect("failed")
                .retain(|e| e["sandbox_id"] != id);
        }
        Ok(())
    }
    pub fn health(
        &mut self,
        r: &mut Replay<'_>,
        cma: &mut impl CmaPool,
        ports: &mut impl DeliveryPorts,
        rows: &[Value],
    ) -> StageResult<()> {
        self.health_with_budget(r, cma, ports, rows, None)
    }
    pub fn health_with_budget(
        &mut self,
        r: &mut Replay<'_>,
        cma: &mut impl CmaPool,
        ports: &mut impl DeliveryPorts,
        rows: &[Value],
        mut budget: Option<&mut dyn HealthRuntime>,
    ) -> StageResult<()> {
        self.runtime["available"] = Value::Array(vec![]);
        self.runtime["observed"] = object([]);
        self.runtime["errors"] = Value::Array(vec![]);
        self.runtime["agent_cleanup_remaining"] = AGENT_CLEANUP_PER_TICK.into();
        remove(&mut self.runtime, "health_deferred");
        let mut deferred = vec![];
        let old_errors = r.state("sandbox_pool_errors");
        let call_cap = PoolHealthWindow::call_cap(&self.runtime["lifecycle_config"])?;
        // Record local work before taking a rollback snapshot or denying the
        // first unit. A timed-out GET cannot undo a live ledger reference.
        observe_entries(&mut self.runtime["entries"], rows, &r.clock_value, |_| {
            budget.is_none()
        });
        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
        let mut ids: Vec<String> = vec![];
        for e in self.entries().iter().chain(self.failed()) {
            let id = s(&e["sandbox_id"]).to_owned();
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
        let previous = ports.previous("pool-health");
        ids.sort_by_key(|id| {
            previous
                .iter()
                .position(|v| v == id)
                .unwrap_or(previous.len())
        });
        for id in ids {
            if !ports.allow("pool-health", &id) {
                deferred.push(string(&id));
                continue;
            }
            let e = self.entry(&id);
            let c = &e["cleanup"];
            let recent = r.now - num(&e["cleanup_checked_at"]) < RETAINED_RECHECK_SECONDS;
            if self.in_failed(&id)
                && recent
                && ((truth(&e["operator_check"]) || truth(&c["operator_check"]))
                    || (truth(&c["reason"])
                        && !truth(&c["sandbox_retired"])
                        && ![
                            "owned_agents_pending",
                            "operator_check",
                            "sandbox_delete_requested",
                            "agent_inventory_pending",
                        ]
                        .iter()
                        .any(|k| truth(&c[*k]))
                        && c["agent_sweep_version"] == 1
                        && !truth(&e["cleanup_error"])))
            {
                continue;
            }
            // The second admission inside cleanup never restarts this clock.
            // Keep the pool projection and only the affected auxiliary state.
            let before = if let Some(runtime) = budget.as_deref_mut() {
                let (now, limit) = runtime.time_and_limit();
                let Some(window) = PoolHealthWindow::with_call_cap(now, limit, call_cap) else {
                    runtime.defer_health(&id);
                    deferred.push(string(&id));
                    continue;
                };
                cma.begin_health(window);
                let keys = [
                    "sandbox_pool_memory".to_owned(),
                    "sandbox_pool_replacements".to_owned(),
                    "sandbox_pool_operator_checks".to_owned(),
                    format!("sandbox_retired_{id}"),
                ];
                Some((
                    self.runtime.clone(),
                    keys.map(|key| (r.state(&key), key)),
                    window,
                    now,
                    runtime.checkpoint_seconds(),
                ))
            } else {
                None
            };
            let mut status = Value::Null;
            let result = (|| -> StageResult<()> {
                let sandbox = cma.sandbox(&id)?;
                status = sandbox["status"].clone();
                let mut e = sandbox_lifecycle::observe(
                    &self.entry(&id),
                    &sandbox,
                    r.now,
                    sandbox_lifecycle::stall_seconds(&self.runtime["lifecycle_config"])?,
                )?;
                if budget.is_some() && self.in_pool(&id) && e.get("idle_since").is_none() {
                    e["idle_since"] = r.clock_value.clone();
                }
                self.put(e.clone());
                if self.in_pool(&id) && e["lifecycle_stall"]["broken"] == true {
                    r.set_state(
                        "sandbox_pool_replacements",
                        sandbox_lifecycle::replacement(&r.state("sandbox_pool_replacements"), &e),
                    )?;
                    self.failed_entry(
                        r,
                        ports,
                        &id,
                        PoolFailure {
                            workspace: e["workspace_id"].clone(),
                            corrupt: Value::Null,
                            rotated: Value::Null,
                            stalled: e["lifecycle_stall"]["reason"].clone(),
                            group: Value::Null,
                        },
                    )?;
                } else if ["retired", "retiring", "failed"].contains(&s(&status)) {
                    if status == "failed" {
                        self.failed_entry(
                            r,
                            ports,
                            &id,
                            PoolFailure {
                                workspace: e["workspace_id"].clone(),
                                corrupt: Value::Null,
                                rotated: Value::Null,
                                stalled: Value::Null,
                                group: Value::Null,
                            },
                        )?;
                    } else {
                        self.runtime["entries"]
                            .as_array_mut()
                            .expect("entries")
                            .retain(|x| x["sandbox_id"] != id);
                        self.discard_available(&id);
                        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
                    }
                    r.set_state("sandbox_pool_cleanup", self.runtime["failed"].clone())?;
                    ports.save(&r.tables)?;
                } else if self.in_pool(&id) {
                    self.runtime["observed"][&id] = sandbox;
                    let mut e = self.entry(&id);
                    let mut intent = e["intent"].clone();
                    if (intent["action"] == "pause" && status == "paused")
                        || (intent["action"] == "revive"
                            && ["active", "paused"].contains(&s(&status)))
                    {
                        remove(&mut e, "intent");
                        intent = object([]);
                    }
                    e["state"] = if truth(&intent) {
                        string(if intent["action"] == "pause" {
                            "pausing"
                        } else {
                            "reviving"
                        })
                    } else {
                        status.clone()
                    };
                    if HEALTHY.contains(&s(&e["state"])) {
                        remove(&mut e, "unhealthy_since");
                    } else if e.get("unhealthy_since").is_none() {
                        e["unhealthy_since"] = r.clock_value.clone();
                    }
                    self.put(e.clone());
                    if !HEALTHY.contains(&s(&e["state"]))
                        && !truth(&intent)
                        && r.now - num(&e["unhealthy_since"]) >= RETIRE_STALLED_SECONDS
                        && !rows.iter().any(|row| live_reference(row, &e))
                    {
                        e["stalled"] = status.clone();
                        self.put(e.clone());
                        self.failed_entry(
                            r,
                            ports,
                            &id,
                            PoolFailure {
                                workspace: e["workspace_id"].clone(),
                                corrupt: Value::Null,
                                rotated: Value::Null,
                                stalled: Value::Null,
                                group: Value::Null,
                            },
                        )?;
                    }
                    if self.in_pool(&id) {
                        self.rotate_empty(r, ports, &id, rows)?;
                    }
                    if self.in_pool(&id) && status == "active" && !truth(&intent) {
                        self.available(&id);
                    }
                }
                if self.in_failed(&id) {
                    self.cleanup_entry(r, cma, ports, &id, &status, rows)?;
                } else if budget.is_some() && self.in_pool(&id) {
                    self.observe_memory(r, cma, rows, Some(&id))?;
                }
                Ok(())
            })();
            if let (Some(runtime), Some((pool, states, window, started, saved))) =
                (budget.as_deref_mut(), before)
            {
                let outcome = cma.end_health();
                let (now, limit) = runtime.time_and_limit();
                let elapsed = now - started;
                if elapsed >= PoolHealthWindow::SLOW_SECONDS {
                    runtime.health_diagnostic(&format!(
                        "pool-health-slow sandbox={} {elapsed:.3}s cma={:.3}s save={:.3}s",
                        &outreach_canon::sha256(id.as_bytes())[..10],
                        outcome.cma_seconds,
                        runtime.checkpoint_seconds() - saved,
                    ));
                }
                // The shadow rejects even a successful unit that returns at
                // the deadline. Python checks after I/O (check_health_io),
                // so local work after its final check can finish later.
                let timed_out = outcome.timed_out
                    || now >= limit.min(window.deadline)
                    || result.as_ref().is_err_and(|error| {
                        error.is_a("TimeoutError")
                            || error.is_a("TimeoutExpired")
                            || matches!(error.status(), Some(408 | 504))
                    });
                if timed_out && !result.as_ref().is_err_and(StageError::is_interruption) {
                    if outcome.write_started {
                        // cleanup_entry wrote the reservation to the ledger
                        // before the effect. Its result is still staged in
                        // runtime, even if the last response claimed "gone".
                        self.runtime["failed"] = r.state("sandbox_pool_cleanup");
                        self.runtime["errors"] = pool["errors"].clone();
                        self.runtime["agent_cleanup_remaining"] = 0.into();
                        if !outcome.agent_requests.is_empty() {
                            let mut entry = self.entry(&id);
                            for (agent, request) in outcome.agent_requests {
                                entry["cleanup_intent"]["agent_requests"][&agent] = request;
                            }
                            self.put(entry);
                        }
                    } else {
                        self.runtime = pool;
                    }
                    for (value, key) in states {
                        if outcome.write_started && key == "sandbox_pool_replacements" {
                            continue; // Part of the pre-effect reservation.
                        }
                        if value.is_null() {
                            r.clear_state(&key)?;
                        } else {
                            r.set_state(&key, value)?;
                        }
                    }
                    self.write(r)?;
                    runtime.defer_health(&id);
                    deferred.push(string(&id));
                    continue;
                }
            }
            if let Err(error) = result {
                if error.is_interruption() {
                    return Err(error);
                }
                self.runtime["available"]
                    .as_array_mut()
                    .expect("available")
                    .retain(|v| *v != id.as_str());
                if self.in_failed(&id) {
                    let mut e = self.entry(&id);
                    if !e["cleanup"].is_object() {
                        e["cleanup"] = object([]);
                    }
                    if status == "retiring" && !truth(&e["cleanup"]["sandbox_delete_error"]) {
                        e["cleanup"]["sandbox_delete_requested"] = true.into();
                    }
                    e["cleanup_error"] = string(format!(
                        "{}: {}",
                        s(&error.summary["type"]),
                        error_text(&error).chars().take(300).collect::<String>()
                    ));
                    self.put(e);
                }
                self.error(r, &id, &error)?;
            }
        }
        if let Some(runtime) = budget.as_mut() {
            let streaks = r.state("sandbox_pool_health_streaks");
            if !deferred.is_empty() || truth(&streaks) {
                let checks = r.state("sandbox_pool_operator_checks");
                let update = sandbox_lifecycle::health_deferrals(&deferred, &streaks, &checks);
                r.set_state("sandbox_pool_health_streaks", update["streaks"].clone())?;
                if array(&checks) != array(&update["checks"]) {
                    r.set_state("sandbox_pool_operator_checks", update["checks"].clone())?;
                }
                if let Some(line) = update["diagnostic"].as_str() {
                    runtime.health_diagnostic(line);
                }
            }
            if !deferred.is_empty() {
                let errors = self.runtime["errors"].as_array_mut().expect("errors");
                errors.extend(
                    array(&old_errors)
                        .iter()
                        .filter(|e| deferred.contains(&e["sandbox_id"]))
                        .cloned(),
                );
                self.runtime["health_deferred"] = Value::Array(deferred);
            }
        }
        self.write(r)?;
        r.set_state("sandbox_pool_errors", self.runtime["errors"].clone())?;
        if budget.is_none() {
            self.observe_memory(r, cma, rows, None)?;
        }
        ports.save(&r.tables)?;
        Ok(())
    }
    pub fn transition(
        &mut self,
        r: &mut Replay<'_>,
        cma: &mut impl CmaPool,
        ports: &mut impl DeliveryPorts,
        id: &str,
        action: &str,
    ) -> StageResult<()> {
        let mut e = self.entry(id);
        let sandbox = self.runtime["observed"][id].clone();
        if array(&self.runtime["attempted"]).iter().any(|v| v == id)
            || sandbox["lifecycle"][action]["allowed"] == false
        {
            return Ok(());
        }
        let mut intent = e["intent"].clone();
        if truth(&intent) && intent["action"] != action {
            return Ok(());
        }
        if action == "pause" && r.rows("tasks").iter().any(|row| live_reference(row, &e)) {
            return Ok(());
        }
        if !ports.allow("pool-health", id) {
            return Ok(());
        }
        self.runtime["attempted"]
            .as_array_mut()
            .expect("attempted")
            .push(string(id));
        self.runtime["attempted"]
            .as_array_mut()
            .expect("attempted")
            .sort_by(|a, b| s(a).cmp(s(b)));
        if !truth(&intent) {
            let n = count(&e["lifecycle_sequence"]) + 1;
            e["lifecycle_sequence"] = n.into();
            intent = object([
                ("action", string(action)),
                ("key", string(format!("outreach-pool-{action}-{id}-{n}"))),
            ]);
            e["intent"] = intent.clone();
        }
        e["state"] = string(if action == "pause" {
            "pausing"
        } else {
            "reviving"
        });
        self.put(e.clone());
        self.runtime["available"]
            .as_array_mut()
            .expect("available")
            .retain(|v| *v != id);
        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
        let permit = Persisted::save(
            LifecycleIntent {
                sandbox: id.into(),
                action: action.into(),
                key: s(&intent["key"]).into(),
            },
            ports,
            &r.tables,
        )?;
        match cma.lifecycle(permit) {
            Ok(result) => {
                if action == "pause" && result["status"] == "paused" {
                    e["state"] = string("paused");
                    remove(&mut e, "intent");
                }
                // A POST may return a cached view. Only a later GET opens admission.
                if action == "revive"
                    && let Err(error) = self.wait_for_revive(cma, &mut e)
                {
                    if error.is_interruption() {
                        return Err(error);
                    }
                    self.error(r, id, &error)?;
                }
            }
            Err(error) => {
                if error.is_interruption() {
                    return Err(error);
                }
                if error.status() == Some(409)
                    && [
                        "sandbox_lifecycle_busy",
                        "sandbox_not_active",
                        "sandbox_not_paused",
                    ]
                    .iter()
                    .any(|x| (error_text(&error) + s(&error.summary["body_text"])).contains(x))
                {
                    remove(&mut e, "intent");
                    e["state"] = sandbox["status"].clone();
                }
                self.error(r, id, &error)?;
            }
        }
        self.put(e);
        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
        ports.save(&r.tables)?;
        Ok(())
    }
    fn wait_for_revive(&mut self, cma: &mut impl CmaPool, e: &mut Value) -> StageResult<()> {
        let wait = num(&default(&self.runtime, "revive_wait_seconds", 60.into())).min(60.);
        if wait == 0. {
            return Ok(());
        }
        let (mut now, mut remaining) = cma.poll_time()?;
        let deadline = now + wait.min(remaining.unwrap_or(wait));
        while now < deadline && remaining.is_none_or(|left| left > 0.) {
            let id = s(&e["sandbox_id"]);
            let sandbox =
                cma.sandbox_with_timeout(id, (deadline - now).min(remaining.unwrap_or(wait)))?;
            self.runtime["observed"][id] = sandbox.clone();
            if sandbox["status"] == "active" {
                e["state"] = string("active");
                remove(e, "intent");
                self.runtime["available"]
                    .as_array_mut()
                    .expect("available")
                    .push(e["sandbox_id"].clone());
                self.runtime["available"]
                    .as_array_mut()
                    .expect("available")
                    .sort_by(|a, b| s(a).cmp(s(b)));
                return Ok(());
            }
            (now, remaining) = cma.poll_time()?;
            if now + 5. >= deadline || remaining.is_some_and(|left| left <= 5.) {
                break;
            }
            cma.poll_sleep(5.)?;
            (now, remaining) = cma.poll_time()?;
        }
        Ok(())
    }
    pub fn idle(
        &mut self,
        r: &mut Replay<'_>,
        cma: &mut impl CmaPool,
        ports: &mut impl DeliveryPorts,
        rows: &[Value],
    ) -> StageResult<()> {
        self.observe_live(r, rows)?;
        let ids: Vec<_> = self
            .entries()
            .iter()
            .map(|e| s(&e["sandbox_id"]).to_owned())
            .collect();
        for id in ids {
            let sandbox = self.runtime["observed"][&id].clone();
            if truth(&sandbox)
                && self.rotate_empty(r, ports, &id, rows)?
                && let Err(error) = self.cleanup_entry(r, cma, ports, &id, &sandbox["status"], rows)
            {
                if error.is_interruption() {
                    return Err(error);
                }
                let mut e = self.entry(&id);
                e["cleanup_error"] = string(format!(
                    "{}: {}",
                    s(&error.summary["type"]),
                    error_text(&error).chars().take(300).collect::<String>()
                ));
                self.put(e);
                self.error(r, &id, &error)?;
            }
        }
        self.write(r)?;
        ports.save(&r.tables)?;
        Ok(())
    }
    fn observe_memory(
        &mut self,
        r: &mut Replay<'_>,
        cma: &mut impl CmaPool,
        rows: &[Value],
        only: Option<&str>,
    ) -> StageResult<()> {
        let Some(config) = self.runtime.get("memory_config") else {
            return Ok(());
        };
        let config = crate::sandbox_memory::Config::parse(config)?;
        let mut saved = self.memory_saved(r);
        for entry in self.entries().to_vec() {
            let id = s(&entry["sandbox_id"]);
            if only.is_some_and(|target| target != id)
                || array(&self.runtime["health_deferred"]).contains(&entry["sandbox_id"])
            {
                continue;
            }
            if self.runtime["memory_states"].get(id).is_some() {
                crate::sandbox_memory::release_empty(
                    &mut self.runtime["memory_states"][id]["decision"],
                    memory_live_agents(rows, &entry),
                );
                saved[id] = self.runtime["memory_states"][id].clone();
                continue;
            }
            let agent = rows.iter().find_map(|row| {
                live_data(row, &entry)
                    .into_iter()
                    .find(|data| truth(&data["agent_id"]))
                    .map(|data| data["agent_id"].clone())
            });
            let attempted = agent.is_some();
            let resources = if attempted {
                crate::sandbox_memory::resource_value(
                    cma.resources(s(agent.as_ref().expect("live Agent"))),
                )
            } else {
                Value::Null
            };
            let state = crate::sandbox_memory::observe(
                &config,
                &object([
                    ("entry", entry.clone()),
                    ("previous", saved[id].clone()),
                    ("resources", resources),
                    ("attempted", attempted.into()),
                    ("sandbox", self.runtime["observed"][id].clone()),
                    ("fixed_limit", self.runtime["agents_per_sandbox"].clone()),
                    ("live_agents", memory_live_agents(rows, &entry).into()),
                ]),
                r.now,
            )?;
            self.runtime["memory_states"][id] = state.clone();
            saved[id] = state;
        }
        r.set_state("sandbox_pool_memory", saved)?;
        Ok(())
    }

    /// Publish the current per-tick budget after all execution/review reservations.
    pub fn report_memory(&mut self, r: &mut Replay<'_>, rows: &[Value]) -> StageResult<()> {
        if self.runtime.get("memory_config").is_none() {
            return Ok(());
        }
        let config = crate::sandbox_memory::Config::parse(&self.runtime["memory_config"])?;
        let mut saved = self.memory_saved(r);
        for entry in self.entries().to_vec() {
            let id = s(&entry["sandbox_id"]);
            if array(&self.runtime["health_deferred"]).contains(&entry["sandbox_id"]) {
                continue;
            }
            let current = memory_live_agents(rows, &entry);
            if self.runtime["memory_states"].get(id).is_none() {
                let state = crate::sandbox_memory::observe(
                    &config,
                    &object([
                        ("entry", entry.clone()),
                        ("previous", saved[id].clone()),
                        ("resources", Value::Null),
                        ("attempted", false.into()),
                        ("sandbox", Value::Null),
                        ("fixed_limit", self.runtime["agents_per_sandbox"].clone()),
                        ("live_agents", current.into()),
                    ]),
                    r.now,
                )?;
                self.runtime["memory_states"][id] = state.clone();
                saved[id] = state;
            }
            let placed = self.runtime["memory_placed"][id].as_u64().unwrap_or(0);
            crate::sandbox_memory::release_empty(
                &mut self.runtime["memory_states"][id]["decision"],
                current,
            );
            let state = &self.runtime["memory_states"][id];
            saved[id]["decision"] = state["decision"].clone();
            let telemetry = crate::sandbox_memory::telemetry(&state["decision"], current, placed);
            self.runtime["memory_states"][id]["telemetry"] = telemetry.clone();
            saved[id]["telemetry"] = telemetry;
        }
        r.set_state("sandbox_pool_memory", saved)?;
        Ok(())
    }

    pub fn admission_limit(&self, e: &Value, rows: &[Value]) -> i64 {
        let occupied = rows
            .iter()
            .filter(|row| runs(row).iter().any(|run| live(run) && references(run, e)))
            .count() as i64;
        let id = s(&e["sandbox_id"]);
        let agents = if self.runtime["memory_states"].get(id).is_some() {
            crate::sandbox_memory::limit(
                &self.runtime["memory_states"][id]["decision"],
                memory_live_agents(rows, e),
                self.runtime["memory_placed"][id].as_u64().unwrap_or(0),
            ) as i64
        } else {
            count(&self.runtime["agents_per_sandbox"])
        };
        agents.min(agents - count(&self.runtime["reserve_review_slots"]) + occupied)
    }
    /// Capacity already verified by health, without creation/revival effects or
    /// reserving a slot. Ordinary admission still applies all of its own gates.
    pub fn has_free_slot(&self, row: &Value, rows: &[Value]) -> bool {
        if self.local_queued(row) {
            return false;
        }
        let group = self.group(row);
        self.entries().iter().any(|entry| {
            (!self.grouped() || entry["group"] == self.host_group(&group))
                && array(&self.runtime["available"]).contains(&entry["sandbox_id"])
                && self.load(entry, rows) < self.admission_limit(entry, rows)
                && self.group_room(&group, entry, rows)
        })
    }
    pub fn slot(
        &mut self,
        r: &mut Replay<'_>,
        mut cma: Option<&mut impl CmaPool>,
        ports: &mut impl DeliveryPorts,
        row: &Value,
        rows: &[Value],
    ) -> StageResult<Value> {
        if self.local_queued(row) {
            return Ok(Value::Array(vec![false.into(), Value::Null]));
        }
        if let Some(cma) = cma.as_deref_mut() {
            self.observe_memory(r, cma, rows, None)?;
        }
        let group = self.group(row);
        if self.grouped() && self.runtime["group_limits"].get(s(&group)).is_none() {
            return Ok(Value::Array(vec![false.into(), Value::Null]));
        }
        let host = self.host_group(&group);
        let entries: Vec<_> = self
            .entries()
            .iter()
            .filter(|e| !self.grouped() || e["group"] == host)
            .cloned()
            .collect();
        let load = |e: &Value| self.load(e, rows);
        let mut candidates: Vec<_> = entries
            .iter()
            .enumerate()
            .filter(|(_, e)| {
                array(&self.runtime["available"]).contains(&e["sandbox_id"])
                    && load(e) < self.admission_limit(e, rows)
                    && self.group_room(&group, e, rows)
            })
            .collect();
        candidates.sort_by_key(|(i, e)| (load(e), *i));
        if let Some((_, e)) = candidates.first() {
            return Ok(Value::Array(vec![true.into(), (*e).clone()]));
        }
        let pending: Vec<_> = rows
            .iter()
            .filter(|row| self.creation_waiting(row, r.now))
            .collect();
        let waiting = pending.iter().any(|row| self.sandbox_group(row) == host);
        let unknown = entries.iter().any(|e| {
            self.runtime["observed"].get(s(&e["sandbox_id"])).is_none()
                || (!HEALTHY.contains(&s(&e["state"]))
                    && r.now - num(&default(e, "unhealthy_since", r.clock_value.clone()))
                        < STALLED_SECONDS)
        });
        let pooled: BTreeSet<_> = self
            .entries()
            .iter()
            .chain(self.failed())
            .map(|e| s(&e["sandbox_id"]))
            .collect();
        let legacy: BTreeSet<_> = rows
            .iter()
            .filter(|row| {
                let d = &row["data"];
                truth(&d["owned_sandbox_id"])
                    && !pooled.contains(s(&d["owned_sandbox_id"]))
                    && !truth(&d["pool_sandbox_id"])
                    && !truth(&d["cleanup"]["sandbox_retired"])
                    && (active(&row["state"])
                        || (truth(&d["agent_id"]) && !truth(&d["cleanup"]["deleted"])))
            })
            .map(|row| s(&row["data"]["owned_sandbox_id"]))
            .collect();
        let creating = pending
            .iter()
            .filter(|row| {
                !self
                    .entries()
                    .iter()
                    .any(|e| e["sandbox_id"] == row["data"]["sandbox_id"])
            })
            .count();
        let can_create = !waiting
            && (entries.len() as i64)
                < count(&default(
                    &self.runtime["group_limits"],
                    s(&host),
                    self.runtime["max_sandboxes"].clone(),
                ))
            && !unknown
            && ((self.entries().len() + legacy.len() + creating) as i64)
                < count(&self.runtime["max_sandboxes"])
            && sandbox_lifecycle::create_due(&r.state("sandbox_pool_replacements"), &host, r.now);
        for e in entries {
            let id = s(&e["sandbox_id"]);
            if self.runtime["observed"].get(id).is_some()
                && load(&e) < self.admission_limit(&e, rows)
                && self.group_room(&group, &e, rows)
                && ["paused", "pausing", "reviving"].contains(&s(&e["state"]))
            {
                if let Some(cma) = cma
                    && self.runtime["observed"][id]["status"] == "paused"
                {
                    self.transition(r, cma, ports, id, "revive")?;
                    if array(&self.runtime["available"]).contains(&e["sandbox_id"]) {
                        return Ok(Value::Array(vec![true.into(), self.entry(id)]));
                    }
                }
                return Ok(Value::Array(vec![false.into(), Value::Null]));
            }
        }
        Ok(Value::Array(vec![can_create.into(), Value::Null]))
    }
    pub fn assigned(&mut self, r: &mut Replay<'_>, entry: &Value) -> StageResult<()> {
        let id = s(&entry["sandbox_id"]);
        if self.runtime.get("memory_config").is_some() {
            self.runtime["memory_placed"][id] =
                (count(&self.runtime["memory_placed"][id]) + 1).into();
        }
        let mut e = self.entry(id);
        e["agents_placed"] = (count(&e["agents_placed"]) + 1).into();
        self.put(e);
        r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
        Ok(())
    }
    pub fn remember(
        &mut self,
        r: &mut Replay<'_>,
        ports: &mut impl DeliveryPorts,
        id: &str,
        workspace: Value,
        row: &Value,
    ) -> StageResult<()> {
        let mut entry = object([
            ("sandbox_id", string(id)),
            ("workspace_id", workspace),
            ("created_by_task", row["id"].clone()),
            ("state", string("active")),
            ("idle_since", r.clock_value.clone()),
            ("agents_placed", 1.into()),
        ]);
        if self.grouped() || truth(&self.sandbox_group(row)) {
            let group = self.sandbox_group(row);
            entry["group"] = if truth(&group) {
                group
            } else {
                string(
                    self.runtime["group_limits"]
                        .as_object()
                        .expect("groups")
                        .iter()
                        .find(|(_, limit)| count(limit) > 0)
                        .map(|(name, _)| name)
                        .expect("owning group"),
                )
            };
        }
        if !self.in_pool(id) {
            if self.runtime.get("memory_config").is_some() {
                self.runtime["memory_placed"][id] =
                    (count(&self.runtime["memory_placed"][id]) + 1).into();
            }
            self.runtime["entries"]
                .as_array_mut()
                .expect("entries")
                .push(entry);
            r.set_state("sandbox_pool", self.runtime["entries"].clone())?;
            ports.save_forced(&r.tables)?;
        }
        self.available(id);
        self.runtime["observed"][id] = object([("status", string("active"))]);
        Ok(())
    }
}
pub(crate) fn error_text(e: &StageError) -> String {
    s(e.summary
        .get("message")
        .or_else(|| e.summary.get("reason"))
        .unwrap_or(&e.summary["type"]))
    .to_owned()
}
/// Compile the routing table once. An explicit null destination means local
/// execution, including for rows that would otherwise borrow the reply route.
/// Absent keys retain the legacy ungrouped pool behavior.
pub fn group_config(config: &Value, kinds: &Value) -> StageResult<(Value, Value)> {
    let priority = default(config, "prioritize_correspondence_notes", false.into());
    require(
        priority.is_boolean(),
        "prioritize_correspondence_notes must be a boolean",
    )?;
    let mut kg = object([]);
    if let Some(local) = config.get("local_kinds") {
        require(local.is_array(), "sandbox_pool.local_kinds must be a list")?;
        for kind in array(local) {
            let kind = s(kind);
            require(
                kind.parse::<TaskKind>().is_ok(),
                "sandbox_pool.local_kinds entries must be known task kinds",
            )?;
            require(
                kg.get(kind).is_none(),
                format!("sandbox_pool.local_kinds contains duplicate kind: {kind}"),
            )?;
            kg[kind] = Value::Null;
        }
    }
    let has_local = truth(&kg);
    if config.get("groups").is_none() && !has_local {
        require(
            priority != true,
            "Correspondence note priority requires a Sandbox group for reply",
        )?;
        return Ok((object([]), object([])));
    }
    let groups = default(config, "groups", Value::Array(vec![]));
    require(
        groups.is_array() && (has_local || !array(&groups).is_empty()),
        "sandbox_pool.groups must be a nonempty list",
    )?;
    let groups = &groups;
    let mut limits = object([]);
    for g in array(groups) {
        require(g.is_object(), "Each sandbox_pool group must be an object")?;
        let name = s(&g["name"]);
        require(
            g["name"].is_string() && !name.trim().is_empty() && limits.get(name).is_none(),
            "Sandbox group names must be nonempty and unique",
        )?;
        let limit = if g.get("host").is_some() {
            require(
                g.get("max_sandboxes").is_none(),
                format!("Hosted Sandbox group must not set max_sandboxes: {name}"),
            )?;
            require(
                g["host"].is_string() && !s(&g["host"]).trim().is_empty(),
                format!("Sandbox group host must be a nonempty name: {name}"),
            )?;
            0.into()
        } else {
            require(
                count(&g["max_sandboxes"]) > 0,
                "Sandbox group max_sandboxes must be positive",
            )?;
            g["max_sandboxes"].clone()
        };
        if let Some(cap) = g.get("agents_per_sandbox") {
            require(
                crate::validation::integer(cap) && !cap.to_string().starts_with('-') && *cap != 0,
                format!("Sandbox group agents_per_sandbox must be a positive integer: {name}"),
            )?;
        }
        require(
            g["kinds"].is_array() && (has_local || !array(&g["kinds"]).is_empty()),
            "Sandbox group kinds must be a nonempty list",
        )?;
        limits[name] = limit;
        for kind in array(&g["kinds"]) {
            let kind = s(kind);
            require(
                kind.parse::<TaskKind>().is_ok(),
                "Sandbox group kinds must be known",
            )?;
            require(
                !kg.get(kind).is_some_and(Value::is_null),
                format!(
                    "Task kind belongs to both sandbox_pool.local_kinds and a Sandbox group: {kind}"
                ),
            )?;
            require(
                kg.get(kind).is_none(),
                format!("Task kind belongs to multiple Sandbox groups: {kind}"),
            )?;
            kg[kind] = string(name);
        }
    }
    for group in array(groups).iter().filter(|g| g.get("host").is_some()) {
        let host = s(&group["host"]);
        require(
            host != s(&group["name"]),
            format!("Sandbox group must not host itself: {host}"),
        )?;
        let target = array(groups).iter().find(|g| s(&g["name"]) == host);
        require(
            target.is_some(),
            format!("Unknown Sandbox group host: {host}"),
        )?;
        require(
            target.is_some_and(|g| g.get("host").is_none()),
            format!("Sandbox group host must not itself be hosted: {host}"),
        )?;
    }
    let mut missing: Vec<_> = kinds
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(k, v)| truth(v) && kg.get(*k).is_none())
        .map(|(k, _)| k.as_str())
        .collect();
    missing.sort();
    require(
        missing.is_empty(),
        format!(
            "Enabled task kinds missing from Sandbox groups: {}",
            missing.join(", ")
        ),
    )?;
    require(
        !kg.get("reply").is_some_and(Value::is_null)
            || !truth(&kinds["research"])
            || kg.get("research").is_some_and(Value::is_null),
        "Enabled research must be local when reply is local because triage uses the reply group",
    )?;
    require(
        limits
            .as_object()
            .into_iter()
            .flatten()
            .map(|(_, v)| count(v))
            .sum::<i64>()
            <= count(&config["max_sandboxes"]),
        "Sandbox group limits exceed sandbox_pool.max_sandboxes",
    )?;
    require(
        priority != true || kg["reply"].is_string(),
        "Correspondence note priority requires a Sandbox group for reply",
    )?;
    Ok((limits, kg))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(source: &str) -> Value {
        outreach_canon::CanonValue::parse(source)
            .unwrap()
            .into_value()
    }

    #[test]
    fn shared_caps_preserve_task_groups_and_count_review_reservations() {
        for total in [16, 10] {
            let mut pool = SandboxPool::restored(json(
                r#"{
                "group_limits":{"mail":1,"notes":0},
                "group_hosts":{"notes":"mail"},"group_caps":{"mail":8,"notes":8},
                "kind_groups":{"reply":"mail","shortnote":"notes"},
                "entries":[{"sandbox_id":"sbx_shared","group":"mail"}],
                "available":["sbx_shared"]}"#,
            ));
            pool.runtime["agents_per_sandbox"] = total.into();
            let mut admitted = Vec::new();
            for kind in ["reply", "shortnote"] {
                for i in 0..20 {
                    let mut row = object([
                        ("id", string(format!("{kind}-{i}"))),
                        ("kind", string(kind)),
                        ("state", string("queued")),
                        ("data", object([])),
                    ]);
                    if pool.has_free_slot(&row, &admitted) {
                        row["data"]["pool_group"] = pool.group(&row);
                        row["state"] = string("provisioning");
                        row["data"]["pool_sandbox_id"] = string("sbx_shared");
                        admitted.push(row);
                    }
                }
            }
            assert_eq!(admitted.len(), total as usize);
            assert_eq!(
                admitted
                    .iter()
                    .filter(|r| r["data"]["pool_group"] == "mail")
                    .count(),
                8
            );
            admitted[0]["state"] = string("failed");
            let mail = object([("kind", string("reply")), ("state", string("queued"))]);
            assert!(pool.has_free_slot(&mail, &admitted));
            admitted[8]["data"]["hosted_review"] = json(
                r#"{
                "create_key":"synthetic-review","phase":"creating","sandbox_id":"sbx_shared"}"#,
            );
            assert!(!pool.has_free_slot(&mail, &admitted));
            if total == 16 {
                let note = object([("kind", string("shortnote")), ("state", string("queued"))]);
                assert!(!pool.group_room(&pool.group(&note), &pool.entries()[0], &admitted));
            }
        }
    }

    #[test]
    fn hosted_configuration_rejects_invalid_graphs_and_caps() {
        let config = json(
            r#"{"max_sandboxes":1,"groups":[
            {"name":"mail","kinds":["reply"],"max_sandboxes":1,"agents_per_sandbox":8},
            {"name":"notes","kinds":["shortnote"],"host":"mail","agents_per_sandbox":8}]}"#,
        );
        let kinds = json(r#"{"reply":true,"shortnote":true}"#);
        assert_eq!(
            group_config(&config, &kinds).unwrap().0,
            json(r#"{"mail":1,"notes":0}"#)
        );
        for (key, value) in [
            ("host", "unknown".into()),
            ("host", "notes".into()),
            ("host", Value::Null),
            ("max_sandboxes", 1.into()),
            ("agents_per_sandbox", true.into()),
            ("agents_per_sandbox", 0.into()),
        ] {
            let mut bad = config.clone();
            bad["groups"][1][key] = value;
            assert!(group_config(&bad, &kinds).is_err());
        }
        let mut chain = config;
        chain["groups"].as_array_mut().unwrap().push(json(
            r#"{
            "name":"extra","kinds":["daily"],"host":"notes"}"#,
        ));
        assert!(group_config(&chain, &kinds).is_err());
    }

    #[test]
    fn uncertain_stop_keeps_slot_until_a_confirmed_stop_observation() {
        let entry = object([("sandbox_id", "sbx_a".into())]);
        for status in [
            "ready", "working", "stopping", "stopped", "deleting", "deleted",
        ] {
            let row = object([
                ("state", "completed".into()),
                (
                    "data",
                    object([
                        ("agent_id", "agt_a".into()),
                        ("pool_sandbox_id", "sbx_a".into()),
                        (
                            "cleanup",
                            object([
                                ("agent_id", "agt_a".into()),
                                ("errors", Value::Array(vec![])),
                                ("stop_outcome", "uncertain".into()),
                                ("status", status.into()),
                            ]),
                        ),
                    ]),
                ),
            ]);
            assert_eq!(
                live_reference(&row, &entry),
                ["ready", "working"].contains(&status)
            );
        }
    }

    #[test]
    fn local_kinds_are_known_disjoint_and_cover_enabled_kinds() {
        let pool = json(
            r#"{
            "max_sandboxes":1, "local_kinds":["shortnote","mathesis"],
            "groups":[{"name":"mail","kinds":["reply"],"max_sandboxes":1}]
        }"#,
        );
        let kinds = json(r#"{"reply":true,"shortnote":true,"mathesis":false}"#);
        assert!(group_config(&pool, &kinds).is_ok());
        for local in [
            r#""shortnote""#,
            "null",
            "[1]",
            "[null]",
            "[{}]",
            r#"["unknown","shortnote"]"#,
            r#"["shortnote","shortnote"]"#,
            r#"["shortnote","reply"]"#,
            r#"["mathesis"]"#,
        ] {
            let mut invalid = pool.clone();
            invalid["local_kinds"] = json(local);
            assert!(group_config(&invalid, &kinds).is_err(), "{local}");
        }
        let mut all_local = json(r#"{"local_kinds":["shortnote","reply"]}"#);
        assert!(group_config(&all_local, &kinds).is_ok());
        all_local["groups"] = json("[]");
        assert!(group_config(&all_local, &kinds).is_ok());
        all_local["local_kinds"] = json(r#"["shortnote"]"#);
        assert!(group_config(&all_local, &kinds).is_err());
        remove(&mut all_local, "groups");
        assert!(group_config(&all_local, &kinds).is_err());
    }

    #[test]
    fn local_reply_requires_enabled_research_to_be_local_for_triage() {
        let mut pool = json(
            r#"{"local_kinds":["reply"],"max_sandboxes":1,
            "groups":[{"name":"science","kinds":["research"],"max_sandboxes":1}]}"#,
        );
        let kinds = json(r#"{"research":true,"reply":true}"#);
        assert!(group_config(&pool, &kinds).is_err());
        assert!(group_config(&pool, &json(r#"{"research":false,"reply":true}"#)).is_ok());
        pool["groups"] = json("[]");
        pool["local_kinds"] = json(r#"["reply","research"]"#);
        assert!(group_config(&pool, &kinds).is_ok());
    }

    #[test]
    fn local_restart_ignores_only_the_cached_prompt() {
        let config = json(r#"{"sandbox_pool":{"local_kinds":["shortnote"],"groups":[]}}"#);
        let pool = SandboxPool::restored(json(
            r#"{"kind_groups":{"shortnote":null},"entries":[{"sandbox_id":"sbx_test"}],
            "agents_per_sandbox":2,"available":["sbx_test"]}"#,
        ));
        let mut row = json(
            r#"{"id":"restart","kind":"shortnote","state":"queued",
            "data":{"prompt":"cached","execution_restart":"source-staging-1",
            "execution_history":[{"agent_id":"agt_prior","result":{"outcome":"hold"}}]}}"#,
        );
        let check = |row: &Value, expected| {
            assert_eq!(local_queued(row, &config), expected, "{row}");
            assert_eq!(pool.local_queued(row), expected, "{row}");
        };
        for prompt in [string("cached"), Value::Null] {
            row["data"]["prompt"] = prompt;
            assert!(!crate::ingest::unstarted(&row));
            check(&row, true);
            assert!(!pool.has_free_slot(&row, &[]));
            for key in [
                "agent_id",
                "operation_id",
                "response_id",
                "create_body",
                "create_key",
                "command_key",
                "owned_sandbox_id",
                "response_text",
                "result",
                "review",
            ] {
                for value in [Value::Null, string("synthetic")] {
                    let mut retained = row.clone();
                    retained["data"][key] = value;
                    check(&retained, false);
                }
            }
        }
        for marker in [Value::Null, string(""), Value::Bool(false)] {
            let mut ordinary = row.clone();
            ordinary["data"]["execution_restart"] = marker;
            check(&ordinary, false);
        }
        for state in ["running", "credit-wait", "held"] {
            let mut active = row.clone();
            active["state"] = string(state);
            check(&active, false);
        }
        row["kind"] = string("submission");
        check(&row, false);
        assert!(pool.has_free_slot(&row, &[]));
    }

    #[test]
    fn local_routes_precede_correspondence_and_triage_but_keep_live_groups() {
        let config = json(
            r#"{
            "local_kinds":["shortnote","research"], "max_sandboxes":1,
            "groups":[{"name":"mail","kinds":["reply"],"max_sandboxes":1}],
            "prioritize_correspondence_notes":true
        }"#,
        );
        let (limits, routes) = group_config(&config, &object([])).unwrap();
        let mut pool = SandboxPool::restored(json(
            r#"{
            "entries":[{"sandbox_id":"sbx_test","group":"mail"}],
            "agents_per_sandbox":2,"available":["sbx_test"],"correspondence":["linked"]
        }"#,
        ));
        pool.runtime["group_limits"] = limits;
        pool.runtime["kind_groups"] = routes;
        let mut note = json(
            r#"{"id":"linked","kind":"shortnote","state":"queued","data":{"pool_group":"notes"}}"#,
        );
        let triage = json(
            r#"{"kind":"research","state":"queued","request":{"inputs":{"kind_tag":"triage"}}}"#,
        );
        for row in [&note, &triage] {
            assert!(pool.group(row).is_null());
            assert!(!pool.has_free_slot(row, &[]));
        }
        let mut restarted = note.clone();
        restarted["id"] = string("restarted");
        restarted["data"] = json(r#"{"prompt":"cached","execution_restart":"runtime-lost-1"}"#);
        assert!(pool.group(&restarted).is_null());
        assert!(!pool.has_free_slot(&restarted, &[]));
        restarted["data"]["create_key"] = string("original");
        assert_eq!(pool.group(&restarted), "mail");
        assert!(pool.has_free_slot(&restarted, &[]));
        assert!(pool.has_free_slot(&json(r#"{"kind":"reply","state":"queued"}"#), &[]));
        for state in ["provisioning", "admitting", "running", "awaiting-review"] {
            note["state"] = string(state);
            assert_eq!(pool.group(&note), "notes");
        }
        pool.runtime["group_limits"] = object([]);
        assert_eq!(pool.group(&note), "notes");
        assert!(!pool.has_free_slot(&triage, &[]));
    }

    #[test]
    fn queued_triage_uses_the_reply_group() {
        let pool = SandboxPool::restored(object([
            ("group_limits", object([("mail", 1.into())])),
            (
                "kind_groups",
                object([("reply", string("mail")), ("research", string("notes"))]),
            ),
        ]));
        let row = object([
            ("kind", string("research")),
            ("state", string("queued")),
            (
                "request",
                object([("inputs", object([("kind_tag", string("triage"))]))]),
            ),
            ("data", object([("pool_group", string("notes"))])),
        ]);
        assert_eq!(pool.group(&row), string("mail"));
    }
}
