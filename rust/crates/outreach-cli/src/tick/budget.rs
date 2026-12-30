//! Cooperative Python tick deadlines. All clock observations are explicit inputs.
use outreach_canon::{Result, Value, float};
use outreach_core::{array, object, s, string, truth};
use std::collections::{BTreeMap, BTreeSet};

pub const ROTATING: &[&str] = &[
    "advance",
    "automation",
    "delivery",
    "sent-events",
    "mathesis",
    "formalization-requests",
    "prior-work-issues",
    "maintenance",
];
#[derive(Clone, Debug)]
pub struct Reserve {
    pub seconds: f64,
    pub floor: bool,
    pub dedicated: bool,
    pub hold: bool,
}
#[derive(Clone)]
pub struct Budget {
    pub started: f64,
    pub deadline: f64,
    pub grace: f64,
    pub current: String,
    pub unit: String,
    pub stages: Vec<String>,
    pub reserves: BTreeMap<String, Reserve>,
    pub previous: BTreeMap<String, Vec<String>>,
    pub pending: BTreeMap<String, Vec<String>>,
    pub resume: Option<String>,
    pub exhausted: bool,
    finished: BTreeSet<String>,
    stage_started: BTreeMap<String, f64>,
}
/// Only these fields can change while collection processes one advance unit.
pub(super) struct AdvanceBudget {
    unit: String,
    pending: Option<Vec<String>>,
    resume: Option<String>,
    exhausted: bool,
    started: Option<f64>,
}
impl Budget {
    pub(super) fn begin_advance(&self) -> AdvanceBudget {
        AdvanceBudget {
            unit: self.unit.clone(),
            pending: self.pending.get("advance").cloned(),
            resume: self.resume.clone(),
            exhausted: self.exhausted,
            started: self.stage_started.get("advance").copied(),
        }
    }
    pub(super) fn restore_advance(&mut self, before: AdvanceBudget) {
        self.unit = before.unit;
        if let Some(pending) = before.pending {
            self.pending.insert("advance".into(), pending);
        } else {
            self.pending.remove("advance");
        }
        self.resume = before.resume;
        self.exhausted = before.exhausted;
        if let Some(started) = before.started {
            self.stage_started.insert("advance".into(), started);
        } else {
            self.stage_started.remove("advance");
        }
    }
    pub fn new(started: f64, seconds: f64, grace: f64, deferred: &Value) -> Result<Self> {
        if ![started, seconds, grace].iter().all(|n| n.is_finite()) || seconds < 0. || grace < 0. {
            return Err(outreach_canon::Error::new("Invalid tick budget"));
        }
        let previous: BTreeMap<_, _> = deferred["units"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), array(v).iter().map(|v| s(v).into()).collect()))
            .collect();
        Ok(Self {
            started,
            deadline: started + seconds,
            grace,
            current: String::new(),
            unit: String::new(),
            stages: vec![],
            reserves: BTreeMap::new(),
            pending: previous.clone(),
            previous,
            resume: deferred["resume"].as_str().map(str::to_owned),
            exhausted: false,
            finished: BTreeSet::new(),
            stage_started: BTreeMap::new(),
        })
    }
    /// `caps` uses the existing OUTREACH_*_RESERVE_SECONDS overrides.
    pub fn configure(
        &mut self,
        config: &Value,
        rows: &[Value],
        caps: &BTreeMap<String, f64>,
        awaiting_mailbox: bool,
    ) -> Result<()> {
        if caps.values().any(|n| !n.is_finite() || *n < 0.) {
            return Err(outreach_canon::Error::new("Invalid stage reserve seconds"));
        }
        let review = (!truth(&config["paused"])
            && truth(&config["automation"]["enabled"])
            && config["independent_review"]["enabled"] == true)
            || rows.iter().any(|r| {
                truth(&r["data"]["hosted_review"]["create_key"])
                    && !truth(&r["data"]["hosted_review"]["cleanup_complete"])
            });
        self.stages = ROTATING.iter().map(|v| (*v).into()).collect();
        if review {
            self.stages.push("independent-review".into());
        }
        if let Some(index) = self
            .resume
            .as_ref()
            .and_then(|r| self.stages.iter().position(|v| v == r))
        {
            self.stages.rotate_left(index);
        }
        let budget = self.deadline - self.started;
        for (stage, cap, fraction) in [
            ("advance", 270., 0.45),
            ("delivery", 90., 0.15),
            ("mathesis", 90., 0.15),
            ("sent-events", 30., 0.05),
            ("mailbox-intake", 60., 0.10),
            ("pipeline", 30., 0.05),
        ] {
            self.reserve(
                stage,
                caps.get(stage)
                    .copied()
                    .unwrap_or(cap)
                    .min(fraction * budget),
                stage == "sent-events",
                ["mailbox-intake", "pipeline"].contains(&stage),
                stage != "pipeline",
            )?;
        }
        if awaiting_mailbox && let Some(requested) = caps.get("delivery-backlog") {
            let seconds = self.reserves["delivery"].seconds.max(requested.min(budget));
            self.reserve("delivery", seconds, false, false, true)?;
        }
        self.reserve("reply-holding", 10., false, true, false)?;
        if review {
            self.reserve("independent-review", 30., false, true, true)?;
        }
        if !truth(&config["paused"]) {
            if rows.iter().any(|r| {
                r["state"] == "owner-draft" && truth(&r["data"]["draft_receipt"]["remote_id"])
            }) {
                self.reserve("owner-drafts", (0.02 * budget).min(10.), true, false, true)?;
            }
            if truth(&config["automation"]["enabled"]) {
                self.reserve("automation", (0.05 * budget).min(15.), false, true, true)?;
            }
        }
        for key in ["mailbox", "pipeline"] {
            self.pending
                .entry("setup".into())
                .or_default()
                .retain(|v| v != key);
        }
        Ok(())
    }
    fn reserve(
        &mut self,
        name: &str,
        seconds: f64,
        floor: bool,
        dedicated: bool,
        hold: bool,
    ) -> Result<()> {
        if !seconds.is_finite() || seconds < 0. {
            return Err(outreach_canon::Error::new("Invalid stage reserve seconds"));
        }
        self.reserves.insert(
            name.into(),
            Reserve {
                seconds,
                floor,
                dedicated,
                hold,
            },
        );
        Ok(())
    }
    pub fn enter(&mut self, name: &str) {
        self.current = name.into();
        self.unit.clear();
    }
    pub fn finish_stage(&mut self) {
        self.finished.insert(self.current.clone());
    }
    pub fn limit(&mut self, now: f64) -> f64 {
        let reserve = self.reserves.get(&self.current);
        let stage_limit = reserve.filter(|r| r.dedicated || r.floor).map(|r| {
            *self
                .stage_started
                .entry(self.current.clone())
                .or_insert(now)
                + r.seconds
        });
        if reserve.is_some_and(|r| r.dedicated) {
            return stage_limit.unwrap_or(self.deadline);
        }
        let held: f64 = self
            .reserves
            .iter()
            .filter(|(s, r)| *s != &self.current && !self.finished.contains(*s) && r.hold)
            .map(|(_, r)| r.seconds)
            .sum();
        let limit = self.deadline - held;
        stage_limit.map_or(limit, |own| limit.max(own.min(self.deadline + self.grace)))
    }
    pub fn allow(&mut self, lane: &str, key: &str, now: f64) -> bool {
        self.unit = key.into();
        if now >= self.limit(now) {
            if !self.exhausted {
                self.exhausted = true;
                if let Some(index) = self.stages.iter().position(|s| s == &self.current) {
                    self.resume = Some(
                        self.stages[if index + 1 == self.stages.len() {
                            index
                        } else {
                            index + 1
                        }]
                        .clone(),
                    );
                }
            }
            self.defer(lane, key);
            false
        } else {
            self.pending
                .entry(lane.into())
                .or_default()
                .retain(|v| v != key);
            true
        }
    }
    pub fn defer(&mut self, lane: &str, key: &str) {
        let pending = self.pending.entry(lane.into()).or_default();
        if !pending.iter().any(|v| v == key) {
            pending.push(key.into());
        }
    }
    pub fn deferred(&self) -> Value {
        object([
            (
                "units",
                Value::Object(
                    self.pending
                        .iter()
                        .filter(|(_, v)| !v.is_empty())
                        .map(|(k, v)| (k.clone(), Value::Array(v.iter().map(string).collect())))
                        .collect(),
                ),
            ),
            (
                "resume",
                self.resume.as_ref().map(string).unwrap_or(Value::Null),
            ),
        ])
    }
    pub fn plan(&self) -> Result<Value> {
        Ok(object([
            ("seconds", float(self.deadline - self.started)?),
            ("reserve_grace", float(self.grace)?),
            (
                "rotation",
                Value::Array(self.stages.iter().map(string).collect()),
            ),
            (
                "reserves",
                Value::Object(
                    self.reserves
                        .iter()
                        .map(|(name, r)| {
                            Ok((
                                name.clone(),
                                object([
                                    ("seconds", float(r.seconds)?),
                                    ("floor", r.floor.into()),
                                    ("dedicated", r.dedicated.into()),
                                    ("hold", r.hold.into()),
                                ]),
                            ))
                        })
                        .collect::<Result<_>>()?,
                ),
            ),
        ]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn python_default_reserves_rotation_and_deferred_priority() {
        let deferred = object([
            ("resume", string("delivery")),
            (
                "units",
                object([("advance", Value::Array(vec![string("task-2")]))]),
            ),
        ]);
        let mut b = Budget::new(0., 540., 30., &deferred).unwrap();
        b.configure(&object([]), &[], &BTreeMap::new(), false)
            .unwrap();
        assert_eq!(
            b.stages,
            [
                "delivery",
                "sent-events",
                "mathesis",
                "formalization-requests",
                "prior-work-issues",
                "maintenance",
                "advance",
                "automation"
            ]
        );
        for (name, seconds) in [
            ("advance", 243.),
            ("delivery", 81.),
            ("mathesis", 81.),
            ("sent-events", 27.),
            ("mailbox-intake", 54.),
            ("pipeline", 27.),
        ] {
            assert_eq!(b.reserves[name].seconds, seconds);
        }
        assert_eq!(b.previous["advance"], ["task-2"]);
        b.enter("delivery");
        assert!(!b.allow("delivery", "task-1", 540.));
        assert_eq!(b.resume.as_deref(), Some("sent-events"));
        b.enter("sent-events");
        assert!(b.allow("sent-events", "sent-page", 540.));
        assert!(!b.allow("sent-events", "sent-page", 570.));
    }
    #[test]
    fn dedicated_slice_and_last_phase_resume_match_python() {
        let mut b = Budget::new(0., 10., 30., &Value::Null).unwrap();
        b.configure(&object([]), &[], &BTreeMap::new(), false)
            .unwrap();
        b.enter("mailbox-intake");
        assert!(b.allow("intake", "a", 100.));
        assert!(!b.allow("intake", "b", 101.));
        b.exhausted = false;
        b.enter("maintenance");
        assert!(!b.allow("maintenance", "prune", 101.));
        assert_eq!(b.resume.as_deref(), Some("maintenance"));
    }
    #[test]
    fn refuses_nonfinite_and_negative_reserves() {
        assert!(Budget::new(0., f64::NAN, 30., &Value::Null).is_err());
        let mut b = Budget::new(0., 540., 30., &Value::Null).unwrap();
        assert!(
            b.configure(
                &object([]),
                &[],
                &BTreeMap::from([("advance".into(), -1.)]),
                false
            )
            .is_err()
        );
    }

    #[test]
    fn backlog_slice_is_opt_in_bounded_and_never_reduces_normal_delivery() {
        for (seconds, requested, due, expected) in [
            (540., 240., true, 240.),
            (100., 240., true, 100.),
            (540., 0., true, 81.),
            (540., 240., false, 81.),
        ] {
            let mut b = Budget::new(0., seconds, 30., &Value::Null).unwrap();
            b.configure(
                &object([]),
                &[],
                &BTreeMap::from([("delivery-backlog".into(), requested)]),
                due,
            )
            .unwrap();
            assert_eq!(b.reserves["delivery"].seconds, expected);
        }
    }
}
