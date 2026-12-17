//! Admission for operator-run Codex. The caller supplies an ordered, read-only
//! selection and current worker handles. A memory sample admits at most one extra.
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_FAILURES: u8 = 3;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Candidate {
    pub id: String,
    pub revision: u64,
}

pub struct Pool {
    minimum: usize,
    maximum: usize,
    threshold: u8,
    retry_after: BTreeMap<Candidate, u64>,
}

pub struct Step {
    pub start: Vec<String>,
    pub free: Option<u8>,
}

impl Pool {
    pub fn new(minimum: usize, maximum: usize, threshold: u8) -> Option<Self> {
        (minimum > 0 && minimum <= maximum && threshold <= 100).then(|| Self {
            minimum,
            maximum,
            threshold,
            retry_after: BTreeMap::new(),
        })
    }

    pub fn step(
        &mut self,
        now: u64,
        ordered: impl Iterator<Item = Candidate>,
        active: &BTreeSet<String>,
        failed: &[Candidate],
        memory: impl FnOnce() -> Option<u8>,
    ) -> Step {
        // A failed gate or busy external executor must not starve later rows.
        self.retry_after.retain(|_, at| *at > now);
        for id in failed {
            self.retry_after.insert(id.clone(), now.saturating_add(300));
        }
        let mut seen = active.clone();
        let mut candidates = ordered
            .filter(|task| !self.retry_after.contains_key(task) && seen.insert(task.id.clone()))
            .map(|task| task.id)
            .peekable();
        let mut step = Step {
            start: vec![],
            free: None,
        };
        if active.len() >= self.maximum || candidates.peek().is_none() {
            return step;
        }
        step.free = memory().filter(|p| *p <= 100);
        if step.free.is_some_and(|p| p < self.threshold) {
            return step;
        }
        if active.len() < self.minimum {
            step.start
                .extend(candidates.take(self.minimum - active.len()));
        } else if step.free.is_some_and(|p| p > self.threshold) {
            step.start.extend(candidates.take(1));
        }
        step
    }
}

pub fn free_percent(output: &str) -> Option<u8> {
    let mut readings = output.lines().filter_map(|line| {
        line.trim()
            .strip_prefix("System-wide memory free percentage:")
    });
    let value = readings
        .next()?
        .trim()
        .strip_suffix('%')?
        .parse::<u8>()
        .ok()?;
    (value <= 100 && readings.next().is_none()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: &str, revision: u64) -> Candidate {
        Candidate {
            id: id.to_owned(),
            revision,
        }
    }

    #[test]
    fn ordered_floor_then_one_per_measurement_with_cap_and_replacement() {
        assert!(Pool::new(0, 2, 35).is_none());
        assert!(Pool::new(2, 1, 35).is_none());
        assert!(Pool::new(1, 1, 101).is_none());
        let mut pool = Pool::new(2, 3, 35).unwrap();
        let list = || {
            ["mail", "mail", "note", "next", "last"]
                .into_iter()
                .map(|id| task(id, 1))
        };
        let mut active = BTreeSet::new();
        let low = pool.step(0, list(), &active, &[], || Some(34));
        assert_eq!(low.free, Some(34));
        assert!(low.start.is_empty());
        let floor = pool.step(0, list(), &active, &[], || None);
        assert_eq!(floor.start, ["mail", "note"]);
        active.extend(floor.start);
        for pressure in [None, Some(34), Some(35), Some(120)] {
            assert!(
                pool.step(1, list(), &active, &[], || pressure)
                    .start
                    .is_empty()
            );
        }
        let extra = pool.step(2, list(), &active, &[], || Some(36));
        assert_eq!(extra.start, ["next"]);
        active.extend(extra.start);
        assert!(
            pool.step(3, list(), &active, &[], || panic!())
                .start
                .is_empty()
        );
        active.remove("note");
        active.remove("mail");
        assert_eq!(
            pool.step(4, list(), &active, &[task("mail", 1)], || Some(35))
                .start,
            ["note"]
        );
        let next_revision = [task("mail", 1), task("mail", 2)].into_iter();
        assert_eq!(
            pool.step(5, next_revision, &active, &[], || None).start,
            ["mail"]
        );
        assert!(
            pool.step(303, list().take(1), &active, &[], || panic!())
                .start
                .is_empty()
        );
        assert_eq!(
            pool.step(304, list(), &active, &[], || Some(80)).start,
            ["mail"]
        );
    }

    #[test]
    fn pressure_is_unambiguous_and_bounded() {
        let prefix = "System-wide memory free percentage: ";
        assert_eq!(
            free_percent(&format!("Pages active: 14\n{prefix}35%\n")),
            Some(35)
        );
        for s in [
            "",
            "unknown",
            "101%",
            "42",
            "36%\nSystem-wide memory free percentage: 12%",
        ] {
            assert_eq!(free_percent(&format!("{prefix}{s}")), None);
        }
    }
}
