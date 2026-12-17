//! Admission for operator-run Codex. The caller supplies an ordered, read-only
//! selection and current worker handles. A memory sample admits at most one extra.
use std::collections::{BTreeMap, BTreeSet};

pub struct Pool {
    minimum: usize,
    maximum: usize,
    threshold: u8,
    retry_after: BTreeMap<String, u64>,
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
        ordered: impl Iterator<Item = String>,
        active: &BTreeSet<String>,
        failed: &[String],
        memory: impl FnOnce() -> Option<u8>,
    ) -> Step {
        // A failed gate or busy external executor must not starve later rows.
        self.retry_after.retain(|_, at| *at > now);
        for id in failed {
            self.retry_after.insert(id.clone(), now.saturating_add(300));
        }
        let mut seen = active.clone();
        let mut candidates =
            ordered.filter(|id| !self.retry_after.contains_key(id) && seen.insert(id.clone()));
        let mut step = Step {
            start: vec![],
            free: None,
        };
        if active.len() < self.minimum {
            step.start
                .extend(candidates.take(self.minimum - active.len()));
        } else if active.len() < self.maximum
            && let Some(id) = candidates.next()
        {
            step.free = memory().filter(|p| *p <= 100);
            if step.free.is_some_and(|p| p >= self.threshold) {
                step.start.push(id);
            }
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

    #[test]
    fn ordered_floor_then_one_per_measurement_with_cap_and_replacement() {
        assert!(Pool::new(0, 2, 35).is_none());
        assert!(Pool::new(2, 1, 35).is_none());
        assert!(Pool::new(1, 1, 101).is_none());
        let mut pool = Pool::new(2, 3, 35).unwrap();
        let list = || {
            ["mail", "mail", "note", "next", "last"]
                .into_iter()
                .map(String::from)
        };
        let mut active = BTreeSet::new();
        let floor = pool.step(0, list(), &active, &[], || panic!());
        assert_eq!(floor.start, ["mail", "note"]);
        active.extend(floor.start);
        for pressure in [None, Some(34), Some(120)] {
            assert!(
                pool.step(1, list(), &active, &[], || pressure)
                    .start
                    .is_empty()
            );
        }
        let extra = pool.step(2, list(), &active, &[], || Some(35));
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
            pool.step(4, list(), &active, &["mail".into()], || panic!())
                .start,
            ["note"]
        );
        assert_eq!(
            pool.step(304, list(), &active, &[], || panic!()).start,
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
