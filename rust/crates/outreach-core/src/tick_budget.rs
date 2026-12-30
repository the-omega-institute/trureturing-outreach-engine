//! Cooperative coordinator allowance. All offsets use the original tick start,
//! even when a later full checkpoint increases the time needed for compaction.

/// Normal setup includes data preparation (observed 36–61 s) and runner setup.
/// A cold build or a slow checkout consumes shared tick time, never an in-flight unit.
pub fn coordinator_seconds(budget: f64, preparation: f64) -> outreach_canon::Result<f64> {
    crate::validation::require(
        budget.is_finite() && budget >= 0. && preparation.is_finite(),
        "Invalid coordinator timing",
    )?;
    Ok((budget - (preparation - 90.).max(0.)).max(0.))
}

#[derive(Debug, PartialEq)]
pub struct Window {
    pub shared: f64,
    pub work: f64,
    pub reserve: f64,
    pub remaining: f64,
}

/// A health read may lead to a checkpoint, a paginated inventory and several
/// keyed retirements. All of them share the original Sandbox's end time.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PoolHealthWindow {
    pub deadline: f64,
    pub call_seconds: f64,
}

impl PoolHealthWindow {
    pub const SLOW_SECONDS: f64 = 5.;
    const UNIT_SECONDS: f64 = 60.;
    const DEFAULT_CALL_SECONDS: u64 = 15;
    const MIN_START_SECONDS: f64 = 0.5;

    pub fn call_cap(config: &outreach_canon::Value) -> outreach_canon::Result<u64> {
        match config.get("health_call_seconds") {
            None => Ok(Self::DEFAULT_CALL_SECONDS),
            Some(value) => value.as_u64().filter(|&n| n > 0).ok_or_else(|| {
                outreach_canon::Error::new(
                    "sandbox_pool.health_call_seconds must be a positive integer",
                )
            }),
        }
    }

    pub fn plan(now: f64, limit: f64) -> Option<Self> {
        Self::with_call_cap(now, limit, Self::DEFAULT_CALL_SECONDS)
    }

    /// The caller already deducted later stage holds and the job save window.
    /// A new measurement can shorten this limit, never restart the unit.
    pub fn with_call_cap(now: f64, limit: f64, seconds: u64) -> Option<Self> {
        if seconds == 0
            || !now.is_finite()
            || !limit.is_finite()
            || limit - now < Self::MIN_START_SECONDS
        {
            return None;
        }
        let deadline = limit.min(now + Self::UNIT_SECONDS);
        Some(Self {
            deadline,
            call_seconds: (seconds as f64).min(deadline - now),
        })
    }

    pub fn timeout(self, now: f64) -> f64 {
        (self.deadline - now).clamp(0., self.call_seconds)
    }
}

/// Shared work retains the existing preparation charge. Even dedicated slices
/// and floor grace must stop at `work`, leaving the final save its own window.
pub fn coordinator_window(
    budget: f64,
    preparation: f64,
    timeout: f64,
    save_reserve: f64,
    longest_snapshot: f64,
) -> outreach_canon::Result<Window> {
    let shared = coordinator_seconds(budget, preparation)?;
    crate::validation::require(
        timeout.is_finite()
            && timeout > 0.
            && save_reserve.is_finite()
            && save_reserve >= 0.
            && (2. * longest_snapshot).is_finite()
            && longest_snapshot >= 0.,
        "Invalid coordinator save timing",
    )?;
    let remaining = (timeout - preparation.max(0.)).max(0.);
    let reserve = save_reserve.max(2. * longest_snapshot);
    let work = (remaining - reserve).max(0.);
    Ok(Window {
        shared: shared.min(work),
        work,
        reserve,
        remaining,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_health_shares_one_cutoff_with_cleanup_and_leaves_the_save_window() {
        let job = coordinator_window(540., 90., 1080., 360., 270.).unwrap();
        let limit = job.work.min(job.shared - 90.);
        let plan = |now| PoolHealthWindow::plan(now, limit);
        assert_eq!(limit, 360.);
        let first = plan(100.).unwrap();
        assert_eq!(first.deadline, 160.);
        assert_eq!(first.call_seconds, 15.);
        let last = plan(353.).unwrap();
        assert_eq!(last.deadline, limit);
        assert_eq!(last.call_seconds, 7.);
        assert!(plan(359.5).is_some());
        for late in [359.51, 360., 460., f64::NAN] {
            assert!(plan(late).is_none());
        }
    }

    #[test]
    fn configured_health_call_cap_is_positive_and_cannot_extend_a_unit() {
        use crate::{Value, object};
        let cap = |v| PoolHealthWindow::call_cap(&object([("health_call_seconds", v)]));
        assert_eq!(PoolHealthWindow::call_cap(&object([])).unwrap(), 15);
        assert_eq!(cap(7.into()).unwrap(), 7);
        for value in [
            Value::Null,
            true.into(),
            "4".into(),
            0.into(),
            (-1).into(),
            outreach_canon::float(1.5).unwrap(),
        ] {
            assert!(cap(value).is_err());
        }
        let window = PoolHealthWindow::with_call_cap(10., 90., 120).unwrap();
        assert_eq!(window.timeout(10.), 60.);
        assert_eq!(window.timeout(69.), 1.);
    }

    #[test]
    fn save_window_is_anchored_to_job_start_and_never_extends_shared_time() {
        let window =
            |elapsed, longest| coordinator_window(540., elapsed, 1080., 360., longest).unwrap();
        assert_eq!(
            window(90., 150.),
            Window {
                shared: 540.,
                work: 630.,
                reserve: 360.,
                remaining: 990.
            }
        );
        assert_eq!(
            window(90., 270.),
            Window {
                shared: 450.,
                work: 450.,
                reserve: 540.,
                remaining: 990.
            }
        );
        assert_eq!(window(-1., 0.).remaining, 1080.);
        assert_eq!(window(720., 0.).work, 0.);
        assert_eq!(window(1200., 0.).remaining, 0.);
        assert_eq!(window(0., 600.).reserve, 1200.);
        assert_eq!(window(0., 600.).work, 0.);
        assert!(coordinator_window(540., 0., 0., 360., 0.).is_err());
        for invalid in [-1., f64::NAN, f64::INFINITY] {
            assert!(coordinator_window(540., 0., 1080., invalid, 0.).is_err());
            assert!(coordinator_window(540., 0., 1080., 360., invalid).is_err());
        }
    }

    #[test]
    fn charge_only_excess_preparation_and_never_borrow_time() {
        for (elapsed, seconds) in [
            (-1., 540.),
            (90., 540.),
            (90.5, 539.5),
            (150. + 86. + 60., 334.),
            (150. + 300. + 60., 120.),
            (630., 0.),
            (700., 0.),
        ] {
            assert_eq!(coordinator_seconds(540., elapsed).unwrap(), seconds);
        }
        assert_eq!(coordinator_seconds(120., 100.).unwrap(), 110.);
        assert!(coordinator_seconds(-1., 100.).is_err());
        assert!(coordinator_seconds(540., f64::NAN).is_err());
    }
}
