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
