//! Cooperative coordinator allowance. The host samples both clocks once at tick start.

/// Normal setup includes data preparation (observed 36–61 s) and runner setup.
/// A cold build or a slow checkout consumes shared tick time, never an in-flight unit.
pub fn coordinator_seconds(budget: f64, preparation: f64) -> outreach_canon::Result<f64> {
    crate::validation::require(
        budget.is_finite() && budget >= 0. && preparation.is_finite(),
        "Invalid coordinator timing",
    )?;
    Ok((budget - (preparation - 90.).max(0.)).max(0.))
}

#[cfg(test)]
mod tests {
    use super::*;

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
