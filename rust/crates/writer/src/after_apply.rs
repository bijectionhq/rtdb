//! The failure of work that follows an applied write.
//!
//! The write stands, whatever fails after it, so its caller may never hear that it was not applied. A function that runs
//! behind an applied write answers [`AfterApply`]: `?` turns each failure into a [`MayStand`], which marks the outcome of the
//! key as unknown, and a plain [`Anomaly`] cannot leave the function.

use rtdb_value::error::Anomaly;

/// What work behind an applied write answers.
pub type AfterApply<T> = Result<T, MayStand>;

/// A failure that says that the write may stand. It is made only of an [`Anomaly`], which it marks.
#[derive(Debug)]
pub struct MayStand(Anomaly);

impl From<Anomaly> for MayStand {
    fn from(failed: Anomaly) -> Self { Self(failed.with_prior_use_unknown()) }
}

impl From<MayStand> for Anomaly {
    fn from(failed: MayStand) -> Self { failed.0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{OutcomeEffect, Result};

    #[test]
    fn a_failure_behind_an_applied_write_never_says_that_it_was_not_applied() {
        let refused = || Anomaly::from_code(rtdb_erase_ledger::errors::ERASE_LEDGER_BUDGET, "The ledger has no room");
        assert_eq!(refused().effect(), OutcomeEffect::NotApplied);
        let behind = || -> AfterApply<()> { Ok(Err::<(), _>(refused())?) };
        let told = || -> Result<()> { Ok(behind()?) };
        let failed = told().unwrap_err();
        assert_eq!(failed.code, refused().code);
        assert_eq!(failed.effect(), OutcomeEffect::MayHaveApplied);
    }
}
