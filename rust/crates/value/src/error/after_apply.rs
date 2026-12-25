//! The failure of work that follows an applied write.
//!
//! The write stands, whatever fails after it, so its caller may never hear that it was not applied. A function that runs
//! behind an applied write answers [`AfterApply`]: `?` turns each failure into a [`MayStand`], which marks the outcome of the
//! key as unknown, and a plain [`Anomaly`] cannot leave the function.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Anomaly;

/// What work behind an applied write answers.
pub type AfterApply<T> = Result<T, MayStand>;

/// A failure that says that the write may stand. It is made only of an [`Anomaly`], which it marks.
#[derive(Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub struct MayStand(Anomaly);

#[cfg(verus_keep_ghost)]
verus! {

impl MayStand {
    /// What the caller hears.
    pub closed spec fn told(self) -> Anomaly { self.0 }

    #[verifier::type_invariant]
    closed spec fn is_open(self) -> bool { self.0.leaves_open() }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl MayStand {
    /// `failed` behind the write. It keeps its reason, whatever its kind says of its own attempt.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.told().leaves_open(), out.told().kind == failed.kind, out.told().code == failed.code,
        out.told().message == failed.message,
    ))]
    pub fn behind(failed: Anomaly) -> Self { Self(failed.with_prior_use_unknown()) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.told(), out.leaves_open()))]
    pub fn into_anomaly(self) -> Anomaly {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        self.0
    }
}

impl From<Anomaly> for MayStand {
    fn from(failed: Anomaly) -> Self { Self::behind(failed) }
}

impl From<MayStand> for Anomaly {
    fn from(failed: MayStand) -> Self { failed.into_anomaly() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::error::{BusyKind, ConflictKind, Kind, OutcomeEffect, Result};

    /// (Unrun.)
    #[test]
    fn a_failure_behind_an_applied_write_never_says_that_it_was_not_applied() {
        for kind in [Kind::Busy(BusyKind::Busy), Kind::Busy(BusyKind::ResourceExhausted), Kind::Conflict(ConflictKind::Conflict)] {
            let refused = || Anomaly::from_code(kind.code(), "The store refused for its own reasons");
            assert_eq!(refused().effect(), OutcomeEffect::NotApplied);
            let behind = || -> AfterApply<()> { Ok(Err::<(), _>(refused())?) };
            let told = || -> Result<()> { Ok(behind()?) };
            let failed = told().unwrap_err();
            assert_eq!(failed.code, refused().code);
            assert_eq!(failed.effect(), OutcomeEffect::MayHaveApplied);
        }
    }
}
