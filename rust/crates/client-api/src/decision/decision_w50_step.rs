//! What a failure of the decision record lets a caller conclude.
//! Mounted by `verification/verus/w50_a16_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Failure {
    Reservation,
    MissingEvidence,
    InconsistentHistory,
    ExpiredKey,
    UnverifiableRetry,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn forgotten(failure: Failure) -> bool {
    failure is ExpiredKey || failure is UnverifiableRetry
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forgotten(failure) ==> out == unknown,
    failure is Reservation ==> out == overloaded,
    failure is MissingEvidence || failure is InconsistentHistory ==> out == unavailable,
))]
pub(super) fn report<T>(failure: Failure, unknown: T, overloaded: T, unavailable: T) -> T {
    match failure {
        Failure::Reservation => overloaded,
        Failure::MissingEvidence | Failure::InconsistentHistory => unavailable,
        Failure::ExpiredKey | Failure::UnverifiableRetry => unknown,
    }
}

/// Expiry can be named publicly. Every other record failure discloses only its class.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> (failure is ExpiredKey),
    failure is UnverifiableRetry ==> out == Some(unknown),
    failure is Reservation ==> out == Some(overloaded),
    failure is MissingEvidence || failure is InconsistentHistory ==> out == Some(unavailable),
))]
pub(super) fn disclosed_class<T>(failure: Failure, unknown: T, overloaded: T, unavailable: T) -> Option<T> {
    match failure {
        Failure::ExpiredKey => None,
        Failure::UnverifiableRetry | Failure::Reservation | Failure::MissingEvidence | Failure::InconsistentHistory =>
            Some(report(failure, unknown, overloaded, unavailable)),
    }
}
