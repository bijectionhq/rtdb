//! Decisions made while the caller owns the database turn.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: parked_step
pub(crate) enum Seat {
    Serving,
    Wake,
    Ended,
}

pub(crate) enum Wake<P> {
    Writing,
    Redirect,
    Elsewhere(P),
    Gone,
    Unexpected,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal<P> {
    NotHeld(Option<P>),
    Ended,
    NoWriter,
}

pub(crate) enum Reason {
    NotHeld,
    Standing,
    WakeAnswer,
}

pub(crate) enum Park<E> {
    Sealed,
    Quarantined,
    Failed(E),
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Failure<E> {
    Act(E),
    Park(E),
    Quarantined,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: parked_step = RTDB.Cell.Standing.writerSeat
pub(crate) open spec fn seat_priority(held: bool, ended: bool) -> Seat {
    if held { Seat::Serving } else if ended { Seat::Ended } else { Seat::Wake }
}

// lean-link: parked_step = RTDB.Cell.Standing.releaseAfterPark
pub(crate) open spec fn should_release(unserved_on_failure: Option<bool>) -> bool {
    unserved_on_failure == Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held is Some))]
pub(crate) fn needs_hygiene<S>(held: Option<S>) -> bool {
    held.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seat_priority(false, ended)))]
pub(crate) fn unseated(ended: bool) -> Seat {
    if ended { Seat::Ended } else { Seat::Wake }
}

/// Hygiene can remove the writer that was present at entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seat_priority(held is Some, ended)))]
pub(crate) fn seat_after_hygiene<S>(held: Option<S>, ended: bool) -> Seat {
    match held {
        Some(_) => Seat::Serving,
        None => unseated(ended),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match answer {
    Wake::Writing => Ok(()),
    Wake::Redirect => Err(Refusal::NotHeld(None)),
    Wake::Elsewhere(pool) => Err(Refusal::NotHeld(Some(pool))),
    Wake::Gone => Err(Refusal::Ended),
    Wake::Unexpected => Err(Refusal::NoWriter),
}))]
pub(crate) fn wake_result<P>(answer: Wake<P>) -> Result<(), Refusal<P>> {
    match answer {
        Wake::Writing => Ok(()),
        Wake::Redirect => Err(Refusal::NotHeld(None)),
        Wake::Elsewhere(pool) => Err(Refusal::NotHeld(Some(pool))),
        Wake::Gone => Err(Refusal::Ended),
        Wake::Unexpected => Err(Refusal::NoWriter),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotHeld <==> (*refusal) is NotHeld,
    out is Standing <==> (*refusal) is Ended,
    out is WakeAnswer <==> (*refusal) is NoWriter,
))]
pub(crate) fn reason<P>(refusal: &Refusal<P>) -> Reason {
    match refusal {
        Refusal::NotHeld(_) => Reason::NotHeld,
        Refusal::Ended => Reason::Standing,
        Refusal::NoWriter => Reason::WakeAnswer,
    }
}

/// The caller checks for a stranded seat only on a failed park.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == should_release(unserved_on_failure)))]
pub(crate) fn release_after_park(unserved_on_failure: Option<bool>) -> bool {
    matches!(unserved_on_failure, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match sealed {
    Ok(true) => Park::Sealed,
    Ok(false) => Park::Quarantined,
    Err(error) => Park::Failed(error),
}))]
pub(crate) fn park_result<E>(sealed: Result<bool, E>) -> Park<E> {
    match sealed {
        Ok(true) => Park::Sealed,
        Ok(false) => Park::Quarantined,
        Err(error) => Park::Failed(error),
    }
}

/// A failed act retains its own error even when parking fails.
/// After a successful act, a failed park cannot imply that the act was never used.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match acted {
    Err(error) => Err(Failure::Act(error)),
    Ok(value) => match parked {
        Park::Sealed => Ok(value),
        Park::Quarantined => Err(Failure::Quarantined),
        Park::Failed(error) => Err(Failure::Park(error)),
    },
}))]
pub(crate) fn finish<T, E>(acted: Result<T, E>, parked: Park<E>) -> Result<T, Failure<E>> {
    match (acted, parked) {
        (Err(error), _) => Err(Failure::Act(error)),
        (Ok(value), Park::Sealed) => Ok(value),
        (Ok(_), Park::Failed(error)) => Err(Failure::Park(error)),
        (Ok(_), Park::Quarantined) => Err(Failure::Quarantined),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_seat_read_after_hygiene_decides_the_act() {
        assert!(needs_hygiene(Some(())));
        assert_eq!(seat_after_hygiene(None::<()>, true), Seat::Ended);
        assert_eq!(seat_after_hygiene(None::<()>, false), Seat::Wake);
        assert_eq!(seat_after_hygiene(Some(()), true), Seat::Serving);
        assert_eq!(wake_result(Wake::Elsewhere(7)), Err(Refusal::NotHeld(Some(7))));
        assert_eq!(wake_result(Wake::<u8>::Writing), Ok(()));
    }

    #[test]
    fn failed_parking_keeps_the_act_error_or_reports_uncertain_prior_use() {
        assert!(!release_after_park(None));
        assert!(!release_after_park(Some(false)));
        assert!(release_after_park(Some(true)));
        assert_eq!(finish(Err::<u8, _>(1), park_result(Err(2))), Err(Failure::Act(1)));
        assert_eq!(finish(Ok(5), park_result(Err(2))), Err(Failure::Park(2)));
        assert_eq!(finish(Ok(5), park_result(Ok::<_, u8>(false))), Err(Failure::Quarantined));
        assert_eq!(finish(Ok(5), park_result(Ok::<_, u8>(true))), Ok(5));
    }
}
