//! What one try to record an equivocation asks of the recorder, beside what the try before it left.
//!
//! `verification/verus/w28_c18_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `E` is the error of a try, and `P` the pause that follows it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Judged<E, P> {
    /// The register holds the evidence and the head its mark.
    Recorded,
    /// The budget ended before an answer. `last` is the error of the try before, if there was one.
    Spent { last: Option<E> },
    /// The try failed inside the budget. `paused` is the pause that stood before it.
    Failed { error: E, paused: Option<P> },
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn error_of<E, P>(before: Option<(E, P)>) -> Option<E> {
    match before { Some(failed) => Some(failed.0), None => None }
}

pub(crate) open spec fn pause_of<E, P>(before: Option<(E, P)>) -> Option<P> {
    match before { Some(failed) => Some(failed.1), None => None }
}

pub(crate) open spec fn judgement<E, P>(answer: Option<Result<(), E>>, before: Option<(E, P)>) -> Judged<E, P> {
    match answer {
        Some(Ok(_)) => Judged::Recorded,
        Some(Err(error)) => Judged::Failed { error, paused: pause_of(before) },
        None => Judged::Spent { last: error_of(before) },
    }
}

}

/// The error of the try before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == error_of(before)))]
pub(crate) fn last_error<E, P>(before: Option<(E, P)>) -> Option<E> {
    match before {
        Some((error, _)) => Some(error),
        None => None,
    }
}

/// The pause that the next one doubles.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pause_of(before)))]
pub(crate) fn last_pause<E, P>(before: Option<(E, P)>) -> Option<P> {
    match before {
        Some((_, pause)) => Some(pause),
        None => None,
    }
}

/// `answer` is `None` where the budget ended first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judgement(answer, before)))]
pub(crate) fn judged<E, P>(answer: Option<Result<(), E>>, before: Option<(E, P)>) -> Judged<E, P> {
    match answer {
        Some(Ok(_)) => Judged::Recorded,
        Some(Err(error)) => Judged::Failed { error, paused: last_pause(before) },
        None => Judged::Spent { last: last_error(before) },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_spent_budget_tells_the_last_error_and_a_failure_its_own() {
        assert!(matches!(judged::<&str, u8>(Some(Ok(())), Some(("old", 1))), Judged::Recorded));
        assert!(matches!(judged::<&str, u8>(None, None), Judged::Spent { last: None }));
        assert!(matches!(judged(None, Some(("old", 1))), Judged::Spent { last: Some("old") }));
        assert!(matches!(judged(Some(Err("new")), Some(("old", 1))), Judged::Failed { error: "new", paused: Some(1) }));
    }
}
