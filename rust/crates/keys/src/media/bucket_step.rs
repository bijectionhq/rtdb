//! What a drifted key service still guarantees.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the service says that its replica is in step. `ceiling` is what its media guarantee while they show no drift.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (ceiling && !drifted)))]
pub(crate) fn is_in_step(drifted: bool, ceiling: bool) -> bool {
    ceiling && !drifted
}

/// Why the settings of the media do not admit a change of a key.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Unfit<E> {
    /// The recovery region did not answer, which says nothing of its settings.
    Unanswered(E),
    /// A drift, or a refusal that a retry does not end.
    Refused(E),
}

/// Only an answer supplies evidence. An unanswered recovery read permits opening
/// without evidence, but a definite refusal must reach the caller unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        assessment matches Ok(stated) ==> out == Ok(Some(stated)),
        assessment matches Err(Unfit::Unanswered(_)) ==> out == Ok(None),
        assessment matches Err(Unfit::Refused(error)) ==> out == Err(error),
))]
pub(crate) fn opening_evidence<T, E>(assessment: Result<T, Unfit<E>>) -> Result<Option<T>, E> {
    match assessment {
        Ok(stated) => Ok(Some(stated)),
        Err(Unfit::Unanswered(_)) => Ok(None),
        Err(Unfit::Refused(error)) => Err(error),
    }
}

#[cfg(test)]
#[test]
fn an_unstated_answer_is_cached_but_an_unanswered_read_is_retried() {
    type Assessment = Result<Option<u8>, Unfit<u8>>;
    assert_eq!(opening_evidence(Assessment::Ok(Some(7))), Ok(Some(Some(7))));
    assert_eq!(opening_evidence(Assessment::Ok(None)), Ok(Some(None)));
    assert_eq!(opening_evidence(Assessment::Err(Unfit::Unanswered(3))), Ok(None));
    assert_eq!(opening_evidence(Assessment::Err(Unfit::Refused(5))), Err(5));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if permanent { Unfit::Refused(error) } else { Unfit::Unanswered(error) },
))]
pub(crate) fn recovery_failure<E>(permanent: bool, error: E) -> Unfit<E> {
    if permanent { Unfit::Refused(error) } else { Unfit::Unanswered(error) }
}
