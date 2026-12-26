//! Required evidence and actual changes in a structural epoch refusal.

use rtdb_value::epochs::EpochChange;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum InputProblem {
    MissingExpectation,
    MissingObservation,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(expected), Some(observed), cut, Some(truncated)),
))]
pub(super) fn write_mismatch<E, O, C>(
    expected: E, observed: O, cut: Option<C>, truncated: bool,
) -> (Option<E>, Option<O>, Option<C>, Option<bool>) {
    (Some(expected), Some(observed), cut, Some(truncated))
}

/// Validate expectation presence before observation presence, after decoding the optional expectation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(InputProblem::MissingExpectation) <==> expected is None,
        out == Err(InputProblem::MissingObservation) <==> (expected is Some && observed is None),
        out is Ok <==> (expected is Some && observed is Some),
        out matches Ok(pair) ==> (expected == Some(pair.0) && observed == Some(pair.1)),
))]
pub(super) fn read_inputs<E, O>(expected: Option<E>, observed: Option<O>) -> Result<(E, O), InputProblem> {
    match (expected, observed) {
        (None, _) => Err(InputProblem::MissingExpectation),
        (Some(_), None) => Err(InputProblem::MissingObservation),
        (Some(wanted), Some(seen)) => Ok((wanted, seen)),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ChangeProblem {
    Incomplete,
    Unchanged,
}

/// The value layer reconstructs changed coordinates. No checked observation may be missing,
/// and at least one intrinsic epoch or named domain must have moved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(ChangeProblem::Incomplete) <==> changes is None,
        changes matches Some(change) ==> (
            out == if change.catalog || change.erasure || change.domains@.len() > 0 {
                Ok(change)
            } else {
                Err(ChangeProblem::Unchanged)
            }
        ),
))]
pub(super) fn changed(changes: Option<EpochChange>) -> Result<EpochChange, ChangeProblem> {
    match changes {
        None => Err(ChangeProblem::Incomplete),
        Some(change) => {
            if change.is_empty() { Err(ChangeProblem::Unchanged) } else { Ok(change) }
        }
    }
}
