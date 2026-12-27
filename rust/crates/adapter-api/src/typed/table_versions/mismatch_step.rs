//! Required evidence and actual changes in a refusal of moved versions.

use rtdb_domain::table_versions::VersionChange;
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

/// The value layer reconstructs the changed entries. No checked observation may be missing,
/// and at least one version must have moved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(ChangeProblem::Incomplete) <==> changes is None,
        changes matches Some(change) ==> (
            out == if change.catalog || change.erasure || change.tables@.len() > 0 {
                Ok(change)
            } else {
                Err(ChangeProblem::Unchanged)
            }
        ),
))]
pub(super) fn changed(changes: Option<VersionChange>) -> Result<VersionChange, ChangeProblem> {
    match changes {
        None => Err(ChangeProblem::Incomplete),
        Some(change) => {
            if change.is_empty() { Err(ChangeProblem::Unchanged) } else { Ok(change) }
        }
    }
}

/// A claim names the same two flags and the same changed tables in request order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        decoded.catalog == claimed.catalog && decoded.erasure == claimed.erasure
        && decoded.tables@ == claimed.tables@
    ),
))]
#[allow(clippy::indexing_slicing, reason = "The loop invariant bounds both equal-length lists.")]
pub(super) fn same_claim(decoded: &VersionChange, claimed: &VersionChange) -> bool {
    if decoded.catalog != claimed.catalog || decoded.erasure != claimed.erasure {
        return false;
    }
    let left = decoded.tables.as_slice();
    let right = claimed.tables.as_slice();
    if left.len() != right.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(), left@.len() == right@.len(),
            left@ == decoded.tables@, right@ == claimed.tables@,
            decoded.catalog == claimed.catalog, decoded.erasure == claimed.erasure,
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}
