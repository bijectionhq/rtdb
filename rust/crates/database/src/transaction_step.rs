//! What keeps a request at its own node, and which anchor it takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a node does with a request that it is to forward.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Forward {
    /// Its decision would tell a restricted reader about rows, and the peer encoding carries no visibility.
    Restricted,
    /// Its client's anchor has no place yet, and the peer encoding carries only the place.
    Unplaced,
    Encoded,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: write_admission = RTDB.Transaction.Submission.requiresAdmission
pub open spec fn needs_admission(namespaced: bool, supplied: bool) -> bool {
    namespaced || supplied
}

// lean-link: write_admission = RTDB.Transaction.Submission.hiddenDecision
pub open spec fn hidden_decision(unrestricted: Option<bool>, reads_rows: bool) -> bool {
    match unrestricted {
        Some(all_rows) => !all_rows && reads_rows,
        None => false,
    }
}

/// Whether a visibility hides rows. A request without one was admitted to all of them.
pub(crate) open spec fn restricts(unrestricted: Option<bool>) -> bool { unrestricted == Some(false) }

}

/// Whether a request is admitted under a visibility that may hide rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> restricts(unrestricted)))]
pub(crate) fn is_restricted(unrestricted: Option<bool>) -> bool {
    match unrestricted {
        Some(unrestricted) => !unrestricted,
        None => false,
    }
}

/// Whether the decision of a request depends on rows that its caller may not see.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (restricts(unrestricted) && reads_rows),
    out == hidden_decision(unrestricted, reads_rows),
))]
pub(crate) fn decides_restricted(unrestricted: Option<bool>, reads_rows: bool) -> bool {
    is_restricted(unrestricted) && reads_rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Restricted <==> restricted,
    out is Unplaced <==> !restricted && unplaced,
    out is Encoded <==> !restricted && !unplaced,
))]
pub(crate) fn forward(restricted: bool, unplaced: bool) -> Forward {
    if restricted {
        Forward::Restricted
    } else if unplaced {
        Forward::Unplaced
    } else {
        Forward::Encoded
    }
}

/// The place of the anchor that the client named, or else the one that the request holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    named matches Some(place) ==> out == place,
    named is None ==> out == held,
))]
pub(crate) fn anchor_place<P>(named: Option<P>, held: P) -> P {
    match named {
        Some(place) => place,
        None => held,
    }
}

/// Whether a resolved write changes nothing, by how many catalog and row effects it has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> catalog + rows == 0))]
pub(crate) fn changes_nothing(catalog: usize, rows: usize) -> bool {
    catalog == 0 && rows == 0
}

/// A plain submission has neither a receipt namespace nor an admitted visibility.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> needs_admission(namespace is Some, supplied is Some),
    out matches Some((key, visibility)) ==> key == namespace
        && (supplied matches Some(explicit) ==> visibility == explicit)
        && (supplied is None ==> visibility == unrestricted),
))]
pub(crate) fn local_admission<N, V>(
    namespace: Option<N>, supplied: Option<V>, unrestricted: V,
) -> Option<(Option<N>, V)> {
    match (namespace, supplied) {
        (key, Some(visibility)) => Some((key, visibility)),
        (Some(key), None) => Some((Some(key), unrestricted)),
        (None, None) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_request_without_namespace_or_visibility_uses_the_plain_writer() {
        let dispatch = |namespace: Option<u8>, supplied: Option<u8>| local_admission(namespace, supplied, 0);
        assert_eq!(dispatch(None, None), None);
        assert_eq!(dispatch(Some(3), None), Some((Some(3), 0)));
        assert_eq!(dispatch(None, Some(9)), Some((None, 9)));
        assert_eq!(dispatch(Some(3), Some(9)), Some((Some(3), 9)));
    }
}

/// A count guard on the resulting rows must run after the branch effects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    after_effects ==> out == after,
    !after_effects ==> out == before,
))]
pub(super) fn count_phase<T>(after_effects: bool, before: T, after: T) -> T {
    if after_effects { after } else { before }
}

/// The payload-free policy alternatives are disjoint wire variants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        policy.0 || policy.1 || policy.2,
        !(policy.0 && policy.1),
        !(policy.0 && policy.2),
        !(policy.1 && policy.2),
    ensures
        policy.0 ==> out == drop_table,
        policy.1 ==> out == restrict,
        policy.2 ==> out == erasable,
))]
pub(super) fn unit_policy<T>(policy: (bool, bool, bool), drop_table: T, restrict: T, erasable: T) -> T {
    let (dropping, single_scope, _) = policy;
    if dropping { drop_table } else if single_scope { restrict } else { erasable }
}
