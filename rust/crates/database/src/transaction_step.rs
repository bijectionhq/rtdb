//! What keeps a request at its own node, and which anchor it takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a node does with a request that it is to forward.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Forward {
    /// Its decision would tell a restricted reader about rows, and the peer encoding carries no visibility.
    Restricted,
    /// Its client's anchor has no place yet, and the peer encoding carries only the place.
    Unplaced,
    Encoded,
}

#[cfg(verus_keep_ghost)]
verus! {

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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (restricts(unrestricted) && reads_rows)))]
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
