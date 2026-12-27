//! Admission of signed tips, erasure receipts and feed positions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tip_shape(sealed: bool, framed: bool) -> Option<bool> {
    if sealed { Some(true) } else if framed { None } else { Some(false) }
}

pub open spec fn for_origin(cell: bool, pool: bool) -> bool {
    cell && pool
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected == claimed),
))]
pub(crate) fn same_database(claimed: u128, expected: u128) -> bool {
    claimed == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && cell),
))]
pub(crate) fn segment_matches(cell: bool, database: bool) -> bool {
    cell && database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tip_shape(sealed, framed),
))]
pub(crate) fn signed_tip(sealed: bool, framed: bool) -> Option<bool> {
    match (sealed, framed) {
        (true, _) => Some(true),
        (false, true) => None,
        (false, false) => Some(false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lines > 0),
))]
pub(crate) fn names_missing(lines: usize) -> bool {
    lines != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erasure && for_origin(cell, pool)),
))]
pub(crate) fn receipt_matches(erasure: bool, cell: bool, pool: bool) -> bool {
    erasure && cell && pool
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position == cut),
))]
pub(crate) fn erased_at(cut: u64, position: u64) -> bool {
    cut == position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reply && request),
))]
pub(crate) fn pin_scope(request: bool, reply: bool) -> bool {
    request && reply
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (registered && for_origin(cell, pool)),
))]
pub(crate) fn feed_matches(registered: bool, cell: bool, pool: bool) -> bool {
    registered && cell && pool
}
