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

/// A held genesis substitutes for the wire genesis only for its entire segment identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if named@ == id@ { Some(held) } else { None },
))]
pub(crate) fn held_segment<T>(held: T, id: [u8; 16], named: &[u8]) -> Option<T> {
    let same = named == id.as_slice();
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(named@ =~= id@); } }
    if same { Some(held) } else { None }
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

/// The request, the decoded cut and the incarnation all belong to this verifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (request && cut && incarnation),
))]
pub(crate) fn generation_scope(request: bool, cut: bool, incarnation: bool) -> bool {
    cut && request && incarnation
}

/// A request without an explicit position still needs an incarnation live at that cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((asked is None || asked == Some(position)) && marker <= position),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.generationCut
pub(crate) fn generation_cut(asked: Option<u64>, position: u64, marker: u64) -> bool {
    match asked {
        Some(at) => at == position && marker <= position,
        None => marker <= position,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match generation {
        None => true,
        Some(version) => version <= position,
    }),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.visibleGeneration
pub(crate) fn generation_visible(generation: Option<u64>, position: u64) -> bool {
    match generation {
        None => true,
        Some(value) => value <= position,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position == 0))]
pub(crate) fn genesis_at(position: u64) -> bool {
    position == 0
}
