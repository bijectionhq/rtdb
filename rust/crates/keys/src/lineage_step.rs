//! Erase scope, placed row identity and statistics framing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Both slice contracts require the full sixteen-byte IID.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: lineage_scope = RTDB.Erase.Scope.placePossible
pub open spec fn reaches(recorded: Option<bool>) -> bool {
    recorded != Some(false)
}

// lean-link: lineage_scope = RTDB.Erase.Scope.rowNamed
pub open spec fn row_reached_spec(found: Option<bool>) -> bool {
    found == Some(true)
}

// lean-link: lineage_scope = RTDB.Erase.Scope.rowMatches
pub open spec fn row(home: bool, placed: bool) -> bool {
    home || placed
}

pub open spec fn placed_at(i: int) -> int {
    i + 4
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reaches(recorded),
))]
pub(crate) fn place_reached(recorded: Option<bool>) -> bool {
    match recorded { Some(found) => found, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> row_reached_spec(found),
))]
pub(crate) fn row_reached(found: Option<bool>) -> bool {
    match found { Some(hit) => hit, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tables == 0),
))]
pub(crate) fn no_rows(tables: usize) -> bool {
    tables == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (comparison == Some(true)),
))]
pub(crate) fn same_lineage(comparison: Option<bool>) -> bool {
    match comparison { Some(same) => same, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> row(home, placed),
))]
pub(crate) fn matches_row(home: bool, placed: bool) -> bool {
    placed || home
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires iid@.len() == 16,
    ensures out@ == iid@.subrange(placed_at(0), placed_at(12)),
))]
pub(crate) fn placed_digest(iid: &[u8]) -> &[u8] {
    &iid[4..]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires iid@.len() == 16,
    ensures out@ == iid@.subrange(0, 12),
))]
pub(crate) fn home_digest(iid: &[u8]) -> &[u8] {
    &iid[..12]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes,
))]
pub(crate) fn place_length(bytes: usize) -> u64 {
    bytes as u64
}
