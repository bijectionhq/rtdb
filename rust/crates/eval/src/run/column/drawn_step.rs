//! Page sizing, scalar storage and row routing for cached volatile expressions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn uniform(places: Seq<(usize, usize)>, piece: usize) -> bool {
    forall|i: int| 0 <= i < places.len() ==> (#[trigger] places[i]).0 == piece
}

pub open spec fn scalar(rows: usize) -> Option<usize> {
    if rows != 1 { None } else { Some(0) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match batch { Some(n) => n, None => 1usize }),
))]
pub(crate) fn page_rows(batch: Option<usize>) -> usize {
    match batch { Some(n) => n, None => 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if held { None } else { Some(rows) }),
))]
pub(crate) fn reserve_places(held: bool, rows: usize) -> Option<usize> {
    if held { None } else { Some(rows) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scalar(rows),
))]
pub(crate) fn scalar_position(rows: usize) -> Option<usize> {
    if rows == 1 { Some(0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if index < slots { Some(index) } else { None }),
))]
pub(crate) fn draw_slot(index: usize, slots: usize) -> Option<usize> {
    if index < slots { Some(index) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if row < places@.len() { Some(places@[row as int]) } else { None }),
))]
pub(crate) fn place_at(places: &[(usize, usize)], row: usize) -> Option<(usize, usize)> {
    if row < places.len() { Some(places[row]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> uniform(places@, piece),
))]
pub(crate) fn all_from(places: &[(usize, usize)], piece: usize) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= places@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] places@[i]).0 == piece,
        decreases places@.len() - at,
    ))]
    while at < places.len() {
        if places[at].0 != piece {
            #[cfg(verus_keep_ghost)]
            proof! { assert(places@[at as int].0 != piece); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if places@.len() > 0 && uniform(places@, places@[0].0) {
        Some(places@[0].0)
    } else { None }),
))]
pub(crate) fn single_piece(places: &[(usize, usize)]) -> Option<usize> {
    match place_at(places, 0) {
        Some((piece, _)) => if all_from(places, piece) { Some(piece) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@.len() == places@.len(),
        forall|i: int| 0 <= i < places@.len() ==> (#[trigger] out@[i]) == places@[i].1,
))]
pub(crate) fn positions(places: &[(usize, usize)]) -> Vec<usize> {
    let mut picks = Vec::with_capacity(places.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= places@.len(),
            picks@.len() == at,
            forall|i: int| 0 <= i < at ==> (#[trigger] picks@[i]) == places@[i].1,
        decreases places@.len() - at,
    ))]
    while at < places.len() {
        picks.push(places[at].1);
        at += 1;
    }
    picks
}
