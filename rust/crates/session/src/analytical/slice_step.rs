//! The slices of the identities that the parts of one answer read.
//!
//! `verification/verus/id_slices` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound}, prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: session_admission = RTDB.Query.ExplicitSession.sliceContains
pub(crate) open spec fn contains_id_spec(start: u128, stop: u128, id: u128) -> bool {
    start <= id && id <= stop
}

// lean-link: session_admission = RTDB.Query.ExplicitSession.readerIndex
pub(crate) open spec fn has_slice_spec(index: u32, count: u32) -> bool {
    count > index
}

pub(crate) open spec fn holds(slice: (u128, u128), id: u128) -> bool {
    contains_id_spec(slice.0, slice.1, id)
}

}

/// The same inclusive membership used in the proof of exactly one reader per identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == holds(slice, id),
    out == contains_id_spec(slice.0, slice.1, id),
))]
pub(super) fn contains_id(slice: (u128, u128), id: u128) -> bool {
    slice.0 <= id && id <= slice.1
}

/// A range is inhabited precisely when it contains its first identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> start <= end,
    out <==> holds((start, end), start),
))]
pub(super) fn inhabited(start: u128, end: u128) -> bool {
    start <= end
}

/// A partition exists exactly when it has a first slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == has_slice_spec(index, count),
    out <==> 0 < count && index < count,
))]
pub(super) fn has_slice(index: u32, count: u32) -> bool {
    index < count
}

/// The last identity of the slice from `start` where `left` slices share what is left from there. The widths differ by one
/// at most, and every later slice keeps an identity of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        0 < left,
        left - 1 <= u128::MAX - start,
    ensures
        start <= out,
        left == 1 ==> out == u128::MAX,
        1 < left ==> left - 1 <= u128::MAX - out,
))]
fn slice_end(start: u128, left: u32) -> u128 {
    let room = u128::MAX - start;
    let more = room / (left as u128);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (r, l, w) = (room as int, left as int, more as int);
        lemma_fundamental_div_mod(r, l);
        lemma_mod_pos_bound(r, l);
        assert(w == r / l);
        assert(w <= l * w) by (nonlinear_arith) requires 1 <= l, 0 <= w;
        if l == 1 {
            assert(l * w == w) by (nonlinear_arith) requires l == 1;
        } else if 1 <= w {
            assert(l - 1 <= l * w - w) by (nonlinear_arith) requires 1 < l, 1 <= w;
        }
    }
    start + more
}

/// `count` slices of all identities, in order: the first begins at the lowest, each other right after the one before it, and
/// the last ends at the highest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < count,
    ensures
        out@.len() == count,
        out@[0].0 == 0,
        out@[count - 1].1 == u128::MAX,
        forall|i: int| 0 <= i < count ==> (#[trigger] out@[i]).0 <= out@[i].1,
        forall|i: int, next: int| 0 <= i && next == i + 1 && next < count ==> (#[trigger] out@[i]).1 + 1 == (#[trigger] out@[next]).0,
))]
pub(super) fn id_slices(count: u32) -> Vec<(u128, u128)> {
    let mut slices: Vec<(u128, u128)> = Vec::with_capacity(count as usize);
    let (mut start, mut left): (u128, u32) = (0, count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= count,
            slices@.len() == count - left,
            0 < left ==> left - 1 <= u128::MAX - start,
            left == count ==> start == 0,
            left < count ==> slices@[0].0 == 0,
            0 < left < count ==> slices@[count - left - 1].1 + 1 == start,
            left == 0 && 0 < count ==> slices@[count - 1].1 == u128::MAX,
            forall|i: int| 0 <= i < slices@.len() ==> (#[trigger] slices@[i]).0 <= slices@[i].1,
            forall|i: int, next: int| 0 <= i && next == i + 1 && next < slices@.len()
                ==> (#[trigger] slices@[i]).1 + 1 == (#[trigger] slices@[next]).0,
        decreases left,
    ))]
    while left > 0 {
        let end = slice_end(start, left);
        slices.push((start, end));
        if left > 1 { start = end + 1; }
        left -= 1;
    }
    slices
}
