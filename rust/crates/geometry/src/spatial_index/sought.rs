//! Which keys a query seeks, so that no row that its exact test accepts is left out.
//!
//! A position is keyed under the class of its accuracy, and a query seeks each class as far as the least accurate position in
//! it can lie, from the cover of the query grown by that class's reach. `verification/verus/spatial_candidates` mounts this
//! file.

#![allow(unexpected_cfgs)]

use crate::{cells::CellId, float::at_most, predicates::valid_measure, spatial_key::{CELL_LEVELS, KeyRange, append_cover_ranges, descendants, empty_key, key}};

#[cfg(verus_keep_ghost)]
use crate::{float::ieee, predicates::valid_measure_spec, cells::{all_cells, cell, covered, is_leaf, over}, spatial_key::{common_cells_meet, extends, meets, place, sought, still_sought}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The cover used for a class: `exact` when its reach does not exceed `exact_reach`, and its own wider cover otherwise.
pub open spec fn cover_for(exact: Seq<CellId>, reach: f64, exact_reach: f64, wider: Option<Vec<CellId>>) -> Seq<CellId> {
    if reach.ieee_le(exact_reach) {
        exact
    } else {
        match wider {
            Some(cover) => cover@,
            None => Seq::empty(),
        }
    }
}

/// The exact cover and each wider cover respect the per-query cell budget.
pub open spec fn bounded_covers(exact: Seq<CellId>, wider: Seq<Option<Vec<CellId>>>) -> bool {
    &&& exact.len() <= MAX_QUERY_CELLS
    &&& forall|i: int| 0 <= i < wider.len() ==> match #[trigger] wider[i] {
        Some(cover) => cover@.len() <= MAX_QUERY_CELLS,
        None => true,
    }
}

/// Every leaf under `cover` is sought in `class`.
pub open spec fn class_sought(ranges: Seq<KeyRange>, class: u8, cover: Seq<CellId>) -> bool {
    forall|leaf: u64| is_leaf(leaf) && #[trigger] covered(cover, leaf) ==> sought(ranges, place(class, leaf))
}

proof fn class_stays_sought(before: Seq<KeyRange>, after: Seq<KeyRange>, class: u8, cover: Seq<CellId>)
    requires extends(before, after), class_sought(before, class, cover),
    ensures class_sought(after, class, cover),
{
    assert forall|leaf: u64| is_leaf(leaf) && #[trigger] covered(cover, leaf) implies sought(after, place(class, leaf)) by {
        still_sought(before, after, place(class, leaf));
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MAX_SHAPE_CELLS: usize = 32;
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MAX_QUERY_CELLS: usize = 128;
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub(crate) const SHAPE_CLASS: u8 = 9;

/// One range per point class, including the unknown class, plus a shape range and all its ancestors.
/// Keep the established double capacity and reserve both the unsorted and the joined arrays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires known < 16,
    ensures out.0 == 2 * 128 * (known + 1 + 28), out.1 == 2 * out.0 * 16,
))]
pub(crate) fn query_reservation(known: usize) -> (usize, usize) {
    let room = 2 * MAX_QUERY_CELLS * (known + 1 + CELL_LEVELS as usize + 1);
    (room, 2 * room * 16)
}

/// Only an empty shape is indexed without preparing a cover.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == empty,
        out matches Some(keys) ==> keys@.len() == 1 && keys@[0] == place(10, 0),
))]
pub(crate) fn empty_shape_keys(empty: bool) -> Option<Vec<i64>> {
    if !empty { return None; }
    let mut keys = Vec::with_capacity(1);
    keys.push(empty_key());
    Some(keys)
}

/// Reserve the cloned shape and one signed 64-bit key for each possible cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if retained + 32 * 8 > usize::MAX { usize::MAX as int } else { retained + 32 * 8 },
))]
pub(crate) fn shape_bytes(retained: usize) -> usize {
    retained.saturating_add(MAX_SHAPE_CELLS * 8)
}

/// A nonempty shape needs a cover. Write every cell in cover order, including repeated cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires all_cells(cover@),
    ensures
        (out is Some) == (cover@.len() > 0),
        out matches Some(keys) ==> {
            &&& keys@.len() == cover@.len()
            &&& forall|i: int| 0 <= i < cover@.len() ==> #[trigger] keys@[i] == place(9, cover@[i].id())
        },
))]
pub(crate) fn stored_keys(cover: &[CellId]) -> Option<Vec<i64>> {
    if cover.is_empty() { return None; }
    let mut keys = Vec::with_capacity(cover.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all_cells(cover@), 0 < cover@.len(), at <= cover@.len(), keys@.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] keys@[i] == place(9, cover@[i].id()),
        decreases cover@.len() - at,
    ))]
    while at < cover.len() {
        keys.push(key(SHAPE_CLASS, cover[at]));
        at += 1;
    }
    Some(keys)
}

/// The class of a known accuracy: the first one whose bound it doesn't exceed, and the last one past every bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), 0 < bounds@.len(),
    ensures
        out < bounds@.len(), accuracy.ieee_le(bounds@[out as int]) || out == bounds@.len() - 1,
        forall|i: int| 0 <= i < out ==> !accuracy.ieee_le(#[trigger] bounds@[i]),
))]
pub(crate) fn class_of(bounds: &[f64], accuracy: f64) -> usize {
    let last = bounds.len() - 1;
    let mut class = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant ieee(), class <= last, last == bounds@.len() - 1, forall|i: int| 0 <= i < class ==> !accuracy.ieee_le(#[trigger] bounds@[i]),
        decreases last - class,
    ))]
    while class < last {
        if at_most(accuracy, bounds[class]) { return class; }
        class += 1;
    }
    last
}

/// A missing accuracy takes the class immediately after the known bounds.
/// The adapter gives both the reading for the ordered search and its binary64 word for admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), 0 < bounds@.len() < 9,
    ensures match reading {
        None => out == Some(bounds@.len() as u8),
        Some((radius, word)) => {
            &&& (out is Some) == valid_measure_spec(word)
            &&& out matches Some(class) ==> {
                &&& class < bounds@.len()
                &&& radius.ieee_le(bounds@[class as int]) || class == bounds@.len() - 1
                &&& forall|i: int| 0 <= i < class ==> !radius.ieee_le(#[trigger] bounds@[i])
            }
        },
    },
))]
pub(super) fn point_class(bounds: &[f64], reading: Option<(f64, u64)>) -> Option<u8> {
    match reading {
        None => Some(bounds.len() as u8),
        Some((radius, word)) => {
            if !valid_measure(word) { return None; }
            Some(class_of(bounds, radius) as u8)
        },
    }
}

/// A class needs its own cover precisely when the exact one cannot supply its reach.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == if reach.ieee_le(exact) { None } else { Some(reach) },
))]
pub(super) fn wider_reach(reach: f64, exact: f64) -> Option<f64> {
    if at_most(reach, exact) { None } else { Some(reach) }
}

/// The keys of a class under each cell of a cover.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires class < 16, all_cells(cover@),
    ensures
        extends(old(ranges)@, final(ranges)@),
        final(ranges)@.len() == old(ranges)@.len() + cover@.len(),
        forall|leaf: u64| #[trigger] covered(cover@, leaf) ==> sought(final(ranges)@, place(class, leaf)),
))]
fn append_below(ranges: &mut Vec<KeyRange>, class: u8, cover: &[CellId]) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            class < 16, at <= cover@.len(), all_cells(cover@), ranges@.len() == old(ranges)@.len() + at,
            extends(old(ranges)@, ranges@),
            forall|i: int, leaf: u64| 0 <= i < at && #[trigger] over(cover@[i].id(), leaf) ==> sought(ranges@, place(class, leaf)),
        decreases cover@.len() - at,
    ))]
    while at < cover.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = ranges@; }
        ranges.push(descendants(class, cover[at]));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, leaf: u64| 0 <= i < at + 1 && #[trigger] over(cover@[i].id(), leaf)
                implies sought(ranges@, place(class, leaf)) by {
                if i < at {
                    still_sought(before, ranges@, place(class, leaf));
                } else {
                    assert(ranges@[before.len() as int].start <= place(class, leaf) <= ranges@[before.len() as int].end);
                }
            }
        }
        at += 1;
    }
}

/// The ranges that a query seeks, in no order. `reaches` has one reach for each class of a known accuracy, for the least
/// accurate position in it; `wider` holds each class's cover whenever its reach exceeds `exact_reach`, and `exact` holds
/// the cover for `exact_reach`. The next class holds the positions without an accuracy, which are sought where `unknown`
/// says so, as far as an exact one. `shapes` is the class of the shapes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        ieee(), all_cells(exact@), reaches@.len() == wider@.len(), reaches@.len() < shapes, shapes < 16,
        forall|c: int| 0 <= c < reaches@.len() ==> match #[trigger] wider@[c] {
            Some(cover) => all_cells(cover@),
            None => reaches@[c].ieee_le(exact_reach),
        },
    ensures
        bounded_covers(exact@, wider@) ==> out@.len() <= 128 * (reaches@.len() + 1 + 28),
        forall|class: int| 0 <= class < reaches@.len() ==>
            #[trigger] class_sought(out@, class as u8, cover_for(exact@, reaches@[class], exact_reach, wider@[class])),
        unknown ==> class_sought(out@, reaches@.len() as u8, exact@),
        forall|leaf: u64, shape: u64| is_leaf(leaf) && cell(shape) && #[trigger] over(shape, leaf)
            && #[trigger] covered(exact@, leaf) ==> sought(out@, place(shapes, shape)),
))]
pub(crate) fn sought_ranges(
    exact: &[CellId], reaches: &[f64], exact_reach: f64, wider: &[Option<Vec<CellId>>], unknown: bool, shapes: u8, room: usize,
) -> Vec<KeyRange> {
    let mut ranges: Vec<KeyRange> = Vec::with_capacity(room);
    let mut class: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            bounded_covers(exact@, wider@) ==> ranges@.len() <= 128 * class,
            class <= reaches@.len(), reaches@.len() == wider@.len(), reaches@.len() < shapes, shapes < 16, all_cells(exact@),
            forall|c: int| 0 <= c < reaches@.len() ==> match #[trigger] wider@[c] {
                Some(cover) => all_cells(cover@),
                None => reaches@[c].ieee_le(exact_reach),
            },
            forall|c: int| 0 <= c < class ==>
                #[trigger] class_sought(ranges@, c as u8, cover_for(exact@, reaches@[c], exact_reach, wider@[c])),
        decreases reaches@.len() - class,
    ))]
    while class < reaches.len() {
        let reach = reaches[class];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = ranges@; }
        if wider_reach(reach, exact_reach).is_none() {
            append_below(&mut ranges, class as u8, exact);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(cover_for(exact@, reach, exact_reach, wider@[class as int]) =~= exact@);
                assert(class_sought(ranges@, class as u8, cover_for(exact@, reaches@[class as int], exact_reach, wider@[class as int])));
            }
        } else {
            match &wider[class] {
                Some(cover) => {
                    append_below(&mut ranges, class as u8, cover.as_slice());
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(bounded_covers(exact@, wider@) ==> cover@.len() <= MAX_QUERY_CELLS);
                        assert(cover_for(exact@, reach, exact_reach, wider@[class as int]) =~= cover@);
                        assert(class_sought(ranges@, class as u8, cover_for(exact@, reaches@[class as int], exact_reach, wider@[class as int])));
                    }
                }
                None => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(false); }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: int| 0 <= c < class + 1 implies
                #[trigger] class_sought(ranges@, c as u8, cover_for(exact@, reaches@[c], exact_reach, wider@[c])) by {
                if c < class {
                    class_stays_sought(before, ranges@, c as u8, cover_for(exact@, reaches@[c], exact_reach, wider@[c]));
                }
            }
        }
        class += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost known = ranges@; }
    if unknown {
        append_below(&mut ranges, class as u8, exact);
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost points = ranges@; }
    append_cover_ranges(&mut ranges, shapes, exact);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|c: int| 0 <= c < reaches@.len() implies
            #[trigger] class_sought(ranges@, c as u8, cover_for(exact@, reaches@[c], exact_reach, wider@[c])) by {
            let cov = cover_for(exact@, reaches@[c], exact_reach, wider@[c]);
            class_stays_sought(known, points, c as u8, cov);
            class_stays_sought(points, ranges@, c as u8, cov);
        }
        if unknown {
            assert forall|leaf: u64| is_leaf(leaf) && #[trigger] covered(exact@, leaf) implies sought(points, place(class as u8, leaf)) by {}
            class_stays_sought(points, ranges@, class as u8, exact@);
        }
        assert forall|leaf: u64, shape: u64| is_leaf(leaf) && cell(shape) && #[trigger] over(shape, leaf)
            && #[trigger] covered(exact@, leaf) implies sought(ranges@, place(shapes, shape)) by {
            let q = choose|q: int| 0 <= q < exact@.len() && over((#[trigger] exact@[q]).id(), leaf);
            common_cells_meet(exact@[q].id(), shape, leaf);
            assert(meets(exact@[q].id(), shape));
        }
    }
    ranges
}
