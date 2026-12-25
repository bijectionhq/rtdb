//! Which keys a query seeks, so that no row that its exact test accepts is left out.
//!
//! A position is keyed under the class of its accuracy, and a query seeks each class as far as the least accurate position in
//! it can lie. What a cover holds is the promise of the port [`Covers`]. `verification/verus/spatial_candidates` mounts this
//! file.

#![allow(unexpected_cfgs)]

use crate::{cells::CellId, float::at_most, spatial_key::{KeyRange, append_cover_ranges, descendants}};

#[cfg(verus_keep_ghost)]
use crate::{float::ieee, cells::{all_cells, cell, covered, is_leaf, over}, spatial_key::{common_cells_meet, extends, meets, place, sought, still_sought}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
pub trait Reaching {}
#[cfg(not(verus_keep_ghost))]
impl<T> Reaching for T {}

#[cfg(verus_keep_ghost)]
verus! {

/// The leaves that have a place within a reach of the query's region.
pub trait Reaching {
    spec fn near(&self, reach: f64, leaf: u64) -> bool;
}

/// A longer reach takes in what a shorter one does.
pub open spec fn grows<C: Reaching>(covers: C) -> bool {
    forall|short: f64, long: f64, leaf: u64| #![trigger covers.near(short, leaf), covers.near(long, leaf)]
        short.ieee_le(long) && covers.near(short, leaf) ==> covers.near(long, leaf)
}

/// Every position of the class that has a place near is sought.
pub open spec fn class_sought<C: Reaching>(covers: C, ranges: Seq<KeyRange>, class: u8, reach: f64) -> bool {
    forall|leaf: u64| is_leaf(leaf) && #[trigger] covers.near(reach, leaf) ==> sought(ranges, place(class, leaf))
}

proof fn class_stays_sought<C: Reaching>(covers: C, before: Seq<KeyRange>, after: Seq<KeyRange>, class: u8, reach: f64)
    requires extends(before, after), class_sought(covers, before, class, reach),
    ensures class_sought(covers, after, class, reach),
{
    assert forall|leaf: u64| is_leaf(leaf) && #[trigger] covers.near(reach, leaf) implies sought(after, place(class, leaf)) by {
        still_sought(before, after, place(class, leaf));
    }
}

}

/// Covers a query's region, grown by a reach. The first failure ends the search.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Covers<E>: Reaching {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|r: f64, leaf: u64| #[trigger] final(self).near(r, leaf) == old(self).near(r, leaf),
            out matches Ok(cover) ==> all_cells(cover@)
                && forall|leaf: u64| is_leaf(leaf) && #[trigger] old(self).near(reach, leaf) ==> covered(cover@, leaf),
    ))]
    fn cover(&mut self, reach: f64) -> Result<Vec<CellId>, E>;

    /// Accounts for the cells above a cover, which are sought one by one.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures forall|r: f64, leaf: u64| #[trigger] final(self).near(r, leaf) == old(self).near(r, leaf)))]
    fn climb(&mut self, cover: &[CellId]) -> Result<(), E>;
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

/// The keys of a class under each cell of a cover.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires class < 16, all_cells(cover@),
    ensures
        extends(old(ranges)@, final(ranges)@),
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
/// accurate position in it. The next class holds the positions without an accuracy, which are sought where `unknown` says
/// so, as far as an exact one. `shapes` is the class of the shapes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), grows(*old(covers)), reaches@.len() < shapes, shapes < 16,
    ensures
        out matches Ok(ranges) ==> {
            &&& forall|class: int| 0 <= class < reaches@.len() ==> #[trigger] class_sought(*old(covers), ranges@, class as u8, reaches@[class])
            &&& unknown ==> class_sought(*old(covers), ranges@, reaches@.len() as u8, exact_reach)
            &&& forall|leaf: u64, shape: u64| is_leaf(leaf) && cell(shape) && #[trigger] over(shape, leaf)
                && #[trigger] old(covers).near(exact_reach, leaf) ==> sought(ranges@, place(shapes, shape))
        },
))]
pub(crate) fn sought_ranges<E, C: Covers<E>>(
    covers: &mut C, reaches: &[f64], exact_reach: f64, unknown: bool, shapes: u8, room: usize,
) -> Result<Vec<KeyRange>, E> {
    let exact = match covers.cover(exact_reach) { Ok(cover) => cover, Err(error) => return Err(error) };
    let mut ranges: Vec<KeyRange> = Vec::with_capacity(room);
    let mut class: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            class <= reaches@.len(), reaches@.len() < shapes, shapes < 16, grows(*old(covers)), all_cells(exact@),
            forall|r: f64, leaf: u64| #[trigger] covers.near(r, leaf) == old(covers).near(r, leaf),
            forall|leaf: u64| is_leaf(leaf) && #[trigger] old(covers).near(exact_reach, leaf) ==> covered(exact@, leaf),
            forall|c: int| 0 <= c < class ==> #[trigger] class_sought(*old(covers), ranges@, c as u8, reaches@[c]),
        decreases reaches@.len() - class,
    ))]
    while class < reaches.len() {
        let reach = reaches[class];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = ranges@; }
        if at_most(reach, exact_reach) {
            append_below(&mut ranges, class as u8, exact.as_slice());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|leaf: u64| is_leaf(leaf) && #[trigger] old(covers).near(reach, leaf) implies sought(ranges@, place(class as u8, leaf)) by {
                    assert(old(covers).near(exact_reach, leaf));
                    assert(covered(exact@, leaf));
                }
            }
        } else {
            let wider = match covers.cover(reach) { Ok(cover) => cover, Err(error) => return Err(error) };
            append_below(&mut ranges, class as u8, wider.as_slice());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|leaf: u64| is_leaf(leaf) && #[trigger] old(covers).near(reach, leaf) implies sought(ranges@, place(class as u8, leaf)) by {
                    assert(covered(wider@, leaf));
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|c: int| 0 <= c < class + 1 implies #[trigger] class_sought(*old(covers), ranges@, c as u8, reaches@[c]) by {
                if c < class { class_stays_sought(*old(covers), before, ranges@, c as u8, reaches@[c]); }
            }
        }
        class += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost known = ranges@; }
    if unknown {
        append_below(&mut ranges, class as u8, exact.as_slice());
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost points = ranges@; }
    match covers.climb(exact.as_slice()) { Ok(()) => {}, Err(error) => return Err(error) }
    append_cover_ranges(&mut ranges, shapes, exact.as_slice());
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|c: int| 0 <= c < reaches@.len() implies #[trigger] class_sought(*old(covers), ranges@, c as u8, reaches@[c]) by {
            class_stays_sought(*old(covers), known, points, c as u8, reaches@[c]);
            class_stays_sought(*old(covers), points, ranges@, c as u8, reaches@[c]);
        }
        if unknown {
            assert forall|leaf: u64| is_leaf(leaf) && #[trigger] old(covers).near(exact_reach, leaf) implies sought(points, place(class as u8, leaf)) by {
                assert(covered(exact@, leaf));
            }
            class_stays_sought(*old(covers), points, ranges@, class as u8, exact_reach);
        }
        assert forall|leaf: u64, shape: u64| is_leaf(leaf) && cell(shape) && #[trigger] over(shape, leaf)
            && #[trigger] old(covers).near(exact_reach, leaf) implies sought(ranges@, place(shapes, shape)) by {
            assert(covered(exact@, leaf));
            let q = choose|q: int| 0 <= q < exact@.len() && over((#[trigger] exact@[q]).id(), leaf);
            common_cells_meet(exact@[q].id(), shape, leaf);
            assert(meets(exact@[q].id(), shape));
        }
    }
    Ok(ranges)
}
