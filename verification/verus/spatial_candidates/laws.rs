use crate::cell_cover::{CellRelation, CoverOps, cover_ops, refine};
use crate::float::ieee;
use crate::cells::{CellId, all_cells, covered, is_leaf, over};
use crate::spatial_key::{KeyRange, place, sought};
use crate::spatial_sought::{
    bounded_covers, class_of, class_sought, cover_for, point_class, query_reservation, sought_ranges, stored_keys, shape_bytes,
    MAX_SHAPE_CELLS,
};
use vstd::prelude::*;

verus! {

/// A position that the exact test accepts is among the candidates. PREMISES of the caller: the position lies within `needed`
/// of the region, which is what the exact test asks for at its accuracy, and `needed` is no more than the reach of each class
/// whose bound is at least that accuracy. Past the last bound the last class reaches everything. Each cover holds every leaf
/// within its reach.
fn an_accepted_position_is_sought(
    exact: &[CellId], bounds: &[f64], reaches: &[f64], exact_reach: f64, wider: &[Option<Vec<CellId>>],
    unknown: bool, accuracy: f64, word: u64, near: Ghost<spec_fn(f64, u64) -> bool>, leaf: Ghost<u64>, needed: Ghost<f64>,
) -> (out: (usize, Vec<KeyRange>))
    requires
        ieee(), all_cells(exact@), 0 < bounds@.len() < 9, reaches@.len() == bounds@.len(), wider@.len() == reaches@.len(),
        is_leaf(leaf@), near@(needed@, leaf@),
        forall|short: f64, long: f64, l: u64| #![trigger near@(short, l), near@(long, l)]
            short.ieee_le(long) && near@(short, l) ==> near@(long, l),
        forall|l: u64| is_leaf(l) && #[trigger] near@(exact_reach, l) ==> covered(exact@, l),
        forall|c: int| 0 <= c < reaches@.len() ==> match #[trigger] wider@[c] {
            Some(cover) => all_cells(cover@)
                && forall|l: u64| is_leaf(l) && #[trigger] near@(reaches@[c], l) ==> covered(cover@, l),
            None => reaches@[c].ieee_le(exact_reach),
        },
        forall|i: int| 0 <= i < bounds@.len() && accuracy.ieee_le(#[trigger] bounds@[i]) ==> needed@.ieee_le(reaches@[i]),
        !accuracy.ieee_le(bounds@.last()) ==> near@(reaches@.last(), leaf@),
    ensures sought(out.1@, place(out.0 as u8, leaf@)),
{
    let class = class_of(bounds, accuracy);
    let known = point_class(bounds, Some((accuracy, word)));
    let absent = point_class(bounds, None);
    let (room, bytes) = query_reservation(bounds.len());
    let ranges = sought_ranges(exact, reaches, exact_reach, wider, unknown, 9, room);
    proof {
        if bounded_covers(exact@, wider@) {
            assert(ranges@.len() <= 128 * (bounds@.len() + 1 + 28));
            assert(room == 2 * 128 * (bounds@.len() + 1 + 28));
            assert(2 * ranges@.len() <= room) by (nonlinear_arith)
                requires
                    ranges@.len() <= 128 * (bounds@.len() + 1 + 28),
                    room == 2 * 128 * (bounds@.len() + 1 + 28);
            assert(2 * room * 16 == bytes);
        }
        if accuracy.ieee_le(bounds@[class as int]) {
            assert(needed@.ieee_le(reaches@[class as int]));
        }
        assert(near@(reaches@[class as int], leaf@));
        let cov = cover_for(exact@, reaches@[class as int], exact_reach, wider@[class as int]);
        if reaches@[class as int].ieee_le(exact_reach) {
            assert(near@(exact_reach, leaf@));
            assert(covered(exact@, leaf@));
        } else {
            assert(wider@[class as int] is Some);
            assert(covered(cov, leaf@));
        }
        assert(class_sought(ranges@, class as u8, cov));
        assert((known is Some) == crate::predicates::valid_measure_spec(word));
        if let Some(tag) = known {
            if tag < class { assert(!accuracy.ieee_le(bounds@[tag as int])); }
            if class < tag { assert(!accuracy.ieee_le(bounds@[class as int])); }
            assert(tag == class);
            assert(sought(ranges@, place(tag, leaf@)));
        }
        assert(absent == Some(bounds@.len() as u8));
        if let Some(tag) = absent {
            assert(tag > class);
            if unknown && covered(exact@, leaf@) {
                assert(class_sought(ranges@, tag, exact@));
                assert(sought(ranges@, place(tag, leaf@)));
            }
        }
    }
    (class, ranges)
}

/// A shape that the exact test accepts is among the candidates, by one of the cells under which it is stored. The shape is
/// stored and the query is covered by one rule, and `leaf` holds a position of the shape that the exact test found within
/// reach.
fn an_accepted_shape_is_sought<
    E, T,
    Relate: Copy + Fn(T, CellId) -> Result<(T, CellRelation), E>,
    Chosen: Copy + Fn(T, usize) -> Result<T, E>,
>(
    state: T, ops: CoverOps<Relate, Chosen>, wants: Ghost<spec_fn(u64) -> bool>,
    exact: &[CellId], reaches: &[f64], exact_reach: f64, wider: &[Option<Vec<CellId>>], leaf: Ghost<u64>,
) -> (out: Result<(Vec<CellId>, Vec<KeyRange>, Option<Vec<i64>>), E>)
    requires
        ieee(), all_cells(exact@), reaches@.len() == wider@.len(), reaches@.len() < 9,
        forall|c: int| 0 <= c < reaches@.len() ==> match #[trigger] wider@[c] {
            Some(cover) => all_cells(cover@),
            None => reaches@[c].ieee_le(exact_reach),
        },
        cover_ops(ops, wants@), is_leaf(leaf@), wants@(leaf@), covered(exact@, leaf@),
    ensures out matches Ok((stored, ranges, keys)) ==> {
        &&& exists|i: int| 0 <= i < stored@.len() && sought(ranges@, place(9, (#[trigger] stored@[i]).id()))
        &&& keys is Some
        &&& keys matches Some(written) ==> {
            &&& written@.len() == stored@.len() <= 32
            &&& exists|i: int| 0 <= i < written@.len() && sought(ranges@, (#[trigger] written@[i]) as int)
        }
    },
{
    let stored = match refine(state, MAX_SHAPE_CELLS, ops) { Ok(stored) => stored, Err(error) => return Err(error) };
    let ranges = sought_ranges(exact, reaches, exact_reach, wider, false, 9, 0);
    let keys = stored_keys(&stored);
    let reserved = shape_bytes(0);
    let out = Ok((stored, ranges, keys));
    proof {
        if let Ok((s, r, k)) = &out {
            assert(covered(s@, leaf@) && all_cells(s@));
            let i = choose|i: int| 0 <= i < s@.len() && over((#[trigger] s@[i]).id(), leaf@);
            assert(sought(r@, place(9, s@[i].id())));
            assert((*k) is Some);
            if let Some(written) = k {
                assert(written@.len() * 8 <= reserved);
                assert(written@[i] == place(9, s@[i].id()));
                assert(sought(r@, written@[i] as int));
            }
        }
    }
    out
}

}
