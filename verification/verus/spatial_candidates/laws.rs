use crate::cell_cover::refine;
use crate::float::ieee;
use crate::cells::{CellId, Frontier, Relates, all_cells, covered, is_leaf, over};
use crate::spatial_key::{KeyRange, place, sought};
use crate::spatial_sought::{Covers, class_of, class_sought, grows, sought_ranges};
use vstd::prelude::*;

verus! {

/// A position that the exact test accepts is among the candidates. PREMISES of the caller: the position lies within `needed`
/// of the region, which is what the exact test asks for at its accuracy, and `needed` is no more than the reach of each class
/// whose bound is at least that accuracy. Past the last bound the last class reaches everything.
fn an_accepted_position_is_sought<E, C: Covers<E>>(
    covers: &mut C, bounds: &[f64], reaches: &[f64], exact_reach: f64, unknown: bool, accuracy: f64, leaf: Ghost<u64>, needed: Ghost<f64>,
) -> (out: Result<(usize, Vec<KeyRange>), E>)
    requires
        ieee(),
        grows(*old(covers)), 0 < bounds@.len() < 9, reaches@.len() == bounds@.len(), is_leaf(leaf@), old(covers).near(needed@, leaf@),
        forall|i: int| 0 <= i < bounds@.len() && accuracy.ieee_le(#[trigger] bounds@[i]) ==> needed@.ieee_le(reaches@[i]),
        !accuracy.ieee_le(bounds@.last()) ==> old(covers).near(reaches@.last(), leaf@),
    ensures out matches Ok((class, ranges)) ==> sought(ranges@, place(class as u8, leaf@)),
{
    let class = class_of(bounds, accuracy);
    let out = sought_ranges(covers, reaches, exact_reach, unknown, 9, 0);
    proof {
        if accuracy.ieee_le(bounds@[class as int]) {
            assert(needed@.ieee_le(reaches@[class as int]));
        }
        assert(old(covers).near(reaches@[class as int], leaf@));
        if let Ok(ranges) = out {
            assert(class_sought(*old(covers), ranges@, class as u8, reaches@[class as int]));
        }
    }
    match out { Ok(ranges) => Ok((class, ranges)), Err(error) => Err(error) }
}

/// A shape that the exact test accepts is among the candidates, by one of the cells under which it is stored. The shape is
/// stored and the query is covered by one rule, and `leaf` holds a position of the shape that the exact test found within
/// reach. The premises are the promises of the two ports: a cell that is told to miss holds nothing of its target.
fn an_accepted_shape_is_sought<E, T: Relates<E>, F: Frontier, C: Covers<E>>(
    shape: &mut T, frontier: &mut F, covers: &mut C, reaches: &[f64], exact_reach: f64, leaf: Ghost<u64>,
) -> (out: Result<(Vec<CellId>, Vec<KeyRange>), E>)
    requires
        ieee(),
        old(frontier).count() == 0, forall|raw: u64| !#[trigger] old(frontier).waits(raw),
        grows(*old(covers)), reaches@.len() < 9, is_leaf(leaf@), old(shape).wants(leaf@), old(covers).near(exact_reach, leaf@),
    ensures out matches Ok((stored, ranges)) ==> exists|i: int| 0 <= i < stored@.len() && sought(ranges@, place(9, (#[trigger] stored@[i]).id())),
{
    let stored = match refine(shape, frontier, 32) { Ok(stored) => stored, Err(error) => return Err(error) };
    let ranges = match sought_ranges(covers, reaches, exact_reach, false, 9, 0) { Ok(ranges) => ranges, Err(error) => return Err(error) };
    proof {
        assert(covered(stored@, leaf@) && all_cells(stored@));
        let i = choose|i: int| 0 <= i < stored@.len() && over((#[trigger] stored@[i]).id(), leaf@);
        assert(sought(ranges@, place(9, stored@[i].id())));
    }
    Ok((stored, ranges))
}

}
