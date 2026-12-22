//! Where each row of a dense union lies in the leg it takes.
//!
//! A writer places the rows in order and hands each leg its rows' cells in that order, so the offset a row is given is
//! the place of its own cell.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct UnionPlaces {
    /// How many rows each leg holds.
    held: Vec<i32>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the first `count` rows take `leg`.
pub open spec fn rank(legs: Seq<int>, leg: int, count: int) -> nat
    decreases count,
{
    if count <= 0 { 0 } else { rank(legs, leg, count - 1) + if legs[count - 1] == leg { 1nat } else { 0nat } }
}

proof fn rank_of_prefix(legs: Seq<int>, next: int, leg: int, count: int)
    requires 0 <= count <= legs.len(),
    ensures rank(legs.push(next), leg, count) == rank(legs, leg, count),
    decreases count,
{
    if count > 0 { rank_of_prefix(legs, next, leg, count - 1); }
}

impl UnionPlaces {
    pub closed spec fn legs(self) -> int { self.held.len() as int }

    /// The rows placed so far took `legs`.
    pub closed spec fn holds(self, legs: Seq<int>) -> bool {
        forall|leg: int| 0 <= leg < self.held.len() ==> #[trigger] self.held@[leg] == rank(legs, leg, legs.len() as int)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl UnionPlaces {
    /// No row yet in any of `legs` legs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.legs() == legs, out.holds(Seq::empty())))]
    pub fn new(legs: usize) -> UnionPlaces {
        let mut held: Vec<i32> = Vec::with_capacity(legs);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant held.len() <= legs, forall|leg: int| 0 <= leg < held.len() ==> #[trigger] held@[leg] == 0,
            decreases legs - held.len(),
        ))]
        while held.len() < legs { held.push(0); }
        UnionPlaces { held }
    }

    /// Places the next row in `leg`: its offset there. `None` for a leg the union lacks, and for one that holds as many
    /// rows as its offsets can name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).legs() == old(self).legs(),
            out matches Some(at) ==> leg < old(self).legs()
                && forall|legs: Seq<int>| #[trigger] old(self).holds(legs) ==>
                    at == rank(legs, leg as int, legs.len() as int) && final(self).holds(legs.push(leg as int)),
    ))]
    pub fn place(&mut self, leg: usize) -> Option<i32> {
        if leg >= self.held.len() { return None; }
        let at = self.held[leg];
        if at == i32::MAX { return None; }
        self.held[leg] = at + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|legs: Seq<int>| #[trigger] old(self).holds(legs) implies
                at == rank(legs, leg as int, legs.len() as int) && self.holds(legs.push(leg as int)) by {
                assert(old(self).held@[leg as int] == rank(legs, leg as int, legs.len() as int));
                let all = legs.push(leg as int);
                assert forall|each: int| 0 <= each < self.held.len() implies
                    #[trigger] self.held@[each] == rank(all, each, all.len() as int) by {
                    rank_of_prefix(legs, leg as int, each, legs.len() as int);
                    assert(old(self).held@[each] == rank(legs, each, legs.len() as int));
                }
            }
        }
        Some(at)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_rows_offset_is_the_place_of_its_own_cell() {
        let legs = [2usize, 0, 2, 2, 0];
        let mut places = UnionPlaces::new(3);
        let mut children = vec![Vec::new(); 3];
        let offsets: Vec<i32> = legs.iter().enumerate().map(|(row, leg)| {
            children[*leg].push(row);
            places.place(*leg).unwrap()
        }).collect();
        for (row, leg) in legs.iter().enumerate() { assert_eq!(children[*leg][offsets[row] as usize], row); }
        assert_eq!(places.place(3), None);
    }
}
