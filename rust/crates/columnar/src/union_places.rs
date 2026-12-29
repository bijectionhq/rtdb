//! Where each row of a dense union lies in the leg it takes.
//!
//! A writer places the rows in order and hands each leg its rows' cells in that order, so the offset a row is given is
//! the place of its own cell.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::sequence::{rank, rank_of_prefix};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A real null leg takes precedence over padding a fixed-size float row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FloatNull {
    Leg(i8),
    Pad32,
    Pad64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Leg <==> null_id is Some,
    out matches FloatNull::Leg(id) ==> null_id == Some(id),
    out is Pad32 <==> null_id is None && first_is_32,
    out is Pad64 <==> null_id is None && !first_is_32,
))]
pub(crate) fn float_null(null_id: Option<i8>, first_is_32: bool) -> FloatNull {
    match null_id {
        Some(id) => FloatNull::Leg(id),
        None if first_is_32 => FloatNull::Pad32,
        None => FloatNull::Pad64,
    }
}

pub struct UnionPlaces {
    /// How many rows each leg holds.
    held: Vec<i32>,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: column_cell = RTDB.Read.ValueColumns.denseRoom
pub open spec fn offset_room_spec(used: int) -> bool {
    used < 2147483647
}

impl UnionPlaces {
    pub closed spec fn legs(self) -> int { self.held.len() as int }

    /// The rows placed so far took `legs`.
    pub closed spec fn holds(self, legs: Seq<int>) -> bool {
        forall|leg: int| 0 <= leg < self.held.len() ==> #[trigger] self.held@[leg] == rank(legs, leg, legs.len() as int)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == offset_room_spec(used as int),
))]
fn offset_room(used: i32) -> bool {
    used != i32::MAX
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
        #[cfg(verus_keep_ghost)]
        proof! { reveal(rank); }
        UnionPlaces { held }
    }

    /// The finished child length, including the last row of a full leg.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exists|legs: Seq<int>| #[trigger] self.holds(legs),
        ensures
            out is Some <==> leg < self.legs(),
            out matches Some(rows) ==> forall|legs: Seq<int>| #[trigger] self.holds(legs) ==>
                rows == rank(legs, leg as int, legs.len() as int),
    ))]
    pub(crate) fn leg_rows(&self, leg: usize) -> Option<usize> {
        if leg < self.held.len() {
            let rows = self.held[leg];
            #[cfg(verus_keep_ghost)]
            proof! {
                let tags = choose|legs: Seq<int>| #[trigger] self.holds(legs);
                assert(rows == rank(tags, leg as int, tags.len() as int));
                assert forall|legs: Seq<int>| #[trigger] self.holds(legs) implies
                    rows as usize == rank(legs, leg as int, legs.len() as int) by {
                    assert(self.held@[leg as int] == rank(legs, leg as int, legs.len() as int));
                }
            }
            Some(rows as usize)
        } else {
            None
        }
    }

    /// Places the next row in `leg`: its offset there. `None` for a leg the union lacks, and for one that holds as many
    /// rows as its offsets can name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).legs() == old(self).legs(),
            out is None ==> *final(self) == *old(self),
            forall|legs: Seq<int>| #[trigger] old(self).holds(legs) ==>
                (out is Some <==> leg < old(self).legs()
                    && offset_room_spec(rank(legs, leg as int, legs.len() as int) as int)),
            out matches Some(at) ==> leg < old(self).legs()
                && forall|legs: Seq<int>| #[trigger] old(self).holds(legs) ==>
                    at == rank(legs, leg as int, legs.len() as int) && final(self).holds(legs.push(leg as int)),
    ))]
    pub fn place(&mut self, leg: usize) -> Option<i32> {
        if leg >= self.held.len() { return None; }
        let at = self.held[leg];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|legs: Seq<int>| #[trigger] old(self).holds(legs) implies
                at == rank(legs, leg as int, legs.len() as int) by {
                assert(old(self).held@[leg as int] == rank(legs, leg as int, legs.len() as int));
            }
        }
        if !offset_room(at) { return None; }
        self.held[leg] = at + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|legs: Seq<int>| #[trigger] old(self).holds(legs) implies
                at == rank(legs, leg as int, legs.len() as int) && self.holds(legs.push(leg as int)) by {
                assert(old(self).held@[leg as int] == rank(legs, leg as int, legs.len() as int));
                let all = legs.push(leg as int);
                assert forall|each: int| 0 <= each < self.held.len() implies
                    #[trigger] self.held@[each] == rank(all, each, all.len() as int) by {
                    reveal(rank);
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
    fn null_ids_win_over_both_padding_widths() {
        assert_eq!(float_null(Some(17), true), FloatNull::Leg(17));
        assert_eq!(float_null(Some(0), false), FloatNull::Leg(0));
        assert_eq!(float_null(None, true), FloatNull::Pad32);
        assert_eq!(float_null(None, false), FloatNull::Pad64);
    }

    #[test]
    fn refusing_a_full_or_unknown_leg_preserves_every_offset() {
        let mut places = UnionPlaces { held: vec![i32::MAX - 1, 0] };
        assert_eq!(places.place(0), Some(i32::MAX - 1));
        assert_eq!(places.place(0), None);
        assert_eq!(places.place(2), None);
        assert_eq!(places.place(1), Some(0));
        assert_eq!(places.leg_rows(0), Some(i32::MAX as usize));
        assert_eq!(places.leg_rows(1), Some(1));
        assert_eq!(places.leg_rows(2), None);
        assert_eq!(places.held, [i32::MAX, 1]);
    }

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
