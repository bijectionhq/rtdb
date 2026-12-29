//! Which index sections a merge carries to its output, and which of their entries.
//!
//! A key that the merge derives again takes nothing from its inputs. The key of an entry is content of its row, and only an
//! occupancy posting names the units of its row, so a merge under a mask that closes a unit carries occupancy alone. No
//! carried entry names a version that the mask erases.
//!
//! A merge or a backfill holds the entries of its outputs until it stores a run of them. [`run_to_store`] says when, so
//! what it holds is bounded and does not grow with the file. The Verus area is `section_carry`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: section_carry = RTDB.Read.SectionHistory.carries
pub open spec fn carries_spec(
    maintained: bool, masked: bool, closes: bool, occupancy: bool, generation: u64, dropped_below: Option<u64>,
) -> bool {
    !maintained && !masked && (!closes || occupancy) && (occupancy || match dropped_below {
        Some(below) => below <= generation,
        None => true,
    })
}

// lean-link: section_carry = RTDB.Read.SectionHistory.keepsEntry
pub open spec fn keeps_entry_spec(erased: bool, closed: bool) -> bool {
    !erased && !closed
}

#[verifier::opaque]
pub open spec fn held_sum(held: Seq<u64>) -> int
    decreases held.len()
{
    if held.len() == 0 { 0 } else { held_sum(held.drop_last()) + held.last() }
}

}

/// Whether a merge carries a key's sections. `maintained` says that the merge derives the key again, `masked` that the
/// mask retires its router, and `closes` that the mask closes a unit. Every entry of a generation below `dropped_below`
/// is of a row that the merge leaves out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == carries_spec(maintained, masked, closes, occupancy, generation, dropped_below)))]
pub fn carries(
    maintained: bool, masked: bool, closes: bool, occupancy: bool, generation: u64, dropped_below: Option<u64>,
) -> bool {
    if maintained || masked || (closes && !occupancy) { return false; }
    match dropped_below {
        Some(below) => occupancy || below <= generation,
        None => true,
    }
}

/// Whether a carried section keeps an entry. `erased` says that the mask erases the version it names, and `closed` that it
/// is a posting of a unit that the mask closes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == keeps_entry_spec(erased, closed)))]
pub fn keeps_entry(erased: bool, closed: bool) -> bool { !(erased || closed) }

/// Whether every input has what the output needs of a key, where `lacks` says of each input that it does not. The output
/// says that it has the section of all its rows, so one input without it leaves the key to a repair.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < lacks@.len() ==> !#[trigger] lacks@[i])))]
pub fn none_lacks(lacks: &[bool]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= lacks@.len(), forall|i: int| 0 <= i < next ==> !#[trigger] lacks@[i],
        decreases lacks@.len() - next,
    ))]
    while next < lacks.len() {
        if lacks[next] { return false; }
        next += 1;
    }
    true
}

/// Which held run is stored now, given the bytes of each, or `None` once all of them fit in `limit`. The largest goes
/// first, so few runs are small.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> held_sum(held@) <= limit,
        out matches Some(place) ==> (place < held@.len() && held_sum(held@) > limit && held@[place as int] > 0
            && forall|i: int| 0 <= i < held@.len() ==> #[trigger] held@[i] <= held@[place as int]),
))]
pub fn run_to_store(held: &[u64], limit: u64) -> Option<usize> {
    let mut room = limit;
    let mut over = false;
    let mut largest: usize = 0;
    let mut next: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(held_sum(held@.take(0)) == 0) by { reveal(held_sum); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= held@.len(), room <= limit,
            largest <= next, next > 0 ==> largest < next,
            forall|i: int| 0 <= i < next ==> #[trigger] held@[i] <= held@[largest as int],
            !over ==> held_sum(held@.take(next as int)) == limit - room,
            over ==> next > 0 && held_sum(held@.take(next as int)) > limit && held@[largest as int] > 0,
        decreases held@.len() - next,
    ))]
    while next < held.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(held@.take(next + 1).drop_last() =~= held@.take(next as int));
            assert(held@.take(next + 1).last() == held@[next as int]);
            assert(held_sum(held@.take(next + 1)) == held_sum(held@.take(next as int)) + held@[next as int]) by {
                reveal(held_sum);
            }
        }
        if held[next] > held[largest] { largest = next; }
        if !over {
            if held[next] <= room { room -= held[next]; } else { over = true; }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(held@.take(held@.len() as int) =~= held@); }
    if over { Some(largest) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_mask_that_closes_a_unit_carries_occupancy_alone() {
        assert!(carries(false, false, false, false, 7, None));
        assert!(!carries(false, false, true, false, 7, None));
        assert!(carries(false, false, true, true, 7, None));
        assert!(!carries(true, false, false, true, 7, None) && !carries(false, true, false, false, 7, None));
        assert!(carries(false, false, false, false, 7, Some(7)) && !carries(false, false, false, false, 7, Some(8)));
        assert!(carries(false, false, false, true, 7, Some(8)));
    }

    #[test]
    fn one_input_without_the_section_leaves_the_key() {
        assert!(none_lacks(&[]) && none_lacks(&[false, false]));
        assert!(!none_lacks(&[true, false]) && !none_lacks(&[false, true]));
    }

    #[test]
    fn the_largest_held_run_is_stored_until_the_others_fit() {
        assert_eq!(run_to_store(&[], 0), None);
        assert_eq!(run_to_store(&[3, 5, 2], 10), None);
        assert_eq!(run_to_store(&[3, 5, 2], 9), Some(1));
        assert_eq!(run_to_store(&[3, 0, 2], 4), Some(0));
        assert_eq!(run_to_store(&[0, 0], 0), None, "nothing held is nothing to store");
        assert_eq!(run_to_store(&[1, u64::MAX, u64::MAX], u64::MAX), Some(1));
    }
}
