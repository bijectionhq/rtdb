//! Which erases a review of a ledger takes up, and beside which of them it reads a database that joined late.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the metrics learn of a review.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told<T> {
    /// The review stopped at this erase.
    Waits(T),
    /// Nothing is left to retire.
    Settled,
    /// The review failed between two erases, so it says neither.
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn passed(position: u64, through: Option<u64>) -> bool {
    match through { Some(through) => position <= through, None => false }
}

pub(super) open spec fn told<T>(held: Option<T>, reviewed: bool) -> Told<T> {
    match held {
        Some(at) => Told::Waits(at),
        None => if reviewed { Told::Settled } else { Told::Nothing },
    }
}

}

/// Whether a frontier has passed an erase. Without a frontier it has passed none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passed(position, through)))]
pub(super) fn is_passed(position: u64, through: Option<u64>) -> bool {
    match through { Some(through) => position <= through, None => false }
}

/// How many entries at the start of a ledger the frontier has passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= positions@.len(),
    forall|i: int| 0 <= i < out ==> passed(#[trigger] positions@[i], through),
    out < positions@.len() ==> !passed(positions@[out as int], through),
))]
pub(super) fn passed_entries(positions: &[u64], through: Option<u64>) -> usize {
    let mut count: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count <= positions@.len(),
            forall|i: int| 0 <= i < count ==> passed(#[trigger] positions@[i], through),
        decreases positions@.len() - count,
    ))]
    while count < positions.len() {
        if !is_passed(positions[count], through) { return count; }
        count += 1;
    }
    count
}

/// Whether a database joined after the receipt. `counted` says whether the settlement of the receipt has it, `None` where the
/// receipt has no settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> counted != Some(true)))]
pub(super) fn is_late(counted: Option<bool>) -> bool {
    match counted { Some(counted) => !counted, None => true }
}

/// Whether the passes of an erase proved the root on which a database was born.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !clean && !walked))]
pub(super) fn is_proven(clean: bool, walked: bool) -> bool {
    clean || walked
}

/// The erase beside which the images of a late database are read: the one that proved its birth, or else the reviewed one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    proven matches Some(at) ==> out == at,
    proven is None ==> out == position,
))]
pub(super) fn read_beside(proven: Option<u64>, position: u64) -> u64 {
    match proven { Some(at) => at, None => position }
}

/// What to tell of a review that stopped at `held`, or that went through where nothing holds it and it `reviewed` all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(held, reviewed)))]
pub(super) fn telling<T>(held: Option<T>, reviewed: bool) -> Told<T> {
    match held {
        Some(at) => Told::Waits(at),
        None => if reviewed { Told::Settled } else { Told::Nothing },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_frontier_passes_a_prefix_and_leaves_the_rest_to_the_review() {
        assert_eq!(passed_entries(&[2, 5, 9], Some(5)), 2);
        assert_eq!(passed_entries(&[2, 5, 9], Some(1)), 0);
        assert_eq!(passed_entries(&[2, 5, 9], Some(9)), 3);
        assert_eq!(passed_entries(&[2, 5, 9], None), 0);
        assert!(!is_passed(6, Some(5)) && is_passed(5, Some(5)));
    }

    #[test]
    fn a_failed_review_that_nothing_holds_is_not_told_as_settled() {
        assert_eq!(telling(Some(4), false), Told::Waits(4));
        assert_eq!(telling(None::<u64>, true), Told::Settled);
        assert_eq!(telling(None::<u64>, false), Told::Nothing);
    }
}
