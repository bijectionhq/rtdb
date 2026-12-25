//! Which of the versions that a rebuild reads belong to the table as it stood at a cut.
//!
//! A census, a row-deadline index and the rows of a fork are each made again from the stored history up to a cut. All of them
//! ask [`placed`] where a version lies, and the rows of a fork ask [`answer`] whether a version that lies within the cut is
//! written. The Verus area `row_at_cut` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a version lies beside a cut.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Place {
    /// The table held it at the cut.
    Within,
    /// It was written after the cut.
    Above,
    /// Its transaction position is below zero. No commit has such a position, so nobody can say where it lies.
    Damaged,
}

/// What becomes of a version that lies within the cut.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Answer {
    Taken,
    /// The selection leaves its row out.
    Unselected,
    /// The live index holds it too, and it is taken from there.
    Live,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The commit at `at`, with the system time `from`, had happened at the cut. A version without a position goes by its time.
pub(crate) open spec fn stood(from: int, at: Option<int>, time: int, position: int) -> bool {
    from <= time && match at { Some(at) => 0 <= at <= position, None => true }
}

pub(crate) open spec fn whole(at: Option<u64>) -> Option<int> {
    match at { Some(at) => Some(at as int), None => None }
}

pub(crate) open spec fn signed(at: Option<i64>) -> Option<int> {
    match at { Some(at) => Some(at as int), None => None }
}

}

/// Whether what was written at `at`, with the system time `from`, stood at the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stood(from as int, whole(at), time as int, position as int)))]
pub(crate) fn within(from: i64, at: Option<u64>, time: i64, position: u64) -> bool {
    from <= time && match at { Some(at) => at <= position, None => true }
}

/// Where a version of the transaction `transaction`, with the system time `from`, lies beside the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Within) == stood(from as int, signed(transaction), time as int, position as int),
    (out is Damaged) == (transaction is Some && transaction->0 < 0),
))]
pub(crate) fn placed(from: i64, transaction: Option<i64>, time: i64, position: u64) -> Place {
    let at = match transaction {
        Some(at) if at < 0 => return Place::Damaged,
        Some(at) => Some(at as u64),
        None => None,
    };
    if within(from, at, time, position) { Place::Within } else { Place::Above }
}

/// Whether a version within the cut is taken. `filed` says that it was read from a file, and `live` that the live index holds
/// it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Taken) == (selected && !(filed && live)),
    (out is Unselected) == !selected,
))]
pub(crate) fn answer(selected: bool, filed: bool, live: bool) -> Answer {
    if !selected { return Answer::Unselected; }
    if filed && live { Answer::Live } else { Answer::Taken }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_version_lies_within_the_cut_by_its_time_and_its_position() {
        assert_eq!(placed(5, Some(7), 5, 7), Place::Within);
        assert_eq!((placed(6, Some(7), 5, 7), placed(5, Some(8), 5, 7)), (Place::Above, Place::Above));
        assert_eq!((placed(5, None, 5, 7), placed(6, None, 5, 7)), (Place::Within, Place::Above));
        assert_eq!((placed(5, Some(-1), 5, 7), placed(9, Some(i64::MIN), 5, 7)), (Place::Damaged, Place::Damaged));
        assert!(within(5, Some(7), 5, 7) && !within(5, Some(u64::MAX), 5, 7));
    }

    #[test]
    fn a_version_that_is_live_too_is_taken_from_the_live_index() {
        assert_eq!([answer(true, true, true), answer(true, false, true), answer(true, true, false)], [Answer::Live, Answer::Taken, Answer::Taken]);
        assert_eq!(answer(false, true, true), Answer::Unselected);
    }
}
