//! How far a reader that opens follows the log.
//!
//! `verification/verus/seat_tenure` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the log said of the segment that a reader opens on, in a round after its head register was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EndHeard {
    /// The segment still takes the records of its database, and holds every one up to here.
    At(u64),
    /// Another segment took its place, by a roll of the same writer or by a successor.
    Replaced,
}

/// The position through which an opening reader reads its log, or `None` where it must not open. One at a recorded cut, or with
/// no segment (`seated`), reads through what its head recorded. Any other one reads through the end that a round named: where
/// the segment was replaced it does not know which records followed its root, and the root is no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded || !seated ==> out == Some(cut),
        !recorded && seated ==> (out matches Some(through) ==> heard == Some(EndHeard::At(through))),
        !recorded && seated ==> (heard matches Some(EndHeard::At(end)) ==> out == Some(end)),
))]
pub(crate) fn read_through(recorded: bool, seated: bool, cut: u64, heard: Option<EndHeard>) -> Option<u64> {
    if recorded || !seated {
        return Some(cut);
    }
    match heard {
        Some(EndHeard::At(end)) => Some(end),
        Some(EndHeard::Replaced) | None => None,
    }
}

/// Whether an opened reader at `head` reads its log on to `through`. One at a recorded cut only ever reads up to it. A prefix
/// with no segment has no log to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> seated && head != through,
        out && recorded ==> head < through,
        seated && head < through ==> out,
        seated && !recorded && head != through ==> out,
))]
pub(crate) fn reads_on(recorded: bool, seated: bool, head: u64, through: u64) -> bool {
    seated && (head < through || !recorded && head != through)
}

/// Whether a reader that stopped at `head` may answer. One opened at a recorded cut answers at exactly that cut, never below
/// it and never past it. Any other one holds at least what it was to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded ==> out == (head == through),
        !recorded ==> out == (head >= through),
))]
pub(crate) fn read_stands(recorded: bool, head: u64, through: u64) -> bool {
    if recorded { head == through } else { head >= through }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_reader_never_takes_its_root_for_the_end_of_a_replaced_segment() {
        assert_eq!(read_through(false, true, 3, Some(EndHeard::At(9))), Some(9));
        assert_eq!(read_through(false, true, 3, Some(EndHeard::Replaced)), None);
        assert_eq!(read_through(false, true, 3, None), None);
        assert_eq!(read_through(true, true, 3, None), Some(3));
        assert_eq!(read_through(false, false, 3, None), Some(3));
        assert!(!read_stands(false, 3, 9) && read_stands(false, 9, 9));
    }
}
