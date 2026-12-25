//! What the entry of a series block says of the rows of its block, and when a read passes over the block by it.
//!
//! A read sees the entry before the bytes, so a wrong entry hides samples without an error. An entry is therefore judged
//! when it is read, and again when the bytes are. `verification/verus/block_entry` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows of a block as its entry states them: `first` is the first instant, and `end` follows the last.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Stated {
    pub(super) rows: usize,
    pub(super) empty: bool,
    pub(super) first: i64,
    pub(super) end: i64,
}

/// Why no row of a block is in a window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Passed {
    Empty,
    Outside,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The end after the instant `last`. The greatest instant has none, and stands for itself.
pub(super) open spec fn end_after(last: i64) -> int { if last == i64::MAX { last as int } else { last + 1 } }

/// The entry states a block of `rows` rows whose first and last instants are `span`.
pub(super) open spec fn states(stated: Stated, rows: usize, span: Option<(i64, i64)>) -> bool {
    &&& stated.rows == rows
    &&& match span {
        None => stated.empty,
        Some((first, last)) => !stated.empty && stated.first == first && stated.end == end_after(last),
    }
}

/// The entry can be that of a block.
pub(super) open spec fn sound(stated: Stated) -> bool {
    &&& stated.empty == (stated.rows == 0)
    &&& stated.empty || stated.first <= stated.end
}

}

/// Whether the entry can be that of a block: it is called empty exactly where it has no rows, and its bounds are in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sound(stated)))]
pub(super) fn is_sound(stated: Stated) -> bool {
    stated.empty == (stated.rows == 0) && (stated.empty || stated.first <= stated.end)
}

/// Whether a block of `rows` rows, whose first and last instants are `span`, is the one that the entry states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == states(stated, rows, span)))]
pub(super) fn agrees(stated: Stated, rows: usize, span: Option<(i64, i64)>) -> bool {
    stated.rows == rows && match span {
        None => stated.empty,
        Some((first, last)) => {
            let end = if last == i64::MAX { last } else { last + 1 };
            !stated.empty && stated.first == first && stated.end == end
        }
    }
}

/// Why a read of the instants `from` to `to`, both included, passes over the block. A block that ends at the greatest instant
/// may hold it, because no end follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(Passed::Empty) => stated.empty,
    Some(Passed::Outside) => !stated.empty && (stated.first > to || (stated.end != i64::MAX && stated.end <= from)),
    None => !stated.empty && stated.first <= to && (stated.end == i64::MAX || from < stated.end),
}))]
pub(super) fn passed(stated: Stated, from: i64, to: i64) -> Option<Passed> {
    if stated.empty {
        Some(Passed::Empty)
    } else if stated.first > to || (stated.end != i64::MAX && stated.end <= from) {
        Some(Passed::Outside)
    } else {
        None
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Passed, Stated, agrees, is_sound, passed};

    const FIVE_TO_NINE: Stated = Stated { rows: 2, empty: false, first: 5, end: 10 };

    #[test]
    fn an_entry_is_sound_only_with_ordered_bounds_and_the_emptiness_of_its_rows() {
        assert!(is_sound(FIVE_TO_NINE) && is_sound(Stated { rows: 0, empty: true, first: i64::MAX, end: i64::MIN }));
        assert!(!is_sound(Stated { empty: true, ..FIVE_TO_NINE }), "an empty block with rows");
        assert!(!is_sound(Stated { rows: 0, ..FIVE_TO_NINE }), "no rows and not called empty");
        assert!(!is_sound(Stated { first: 11, ..FIVE_TO_NINE }), "inverted bounds");
    }

    #[test]
    fn an_entry_agrees_only_with_the_rows_and_the_instants_that_it_states() {
        assert!(agrees(FIVE_TO_NINE, 2, Some((5, 9))));
        for (rows, span) in [(3, Some((5, 9))), (2, Some((4, 9))), (2, Some((5, 8))), (2, None)] {
            assert!(!agrees(FIVE_TO_NINE, rows, span));
        }
        assert!(agrees(Stated { end: i64::MAX, ..FIVE_TO_NINE }, 2, Some((5, i64::MAX))));
    }

    #[test]
    fn a_window_passes_over_a_block_only_beside_its_instants() {
        assert_eq!(passed(FIVE_TO_NINE, 9, 9), None);
        assert_eq!(passed(FIVE_TO_NINE, 0, 5), None);
        assert_eq!(passed(FIVE_TO_NINE, 10, 20), Some(Passed::Outside));
        assert_eq!(passed(FIVE_TO_NINE, 0, 4), Some(Passed::Outside));
        assert_eq!(passed(Stated { empty: true, ..FIVE_TO_NINE }, 5, 9), Some(Passed::Empty));
        assert_eq!(passed(Stated { end: i64::MAX, ..FIVE_TO_NINE }, i64::MAX, i64::MAX), None);
    }
}
