// Edits of one numbered record by callers that saw the same number.
use crate::{Ruling, numbered_edit::{number_of, numbering}};
use vstd::prelude::*;

verus! {

/// NUMBERED-1: of two different edits over one number only the first is written, and its repeat finds it.
fn one_edit_wins_over_a_number(held: Option<u64>, seen: u64) {
    if let Ruling::Write(next) = numbering(held, false, seen) {
        let other = numbering(Some(next), false, seen);
        assert(other is Refuse);
        let again = numbering(Some(next), true, seen);
        assert(again is Keep);
    }
}

/// NUMBERED-2: an edit that is written has a later number than the record it replaces.
fn the_number_only_rises(held: Option<u64>, same: bool, seen: u64) {
    if let Ruling::Write(next) = numbering(held, same, seen) {
        assert(number_of(held) < next);
    }
}

}
