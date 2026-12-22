// What a feed owes a reader when an erase removes a row (RTDB `Read.EraseNotice`).
use crate::erase_notice::{EraseNotice, ErasedRow, erase_notice};
use vstd::prelude::*;

verus! {

/// A reader who may hold the row is shown the erase or ended, never passed.
pub fn a_reader_who_may_hold_the_row_is_told(reads: bool, may_read: bool, named: bool)
    requires reads || may_read,
{
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty: false, named });
    assert(!(notice is Pass));
}

/// A reader who never could read the row is told nothing, whatever the feed could name.
pub fn a_reader_who_never_could_read_the_row_learns_nothing(starts_empty: bool, named: bool) {
    let notice = erase_notice(ErasedRow { reads: false, may_read: false, starts_empty, named });
    assert(notice is Pass);
}

/// A reader from before the first commit holds nothing, so its feed goes on.
pub fn a_reader_from_genesis_is_never_ended(reads: bool, may_read: bool, named: bool) {
    let notice = erase_notice(ErasedRow { reads, may_read, starts_empty: true, named });
    assert(!(notice is End));
}

}
