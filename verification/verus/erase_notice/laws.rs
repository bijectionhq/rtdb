// What a feed owes a reader when an erase removes a row (RTDB `Read.EraseNotice`).
use crate::erase_notice::{EraseNotice, ErasedRow, erase_notice};
use crate::past_restore::{IntervalErase, PastRestore, goes_untold};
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

/// A row is put, a cursor at the cap holds it, an erase removes it and a restore to the cap undoes the batch of the erase.
/// The reader gets no marker, so it rebuilds.
pub fn no_reader_passes_a_restore_over_an_erase_it_may_hold(
    cap: u64, at: u64, erases: &[IntervalErase], Ghost(i): Ghost<int>,
)
    requires
        0 <= i < erases@.len(),
        cap < erases@[i].at <= at,
        erases@[i].reads || erases@[i].may_read,
{
    let past = PastRestore::new(cap, cap, at, false, erases);
    proof { assert(goes_untold(erases@[i], cap, at, false)); }
    assert(past is None);
}

/// Two restores to one cap: the newest marker is the one the reader gets, and the erases below the older one count too.
pub fn a_second_restore_hides_no_erase_under_the_first(
    cap: u64, first: u64, second: u64, erases: &[IntervalErase], Ghost(i): Ghost<int>,
)
    requires
        0 <= i < erases@.len(),
        cap < erases@[i].at <= first,
        first < second,
        erases@[i].reads || erases@[i].may_read,
{
    let past = PastRestore::new(cap, cap, second, false, erases);
    proof { assert(goes_untold(erases@[i], cap, second, false)); }
    assert(past is None);
}

/// A reader who never could read the erased rows passes the restore as if they had not existed.
pub fn a_stranger_passes_the_restore(cap: u64, at: u64, starts_empty: bool, erases: &[IntervalErase])
    requires forall|i: int| 0 <= i < erases@.len() ==> !(#[trigger] erases@[i]).reads && !erases@[i].may_read,
{
    let past = PastRestore::new(cap, cap, at, starts_empty, erases);
    assert(past is Some);
}

/// A reader from before the first commit holds nothing.
pub fn a_reader_from_genesis_passes_the_restore(at: u64, erases: &[IntervalErase]) {
    let past = PastRestore::new(0, 0, at, true, erases);
    assert(past is Some);
}

}
