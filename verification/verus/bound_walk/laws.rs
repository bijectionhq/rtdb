//! What the writer may rest on when it stops looking for ended bounds and unfinished seeds.

use crate::walk_step::*;
use vstd::prelude::*;

verus! {

/// A committed marker invalidates the clean prefix even after eviction of the marker table.
fn a_flushed_marker_reopens_the_walk(resident: bool) {
    let written = writes_marker(Some(true));
    let (armed, clean) = armed_walk();
    let allowed_now = may_walk(armed, true);
    let read_table = must_read(resident, true);
    let first = reads_on(false, clean);
    assert(written && allowed_now && read_table && !first);
}

/// A full page of tombstones advances past the exact last key without appending.
fn tombstones_preserve_the_next_key(last: &[u8]) {
    let next = after(last);
    let result = settle(Page::<u64>::Empty, false, next);
    assert(result matches Ok((Some(key), false)) && key@ == last@.push(0u8));
}

/// A rejection cannot remove the cursor, even when the end row was in the proposed page.
fn a_rejection_preserves_the_failure(complete: bool, cursor: u64, reason: u64) {
    let result = settle(Page::Rejected(reason), complete, cursor);
    assert(result == Err(reason));
}

/// No full page exhausts the last ledger, and its remaining slot is unavailable to another ledger.
fn a_full_page_preserves_the_generation(read: usize, limit: usize, ledger: usize, ledgers: usize, last: u64)
    requires ledger < ledgers,
{
    if let Some(wanted) = page_room(read, limit) {
        let next = resume(Some(last), wanted, wanted);
        assert(next == Some(last));
        let more = page_room(read + wanted, limit);
        assert(more is None);
        let remove = remove_end(ledger, ledgers);
        assert(!remove);
    }
}

/// A short page of the last ledger has room for the end row, even when every key was live.
fn a_short_final_page_has_room(read: usize, limit: usize, rows: usize, ledger: usize, ledgers: usize, last: Option<u64>)
    requires ledger + 1 == ledgers,
{
    if let Some(wanted) = page_room(read, limit) {
        if rows < wanted {
            let next = resume(last, rows, wanted);
            assert(next is None);
            let remove = remove_end(ledger + 1, ledgers);
            assert(remove && read + rows + 1 <= limit);
        }
    }
}

/// The keys that a page read: from `from` up to `through`, and up to the last key of the table if it was not full.
pub open spec fn read(key: int, from: int, through: int, full: bool) -> bool { from <= key && (!full || key <= through) }

/// A walk that is over left no key unread, wherever it stands. The pages before this one read the keys below `from` if `first`.
fn a_walk_that_is_over_read_every_key(full: bool, first: bool, Ghost(from): Ghost<int>, Ghost(through): Ghost<int>)
{
    let next = walked(full, first);
    assert(next is Over ==> forall|key: int| 0 <= key ==> (first && key < from) || #[trigger] read(key, from, through, full));
}

/// A walk that finds no work goes on behind each full page and is over at the last one, however many pages it takes.
fn a_walk_of_several_pages_ends()
{
    let first = reads_on(true, false);
    let next = walked(true, first);
    let middle = reads_on(false, first);
    let again = walked(true, middle);
    let last = reads_on(false, middle);
    let end = walked(false, last);
    assert(next is On && again is On && end is Over);
}

/// A walk that began past the first key, or found work, goes back to the first.
fn a_walk_from_the_middle_starts_over()
{
    let end = walked(false, false);
    let whole = walked(false, true);
    assert(end is Again && whole is Over);
}

}
