use crate::production::{Comparison, consults, iid_tie, precedes, row_before};
use vstd::prelude::*;

verus! {

// LAW FTS-2-PENDING-TIE, moved to the order bound: a bound without an `_iid` covers every row at its key,
// so a cutoff row tied with it on the key never stops the run.
pub fn an_equal_key_without_a_bound_iid_never_stops(descending: bool, row: u128) {
    let stop = precedes(descending, Comparison::Equal, Some(row), None);
    assert(!stop);
}

// LAW FTS-2-UNREAD-TIE, moved to the order bound: a sort without an `_iid` tie column cannot order a key tie,
// so a cutoff row tied with the bound on the key never stops the run.
pub fn an_equal_key_without_a_tie_column_never_stops(descending: bool, bound: Option<u128>) {
    let stop = precedes(descending, Comparison::Equal, None, bound);
    assert(!stop);
}

pub fn a_strictly_earlier_iid_stops_on_an_equal_key(row: u128, bound: u128)
    requires row < bound,
{
    let ascending = precedes(false, Comparison::Equal, Some(row), Some(bound));
    let descending = precedes(true, Comparison::Equal, Some(bound), Some(row));
    assert(ascending && descending);
}

pub fn an_equal_or_later_iid_blocks_the_cutoff(earlier: u128, row: u128)
    requires earlier <= row,
{
    let ascending = precedes(false, Comparison::Equal, Some(row), Some(earlier));
    let descending = precedes(true, Comparison::Equal, Some(earlier), Some(row));
    assert(!ascending && !descending);
}

pub proof fn an_iid_bound_excludes_every_later_row_at_its_key(descending: bool, row: u128, bound: u128, unread: u128)
    requires
        row_before(descending, Comparison::Equal, Some(row), Some(bound)),
        if descending { unread <= bound } else { bound <= unread },
    ensures row_before(descending, Comparison::Equal, Some(row), Some(unread)),
{
}

pub fn a_later_key_never_stops(descending: bool, row: Option<u128>, bound: Option<u128>) {
    let stop = precedes(descending, Comparison::Greater, row, bound);
    assert(!stop);
}

// LAW FTS-2-EXHAUSTED, moved to the order bound: a cutoff row strictly before the bound's key stops the run.
pub fn an_earlier_key_always_stops(descending: bool, row: Option<u128>, bound: Option<u128>) {
    let stop = precedes(descending, Comparison::Less, row, bound);
    assert(stop);
}

pub fn a_short_run_never_consults(limit: usize, ordered: usize)
    requires ordered < limit,
{
    let short = consults(true, true, limit, ordered);
    let empty = consults(true, true, 0, ordered);
    assert(!short && !empty);
}

pub fn a_misdirected_or_incomparable_key_never_consults(limit: usize, ordered: usize) {
    let misdirected = consults(false, true, limit, ordered);
    let incomparable = consults(true, false, limit, ordered);
    assert(!misdirected && !incomparable);
}

pub fn a_misdirected_or_foreign_tie_column_never_breaks_ties(descending: bool) {
    let misdirected = iid_tie(descending, !descending, true);
    let foreign = iid_tie(descending, descending, false);
    assert(!misdirected && !foreign);
}

}
