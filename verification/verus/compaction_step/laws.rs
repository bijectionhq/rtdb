use crate::account::{Accounted, Grants, Tally, granted};
use crate::decision_step::{Key, KeyAdvance, advance, before};
use crate::horizon_step::cell_closed_by_horizon;
use crate::row_date::{Place, of, place};
use vstd::prelude::*;

verus! {

pub proof fn strict_key_is_total(left: Key, right: Key)
    ensures
        !before(left, left),
        left != right <==> (before(left, right) || before(right, left)),
        before(left, right) ==> !before(right, left),
{
}

pub proof fn ordered_keys_are_transitive(first: Key, second: Key, third: Key)
    requires before(first, second), before(second, third),
    ensures before(first, third),
{
}

pub fn duplicate_leaves_the_prior_key_unchanged(key: Key) {
    let outcome = advance(Some(key), key);
    assert(outcome == KeyAdvance::DuplicateKey(key));
}

/// A merge drops a version only when each of its cells is closed. `horizon` is the last time before the first readable
/// one, so no read at a valid and a system time finds a closed cell current.
pub proof fn a_closed_cell_is_never_read(lower: int, upper: int, system_to: int, horizon: int, valid: int, system: int)
    requires cell_closed_by_horizon(lower, upper, system_to, horizon), horizon < system,
    ensures !(lower <= valid < upper && system < system_to),
{
}

/// `last_end` bounds each cell of the row (`event_step::recency`). A read at a valid and a system time from `floor` on that
/// finds one of them current also opens the file the row went to: the undated file, or a file whose date passes `floor`.
pub fn a_dated_row_is_never_skipped(
    last_end: i64, cohort: Option<i64>, end: Option<i64>, Ghost(cell): Ghost<(int, int)>, Ghost(floor): Ghost<int>,
)
    requires
        cell.0 <= last_end || cell.1 <= last_end,
        floor < cell.0,
        floor < cell.1,
{
    let dated = of(false, false, last_end, cohort);
    assert(dated is Some);
    if let Some(date) = dated {
        assert(floor < date);
        let to = place(date, end);
        assert(to is Dated ==> floor < end->Some_0);
    }
}

/// A rewrite of the receipt register settles only when it dropped no receipt for an erase. What is left out is past a
/// recorded floor, hidden by a birth's cut, read from another file, or replaced by a later receipt of the same key.
pub fn no_erase_drops_a_receipt(account: Accounted, tally: Tally, grants: Grants, held: Option<u64>) {
    let ghost counted = tally;
    let settled = account.settle(tally, grants.of_receipts(), held);
    assert(settled is Some ==> counted.masked == 0 && counted.marked == 0);
}

}
