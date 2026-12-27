//! What the row of a log retirement frees stays free, and nothing that can still be read is freed.

use super::log_retirement_step::{
    Edit, completed_trim, finish_edit, frontier, given_up_through, is_unreadable, key_is_gone, uncovered_cut_step,
};
use vstd::prelude::*;

verus! {

/// LOG-RETIREMENT-1: a record that is called unreadable has neither a key nor a copy in the recovery history. Records start
/// at one. `keys` is where the retired keys reach and `copy` where the oldest copy that is still owed begins.
fn an_unreadable_record_has_no_key_and_no_copy(keys: u64, copy: Option<u64>, at: u64) -> (out: bool)
    requires at >= 1,
    ensures out ==> at <= keys && (copy matches Some(first) ==> at < first),
{
    let through = frontier(keys, copy);
    is_unreadable(at, through)
}

/// LOG-RETIREMENT-2: two passes in either order give up at least what each of them alone gives up.
fn a_later_pass_takes_nothing_back(recorded: u64, first: Option<u64>, second: Option<u64>) -> (out: u64)
    ensures
        out >= recorded,
        first matches Some(end) ==> out >= end,
        second matches Some(end) ==> out >= end,
{
    let given_up = given_up_through(recorded, first);
    given_up_through(given_up, second)
}

/// LOG-RETIREMENT-3: a copy whose key is gone can be deleted at any later time too, as retired keys only reach further.
fn a_key_that_is_gone_stays_gone(end: u64, gone: u64, later: u64, whole: bool) -> (out: (bool, bool))
    requires gone <= later,
    ensures out.0 ==> out.1,
{
    (key_is_gone(end, gone, whole), key_is_gone(end, later, whole))
}

/// LOG-RETIREMENT-4: a changed trim needs both a complete receipt and a successful tagged write.
fn changed_trim_requires_both_receipts(through: u64, complete: bool, written: bool) -> (out: Option<u64>)
    ensures out == if complete && written { Some(through) } else { None },
{
    match completed_trim(through, complete) {
        Some(limit) => finish_edit(Edit::CompareAndSet(written), limit),
        None => None,
    }
}

/// LOG-RETIREMENT-5: when a completed trim needs no more key work, its entire cut is covered.
fn recorded_keys_cover_the_confirmed_trim(through: u64, gone: u64, complete: bool) -> (out: Option<u64>)
    ensures out == if complete && through <= gone { Some(through) } else { None },
{
    match completed_trim(through, complete) {
        Some(limit) => match uncovered_cut_step(gone, limit) {
            None => Some(limit),
            Some(_) => None,
        },
        None => None,
    }
}

}
