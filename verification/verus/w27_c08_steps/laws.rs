//! What the steps give together, in the order that their callers take them.

use crate::{lex, ranges_step, submission_step, tenure_step, typed_cell_step};
use crate::tenure_step::Repair;
use vstd::prelude::*;

verus! {

pub open spec fn has(lo: Seq<u8>, hi: Seq<u8>, key: Seq<u8>) -> bool {
    !lex::before(key, lo) && (hi.len() == 0 || lex::before(key, hi))
}

pub open spec fn joined_end(end: Seq<u8>, hi: Seq<u8>) -> Seq<u8> {
    if ranges_step::passes(end, hi) { hi } else { end }
}

/// Two ranges that meet become one that holds the keys of both and no other.
proof fn a_joined_range_holds_what_the_two_held(first: Seq<u8>, end: Seq<u8>, lo: Seq<u8>, hi: Seq<u8>, key: Seq<u8>)
    requires !lex::before(lo, first), ranges_step::meets(end, lo),
    ensures has(first, joined_end(end, hi), key) == (has(first, end, key) || has(lo, hi, key)),
{
    if has(first, end, key) && ranges_step::passes(end, hi) && hi.len() != 0 {
        lex::transitive(key, end, hi);
    }
    if has(lo, hi, key) {
        lex::chained(first, lo, key);
        if !ranges_step::passes(end, hi) && end.len() != 0 {
            lex::leads(key, hi, end);
        }
    }
    if has(first, joined_end(end, hi), key) && !(has(first, end, key)) {
        lex::chained(lo, end, key);
    }
}

/// Two ranges that do not meet leave out the end of the first, so no single range holds the keys of both and no other.
proof fn ranges_that_do_not_meet_leave_a_gap(first: Seq<u8>, end: Seq<u8>, lo: Seq<u8>, hi: Seq<u8>)
    requires !ranges_step::meets(end, lo),
    ensures !(has(first, end, end)), !(has(lo, hi, end)),
{
    lex::order(end, end);
}

/// A fire that failed leaves a page to read, whatever was owed before it.
proof fn a_failed_fire_owes_a_page<T>(held: Repair<T>, at: T)
    ensures tenure_step::pages(false, tenure_step::fired(held, Some(at))),
{
}

/// Neither a fire nor a merge drops a page that is owed.
proof fn no_act_drops_an_owed_page<T>(held: Repair<T>, fire: Option<T>, merge: Option<T>)
    requires !(held is Settled),
    ensures !(tenure_step::merged(tenure_step::fired(held, fire), merge) is Settled),
{
}

/// After a complete listing no page is due only where nothing changed under it and nothing has to be tried again.
proof fn only_a_quiet_listing_settles<T>(again: bool, changed: bool, at: T)
    ensures tenure_step::pages(false, tenure_step::listed(again, changed, at)) == (again || changed),
{
}

/// A tenure under pressure reads no page, whatever its acts left owed.
proof fn a_sweep_reads_no_page<T>(held: Repair<T>, retry: Option<T>)
    ensures !tenure_step::pages(true, tenure_step::merged(held, retry)),
{
}

/// An instant whose unit does not convert is told as a bad cell, never as a row without an end.
fn an_end_beyond_micros_is_refused(cell: u64, error: u8) -> (out: Result<Option<i64>, u64>)
    ensures out == Err::<Option<i64>, u64>(cell),
{
    typed_cell_step::told_end(cell, typed_cell_step::ticks(Err::<i64, u8>(error)))
}

/// A document that fits with its charge fits for every smaller one, and the smaller one is charged no more.
fn a_smaller_document_costs_no_more(small: usize, large: usize) -> (out: (Option<usize>, Option<usize>))
    requires small <= large,
    ensures out.1 matches Some(most) ==> out.0 matches Some(bytes) && bytes <= most,
{
    (submission_step::metadata_charge(small), submission_step::metadata_charge(large))
}

}
