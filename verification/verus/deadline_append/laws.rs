// What a deadline append does after an answer (`rtdb_writer` `DeadlineWriter::append_group`, `settle_reservation`).
use crate::append_step::{AfterCompare, AfterFailure, Compared, after_compare, after_failure};
use vstd::prelude::*;

verus! {

/// Keepers that refuse a group are not asked again on the same segment, however they refuse it.
pub fn a_sent_group_is_never_sent_again(busy: bool, definite: bool)
{
    let step = after_failure(true, busy, definite);
    assert(!(step is Again));
}

/// A reservation whose append a keeper may hold is neither cancelled nor reported as not applied.
pub fn a_group_that_a_keeper_may_hold_stays_unknown(sent: bool, busy: bool)
{
    let step = after_failure(sent, busy, false);
    assert(step is Unknown);
}

/// The end of the database does not stand for the settlement of an append that the keepers acknowledged.
pub fn an_acknowledged_append_is_settled_only_by_the_head(answer: Compared)
{
    let step = after_compare(answer, false);
    assert(step is Done ==> answer is Settled);
}

}
