//! Composition laws for the decisions used by the production callers. Those of the settler stand beside its step, whose
//! types no other module sees.

use crate::{cohort_step, jwt_step, merge_step, page_step, resolution_step, rounds_step, row_step, yearly_step};
use vstd::prelude::*;

verus! {

/// Whatever row follows in a cohort that has an erase, it is hidden, and the calculator goes on with the time it has.
proof fn an_erase_hides_every_later_row(held: resolution_step::Cohort, erase: bool, at: i64)
    requires held.erased,
    ensures
        row_step::turned(cohort_step::route(held.erased, erase)) is Hidden,
        !merge_step::restart(held, at),
{
}

/// The only row that stays as a marker is an erase that no other one hides.
proof fn only_a_first_erase_is_marked(erased: bool, erase: bool)
    ensures row_step::turned(cohort_step::route(erased, erase)) is Mark <==> (erase && !erased),
{
}

/// A day that a month has, counted from either side, is one of its days, and -1 is the last.
proof fn a_named_day_lies_in_its_month(day: int, length: int)
    requires 1 <= length, 1 <= day <= length || -length <= day <= -1,
    ensures
        1 <= yearly_step::named(day, length) <= length,
        yearly_step::named(-1, length) == length,
{
}

/// Going back from a day by `since` reaches the weekday, within one week.
proof fn the_way_back_reaches_the_weekday(on: int, weekday: int)
    ensures
        0 <= yearly_step::since(on, weekday) < 7,
        (on - yearly_step::since(on, weekday) - weekday) % 7 == 0,
{
}

/// A field that a key leaves out never makes an allowed key refused.
proof fn silence_never_refuses_a_key(said: jwt_step::KeyUse)
    requires jwt_step::allows(said),
    ensures
        jwt_step::allows(jwt_step::KeyUse { algorithm: None, ..said }),
        jwt_step::allows(jwt_step::KeyUse { purpose: None, ..said }),
        jwt_step::allows(jwt_step::KeyUse { operations: None, ..said }),
{
}

/// A round is asked exactly if somebody chose its nonce, so an absent and a zero nonce say the same.
proof fn an_absent_nonce_is_a_zero_one()
    ensures
        rounds_step::chosen(None) == rounds_step::chosen(Some(true)),
        rounds_step::chosen(Some(false)),
{
}

/// The cursor of a page lies in the kept history, and the next page reads on from it.
proof fn a_kept_cursor_reads_on(after: u64, floor: u64, head: u64)
    requires floor <= after <= head,
    ensures page_step::planned(Some((true, after)), floor, head) == page_step::Plan::Read(after),
{
}

/// Once the floor has passed a cursor, no later floor lets it read.
proof fn a_retired_cursor_stays_retired(after: u64, floor: u64, later: u64, head: u64)
    requires after < floor <= later,
    ensures page_step::judgement(true, after, later, head) == Some(page_step::Refusal::Retired),
{
}

}
