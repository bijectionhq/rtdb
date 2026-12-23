// The row expiry due of an open database (`rtdb_writer` `ExpiryInvitation`).
use crate::invitation_step::{Invited, ahead, fired, seat_owes, writer_owes};
use vstd::prelude::*;

verus! {

/// A writer that knows no expiry appends its first expiring row over a due that is ahead, or over an arm that failed.
pub fn the_first_expiring_row_leaves_a_due(invited: Invited, row: i64, now: i64)
    requires now < i64::MAX,
{
    match writer_owes(invited, None, row, now) {
        Some(at) => { assert(ahead(Invited::At(at), now)); }
        None => { assert(ahead(invited, now) || invited is Unanswered); }
    }
}

/// A fire that meets the arm of an append on its way keeps the due.
pub fn a_fire_keeps_the_due_of_an_append_on_its_way(invited: Invited, row: i64, now: i64)
    requires now < i64::MAX,
{
    if let Some(at) = writer_owes(invited, None, row, now) {
        let again = fired(Invited::At(at), None, now);
        assert(again == Some(at));
    }
}

/// A row behind a due that is ahead writes nothing.
pub fn a_standing_due_costs_no_write(at: i64, next: Option<i64>, row: i64, now: i64)
    requires now < at,
{
    let owed = writer_owes(Invited::At(at), next, row, now);
    assert(owed is None);
}

/// A visit of the seat makes up for an arm that got no answer.
pub fn a_visit_makes_up_for_a_failed_arm(next: i64, now: i64) {
    let owed = seat_owes(Invited::Unanswered, next, now);
    assert(owed is Some);
}

}
