//! Laws over the steps of a call's deadline, its path, a wakeup, a forwarded request and a router pass.

use crate::{deadline_step, wakeup_step, router_pass_step, router_step, transaction_step};
use vstd::prelude::*;

verus! {

/// One time has the same length in hours, in minutes and in seconds.
proof fn an_hour_is_its_minutes_and_its_seconds(hours: int)
    ensures
        deadline_step::stated_nanos(72, hours) == deadline_step::stated_nanos(77, 60 * hours),
        deadline_step::stated_nanos(77, 60 * hours) == deadline_step::stated_nanos(83, 3_600 * hours),
{
}

/// Every timeout in seconds or less than seconds is one that a call can have.
proof fn only_minutes_and_hours_are_too_long(unit: u8, amount: u64)
    requires deadline_step::unit_known(unit), deadline_step::stated_nanos(unit, amount as int) > deadline_step::longest_nanos(),
    ensures unit == 72 || unit == 77,
{
}

/// The service that a path names ends before its method starts, so no byte is read as both.
proof fn a_service_ends_before_its_method(path: Seq<u8>, end: int, start: int)
    requires router_step::ends_service(path, end), router_step::starts_method(path, start),
    ensures end < start,
{
    if start <= end {
        assert(path[end] != 47);
    }
}

/// The node's statement time limits every method that may write.
proof fn what_may_write_is_limited(method: router_step::Method)
    requires router_step::writes(method),
    ensures router_step::statement(method),
{
}

/// The wake that a wakeup writes is read as one, and its payload never is.
proof fn a_wakeup_wakes_by_its_first_row_only(id: Seq<u8>)
    requires id.len() == 16,
    ensures
        wakeup_step::wakes(wakeup_step::row_of(wakeup_step::Kind::Wake, id)),
        !wakeup_step::wakes(wakeup_step::row_of(wakeup_step::Kind::Payload, id)),
{
}

/// The id of a row gives back the identity of its wakeup.
proof fn a_row_names_its_wakeup(kind: wakeup_step::Kind, id: Seq<u8>)
    ensures wakeup_step::row_of(kind, id).subrange(1, wakeup_step::row_of(kind, id).len() as int) == id,
{
    assert(wakeup_step::row_of(kind, id).subrange(1, wakeup_step::row_of(kind, id).len() as int) =~= id);
}

/// A request without a visibility is one that was admitted to every row, as is one with an unrestricted one.
proof fn no_visibility_is_an_unrestricted_one()
    ensures
        !transaction_step::restricts(None),
        !transaction_step::restricts(Some(true)),
        transaction_step::restricts(Some(false)),
{
}

/// Changing a receipt namespace cannot alter the explicit visibility that governs a decision.
fn receipt_names_do_not_change_visibility(first: u64, second: u64, explicit: u64, unrestricted: u64) {
    let a = transaction_step::local_admission(Some(first), Some(explicit), unrestricted);
    let b = transaction_step::local_admission(Some(second), Some(explicit), unrestricted);
    assert(a == Some((Some(first), explicit)));
    assert(b == Some((Some(second), explicit)));
}

/// A scoped write without explicit authority must use the scope it was given.
fn absent_visibility_inherits_the_exact_scope(labels: u64) {
    let fallback = transaction_step::scoped_visibility(None::<u64>, labels);
    assert(fallback == transaction_step::ScopedVisibility::<u64, u64>::FromScope(labels));
}

/// Every place comes first in some turn, so none is always behind one that fails.
proof fn every_place_comes_first(place: int, places: int)
    requires 0 <= place < places,
    ensures router_pass_step::first_place(place, places) == place,
{
    vstd::arithmetic::div_mod::lemma_small_mod(place as nat, places as nat);
}

/// A pass whose time ended before its work is followed soon by another one.
proof fn a_late_pass_is_followed(worked: bool, unfinished: bool)
    ensures router_pass_step::soon(worked, router_pass_step::left(unfinished, false, true)),
{
}

}
