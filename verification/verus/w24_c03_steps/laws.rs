//! Composition laws for the decisions of the six production callers.

use vstd::prelude::*;

verus! {

/// The one row that a page asks for past its size shows that more are left.
proof fn a_full_probe_shows_another_page(limit: usize)
    requires limit < usize::MAX,
    ensures
        pending_step::more(pending_step::probed(limit), limit),
        !pending_step::more(limit, limit),
{
}

/// A walk that takes no more than its room never holds more dues than it was asked for.
proof fn a_walk_never_overfills(limit: usize, found: usize, row: nat)
    requires found <= limit, row <= pending_step::taken(limit, found),
    ensures found + row <= limit,
{
}

/// An ended database fires no slot, and a suspended page of it shows no armed one either.
proof fn an_ended_database_has_no_timers(undone: bool, lower: Option<i64>, at: i64)
    ensures
        !pending_step::live(true, undone),
        !pending_step::due(at, pending_step::told(false, lower)),
{
}

/// A watermark that is taken at one head is taken at every later one.
proof fn a_watermark_survives_later_writes(cut: u64, head: u64, later: u64)
    requires head <= later, pending_step::resumes(true, cut, head, true),
    ensures pending_step::resumes(true, cut, later, true),
{
}

/// The bytes that lead from the start of a range to its end pass on the charge that the range was admitted under.
proof fn an_admitted_range_is_read_whole(start: u64, end: u64, received: usize, reserved: usize)
    requires
        read_reservation_step::span(start, end) == Some(reserved as u64),
        start + received == end,
    ensures read_reservation_step::whole(received, reserved),
{
}



/// A break that is over, or that another one followed, never counts for the one that was asked about.
proof fn only_the_same_break_stands(now: u64, asked: u64, lasted: u64)
    ensures leaving_step::still(Some((now, lasted)), asked) is Some <==> now == asked,
{
}



/// A member that moved to another address holds another seat.
proof fn a_moved_member_is_not_on_its_seat(tag: bool, instance: bool)
    ensures !control_step::seat(tag, instance, false),
{
}

}
