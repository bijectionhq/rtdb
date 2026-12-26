//! Consequences of combining the production decisions.

use vstd::prelude::*;

verus! {


proof fn a_silent_store_needs_no_signed_absence(silent: bool)
    ensures lost_end_step::reported(silent, !silent),
{
}

proof fn different_hex_digits_remain_distinct(a: int, b: int)
    requires 0 <= a < b < 16,
    ensures lost_end_step::digit(a) < lost_end_step::digit(b),
{
}



proof fn a_contextual_page_keeps_its_native_detail(continues: bool, native: bool, code: i32)
    requires status_step::contextual(continues, native),
    ensures status_step::foreign(native, code) == None::<i32>,
{
}

proof fn an_unknown_completion_never_becomes_a_conflict()
    ensures
        !status_step::collision(2),
        status_step::kind(2) == status_step::Failure::End(status_step::End::Unknown),
{
}



proof fn a_caught_up_follower_meets_every_lag_limit(head: u64, through: u64, limit: u64)
    requires head <= through,
    ensures handoff_step::within(handoff_step::behind(head, through) as u64, limit),
{
}

proof fn a_moved_writer_cannot_claim_a_seat(version: u64, epoch: u64, writer: u64)
    requires epoch != writer,
    ensures !handoff_step::eligible(Some(handoff_step::stationary(version, epoch, version, writer))),
{
}

}
