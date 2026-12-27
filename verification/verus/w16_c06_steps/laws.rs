//! Composition laws for the decisions used by the six production callers.

use crate::{answer_step, config_step, gate_step, gate_step::Lease, restore_step, session_info_step, key_id_step};
use vstd::prelude::*;

verus! {

/// No custody can be constructed for a payload without any unit.
fn no_empty_protection() -> (out: bool)
    ensures !out,
{
    key_id_step::protected(std::collections::BTreeSet::<u64>::new()).is_some()
}

/// An unreadable attachment cannot stand for an absent cell or a list of zero units.
proof fn only_a_present_nonlist_is_unreadable(absent: bool, listed: bool)
    ensures key_id_step::cell_carries(absent, listed) is Unreadable <==> !absent && !listed,
{}

/// A name decides alone: the id of the connection does not make another name its user.
proof fn a_named_user_is_not_found_by_its_id(id: Option<i32>, own: i32)
    ensures
        !session_info_step::own_user(Some(false), id, own),
        session_info_step::own_user(None, Some(own), own),
        !session_info_step::own_user(None, None, own),
{
}

/// A developer listener is served only where its node may listen on the loopback address alone.
proof fn a_served_listener_is_local(named: bool, local: bool, pgwire: bool, served: bool, loopback: bool)
    requires
        config_step::listener_stand(named, local, pgwire, served) is Served,
        config_step::stays_local(local, loopback),
    ensures named && loopback && (pgwire ==> served),
{
}

/// The wait for an issuer ends at one mark in whichever order its publications left the slot.
proof fn an_owed_mark_ignores_the_order(held: Option<u64>, one: u64, other: u64)
    ensures gate_step::owed(Some(gate_step::owed(held, one)), other) == gate_step::owed(Some(gate_step::owed(held, other)), one),
{
}

/// A stream whose tail settled keeps no tail when more of it settles.
proof fn a_settled_stream_stays_settled(settled: u64, later: u64, sent: u64)
    requires !gate_step::tail(settled, sent), settled <= later,
    ensures !gate_step::tail(later, sent),
{
}

/// A lease that has no answer is treated like a standing one, and an ended one never stands again.
proof fn an_unanswered_lease_may_stand()
    ensures
        gate_step::may_stand(Lease::Unanswered) == gate_step::may_stand(Lease::Standing),
        !gate_step::may_stand(Lease::Ended),
{
}

/// A resume that one head admits admits no head at another version.
proof fn a_resume_rests_on_one_head(version: u64, other: u64, expected: u64, cold: bool)
    requires restore_step::stands_parked(version, expected, cold), other != version,
    ensures !restore_step::stands_parked(other, expected, cold),
{
}

/// A page that has room and allowance left always asks for a row, so it makes progress.
proof fn an_open_page_asks_for_a_row(limit: int, held: int, strict: bool, left: int)
    requires 0 <= held < limit, 0 < left,
    ensures answer_step::batch(limit, held, strict, left) >= 1,
{
}

/// A strict page never reads past its end.
proof fn a_strict_page_stops_at_its_end(limit: int, held: int, left: int)
    requires 0 <= held <= limit,
    ensures held + answer_step::batch(limit, held, true, left) <= limit,
{
}

/// The first window that a seek opens never loses, and one that cannot be counted never displaces it.
proof fn a_first_window_is_kept(counted: bool, dearer: bool)
    ensures !answer_step::loses(counted, false, dearer), answer_step::loses(false, true, dearer),
{
}

}
