use vstd::prelude::*;

use crate::member_step::{admits_client, admits_delegate, completes, cursor_fits, reads_at, stands, work, ActorKey, ClientClaim, Seat};
use crate::member_reply::{answers, routed, Reply};

verus! {

pub(crate) fn phases_round_trip(value: crate::member_step::Phase) {
    let tag = crate::member_step::phase_tag(value);
    let read = crate::member_step::phase(true, tag);
    let foreign = crate::member_step::phase(false, tag);
    assert(read == Some(value));
    assert(foreign is None);
}

/// A request that nobody admitted reads a member only with a delegation.
pub(crate) fn an_unknown_caller_needs_a_delegation(routed: bool) {
    let out = stands(false, routed, false);
    assert(out is Nowhere);
}

/// Neither authority reads a member without the right.
pub(crate) fn no_member_is_read_without_the_right(claim: ClientClaim, of_pool: bool, key: ActorKey)
    requires !claim.holds_right,
{
    let client = admits_client(claim);
    let delegate = admits_delegate(of_pool, false, key);
    assert(!client && !delegate);
}

/// A call goes through one peer at most.
pub(crate) fn a_peer_sends_no_call_on() {
    let out = reads_at(Seat::AtPeer, true);
    assert(!out);
}

/// The answer to an intake has neither hits nor a place to go on from.
pub(crate) fn an_intake_brings_no_hit(reply: Reply, scanned: u32, limit: usize) {
    let asked = work(None, 0, false, 1);
    assert(asked is Intake);
    if routed(reply, None, scanned, 0, limit) {
        assert(reply.hits == 0 && reply.next is End);
    }
}

/// A scan that answers goes on from another place than before, or it is at the end of the member.
pub(crate) fn a_scan_makes_progress(reply: Reply, ceiling: Option<u64>, limit: usize) {
    if answers(reply, ceiling, limit) {
        assert(reply.next is End || reply.next is Further);
    }
}

/// A cursor that still takes members in scans none of them, so the page that it gives is not the last.
pub(crate) fn no_page_is_last_before_every_intake(members: usize, most: usize, intaken: usize, current: usize, visits: u32, rows: u32)
    requires intaken < members,
{
    if cursor_fits(members, most, intaken, current, false) {
        let last = completes(current, members, visits, rows);
        assert(!last);
    }
}

}
