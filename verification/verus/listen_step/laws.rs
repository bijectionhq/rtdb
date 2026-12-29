// The places of a listener and the patience it has with a peer (`rtdb_net::listen::Listening`).
use crate::listen_step::{
    Alarm, Arrival, admit, after_poll, arrival, capacity, defaults, elapsed, from_permits, late,
    occupied, overdue, permits_alpn, protocol_names, waiting, waits_since,
};
use vstd::prelude::*;

verus! {

/// Two restricted listeners with disjoint protocol lists cannot both accept one handshake.
pub fn disjoint_protocol_lists(left: &[Vec<u8>], right: &[Vec<u8>], negotiated: Option<&[u8]>)
    requires
        left@.len() > 0, right@.len() > 0,
        forall|name: Seq<u8>| #[trigger] protocol_names(left@).contains(name)
            ==> !protocol_names(right@).contains(name),
{
    let first = permits_alpn(left, negotiated);
    let second = permits_alpn(right, negotiated);
    if let Some(protocol) = negotiated {
        if first {
            assert(protocol_names(left@).contains(protocol@));
            assert(!protocol_names(right@).contains(protocol@));
        }
    }
    assert(!(first && second));
}

/// Charging time twice at two successive polls still leaves the original deadline.
pub fn retry_keeps_one_deadline(start: u64, first: u64, second: u64, limit: u64)
    requires start <= first <= second, first < start + limit,
{
    let (active, before) = after_poll(Some(start), true, first, limit);
    let (continued, later) = after_poll(active, true, second, limit);
    assert(active == Some(start) && continued == active);
    assert(before is Arm);
    assert(later is Expire <==> second >= start + limit);
    if let (Alarm::Arm(a), Alarm::Arm(b)) = (before, later) {
        assert(a <= b && b - a == second - first);
        assert(second + (limit - b) == first + (limit - a));
    }
}

/// A pending retry at the original deadline expires, but progress there grants the next write a fresh interval.
pub fn progress_at_deadline(start: u64, now: u64, limit: u64)
    requires start + limit == now, limit > 0,
{
    let (first, _) = after_poll(None, true, start, limit);
    let (_, retry) = after_poll(first, true, now, limit);
    let (cleared, progress) = after_poll(first, false, now, limit);
    let (fresh, next) = after_poll(cleared, true, now, limit);
    assert(retry is Expire);
    assert(progress is Cancel);
    assert(fresh == Some(now) && next == Alarm::Arm(0));
}

/// Until the deadline, a monotonic sample leaves exactly the unspent alarm budget.
pub fn alarm_budget(since: u64, now: u64, limit: u64)
    requires since <= now,
{
    let spent = elapsed(since, now);
    let expired = overdue(Some(since), now, limit);
    assert(expired <==> spent >= limit);
    if !expired {
        let left = limit - spent;
        assert(left > 0 && now + left == since + limit);
    }
}

/// The two default pools cannot be confused, and each wait has a nonzero budget.
pub fn default_listener() {
    let limits = defaults();
    let places = capacity(limits.places) as u64;
    let first = from_permits(places, places, places);
    let full = from_permits(places, 0, places);
    let exhausted = from_permits(places, 0, 0);
    assert(first is Serve && full is Refuse && exhausted is Close);
    assert(0 < limits.initial_ms < limits.maximum_ms < limits.handshake_ms < limits.unread_ms);
}

/// Excess permits in either pool have the same effect as a completely free pool.
pub fn excess_permits_saturate(places: u64, service: u64, refusal: u64) {
    let raw = from_permits(places, service, refusal);
    let capped = from_permits(
        places,
        if service > places { places } else { service },
        if refusal > places { places } else { refusal },
    );
    assert(raw == capped);
}

/// Relate the two semaphore observations to the decision at the point of admission.
pub fn free_permits_select_arrival(places: u64, service: u64, refusal: u64)
    requires service <= places, refusal <= places,
{
    let serving = occupied(places, service);
    let refusing = occupied(places, refusal);
    let decision = from_permits(places, service, refusal);
    let direct = admit(serving, refusing, places);
    assert(decision == direct);
    match decision {
        Arrival::Serve => { assert(service > 0 && serving + 1 <= places); }
        Arrival::Refuse => { assert(service == 0 && refusal > 0 && refusing + 1 <= places); }
        Arrival::Close => { assert(service == 0 && refusal == 0); }
    }
}

/// No more connections are served, or told that no place is free, than there are places.
pub fn places_are_never_exceeded(serving: u64, refusing: u64, places: u64)
    requires serving <= places, refusing <= places,
{
    match admit(serving, refusing, places) {
        Arrival::Serve => { assert(serving + 1 <= places); }
        Arrival::Refuse => { assert(refusing + 1 <= places); }
        Arrival::Close => { assert(serving == places && refusing == places); }
    }
}

/// A free place is given to whoever comes.
proof fn a_free_place_serves(serving: u64, refusing: u64, places: u64)
    requires serving < places,
    ensures arrival(serving, refusing, places) is Serve,
{
}

/// The wait after tries at these instants, at each of which the peer let the listener wait.
#[verifier::opaque]
spec fn waited(before: Option<u64>, tries: Seq<u64>) -> Option<u64>
    decreases tries.len(),
{
    if tries.len() == 0 { before } else { waits_since(waited(before, tries.drop_last()), true, tries.last()) }
}

/// However often it is tried, a wait counts from its first instant.
proof fn a_wait_keeps_its_start(start: u64, tries: Seq<u64>)
    ensures waited(Some(start), tries) == Some(start),
    decreases tries.len(),
{
    reveal(waited);
    if tries.len() > 0 { a_wait_keeps_its_start(start, tries.drop_last()); }
}

/// So a peer that takes nothing holds its place for no longer than the limit.
proof fn a_peer_that_does_nothing_ends(start: u64, tries: Seq<u64>, now: u64, limit: u64)
    requires now >= start + limit,
    ensures late(waited(Some(start), tries), now, limit),
{
    a_wait_keeps_its_start(start, tries);
}

/// A peer that did its part has its whole patience again.
pub fn a_peer_that_goes_on_stays(before: Option<u64>, now: u64, later: u64, limit: u64)
    requires now <= later < now + limit,
{
    let none = waiting(before, false, now);
    let ended = overdue(none, later, limit);
    assert(!ended);
    let begun = waiting(none, true, now);
    let ended = overdue(begun, later, limit);
    assert(!ended);
}

}
