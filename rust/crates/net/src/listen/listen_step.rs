//! What a listener does with a connection: it serves, refuses or closes it, and it ends one whose peer lets it wait.
//!
//! Every client of this process comes in through [`super::Listening`], which asks these steps and does the I/O around them.
//! `verification/verus/listen_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a connection that was accepted.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: listener_wait
pub enum Arrival {
    /// It takes a place.
    Serve,
    /// It takes one of the places in which a client is told that none is free.
    Refuse,
    /// It is closed without a word.
    Close,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: listener_wait = RTDB.Trust.ListenerWait.byOccupancy
pub open spec fn arrival(serving: u64, refusing: u64, places: u64) -> Arrival {
    if serving < places { Arrival::Serve } else if refusing < places { Arrival::Refuse } else { Arrival::Close }
}

// lean-link: listener_wait = RTDB.Trust.ListenerWait.byAvailability
pub open spec fn permit_arrival(places: u64, service: u64, refusal: u64) -> Arrival {
    if places == 0 { Arrival::Close }
    else if service > 0 { Arrival::Serve }
    else if refusal > 0 { Arrival::Refuse }
    else { Arrival::Close }
}

/// Since when a peer lets the listener wait, after one more try at `now`.
// lean-link: listener_wait = RTDB.Trust.ListenerWait.since
pub open spec fn waits_since(before: Option<u64>, waits: bool, now: u64) -> Option<u64> {
    if !waits { None } else if before is Some { before } else { Some(now) }
}

// lean-link: listener_wait = RTDB.Trust.ListenerWait.expired
pub open spec fn late(since: Option<u64>, now: u64, limit: u64) -> bool {
    since matches Some(start) && now - start >= limit
}

// lean-link: listener_wait = RTDB.Trust.ListenerWait.sameProtocol
pub open spec fn same_protocol_spec(left: Seq<u8>, right: Seq<u8>) -> bool {
    left == right
}

pub open spec fn protocol_names(allowed: Seq<Vec<u8>>) -> Seq<Seq<u8>> {
    Seq::new(allowed.len(), |i: int| allowed[i]@)
}

// lean-link: listener_wait = RTDB.Trust.ListenerWait.protocolAccepted
pub open spec fn permits_alpn_spec(allowed: Seq<Seq<u8>>, negotiated: Option<Seq<u8>>) -> bool {
    allowed.len() == 0 || match negotiated {
        None => false,
        Some(protocol) => allowed.contains(protocol),
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Defaults {
    pub(super) places: usize,
    pub(super) handshake_ms: u64,
    pub(super) unread_ms: u64,
    pub(super) initial_ms: u64,
    pub(super) maximum_ms: u64,
}

/// One scale for all four limits, before the listener converts them into durations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.places == 256,
        out.handshake_ms == 10000 && out.unread_ms == 120000,
        out.initial_ms == 10 && out.maximum_ms == 1000,
))]
pub(super) fn defaults() -> Defaults {
    Defaults { places: 256, handshake_ms: 10_000, unread_ms: 120_000, initial_ms: 10, maximum_ms: 1_000 }
}

/// Service and refusal pools share the same nonzero capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, configured == 0 ==> out == 1, configured > 0 ==> out == configured,
))]
pub(super) fn capacity(configured: usize) -> usize {
    if configured == 0 { 1 } else { configured }
}

/// Time charged against a pending alarm, even if a clock sample goes backwards.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures now < since ==> out == 0, now >= since ==> out + since == now,
))]
pub(super) fn elapsed(since: u64, now: u64) -> u64 {
    if now < since { 0 } else { now - since }
}

/// The occupied places in one of the listener's two permit pools.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= places,
        available <= places ==> out + available == places,
        available > places ==> out == 0,
))]
pub(super) fn occupied(places: u64, available: u64) -> u64 {
    if available > places { 0 } else { places - available }
}

/// Project a duration into the listener clock without wrapping a long wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures nanos <= u64::MAX as u128 ==> out as u128 == nanos,
        nanos > u64::MAX as u128 ==> out == u64::MAX,
))]
pub(super) fn clock_nanos(nanos: u128) -> u64 {
    if nanos > u64::MAX as u128 { u64::MAX } else { nanos as u64 }
}

/// What becomes of a new connection while `serving` are served and `refusing` are told that no place is free.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == arrival(serving, refusing, places)))]
pub(super) fn admit(serving: u64, refusing: u64, places: u64) -> Arrival {
    if serving < places {
        Arrival::Serve
    } else if refusing < places {
        Arrival::Refuse
    } else {
        Arrival::Close
    }
}

/// Service has priority. Even a stale excess count cannot create a place in a zero-capacity pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == permit_arrival(places, service, refusal),
        out is Serve <==> places > 0 && service > 0,
        out is Refuse <==> places > 0 && service == 0 && refusal > 0,
        out is Close <==> places == 0 || (service == 0 && refusal == 0),
))]
pub(super) fn from_permits(places: u64, service: u64, refusal: u64) -> Arrival {
    admit(occupied(places, service), occupied(places, refusal), places)
}

/// Keeps the first instant of a wait. Only a peer that did its part ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == waits_since(before, waits, now)))]
pub(super) fn waiting(before: Option<u64>, waits: bool, now: u64) -> Option<u64> {
    if !waits {
        return None;
    }
    match before {
        Some(start) => Some(start),
        None => Some(now),
    }
}

/// Whether a wait has lasted for `limit`, and its connection ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == late(since, now, limit)))]
pub(super) fn overdue(since: Option<u64>, now: u64, limit: u64) -> bool {
    match since {
        Some(start) => now >= start && now - start >= limit,
        None => false,
    }
}

/// How the listener must handle its timer after recording progress.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Alarm {
    Cancel,
    Expire,
    Arm(u64),
}

/// Only a pending wait before its deadline needs a timer. Deduct time already spent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Cancel) <==> (since is None),
        (out is Expire) <==> late(since, now, limit),
        out matches Alarm::Arm(spent) ==> match since {
            Some(start) => if now < start { spent == 0 } else { spent + start == now && spent < limit },
            None => false,
        },
))]
pub(super) fn alarm(since: Option<u64>, now: u64, limit: u64) -> Alarm {
    match since {
        None => Alarm::Cancel,
        Some(start) => {
            if overdue(since, now, limit) {
                Alarm::Expire
            } else {
                Alarm::Arm(elapsed(start, now))
            }
        }
    }
}

/// Decide the next wait and timer together, so progress at the deadline cancels the old alarm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == waits_since(before, pending, now),
        (out.1 is Cancel) <==> !pending,
        (out.1 is Expire) <==> pending && late(waits_since(before, true, now), now, limit),
        out.1 matches Alarm::Arm(spent) ==> pending && match before {
            Some(start) => if now < start { spent == 0 } else { spent + start == now && spent < limit },
            None => spent == 0 && limit > 0,
        },
))]
pub(super) fn after_poll(before: Option<u64>, pending: bool, now: u64, limit: u64) -> (Option<u64>, Alarm) {
    let since = waiting(before, pending, now);
    (since, alarm(since, now, limit))
}

/// An unrestricted listener needs no ALPN. Otherwise one configured protocol must match byte for byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == permits_alpn_spec(protocol_names(allowed@), match negotiated {
            None => None,
            Some(protocol) => Some(protocol@),
        }),
        out <==> allowed@.len() == 0 || match negotiated {
            None => false,
            Some(protocol) => exists|i: int| 0 <= i < allowed@.len() && (#[trigger] allowed@[i])@ == protocol@,
        },
))]
#[allow(clippy::indexing_slicing, reason = "The loop stays below the protocol count.")]
pub(super) fn permits_alpn(allowed: &[Vec<u8>], negotiated: Option<&[u8]>) -> bool {
    if allowed.is_empty() {
        return true;
    }
    let protocol = match negotiated {
        Some(protocol) => protocol,
        None => return false,
    };
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            negotiated == Some(protocol),
            0 < allowed@.len(),
            at <= allowed@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] allowed@[i])@ != protocol@,
        decreases allowed@.len() - at,
    ))]
    while at < allowed.len() {
        if same_protocol(allowed[at].as_slice(), protocol) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(allowed@[at as int]@ == protocol@);
                assert(protocol_names(allowed@)[at as int] == protocol@);
                assert(protocol_names(allowed@).contains(protocol@));
            }
            return true;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let names = protocol_names(allowed@);
        assert forall|i: int| 0 <= i < names.len() implies #[trigger] names[i] != protocol@ by {
            assert(allowed@[i]@ != protocol@);
        }
        assert(!names.contains(protocol@));
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == same_protocol_spec(left@, right@),
    out == (left@ == right@),
))]
#[allow(clippy::indexing_slicing, reason = "Both protocols have the same length and the index stays below it.")]
fn same_protocol(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(),
            left@.len() == right@.len(),
            forall|k: int| 0 <= k < i ==> left@[k] == right@[k],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}
