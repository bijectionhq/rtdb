//! Who gets a seat in the roster of the control pool, and which seats a write leaves out. Verus area `control_words`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lease that the roster shows for one node.
// lean-link: control_words
pub(super) struct HeldSeat {
    /// The caller names this registration.
    pub(super) named: bool,
    pub(super) expires_at_millis: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: control_words = RTDB.Cell.Membership.controlRegistrationApplies
pub(super) open spec fn seat_admitted(held: Option<HeldSeat>, names_one: bool, now_millis: i64) -> bool {
    match held {
        None => !names_one,
        Some(seat) => if names_one { seat.named } else { seat.expires_at_millis <= now_millis },
    }
}

}

/// Whether the caller's lease, or its withdrawal, may take the place of `held`. `names_one` says that the caller names a
/// registration. A caller without one is a new process, and it gets the seat of a lease that ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out is Write <==> seat_admitted(held, names_one, now_millis),
))]
pub(super) fn seating<R>(held: Option<HeldSeat>, names_one: bool, now_millis: i64) -> Ruling<(), R> {
    let free = match held {
        Some(seat) if names_one => seat.named,
        Some(seat) => seat.expires_at_millis <= now_millis,
        None => !names_one,
    };
    if free { Ruling::Write(()) } else { Ruling::Keep }
}

/// Whether the lease of another node stays in the roster that is written at `now_millis`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (expires_at_millis > now_millis)))]
// lean-link: control_words = RTDB.Cell.Membership.liveMatch
pub(super) fn stays(expires_at_millis: i64, now_millis: i64) -> bool {
    expires_at_millis > now_millis
}

/// Whether the member read at the exact node key still holds its logs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match expires {
    None => false,
    Some(expiry) => now < expiry,
}))]
// lean-link: control_words = RTDB.Cell.Membership.liveMatch
pub(super) fn lease_held(expires: Option<i64>, now: i64) -> bool {
    match expires {
        None => false,
        Some(expiry) => stays(expiry, now),
    }
}

/// The settled exit or operator statement must name this node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match named {
    Some(own) => own,
    None => false,
}))]
// lean-link: control_words = RTDB.Cell.Membership.logAuthority
pub(super) fn settled_for_node(named: Option<bool>) -> bool {
    matches!(named, Some(true))
}

/// A published checkpoint subsumes the delta at its own version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match version {
    None => false,
    Some(entry) => entry <= floor,
}))]
// lean-link: control_words = RTDB.Cell.Membership.retireDelta
pub(super) fn retire_delta(version: Option<u64>, floor: u64) -> bool {
    match version {
        None => false,
        Some(entry) => entry <= floor,
    }
}

/// Keep every shard of the checkpoint from which a reader can still start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match version {
    None => false,
    Some(view) => view < floor,
}))]
// lean-link: control_words = RTDB.Cell.Membership.retireCheckpoint
pub(super) fn retire_checkpoint(version: Option<u64>, floor: u64) -> bool {
    match version {
        None => false,
        Some(view) => view < floor,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_lease_stops_protecting_logs_exactly_when_a_new_registration_can_take_the_seat() {
        assert!(!lease_held(None, i64::MIN));
        for now in [i64::MIN, 19, 20, i64::MAX] {
            let held = Some(HeldSeat { named: false, expires_at_millis: 20 });
            let written = matches!(seating::<()>(held, false, now), Ruling::Write(()));
            assert_eq!(lease_held(Some(20), now), now < 20);
            assert_eq!(written, !lease_held(Some(20), now));
        }
    }
}
