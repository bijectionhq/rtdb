//! Who gets a seat in the roster of the control pool, and which seats a write leaves out. Verus area `control_words`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lease that the roster shows for one node.
pub(super) struct HeldSeat {
    /// The caller names this registration.
    pub(super) named: bool,
    pub(super) expires_at_millis: i64,
}

/// Whether the caller's lease, or its withdrawal, may take the place of `held`. `names_one` says that the caller names a
/// registration. A caller without one is a new process, and it gets the seat of a lease that ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out is Write <==> match held {
        Some(seat) => if names_one { seat.named } else { seat.expires_at_millis <= now_millis },
        None => !names_one,
    },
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
pub(super) fn stays(expires_at_millis: i64, now_millis: i64) -> bool {
    expires_at_millis > now_millis
}
