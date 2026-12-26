//! Whether a key lease still runs, over nanoseconds on the lease clock.
//!
//! A lease ends one term after the clock read before the key was read, and the instant at which it ends is no longer in it.
//! So no use of the key comes a full term after its retirement, whenever the read answered. Every cache, reader and sealer
//! of this crate asks [`super::leases::runs`], which takes this step.
//!
//! The Verus area `lease_step` proves it, and the link area of the same name binds it to Lean
//! `RTDB.Erase.KeyringLease.Lease.holds` and shows that a lease that runs is a usable copy of
//! `RTDB.Erase.SegmentKeyCopies`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: lease_step = RTDB.Erase.KeyringLease.openerLimits
pub(super) open spec fn opener_limits(own: nat, opener: nat) -> bool { opener < own }

// lean-link: lease_step = RTDB.Erase.KeyringLease.coversArrival
pub(super) open spec fn covers_arrival(asked: nat, finished: nat) -> bool { asked <= finished }

// lean-link: lease_step = RTDB.Erase.KeyringLease.hasMargin
pub(super) open spec fn has_margin(now: nat, until: nat, half: nat) -> bool { now + half < until }

/// A lease that ends at `until` runs at `now`.
// lean-link: lease_step = RTDB.Erase.KeyringLease.Lease.holds
pub(super) open spec fn running(now: nat, until: nat) -> bool { now < until }

} // verus!

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == running(now as nat, until as nat)))]
pub(super) fn is_running(now: u128, until: u128) -> bool { now < until }

/// The end of a lease whose key was opened by another leased key: no later than the end of the opener's lease. Without this
/// the terms add up, and a key outlives the destruction of its opener by two of them.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if opener < own { parent } else { lease }),
    out == (if opener_limits(own as nat, opener as nat) { parent } else { lease }),
))]
pub(super) fn ends_by<T>(own: u128, opener: u128, lease: T, parent: T) -> T {
    if opener < own { parent } else { lease }
}

/// Whether a lease that ends at `until` leaves enough time to open a key that is leased itself: more than half a term. A
/// shorter one is renewed first.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (running(now as nat, until as nat) && until - now > term / 2),
    out == has_margin(now as nat, until as nat, (term / 2) as nat),
))]
pub(super) fn opens_another(now: u128, until: u128, term: u128) -> bool { now < until && until - now > term / 2 }

/// A failed renewal covers callers already waiting at the gate, including arrivals on the same tick.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match last { Some(at) => covers_arrival(asked as nat, at as nat), None => false },
    out <==> match last { Some(at) => !running(at as nat, asked as nat), None => false },
))]
pub(super) fn shares_attempt(asked: u128, last: Option<u128>) -> bool {
    match last {
        Some(given_up) => asked <= given_up,
        None => false,
    }
}
