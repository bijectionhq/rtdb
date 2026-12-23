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

/// A lease that ends at `until` runs at `now`.
// lean-link: lease_step = RTDB.Erase.KeyringLease.Lease.holds
pub(super) open spec fn running(now: nat, until: nat) -> bool { now < until }

} // verus!

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == running(now as nat, until as nat)))]
pub(super) fn is_running(now: u128, until: u128) -> bool { now < until }
