//! When a cache of this node may keep opened or sealed bytes, and when it may serve them.
//!
//! What a cache keeps was opened under a lease of its key. It is served only while that lease runs, only in the place it
//! was kept for, and only if it is what was asked. A read that began before an erase on this node carries the count of
//! erases from its beginning, so what it brings is not kept after the erase.
//!
//! The Verus area is `cache_step`. It runs erases, reads, evictions and spills in every order.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands about a kept thing at the moment it would be served.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub struct Found {
    /// The lease that it was opened under still runs.
    pub live: bool,
    /// It was kept for the object and the scope of this reader: a lineage, or a pool.
    pub here: bool,
    /// It has the digest that the reader asks for, or the reader asks for none.
    pub asked: bool,
    /// Nothing was erased, and the thing not replaced, since the reader found it.
    pub unrevoked: bool,
}

/// What stands about an opened thing at the moment it would be kept.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub struct Brought {
    /// The lease that it was opened under still runs.
    pub live: bool,
    /// Nothing was erased since before its key was leased.
    pub unrevoked: bool,
    /// The cache keeps nothing else for the same object.
    pub vacant: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn served(found: Found) -> bool { found.live && found.here && found.asked && found.unrevoked }

pub open spec fn kept(brought: Brought) -> bool { brought.live && brought.unrevoked && brought.vacant }

/// Whether a record written as number `at` outlives the forgetting of its object that took the number `forgotten`.
pub open spec fn outlived(at: u64, forgotten: Option<u64>) -> bool {
    match forgotten { Some(forgotten) => forgotten < at, None => true }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == served(found)))]
pub fn serves(found: Found) -> bool { found.live && found.here && found.asked && found.unrevoked }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(brought)))]
pub fn keeps(brought: Brought) -> bool { brought.live && brought.unrevoked && brought.vacant }

/// Whether the disk copy written as number `at` is still the object's, after it was last forgotten.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == outlived(at, forgotten)))]
pub fn outlives(at: u64, forgotten: Option<u64>) -> bool {
    match forgotten { Some(forgotten) => forgotten < at, None => true }
}

/// How often something was erased from a cache. A read takes the count before it leases its key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Erases(u64);

#[cfg(verus_keep_ghost)]
verus! {
impl Erases {
    pub closed spec fn view(self) -> u64 { self.0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Erases {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == 0))]
    pub fn none() -> Self { Self(0) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self@))]
    pub fn count(&self) -> u64 { self.0 }

    /// One more. A full count begins again, so it never stands still.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self)@ == if old(self)@ == u64::MAX { 0 } else { (old(self)@ + 1) as u64 },
        final(self)@ != old(self)@,
    ))]
    pub fn another(&mut self) { self.0 = if self.0 == u64::MAX { 0 } else { self.0 + 1 }; }
}
