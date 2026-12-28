//! Admission for one slot or a charge of any size, in machine counts and fixed-width units.

#![allow(unexpected_cfgs)]

use std::marker::PhantomData;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: pin_charge = Logkeeper.Budget.slots
pub open spec fn count_admits_one_spec(held: usize, limit: usize) -> bool {
    held as int + 1 <= limit as int
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == count_admits_one_spec(held, limit)))]
pub fn count_admits_one(held: usize, limit: usize) -> bool { held < limit }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held + ask <= limit)))]
pub fn count_admits(held: usize, ask: usize, limit: usize) -> bool {
    ask <= limit && held <= limit - ask
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held + ask <= limit)))]
pub fn budget_admits(held: u64, ask: u64, limit: u64) -> bool {
    held <= limit && ask <= limit - held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held < limit)))]
pub fn slot_admits(held: u64, limit: u64) -> bool { held < limit }

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(Unit))]
pub struct Budget<Unit> {
    limit: u64,
    remaining: u64,
    unit: PhantomData<Unit>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<Unit> Budget<Unit> {
    pub closed spec fn ceiling(self) -> u64 { self.limit }
    pub closed spec fn available(self) -> u64 { self.remaining }

    #[verifier::type_invariant]
    closed spec fn within_limit(self) -> bool { self.remaining <= self.limit }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Unit> Budget<Unit> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.ceiling() == limit, out.available() == limit,
    ))]
    pub fn new(limit: u64) -> Self { Self { limit, remaining: limit, unit: PhantomData } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out + self.available() == self.ceiling(),
    ))]
    pub fn spent(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        self.limit - self.remaining
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.available()))]
    pub fn left(&self) -> u64 { self.remaining }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ceiling()))]
    pub fn limit(&self) -> u64 { self.limit }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ask <= self.available()))]
    pub fn admits(&self, ask: u64) -> bool { ask <= self.remaining }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> ask <= old(self).available(),
        final(self).ceiling() == old(self).ceiling(),
        out ==> final(self).available() + ask == old(self).available(),
        !out ==> *final(self) == *old(self),
    ))]
    pub fn spend(&mut self, ask: u64) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        let Some(left) = self.remaining.checked_sub(ask) else { return false };
        self.remaining = left;
        true
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> share <= old(self).available(),
        final(self).ceiling() == old(self).ceiling(),
        out matches Some(child) ==> {
            &&& child.ceiling() == share
            &&& child.available() == share
            &&& final(self).available() + child.available() == old(self).available()
        },
        out is None ==> *final(self) == *old(self),
    ))]
    pub fn carve(&mut self, share: u64) -> Option<Self> {
        if self.spend(share) { Some(Self::new(share)) } else { None }
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Turns(());

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Budget<Turns> {
    /// Each successful turn spends exactly one unit, including the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> old(self).available() > 0,
        final(self).ceiling() == old(self).ceiling(),
        out ==> final(self).available() + 1 == old(self).available(),
        !out ==> *final(self) == *old(self),
    ))]
    pub fn burn(&mut self) -> bool { self.spend(1) }
}

pub(super) enum Push { ReturnItem, DisplaceFront, Append }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ReturnItem <==> capacity == 0,
    out is DisplaceFront <==> capacity > 0 && len >= capacity,
    out is Append <==> len < capacity,
))]
pub(super) fn evicting_push(len: usize, capacity: usize) -> Push {
    if capacity == 0 { Push::ReturnItem }
    else if !count_admits_one(len, capacity) { Push::DisplaceFront }
    else { Push::Append }
}
