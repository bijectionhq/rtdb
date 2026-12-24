//! How much a burst takes in, and how much one group of it holds. `verification/verus/group_budget` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The places for the writes of a burst. A place is free again only once its write was published in order. A write that was
/// joined, refused or answered from its receipt keeps its place until the burst ends.
pub(super) struct Intake {
    capacity: usize,
    budget: usize,
    published: usize,
}

/// What a group may still take. The write that crosses a limit stays in order and whole.
pub(super) struct GroupBudget {
    pub(super) bytes: u64,
    pub(super) mutations: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Intake {
    /// How many writes were published, whose places are free again.
    pub(super) closed spec fn freed(self) -> usize { self.published }

    pub(super) closed spec fn places(self) -> usize { self.capacity }

    /// The most writes that the burst takes in at all.
    pub(super) closed spec fn most(self) -> usize { self.budget }
}

pub(super) open spec fn minus(from: int, taken: int) -> int {
    if taken < from { from - taken } else { 0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Intake {
    /// The intake of a burst that fills its `capacity` places up to `rounds` times, and never more often than it has places.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.places() == capacity,
        out.freed() == 0,
        capacity > 0 ==> out.most() >= capacity,
        rounds <= 1 ==> out.most() == capacity,
    ))]
    pub(super) fn over(capacity: usize, rounds: usize) -> Self {
        let most = if rounds < capacity { rounds } else { capacity };
        let budget = if most <= 1 { capacity } else { capacity.saturating_mul(most) };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(most > 1 ==> capacity * most >= capacity) by (nonlinear_arith) requires capacity >= 0;
        }
        Self { capacity, budget, published: 0 }
    }

    /// How many more writes the burst takes in after `admitted` ones.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == minus(self.most() as int, admitted as int)
            || out == minus(self.places() as int, minus(admitted as int, self.freed() as int)),
        out <= minus(self.most() as int, admitted as int),
        out <= minus(self.places() as int, minus(admitted as int, self.freed() as int)),
    ))]
    pub(super) fn limit(&self, admitted: usize) -> usize {
        let held = admitted.saturating_sub(self.published);
        let free = self.capacity.saturating_sub(held);
        let left = self.budget.saturating_sub(admitted);
        if free < left { free } else { left }
    }

    /// Frees the places of `writes` published writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).places() == old(self).places(),
        final(self).most() == old(self).most(),
        old(self).freed() + writes <= usize::MAX ==> final(self).freed() == old(self).freed() + writes,
    ))]
    pub(super) fn publish(&mut self, writes: usize) {
        self.published = self.published.saturating_add(writes);
    }
}

/// The bytes that a write is charged before it is encoded: its `canonical` size where that is known, and at least 512.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 512,
    canonical matches Some(bytes) ==> out == (if bytes < 512 { 512 } else { bytes }),
    canonical is None ==> out == (if 512 * mutations + 1024 <= u64::MAX { 512 * mutations + 1024 } else { u64::MAX as int }),
))]
pub(super) fn estimate_bytes(mutations: u64, canonical: Option<u64>) -> u64 {
    let bytes = match canonical {
        Some(bytes) => bytes,
        None => mutations.saturating_mul(512).saturating_add(1024),
    };
    if bytes < 512 { 512 } else { bytes }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl GroupBudget {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.bytes == bytes, out.mutations == mutations))]
    pub(super) fn of(bytes: u64, mutations: u64) -> Self { Self { bytes, mutations } }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).bytes == minus(old(self).bytes as int, bytes as int),
        final(self).mutations == minus(old(self).mutations as int, mutations as int),
    ))]
    pub(super) fn charge(&mut self, bytes: u64, mutations: u64) {
        self.bytes = self.bytes.saturating_sub(bytes);
        self.mutations = self.mutations.saturating_sub(mutations);
    }

    /// Whether the group takes no further write.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.bytes == 0 || self.mutations == 0)))]
    pub(super) fn full(&self) -> bool { self.bytes == 0 || self.mutations == 0 }
}
