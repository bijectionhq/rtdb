//! Which open database gets more of the memory that a pool shares.
//!
//! Every open database has an equal share, also while it holds nothing. Within its share it is refused by no other one. Above it
//! a database takes only what is left once every other one could have its whole share. The budget that the pool shares still
//! judges each reservation by its own limit.
//!
//! The Verus area `fair_shares` proves it.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_storage_encoding::{coord::DatabaseId, tally};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::tally::{a_key_leaves, held, nothing_totals_nothing, stands, total};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

use crate::fair_share::{owed, share};
#[cfg(verus_keep_ghost)]
use crate::fair_share::{databases_are_keys, lacks, owing, share_of};

/// A zero-byte request needs no spare capacity, even after the share has shrunk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> bytes == 0 || has + bytes <= share,
))]
fn within_share(has: u64, bytes: u64, share: u64) -> bool {
    bytes == 0 || has <= share && bytes <= share - has
}

/// Returning more than one database holds cannot release another database's bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if bytes < has { bytes } else { has },
))]
fn returned(has: u64, bytes: u64) -> u64 {
    if bytes < has { bytes } else { has }
}

/// What each open database holds, and how many handles keep it open.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct MemoryShares {
    used: BTreeMap<DatabaseId, u64>,
    taken: u64,
    handles: BTreeMap<DatabaseId, u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl MemoryShares {
    pub(super) closed spec fn map(self) -> Map<DatabaseId, u64> { self.used@ }

    /// The databases that have a share.
    pub(super) closed spec fn members(self) -> Map<DatabaseId, u64> { self.handles@ }

    pub(super) closed spec fn taken(self) -> int { self.taken as int }

    /// What each database holds is counted once.
    pub(super) closed spec fn sound(self) -> bool {
        &&& stands(&self.used)
        &&& stands(&self.handles)
        &&& total(self.used@) == self.taken
    }

    pub(super) open spec fn holds(self, database: DatabaseId) -> int { held(self.map(), database) }

    pub(super) open spec fn part(self, limit: u64) -> int { share_of(limit as int, self.members().len() as int) }

    /// What the other open databases lack of their shares together.
    pub(super) open spec fn owes(self, database: DatabaseId, limit: u64) -> int {
        owing(self.members(), self.map(), database, self.part(limit) as u64)
    }

    /// What nobody holds. The budget may hold more than this pool knows of.
    pub(super) open spec fn free(self, limit: u64, budget_used: u64) -> int {
        let used = if budget_used > self.taken() { budget_used as int } else { self.taken() };
        if used < limit { limit - used } else { 0 }
    }

    /// Nothing is always granted. `bytes` more leave `database` within its share, or leave every other one the rest of its own.
    pub(super) open spec fn grants(self, database: DatabaseId, bytes: u64, limit: u64, budget_used: u64) -> bool {
        ||| bytes == 0
        ||| self.holds(database) + bytes <= self.part(limit)
        ||| bytes + self.owes(database, limit) <= self.free(limit, budget_used)
    }

    pub(super) open spec fn as_before(self, before: Self) -> bool {
        self.map() == before.map() && self.taken() == before.taken() && self.members() == before.members()
    }

    /// Only what `database` holds changed.
    pub(super) open spec fn moves_only(self, before: Self, database: DatabaseId) -> bool {
        self.members() == before.members() && self.map().remove(database) == before.map().remove(database)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl MemoryShares {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.sound(), out.taken() == 0,
        out.map() == Map::<DatabaseId, u64>::empty(), out.members() == Map::<DatabaseId, u64>::empty(),
    ))]
    pub(super) fn new() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { databases_are_keys(); nothing_totals_nothing::<DatabaseId>(); }
        Self { used: BTreeMap::new(), taken: 0, handles: BTreeMap::new() }
    }

    /// How many databases are open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.sound() ==> out == self.members().len()))]
    pub(super) fn databases(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! { databases_are_keys(); broadcast use axiom_spec_btree_map_len; }
        self.handles.len()
    }

    /// Everyone's share of `limit`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.sound() ==> out == self.part(limit), out == 1 || out <= limit, out > 0,
    ))]
    pub(super) fn share(&self, limit: u64) -> u64 { share(limit, self.databases() as u64) }

    /// The share fits in a machine word, including its one-byte floor for a zero limit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.sound() ==> out == self.part(limit as u64), out == 1 || out <= limit, out > 0,
    ))]
    pub(super) fn share_bytes(&self, limit: usize) -> usize {
        self.share(limit as u64) as usize
    }

    /// Keeps `database` open for one more handle. More handles than a number counts keep it open for good.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).map() == old(self).map(), final(self).taken() == old(self).taken(),
            final(self).members().contains_key(database),
            final(self).members().remove(database) == old(self).members().remove(database),
            held(old(self).members(), database) < u64::MAX
                ==> held(final(self).members(), database) == held(old(self).members(), database) + 1,
    ))]
    pub(super) fn enter(&mut self, database: DatabaseId) {
        if tally::held_at(&self.handles, &database) < u64::MAX { tally::give(&mut self.handles, database, 1); }
    }

    /// Drops one handle of `database`. The last one takes its share away.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).map() == old(self).map(), final(self).taken() == old(self).taken(),
            final(self).members().remove(database) == old(self).members().remove(database),
            held(old(self).members(), database) > 1
                ==> held(final(self).members(), database) == held(old(self).members(), database) - 1,
            held(old(self).members(), database) <= 1 ==> !final(self).members().contains_key(database),
    ))]
    pub(super) fn leave(&mut self, database: DatabaseId) { tally::take(&mut self.handles, database, 1); }

    /// Counts `bytes` more for `database`, or changes nothing and says no. `budget_used` is what the shared budget of `limit` bytes says it holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(),
            out <==> old(self).taken() + bytes <= u64::MAX && old(self).grants(database, bytes, limit, budget_used),
            out ==> {
                &&& final(self).holds(database) == old(self).holds(database) + bytes
                &&& final(self).taken() == old(self).taken() + bytes
                &&& final(self).moves_only(*old(self), database)
            },
            !out ==> final(self).as_before(*old(self)),
    ))]
    pub(super) fn take(&mut self, database: DatabaseId, bytes: u64, limit: u64, budget_used: u64) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            a_key_leaves(self.used@, database);
            a_key_leaves(lacks(self.handles@, self.used@, database, self.part(limit) as u64), database);
        }
        let share = self.share(limit);
        let has = tally::held_at(&self.used, &database);
        if !within_share(has, bytes, share) {
            let owed = owed(&self.handles, &self.used, database, share);
            let free = self.unheld(limit, budget_used);
            if owed > free || bytes > free - owed { return false; }
        }
        let Some(taken) = self.taken.checked_add(bytes) else { return false };
        tally::give(&mut self.used, database, bytes);
        self.taken = taken;
        true
    }

    /// Takes back `bytes` of `database`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(),
            final(self).moves_only(*old(self), database),
            bytes <= old(self).holds(database) ==> {
                &&& final(self).holds(database) == old(self).holds(database) - bytes
                &&& final(self).taken() == old(self).taken() - bytes
            },
            bytes > old(self).holds(database) ==> {
                &&& final(self).holds(database) == 0
                &&& final(self).taken() == old(self).taken() - old(self).holds(database)
            },
    ))]
    pub(super) fn give_back(&mut self, database: DatabaseId, bytes: u64) {
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(self.used@, database); }
        let has = tally::held_at(&self.used, &database);
        tally::take(&mut self.used, database, bytes);
        self.taken -= returned(has, bytes);
    }

    /// The most bytes that `database` gets now, as far as this pool and the free part of the shared budget say.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures
            out <= self.free(limit, budget_used),
            forall|bytes: u64| 0 < bytes <= self.free(limit, budget_used)
                ==> (#[trigger] self.grants(database, bytes, limit, budget_used) <==> bytes <= out),
    ))]
    pub(super) fn available(&self, database: DatabaseId, limit: u64, budget_used: u64) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(lacks(self.handles@, self.used@, database, self.part(limit) as u64), database); }
        let free = self.unheld(limit, budget_used);
        let share = self.share(limit);
        let has = tally::held_at(&self.used, &database);
        let owed = owed(&self.handles, &self.used, database, share);
        let within = if has < share { share - has } else { 0 };
        let beyond = if owed < free { free - owed } else { 0 };
        let most = if within > beyond { within } else { beyond };
        if most > free { free } else { most }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.free(limit, budget_used)))]
    fn unheld(&self, limit: u64, budget_used: u64) -> u64 {
        let used = if budget_used > self.taken { budget_used } else { self.taken };
        if used < limit { limit - used } else { 0 }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_smaller_share_still_accepts_zero_and_returns_only_its_own_bytes() {
    assert!(within_share(u64::MAX, 0, 0));
    assert!(!within_share(u64::MAX, 1, u64::MAX));
    assert!(within_share(3, 5, 8));
    assert!(!within_share(3, 6, 8));
    assert_eq!(returned(3, u64::MAX), 3);
    assert_eq!(returned(3, 2), 2);
}
