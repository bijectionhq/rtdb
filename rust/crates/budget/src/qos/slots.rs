//! Which database gets the next request slot of a node.
//!
//! A database within its share gets a slot while one is free. Above its share it leaves the others what they lack of theirs, and
//! it never takes the last slots ([`RESERVED`]). So a database that comes to a busy node waits for the next slot that is given
//! back, and nobody who has their share takes that one first. A database that holds nothing is not counted: it leaves with its
//! last slot, and a refusal lists nobody.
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
use crate::fair_share::{databases_are_keys, owing, share_of};

/// The slots that only a database below its share takes. A node with one slot reserves none.
pub(super) const RESERVED: u64 = 1;

/// The memory of a node that brings [`SLOTS_FOR_EACH`] slots.
const MEMORY_FOR_EACH: u64 = 64 * 1024 * 1024;
const SLOTS_FOR_EACH: u64 = 128;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refused {
    /// Every slot is in use.
    Full,
    /// The database has its share, and the free slots are for others.
    OverShare,
}

/// The slots in use, by database.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct RequestSlots {
    held: BTreeMap<DatabaseId, u64>,
    taken: u64,
    all: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The slots that are kept for a database below its share.
pub(super) open spec fn reserved(all: int) -> int { if all > RESERVED { RESERVED as int } else { 0 } }

impl RequestSlots {
    pub(super) closed spec fn map(self) -> Map<DatabaseId, u64> { self.held@ }

    pub(super) closed spec fn taken(self) -> int { self.taken as int }

    pub(super) closed spec fn all(self) -> int { self.all as int }

    /// What each database holds is counted once, no more is in use than there is, and nobody is listed who holds nothing.
    pub(super) closed spec fn sound(self) -> bool {
        &&& stands(&self.held)
        &&& total(self.held@) == self.taken <= self.all
        &&& forall|database: DatabaseId| #[trigger] self.held@.contains_key(database) ==> self.held@[database] > 0
    }

    pub(super) open spec fn holds(self, database: DatabaseId) -> int { held(self.map(), database) }

    /// Everyone's share of the slots that are not reserved, among those that hold one.
    pub(super) open spec fn share(self) -> int { share_of(self.all() - reserved(self.all()), self.map().len() as int) }

    /// Who holds nothing is below every share.
    pub(super) open spec fn below_share(self, database: DatabaseId) -> bool {
        self.holds(database) == 0 || self.holds(database) < self.share()
    }

    /// What the others lack of their shares together.
    pub(super) open spec fn owes(self, database: DatabaseId) -> int {
        owing(self.map(), self.map(), database, self.share() as u64)
    }

    pub(super) open spec fn as_before(self, before: Self) -> bool {
        self.map() == before.map() && self.taken() == before.taken() && self.all() == before.all()
    }

    /// Only the count of `database` changed.
    pub(super) open spec fn moves_only(self, before: Self, database: DatabaseId) -> bool {
        self.all() == before.all() && forall|other: DatabaseId| other != database ==> #[trigger] self.holds(other) == before.holds(other)
    }
}

}

/// How many requests a node with this much execution memory serves at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 128,
    memory_bytes < 0x400_0000 ==> out == 128,
    memory_bytes >= 0x400_0000 ==> out == 128 * (memory_bytes as int / 0x400_0000),
))]
pub(super) fn slots_for(memory_bytes: u64) -> u64 {
    let parts = memory_bytes / MEMORY_FOR_EACH;
    if parts == 0 { SLOTS_FOR_EACH } else { parts * SLOTS_FOR_EACH }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RequestSlots {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), out.all() == all, out.taken() == 0, out.map() == Map::<DatabaseId, u64>::empty()))]
    pub(super) fn new(all: u64) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { databases_are_keys(); nothing_totals_nothing::<DatabaseId>(); }
        Self { held: BTreeMap::new(), taken: 0, all }
    }

    /// How many slots `database` holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.sound() ==> out == self.holds(database)))]
    pub(super) fn held(&self, database: DatabaseId) -> u64 { tally::held_at(&self.held, &database) }

    /// How many databases hold a slot.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.sound() ==> out == self.map().len()))]
    pub(super) fn databases(&self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! { databases_are_keys(); broadcast use axiom_spec_btree_map_len; }
        self.held.len()
    }

    /// One more slot for `database`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(),
            out is Ok ==> {
                &&& final(self).holds(database) == old(self).holds(database) + 1
                &&& final(self).taken() == old(self).taken() + 1 <= final(self).all()
                &&& final(self).moves_only(*old(self), database)
            },
            out is Err ==> final(self).as_before(*old(self)),
            (out matches Err(Refused::Full)) <==> old(self).taken() == old(self).all(),
            (out matches Err(Refused::OverShare)) <==> (out is Err && old(self).taken() < old(self).all()),
            old(self).below_share(database) ==> (out is Ok <==> old(self).taken() < old(self).all()),
            !old(self).below_share(database) ==> (out is Ok <==>
                old(self).taken() + 1 + old(self).owes(database) + reserved(old(self).all()) <= old(self).all()),
    ))]
    pub(super) fn take(&mut self, database: DatabaseId) -> Result<(), Refused> {
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(self.held@, database); }
        let has = self.held(database);
        if has > 0 {
            let reserve = if self.all > RESERVED { RESERVED } else { 0 };
            let share = share(self.all - reserve, self.databases() as u64);
            if has >= share {
                let owed = owed(&self.held, &self.held, database, share);
                #[cfg(verus_keep_ghost)]
                proof! { a_key_leaves(crate::fair_share::lacks(self.held@, self.held@, database, share), database); }
                let free = self.all - self.taken;
                if free <= reserve || free - reserve <= owed {
                    return Err(if free == 0 { Refused::Full } else { Refused::OverShare });
                }
            }
        }
        if self.taken == self.all { return Err(Refused::Full); }
        tally::give(&mut self.held, database, 1);
        self.taken += 1;
        #[cfg(verus_keep_ghost)]
        proof! { others_stay(old(self).held@, self.held@, database); }
        Ok(())
    }

    /// Takes back one slot of `database`. Who held one slot leaves.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(),
            old(self).holds(database) > 0 ==> {
                &&& final(self).holds(database) == old(self).holds(database) - 1
                &&& final(self).taken() == old(self).taken() - 1
                &&& final(self).moves_only(*old(self), database)
            },
            old(self).holds(database) == 0 ==> final(self).as_before(*old(self)),
            final(self).map().contains_key(database) ==> final(self).holds(database) > 0,
    ))]
    pub(super) fn give_back(&mut self, database: DatabaseId) {
        #[cfg(verus_keep_ghost)]
        proof! { a_key_leaves(self.held@, database); }
        if self.held(database) == 0 { return; }
        tally::take(&mut self.held, database, 1);
        self.taken -= 1;
        #[cfg(verus_keep_ghost)]
        proof! { others_stay(old(self).held@, self.held@, database); }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Two maps that differ at one key only hold the same everywhere else.
proof fn others_stay(before: Map<DatabaseId, u64>, after: Map<DatabaseId, u64>, moved: DatabaseId)
    requires before.remove(moved) == after.remove(moved),
    ensures
        forall|other: DatabaseId| other != moved ==> #[trigger] held(after, other) == held(before, other),
        forall|other: DatabaseId| other != moved ==> #[trigger] after.contains_key(other) == before.contains_key(other),
        forall|other: DatabaseId| other != moved && #[trigger] after.contains_key(other) ==> after[other] == before[other],
{
    assert forall|other: DatabaseId| other != moved implies
        #[trigger] after.contains_key(other) == before.contains_key(other)
            && (after.contains_key(other) ==> after[other] == before[other]) by {
        assert(after.remove(moved).contains_key(other) == after.contains_key(other));
        assert(before.remove(moved).contains_key(other) == before.contains_key(other));
        if after.contains_key(other) {
            assert(after.remove(moved)[other] == after[other]);
            assert(before.remove(moved)[other] == before[other]);
        }
    }
    assert forall|other: DatabaseId| other != moved implies #[trigger] held(after, other) == held(before, other) by {
        let _ = after.contains_key(other);
    }
}

}
