//! The address of a counter, and the order of addresses.
//!
//! An owner finds its counters, those that are due and those that no attempt settled yet in ordered maps and sets under this
//! key. They answer by the order of the addresses, so [`addresses_are_ordered`] proves that order lawful: two adds meet in one
//! counter exactly where the tenure, the actor, the window and the scope agree. It is the order that the derived comparison had.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::Serialize;

use super::actor::CounterActor;
#[cfg(verus_keep_ghost)]
use super::actor::actors_are_ordered;
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::database::order::databases_are_ordered,
    rtdb_scalar::byte_order_keys::{byte_order, byte_strings_are_ordered, byte_strings_compare_lexicographically, two_byte_strings},
    rtdb_value::lawful_keys::lawful_through,
};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{
        group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord,
        obeys_partial_cmp_spec_properties,
    },
    prelude::*, std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "address_step.rs"]
mod address_step;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub struct Key {
    pub window_end_micros: i64,
    /// An opaque value that the client chooses, such as a random identifier. No erase reaches it, so it must not hold a row
    /// key, a name or anything else about a person, and no unkeyed hash of one. Nothing checks this.
    pub scope: Vec<u8>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub struct Tenure {
    pub database: DatabaseId,
    pub owner: u32,
    pub epoch: u64,
}

/// A counter belongs to the authenticated, stable actor whose adds it holds. An add names no actor, so no caller reaches the
/// counter of another one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub struct Address {
    pub tenure: Tenure,
    pub actor: CounterActor,
    pub key: Key,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The order of two tenures: by database, then by owner, then by epoch.
pub open spec fn tenure_order(a: Tenure, b: Tenure) -> Ordering {
    match a.database.cmp_spec(&b.database) {
        Ordering::Equal => match a.owner.cmp_spec(&b.owner) {
            Ordering::Equal => a.epoch.cmp_spec(&b.epoch),
            decided => decided,
        },
        decided => decided,
    }
}

/// The order of two keys: by the end of the window, then by the bytes of the scope.
pub open spec fn key_order(a: Key, b: Key) -> Ordering {
    match a.window_end_micros.cmp_spec(&b.window_end_micros) {
        Ordering::Equal => byte_order(a.scope@, b.scope@),
        decided => decided,
    }
}

/// The order of two addresses: by tenure, then by actor, then by key.
pub open spec fn address_order(a: Address, b: Address) -> Ordering {
    match tenure_order(a.tenure, b.tenure) {
        Ordering::Equal => match a.actor.cmp_spec(&b.actor) {
            Ordering::Equal => key_order(a.key, b.key),
            decided => decided,
        },
        decided => decided,
    }
}

pub open spec fn one_key(a: Key, b: Key) -> bool { a.window_end_micros == b.window_end_micros && a.scope@ == b.scope@ }

pub open spec fn one_address(a: Address, b: Address) -> bool { a.tenure == b.tenure && a.actor == b.actor && one_key(a.key, b.key) }

/// What an ordered set or map of tenures needs. Two that compare equal are one.
pub proof fn tenures_are_ordered()
    ensures obeys_cmp::<Tenure>(), obeys_cmp_concrete_eq::<Tenure>(),
{
    broadcast use group_laws_cmp;
    databases_are_ordered();
    assert(obeys_cmp::<(DatabaseId, u32, u64)>());
    let parts = |tenure: Tenure| (tenure.database, tenure.owner, tenure.epoch);
    assert forall|a: Tenure, b: Tenure| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        assert((a.database.cmp_spec(&b.database) == Ordering::Equal) <==> a.database == b.database);
    }
    assert forall|x: Tenure, y: Tenure| #[trigger] x.eq_spec(&y) == parts(x).eq_spec(&parts(y)) by {
        assert(x.database.eq_spec(&y.database) == (x.database == y.database)) by {
            if x.database.0@ == y.database.0@ { assert(x.database.0 =~= y.database.0); }
        }
    }
    assert forall|x: Tenure, y: Tenure| #[trigger] x.partial_cmp_spec(&y) == parts(x).partial_cmp_spec(&parts(y)) by {
        assert(x.database.partial_cmp_spec(&y.database) == Some(x.database.cmp_spec(&y.database)));
    }
    assert forall|x: Tenure, y: Tenure| #[trigger] x.cmp_spec(&y) == parts(x).cmp_spec(&parts(y)) by {}
    lawful_through::<Tenure, (DatabaseId, u32, u64)>(parts);
}

/// No other tenure lies both at or above `tenure` and at or below it.
proof fn between_one_tenure(tenure: Tenure, other: Tenure)
    requires !(tenure_order(tenure, other) is Greater), !(tenure_order(other, tenure) is Greater),
    ensures other == tenure,
{
    tenures_are_ordered();
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_partial_cmp_spec_properties);
    assert(tenure.partial_cmp_spec(&other) == Some(tenure_order(tenure, other)));
    assert(other.partial_cmp_spec(&tenure) == Some(tenure_order(other, tenure)));
    if tenure_order(tenure, other) is Less {
        assert(other.partial_cmp_spec(&tenure) == Some(Ordering::Greater));
    }
    assert(tenure.cmp_spec(&other) == Ordering::Equal);
}

pub proof fn keys_are_ordered()
    ensures
        obeys_cmp::<Key>(),
        forall|a: Key, b: Key| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_key(a, b),
{
    broadcast use group_laws_cmp;
    byte_strings_are_ordered();
    byte_strings_compare_lexicographically::<0>();
    assert(obeys_cmp::<(i64, Vec<u8>)>());
    let parts = |key: Key| (key.window_end_micros, key.scope);
    assert forall|a: Key, b: Key| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_key(a, b) by {
        two_byte_strings(a.scope@, b.scope@);
    }
    assert forall|x: Key, y: Key| #[trigger] x.eq_spec(&y) == parts(x).eq_spec(&parts(y)) by {
        assert(x.scope.eq_spec(&y.scope) == (x.scope@ == y.scope@)) by {
            reveal(obeys_cmp_partial_ord);
            assert(x.scope.partial_cmp_spec(&y.scope) == Some(byte_order(x.scope@, y.scope@)));
            two_byte_strings(x.scope@, y.scope@);
        }
    }
    assert forall|x: Key, y: Key| #[trigger] x.partial_cmp_spec(&y) == parts(x).partial_cmp_spec(&parts(y)) by {
        assert(x.scope.partial_cmp_spec(&y.scope) == Some(byte_order(x.scope@, y.scope@)));
    }
    assert forall|x: Key, y: Key| #[trigger] x.cmp_spec(&y) == parts(x).cmp_spec(&parts(y)) by {
        assert(x.scope.cmp_spec(&y.scope) == byte_order(x.scope@, y.scope@));
    }
    lawful_through::<Key, (i64, Vec<u8>)>(parts);
}

/// What an ordered set or map of addresses needs. Two addresses tie exactly where they name one counter.
pub proof fn addresses_are_ordered()
    ensures
        obeys_cmp::<Address>(),
        forall|a: Address, b: Address| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_address(a, b),
{
    broadcast use group_laws_cmp;
    tenures_are_ordered();
    actors_are_ordered();
    keys_are_ordered();
    assert(obeys_cmp::<(Tenure, CounterActor, Key)>());
    let parts = |address: Address| (address.tenure, address.actor, address.key);
    assert forall|a: Address, b: Address| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_address(a, b) by {
        assert((a.tenure.cmp_spec(&b.tenure) == Ordering::Equal) <==> a.tenure == b.tenure);
        assert((a.actor.cmp_spec(&b.actor) == Ordering::Equal) <==> a.actor == b.actor);
        assert((a.key.cmp_spec(&b.key) == Ordering::Equal) <==> one_key(a.key, b.key));
    }
    assert forall|x: Address, y: Address| #[trigger] x.eq_spec(&y) == parts(x).eq_spec(&parts(y)) by {
        assert(x.tenure.eq_spec(&y.tenure) == (x.tenure == y.tenure));
        assert(x.actor.eq_spec(&y.actor) == (x.actor == y.actor));
        assert(x.key.eq_spec(&y.key) == one_key(x.key, y.key));
    }
    assert forall|x: Address, y: Address| #[trigger] x.partial_cmp_spec(&y) == parts(x).partial_cmp_spec(&parts(y)) by {
        assert(x.tenure.partial_cmp_spec(&y.tenure) == Some(tenure_order(x.tenure, y.tenure)));
        assert(x.actor.partial_cmp_spec(&y.actor) == Some(x.actor.cmp_spec(&y.actor)));
        assert(x.key.partial_cmp_spec(&y.key) == Some(key_order(x.key, y.key)));
    }
    assert forall|x: Address, y: Address| #[trigger] x.cmp_spec(&y) == parts(x).cmp_spec(&parts(y)) by {
        assert(x.tenure.cmp_spec(&y.tenure) == tenure_order(x.tenure, y.tenure));
        assert(x.key.cmp_spec(&y.key) == key_order(x.key, y.key));
    }
    lawful_through::<Address, (Tenure, CounterActor, Key)>(parts);
}

impl orders::PartialEqSpecImpl for Tenure {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}

impl orders::PartialOrdSpecImpl for Tenure {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(tenure_order(*self, *other)) }
}

impl orders::OrdSpecImpl for Tenure {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { tenure_order(*self, *other) }
}

impl orders::PartialEqSpecImpl for Key {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { one_key(*self, *other) }
}

impl orders::PartialOrdSpecImpl for Key {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(key_order(*self, *other)) }
}

impl orders::OrdSpecImpl for Key {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { key_order(*self, *other) }
}

impl orders::PartialEqSpecImpl for Address {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { one_address(*self, *other) }
}

impl orders::PartialOrdSpecImpl for Address {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(address_order(*self, *other)) }
}

impl orders::OrdSpecImpl for Address {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { address_order(*self, *other) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Tenure {
    /// Whether every counter of an ordered set was opened in this tenure, from the lowest and the highest of them. The tenure
    /// comes first in the order, so what lies between two counters of one tenure is of that tenure.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> forall|address: Address| first is Some && last is Some
            && !(#[trigger] address_order(*first->Some_0, address) is Greater) && !(address_order(address, *last->Some_0) is Greater)
            ==> address.tenure == self,
        !out ==> (first matches Some(first) && first.tenure != self) || (last matches Some(last) && last.tenure != self),
    ))]
    pub fn opened_all(self, first: Option<&Address>, last: Option<&Address>) -> bool {
        let from = address_step::end_agrees(match first { Some(first) => Some(first.tenure == self), None => None });
        let through = address_step::end_agrees(match last { Some(last) => Some(last.tenure == self), None => None });
        #[cfg(verus_keep_ghost)]
        proof! {
            if from && through && first is Some && last is Some {
                assert forall|address: Address| !(#[trigger] address_order(*first->Some_0, address) is Greater)
                    && !(address_order(address, *last->Some_0) is Greater) implies address.tenure == self by {
                    between_one_tenure(self, address.tenure);
                }
            }
        }
        from && through
    }
}

impl PartialEq for Tenure {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        let same = self.database == other.database;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.database.0 =~= other.database.0); } }
        same && self.owner == other.owner && self.epoch == other.epoch
    }
}

impl Eq for Tenure {}

impl PartialOrd for Tenure {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(tenure_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for Tenure {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tenure_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        match self.database.cmp(&other.database) {
            Ordering::Equal => match self.owner.cmp(&other.owner) {
                Ordering::Equal => self.epoch.cmp(&other.epoch),
                decided => decided,
            },
            decided => decided,
        }
    }
}

impl PartialEq for Key {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_key(*self, *other)))]
    fn eq(&self, other: &Self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { two_byte_strings(self.scope@, other.scope@); }
        matches!(self.cmp(other), Ordering::Equal)
    }
}

impl Eq for Key {}

impl PartialOrd for Key {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(key_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for Key {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<0>(); }
        match self.window_end_micros.cmp(&other.window_end_micros) {
            Ordering::Equal => self.scope.as_slice().cmp(other.scope.as_slice()),
            decided => decided,
        }
    }
}

impl PartialEq for Address {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_address(*self, *other)))]
    fn eq(&self, other: &Self) -> bool {
        let one_actor = self.actor == other.actor;
        #[cfg(verus_keep_ghost)]
        proof! { actors_are_ordered(); }
        self.tenure == other.tenure && one_actor && self.key == other.key
    }
}

impl Eq for Address {}

impl PartialOrd for Address {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(address_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for Address {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == address_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        match self.tenure.cmp(&other.tenure) {
            Ordering::Equal => match self.actor.cmp(&other.actor) {
                Ordering::Equal => self.key.cmp(&other.key),
                decided => decided,
            },
            decided => decided,
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_lowest_and_the_highest_counter_say_whether_all_are_of_one_tenure() {
        let tenure = |epoch| Tenure { database: DatabaseId([0; 16]), owner: 1, epoch };
        let address = |epoch| Address { tenure: tenure(epoch), actor: CounterActor::new([0; 32]), key: Key { window_end_micros: 1, scope: vec![] } };
        let (one, two) = (address(1), address(2));
        assert!(tenure(1).opened_all(None, None) && tenure(1).opened_all(Some(&one), Some(&one)));
        assert!(!tenure(1).opened_all(Some(&one), Some(&two)) && !tenure(2).opened_all(Some(&one), Some(&two)));
    }

    #[test]
    fn an_address_compares_by_tenure_actor_window_and_scope() {
        let address = |(database, owner, epoch, actor, window_end_micros, scope): (u8, u32, u64, u8, i64, &[u8])| Address {
            tenure: Tenure { database: DatabaseId([database; 16]), owner, epoch },
            actor: CounterActor::new([actor; 32]), key: Key { window_end_micros, scope: scope.into() },
        };
        let sorted = [
            (0, 1, 1, 0, 0, &b""[..]), (0, 1, 1, 0, 0, b"\0"), (0, 1, 1, 0, 0, b"\xff"), (0, 1, 1, 0, 1, b""), (0, 1, 1, 1, -1, b""),
            (0, 1, 2, 0, -1, b""), (0, 2, 0, 0, -1, b""), (1, 0, 0, 0, i64::MIN, b""), (255, 0, 0, 0, i64::MIN, b""),
        ].map(address);
        for (i, left) in sorted.iter().enumerate() {
            for (j, right) in sorted.iter().enumerate() {
                assert_eq!((left.cmp(right), left == right), (i.cmp(&j), i == j), "{left:?} {right:?}");
            }
        }
    }
}
