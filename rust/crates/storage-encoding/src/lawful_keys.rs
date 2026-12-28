//! Database and erasure unit identifiers compare as their bytes.

use crate::{coord::DatabaseId, key_id::KeyId};
#[cfg(verus_keep_ghost)]
use rtdb_value::{
    byte_order_keys::{byte_order, byte_strings_compare_lexicographically, lawful_by},
};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec}};

#[cfg(verus_keep_ghost)]
verus! {

/// What an ordered set or map of databases needs. Two that compare equal are one.
pub proof fn databases_are_ordered()
    ensures obeys_cmp::<DatabaseId>(), obeys_cmp_concrete_eq::<DatabaseId>(),
{
    let shown = |key: DatabaseId| key.0@;
    lawful_by::<DatabaseId>(shown);
    assert forall|a: DatabaseId, b: DatabaseId| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        assert(shown(a) == a.0@ && shown(b) == b.0@);
        if a.0@ == b.0@ { assert(a.0 =~= b.0); }
    }
}

impl orders::PartialEqSpecImpl for DatabaseId {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.0@ == other.0@ }
}

impl orders::PartialOrdSpecImpl for DatabaseId {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.0@, other.0@)) }
}

impl orders::OrdSpecImpl for DatabaseId {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.0@, other.0@) }
}

/// What an ordered set or map of units needs. Two that compare equal are one.
pub proof fn units_are_ordered()
    ensures obeys_cmp::<KeyId>(), obeys_cmp_concrete_eq::<KeyId>(),
{
    let shown = |key: KeyId| key.0@;
    lawful_by::<KeyId>(shown);
    assert forall|a: KeyId, b: KeyId| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        assert(shown(a) == a.0@ && shown(b) == b.0@);
        if a.0@ == b.0@ { assert(a.0 =~= b.0); }
    }
}

impl orders::PartialEqSpecImpl for KeyId {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.0@ == other.0@ }
}

impl orders::PartialOrdSpecImpl for KeyId {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.0@, other.0@)) }
}

impl orders::OrdSpecImpl for KeyId {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.0@, other.0@) }
}
}

impl PartialEq for DatabaseId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.0@ == other.0@)))]
    fn eq(&self, other: &Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0@ =~= other.0@); } }
        same
    }
}

impl Eq for DatabaseId {}

impl PartialOrd for DatabaseId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.0@, other.0@))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for DatabaseId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.0@, other.0@)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<16>(); }
        self.0.cmp(&other.0)
    }
}

impl PartialEq for KeyId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.0@ == other.0@)))]
    fn eq(&self, other: &Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0@ =~= other.0@); } }
        same
    }
}

impl Eq for KeyId {}

impl PartialOrd for KeyId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.0@, other.0@))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for KeyId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.0@, other.0@)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<32>(); }
        self.0.cmp(&other.0)
    }
}
