//! The orders of the key types: a table compares as its two names, and an id or a digest as its bytes.
//!
//! An ordered set or map answers by the order of its keys, so a proof over one must first know that this order is lawful.
//! [`tables_are_ordered`], [`databases_are_ordered`], [`units_are_ordered`] and [`uuids_are_ordered`] say it of the four types,
//! and [`lawful_through`] of any other key that compares as what it holds. The orders are those that the derived comparisons
//! had: no map lists its keys in another order.
//!
//! `verification/verus/lawful_keys` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{coord::DatabaseId, id::TableRef, unit_digest::UnitDigest};
#[cfg(verus_keep_ghost)]
use crate::{
    byte_order_keys::{byte_order, byte_strings_compare_lexicographically, lawful_by},
    text_order::{text_order, texts_are_ordered, texts_compare_by_their_bytes, two_texts},
};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

/// A UUID as a key of an ordered map that a proof reads. It compares as its 16 bytes, as `uuid::Uuid` does.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct UuidKey(pub [u8; 16]);

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl From<uuid::Uuid> for UuidKey {
    fn from(id: uuid::Uuid) -> Self { Self(id.into_bytes()) }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The order of two tables: by schema, and within one schema by name.
pub open spec fn table_order(a: TableRef, b: TableRef) -> Ordering {
    match text_order(a.schema@, b.schema@) {
        Ordering::Equal => text_order(a.table@, b.table@),
        decided => decided,
    }
}

pub open spec fn one_table(a: TableRef, b: TableRef) -> bool { a.schema@ == b.schema@ && a.table@ == b.table@ }

/// A key that compares as the part it holds has as lawful an order as that part.
pub proof fn lawful_through<K: Ord, P: Ord>(part: spec_fn(K) -> P)
    requires
        obeys_cmp::<P>(),
        K::obeys_eq_spec(), K::obeys_partial_cmp_spec(), K::obeys_cmp_spec(),
        forall|x: K, y: K| #[trigger] x.eq_spec(&y) == part(x).eq_spec(&part(y)),
        forall|x: K, y: K| #[trigger] x.partial_cmp_spec(&y) == part(x).partial_cmp_spec(&part(y)),
        forall|x: K, y: K| #[trigger] x.cmp_spec(&y) == part(x).cmp_spec(&part(y)),
    ensures obeys_cmp::<K>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert(obeys_eq::<K>());
}

/// What an ordered set or map of tables needs. Two tables that compare equal have the same names.
pub proof fn tables_are_ordered()
    ensures
        obeys_cmp::<TableRef>(),
        forall|a: TableRef, b: TableRef| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_table(a, b),
{
    broadcast use group_laws_cmp;
    texts_are_ordered();
    texts_compare_by_their_bytes();
    assert(obeys_cmp::<(String, String)>());
    let names = |table: TableRef| (table.schema, table.table);
    assert forall|x: TableRef, y: TableRef| #[trigger] x.eq_spec(&y) == names(x).eq_spec(&names(y)) by {
        assert(x.schema.eq_spec(&y.schema) == (x.schema@ == y.schema@));
        assert(x.table.eq_spec(&y.table) == (x.table@ == y.table@));
    }
    assert forall|x: TableRef, y: TableRef| #[trigger] x.partial_cmp_spec(&y) == names(x).partial_cmp_spec(&names(y)) by {
        assert(x.schema.partial_cmp_spec(&y.schema) == Some(text_order(x.schema@, y.schema@)));
        assert(x.table.partial_cmp_spec(&y.table) == Some(text_order(x.table@, y.table@)));
    }
    assert forall|x: TableRef, y: TableRef| #[trigger] x.cmp_spec(&y) == names(x).cmp_spec(&names(y)) by {
        assert(x.schema.cmp_spec(&y.schema) == text_order(x.schema@, y.schema@));
        assert(x.table.cmp_spec(&y.table) == text_order(x.table@, y.table@));
    }
    lawful_through::<TableRef, (String, String)>(names);
    assert forall|a: TableRef, b: TableRef| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_table(a, b) by {
        two_texts(a.schema@, b.schema@);
        two_texts(a.table@, b.table@);
    }
}

impl orders::PartialEqSpecImpl for TableRef {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { one_table(*self, *other) }
}

impl orders::PartialOrdSpecImpl for TableRef {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(table_order(*self, *other)) }
}

impl orders::OrdSpecImpl for TableRef {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { table_order(*self, *other) }
}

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
    ensures obeys_cmp::<UnitDigest>(), obeys_cmp_concrete_eq::<UnitDigest>(),
{
    let shown = |key: UnitDigest| key.0@;
    lawful_by::<UnitDigest>(shown);
    assert forall|a: UnitDigest, b: UnitDigest| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        assert(shown(a) == a.0@ && shown(b) == b.0@);
        if a.0@ == b.0@ { assert(a.0 =~= b.0); }
    }
}

impl orders::PartialEqSpecImpl for UnitDigest {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.0@ == other.0@ }
}

impl orders::PartialOrdSpecImpl for UnitDigest {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.0@, other.0@)) }
}

impl orders::OrdSpecImpl for UnitDigest {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.0@, other.0@) }
}

/// What an ordered set or map of UUIDs needs. Two that compare equal are one.
pub proof fn uuids_are_ordered()
    ensures obeys_cmp::<UuidKey>(), obeys_cmp_concrete_eq::<UuidKey>(),
{
    let shown = |key: UuidKey| key.0@;
    lawful_by::<UuidKey>(shown);
    assert forall|a: UuidKey, b: UuidKey| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        assert(shown(a) == a.0@ && shown(b) == b.0@);
        if a.0@ == b.0@ { assert(a.0 =~= b.0); }
    }
}

impl orders::PartialEqSpecImpl for UuidKey {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.0@ == other.0@ }
}

impl orders::PartialOrdSpecImpl for UuidKey {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(byte_order(self.0@, other.0@)) }
}

impl orders::OrdSpecImpl for UuidKey {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { byte_order(self.0@, other.0@) }
}

}

impl PartialEq for TableRef {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_table(*self, *other)))]
    fn eq(&self, other: &Self) -> bool { self.schema == other.schema && self.table == other.table }
}

impl Eq for TableRef {}

impl PartialOrd for TableRef {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(table_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for TableRef {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == table_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { texts_compare_by_their_bytes(); }
        match self.schema.cmp(&other.schema) {
            Ordering::Equal => self.table.cmp(&other.table),
            decided => decided,
        }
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

impl PartialEq for UnitDigest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.0@ == other.0@)))]
    fn eq(&self, other: &Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0@ =~= other.0@); } }
        same
    }
}

impl Eq for UnitDigest {}

impl PartialOrd for UnitDigest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.0@, other.0@))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for UnitDigest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.0@, other.0@)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<32>(); }
        self.0.cmp(&other.0)
    }
}

impl PartialEq for UuidKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.0@ == other.0@)))]
    fn eq(&self, other: &Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0@ =~= other.0@); } }
        same
    }
}

impl Eq for UuidKey {}

impl PartialOrd for UuidKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(byte_order(self.0@, other.0@))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for UuidKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_order(self.0@, other.0@)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_compare_lexicographically::<16>(); }
        self.0.cmp(&other.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_compares_by_schema_and_then_by_name() {
        let table = |schema: &str, table: &str| TableRef { schema: schema.into(), table: table.into() };
        let sorted = [table("", "z"), table("a", ""), table("a", "b"), table("a", "c"), table("ab", "a"), table("b", "a")];
        for (i, left) in sorted.iter().enumerate() {
            for (j, right) in sorted.iter().enumerate() {
                assert_eq!((left.cmp(right), left == right), (i.cmp(&j), i == j), "{left:?} {right:?}");
                assert_eq!((&left.schema, &left.table).cmp(&(&right.schema, &right.table)), left.cmp(right));
            }
        }
    }

    #[test]
    fn a_uuid_key_compares_as_the_uuid() {
        let ids = [0, 1, 0x7f << 120, 0x80 << 120, u128::MAX].map(uuid::Uuid::from_u128);
        for left in ids {
            for right in ids {
                assert_eq!(UuidKey::from(left).cmp(&UuidKey::from(right)), left.cmp(&right));
            }
        }
    }
}
