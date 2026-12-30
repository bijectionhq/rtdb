//! The name of a typed table, and the order of such names.
//!
//! The commit judge keeps what a batch told in ordered sets of tables, of rows and of deadlines, and it cuts a swept page into
//! rows by comparing neighbours. Each of these answers by the order of the names, so [`names_are_ordered`] proves that order
//! lawful. It is the order that the derived comparison had. The Verus area is `named_keys`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::table_names;
use rtdb_storage_encoding::id::TableRef;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::Deserialize;
#[cfg(verus_keep_ghost)]
use {rtdb_value::lawful_keys::lawful_through, rtdb_scalar::text_order::{text_order, texts_are_ordered, texts_compare_by_their_bytes, two_texts}};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp}, prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

/// A typed table, `schema.name` that [`super::typed_table`] admits.
/// It serializes as the one string `schema.name`.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the two names alone.")]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Deserialize), serde(try_from = "String"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub struct TableName {
    pub schema: String,
    pub name: String,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TableName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> table_names::admits_table(schema@, name@),
        out matches Some(table) ==> table.schema@ == schema@ && table.name@ == name@,
    ))]
    pub fn new(schema: &str, name: &str) -> Option<Self> {
        if table_names::typed_table(schema, name) {
            Some(Self { schema: schema.to_owned(), name: name.to_owned() })
        } else {
            None
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.schema@ == self.schema@, out.table@ == self.name@,
    ))]
    pub fn table_ref(&self) -> TableRef {
        TableRef { schema: self.schema.clone(), table: self.name.clone() }
    }
}

/// The table of [`super::OWN`] that holds the parent of every bound.
pub const BOUND_PARENTS: &str = "bounds";

/// Whether this reference names the intrinsic parent table of the bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> table.schema@ == "rtdb"@ && table.table@ == "bounds"@,
))]
pub fn is_parent_table(table: &TableRef) -> bool {
    table.schema.as_str() == table_names::OWN && table.table.as_str() == BOUND_PARENTS
}

#[cfg(verus_keep_ghost)]
verus! {

/// The order of two tables: by schema, and within one schema by name.
pub open spec fn name_order(a: TableName, b: TableName) -> Ordering {
    match text_order(a.schema@, b.schema@) {
        Ordering::Equal => text_order(a.name@, b.name@),
        decided => decided,
    }
}

pub open spec fn one_name(a: TableName, b: TableName) -> bool { a.schema@ == b.schema@ && a.name@ == b.name@ }

/// Two tables tie exactly where they have the same names.
pub proof fn two_names(a: TableName, b: TableName)
    ensures (name_order(a, b) == Ordering::Equal) == one_name(a, b),
{
    two_texts(a.schema@, b.schema@);
    two_texts(a.name@, b.name@);
}

/// What an ordered set or map of tables needs.
pub proof fn names_are_ordered()
    ensures
        obeys_cmp::<TableName>(),
        forall|a: TableName, b: TableName| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_name(a, b),
{
    broadcast use group_laws_cmp;
    texts_are_ordered();
    texts_compare_by_their_bytes();
    assert(obeys_cmp::<(String, String)>());
    let names = |table: TableName| (table.schema, table.name);
    assert forall|x: TableName, y: TableName| #[trigger] x.eq_spec(&y) == names(x).eq_spec(&names(y)) by {
        assert(x.schema.eq_spec(&y.schema) == (x.schema@ == y.schema@));
        assert(x.name.eq_spec(&y.name) == (x.name@ == y.name@));
    }
    assert forall|x: TableName, y: TableName| #[trigger] x.partial_cmp_spec(&y) == names(x).partial_cmp_spec(&names(y)) by {
        assert(x.schema.partial_cmp_spec(&y.schema) == Some(text_order(x.schema@, y.schema@)));
        assert(x.name.partial_cmp_spec(&y.name) == Some(text_order(x.name@, y.name@)));
    }
    assert forall|x: TableName, y: TableName| #[trigger] x.cmp_spec(&y) == names(x).cmp_spec(&names(y)) by {
        assert(x.schema.cmp_spec(&y.schema) == text_order(x.schema@, y.schema@));
        assert(x.name.cmp_spec(&y.name) == text_order(x.name@, y.name@));
    }
    lawful_through::<TableName, (String, String)>(names);
    assert forall|a: TableName, b: TableName| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_name(a, b) by {
        two_names(a, b);
    }
}

/// The equality and ordering specs of `TableName`.
pub proof fn table_name_specs(x: TableName, y: TableName)
    ensures
        x.eq_spec(&y) == one_name(x, y),
        x.partial_cmp_spec(&y) == Some(name_order(x, y)),
        x.cmp_spec(&y) == name_order(x, y),
{}

impl orders::PartialEqSpecImpl for TableName {
    open spec fn obeys_eq_spec() -> bool { true }
    closed spec fn eq_spec(&self, other: &Self) -> bool { one_name(*self, *other) }
}

impl orders::PartialOrdSpecImpl for TableName {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    closed spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(name_order(*self, *other)) }
}

impl orders::OrdSpecImpl for TableName {
    open spec fn obeys_cmp_spec() -> bool { true }
    closed spec fn cmp_spec(&self, other: &Self) -> Ordering { name_order(*self, *other) }
}

}

impl PartialEq for TableName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_name(*self, *other)))]
    fn eq(&self, other: &Self) -> bool { self.schema == other.schema && self.name == other.name }
}

impl Eq for TableName {}

impl PartialOrd for TableName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(name_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for TableName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == name_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { texts_compare_by_their_bytes(); }
        match self.schema.cmp(&other.schema) {
            Ordering::Equal => self.name.cmp(&other.name),
            decided => decided,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{TableName, is_parent_table};

    #[test]
    fn only_the_engine_bounds_table_is_the_parent_table() {
        for (schema, name, parent) in [("rtdb", "bounds", true), ("rtdb", "bound_ends", false), ("app", "bounds", false)] {
            let table = TableName::new(schema, name).unwrap().table_ref();
            assert_eq!(table.schema, schema);
            assert_eq!(table.table, name);
            assert_eq!(is_parent_table(&table), parent);
        }
        assert!(TableName::new("app", "_private").is_none());
        assert!(TableName::new("rtdb", "receipts").is_none());
        assert!(TableName::new("public", "bounds").is_none());
    }

    #[test]
    fn a_table_compares_by_schema_and_then_by_name() {
        let names = [("", "z"), ("a", ""), ("a", "b"), ("a", "c"), ("ab", "a"), ("b", "a")]
            .map(|(schema, name)| TableName { schema: schema.into(), name: name.into() });
        for (i, left) in names.iter().enumerate() {
            for (j, right) in names.iter().enumerate() {
                assert_eq!((left.cmp(right), left == right), (i.cmp(&j), i == j), "{left:?} {right:?}");
                assert_eq!((&left.schema, &left.name).cmp(&(&right.schema, &right.name)), left.cmp(right));
            }
        }
    }
}
