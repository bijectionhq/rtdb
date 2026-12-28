//! The key of one bound, and the order of such keys.
//!
//! A batch finds the charges of a bound, its group and its verdict in ordered maps under this key. A map answers by the order of
//! its keys, so [`bounds_are_ordered`] proves that order lawful: two charges meet in one group exactly where the table, the
//! index and the scope agree. It is the order that the derived comparison had. The Verus area is `named_keys`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_schema::model::TableName;
#[cfg(verus_keep_ghost)]
use rtdb_domain::typed_tables::table_name::{name_order, names_are_ordered, one_name, table_name_specs, two_names};
#[cfg(verus_keep_ghost)]
use {
    rtdb_scalar::byte_order_keys::{byte_order, byte_strings_are_ordered, byte_strings_compare_lexicographically, two_byte_strings},
    rtdb_value::lawful_keys::lawful_through,
    rtdb_scalar::text_order::{text_order, texts_are_ordered, texts_compare_by_their_bytes, two_texts},
};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_partial_ord},
    prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

/// One bound: the bounded total `index` of `table` at one scope group, `scope` the encoded values of its scope columns.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct BoundKey {
    pub table: TableName,
    pub index: String,
    pub scope: Vec<u8>,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The order of two bounds: by table, then by index, then by the bytes of the scope.
pub open spec fn bound_order(a: BoundKey, b: BoundKey) -> Ordering {
    match name_order(a.table, b.table) {
        Ordering::Equal => match text_order(a.index@, b.index@) {
            Ordering::Equal => byte_order(a.scope@, b.scope@),
            decided => decided,
        },
        decided => decided,
    }
}

pub open spec fn one_bound(a: BoundKey, b: BoundKey) -> bool {
    one_name(a.table, b.table) && a.index@ == b.index@ && a.scope@ == b.scope@
}

/// Two bounds tie exactly where the table, the index and the scope agree.
pub proof fn two_bounds(a: BoundKey, b: BoundKey)
    ensures (bound_order(a, b) == Ordering::Equal) == one_bound(a, b),
{
    two_names(a.table, b.table);
    two_texts(a.index@, b.index@);
    two_byte_strings(a.scope@, b.scope@);
}

/// What an ordered set or map of bounds needs.
pub proof fn bounds_are_ordered()
    ensures
        obeys_cmp::<BoundKey>(),
        forall|a: BoundKey, b: BoundKey| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_bound(a, b),
{
    broadcast use group_laws_cmp;
    names_are_ordered();
    texts_are_ordered();
    texts_compare_by_their_bytes();
    byte_strings_are_ordered();
    byte_strings_compare_lexicographically::<0>();
    assert(obeys_cmp::<(TableName, String, Vec<u8>)>());
    let parts = |bound: BoundKey| (bound.table, bound.index, bound.scope);
    assert forall|x: BoundKey, y: BoundKey| #[trigger] x.eq_spec(&y) == parts(x).eq_spec(&parts(y)) by {
        table_name_specs(x.table, y.table);
        assert(x.table.eq_spec(&y.table) == one_name(x.table, y.table));
        assert(x.index.eq_spec(&y.index) == (x.index@ == y.index@));
        assert(x.scope.eq_spec(&y.scope) == (x.scope@ == y.scope@)) by {
            reveal(obeys_cmp_partial_ord);
            assert(x.scope.partial_cmp_spec(&y.scope) == Some(byte_order(x.scope@, y.scope@)));
            two_byte_strings(x.scope@, y.scope@);
        }
    }
    assert forall|x: BoundKey, y: BoundKey| #[trigger] x.partial_cmp_spec(&y) == parts(x).partial_cmp_spec(&parts(y)) by {
        table_name_specs(x.table, y.table);
        assert(x.table.partial_cmp_spec(&y.table) == Some(name_order(x.table, y.table)));
        assert(x.index.partial_cmp_spec(&y.index) == Some(text_order(x.index@, y.index@)));
        assert(x.scope.partial_cmp_spec(&y.scope) == Some(byte_order(x.scope@, y.scope@)));
    }
    assert forall|x: BoundKey, y: BoundKey| #[trigger] x.cmp_spec(&y) == parts(x).cmp_spec(&parts(y)) by {
        table_name_specs(x.table, y.table);
        assert(x.table.cmp_spec(&y.table) == name_order(x.table, y.table));
        assert(x.index.cmp_spec(&y.index) == text_order(x.index@, y.index@));
        assert(x.scope.cmp_spec(&y.scope) == byte_order(x.scope@, y.scope@));
    }
    lawful_through::<BoundKey, (TableName, String, Vec<u8>)>(parts);
    assert forall|a: BoundKey, b: BoundKey| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> one_bound(a, b) by {
        two_bounds(a, b);
    }
}

impl orders::PartialEqSpecImpl for BoundKey {
    open spec fn obeys_eq_spec() -> bool { true }
    closed spec fn eq_spec(&self, other: &Self) -> bool { one_bound(*self, *other) }
}

impl orders::PartialOrdSpecImpl for BoundKey {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    closed spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(bound_order(*self, *other)) }
}

impl orders::OrdSpecImpl for BoundKey {
    open spec fn obeys_cmp_spec() -> bool { true }
    closed spec fn cmp_spec(&self, other: &Self) -> Ordering { bound_order(*self, *other) }
}
}

impl PartialEq for BoundKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_bound(*self, *other)))]
    fn eq(&self, other: &Self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { two_bounds(*self, *other); }
        matches!(self.cmp(other), Ordering::Equal)
    }
}

impl Eq for BoundKey {}

impl PartialOrd for BoundKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(bound_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for BoundKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bound_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { texts_compare_by_their_bytes(); byte_strings_compare_lexicographically::<0>(); }
        match self.table.cmp(&other.table) {
            Ordering::Equal => match self.index.cmp(&other.index) {
                Ordering::Equal => self.scope.cmp(&other.scope),
                decided => decided,
            },
            decided => decided,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BoundKey, TableName};

    #[test]
    fn a_bound_compares_by_table_index_and_scope() {
        let bounds = [("a", "x", vec![]), ("a", "x", vec![0]), ("a", "x", vec![0, 0]), ("a", "x", vec![0xff]), ("a", "y", vec![]), ("b", "", vec![])]
            .map(|(name, index, scope)| BoundKey { table: TableName { schema: "app".into(), name: name.into() }, index: index.into(), scope });
        for (i, left) in bounds.iter().enumerate() {
            for (j, right) in bounds.iter().enumerate() {
                assert_eq!((left.cmp(right), left == right), (i.cmp(&j), i == j), "{left:?} {right:?}");
                assert_eq!((&left.table, &left.index, &left.scope).cmp(&(&right.table, &right.index, &right.scope)), left.cmp(right));
            }
        }
    }
}
