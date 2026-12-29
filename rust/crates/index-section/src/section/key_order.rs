//! The order of the names of index sections.
//!
//! The head finds the statistics of a projection, the rows that they count and what an erase owes them in ordered maps under
//! this key. They answer by the order of the names, so [`sections_are_ordered`] proves that order lawful: two keys tie exactly
//! where the table, the projection and the generation agree. It is the order that the derived comparison had.
//! The Verus area is `section_order`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::SectionKey;
#[cfg(verus_keep_ghost)]
use {
    rtdb_scalar::byte_order_keys::{arrays_are_ordered, byte_order, byte_strings_compare_lexicographically, two_byte_strings},
    rtdb_value::lawful_keys::lawful_through,
    rtdb_storage_encoding::{
        id::TableRef, identity_order::{one_table, table_order, tables_are_ordered},
    },
    rtdb_scalar::text_order::two_texts,
};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_partial_ord}, prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The order of two sections: by table, then by the identity of the projection, then by generation.
#[verifier::opaque]
pub open spec fn section_order(a: SectionKey, b: SectionKey) -> Ordering {
    match table_order(a.table, b.table) {
        Ordering::Equal => match byte_order(a.identity@, b.identity@) {
            Ordering::Equal => a.generation.cmp_spec(&b.generation),
            decided => decided,
        },
        decided => decided,
    }
}

/// Two sections tie exactly where all that they name agrees.
pub proof fn two_sections(a: SectionKey, b: SectionKey)
    ensures (section_order(a, b) == Ordering::Equal) == (a.names() == b.names()),
{
    reveal(section_order);
    two_texts(a.table.schema@, b.table.schema@);
    two_texts(a.table.table@, b.table.table@);
    two_byte_strings(a.identity@, b.identity@);
}

/// What an ordered set or map of sections needs.
pub proof fn sections_are_ordered()
    ensures
        obeys_cmp::<SectionKey>(),
        forall|a: SectionKey, b: SectionKey| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a.names() == b.names(),
{
    broadcast use group_laws_cmp;
    tables_are_ordered();
    arrays_are_ordered::<32>();
    byte_strings_compare_lexicographically::<32>();
    assert(obeys_cmp::<(TableRef, [u8; 32], u64)>());
    let parts = |key: SectionKey| (key.table, key.identity, key.generation);
    assert forall|a: SectionKey, b: SectionKey| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a.names() == b.names() by {
        two_sections(a, b);
    }
    assert forall|x: SectionKey, y: SectionKey| #[trigger] x.eq_spec(&y) == parts(x).eq_spec(&parts(y)) by {
        assert(x.table.eq_spec(&y.table) == one_table(x.table, y.table));
        assert(x.identity.eq_spec(&y.identity) == (x.identity@ == y.identity@)) by {
            reveal(obeys_cmp_partial_ord);
            assert(x.identity.partial_cmp_spec(&y.identity) == Some(byte_order(x.identity@, y.identity@)));
            two_byte_strings(x.identity@, y.identity@);
        }
    }
    assert forall|x: SectionKey, y: SectionKey| #[trigger] x.partial_cmp_spec(&y) == parts(x).partial_cmp_spec(&parts(y)) by {
        reveal(section_order);
        assert(x.table.partial_cmp_spec(&y.table) == Some(table_order(x.table, y.table)));
        assert(x.identity.partial_cmp_spec(&y.identity) == Some(byte_order(x.identity@, y.identity@)));
    }
    assert forall|x: SectionKey, y: SectionKey| #[trigger] x.cmp_spec(&y) == parts(x).cmp_spec(&parts(y)) by {
        reveal(section_order);
        assert(x.table.cmp_spec(&y.table) == table_order(x.table, y.table));
        assert(x.identity.cmp_spec(&y.identity) == byte_order(x.identity@, y.identity@));
    }
    lawful_through::<SectionKey, (TableRef, [u8; 32], u64)>(parts);
}

impl orders::PartialEqSpecImpl for SectionKey {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.names() == other.names() }
}

impl orders::PartialOrdSpecImpl for SectionKey {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(section_order(*self, *other)) }
}

impl orders::OrdSpecImpl for SectionKey {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { section_order(*self, *other) }
}

}

impl PartialEq for SectionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.names() == other.names())))]
    fn eq(&self, other: &Self) -> bool { self.same(other) }
}

impl Eq for SectionKey {}

impl PartialOrd for SectionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(section_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for SectionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == section_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(section_order);
            byte_strings_compare_lexicographically::<32>();
        }
        match self.table.cmp(&other.table) {
            Ordering::Equal => match self.identity.cmp(&other.identity) {
                Ordering::Equal => self.generation.cmp(&other.generation),
                decided => decided,
            },
            decided => decided,
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_storage_encoding::id::TableRef;

    #[test]
    fn a_section_compares_by_table_identity_and_generation() {
        let sorted = [("a", "x", 0, 9), ("a", "x", 1, 0), ("a", "x", 1, 1), ("a", "x", 255, 0), ("a", "y", 0, 0), ("ab", "", 0, 0)]
            .map(|(schema, table, identity, generation)| SectionKey { table: TableRef::new(schema, table), identity: [identity; 32], generation });
        for (i, left) in sorted.iter().enumerate() {
            for (j, right) in sorted.iter().enumerate() {
                assert_eq!((left.cmp(right), left == right), (i.cmp(&j), i == j), "{left:?} {right:?}");
            }
        }
    }
}
