//! The versions that a committed change advances: the catalog's, that of the erases, and that of each table it writes.
//!
//! `verification/verus/table_versions` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::id::TableRef;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::identity_order::{one_table, tables_are_ordered};
use std::collections::BTreeSet;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// The versions that a committed change advances, each by one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct VersionMask {
    pub(super) catalog: bool,
    pub(super) erasure: bool,
    pub(super) tables: BTreeSet<TableRef>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `tables` has a table of these two names.
pub open spec fn among(tables: Set<TableRef>, table: TableRef) -> bool {
    exists|held: TableRef| #[trigger] tables.contains(held) && one_table(held, table)
}

impl VersionMask {
    /// The set of the tables was built under the order of their names.
    pub closed spec fn stands(self) -> bool { btree_set_inv(&self.tables) }

    pub closed spec fn moves_catalog(self) -> bool { self.catalog }

    pub closed spec fn moves_erasure(self) -> bool { self.erasure }

    pub closed spec fn advances(self, table: TableRef) -> bool { among(self.tables@, table) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for VersionMask {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(), !out.moves_catalog(), !out.moves_erasure(),
        forall|table: TableRef| !(#[trigger] out.advances(table)),
    ))]
    fn default() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { tables_are_ordered(); }
        Self { catalog: false, erasure: false, tables: BTreeSet::new() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VersionMask {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.moves_catalog() == catalog, out.moves_erasure() == erasure,
        btree_set_inv(&tables) ==> out.stands(),
        forall|table: TableRef| #[trigger] out.advances(table) == among(tables@, table),
    ))]
    pub fn new(catalog: bool, erasure: bool, tables: BTreeSet<TableRef>) -> Self { Self { catalog, erasure, tables } }

    /// The advance of `table` alone.
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(40))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(), !out.moves_catalog(), !out.moves_erasure(),
        forall|other: TableRef| #[trigger] out.advances(other) == one_table(table, other),
    ))]
    pub fn table(table: TableRef) -> Self {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost target = table; }
        #[cfg(verus_keep_ghost)]
        proof! { tables_are_ordered(); }
        let mut tables = BTreeSet::new();
        let _added = tables.insert(table);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: TableRef| #[trigger] among(tables@, other) == one_table(target, other) by {
                if one_table(target, other) {
                    assert(tables@.contains(target));
                }
            }
        }
        Self { catalog: false, erasure: false, tables }
    }

    /// Adds the advance of `table`. A second one changes nothing, so one commit advances a version once.
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(40))]
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(),
            final(self).moves_catalog() == old(self).moves_catalog(),
            final(self).moves_erasure() == old(self).moves_erasure(),
            forall|other: TableRef| #[trigger] final(self).advances(other)
                == (old(self).advances(other) || one_table(*table, other)),
    ))]
    pub fn add(&mut self, table: &TableRef) {
        #[cfg(verus_keep_ghost)]
        proof! { tables_are_ordered(); }
        if !self.tables.contains(table) {
            let copy = table.clone();
            let _added = self.tables.insert(copy);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: TableRef| #[trigger] among(self.tables@, other)
                    == (among(old(self).tables@, other) || one_table(*table, other)) by {
                    if one_table(*table, other) {
                        assert(self.tables@.contains(copy));
                    } else if among(old(self).tables@, other) {
                        let held = choose|h: TableRef| #[trigger] old(self).tables@.contains(h) && one_table(h, other);
                        assert(self.tables@.contains(held));
                    }
                }
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> !self.moves_catalog() && !self.moves_erasure() && forall|table: TableRef| !(#[trigger] self.advances(table)),
    ))]
    pub fn is_empty(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            if forall|table: TableRef| !(#[trigger] self.advances(table)) {
                assert forall|held: TableRef| !(#[trigger] self.tables@.contains(held)) by {
                    if self.tables@.contains(held) { assert(self.advances(held)); }
                }
                assert(self.tables@ =~= Set::empty());
            }
        }
        !self.catalog && !self.erasure && self.tables.is_empty()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.moves_catalog()))]
    pub fn catalog(&self) -> bool { self.catalog }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.moves_erasure()))]
    pub fn erasure(&self) -> bool { self.erasure }
}
