//! What one write says that it changed in a table: its rows, and the keys that they were put under.
//!
//! A decision that read an older head may commit only past writes that changed nothing it read. So a row that the write
//! changed and the touch does not name is a lost update. Every row enters by [`TableTouch::row`], for a write that was
//! just decided and for one that was moved to a later position alike.
//!
//! Verus area `write_touch`.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, btree_map};

use rtdb_storage_encoding::{id::Iid, index_key::KeySpan};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::iid_order::iids_are_ordered;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

use super::reach::Reach;

/// The key that a written row was put under, as a range of keys finds it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum RowKey {
    /// The bytes of its `_id`.
    Ordered(Vec<u8>),
    /// It is put, and its `_id` has no byte order: any range may hold it.
    Unordered,
    /// It is deleted or erased, or its put has no `_id`: it enters no range. A read that held it names its iid.
    Keyless,
}

/// One table's part of a [`ReadFootprint`](super::ReadFootprint).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) struct TableTouch {
    /// The write may have changed any row of the table.
    whole: bool,
    /// It put a row whose key has no byte order. A range may hold that row, and the rows of the others are still exact.
    unordered: bool,
    /// Each row written, with the key it was put under.
    rows: BTreeMap<Iid, Option<Vec<u8>>>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) type Rows = Map<Iid, Option<Vec<u8>>>;

impl RowKey {
    pub(crate) open spec fn held(self) -> Option<Vec<u8>> {
        match self {
            RowKey::Ordered(bytes) => Some(bytes),
            RowKey::Unordered | RowKey::Keyless => None,
        }
    }
}

/// The rows after one more. The first key of a row stays.
pub(crate) open spec fn with_row(rows: Rows, iid: Iid, key: RowKey) -> Rows {
    rows.insert(iid, if rows.contains_key(iid) && rows[iid] is Some { rows[iid] } else { key.held() })
}

pub(crate) open spec fn names_a_key(rows: Rows, span: KeySpan<'_>) -> bool {
    exists|iid: Iid| #[trigger] rows.contains_key(iid) && rows[iid] is Some && span.has(rows[iid]->0@)
}

impl TableTouch {
    pub(crate) closed spec fn anywhere(self) -> bool { self.whole }

    pub(crate) closed spec fn has_unordered(self) -> bool { self.unordered }

    pub(crate) closed spec fn at(self) -> Rows { self.rows@ }

    /// The map was built under the order of its rows.
    pub(crate) closed spec fn stands(self) -> bool { btree_map_inv(&self.rows) }
}

/// A walk of the rows meets each of them.
spec fn walks(all: Seq<(&Iid, &Option<Vec<u8>>)>, rows: Rows) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> rows.contains_key(*(#[trigger] all[k]).0) && rows[*all[k].0] == *all[k].1
    &&& forall|iid: Iid| #[trigger] rows.contains_key(iid) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == iid
}

proof fn rows_walk(all: Seq<(&Iid, &Option<Vec<u8>>)>, rows: Rows)
    requires
        forall|k: int| 0 <= k < all.len() ==> #[trigger] rows.contains_key(*all[k].0) && rows[*all[k].0] == *all[k].1,
        forall|iid: Iid| #[trigger] rows.contains_key(iid) ==> all.contains((&iid, &rows[iid])),
    ensures walks(all, rows),
{
    assert forall|k: int| 0 <= k < all.len() implies rows.contains_key(*(#[trigger] all[k]).0) && rows[*all[k].0] == *all[k].1 by {
        let _ = rows.contains_key(*all[k].0);
    }
    assert forall|iid: Iid| #[trigger] rows.contains_key(iid) implies
        exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == iid by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&iid, &rows[iid]);
        assert(*all[k].0 == iid);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TableTouch {
    /// A write that names the table and no row of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(), !out.anywhere(), !out.has_unordered(), out.at() == Map::<Iid, Option<Vec<u8>>>::empty(),
    ))]
    pub(crate) fn none() -> Self { Self { whole: false, unordered: false, rows: BTreeMap::new() } }

    /// The write may have changed any row of the table.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).anywhere(),
        final(self).has_unordered() == old(self).has_unordered(),
        final(self).at() == old(self).at(),
        old(self).stands() ==> final(self).stands(),
    ))]
    pub(super) fn everywhere(&mut self) { self.whole = true; }

    /// The write wrote the row `iid` under `key`.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).anywhere() == old(self).anywhere(),
        final(self).has_unordered() == (old(self).has_unordered() || key is Unordered),
        old(self).stands() ==> final(self).stands() && final(self).at() == with_row(old(self).at(), iid, key),
    ))]
    pub(crate) fn row(&mut self, iid: Iid, key: RowKey) {
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq;
            iids_are_ordered();
        }
        let held = match key {
            RowKey::Ordered(bytes) => Some(bytes),
            RowKey::Unordered => {
                self.unordered = true;
                None
            }
            RowKey::Keyless => None,
        };
        if let Some(Some(first)) = self.rows.insert(iid, held) {
            self.rows.insert(iid, Some(first));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if old(self).stands() { assert(self.rows@ =~= with_row(old(self).at(), iid, key)); }
        }
    }

    /// Forgets the rows, for a write whose rows were all given new keys. The caller names each of them again.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).stands(),
        final(self).anywhere() == old(self).anywhere(),
        final(self).has_unordered() == old(self).has_unordered(),
        final(self).at() == Map::<Iid, Option<Vec<u8>>>::empty(),
    ))]
    pub(super) fn forget_rows(&mut self) { self.rows = BTreeMap::new(); }

    /// Whether the write wrote the row `iid`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.stands() ==> out == self.at().contains_key(*iid)))]
    pub(super) fn names(&self, iid: &Iid) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use lemma_btree_map_contains_key_ensures_if_obeys_cmp_concrete_eq;
            iids_are_ordered();
        }
        self.rows.contains_key(iid)
    }

    /// Whether the write put a row under a key of `span`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(),
        ensures out == names_a_key(self.at(), span),
    ))]
    pub(super) fn names_key_in(&self, span: KeySpan<'_>) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            iids_are_ordered();
            broadcast use axiom_key_obeys_cmp_spec_meaning;
        }
        let entries = self.rows.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = entries.remaining(); }
        #[cfg(verus_keep_ghost)]
        proof! { rows_walk(all, self.rows@); }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all, walks(all, self.rows@),
                forall|k: int| 0 <= k < iter.index@ && *(#[trigger] all[k]).1 is Some ==> !span.has(all[k].1->0@),
        ))]
        for (_row, key) in entries {
            #[cfg(verus_keep_ghost)]
            proof! { assert(*all[iter.index@ as int].0 == *_row && *all[iter.index@ as int].1 == *key); }
            if let Some(key) = key {
                if span.holds(key.as_slice()) {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(self.rows@.contains_key(*_row)); }
                    return true;
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|iid: Iid| #[trigger] self.rows@.contains_key(iid) && self.rows@[iid] is Some
                implies !span.has(self.rows@[iid]->0@) by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == iid;
                assert(*all[k].1 == self.rows@[iid]);
            }
        }
        false
    }

    /// The rows it names, in the order of their ids.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.stands() ==> out.remaining().unref().to_set() == self.at().dom(),
    ))]
    pub(super) fn iids(&self) -> btree_map::Keys<'_, Iid, Option<Vec<u8>>> {
        #[cfg(verus_keep_ghost)]
        proof! {
            iids_are_ordered();
            broadcast use axiom_key_obeys_cmp_spec_meaning;
        }
        self.rows.keys()
    }

    /// What the write did to the table for a read that asks for rows of which it names one iff `named`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.whole == self.anywhere(), out.unordered == self.has_unordered(), out.named == named,
    ))]
    pub(super) fn reach(&self, named: bool) -> Reach { Reach { whole: self.whole, unordered: self.unordered, named } }

    /// Whether the write may have changed the row `iid`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.stands() ==> out == (self.anywhere() || self.at().contains_key(*iid)),
    ))]
    pub(super) fn reaches_row(&self, iid: &Iid) -> bool { self.reach(self.names(iid)).row() }

    /// Whether the write named a row of the table, or may have changed any.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.anywhere() || self.has_unordered() || !self.at().is_empty()),
    ))]
    pub(super) fn reaches_table(&self) -> bool { self.of_the_table().keys() }

    /// What the write did to the table for a read of every row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.whole == self.anywhere(), out.unordered == self.has_unordered(), out.named == !self.at().is_empty(),
    ))]
    pub(super) fn of_the_table(&self) -> Reach { self.reach(!self.rows.is_empty()) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const ROW: Iid = Iid([4; 16]);

    fn key(bytes: &[u8]) -> RowKey { RowKey::Ordered(bytes.to_vec()) }

    #[test]
    fn a_row_that_is_deleted_and_put_again_is_found_by_its_key() {
        for order in [[RowKey::Keyless, key(b"m")], [key(b"m"), RowKey::Keyless]] {
            let mut touch = TableTouch::none();
            for key in order { touch.row(ROW, key); }
            assert!(touch.reaches_row(&ROW) && !touch.reaches_row(&Iid([5; 16])));
            assert!(touch.names_key_in(KeySpan::new(b"m", b"n")) && !touch.names_key_in(KeySpan::new(b"n", b"")));
        }
    }

    #[test]
    fn a_key_without_an_order_reaches_every_range_and_no_other_row() {
        let mut touch = TableTouch::none();
        assert!(!touch.reaches_table());
        touch.row(ROW, RowKey::Unordered);
        assert!(touch.reach(false).keys() && !touch.reaches_row(&Iid([5; 16])));
    }
}
