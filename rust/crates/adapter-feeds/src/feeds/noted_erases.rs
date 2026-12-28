//! The erases that a page tells of a row or of a range, one for each version, and whether the histories that the page read
//! name each row that it has to tell of.
//!
//! An erase can take the postings of its row along with its key. A page that reads the histories by their names would then
//! forget the row, so it asks [`all_named`] first and reads the whole range otherwise. Verus area `page_chain`.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};

use rtdb_storage_encoding::id::Iid;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::iid_order::iids_are_ordered;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord}, prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

use crate::ordered_reads::EraseLine;

/// The erases at one version, as one.
#[derive(Clone, Copy)]
pub(crate) struct NotedErase {
    /// The row can hold images that an erase left.
    pub(crate) repair: bool,
    pub(crate) line: EraseLine,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {vstd::laws_cmp::group_laws_cmp, group_btree_axioms};

/// `out` stands for both: what one of them leaves is put again, and no label is read where one of them has none.
pub(crate) open spec fn joins(out: NotedErase, one: NotedErase, other: NotedErase) -> bool {
    &&& out.repair == (one.repair || other.repair)
    &&& out.line is Inherited <==> one.line is Inherited || other.line is Inherited
}

proof fn versions_are_ordered()
    ensures obeys_cmp::<u64>(), obeys_cmp::<&u64>(), obeys_cmp_concrete_eq::<u64>(),
{
    reveal(obeys_cmp);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NotedErase {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures joins(out, self, other)))]
    fn with(self, other: Self) -> Self {
        let line = match self.line { EraseLine::Inherited => EraseLine::Inherited, EraseLine::Own => other.line };
        Self { repair: self.repair || other.repair, line }
    }
}

/// Notes one more erase at `at`. No version that was noted is lost, and none has two entries.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    btree_map_inv(old(notes)) ==> {
        &&& btree_map_inv(final(notes))
        &&& final(notes)@.dom() == old(notes)@.dom().insert(at)
        &&& forall|other: u64| other != at && #[trigger] old(notes)@.contains_key(other) ==> final(notes)@[other] == old(notes)@[other]
        &&& if old(notes)@.contains_key(at) { joins(final(notes)@[at], old(notes)@[at], erase) } else { final(notes)@[at] == erase }
    },
))]
pub(super) fn note(notes: &mut BTreeMap<u64, NotedErase>, at: u64, erase: NotedErase) {
    #[cfg(verus_keep_ghost)]
    proof! { versions_are_ordered(); }
    let joined = match notes.get(&at) { Some(held) => (*held).with(erase), None => erase };
    notes.insert(at, joined);
    #[cfg(verus_keep_ghost)]
    proof! { if btree_map_inv(old(notes)) { assert(notes@.dom() =~= old(notes)@.dom().insert(at)); } }
}

/// Whether the histories that the page read by name hold each row that the page tells an erase of.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_set_inv(erased) && btree_set_inv(named) ==> out == erased@.subset_of(named@),
))]
pub(super) fn all_named(erased: &BTreeSet<Iid>, named: &BTreeSet<Iid>) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        iids_are_ordered();
        broadcast use axiom_key_obeys_cmp_spec_meaning;
    }
    let rows = erased.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = rows.remaining(); }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            btree_set_inv(erased) ==> all.unref().to_set() == erased@,
            obeys_cmp::<Iid>(), obeys_cmp_concrete_eq::<Iid>(),
            btree_set_inv(named) ==> forall|k: int| 0 <= k < iter.index@ ==> named@.contains(*(#[trigger] all[k])),
    ))]
    for row in rows {
        #[cfg(verus_keep_ghost)]
        proof! { assert(*all[iter.index@ as int] == *row); }
        if !named.contains(row) {
            #[cfg(verus_keep_ghost)]
            proof! {
                if btree_set_inv(erased) {
                    all.unref().to_set_ensures();
                    assert(all.unref()[iter.index@ as int] == *row);
                    assert(all.unref().to_set().contains(*row));
                }
            }
            return false;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if btree_set_inv(erased) && btree_set_inv(named) {
            all.unref().to_set_ensures();
            assert forall|row: Iid| erased@.contains(row) implies #[trigger] named@.contains(row) by {
                assert(all.unref().contains(row));
                let k = choose|k: int| 0 <= k < all.unref().len() && all.unref()[k] == row;
                assert(*all[k] == row);
            }
        }
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_page_by_name_needs_the_name_of_each_erased_row() {
        let rows = |ids: &[u8]| ids.iter().map(|id| Iid([*id; 16])).collect::<BTreeSet<_>>();
        assert!(all_named(&rows(&[]), &rows(&[])) && all_named(&rows(&[2, 4]), &rows(&[1, 2, 4])));
        assert!(!all_named(&rows(&[2, 3]), &rows(&[1, 2, 4])) && !all_named(&rows(&[9]), &rows(&[])));
    }

    /// Unrun.
    #[test]
    fn two_erases_at_one_version_are_noted_as_one() {
        let (own, inherited) = (NotedErase { repair: false, line: EraseLine::Own }, NotedErase { repair: true, line: EraseLine::Inherited });
        let mut notes = BTreeMap::new();
        for (at, erase) in [(7, inherited), (7, own), (3, own)] { note(&mut notes, at, erase); }
        let told: Vec<_> = notes.iter().map(|(at, erase)| (*at, erase.repair, erase.line)).collect();
        assert_eq!(told, [(3, false, EraseLine::Own), (7, true, EraseLine::Inherited)]);
    }
}
