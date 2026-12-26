//! The ledger rows of one bound as the judge has read and moved them, and which of them it writes back.
//!
//! [`Moved::follows`] is the law: a row that isn't marked as moved stands as it was read. So a row that is stored otherwise than
//! the judge holds it is written back.
#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};

use crate::bound::ledger::BlockRow;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

/// `P` is the parent's row. The blocks stand by their owners.
pub(super) struct Moved<P> {
    parent: Option<P>,
    parent_moved: bool,
    blocks: BTreeMap<u64, BlockRow>,
    moved: BTreeSet<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {vstd::laws_cmp::group_laws_cmp, group_btree_axioms};

/// What the store answers for the block of an owner. An absent row reads as an empty block.
pub(super) type Stored = spec_fn(u64) -> BlockRow;

impl<P> Moved<P> {
    pub(super) closed spec fn stands(self) -> bool {
        &&& btree_map_inv(&self.blocks) && btree_set_inv(&self.moved)
        &&& self.parent_moved ==> self.parent is Some
        &&& forall|owner: u64| #[trigger] self.moved@.contains(owner) ==> self.blocks@.contains_key(owner)
    }

    pub(super) closed spec fn parent_row(self) -> Option<P> { self.parent }

    pub(super) closed spec fn held(self) -> Map<u64, BlockRow> { self.blocks@ }

    /// The block of `owner` is written back.
    pub(super) closed spec fn writes(self, owner: u64) -> bool { self.moved@.contains(owner) }

    pub(super) closed spec fn writes_parent(self) -> bool { self.parent_moved }

    /// Each row that is not written back stands as it is stored.
    pub(super) open spec fn follows(self, parent: P, stored: Stored) -> bool {
        &&& self.parent_row() matches Some(now) ==> (!self.writes_parent() ==> now == parent)
        &&& forall|owner: u64| #[trigger] self.held().contains_key(owner) && !self.writes(owner) ==> self.held()[owner] == stored(owner)
    }
}

/// A walk of a set of owners meets each of them.
spec fn walks(all: Seq<&u64>, owners: Set<u64>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> owners.contains(*(#[trigger] all[k]))
    &&& forall|owner: u64| #[trigger] owners.contains(owner) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == owner
}

proof fn owners_walk(all: Seq<&u64>, owners: Set<u64>)
    requires all.unref().to_set() == owners,
    ensures walks(all, owners),
{
    all.unref().to_set_ensures();
    assert forall|k: int| 0 <= k < all.len() implies owners.contains(*(#[trigger] all[k])) by {
        assert(all.unref()[k] == *all[k]);
        assert(all.unref().to_set().contains(all.unref()[k]));
    }
    assert forall|owner: u64| #[trigger] owners.contains(owner) implies exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == owner by {
        assert(all.unref().contains(owner));
        let k = choose|k: int| 0 <= k < all.unref().len() && all.unref()[k] == owner;
        assert(*all[k] == owner);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P> Moved<P> {
    /// Rows that were read, or that another write of the batch stores. None is written back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires btree_map_inv(&blocks),
        ensures
            out.stands(), out.parent_row() == parent, out.held() == blocks@, !out.writes_parent(),
            forall|owner: u64| !#[trigger] out.writes(owner),
    ))]
    pub(super) fn read(parent: Option<P>, blocks: BTreeMap<u64, BlockRow>) -> Self {
        Self { parent, parent_moved: false, blocks, moved: BTreeSet::new() }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match self.parent_row() { Some(row) => Some(&row), None => None })))]
    pub(super) fn parent(&self) -> Option<&P> { self.parent.as_ref() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.held()))]
    pub(super) fn blocks(&self) -> &BTreeMap<u64, BlockRow> { &self.blocks }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.writes_parent()))]
    pub(super) fn is_parent_moved(&self) -> bool { self.parent_moved }

    /// Takes the parent as the store has it. One that is held stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(),
            final(self).parent_row() == (if old(self).parent_row() is Some { old(self).parent_row() } else { Some(parent) }),
            forall|p: P, stored: Stored| old(self).follows(p, stored) && p == parent ==> #[trigger] final(self).follows(p, stored),
    ))]
    pub(super) fn read_parent(&mut self, parent: P) {
        if self.parent.is_none() { self.parent = Some(parent); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.held() == old(self).held());
            assert(self.moved@ == old(self).moved@);
            assert(self.writes_parent() == old(self).writes_parent());
            assert forall|p: P, stored: Stored|
                old(self).follows(p, stored) && p == parent
                && (self.parent_row() matches Some(now) ==> (!self.writes_parent() ==> now == p))
                implies #[trigger] self.follows(p, stored) by {
                assert forall|o: u64| #[trigger] self.held().contains_key(o) && !self.writes(o) implies self.held()[o] == stored(o) by {
                    assert(old(self).held().contains_key(o));
                }
            }
        }
    }

    /// Takes the block of `owner` as the store has it. One that is held stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(),
            final(self).held() == (if old(self).held().contains_key(owner) { old(self).held() } else { old(self).held().insert(owner, block) }),
            forall|p: P, stored: Stored| old(self).follows(p, stored) && stored(owner) == block ==> #[trigger] final(self).follows(p, stored),
    ))]
    pub(super) fn read_block(&mut self, owner: u64, block: BlockRow) {
        if !self.blocks.contains_key(&owner) { self.blocks.insert(owner, block); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.parent_row() == old(self).parent_row());
            assert(self.writes_parent() == old(self).writes_parent());
            assert(self.moved@ == old(self).moved@);
            assert forall|p: P, stored: Stored|
                old(self).follows(p, stored) && stored(owner) == block
                implies #[trigger] self.follows(p, stored) by {
                assert forall|o: u64| #[trigger] self.held().contains_key(o) && !self.writes(o) implies self.held()[o] == stored(o) by {
                    if o != owner { assert(old(self).held().contains_key(o)); }
                }
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).parent_row() == Some(parent), final(self).writes_parent(), final(self).held() == old(self).held(),
            forall|p: P, stored: Stored| #[trigger] old(self).follows(p, stored) ==> final(self).follows(p, stored),
    ))]
    pub(super) fn move_parent(&mut self, parent: P) {
        self.parent = Some(parent);
        self.parent_moved = true;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.held() == old(self).held());
            assert(self.moved@ == old(self).moved@);
            assert forall|p: P, stored: Stored|
                old(self).follows(p, stored) && self.writes_parent()
                implies #[trigger] self.follows(p, stored) by {
                assert forall|o: u64| #[trigger] self.held().contains_key(o) && !self.writes(o) implies self.held()[o] == stored(o) by {
                    assert(old(self).held().contains_key(o));
                }
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).held() == old(self).held().insert(owner, block), final(self).writes(owner),
            final(self).parent_row() == old(self).parent_row(), final(self).writes_parent() == old(self).writes_parent(),
            forall|p: P, stored: Stored| #[trigger] old(self).follows(p, stored) ==> final(self).follows(p, stored),
    ))]
    pub(super) fn move_block(&mut self, owner: u64, block: BlockRow) {
        self.blocks.insert(owner, block);
        self.moved.insert(owner);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.parent_row() == old(self).parent_row());
            assert(self.writes_parent() == old(self).writes_parent());
            assert forall|p: P, stored: Stored|
                old(self).follows(p, stored) && self.writes(owner)
                implies #[trigger] self.follows(p, stored) by {
                assert forall|o: u64| #[trigger] self.held().contains_key(o) && !self.writes(o) implies self.held()[o] == stored(o) by {
                    assert(o != owner);
                    assert(old(self).held().contains_key(o));
                    assert(!old(self).writes(o));
                }
            }
        }
    }

    /// Takes `block` for the one that is held. It is written back where it differs.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).held() == old(self).held().insert(owner, block),
            final(self).parent_row() == old(self).parent_row(), final(self).writes_parent() == old(self).writes_parent(),
            final(self).writes(owner) == (old(self).writes(owner) || !old(self).held().contains_key(owner) || old(self).held()[owner] != block),
            forall|p: P, stored: Stored| #[trigger] old(self).follows(p, stored) ==> final(self).follows(p, stored),
    ))]
    pub(super) fn settle_block(&mut self, owner: u64, block: BlockRow) {
        let stays = match self.blocks.get(&owner) {
            Some(held) => is_same(held, &block),
            None => false,
        };
        if !stays { self.moved.insert(owner); }
        self.blocks.insert(owner, block);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.parent_row() == old(self).parent_row());
            assert(self.writes_parent() == old(self).writes_parent());
            assert forall|p: P, stored: Stored|
                old(self).follows(p, stored)
                && (self.writes(owner) || (old(self).held().contains_key(owner) && old(self).held()[owner] == block))
                implies #[trigger] self.follows(p, stored) by {
                assert forall|o: u64| #[trigger] self.held().contains_key(o) && !self.writes(o) implies self.held()[o] == stored(o) by {
                    assert(old(self).held().contains_key(o));
                    assert(!old(self).writes(o));
                }
            }
        }
    }

    /// Every block that is written back, as the judge leaves it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(),
        ensures
            forall|i: int| 0 <= i < out@.len() ==> self.writes((#[trigger] out@[i]).0) && self.held()[out@[i].0] == out@[i].1,
            forall|p: P, stored: Stored, owner: u64| #[trigger] self.follows(p, stored) && #[trigger] self.held().contains_key(owner)
                && self.held()[owner] != stored(owner) ==> exists|i: int| 0 <= i < out@.len() && #[trigger] out@[i] == (owner, self.held()[owner]),
    ))]
    pub(super) fn written(&self) -> Vec<(u64, BlockRow)> {
        let mut out = Vec::new();
        let owners = self.moved.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = owners.remaining(); }
        #[cfg(verus_keep_ghost)]
        proof! { owners_walk(all, self.moved@); }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                self.stands(),
                walks(all, self.moved@),
                out@.len() == iter.index@,
                forall|k: int| 0 <= k < iter.index@ ==> #[trigger] out@[k] == (*all[k], self.blocks@[*all[k]]),
        ))]
        for owner in owners {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*all[iter.index@ as int] == *owner);
                assert(self.moved@.contains(*owner));
            }
            if let Some(block) = self.blocks.get(owner) { out.push((*owner, *block)); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < out@.len() implies self.writes((#[trigger] out@[i]).0) && self.held()[out@[i].0] == out@[i].1 by {
                assert(self.moved@.contains(*all[i]));
            }
            assert forall|p: P, stored: Stored, owner: u64| #[trigger] self.follows(p, stored) && #[trigger] self.held().contains_key(owner)
                && self.held()[owner] != stored(owner) implies exists|i: int| 0 <= i < out@.len() && #[trigger] out@[i] == (owner, self.held()[owner]) by {
                assert(self.moved@.contains(owner));
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == owner;
                assert(out@[k] == (owner, self.held()[owner]));
            }
        }
        out
    }

    /// The owners whose blocks end with the account: those that its parent `listed`, and those that the judge moved.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(),
        ensures forall|owner: u64| #[trigger] out@.contains(owner) == (listed@.contains(owner) || self.writes(owner)),
    ))]
    pub(super) fn ended(&self, listed: &[u64]) -> BTreeSet<u64> {
        let mut out = BTreeSet::new();
        let mut next = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= listed@.len(),
                btree_set_inv(&out),
                forall|owner: u64| #[trigger] out@.contains(owner) == exists|i: int| 0 <= i < next && #[trigger] listed@[i] == owner,
            decreases listed@.len() - next,
        ))]
        while next < listed.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = out@; }
            out.insert(listed[next]);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|owner: u64| #[trigger] out@.contains(owner) == exists|i: int| 0 <= i < next + 1 && #[trigger] listed@[i] == owner by {
                    if before.contains(owner) {
                        let i = choose|i: int| 0 <= i < next && #[trigger] listed@[i] == owner;
                        assert(0 <= i < next + 1 && listed@[i] == owner);
                    }
                    if exists|i: int| 0 <= i < next + 1 && #[trigger] listed@[i] == owner {
                        let i = choose|i: int| 0 <= i < next + 1 && #[trigger] listed@[i] == owner;
                        if i < next { assert(before.contains(owner)); }
                    }
                }
            }
            next += 1;
        }
        let owners = self.moved.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = owners.remaining(); let ghost first = out@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            owners_walk(all, self.moved@);
            assert(forall|owner: u64| #[trigger] first.contains(owner) == listed@.contains(owner));
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all,
                walks(all, self.moved@),
                btree_set_inv(&out),
                forall|owner: u64| first.contains(owner) ==> #[trigger] out@.contains(owner),
                forall|owner: u64| #[trigger] out@.contains(owner) ==> first.contains(owner) || self.moved@.contains(owner),
                forall|k: int| 0 <= k < iter.index@ ==> out@.contains(*(#[trigger] all[k])),
        ))]
        for owner in owners {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(*all[iter.index@ as int] == *owner);
                assert(self.moved@.contains(*owner));
            }
            out.insert(*owner);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|owner: u64| #[trigger] out@.contains(owner) == (listed@.contains(owner) || self.writes(owner)) by {
                if self.moved@.contains(owner) {
                    let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == owner;
                    assert(out@.contains(*all[k]));
                }
            }
        }
        out
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*a == *b)))]
fn is_same(a: &BlockRow, b: &BlockRow) -> bool {
    a.spent == b.spent && a.headroom == b.headroom && a.lease_until == b.lease_until && a.lent_under == b.lent_under
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spent(spent: u64) -> BlockRow { BlockRow { spent, ..BlockRow::default() } }

    /// Unrun.
    #[test]
    fn a_row_is_written_back_exactly_where_it_was_moved() {
        let mut rows = Moved::read(None::<&str>, BTreeMap::new());
        rows.read_parent("stored");
        rows.read_block(1, spent(1));
        rows.read_block(2, spent(2));
        rows.settle_block(1, spent(1));
        assert!(rows.written().is_empty() && !rows.is_parent_moved());
        rows.settle_block(2, spent(3));
        rows.move_block(4, spent(4));
        rows.move_parent("moved");
        assert_eq!((rows.written(), rows.parent(), rows.is_parent_moved()), (vec![(2, spent(3)), (4, spent(4))], Some(&"moved"), true));
        assert_eq!(rows.ended(&[1, 2]), BTreeSet::from([1, 2, 4]));
    }
}
