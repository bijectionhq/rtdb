//! When an operator's word that a segment is lost is complete, and whose keepers it may name. Verus area `operator_evidence`.
//!
//! The word gives up records that were acknowledged, and nothing takes it back. So it names each keeper once, it says how the
//! end of their instances was established, and for the segment before the lost one it names only that segment's members.
//! Whether the named keepers are a lost quorum is Logkeeper's to say.

#![allow(unexpected_cfgs, clippy::len_zero)]

use std::collections::BTreeSet;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

/// What an operator states of a loss. Each field says whether that part of the statement is there.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Stated {
    /// The termination was confirmed, and not only a loss of contact.
    pub(super) confirmed: bool,
    /// The terminated instances are named.
    pub(super) instances: bool,
    /// It is said how the termination was established.
    pub(super) grounds: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq;

pub(crate) proof fn ids_are_plain()
    ensures obeys_cmp::<u128>(), obeys_cmp_concrete_eq::<u128>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

/// Each keeper is named once.
pub(crate) open spec fn once(ids: Seq<u128>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ids.len() ==> #[trigger] ids[i] != #[trigger] ids[j]
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> once(ids@)))]
fn each_once(ids: &[u128]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { ids_are_plain(); }
    let mut seen: BTreeSet<u128> = BTreeSet::new();
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<u128>(), obeys_cmp_concrete_eq::<u128>(), btree_set_inv(&seen),
            at <= ids.len(),
            forall|i: int, j: int| 0 <= i < j < at ==> #[trigger] ids@[i] != #[trigger] ids@[j],
            forall|i: int| 0 <= i < at ==> seen@.contains(#[trigger] ids@[i]),
            forall|id: u128| #[trigger] seen@.contains(id) ==> exists|i: int| 0 <= i < at && #[trigger] ids@[i] == id,
        decreases ids.len() - at,
    ))]
    while at < ids.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = seen@; }
        if !seen.insert(ids[at]) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(before.contains(ids@[at as int]));
                let i = choose|i: int| 0 <= i < at && #[trigger] ids@[i] == ids@[at as int];
                assert(ids@[i] == ids@[at as int]);
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(seen@ == before.insert(ids@[at as int]));
            assert forall|id: u128| #[trigger] seen@.contains(id) implies exists|i: int| 0 <= i < at + 1 && #[trigger] ids@[i] == id by {
                if id == ids@[at as int] {
                    assert(0 <= at < at + 1 && ids@[at as int] == id);
                } else {
                    assert(before.contains(id));
                    let i = choose|i: int| 0 <= i < at && #[trigger] ids@[i] == id;
                    assert(0 <= i < at + 1 && ids@[i] == id);
                }
            }
        }
        at += 1;
    }
    true
}

/// Whether the statement is complete. `keepers` are the lost ones, and `replaced` those of the segment before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> stated.confirmed && stated.instances && stated.grounds && keepers@.len() > 0 && once(keepers@) && once(replaced@),
))]
pub(super) fn complete(stated: Stated, keepers: &[u128], replaced: &[u128]) -> bool {
    stated.confirmed && stated.instances && stated.grounds && keepers.len() > 0 && each_once(keepers) && each_once(replaced)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> members@.contains(named)))]
fn is_member(members: &[u128], named: u128) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= members.len(), forall|i: int| 0 <= i < at ==> #[trigger] members@[i] != named,
        decreases members.len() - at,
    ))]
    while at < members.len() {
        if members[at] == named {
            return true;
        }
        at += 1;
    }
    false
}

/// Whether each keeper of `named` is one of `members`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> forall|i: int| 0 <= i < named@.len() ==> members@.contains(#[trigger] named@[i]),
))]
pub(super) fn names_only(named: &[u128], members: &[u128]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= named.len(), forall|i: int| 0 <= i < at ==> members@.contains(#[trigger] named@[i]),
        decreases named.len() - at,
    ))]
    while at < named.len() {
        if !is_member(members, named[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!members@.contains(named@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}
