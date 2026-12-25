#![allow(unexpected_cfgs)]

//! Which files and which pages of a file a read of selected entities opens.
//!
//! The page index of a file is a tree. A branch over ids has a child for each base-four digit, and a branch over dates has
//! one for each date. [`walk`] leaves out a branch only where no wanted id lies between the ends of its path, and
//! [`leaves_out`] leaves out a file on the same ground. A walk that lost a leaf would hide its rows from every read. Each
//! child comes before its parent in the file, so a walk ends. The Verus area `iid_bounds` mounts this file.

use rtdb_value::id::Iid;

use crate::iid_bounds::path_bounds;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::iid_bounds::{a_path_encloses, alike, between, follows};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::trie::partition_step::iid_digit;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What a node of a page index is.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub enum Kind {
    Nil,
    /// One page of rows.
    Leaf,
    /// A child for each base-four digit of an id.
    Digits,
    /// A child for each date.
    Dates,
}

/// Operations for inspecting the tree of a page index.
#[derive(Clone, Copy)]
pub struct IndexOps<K, F, C> {
    pub kind: K,
    pub fan: F,
    pub child: C,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The tree of an index as a specification value.
pub ghost struct TreeShape {
    pub kind_of: spec_fn(usize) -> Kind,
    pub fan_of: spec_fn(usize) -> int,
    pub child_of: spec_fn(usize, int) -> Option<usize>,
}

pub open spec fn index_callable<K: Fn(usize) -> Kind, F: Fn(usize) -> usize, C: Fn(usize, usize) -> Option<usize>>(
    index: IndexOps<K, F, C>,
) -> bool {
    &&& forall|node: usize| #[trigger] (index.kind).requires((node,))
    &&& forall|node: usize| #[trigger] (index.fan).requires((node,))
    &&& forall|node: usize, n: usize, slot: usize|
        #[trigger] (index.fan).ensures((node,), n) && slot < n ==> #[trigger] (index.child).requires((node, slot))
    &&& forall|node: usize, n: usize, slot: usize, child: usize|
        #[trigger] (index.fan).ensures((node,), n) && slot < n
        && #[trigger] (index.child).ensures((node, slot), Some(child)) ==> child < node
}

pub open spec fn tree_shape_of<K: Fn(usize) -> Kind, F: Fn(usize) -> usize, C: Fn(usize, usize) -> Option<usize>>(
    index: IndexOps<K, F, C>,
) -> TreeShape {
    TreeShape {
        kind_of: |node: usize| choose|k: Kind| (index.kind).ensures((node,), k),
        fan_of: |node: usize| (choose|n: usize| (index.fan).ensures((node,), n)) as int,
        child_of: |node: usize, slot: int| choose|c: Option<usize>| #[trigger] (index.child).ensures((node, slot as usize), c),
    }
}

pub open spec fn index_ops<K: Fn(usize) -> Kind, F: Fn(usize) -> usize, C: Fn(usize, usize) -> Option<usize>>(
    index: IndexOps<K, F, C>, shape: TreeShape,
) -> bool {
    &&& forall|node: usize| #[trigger] (index.kind).requires((node,))
    &&& forall|node: usize, out: Kind| #[trigger] (index.kind).ensures((node,), out) ==> out == (shape.kind_of)(node)
    &&& forall|node: usize| #[trigger] (index.fan).requires((node,))
    &&& forall|node: usize, out: usize| #[trigger] (index.fan).ensures((node,), out) ==> out == (shape.fan_of)(node)
    &&& forall|node: usize, slot: usize| slot < (shape.fan_of)(node) ==> #[trigger] (index.child).requires((node, slot))
    &&& forall|node: usize, slot: usize, out: Option<usize>| slot < (shape.fan_of)(node)
        && #[trigger] (index.child).ensures((node, slot), out) ==> {
            &&& out == (shape.child_of)(node, slot as int)
            &&& out matches Some(child) ==> child < node
        }
}

pub open spec fn selects<W: Fn(&Iid, &Iid) -> bool>(may_want: W, wants: spec_fn(Seq<u8>) -> bool) -> bool {
    &&& forall|lower: &Iid, upper: &Iid| #[trigger] may_want.requires((lower, upper))
    &&& forall|lower: &Iid, upper: &Iid, out: bool| #[trigger] may_want.ensures((lower, upper), out)
        ==> (!out ==> forall|id: Seq<u8>| #[trigger] wants(id) && id.len() == 16 ==> !between(lower.0@, id, upper.0@))
}

pub open spec fn holds_bounds<M: Fn(&Iid) -> bool>(
    partition: Option<(Iid, Iid)>, recorded: Option<(Iid, Iid)>, may_hold: M, holds: spec_fn(Seq<u8>) -> bool,
) -> bool {
    &&& partition matches Some(ends) ==> forall|id: Seq<u8>| #[trigger] holds(id) ==> id.len() == 16 && between(ends.0.0@, id, ends.1.0@)
    &&& recorded matches Some(ends) ==> forall|id: Seq<u8>| #[trigger] holds(id) ==> id.len() == 16 && between(ends.0.0@, id, ends.1.0@)
    &&& forall|id: &Iid| #[trigger] may_hold.requires((id,))
    &&& forall|id: &Iid, out: bool| #[trigger] may_hold.ensures((id,), out) ==> (!out ==> !holds(id.0@))
}

/// The digits of `id` from `depth` on lead from `node` to `leaf`, through any dates.
pub open spec fn leads(shape: TreeShape, node: usize, id: Seq<u8>, depth: int, leaf: usize, steps: nat) -> bool
    decreases steps,
{
    steps > 0 && match (shape.kind_of)(node) {
        Kind::Nil => false,
        Kind::Leaf => node == leaf,
        Kind::Digits => {
            let digit = iid_digit(id, depth);
            0 <= digit < 4 && digit < (shape.fan_of)(node) && (shape.child_of)(node, digit) is Some
                && leads(shape, (shape.child_of)(node, digit)->Some_0, id, depth + 1, leaf, (steps - 1) as nat)
        },
        Kind::Dates => exists|slot: int| 0 <= slot < (shape.fan_of)(node) && (#[trigger] (shape.child_of)(node, slot)) is Some
            && leads(shape, (shape.child_of)(node, slot)->Some_0, id, depth, leaf, (steps - 1) as nat),
    }
}

/// `leaf` may hold rows of `id`: its digits lead there from `root`.
pub open spec fn reaches(shape: TreeShape, root: usize, id: Seq<u8>, leaf: usize) -> bool {
    exists|steps: nat| #[trigger] leads(shape, root, id, 0, leaf, steps)
}

/// How many visits `node` costs, with all that lies below it.
pub open spec fn visits(shape: TreeShape, node: usize) -> nat
    decreases node, 1int, 0int,
{
    1 + visits_below(shape, node, (shape.fan_of)(node) as nat)
}

/// How many visits the children of `node` before `end` cost.
pub open spec fn visits_below(shape: TreeShape, node: usize, end: nat) -> nat
    decreases node, 0int, end as int,
{
    if end == 0 {
        0
    } else {
        let child = (shape.child_of)(node, end - 1);
        visits_below(shape, node, (end - 1) as nat)
            + (if child is Some && child->Some_0 < node { visits(shape, child->Some_0) } else { 0nat })
    }
}

/// How many visits are left.
pub open spec fn visits_left(shape: TreeShape, pending: Seq<(usize, Vec<u8>)>) -> nat
    decreases pending.len(),
{
    if pending.len() == 0 {
        0
    } else {
        visits_left(shape, pending.drop_last()) + visits(shape, pending.last().0)
    }
}

pub open spec fn listed(leaves: Seq<(usize, (Iid, Iid))>, leaf: usize) -> bool {
    exists|k: int| 0 <= k < leaves.len() && (#[trigger] leaves[k]).0 == leaf
}

/// A node that is still to be visited leads to `leaf`.
pub open spec fn waits(shape: TreeShape, pending: Seq<(usize, Vec<u8>)>, id: Seq<u8>, leaf: usize) -> bool {
    exists|p: int, steps: nat| 0 <= p < pending.len() && follows(id, pending[p].1@)
        && #[trigger] leads(shape, pending[p].0, id, pending[p].1@.len() as int, leaf, steps)
}

pub open spec fn added(pending: Seq<(usize, Vec<u8>)>, from: int, node: usize, path: Seq<u8>) -> bool {
    exists|p: int| from <= p < pending.len() && (#[trigger] pending[p]).0 == node && pending[p].1@ == path
}

/// Every child of `node` before `end` is among the nodes that were added from `from` on.
pub open spec fn spread(
    shape: TreeShape, node: usize, path: Seq<u8>, digits: bool, pending: Seq<(usize, Vec<u8>)>, from: int, end: int,
) -> bool {
    forall|slot: int| 0 <= slot < end && (#[trigger] (shape.child_of)(node, slot)) is Some
        ==> added(pending, from, (shape.child_of)(node, slot)->Some_0, if digits { path.push(slot as u8) } else { path })
}

/// A visit of the last node loses no leaf: its children wait in its place, or it is the leaf, or no id of its path is asked for.
proof fn a_visit_loses_no_leaf(
    shape: TreeShape, before: Seq<(usize, Vec<u8>)>, after: Seq<(usize, Vec<u8>)>, id: Seq<u8>, leaf: usize,
)
    requires
        before.len() > 0, before.len() - 1 <= after.len(),
        forall|p: int| 0 <= p < before.len() - 1 ==> #[trigger] after[p] == before[p],
        waits(shape, before, id, leaf),
        follows(id, before.last().1@) ==> match (shape.kind_of)(before.last().0) {
            Kind::Nil => true,
            Kind::Leaf => true,
            Kind::Digits => spread(shape, before.last().0, before.last().1@, true, after, before.len() - 1,
                (shape.fan_of)(before.last().0)),
            Kind::Dates => spread(shape, before.last().0, before.last().1@, false, after, before.len() - 1,
                (shape.fan_of)(before.last().0)),
        },
    ensures
        waits(shape, after, id, leaf)
            || (follows(id, before.last().1@) && (shape.kind_of)(before.last().0) is Leaf && before.last().0 == leaf),
{
    let (p, steps) = choose|p: int, steps: nat| 0 <= p < before.len() && follows(id, before[p].1@)
        && #[trigger] leads(shape, before[p].0, id, before[p].1@.len() as int, leaf, steps);
    if p < before.len() - 1 {
        assert(after[p] == before[p]);
        assert(leads(shape, after[p].0, id, after[p].1@.len() as int, leaf, steps));
    } else {
        let node = before.last().0;
        let path = before.last().1@;
        let from = before.len() - 1;
        assert(before[p] == before.last());
        match (shape.kind_of)(node) {
            Kind::Nil => {},
            Kind::Leaf => {},
            Kind::Digits => {
                let digit = iid_digit(id, path.len() as int);
                assert((shape.child_of)(node, digit) is Some);
                let next = (shape.child_of)(node, digit)->Some_0;
                let longer = path.push(digit as u8);
                assert(added(after, from, next, longer));
                let q = choose|q: int| from <= q < after.len() && (#[trigger] after[q]).0 == next && after[q].1@ == longer;
                assert forall|i: int| 0 <= i < longer.len() implies #[trigger] iid_digit(id, i) == longer[i] as int by {
                    if i < path.len() { assert(longer[i] == path[i]); }
                }
                assert(leads(shape, after[q].0, id, after[q].1@.len() as int, leaf, (steps - 1) as nat));
            },
            Kind::Dates => {
                let slot = choose|slot: int| 0 <= slot < (shape.fan_of)(node) && (#[trigger] (shape.child_of)(node, slot)) is Some
                    && leads(shape, (shape.child_of)(node, slot)->Some_0, id, path.len() as int, leaf, (steps - 1) as nat);
                let next = (shape.child_of)(node, slot)->Some_0;
                assert(added(after, from, next, path));
                let q = choose|q: int| from <= q < after.len() && (#[trigger] after[q]).0 == next && after[q].1@ == path;
                assert(leads(shape, after[q].0, id, after[q].1@.len() as int, leaf, (steps - 1) as nat));
            },
        }
    }
}

}

/// The leaves that a walk reached, each with the ends of its path, and the depth of the deepest branch over ids.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub struct Reached {
    pub leaves: Vec<(usize, (Iid, Iid))>,
    pub depth: usize,
}

/// `path`, and then `digit`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires path@.len() <= 64,
    ensures out@ == if digit is Some { path@.push(digit->Some_0) } else { path@ },
))]
fn below(path: &[u8], digit: Option<u8>) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(path.len() + 1);
    out.extend_from_slice(path);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= path@); }
    if let Some(digit) = digit { out.push(digit); }
    out
}

/// Every leaf of the tree under `root` that may hold rows of an id that `may_want` selects. An id with the first `depth`
/// digits of a wanted one has no other leaf.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        index_callable(index),
        forall|lower: &Iid, upper: &Iid| #[trigger] may_want.requires((lower, upper)),
        check.requires(()),
        no_path.requires(()),
    ensures
        out matches Ok(reached) ==> forall|shape: TreeShape, wants: spec_fn(Seq<u8>) -> bool|
            #[trigger] index_ops(index, shape) && #[trigger] selects(may_want, wants) ==> {
            &&& forall|id: Seq<u8>, leaf: usize| wants(id) && id.len() == 16
                && #[trigger] reaches(shape, root, id, leaf) ==> listed(reached.leaves@, leaf)
            &&& forall|id: Seq<u8>, other: Seq<u8>, leaf: usize| wants(id) && id.len() == 16
                && other.len() == 16 && #[trigger] alike(id, other, reached.depth as int) && #[trigger] reaches(shape, root, other, leaf)
                ==> listed(reached.leaves@, leaf)
        },
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verifier::exec_allows_no_decreases_clause)]
pub fn walk<
    K: Fn(usize) -> Kind, F: Fn(usize) -> usize, C: Fn(usize, usize) -> Option<usize>,
    W: Fn(&Iid, &Iid) -> bool, Ch: Fn() -> Result<(), E>, Np: Fn() -> E, E,
>(index: IndexOps<K, F, C>, root: usize, may_want: W, check: Ch, no_path: Np) -> Result<Reached, E> {
    let mut leaves: Vec<(usize, (Iid, Iid))> = Vec::new();
    let mut depth: usize = 0;
    let mut pending: Vec<(usize, Vec<u8>)> = Vec::new();
    let start: Vec<u8> = Vec::new();
    pending.push((root, start));
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|shape: TreeShape, other: Seq<u8>, leaf: usize|
            #[trigger] index_ops(index, shape) && #[trigger] reaches(shape, root, other, leaf)
            implies waits(shape, pending@, other, leaf) by {
            let steps = choose|steps: nat| #[trigger] leads(shape, root, other, 0, leaf, steps);
            assert(pending@[0].0 == root && pending@[0].1@.len() == 0);
            assert(follows(other, pending@[0].1@));
            assert(leads(shape, pending@[0].0, other, pending@[0].1@.len() as int, leaf, steps));
        }
        assert(pending@[0].1@.len() == 0);
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            index_callable(index),
            forall|lower: &Iid, upper: &Iid| #[trigger] may_want.requires((lower, upper)),
            check.requires(()), no_path.requires(()),
            forall|p: int| 0 <= p < pending@.len() ==> (#[trigger] pending@[p]).1@.len() <= depth,
            forall|shape: TreeShape, wants: spec_fn(Seq<u8>) -> bool|
                #[trigger] index_ops(index, shape) && #[trigger] selects(may_want, wants) ==>
                forall|id: Seq<u8>, other: Seq<u8>, leaf: usize| wants(id) && id.len() == 16 && other.len() == 16
                    && #[trigger] alike(id, other, depth as int) && #[trigger] reaches(shape, root, other, leaf)
                    ==> listed(leaves@, leaf) || waits(shape, pending@, other, leaf),
        ensures pending@.len() == 0,
    ))]
    loop {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost before = pending@;
            let ghost found = leaves@;
            let ghost deep = depth;
        }
        let Some((node, path)) = pending.pop() else { break };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(before.last() == (node, path));
            assert(before[before.len() - 1].1@.len() <= depth);
            assert forall|p: int| 0 <= p < pending@.len() implies (#[trigger] pending@[p]).1@.len() <= depth by {
                assert(pending@[p] == before[p]);
            }
            assert(pending@ =~= before.drop_last());
        }
        check()?;
        let Some((lower, upper)) = path_bounds(path.as_slice()) else { return Err(no_path()) };
        let (lower, upper) = (Iid(lower), Iid(upper));
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost ends = (lower.0@, upper.0@); }
        if may_want(&lower, &upper) {
            let digits = match (index.kind)(node) {
                Kind::Nil => None,
                Kind::Leaf => {
                    leaves.push((node, (lower, upper)));
                    None
                }
                Kind::Digits => {
                    if path.len() >= depth { depth = path.len() + 1; }
                    Some(true)
                }
                Kind::Dates => Some(false),
            };
            if let Some(digits) = digits {
                let fan = (index.fan)(node);
                let mut slot: usize = 0;
                #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                    invariant
                        index_callable(index),
                        (index.fan).ensures((node,), fan),
                        slot <= fan, path@.len() <= 64,
                        deep <= depth, path@.len() <= deep, digits ==> path@.len() < depth,
                        forall|p: int| 0 <= p < pending@.len() ==> (#[trigger] pending@[p]).1@.len() <= depth,
                        0 < before.len(), before.len() - 1 <= pending@.len(),
                        forall|p: int| 0 <= p < before.len() - 1 ==> #[trigger] pending@[p] == before[p],
                        forall|shape: TreeShape| #[trigger] index_ops(index, shape) ==>
                            spread(shape, node, path@, digits, pending@, before.len() - 1, slot as int),
                    decreases fan - slot,
                ))]
                while slot < fan {
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof_decl! { let ghost earlier = pending@; }
                    if let Some(child) = (index.child)(node, slot) {
                        let next = below(path.as_slice(), if digits { Some(slot as u8) } else { None });
                        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                        proof_decl! { let ghost at = next@; }
                        pending.push((child, next));
                        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                        proof! {
                            assert(pending@[earlier.len() as int].0 == child && pending@[earlier.len() as int].1@ == at);
                            assert(added(pending@, before.len() - 1, child, at));
                            assert(pending@.drop_last() =~= earlier);
                            assert forall|p: int| 0 <= p < pending@.len() implies (#[trigger] pending@[p]).1@.len() <= depth by {
                                if p < earlier.len() { assert(pending@[p] == earlier[p]); }
                            }
                            assert(pending@.last().0 == child);
                        }
                    }
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! {
                        assert forall|shape: TreeShape| #[trigger] index_ops(index, shape) implies
                            spread(shape, node, path@, digits, pending@, before.len() - 1, (slot + 1) as int) by {
                            assert forall|s: int| 0 <= s < slot + 1 && (#[trigger] (shape.child_of)(node, s)) is Some implies
                                added(pending@, before.len() - 1, (shape.child_of)(node, s)->Some_0,
                                    if digits { path@.push(s as u8) } else { path@ }) by {
                                if s < slot {
                                    let to = if digits { path@.push(s as u8) } else { path@ };
                                    let child = (shape.child_of)(node, s)->Some_0;
                                    assert(added(earlier, before.len() - 1, child, to));
                                    let p = choose|p: int| before.len() - 1 <= p < earlier.len()
                                        && (#[trigger] earlier[p]).0 == child && earlier[p].1@ == to;
                                    assert(pending@[p] == earlier[p]);
                                }
                            }
                        }
                    }
                    slot += 1;
                }
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|shape: TreeShape, wants: spec_fn(Seq<u8>) -> bool|
                #[trigger] index_ops(index, shape) && #[trigger] selects(may_want, wants) implies
                forall|id: Seq<u8>, other: Seq<u8>, leaf: usize| wants(id) && id.len() == 16 && other.len() == 16
                    && #[trigger] alike(id, other, depth as int) && #[trigger] reaches(shape, root, other, leaf)
                    ==> listed(leaves@, leaf) || waits(shape, pending@, other, leaf) by {
                assert forall|id: Seq<u8>, other: Seq<u8>, leaf: usize| wants(id) && id.len() == 16 && other.len() == 16
                    && #[trigger] alike(id, other, depth as int) && #[trigger] reaches(shape, root, other, leaf)
                    implies listed(leaves@, leaf) || waits(shape, pending@, other, leaf) by {
                    assert(alike(id, other, deep as int));
                    if listed(found, leaf) {
                        let k = choose|k: int| 0 <= k < found.len() && (#[trigger] found[k]).0 == leaf;
                        assert(leaves@[k] == found[k]);
                    } else {
                        if follows(other, path@) {
                            assert forall|i: int| 0 <= i < path@.len() implies #[trigger] iid_digit(id, i) == path@[i] as int by {
                                assert(iid_digit(id, i) == iid_digit(other, i));
                                assert(iid_digit(other, i) == path@[i] as int);
                            }
                            a_path_encloses(path@, id, ends.0, ends.1);
                        }
                        a_visit_loses_no_leaf(shape, before, pending@, other, leaf);
                        if !waits(shape, pending@, other, leaf) { assert(leaves@[found.len() as int].0 == leaf); }
                    }
                }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|shape: TreeShape, wants: spec_fn(Seq<u8>) -> bool|
            #[trigger] index_ops(index, shape) && #[trigger] selects(may_want, wants) implies
            forall|id: Seq<u8>, leaf: usize| wants(id) && id.len() == 16 && #[trigger] reaches(shape, root, id, leaf)
                ==> listed(leaves@, leaf) by {
            assert forall|id: Seq<u8>, leaf: usize| wants(id) && id.len() == 16 && #[trigger] reaches(shape, root, id, leaf)
                implies listed(leaves@, leaf) by {
                assert(alike(id, id, depth as int));
            }
        }
    }
    Ok(Reached { leaves, depth })
}

/// Whether a read leaves out a file, which it does only where the file holds no row that it wants. `points` are the ids that
/// the read wants, if they are few.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|id: &Iid| #[trigger] may_hold.requires((id,)),
        forall|lower: &Iid, upper: &Iid| #[trigger] may_want.requires((lower, upper)),
    ensures
        out ==> forall|holds: spec_fn(Seq<u8>) -> bool, wants: spec_fn(Seq<u8>) -> bool|
            #[trigger] holds_bounds(partition, recorded, may_hold, holds)
            && #[trigger] selects(may_want, wants)
            && (points matches Some(few) ==> forall|id: Seq<u8>| #[trigger] wants(id)
                ==> exists|j: int| 0 <= j < few@.len() && (#[trigger] few@[j]).0@ == id)
            ==> forall|id: Seq<u8>| #[trigger] wants(id) ==> !holds(id),
))]
pub fn leaves_out<M: Fn(&Iid) -> bool, W: Fn(&Iid, &Iid) -> bool>(
    partition: Option<(Iid, Iid)>, recorded: Option<(Iid, Iid)>, may_hold: M, may_want: W, points: Option<&[Iid]>,
) -> bool {
    if let Some((lower, upper)) = partition {
        if !may_want(&lower, &upper) { return true; }
    }
    if let Some((lower, upper)) = recorded {
        if !may_want(&lower, &upper) { return true; }
    }
    let Some(few) = points else { return false };
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            forall|id: &Iid| #[trigger] may_hold.requires((id,)),
            at <= few@.len(),
            forall|j: int| 0 <= j < at ==> #[trigger] may_hold.ensures((&few@[j],), false),
        decreases few@.len() - at,
    ))]
    while at < few.len() {
        if may_hold(&few[at]) { return false; }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|holds: spec_fn(Seq<u8>) -> bool, wants: spec_fn(Seq<u8>) -> bool|
            #[trigger] holds_bounds(partition, recorded, may_hold, holds)
            && #[trigger] selects(may_want, wants)
            && (forall|id: Seq<u8>| #[trigger] wants(id)
                ==> exists|j: int| 0 <= j < few@.len() && (#[trigger] few@[j]).0@ == id)
            implies forall|id: Seq<u8>| #[trigger] wants(id) ==> !holds(id) by {
            assert forall|id: Seq<u8>| #[trigger] wants(id) implies !holds(id) by {
                let j = choose|j: int| 0 <= j < few@.len() && (#[trigger] few@[j]).0@ == id;
                assert(may_hold.ensures((&few@[j],), false));
                assert(few@[j].0@ == id);
            }
        }
    }
    true
}
