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

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Shape {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T> Shape for T {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Selects {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T> Selects for T {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Stores {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T> Stores for T {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The tree of an index.
pub trait Shape {
    spec fn kind_of(&self, node: usize) -> Kind;
    spec fn fan_of(&self, node: usize) -> int;
    spec fn child_of(&self, node: usize, slot: int) -> Option<usize>;
}

pub trait Selects {
    /// The read wants the rows of this id.
    spec fn wants(&self, id: Seq<u8>) -> bool;
}

pub trait Stores {
    /// The file may hold a row of this id.
    spec fn holds(&self, id: Seq<u8>) -> bool;
}

/// The digits of `id` from `depth` on lead from `node` to `leaf`, through any dates.
pub open spec fn leads<N: Shape>(index: N, node: usize, id: Seq<u8>, depth: int, leaf: usize, steps: nat) -> bool
    decreases steps,
{
    steps > 0 && match index.kind_of(node) {
        Kind::Nil => false,
        Kind::Leaf => node == leaf,
        Kind::Digits => {
            let digit = iid_digit(id, depth);
            0 <= digit < 4 && digit < index.fan_of(node) && index.child_of(node, digit) is Some
                && leads(index, index.child_of(node, digit)->Some_0, id, depth + 1, leaf, (steps - 1) as nat)
        },
        Kind::Dates => exists|slot: int| 0 <= slot < index.fan_of(node) && (#[trigger] index.child_of(node, slot)) is Some
            && leads(index, index.child_of(node, slot)->Some_0, id, depth, leaf, (steps - 1) as nat),
    }
}

/// `leaf` may hold rows of `id`: its digits lead there from `root`.
pub open spec fn reaches<N: Shape>(index: N, root: usize, id: Seq<u8>, leaf: usize) -> bool {
    exists|steps: nat| #[trigger] leads(index, root, id, 0, leaf, steps)
}

/// How many visits `node` costs, with all that lies below it.
pub open spec fn visits<N: Shape>(index: N, node: usize) -> nat
    decreases node, 1int, 0int,
{
    1 + visits_below(index, node, index.fan_of(node) as nat)
}

/// How many visits the children of `node` before `end` cost.
pub open spec fn visits_below<N: Shape>(index: N, node: usize, end: nat) -> nat
    decreases node, 0int, end as int,
{
    if end == 0 {
        0
    } else {
        let child = index.child_of(node, end - 1);
        visits_below(index, node, (end - 1) as nat)
            + (if child is Some && child->Some_0 < node { visits(index, child->Some_0) } else { 0nat })
    }
}

/// How many visits are left.
pub open spec fn visits_left<N: Shape>(index: N, pending: Seq<(usize, Vec<u8>)>) -> nat
    decreases pending.len(),
{
    if pending.len() == 0 {
        0
    } else {
        visits_left(index, pending.drop_last()) + visits(index, pending.last().0)
    }
}

pub open spec fn listed(leaves: Seq<(usize, (Iid, Iid))>, leaf: usize) -> bool {
    exists|k: int| 0 <= k < leaves.len() && (#[trigger] leaves[k]).0 == leaf
}

/// A node that is still to be visited leads to `leaf`.
pub open spec fn waits<N: Shape>(index: N, pending: Seq<(usize, Vec<u8>)>, id: Seq<u8>, leaf: usize) -> bool {
    exists|p: int, steps: nat| 0 <= p < pending.len() && follows(id, pending[p].1@)
        && #[trigger] leads(index, pending[p].0, id, pending[p].1@.len() as int, leaf, steps)
}

pub open spec fn added(pending: Seq<(usize, Vec<u8>)>, from: int, node: usize, path: Seq<u8>) -> bool {
    exists|p: int| from <= p < pending.len() && (#[trigger] pending[p]).0 == node && pending[p].1@ == path
}

/// Every child of `node` before `end` is among the nodes that were added from `from` on.
pub open spec fn spread<N: Shape>(
    index: N, node: usize, path: Seq<u8>, digits: bool, pending: Seq<(usize, Vec<u8>)>, from: int, end: int,
) -> bool {
    forall|slot: int| 0 <= slot < end && (#[trigger] index.child_of(node, slot)) is Some
        ==> added(pending, from, index.child_of(node, slot)->Some_0, if digits { path.push(slot as u8) } else { path })
}

/// A visit of the last node loses no leaf: its children wait in its place, or it is the leaf, or no id of its path is asked for.
proof fn a_visit_loses_no_leaf<N: Shape>(
    index: N, before: Seq<(usize, Vec<u8>)>, after: Seq<(usize, Vec<u8>)>, id: Seq<u8>, leaf: usize,
)
    requires
        before.len() > 0, before.len() - 1 <= after.len(),
        forall|p: int| 0 <= p < before.len() - 1 ==> #[trigger] after[p] == before[p],
        waits(index, before, id, leaf),
        follows(id, before.last().1@) ==> match index.kind_of(before.last().0) {
            Kind::Nil => true,
            Kind::Leaf => true,
            Kind::Digits => spread(index, before.last().0, before.last().1@, true, after, before.len() - 1,
                index.fan_of(before.last().0)),
            Kind::Dates => spread(index, before.last().0, before.last().1@, false, after, before.len() - 1,
                index.fan_of(before.last().0)),
        },
    ensures
        waits(index, after, id, leaf)
            || (follows(id, before.last().1@) && index.kind_of(before.last().0) is Leaf && before.last().0 == leaf),
{
    let (p, steps) = choose|p: int, steps: nat| 0 <= p < before.len() && follows(id, before[p].1@)
        && #[trigger] leads(index, before[p].0, id, before[p].1@.len() as int, leaf, steps);
    if p < before.len() - 1 {
        assert(after[p] == before[p]);
        assert(leads(index, after[p].0, id, after[p].1@.len() as int, leaf, steps));
    } else {
        let node = before.last().0;
        let path = before.last().1@;
        let from = before.len() - 1;
        assert(before[p] == before.last());
        match index.kind_of(node) {
            Kind::Nil => {},
            Kind::Leaf => {},
            Kind::Digits => {
                let digit = iid_digit(id, path.len() as int);
                assert(index.child_of(node, digit) is Some);
                let next = index.child_of(node, digit)->Some_0;
                let longer = path.push(digit as u8);
                assert(added(after, from, next, longer));
                let q = choose|q: int| from <= q < after.len() && (#[trigger] after[q]).0 == next && after[q].1@ == longer;
                assert forall|i: int| 0 <= i < longer.len() implies #[trigger] iid_digit(id, i) == longer[i] as int by {
                    if i < path.len() { assert(longer[i] == path[i]); }
                }
                assert(leads(index, after[q].0, id, after[q].1@.len() as int, leaf, (steps - 1) as nat));
            },
            Kind::Dates => {
                let slot = choose|slot: int| 0 <= slot < index.fan_of(node) && (#[trigger] index.child_of(node, slot)) is Some
                    && leads(index, index.child_of(node, slot)->Some_0, id, path.len() as int, leaf, (steps - 1) as nat);
                let next = index.child_of(node, slot)->Some_0;
                assert(added(after, from, next, path));
                let q = choose|q: int| from <= q < after.len() && (#[trigger] after[q]).0 == next && after[q].1@ == path;
                assert(leads(index, after[q].0, id, after[q].1@.len() as int, leaf, (steps - 1) as nat));
            },
        }
    }
}

}

/// The page index of a file.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Nodes: Shape {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.kind_of(node)))]
    fn kind(&self, node: usize) -> Kind;

    /// How many places for children the node has.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.fan_of(node)))]
    fn fan(&self, node: usize) -> usize;

    /// The child of `node` at `slot`, which comes before `node` in the file.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires slot < self.fan_of(node),
        ensures
            out == self.child_of(node, slot as int),
            out matches Some(child) ==> child < node,
    ))]
    fn child(&self, node: usize, slot: usize) -> Option<usize>;
}

/// The ids that a read wants.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Selection: Selects {
    /// Whether an id between `lower` and `upper` may be one that the read wants.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        !out ==> forall|id: Seq<u8>| #[trigger] self.wants(id) && id.len() == 16 ==> !between(lower.0@, id, upper.0@),
    ))]
    fn may_want(&self, lower: &Iid, upper: &Iid) -> bool;
}

/// A read that walks an index.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Walker<E>: Selection {
    /// Ends the walk when the read was cancelled.
    fn check(&self) -> Result<(), E>;

    /// The refusal of a path that is longer than an id.
    fn no_path(&self) -> E;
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

/// Every leaf of the tree under `root` that may hold rows of an id that `read` wants. An id with the first `depth` digits of
/// a wanted one has no other leaf.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out matches Ok(reached) ==> forall|id: Seq<u8>, leaf: usize| read.wants(id) && id.len() == 16
        && #[trigger] reaches(*index, root, id, leaf) ==> listed(reached.leaves@, leaf),
    out matches Ok(reached) ==> forall|id: Seq<u8>, other: Seq<u8>, leaf: usize| read.wants(id) && id.len() == 16
        && other.len() == 16 && #[trigger] alike(id, other, reached.depth as int) && #[trigger] reaches(*index, root, other, leaf)
        ==> listed(reached.leaves@, leaf),
))]
pub fn walk<N: Nodes, R: Walker<E>, E>(index: &N, root: usize, read: &R) -> Result<Reached, E> {
    let mut leaves: Vec<(usize, (Iid, Iid))> = Vec::new();
    let mut depth: usize = 0;
    let mut pending: Vec<(usize, Vec<u8>)> = Vec::new();
    let start: Vec<u8> = Vec::new();
    pending.push((root, start));
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|other: Seq<u8>, leaf: usize| #[trigger] reaches(*index, root, other, leaf)
            implies waits(*index, pending@, other, leaf) by {
            let steps = choose|steps: nat| #[trigger] leads(*index, root, other, 0, leaf, steps);
            assert(pending@[0].0 == root && pending@[0].1@.len() == 0);
            assert(follows(other, pending@[0].1@));
            assert(leads(*index, pending@[0].0, other, pending@[0].1@.len() as int, leaf, steps));
        }
        assert(pending@[0].1@.len() == 0);
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            forall|p: int| 0 <= p < pending@.len() ==> (#[trigger] pending@[p]).1@.len() <= depth,
            forall|id: Seq<u8>, other: Seq<u8>, leaf: usize| read.wants(id) && id.len() == 16 && other.len() == 16
                && #[trigger] alike(id, other, depth as int) && #[trigger] reaches(*index, root, other, leaf)
                ==> listed(leaves@, leaf) || waits(*index, pending@, other, leaf),
        ensures pending@.len() == 0,
        decreases visits_left(*index, pending@),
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
            assert(visits_left(*index, before) == visits_left(*index, before.drop_last()) + visits(*index, node));
        }
        read.check()?;
        let Some((lower, upper)) = path_bounds(path.as_slice()) else { return Err(read.no_path()) };
        let (lower, upper) = (Iid(lower), Iid(upper));
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost ends = (lower.0@, upper.0@); }
        if read.may_want(&lower, &upper) {
            let digits = match index.kind(node) {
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
                let fan = index.fan(node);
                let mut slot: usize = 0;
                #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                    invariant
                        slot <= fan, fan == index.fan_of(node), path@.len() <= 64,
                        deep <= depth, path@.len() <= deep, digits ==> path@.len() < depth,
                        forall|p: int| 0 <= p < pending@.len() ==> (#[trigger] pending@[p]).1@.len() <= depth,
                        0 < before.len(), before.len() - 1 <= pending@.len(),
                        forall|p: int| 0 <= p < before.len() - 1 ==> #[trigger] pending@[p] == before[p],
                        spread(*index, node, path@, digits, pending@, before.len() - 1, slot as int),
                        visits_left(*index, pending@)
                            == visits_left(*index, before.drop_last()) + visits_below(*index, node, slot as nat),
                    decreases fan - slot,
                ))]
                while slot < fan {
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof_decl! { let ghost earlier = pending@; }
                    if let Some(child) = index.child(node, slot) {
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
                        assert(visits_below(*index, node, (slot + 1) as nat) == visits_below(*index, node, slot as nat)
                            + (if index.child_of(node, slot as int) is Some {
                                visits(*index, index.child_of(node, slot as int)->Some_0)
                            } else { 0nat }));
                        assert forall|s: int| 0 <= s < slot + 1 && (#[trigger] index.child_of(node, s)) is Some implies
                            added(pending@, before.len() - 1, index.child_of(node, s)->Some_0,
                                if digits { path@.push(s as u8) } else { path@ }) by {
                            if s < slot {
                                let to = if digits { path@.push(s as u8) } else { path@ };
                                let child = index.child_of(node, s)->Some_0;
                                assert(added(earlier, before.len() - 1, child, to));
                                let p = choose|p: int| before.len() - 1 <= p < earlier.len()
                                    && (#[trigger] earlier[p]).0 == child && earlier[p].1@ == to;
                                assert(pending@[p] == earlier[p]);
                            }
                        }
                    }
                    slot += 1;
                }
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|id: Seq<u8>, other: Seq<u8>, leaf: usize| read.wants(id) && id.len() == 16 && other.len() == 16
                && #[trigger] alike(id, other, depth as int) && #[trigger] reaches(*index, root, other, leaf)
                implies listed(leaves@, leaf) || waits(*index, pending@, other, leaf) by {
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
                    a_visit_loses_no_leaf(*index, before, pending@, other, leaf);
                    if !waits(*index, pending@, other, leaf) { assert(leaves@[found.len() as int].0 == leaf); }
                }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|id: Seq<u8>, leaf: usize| read.wants(id) && id.len() == 16 && #[trigger] reaches(*index, root, id, leaf)
            implies listed(leaves@, leaf) by {
            assert(alike(id, id, depth as int));
        }
    }
    Ok(Reached { leaves, depth })
}

/// What a file says of the ids of its rows.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Bounds: Stores {
    /// The ends of its partition, if the read asks for them.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out matches Some(ends) ==> forall|id: Seq<u8>| #[trigger] self.holds(id) ==> id.len() == 16
            && between(ends.0.0@, id, ends.1.0@),
    ))]
    fn partition(&self) -> Option<(Iid, Iid)>;

    /// The least and the greatest id that its summary records, if it records them.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out matches Some(ends) ==> forall|id: Seq<u8>| #[trigger] self.holds(id) ==> id.len() == 16
            && between(ends.0.0@, id, ends.1.0@),
    ))]
    fn recorded(&self) -> Option<(Iid, Iid)>;

    /// Whether the file may hold a row of `id`, by its partition and by what earlier reads found.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures !out ==> !self.holds(id.0@)))]
    fn may_hold(&self, id: &Iid) -> bool;
}

/// Whether a read leaves out `file`, which it does only where the file holds no row that it wants. `points` are the ids that
/// the read wants, if they are few.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires points matches Some(few) ==> forall|id: Seq<u8>| #[trigger] read.wants(id)
        ==> exists|j: int| 0 <= j < few@.len() && (#[trigger] few@[j]).0@ == id,
    ensures out ==> forall|id: Seq<u8>| #[trigger] read.wants(id) ==> !file.holds(id),
))]
pub fn leaves_out<F: Bounds, R: Selection>(file: &F, read: &R, points: Option<&[Iid]>) -> bool {
    if let Some((lower, upper)) = file.partition() {
        if !read.may_want(&lower, &upper) { return true; }
    }
    if let Some((lower, upper)) = file.recorded() {
        if !read.may_want(&lower, &upper) { return true; }
    }
    let Some(few) = points else { return false };
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant at <= few@.len(), forall|j: int| 0 <= j < at ==> !file.holds((#[trigger] few@[j]).0@),
        decreases few@.len() - at,
    ))]
    while at < few.len() {
        if file.may_hold(&few[at]) { return false; }
        at += 1;
    }
    true
}
