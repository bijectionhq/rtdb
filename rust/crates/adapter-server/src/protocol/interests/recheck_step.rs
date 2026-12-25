//! Which witnesses a page judges again although it did not touch them: those that no page has judged, and those whose
//! deadline has passed.
//!
//! Every live witness has at most one recheck: the premise that ordered time or a keeper can pass, and the wake at which
//! the feed asks a keeper. Each of both stands in a tree by the id of the witness that keeps the earliest time below each
//! node, so a page visits only parts that hold a passed one. A recheck stays until its witness leaves or gets another one,
//! and a passed one is always found. Verus area `witness_recheck`.

#![allow(unexpected_cfgs)]

use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet}, sync::Arc};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{pervasive::obeys_clone_eq, prelude::*, std_specs::btree::*};

use super::{interval_tree::{Entry, Order, Tree, insert, remove}, posting_step::{Found, Ids, tell}, premise::deadline_selected};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{interval_tree::{Ranked, has, lawful, level, nothing_ends_later, opened, pushed, sound}, posting_step::{grown, numbers_are_plain, told}, premise::deadline_selected_spec};

/// The order in which the earlier time is the further one, so that a tree keeps the earliest time below each node.
pub(crate) struct Earlier;

/// When a witness is judged again, in microseconds: the premise in Store time, the wake on the clock of the node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus")), derive(Debug, PartialEq, Eq))]
pub(super) struct Due {
    pub(super) premise: i64,
    pub(super) wake: i64,
}

/// The witnesses of a feed.
pub(super) struct Roll {
    pub(super) live: Ids,
    /// Those that no page has judged since they came or since all of them had to be judged again.
    pub(super) fresh: Ids,
    pub(super) of: BTreeMap<u64, Due>,
    pub(super) premises: Tree<i64>,
    pub(super) wakes: Tree<i64>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_remove_ensures_if_obeys_cmp_concrete_eq, lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq,
};

impl Ranked<i64> for Earlier {
    open spec fn rank(&self, a: i64, b: i64) -> Ordering {
        if a < b { Ordering::Greater } else if a == b { Ordering::Equal } else { Ordering::Less }
    }
}

pub(crate) proof fn earlier_is_lawful()
    ensures lawful::<i64, Earlier>(Earlier),
{
    reveal(lawful);
}

/// The tree holds times by id.
pub(crate) open spec fn timely(tree: Tree<i64>) -> bool {
    sound::<i64, Earlier>(Earlier, tree) && forall|e: Entry<i64>| #[trigger] has(tree, e) ==> e.after is None && e.through is Some
}

/// The time that stands for an id.
pub(crate) open spec fn waits(tree: Tree<i64>, id: u64, at: i64) -> bool {
    exists|e: Entry<i64>| #[trigger] has(tree, e) && e.id == id && *e.through->0 == at
}

pub(crate) open spec fn standing(r: Roll) -> bool {
    &&& btree_set_inv(&r.live) && btree_set_inv(&r.fresh) && btree_map_inv(&r.of)
    &&& timely(r.premises) && timely(r.wakes)
    &&& forall|id: u64| #[trigger] r.fresh@.contains(id) ==> r.live@.contains(id)
    &&& forall|id: u64| #[trigger] r.of@.contains_key(id) ==> r.live@.contains(id)
        && waits(r.premises, id, r.of@[id].premise) && waits(r.wakes, id, r.of@[id].wake)
    &&& forall|e: Entry<i64>| #[trigger] has(r.premises, e) ==> r.of@.contains_key(e.id) && *e.through->0 == r.of@[e.id].premise
    &&& forall|e: Entry<i64>| #[trigger] has(r.wakes, e) ==> r.of@.contains_key(e.id) && *e.through->0 == r.of@[e.id].wake
}

/// Ordered time or a keeper has passed the premise, or the node its wake.
pub(crate) open spec fn passed_by(due: Due, ordered: i64, lower: Option<i64>, woken: i64) -> bool {
    deadline_selected_spec(ordered, lower, due.premise) || due.wake <= woken
}

proof fn parts(tree: Tree<i64>)
    requires timely(tree), tree is Some,
    ensures timely(tree->0.left), timely(tree->0.right), has(tree, tree->0.entry),
{
    opened(tree);
    assert forall|e: Entry<i64>| #[trigger] has(tree->0.left, e) implies e.after is None && e.through is Some by { assert(has(tree, e)); }
    assert forall|e: Entry<i64>| #[trigger] has(tree->0.right, e) implies e.after is None && e.through is Some by { assert(has(tree, e)); }
}

/// What the root of a tree keeps is the earliest time of the tree.
proof fn the_root_keeps_the_earliest(tree: Tree<i64>)
    requires timely(tree), tree is Some,
    ensures
        tree->0.most is Some,
        exists|e: Entry<i64>| #[trigger] has(tree, e) && *e.through->0 == *tree->0.most->0,
        forall|e: Entry<i64>| #[trigger] has(tree, e) ==> *tree->0.most->0 <= *e.through->0,
    decreases tree,
{
    let node = tree->0;
    opened(tree);
    parts(tree);
    if node.left is Some {
        the_root_keeps_the_earliest(node.left);
        let e = choose|e: Entry<i64>| #[trigger] has(node.left, e) && *e.through->0 == *node.left->0.most->0;
        assert(has(tree, e));
    }
    if node.right is Some {
        the_root_keeps_the_earliest(node.right);
        let e = choose|e: Entry<i64>| #[trigger] has(node.right, e) && *e.through->0 == *node.right->0.most->0;
        assert(has(tree, e));
    }
    assert(node.most is Some);
    earlier_is_lawful();
    assert forall|e: Entry<i64>| #[trigger] has(tree, e) implies *node.most->0 <= *e.through->0 by {
        nothing_ends_later(Earlier, tree, e);
    }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Order<i64> for Earlier {
    fn compare(&self, a: &i64, b: &i64) -> Ordering {
        if *a < *b { Ordering::Greater } else if *a == *b { Ordering::Equal } else { Ordering::Less }
    }
}

/// Gives an id another time, or none. No other id loses its own.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires timely(tree),
    ensures
        timely(out), at is Some ==> waits(out, id, at->0),
        forall|e: Entry<i64>| #[trigger] has(out, e) ==> if e.id == id { at == Some(*e.through->0) } else { has(tree, e) },
        forall|e: Entry<i64>| #[trigger] has(tree, e) && e.id != id ==> has(out, e),
))]
fn timed(tree: Tree<i64>, id: u64, at: Option<i64>) -> Tree<i64> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { earlier_is_lawful(); }
    match at {
        Some(at) => {
            let entry = Entry { after: None, through: Some(Arc::new(at)), id };
            let out = Some(insert(&Earlier, tree, entry));
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(has(out, entry));
                assert forall|e: Entry<i64>| #[trigger] has(tree, e) && e.id != id implies has(out, e) by { assert(!level(Earlier, e, entry)); }
                assert forall|e: Entry<i64>| #[trigger] has(out, e) && e.id == id implies e == entry by {
                    if has(tree, e) { assert(level(Earlier, e, entry)); }
                }
            }
            out
        }
        None => {
            let entry = Entry { after: None, through: None, id };
            let out = remove(&Earlier, tree, &entry);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|e: Entry<i64>| #[trigger] has(tree, e) && e.id != id implies has(out, e) by { assert(!level(Earlier, e, entry)); }
                assert forall|e: Entry<i64>| #[trigger] has(out, e) implies e.id != id by { assert(!level(Earlier, e, entry)); }
            }
            out
        }
    }
}

/// Finds every id whose time ordered time or the lower bound has passed, and no other.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires timely(*tree),
    ensures
        forall|e: Entry<i64>| #[trigger] has(*tree, e) && deadline_selected_spec(ordered, lower, *e.through->0) ==> final(found)@.contains(e.id),
        forall|id: u64| old(found)@.contains(id) ==> #[trigger] final(found)@.contains(id),
        forall|id: u64| #[trigger] final(found)@.contains(id) ==> old(found)@.contains(id)
            || exists|e: Entry<i64>| #[trigger] has(*tree, e) && deadline_selected_spec(ordered, lower, *e.through->0) && e.id == id,
    decreases tree,
))]
fn passed(tree: &Tree<i64>, ordered: i64, lower: Option<i64>, found: &mut Vec<u64>) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened(*tree); }
    let Some(node) = tree else { return };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        parts(*tree);
        the_root_keeps_the_earliest(*tree);
    }
    let all_later = match &node.most { Some(at) => !deadline_selected(ordered, lower, **at), None => false };
    if all_later { return; }
    passed(&node.left, ordered, lower, found);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = found@; }
    let here = match &node.entry.through { Some(at) => deadline_selected(ordered, lower, **at), None => false };
    if here { found.push(node.entry.id); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        pushed(before, node.entry.id);
        assert forall|e: Entry<i64>| #[trigger] has(node.left, e) implies has(*tree, e) by {}
        assert forall|e: Entry<i64>| #[trigger] has(node.right, e) implies has(*tree, e) by {}
    }
    passed(&node.right, ordered, lower, found);
}

/// The earliest time of a tree.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires timely(*tree),
    ensures
        out is None ==> forall|e: Entry<i64>| !#[trigger] has(*tree, e),
        out is Some ==> (exists|e: Entry<i64>| #[trigger] has(*tree, e) && *e.through->0 == out->0)
            && forall|e: Entry<i64>| #[trigger] has(*tree, e) ==> out->0 <= *e.through->0,
))]
pub(super) fn earliest(tree: &Tree<i64>) -> Option<i64> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(*tree);
        if *tree is Some { the_root_keeps_the_earliest(*tree); }
    }
    let Some(node) = tree else { return None };
    match &node.most { Some(at) => Some(**at), None => None }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    standing(out), forall|id: u64| !#[trigger] out.live@.contains(id), out.of@ == Map::<u64, Due>::empty(),
))]
pub(super) fn no_roll() -> Roll {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened::<i64>(None); }
    Roll { live: BTreeSet::new(), fresh: BTreeSet::new(), of: BTreeMap::new(), premises: None, wakes: None }
}

/// Writes the recheck of a live witness, or strikes it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires standing(*old(r)), due is Some ==> old(r).live@.contains(id),
    ensures
        standing(*final(r)), final(r).live == old(r).live, final(r).fresh == old(r).fresh,
        final(r).of@ == match due { Some(due) => old(r).of@.insert(id, due), None => old(r).of@.remove(id) },
))]
fn scheduled(r: &mut Roll, id: u64, due: Option<Due>) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); }
    let (premise, wake) = match due { Some(due) => (Some(due.premise), Some(due.wake)), None => (None, None) };
    let premises = r.premises.take();
    r.premises = timed(premises, id, premise);
    let wakes = r.wakes.take();
    r.wakes = timed(wakes, id, wake);
    match due {
        Some(due) => { r.of.insert(id, due); }
        None => { r.of.remove(&id); }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|other: u64| #[trigger] r.of@.contains_key(other) implies r.live@.contains(other)
            && waits(r.premises, other, r.of@[other].premise) && waits(r.wakes, other, r.of@[other].wake) by {
            if other != id {
                assert(old(r).of@.contains_key(other));
                let e = choose|e: Entry<i64>| #[trigger] has(old(r).premises, e) && e.id == other && *e.through->0 == r.of@[other].premise;
                assert(has(r.premises, e));
                let e = choose|e: Entry<i64>| #[trigger] has(old(r).wakes, e) && e.id == other && *e.through->0 == r.of@[other].wake;
                assert(has(r.wakes, e));
            }
        }
    }
}

/// Takes a new witness in. `false`: it is here already.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires standing(*old(r)),
    ensures
        standing(*final(r)), out == !old(r).live@.contains(id), final(r).of == old(r).of,
        final(r).live@ == old(r).live@.insert(id), final(r).fresh@ == old(r).fresh@.insert(id),
))]
pub(super) fn enter(r: &mut Roll, id: u64) -> bool {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); }
    let new = r.live.insert(id);
    r.fresh.insert(id);
    new
}

/// Lets a witness go. Whether it was here.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires standing(*old(r)),
    ensures
        standing(*final(r)), out == old(r).live@.contains(id), final(r).of@ == old(r).of@.remove(id),
        final(r).live@ == old(r).live@.remove(id), final(r).fresh@ == old(r).fresh@.remove(id),
))]
pub(super) fn leave(r: &mut Roll, id: u64) -> bool {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); }
    scheduled(r, id, None);
    r.fresh.remove(&id);
    r.live.remove(&id)
}

/// A page judged a witness. It is judged again when it is touched, and at `due` if that is given.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires standing(*old(r)),
    ensures
        standing(*final(r)), final(r).live == old(r).live, final(r).fresh@ == old(r).fresh@.remove(id),
        final(r).of@ == match due {
            Some(due) => if old(r).live@.contains(id) { old(r).of@.insert(id, due) } else { old(r).of@.remove(id) },
            None => old(r).of@.remove(id),
        },
))]
pub(super) fn judged(r: &mut Roll, id: u64, due: Option<Due>) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { numbers_are_plain(); }
    r.fresh.remove(&id);
    let due = if r.live.contains(&id) { due } else { None };
    scheduled(r, id, due);
}

/// Every witness has to be judged again.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires standing(*old(r)),
    ensures standing(*final(r)), final(r).live == old(r).live, final(r).of == old(r).of, final(r).fresh@ == old(r).live@,
))]
pub(super) fn all_again(r: &mut Roll) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(obeys_clone_eq::<u64>()); }
    r.fresh = r.live.clone();
}

/// Finds the witnesses that a page judges whatever it touched: all of them if it cannot tell what changed, and otherwise
/// the fresh ones and those whose time has passed. The clock of the node only makes the feed ask a keeper again: it passes
/// no premise.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires standing(*r),
    ensures
        grown(*old(found), *final(found)),
        forall|id: u64| #[trigger] r.fresh@.contains(id) ==> told(*final(found), id),
        forall|id: u64| #[trigger] r.of@.contains_key(id) && passed_by(r.of@[id], ordered, lower, woken) ==> told(*final(found), id),
        uncertain ==> forall|id: u64| #[trigger] r.live@.contains(id) ==> told(*final(found), id),
))]
pub(super) fn to_judge<'a>(r: &'a Roll, uncertain: bool, ordered: i64, lower: Option<i64>, woken: i64, found: &mut Found<'a>) {
    if uncertain {
        tell(found, &r.live);
        return;
    }
    tell(found, &r.fresh);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = *found; }
    passed(&r.premises, ordered, lower, &mut found.ids);
    passed(&r.wakes, woken, None, &mut found.ids);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|id: u64| #[trigger] told(before, id) implies told(*found, id) by {
            if !before.ids@.contains(id) {
                let set = choose|set: &Ids| #[trigger] before.sets@.contains(set) && set@.contains(id);
                assert(found.sets@.contains(set));
            }
        }
        assert forall|id: u64| #[trigger] r.of@.contains_key(id) && passed_by(r.of@[id], ordered, lower, woken) implies told(*found, id) by {
            let first = choose|e: Entry<i64>| #[trigger] has(r.premises, e) && e.id == id && *e.through->0 == r.of@[id].premise;
            let second = choose|e: Entry<i64>| #[trigger] has(r.wakes, e) && e.id == id && *e.through->0 == r.of@[id].wake;
            assert(found.ids@.contains(first.id) || found.ids@.contains(second.id));
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn found(r: &Roll, uncertain: bool, ordered: i64, lower: Option<i64>, woken: i64) -> BTreeSet<u64> {
        let mut found = Found { ids: Vec::new(), sets: Vec::new() };
        to_judge(r, uncertain, ordered, lower, woken, &mut found);
        found.sets.into_iter().flatten().copied().chain(found.ids).collect()
    }

    #[test]
    fn a_page_finds_each_passed_time_through_every_change_of_the_others() {
        let mut r = no_roll();
        let mut wanted = BTreeMap::new();
        for id in 0..40 {
            assert!(enter(&mut r, id));
            wanted.insert(id, Due { premise: (id * 17 % 40) as i64, wake: 100 + (id * 23 % 40) as i64 });
            judged(&mut r, id, Some(wanted[&id]));
        }
        for id in 0..40 {
            for at in 0..40 {
                let passed = |by: &dyn Fn(&Due) -> bool| wanted.iter().filter(|(_, due)| by(due)).map(|(&id, _)| id).collect::<BTreeSet<_>>();
                assert_eq!(found(&r, false, at, None, 0), passed(&|due| due.premise <= at));
                assert_eq!(found(&r, false, -1, Some(at), 0), passed(&|due| due.premise <= at));
                assert_eq!(found(&r, false, -1, None, 100 + at), passed(&|due| due.wake <= 100 + at));
            }
            assert_eq!(earliest(&r.premises), wanted.values().map(|due| due.premise).min());
            if id % 2 == 0 {
                assert!(leave(&mut r, id));
                wanted.remove(&id);
            } else {
                wanted.insert(id, Due { premise: 39 - id as i64, wake: 139 });
                judged(&mut r, id, Some(wanted[&id]));
            }
        }
    }

    #[test]
    fn a_witness_is_fresh_until_it_is_judged_and_gone_when_it_left() {
        let mut r = no_roll();
        assert!(enter(&mut r, 1) && enter(&mut r, 2) && !enter(&mut r, 2));
        judged(&mut r, 1, None);
        assert_eq!(found(&r, false, 0, None, 0), BTreeSet::from([2]));
        assert_eq!(found(&r, true, 0, None, 0), BTreeSet::from([1, 2]));
        judged(&mut r, 2, None);
        all_again(&mut r);
        assert_eq!(found(&r, false, 0, None, 0), BTreeSet::from([1, 2]));
        assert!(leave(&mut r, 1) && !leave(&mut r, 1));
        judged(&mut r, 1, Some(Due { premise: 0, wake: 0 }));
        assert_eq!(found(&r, false, 9, None, 9), BTreeSet::from([2]));
        assert_eq!(earliest(&r.wakes), None);
    }
}
