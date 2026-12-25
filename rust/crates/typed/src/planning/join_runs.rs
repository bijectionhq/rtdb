//! The rows of an equality join, however they are found.
//!
//! A left row is joined with every right row whose key equals its own, in the order of the right rows ([`partners`]). There
//! are four ways to find them, and [`JoinRuns::run`] gives the same rows by each: a planner chooses the way by its cost and
//! can choose no answer. Two of the ways need right rows that ascend. [`Right`] knows whether they do, since it looked, and
//! a way that needs more than the rows give is not taken.
//!
//! `verification/verus/join_runs` mounts this file. Its laws say that all pairs of a join are the pairs of rows whose keys
//! meet, each once, in the order of the left side.

#![allow(unexpected_cfgs)]

use std::{cmp::Ordering, ops::Range};

use rtdb_value::rows;
#[cfg(verus_keep_ghost)]
use rtdb_value::rows::{Stand, Told, ascends, gathered, rank};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties}, laws_eq::obeys_eq_spec_properties, prelude::*,
    std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec},
};

/// How a binary equality probe finds the right slots equal to one left key.
/// Every strategy yields a left slot's matches in ascending right ordinal,
/// so the operator's left-major order never depends on the choice.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinStrategy {
    /// Compare every right slot. No workspace.
    Nested,
    /// Binary search an already ordered right vector. No workspace.
    Seek,
    /// Advance one cursor over an ordered right vector while the left keys
    /// ascend, then search the run end. No workspace.
    Merge,
    /// Sort the right ordinals by key and ordinal, then binary search them.
    Sorted,
}

/// The right ordinals equal to one left key, ascending.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Run<'a> {
    /// Contiguous ordinals of an ordered right vector.
    Slots(Range<usize>),
    /// A slice of the sorted ordinal workspace.
    Ordinals(&'a [usize]),
    /// Ordinals found by direct comparison.
    Listed(Vec<usize>),
}

/// The right rows of a join, and whether they ascend.
pub struct Right<'a, K> {
    slots: &'a [Option<K>],
    rises: bool,
}

/// The right rows and the way in which the partners of a left row are found.
pub struct JoinRuns<'a, K> {
    right: &'a [Option<K>],
    pub(super) strategy: JoinStrategy,
    /// The places of the rows with a key, in the order of the keys. Only [`JoinStrategy::Sorted`] has them.
    pub(super) order: Vec<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn slot_of<K>(slot: Option<&K>) -> Option<K> {
    match slot { Some(key) => Some(*key), None => None }
}

/// The order of two slots. One without a key stands before every key.
pub open spec fn compared<K: Ord>(a: Option<K>, b: Option<K>) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(a), Some(b)) => a.cmp_spec(&b),
    }
}

/// The condition of the join: both rows have a key, and the keys are equal.
pub open spec fn meets<K: Ord>(left: Option<K>, right: Option<K>) -> bool { left is Some && compared(right, left) == Ordering::Equal }

pub open spec fn picks<K: Ord>(left: Option<K>, right: Seq<Option<K>>) -> Told<usize> {
    |at: int| if meets(left, right[at]) { Some(at as usize) } else { None }
}

/// The right rows that a left row is joined with, in their order.
pub open spec fn partners<K: Ord>(left: Option<K>, right: Seq<Option<K>>) -> Seq<usize> {
    gathered(picks(left, right), right.len() as int)
}

/// No slot stands before one that comes earlier.
pub open spec fn rising<K: Ord>(slots: Seq<Option<K>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < slots.len() ==> compared(#[trigger] slots[i], #[trigger] slots[j]) != Ordering::Greater
}

/// The order of two places: by their keys, and by the places where the keys are equal.
pub open spec fn placed<K: Ord>(right: Seq<Option<K>>, a: usize, b: usize) -> Ordering {
    match compared(right[a as int], right[b as int]) {
        Ordering::Equal => if a < b { Ordering::Less } else if a == b { Ordering::Equal } else { Ordering::Greater },
        said => said,
    }
}

pub open spec fn in_turn<K: Ord>(order: Seq<usize>, right: Seq<Option<K>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < order.len() ==> placed(right, #[trigger] order[i], #[trigger] order[j]) == Ordering::Less
}

pub open spec fn within(order: Seq<usize>, count: int) -> bool { forall|i: int| 0 <= i < order.len() ==> #[trigger] order[i] < count }

/// `order` holds the place of every row that has a key, in the order of the keys.
pub open spec fn listed<K: Ord>(order: Seq<usize>, right: Seq<Option<K>>) -> bool {
    &&& within(order, right.len() as int)
    &&& in_turn(order, right)
    &&& forall|slot: usize| slot < right.len() && right[slot as int] is Some ==> #[trigger] order.contains(slot)
}

pub open spec fn present<K>(right: Seq<Option<K>>) -> Told<usize> {
    |at: int| if right[at] is Some { Some(at as usize) } else { None }
}

pub open spec fn reversed(said: Ordering) -> Ordering {
    match said { Ordering::Less => Ordering::Greater, Ordering::Equal => Ordering::Equal, Ordering::Greater => Ordering::Less }
}

proof fn keys_mirror<K: Ord>(a: K, b: K)
    requires obeys_cmp::<K>(),
    ensures b.cmp_spec(&a) == reversed(a.cmp_spec(&b)),
{
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
    assert(b.partial_cmp_spec(&a) == Some(b.cmp_spec(&a)));
    assert(a.eq_spec(&b) == b.eq_spec(&a));
}

proof fn keys_lead<K: Ord>(a: K, b: K, c: K)
    requires obeys_cmp::<K>(), a.cmp_spec(&b) == Ordering::Less, b.cmp_spec(&c) == Ordering::Less,
    ensures a.cmp_spec(&c) == Ordering::Less,
{
    reveal(obeys_cmp_ord);
    reveal(obeys_partial_cmp_spec_properties);
    assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
    assert(b.partial_cmp_spec(&c) == Some(b.cmp_spec(&c)));
    assert(a.partial_cmp_spec(&c) == Some(a.cmp_spec(&c)));
}

proof fn keys_tie<K: Ord>(a: K, b: K, c: K)
    requires obeys_cmp::<K>(), a.cmp_spec(&b) == Ordering::Equal, b.cmp_spec(&c) == Ordering::Equal,
    ensures a.cmp_spec(&c) == Ordering::Equal,
{
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
    assert(b.partial_cmp_spec(&c) == Some(b.cmp_spec(&c)));
    assert(a.partial_cmp_spec(&c) == Some(a.cmp_spec(&c)));
    assert(a.eq_spec(&b) && b.eq_spec(&c));
    assert(a.eq_spec(&c));
}

proof fn keys_chain<K: Ord>(a: K, b: K, c: K)
    requires obeys_cmp::<K>(), a.cmp_spec(&b) != Ordering::Greater, b.cmp_spec(&c) != Ordering::Greater,
    ensures
        a.cmp_spec(&c) != Ordering::Greater,
        (a.cmp_spec(&c) == Ordering::Equal) == (a.cmp_spec(&b) == Ordering::Equal && b.cmp_spec(&c) == Ordering::Equal),
{
    keys_mirror(a, b);
    keys_mirror(b, c);
    keys_mirror(a, c);
    let (ab, bc, ac) = (a.cmp_spec(&b), b.cmp_spec(&c), a.cmp_spec(&c));
    if ab == Ordering::Less && bc == Ordering::Less {
        keys_lead(a, b, c);
    } else if ab == Ordering::Equal && bc == Ordering::Equal {
        keys_tie(a, b, c);
    } else if ab == Ordering::Less {
        // b ties with c.
        if ac == Ordering::Equal { keys_tie(a, c, b); }
        if ac == Ordering::Greater { keys_lead(c, a, b); }
    } else {
        // a ties with b.
        if ac == Ordering::Equal { keys_tie(b, a, c); }
        if ac == Ordering::Greater { keys_lead(b, c, a); }
    }
}

pub proof fn slots_mirror<K: Ord>(a: Option<K>, b: Option<K>)
    requires obeys_cmp::<K>(),
    ensures compared(b, a) == reversed(compared(a, b)),
{
    if let (Some(a), Some(b)) = (a, b) { keys_mirror(a, b); }
}

pub proof fn slots_chain<K: Ord>(a: Option<K>, b: Option<K>, c: Option<K>)
    requires obeys_cmp::<K>(), compared(a, b) != Ordering::Greater, compared(b, c) != Ordering::Greater,
    ensures
        compared(a, c) != Ordering::Greater,
        (compared(a, c) == Ordering::Equal) == (compared(a, b) == Ordering::Equal && compared(b, c) == Ordering::Equal),
{
    if let (Some(a), Some(b), Some(c)) = (a, b, c) { keys_chain(a, b, c); }
}

proof fn places_mirror<K: Ord>(right: Seq<Option<K>>, a: usize, b: usize)
    requires obeys_cmp::<K>(),
    ensures placed(right, b, a) == reversed(placed(right, a, b)),
{
    slots_mirror(right[a as int], right[b as int]);
}

proof fn places_chain<K: Ord>(right: Seq<Option<K>>, a: usize, b: usize, c: usize)
    requires obeys_cmp::<K>(), placed(right, a, b) != Ordering::Greater, placed(right, b, c) != Ordering::Greater,
    ensures
        placed(right, a, c) != Ordering::Greater,
        placed(right, a, b) == Ordering::Less || placed(right, b, c) == Ordering::Less ==> placed(right, a, c) == Ordering::Less,
{
    slots_chain(right[a as int], right[b as int], right[c as int]);
}

/// A list of chosen places holds each of them and no other, ascending.
pub proof fn chosen_places(told: Told<usize>, count: int)
    requires
        0 <= count <= usize::MAX,
        forall|at: int| 0 <= at < count && #[trigger] told(at) is Some ==> told(at) == Some(at as usize),
    ensures
        forall|at: usize| #[trigger] gathered(told, count).contains(at) <==> at < count && told(at as int) is Some,
        forall|i: int, j: int| 0 <= i < j < gathered(told, count).len()
            ==> #[trigger] gathered(told, count)[i] < #[trigger] gathered(told, count)[j],
    decreases count,
{
    let out = gathered(told, count);
    if count > 0 {
        let last = (count - 1) as usize;
        let before = gathered(told, count - 1);
        chosen_places(told, count - 1);
        if told(count - 1) is Some {
            assert(told(count - 1) == Some(last));
            assert(out == before.push(last));
            assert forall|at: usize| #[trigger] out.contains(at) <==> at < count && told(at as int) is Some by {
                vstd::seq_lib::lemma_seq_contains_after_push(before, last, at);
                assert(before.contains(at) <==> at < count - 1 && told(at as int) is Some);
            }
            assert forall|i: int, j: int| 0 <= i < j < out.len() implies #[trigger] out[i] < #[trigger] out[j] by {
                assert(out[i] == before[i] && before.contains(before[i]));
                if j < before.len() { assert(out[j] == before[j]); }
            }
        } else {
            assert(out == before);
        }
    }
}

/// There is one ascending list of the rows that a left row meets.
proof fn one_listing<K: Ord>(found: Seq<usize>, left: Option<K>, right: Seq<Option<K>>, count: int)
    requires
        0 <= count <= right.len() <= usize::MAX,
        forall|i: int, j: int| 0 <= i < j < found.len() ==> #[trigger] found[i] < #[trigger] found[j],
        forall|at: usize| #[trigger] found.contains(at) <==> at < count && meets(left, right[at as int]),
    ensures found == gathered(picks(left, right), count),
    decreases count,
{
    if count == 0 {
        if found.len() > 0 { assert(found.contains(found[0])); }
        assert(found =~= Seq::<usize>::empty());
    } else {
        let last = (count - 1) as usize;
        if meets(left, right[last as int]) {
            assert(found.contains(last));
            let at = choose|at: int| 0 <= at < found.len() && found[at] == last;
            if at < found.len() - 1 {
                assert(found[at] < found[found.len() - 1]);
                assert(found.contains(found[found.len() - 1]));
            }
            let before = found.drop_last();
            assert forall|x: usize| #[trigger] before.contains(x) <==> x < count - 1 && meets(left, right[x as int]) by {
                if before.contains(x) {
                    let i = choose|i: int| 0 <= i < before.len() && before[i] == x;
                    assert(found[i] == x && found.contains(x));
                    assert(found[i] < found[found.len() - 1]);
                }
                if x < count - 1 && meets(left, right[x as int]) {
                    assert(found.contains(x));
                    let i = choose|i: int| 0 <= i < found.len() && found[i] == x;
                    assert(before[i] == x);
                }
            }
            assert forall|i: int, j: int| 0 <= i < j < before.len() implies #[trigger] before[i] < #[trigger] before[j] by {
                assert(found[i] < found[j]);
            }
            one_listing(before, left, right, count - 1);
            assert(found =~= before.push(last));
        } else {
            assert forall|x: usize| #[trigger] found.contains(x) <==> x < count - 1 && meets(left, right[x as int]) by {}
            one_listing(found, left, right, count - 1);
        }
    }
}

proof fn one_run<K: Ord>(start: usize, end: usize, left: Option<K>, right: Seq<Option<K>>)
    requires
        start <= end <= right.len() <= usize::MAX,
        forall|at: int| 0 <= at < right.len() ==> (start <= at < end) == meets(left, #[trigger] right[at]),
    ensures Run::Slots(Range { start, end }).slots() == partners(left, right),
{
    let found = Run::Slots(Range { start, end }).slots();
    assert forall|at: usize| #[trigger] found.contains(at) <==> at < right.len() && meets(left, right[at as int]) by {
        if start <= at < end { assert(found[at - start] == at); }
    }
    one_listing(found, left, right, right.len() as int);
}

impl<'a> Run<'a> {
    pub open spec fn slots(self) -> Seq<usize> {
        match self {
            Run::Slots(slots) => Seq::new(
                if slots.start < slots.end { (slots.end - slots.start) as nat } else { 0 }, |nth: int| (slots.start + nth) as usize),
            Run::Ordinals(ordinals) => ordinals@,
            Run::Listed(ordinals) => ordinals@,
        }
    }
}

impl<'a, K: Ord> Right<'a, K> {
    pub closed spec fn rows(self) -> Seq<Option<K>> { self.slots@ }

    pub closed spec fn valid(self) -> bool { self.rises ==> rising(self.slots@) }
}

impl<'a, K: Ord> JoinRuns<'a, K> {
    pub closed spec fn rows(self) -> Seq<Option<K>> { self.right@ }

    /// The way that was chosen has what it needs.
    pub closed spec fn valid(self) -> bool {
        match self.strategy {
            JoinStrategy::Nested => true,
            JoinStrategy::Seek | JoinStrategy::Merge => rising(self.right@),
            JoinStrategy::Sorted => listed(self.order@, self.right@),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures obeys_cmp::<K>() ==> out == compared(slot_of(a), slot_of(b))))]
pub(crate) fn compare<K: Ord>(a: Option<&K>, b: Option<&K>) -> Ordering {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(obeys_cmp_ord); }
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(a), Some(b)) => a.cmp(b),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires a < right@.len(), b < right@.len(),
    ensures obeys_cmp::<K>() ==> out == placed(right@, a, b),
))]
fn place<K: Ord>(right: &[Option<K>], a: usize, b: usize) -> Ordering {
    match compare(right[a].as_ref(), right[b].as_ref()) {
        Ordering::Equal => if a < b { Ordering::Less } else if a == b { Ordering::Equal } else { Ordering::Greater },
        said => said,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(),
    ensures out == rising(slots@),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
fn rises<K: Ord>(slots: &[Option<K>]) -> bool {
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at, obeys_cmp::<K>(),
            forall|i: int, j: int| 0 <= i < j < at && j < slots@.len()
                ==> compared(#[trigger] slots@[i], #[trigger] slots@[j]) != Ordering::Greater,
        decreases slots@.len() - at,
    ))]
    while at < slots.len() {
        if matches!(compare(slots[at - 1].as_ref(), slots[at].as_ref()), Ordering::Greater) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(compared(slots@[at - 1], slots@[at as int]) == Ordering::Greater); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < at + 1 && j < slots@.len()
                implies compared(#[trigger] slots@[i], #[trigger] slots@[j]) != Ordering::Greater by {
                if j == at && i < at - 1 {
                    assert(compared(slots@[i], slots@[at - 1]) != Ordering::Greater);
                    slots_chain(slots@[i], slots@[at - 1], slots@[at as int]);
                }
            }
        }
        at += 1;
    }
    true
}

/// Whether each place stands behind the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(), within(order@, right@.len() as int),
    ensures out == in_turn(order@, right@),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
fn stands_in_turn<K: Ord>(order: &[usize], right: &[Option<K>]) -> bool {
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at, obeys_cmp::<K>(), within(order@, right@.len() as int),
            forall|i: int, j: int| 0 <= i < j < at && j < order@.len()
                ==> placed(right@, #[trigger] order@[i], #[trigger] order@[j]) == Ordering::Less,
        decreases order@.len() - at,
    ))]
    while at < order.len() {
        let (before, here) = (order[at - 1], order[at]);
        if !matches!(place(right, before, here), Ordering::Less) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(placed(right@, order@[at - 1], order@[at as int]) != Ordering::Less); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < at + 1 && j < order@.len()
                implies placed(right@, #[trigger] order@[i], #[trigger] order@[j]) == Ordering::Less by {
                if j == at && i < at - 1 {
                    assert(placed(right@, order@[i], order@[at - 1]) == Ordering::Less);
                    places_chain(right@, order@[i], before, here);
                }
            }
        }
        at += 1;
    }
    true
}

/// The places of the rows with a key, in the order of the keys. The order is looked at after the sort, because the contract
/// of the sort says nothing of the order of a comparison that is a closure. None where it is another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(),
    ensures out matches Some(order) ==> listed(order@, right@),
))]
fn listed_in_order<K: Ord>(right: &[Option<K>]) -> Option<Vec<usize>> {
    let choose = {
        #[cfg_attr(verus_keep_ghost, verus_spec(said =>
            requires slot < right@.len(),
            ensures said == present(right@)(slot as int),
        ))]
        |slot: usize| -> Option<usize> { if right[slot].is_some() { Some(slot) } else { None } }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(present(right@)) }
    let mut order = rows::gather(right.len(), choose);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost found = order@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        chosen_places(present(right@), right@.len() as int);
        assert forall|i: int| 0 <= i < found.len() implies #[trigger] found[i] < right@.len() by { assert(found.contains(found[i])); }
    }
    let by = {
        #[cfg_attr(verus_keep_ghost, verus_spec(said =>
            requires *a < right@.len(), *b < right@.len(),
            ensures said == placed(right@, *a, *b),
        ))]
        |a: &usize, b: &usize| -> Ordering { place(right, *a, *b) }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int, o1: Ordering, o2: Ordering|
            #![trigger call_ensures(by, (&found[i], &found[j]), o1), call_ensures(by, (&found[j], &found[i]), o2)]
            0 <= i < found.len() && 0 <= j < found.len()
                && call_ensures(by, (&found[i], &found[j]), o1) && call_ensures(by, (&found[j], &found[i]), o2)
            implies o2 == match o1 {
                Ordering::Less => Ordering::Greater, Ordering::Equal => Ordering::Equal, Ordering::Greater => Ordering::Less,
            } by {
            places_mirror(right@, found[i], found[j]);
        }
        assert forall|i: int, j: int, k: int, o1: Ordering, o2: Ordering, o3: Ordering|
            #![trigger call_ensures(by, (&found[i], &found[j]), o1), call_ensures(by, (&found[j], &found[k]), o2),
                call_ensures(by, (&found[i], &found[k]), o3)]
            0 <= i < found.len() && 0 <= j < found.len() && 0 <= k < found.len()
                && call_ensures(by, (&found[i], &found[j]), o1) && call_ensures(by, (&found[j], &found[k]), o2)
                && call_ensures(by, (&found[i], &found[k]), o3) && o1 != Ordering::Greater && o2 != Ordering::Greater
            implies o3 != Ordering::Greater && (o1 == Ordering::Less || o2 == Ordering::Less ==> o3 == Ordering::Less) by {
            places_chain(right@, found[i], found[j], found[k]);
        }
        assert(vstd::std_specs::slice::cmp_fn_total_on(by, found));
    }
    order.as_mut_slice().sort_unstable_by(by);
    #[cfg(verus_keep_ghost)]
    proof! {
        found.to_multiset_ensures();
        order@.to_multiset_ensures();
        assert forall|slot: usize| #[trigger] order@.contains(slot) == found.contains(slot) by {
            assert(order@.to_multiset().count(slot) == found.to_multiset().count(slot));
        }
        assert forall|i: int| 0 <= i < order@.len() implies #[trigger] order@[i] < right@.len() by {
            assert(order@.contains(order@[i]));
        }
    }
    if stands_in_turn(order.as_slice(), right) { Some(order) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Run<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.slots().len()))]
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
    pub fn len(&self) -> usize {
        match self {
            Run::Slots(slots) => if slots.start < slots.end { slots.end - slots.start } else { 0 },
            Run::Ordinals(ordinals) => ordinals.len(),
            Run::Listed(ordinals) => ordinals.len(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.slots().len() == 0)))]
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// The `nth` match in ascending right order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if nth < self.slots().len() { Some(self.slots()[nth as int]) } else { None },
    ))]
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
    pub fn get(&self, nth: usize) -> Option<usize> {
        if nth >= self.len() { return None; }
        Some(match self {
            Run::Slots(slots) => slots.start + nth,
            Run::Ordinals(ordinals) => ordinals[nth],
            Run::Listed(ordinals) => ordinals[nth],
        })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, K: Ord> Right<'a, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires obeys_cmp::<K>(),
        ensures out.valid(), out.rows() == slots@,
    ))]
    pub fn of(slots: &'a [Option<K>]) -> Self { Self { slots, rises: rises(slots) } }

    /// Whether no row stands before one that comes earlier.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.valid(), ensures out ==> rising(self.rows())))]
    pub fn rises(&self) -> bool { self.rises }

    /// The rows with their partners found by `wanted`, or by comparing every row where `wanted` needs an order that they do
    /// not have.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires obeys_cmp::<K>(), self.valid(),
        ensures out.valid(), out.rows() == self.rows(),
    ))]
    pub fn matched_by(self, wanted: JoinStrategy) -> JoinRuns<'a, K> {
        let right = self.slots;
        match wanted {
            JoinStrategy::Seek | JoinStrategy::Merge => if self.rises {
                JoinRuns { right, strategy: wanted, order: Vec::new() }
            } else {
                JoinRuns { right, strategy: JoinStrategy::Nested, order: Vec::new() }
            },
            JoinStrategy::Sorted => match listed_in_order(right) {
                Some(order) => JoinRuns { right, strategy: JoinStrategy::Sorted, order },
                None => JoinRuns { right, strategy: JoinStrategy::Nested, order: Vec::new() },
            },
            _ => JoinRuns { right, strategy: JoinStrategy::Nested, order: Vec::new() },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, K: Ord> JoinRuns<'a, K> {
    /// The rows that a left row with the key `left` is joined with. They do not depend on the strategy, nor on `reached`,
    /// from where [`JoinStrategy::Merge`] looks: a place behind rows that can match is not used.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires obeys_cmp::<K>(), self.valid(),
        ensures out.slots() == partners(slot_of(left), self.rows()),
    ))]
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
    pub fn run(&self, left: Option<&K>, reached: usize) -> Run<'_> {
        let right = self.right;
        let count = right.len();
        if left.is_none() {
            #[cfg(verus_keep_ghost)]
            proof! { one_run(0, 0, slot_of(left), right@); }
            return Run::Slots(0..0);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost key = slot_of(left);
            let ghost stand: Stand = |at: int| compared(right@[at], key);
        }
        match self.strategy {
            JoinStrategy::Nested => {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost key_g = Ghost(key); }
                let choose = {
                    #[cfg_attr(verus_keep_ghost, verus_spec(said =>
                        requires slot < right@.len(),
                        ensures said == picks(key_g@, right@)(slot as int),
                    ))]
                    |slot: usize| -> Option<usize> {
                        if matches!(compare(right[slot].as_ref(), left), Ordering::Equal) { Some(slot) } else { None }
                    }
                };
                #[cfg(verus_keep_ghost)]
                proof_with! { Ghost(picks(key, right@)) }
                let found = rows::gather(count, choose);
                Run::Listed(found)
            }
            JoinStrategy::Seek | JoinStrategy::Merge => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int, j: int| 0 <= i < j < count implies rank(#[trigger] stand(i)) <= rank(#[trigger] stand(j)) by {
                        assert(compared(right@[i], right@[j]) != Ordering::Greater);
                        if stand(j) != Ordering::Greater { slots_chain(right@[i], right@[j], key); }
                    }
                }
                // Every row before one that stands below the key stands below it too.
                let walks = matches!(self.strategy, JoinStrategy::Merge)
                    && (reached == 0 || (reached <= count && matches!(compare(right[reached - 1].as_ref(), left), Ordering::Less)));
                let from = if walks { reached } else { 0 };
                let order = {
                    #[cfg_attr(verus_keep_ghost, verus_spec(said =>
                        requires slot < right@.len(),
                        ensures said == stand(slot as int),
                    ))]
                    |slot: usize| -> Ordering { compare(right[slot].as_ref(), left) }
                };
                #[cfg(verus_keep_ghost)]
                proof_with! { Ghost(stand) }
                let run = rows::matching(from, count, walks, order);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(ascends(stand, from as int, count as int));
                    assert forall|at: int| 0 <= at < right@.len() implies
                        (run.start <= at < run.end) == meets(key, #[trigger] right@[at]) by {
                        assert(stand(at) == compared(right@[at], key));
                        if at < from {
                            assert(stand(from - 1) == Ordering::Less);
                            if at < from - 1 { assert(rank(stand(at)) <= rank(stand(from - 1))); }
                        }
                    }
                    one_run(run.start, run.end, key, right@);
                }
                Run::Slots(run)
            }
            JoinStrategy::Sorted => {
                let places = self.order.as_slice();
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost turn: Stand = |nth: int| compared(right@[places@[nth] as int], key); }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int, j: int| 0 <= i < j < places@.len()
                        implies rank(#[trigger] turn(i)) <= rank(#[trigger] turn(j)) by {
                        let (a, b) = (places@[i], places@[j]);
                        assert(placed(right@, a, b) == Ordering::Less);
                        if turn(j) != Ordering::Greater { slots_chain(right@[a as int], right@[b as int], key); }
                    }
                }
                let order = {
                    #[cfg_attr(verus_keep_ghost, verus_spec(said =>
                        requires nth < places@.len(), within(places@, right@.len() as int),
                        ensures said == turn(nth as int),
                    ))]
                    |nth: usize| -> Ordering { compare(right[places[nth]].as_ref(), left) }
                };
                #[cfg(verus_keep_ghost)]
                proof_with! { Ghost(turn) }
                let run = rows::matching(0, places.len(), false, order);
                let found = &places[run.start..run.end];
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(ascends(turn, 0, places@.len() as int));
                    assert forall|i: int, j: int| 0 <= i < j < found@.len() implies #[trigger] found@[i] < #[trigger] found@[j] by {
                        let (p, q) = (run.start + i, run.start + j);
                        let (a, b) = (places@[p], places@[q]);
                        assert(found@[i] == a && found@[j] == b);
                        assert(turn(p) == Ordering::Equal && turn(q) == Ordering::Equal);
                        assert(placed(right@, a, b) == Ordering::Less);
                        slots_mirror(right@[b as int], key);
                        slots_chain(right@[a as int], key, right@[b as int]);
                    }
                    assert forall|at: usize| #[trigger] found@.contains(at) <==> at < right@.len() && meets(key, right@[at as int]) by {
                        if found@.contains(at) {
                            let i = choose|i: int| 0 <= i < found@.len() && found@[i] == at;
                            assert(places@[run.start + i] == at);
                            assert(turn(run.start + i) == Ordering::Equal);
                        }
                        if at < right@.len() && meets(key, right@[at as int]) {
                            assert(places@.contains(at));
                            let p = choose|p: int| 0 <= p < places@.len() && places@[p] == at;
                            assert(turn(p) == Ordering::Equal);
                            assert(found@[p - run.start] == at);
                        }
                    }
                    one_listing(found@, key, right@, right@.len() as int);
                }
                Run::Ordinals(found)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAYS: [JoinStrategy; 4] = [JoinStrategy::Nested, JoinStrategy::Seek, JoinStrategy::Merge, JoinStrategy::Sorted];

    #[test]
    fn every_way_finds_the_same_rows_whatever_the_order_and_the_hint() {
        let rows = [
            vec![], vec![None], vec![Some(3)], vec![None, None, Some(1), Some(3), Some(3), Some(5)],
            vec![Some(3), None, Some(1), Some(3), Some(9), Some(1)],
        ];
        for right in &rows {
            for left in [None, Some(0), Some(1), Some(3), Some(5), Some(10)] {
                let expected: Vec<usize> = (0..right.len()).filter(|&slot| left.is_some() && right[slot] == left).collect();
                for wanted in WAYS {
                    let runs = Right::of(right).matched_by(wanted);
                    for reached in 0..right.len() + 2 {
                        let run = runs.run(left.as_ref(), reached);
                        let found: Vec<usize> = (0..run.len()).filter_map(|nth| run.get(nth)).collect();
                        assert_eq!(found, expected, "{right:?} {left:?} {wanted:?} {reached}");
                        assert_eq!((run.get(run.len()), run.is_empty()), (None, expected.is_empty()));
                    }
                }
            }
        }
    }

    #[test]
    fn a_way_that_needs_an_order_is_not_taken_without_one() {
        let right = [Some(2), Some(1)];
        for wanted in [JoinStrategy::Seek, JoinStrategy::Merge] {
            assert_eq!(Right::of(&right).matched_by(wanted).strategy, JoinStrategy::Nested);
            assert_eq!(Right::of(&right[1..]).matched_by(wanted).strategy, wanted);
        }
        assert_eq!(Right::of(&right).matched_by(JoinStrategy::Sorted).order, [1, 0]);
    }
}
