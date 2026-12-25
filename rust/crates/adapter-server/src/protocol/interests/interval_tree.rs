//! A balanced tree of intervals, each with an exclusive start and an inclusive end, that answers which of them hold a key.
//!
//! An interest that this tree loses is a change that a reader never hears of, so its whole life is proved here: adding,
//! removing and turning keep every other interval, the order and the furthest end below each node, and a probe names exactly
//! the intervals that hold the key. The one premise is that the bounds have a lawful order ([`lawful`]). The heights only
//! save time: no answer rests on them. Verus area `interval_tree`.

#![allow(unexpected_cfgs)]

use std::{cmp::Ordering, sync::Arc};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::interval_step::{Further, all_end_before, further, reached};

/// An absent bound is open.
pub(super) type End<T> = Option<Arc<T>>;

pub(super) struct Entry<T> {
    pub(super) after: End<T>,
    pub(super) through: End<T>,
    pub(super) id: u64,
}

pub(super) struct Node<T> {
    pub(super) entry: Entry<T>,
    /// The furthest end of this node and of all below it.
    pub(super) most: End<T>,
    pub(super) height: u32,
    pub(super) left: Tree<T>,
    pub(super) right: Tree<T>,
}

/// The entries stand by their start and then by their id.
pub(super) type Tree<T> = Option<Box<Node<T>>>;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(super) trait Ranked<T> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T, O> Ranked<T> for O {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// How two bounds compare.
pub(crate) trait Ranked<T> {
    spec fn rank(&self, a: T, b: T) -> Ordering;
}

pub(crate) open spec fn flip(said: Ordering) -> Ordering {
    match said {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

/// The order is total and transitive. Bounds that tie may still differ.
#[verifier::opaque]
pub(crate) open spec fn lawful<T, O: Ranked<T>>(by: O) -> bool {
    &&& forall|a: T, b: T| #[trigger] by.rank(a, b) == flip(by.rank(b, a))
    &&& forall|a: T, b: T, c: T| #[trigger] by.rank(a, b) != Ordering::Greater && #[trigger] by.rank(b, c) != Ordering::Greater
        ==> by.rank(a, c) != Ordering::Greater
            && ((by.rank(a, c) == Ordering::Equal) == (by.rank(a, b) == Ordering::Equal && by.rank(b, c) == Ordering::Equal))
}

/// How two starts compare. The open start is the first.
pub(crate) open spec fn starts<T, O: Ranked<T>>(by: O, a: End<T>, b: End<T>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => by.rank(*a, *b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
    }
}

pub(crate) open spec fn precedes<T, O: Ranked<T>>(by: O, a: Entry<T>, b: Entry<T>) -> bool {
    starts(by, a.after, b.after) == Ordering::Less || (starts(by, a.after, b.after) == Ordering::Equal && a.id < b.id)
}

/// Two entries that the tree does not hold side by side: one id at one start.
pub(crate) open spec fn level<T, O: Ranked<T>>(by: O, a: Entry<T>, b: Entry<T>) -> bool {
    starts(by, a.after, b.after) == Ordering::Equal && a.id == b.id
}

/// The key inside a bound's `Arc`.
pub(crate) open spec fn end_key<T>(arc: &Arc<T>) -> T { **arc }

pub(crate) open spec fn holds<T, O: Ranked<T>>(by: O, entry: Entry<T>, key: T) -> bool {
    &&& entry.after is Some ==> by.rank(key, end_key(&entry.after->0)) == Ordering::Greater
    &&& entry.through is Some ==> by.rank(key, end_key(&entry.through->0)) != Ordering::Greater
}

pub(crate) open spec fn has<T>(tree: Tree<T>, entry: Entry<T>) -> bool
    decreases tree,
{
    match tree {
        None => false,
        Some(node) => node.entry == entry || has(node.left, entry) || has(node.right, entry),
    }
}

/// The further of an end and the furthest of a part of the tree. An empty part has no end.
pub(crate) open spec fn with_part<T, O: Ranked<T>>(by: O, end: End<T>, part: Tree<T>) -> End<T> {
    match part {
        None => end,
        Some(node) => match (end, node.most) {
            (Some(held), Some(most)) => if by.rank(*held, *most) == Ordering::Less { node.most } else { end },
            _ => None,
        },
    }
}

/// No end past `most`.
pub(crate) open spec fn within<T, O: Ranked<T>>(by: O, end: End<T>, most: End<T>) -> bool {
    most is None || (end is Some && by.rank(end_key(&end->0), end_key(&most->0)) != Ordering::Greater)
}

pub(crate) open spec fn parted<T, O: Ranked<T>>(by: O, low: Tree<T>, mid: Entry<T>, high: Tree<T>) -> bool {
    &&& forall|e: Entry<T>| #[trigger] has(low, e) ==> precedes(by, e, mid)
    &&& forall|e: Entry<T>| #[trigger] has(high, e) ==> precedes(by, mid, e)
}

/// The tree is ordered, and every node keeps the furthest end below it.
pub(crate) open spec fn sound<T, O: Ranked<T>>(by: O, tree: Tree<T>) -> bool
    decreases tree,
{
    match tree {
        None => true,
        Some(node) => {
            &&& node.most == with_part(by, with_part(by, node.entry.through, node.left), node.right)
            &&& parted(by, node.left, node.entry, node.right)
            &&& sound(by, node.left)
            &&& sound(by, node.right)
        },
    }
}

/// `sound`, but for the end that the node itself keeps.
pub(crate) open spec fn rooted<T, O: Ranked<T>>(by: O, node: Node<T>) -> bool {
    parted(by, node.left, node.entry, node.right) && sound(by, node.left) && sound(by, node.right)
}

proof fn two<T, O: Ranked<T>>(by: O, a: T, b: T)
    requires lawful::<T, O>(by),
    ensures by.rank(a, b) == flip(by.rank(b, a)), by.rank(a, a) == Ordering::Equal,
{
    reveal(lawful);
    assert(by.rank(a, a) == flip(by.rank(a, a)));
}

proof fn three<T, O: Ranked<T>>(by: O, a: T, b: T, c: T)
    requires lawful::<T, O>(by), by.rank(a, b) != Ordering::Greater, by.rank(b, c) != Ordering::Greater,
    ensures
        by.rank(a, c) != Ordering::Greater,
        (by.rank(a, c) == Ordering::Equal) == (by.rank(a, b) == Ordering::Equal && by.rank(b, c) == Ordering::Equal),
{
    reveal(lawful);
}

proof fn two_starts<T, O: Ranked<T>>(by: O, a: End<T>, b: End<T>)
    requires lawful::<T, O>(by),
    ensures starts(by, a, b) == flip(starts(by, b, a)),
{
    if a is Some && b is Some { two(by, end_key(&a->0), end_key(&b->0)); }
}

proof fn three_starts<T, O: Ranked<T>>(by: O, a: End<T>, b: End<T>, c: End<T>)
    requires lawful::<T, O>(by), starts(by, a, b) != Ordering::Greater, starts(by, b, c) != Ordering::Greater,
    ensures
        starts(by, a, c) != Ordering::Greater,
        (starts(by, a, c) == Ordering::Equal) == (starts(by, a, b) == Ordering::Equal && starts(by, b, c) == Ordering::Equal),
{
    if a is Some && b is Some && c is Some { three(by, end_key(&a->0), end_key(&b->0), end_key(&c->0)); }
}

proof fn chained<T, O: Ranked<T>>(by: O, a: Entry<T>, b: Entry<T>, c: Entry<T>)
    requires lawful::<T, O>(by), precedes(by, a, b), precedes(by, b, c),
    ensures precedes(by, a, c),
{
    three_starts(by, a.after, b.after, c.after);
}

proof fn apart<T, O: Ranked<T>>(by: O, a: Entry<T>, b: Entry<T>)
    requires lawful::<T, O>(by), precedes(by, a, b),
    ensures !precedes(by, b, a), !level(by, a, b), !level(by, b, a),
{
    two_starts(by, a.after, b.after);
}

/// What stands beside an entry stands so beside every entry that is level with it.
proof fn beside_level<T, O: Ranked<T>>(by: O, e: Entry<T>, x: Entry<T>, y: Entry<T>)
    requires lawful::<T, O>(by), level(by, x, y),
    ensures precedes(by, e, x) ==> precedes(by, e, y), precedes(by, x, e) ==> precedes(by, y, e),
{
    two_starts(by, x.after, y.after);
    if precedes(by, e, x) { three_starts(by, e.after, x.after, y.after); }
    if precedes(by, x, e) { three_starts(by, y.after, x.after, e.after); }
}

/// What lies before the first of two entries lies before the second, and what lies after the second lies after the first.
proof fn across<T, O: Ranked<T>>(by: O, low: Tree<T>, first: Entry<T>, second: Entry<T>, high: Tree<T>)
    requires
        lawful::<T, O>(by), precedes(by, first, second),
        forall|e: Entry<T>| #[trigger] has(low, e) ==> precedes(by, e, first),
        forall|e: Entry<T>| #[trigger] has(high, e) ==> precedes(by, second, e),
    ensures parted(by, low, second, high), parted(by, low, first, high),
{
    assert forall|e: Entry<T>| #[trigger] has(low, e) implies precedes(by, e, second) by { chained(by, e, first, second); }
    assert forall|e: Entry<T>| #[trigger] has(high, e) implies precedes(by, first, e) by { chained(by, first, second, e); }
}

pub(super) proof fn opened<T>(tree: Tree<T>)
    ensures
        tree is None ==> forall|e: Entry<T>| !#[trigger] has(tree, e),
        tree is Some ==> forall|e: Entry<T>| #[trigger] has(tree, e)
            == (tree->0.entry == e || has(tree->0.left, e) || has(tree->0.right, e)),
{
}

proof fn within_all<T, O: Ranked<T>>(by: O, end: End<T>, most: End<T>, further: End<T>)
    requires lawful::<T, O>(by), within(by, end, most), within(by, most, further),
    ensures within(by, end, further),
{
    if further is Some { three(by, end_key(&end->0), end_key(&most->0), end_key(&further->0)); }
}

proof fn the_further_end_covers_both<T, O: Ranked<T>>(by: O, end: End<T>, part: Tree<T>)
    requires lawful::<T, O>(by),
    ensures
        within(by, end, with_part(by, end, part)),
        part is Some ==> within(by, part->0.most, with_part(by, end, part)),
{
    if end is Some { two(by, end_key(&end->0), end_key(&end->0)); }
    if part is Some {
        let most = part->0.most;
        if most is Some { two(by, end_key(&most->0), end_key(&most->0)); }
        if end is Some && most is Some { two(by, end_key(&end->0), end_key(&most->0)); }
    }
}

/// No interval of a tree ends past what its root keeps.
pub(super) proof fn nothing_ends_later<T, O: Ranked<T>>(by: O, tree: Tree<T>, e: Entry<T>)
    requires lawful::<T, O>(by), sound(by, tree), has(tree, e),
    ensures tree is Some, within(by, e.through, tree->0.most),
    decreases tree,
{
    let node = tree->0;
    let own = node.entry.through;
    let half = with_part(by, own, node.left);
    the_further_end_covers_both(by, own, node.left);
    the_further_end_covers_both(by, half, node.right);
    if node.entry == e {
        within_all(by, own, half, node.most);
    } else if has(node.left, e) {
        nothing_ends_later(by, node.left, e);
        within_all(by, e.through, node.left->0.most, half);
        within_all(by, e.through, half, node.most);
    } else {
        nothing_ends_later(by, node.right, e);
        within_all(by, e.through, node.right->0.most, node.most);
    }
}

proof fn a_later_key_is_held_by_none<T, O: Ranked<T>>(by: O, e: Entry<T>, most: End<T>, key: T)
    requires
        lawful::<T, O>(by), within(by, e.through, most), most is Some, by.rank(key, end_key(&most->0)) == Ordering::Greater,
    ensures !holds(by, e, key),
{
    if holds(by, e, key) { three(by, key, end_key(&e.through->0), end_key(&most->0)); }
}

/// Where an interval starts at the key or later, so do all behind it.
proof fn a_key_is_held_by_none_behind<T, O: Ranked<T>>(by: O, e: Entry<T>, behind: Entry<T>, key: T)
    requires
        lawful::<T, O>(by), precedes(by, e, behind), e.after is Some, by.rank(key, end_key(&e.after->0)) != Ordering::Greater,
    ensures !holds(by, behind, key),
{
    assert(behind.after is Some);
    three(by, key, end_key(&e.after->0), end_key(&behind.after->0));
}

pub(super) proof fn pushed(s: Seq<u64>, x: u64)
    ensures forall|y: u64| #[trigger] s.push(x).contains(y) == (s.contains(y) || y == x),
{
    assert(s.push(x)[s.len() as int] == x);
    assert forall|y: u64| #[trigger] s.push(x).contains(y) == (s.contains(y) || y == x) by {
        if s.contains(y) {
            let i = choose|i: int| 0 <= i < s.len() && s[i] == y;
            assert(s.push(x)[i] == y);
        }
        if s.push(x).contains(y) && y != x {
            let i = choose|i: int| 0 <= i < s.push(x).len() && s.push(x)[i] == y;
            assert(s[i] == y);
        }
    }
}

}

/// Compares two bounds.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(super) trait Order<T>: Ranked<T> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.rank(*a, *b)))]
    fn compare(&self, a: &T, b: &T) -> Ordering;
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == *end))]
pub(super) fn copied<T>(end: &End<T>) -> End<T> {
    match end { None => None, Some(at) => Some(Arc::clone(at)) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures tree is None ==> out == 0))]
fn height<T>(tree: &Tree<T>) -> u32 {
    match tree { None => 0, Some(node) => node.height }
}

/// How the key lies to a bound, and nothing where the interval is open.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out == match *bound { None => None::<Ordering>, Some(at) => Some(by.rank(*key, *at)) },
))]
fn lies<T, O: Order<T>>(by: &O, key: &T, bound: &End<T>) -> Option<Ordering> {
    match bound { None => None, Some(at) => Some(by.compare(key, at)) }
}

/// Where `a` stands beside `b`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful::<T, O>(*by),
    ensures
        out == Ordering::Less <==> precedes(*by, *a, *b),
        out == Ordering::Equal <==> level(*by, *a, *b),
        out == Ordering::Greater <==> precedes(*by, *b, *a),
))]
fn stands<T, O: Order<T>>(by: &O, a: &Entry<T>, b: &Entry<T>) -> Ordering {
    let said = match (&a.after, &b.after) {
        (Some(a), Some(b)) => by.compare(a, b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { two_starts(*by, a.after, b.after); }
    match said {
        Ordering::Equal => if a.id < b.id { Ordering::Less } else if a.id == b.id { Ordering::Equal } else { Ordering::Greater },
        decided => decided,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out == with_part(*by, *end, *part)))]
fn furthest<'a, T, O: Order<T>>(by: &O, end: &'a End<T>, part: &'a Tree<T>) -> &'a End<T> {
    let Some(node) = part else { return end };
    let ends = match (end, &node.most) { (Some(held), Some(most)) => Some(by.compare(held, most)), _ => None };
    match further(ends) {
        Further::Held => end,
        Further::Child => &node.most,
        Further::Open => if end.is_none() { end } else { &node.most },
    }
}

/// Writes the height and the furthest end of a node whose parts are right.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out.entry == node.entry, out.left == node.left, out.right == node.right,
        forall|e: Entry<T>| #[trigger] has(Some(out), e) == has(Some(node), e),
        rooted(*by, *node) ==> sound(*by, Some(out)),
))]
fn settled<T, O: Order<T>>(by: &O, node: Box<Node<T>>) -> Box<Node<T>> {
    let mut out = node;
    let (left, right) = (height(&out.left), height(&out.right));
    let tall = if left > right { left } else { right };
    out.height = if tall < u32::MAX { tall + 1 } else { tall };
    let most = copied(furthest(by, furthest(by, &out.entry.through, &out.left), &out.right));
    out.most = most;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(Some(node));
        opened(Some(out));
    }
    out
}

/// Puts the right child of a node in its place.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful::<T, O>(*by), rooted(*by, *node),
    ensures sound(*by, Some(out)), forall|e: Entry<T>| #[trigger] has(Some(out), e) == has(Some(node), e),
))]
fn turned_left<T, O: Order<T>>(by: &O, node: Box<Node<T>>) -> Box<Node<T>> {
    let mut low = node;
    let Some(right) = low.right.take() else { return settled(by, low) };
    let mut high = right;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(Some(node));
        opened(Some(right));
        assert(has(node.right, right.entry));
        across(*by, node.left, node.entry, right.entry, right.right);
        assert forall|e: Entry<T>| #[trigger] has(right.left, e) implies precedes(*by, node.entry, e) by { assert(has(node.right, e)); }
    }
    low.right = high.left.take();
    let low = settled(by, low);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(Some(low));
        assert forall|e: Entry<T>| #[trigger] has(Some(low), e) implies precedes(*by, e, right.entry) by {}
    }
    high.left = Some(low);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened(Some(high)); }
    settled(by, high)
}

/// Puts the left child of a node in its place.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful::<T, O>(*by), rooted(*by, *node),
    ensures sound(*by, Some(out)), forall|e: Entry<T>| #[trigger] has(Some(out), e) == has(Some(node), e),
))]
fn turned_right<T, O: Order<T>>(by: &O, node: Box<Node<T>>) -> Box<Node<T>> {
    let mut high = node;
    let Some(left) = high.left.take() else { return settled(by, high) };
    let mut low = left;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(Some(node));
        opened(Some(left));
        assert(has(node.left, left.entry));
        across(*by, left.left, left.entry, node.entry, node.right);
        assert forall|e: Entry<T>| #[trigger] has(left.right, e) implies precedes(*by, e, node.entry) by { assert(has(node.left, e)); }
    }
    high.left = low.right.take();
    let high = settled(by, high);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(Some(high));
        assert forall|e: Entry<T>| #[trigger] has(Some(high), e) implies precedes(*by, left.entry, e) by {}
    }
    low.right = Some(high);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened(Some(low)); }
    settled(by, low)
}

/// Turns a node whose one side is more than one higher than the other.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful::<T, O>(*by), rooted(*by, *node),
    ensures sound(*by, Some(out)), forall|e: Entry<T>| #[trigger] has(Some(out), e) == has(Some(node), e),
))]
fn balanced<T, O: Order<T>>(by: &O, node: Box<Node<T>>) -> Box<Node<T>> {
    let mut out = node;
    let (left, right) = (height(&out.left), height(&out.right));
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened(Some(node)); }
    if left > right && left - right > 1 {
        if let Some(low) = out.left.take() {
            out.left = Some(if height(&low.right) > height(&low.left) { turned_left(by, low) } else { low });
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { opened(Some(out)); }
        return turned_right(by, out);
    }
    if right > left && right - left > 1 {
        if let Some(high) = out.right.take() {
            out.right = Some(if height(&high.left) > height(&high.right) { turned_right(by, high) } else { high });
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { opened(Some(out)); }
        return turned_left(by, out);
    }
    settled(by, out)
}

/// Adds an entry. One with the same id and an equal start gives way to it, and no other does.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful::<T, O>(*by), sound(*by, tree),
    ensures
        sound(*by, Some(out)),
        forall|e: Entry<T>| #[trigger] has(Some(out), e) == (e == entry || (has(tree, e) && !level(*by, e, entry))),
    decreases tree,
))]
pub(super) fn insert<T, O: Order<T>>(by: &O, tree: Tree<T>, entry: Entry<T>) -> Box<Node<T>> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened(tree); }
    let Some(whole) = tree else {
        let out = Box::new(Node { most: copied(&entry.through), entry, height: 1, left: None, right: None });
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            opened(Some(out));
            opened(out.left);
            opened(out.right);
        }
        return out;
    };
    let mut node = whole;
    let said = stands(by, &entry, &node.entry);
    match said {
        Ordering::Less => {
            let left = node.left.take();
            node.left = Some(insert(by, left, entry));
        }
        Ordering::Greater => {
            let right = node.right.take();
            node.right = Some(insert(by, right, entry));
        }
        Ordering::Equal => node.entry = entry,
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        two_starts(*by, entry.after, whole.entry.after);
        assert forall|e: Entry<T>| #[trigger] has(whole.left, e) implies precedes(*by, e, node.entry) && (said != Ordering::Less ==> !level(*by, e, entry)) by {
            if said == Ordering::Equal {
                beside_level(*by, e, whole.entry, entry);
                apart(*by, e, entry);
            }
            if said == Ordering::Greater {
                chained(*by, e, whole.entry, entry);
                apart(*by, e, entry);
            }
        }
        assert forall|e: Entry<T>| #[trigger] has(whole.right, e) implies precedes(*by, node.entry, e) && (said != Ordering::Greater ==> !level(*by, e, entry)) by {
            if said == Ordering::Equal {
                beside_level(*by, e, whole.entry, entry);
                apart(*by, entry, e);
            }
            if said == Ordering::Less {
                chained(*by, entry, whole.entry, e);
                apart(*by, entry, e);
            }
        }
        if said == Ordering::Less { apart(*by, entry, whole.entry); }
        if said == Ordering::Greater { apart(*by, whole.entry, entry); }
        opened(Some(node));
        assert(parted(*by, node.left, node.entry, node.right));
    }
    balanced(by, node)
}

/// Takes the first entry out of a tree: its node, and the rest.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful::<T, O>(*by), sound(*by, Some(tree)),
    ensures
        sound(*by, out.1),
        forall|e: Entry<T>| #[trigger] has(Some(tree), e) == (e == out.0.entry || has(out.1, e)),
        forall|e: Entry<T>| #[trigger] has(out.1, e) ==> precedes(*by, out.0.entry, e),
    decreases tree,
))]
fn first_taken<T, O: Order<T>>(by: &O, tree: Box<Node<T>>) -> (Box<Node<T>>, Tree<T>) {
    let mut node = tree;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(Some(tree));
        opened(tree.left);
    }
    let Some(left) = node.left.take() else {
        let right = node.right.take();
        return (node, right);
    };
    let (first, rest) = first_taken(by, left);
    node.left = rest;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(has(tree.left, first.entry));
        assert forall|e: Entry<T>| #[trigger] has(rest, e) implies precedes(*by, e, tree.entry) by { assert(has(tree.left, e)); }
        assert forall|e: Entry<T>| #[trigger] has(tree.right, e) implies precedes(*by, first.entry, e) by {
            chained(*by, first.entry, tree.entry, e);
        }
        opened(Some(node));
    }
    (first, Some(balanced(by, node)))
}

/// Removes the entry with the id and the start of `entry`, and no other.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires lawful::<T, O>(*by), sound(*by, tree),
    ensures
        sound(*by, out),
        forall|e: Entry<T>| #[trigger] has(out, e) == (has(tree, e) && !level(*by, e, *entry)),
    decreases tree,
))]
pub(super) fn remove<T, O: Order<T>>(by: &O, tree: Tree<T>, entry: &Entry<T>) -> Tree<T> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened(tree); }
    let Some(whole) = tree else { return None };
    let mut node = whole;
    let said = stands(by, entry, &node.entry);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        two_starts(*by, entry.after, whole.entry.after);
        assert forall|e: Entry<T>| #[trigger] has(whole.left, e) implies said == Ordering::Less || !level(*by, e, *entry) by {
            if said == Ordering::Equal {
                beside_level(*by, e, whole.entry, *entry);
                apart(*by, e, *entry);
            }
            if said == Ordering::Greater {
                chained(*by, e, whole.entry, *entry);
                apart(*by, e, *entry);
            }
        }
        assert forall|e: Entry<T>| #[trigger] has(whole.right, e) implies said == Ordering::Greater || !level(*by, e, *entry) by {
            if said == Ordering::Equal {
                beside_level(*by, e, whole.entry, *entry);
                apart(*by, *entry, e);
            }
            if said == Ordering::Less {
                chained(*by, *entry, whole.entry, e);
                apart(*by, *entry, e);
            }
        }
        if said == Ordering::Less { apart(*by, *entry, whole.entry); }
        if said == Ordering::Greater { apart(*by, whole.entry, *entry); }
    }
    match said {
        Ordering::Less => {
            let left = node.left.take();
            node.left = remove(by, left, entry);
        }
        Ordering::Greater => {
            let right = node.right.take();
            node.right = remove(by, right, entry);
        }
        Ordering::Equal => {
            let left = node.left.take();
            let Some(right) = node.right.take() else {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { opened(whole.right); }
                return left;
            };
            if left.is_none() {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { opened(whole.left); }
                return Some(right);
            }
            let (first, rest) = first_taken(by, right);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(has(whole.right, first.entry));
                assert forall|e: Entry<T>| #[trigger] has(whole.left, e) implies precedes(*by, e, first.entry) by {
                    chained(*by, e, whole.entry, first.entry);
                }
            }
            node = first;
            node.left = left;
            node.right = rest;
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        opened(Some(node));
        assert(parted(*by, node.left, node.entry, node.right));
        assert forall|e: Entry<T>| #[trigger] has(Some(node), e) == (has(tree, e) && !level(*by, e, *entry)) by {
            if said == Ordering::Equal {
                assert(has(whole.right, e) == (e == node.entry || has(node.right, e)));
            }
        }
    }
    Some(balanced(by, node))
}

/// Adds the id of every interval that holds the key to `found`, and no other id.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires lawful::<T, O>(*by), sound(*by, *tree),
    ensures
        forall|e: Entry<T>| #[trigger] has(*tree, e) && holds(*by, e, *key) ==> final(found)@.contains(e.id),
        forall|id: u64| old(found)@.contains(id) ==> #[trigger] final(found)@.contains(id),
        forall|id: u64| #[trigger] final(found)@.contains(id) ==> old(found)@.contains(id)
            || exists|e: Entry<T>| #[trigger] has(*tree, e) && holds(*by, e, *key) && e.id == id,
    decreases tree,
))]
pub(super) fn probe<T, O: Order<T>>(by: &O, tree: &Tree<T>, key: &T, found: &mut Vec<u64>) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { opened(*tree); }
    let Some(node) = tree else { return };
    if all_end_before(lies(by, key, &node.most)) {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|e: Entry<T>| #[trigger] has(*tree, e) implies !holds(*by, e, *key) by {
                nothing_ends_later(*by, *tree, e);
                a_later_key_is_held_by_none(*by, e, node.most, *key);
            }
        }
        return;
    }
    probe(by, &node.left, key, found);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = found@; }
    let takes = reached(lies(by, key, &node.entry.after), lies(by, key, &node.entry.through));
    if takes.here { found.push(node.entry.id); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        pushed(before, node.entry.id);
        assert(takes.here == holds(*by, node.entry, *key));
        assert(has(*tree, node.entry));
        assert forall|e: Entry<T>| #[trigger] has(node.right, e) && !takes.later implies !holds(*by, e, *key) by {
            a_key_is_held_by_none_behind(*by, node.entry, e, *key);
        }
        assert forall|e: Entry<T>| #[trigger] has(node.left, e) implies has(*tree, e) by {}
        assert forall|e: Entry<T>| #[trigger] has(node.right, e) implies has(*tree, e) by {}
    }
    if takes.later { probe(by, &node.right, key, found); }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    struct Plain;
    impl Order<i32> for Plain { fn compare(&self, a: &i32, b: &i32) -> Ordering { a.cmp(b) } }

    type Row = (Option<i32>, Option<i32>, u64);

    fn entry((after, through, id): Row) -> Entry<i32> { Entry { after: after.map(Arc::new), through: through.map(Arc::new), id } }

    /// The height, after a check of the balance.
    fn checked(tree: &Tree<i32>) -> u32 {
        let Some(node) = tree else { return 0 };
        let (left, right) = (checked(&node.left), checked(&node.right));
        assert!(left.abs_diff(right) <= 1);
        assert_eq!(node.height, 1 + left.max(right));
        node.height
    }

    fn agrees(tree: &Tree<i32>, rows: &[Row]) {
        checked(tree);
        for key in -1..=9 {
            let mut found = Vec::new();
            probe(&Plain, tree, &key, &mut found);
            found.sort_unstable();
            let mut wanted: Vec<_> = rows.iter()
                .filter(|(after, through, _)| after.is_none_or(|after| key > after) && through.is_none_or(|through| key <= through))
                .map(|&(.., id)| id).collect();
            wanted.sort_unstable();
            assert_eq!(found, wanted, "{key}");
        }
    }

    #[test]
    fn a_probe_names_the_intervals_that_hold_the_key_through_every_insert_and_removal() {
        let bounds: Vec<_> = std::iter::once(None).chain((0..8).map(Some)).collect();
        let mut rows: Vec<Row> = bounds.iter().flat_map(|&after| bounds.iter().map(move |&through| (after, through)))
            .zip(0..).map(|((after, through), id)| (after, through, id)).collect();
        // Every order that a step prime to the count gives.
        for step in [1, 2, 25, 40, 80] {
            let order: Vec<Row> = (0..rows.len()).map(|at| rows[at * step % rows.len()]).collect();
            let (mut tree, mut held) = (None, Vec::new());
            for &row in &order {
                tree = Some(insert(&Plain, tree, entry(row)));
                held.push(row);
                agrees(&tree, &held);
            }
            for &row in &order {
                tree = remove(&Plain, tree, &entry(row));
                held.retain(|held| *held != row);
                agrees(&tree, &held);
            }
            assert!(tree.is_none());
            rows.reverse();
        }
    }

    #[test]
    fn an_id_at_one_start_has_the_end_that_was_told_last() {
        let tree = insert(&Plain, None, entry((Some(1), Some(2), 7)));
        let tree = Some(insert(&Plain, Some(tree), entry((Some(1), Some(8), 7))));
        agrees(&tree, &[(Some(1), Some(8), 7)]);
        agrees(&remove(&Plain, tree, &entry((Some(1), None, 7))), &[]);
    }
}
