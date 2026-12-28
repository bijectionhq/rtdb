//! The one binary heap: the least of the heads of ordered runs, and the step that takes it.
//!
//! A k-way merge holds one head of each run. It emits the least and puts the next entry of that run in its place. What a
//! head is, how its key is read and how keys compare belong to the caller, who shows once that the comparison is a total
//! preorder ([`lawful`]). The rest is proved here for every merge: arranging heads loses and repeats none, the head at
//! the root is the least, and a step leaves exactly the others and the successor.
//!
//! A key is read once for each head that a step looks at.
//! Lean `RTDB.Algebra.Heap` states the same laws for every lawful order. Lean `RTDB.Repr.Heap` states what a merge that
//! always takes a least head emits.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*, relations::{strongly_connected, transitive}};

#[cfg(verus_keep_ghost)]
verus! {

/// How the heads of one merge compare: which heads it may read, the key of each, and when a key may stand before another.
#[verifier::reject_recursive_types(T)]
#[verifier::reject_recursive_types(K)]
pub ghost struct Order<T, K> {
    pub valid: spec_fn(T) -> bool,
    pub key: spec_fn(T) -> K,
    pub no_later: spec_fn(K, K) -> bool,
}

/// Any two keys compare, and the comparison is transitive. Equal ranks may be told apart by nothing.
#[verifier::opaque]
pub open spec fn lawful<T, K>(order: Order<T, K>) -> bool {
    strongly_connected(order.no_later) && transitive(order.no_later)
}

/// `head` may stand before `other`.
pub open spec fn no_later<T, K>(order: Order<T, K>, head: T, other: T) -> bool {
    (order.no_later)((order.key)(head), (order.key)(other))
}

pub proof fn comparable<T, K>(order: Order<T, K>, a: T, b: T)
    requires lawful(order),
    ensures no_later(order, a, b) || no_later(order, b, a),
{
    reveal(lawful);
    assert((order.no_later)((order.key)(a), (order.key)(b)) || (order.no_later)((order.key)(b), (order.key)(a)));
}

pub proof fn chained<T, K>(order: Order<T, K>, a: T, b: T, c: T)
    requires lawful(order), no_later(order, a, b), no_later(order, b, c),
    ensures no_later(order, a, c),
{
    reveal(lawful);
}

/// `key_of` reads the key of every head the merge may hold.
pub open spec fn reads<T, K, F: Fn(T) -> K>(key_of: F, order: Order<T, K>) -> bool {
    &&& forall|head: T| (order.valid)(head) ==> #[trigger] call_requires(key_of, (head,))
    &&& forall|head: T, key: K| (order.valid)(head) && #[trigger] call_ensures(key_of, (head,), key)
        ==> key == (order.key)(head)
}

/// `precedes` tells when the left key must stand first.
pub open spec fn compares<T, K, P: Fn(K, K) -> bool>(precedes: P, order: Order<T, K>) -> bool {
    &&& forall|left: K, right: K| #[trigger] call_requires(precedes, (left, right))
    &&& forall|left: K, right: K, out: bool| #[trigger] call_ensures(precedes, (left, right), out)
        ==> out == !(order.no_later)(right, left)
}

/// `key_of` and `precedes` implement the lawful order `order`.
pub open spec fn matches_order<T, K, F: Fn(T) -> K, P: Fn(K, K) -> bool>(
    key_of: F, precedes: P, order: Order<T, K>,
) -> bool {
    lawful(order) && reads(key_of, order) && compares(precedes, order)
}

pub open spec fn all_valid<T, K>(order: Order<T, K>, heads: Seq<T>) -> bool {
    forall|i: int| 0 <= i < heads.len() ==> (order.valid)(#[trigger] heads[i])
}

pub open spec fn parent(child: int) -> int { (child - 1) / 2 }

/// Every head from `start` on stands no later than its children.
pub open spec fn ordered_from<T, K>(order: Order<T, K>, heads: Seq<T>, start: int) -> bool {
    forall|child: int| 0 < child < heads.len() && start <= parent(child)
        ==> no_later(order, heads[parent(child)], #[trigger] heads[child])
}

pub open spec fn least<T, K>(order: Order<T, K>, head: T, heads: Seq<T>) -> bool {
    forall|i: int| 0 <= i < heads.len() ==> no_later(order, head, #[trigger] heads[i])
}

/// The heads after the least one leaves and its run offers `next`.
pub open spec fn succeeded<T>(heads: Seq<T>, next: Option<T>) -> Multiset<T> {
    let others = heads.to_multiset().remove(heads[0]);
    match next {
        Some(follower) => others.insert(follower),
        None => others,
    }
}

/// What the run offers next does not stand before the head it follows.
pub open spec fn continues<T, K>(order: Order<T, K>, head: T, next: Option<T>) -> bool {
    match next {
        Some(follower) => no_later(order, head, follower),
        None => true,
    }
}

spec fn ordered_except<T, K>(order: Order<T, K>, heads: Seq<T>, start: int, hole: int) -> bool {
    forall|child: int| 0 < child < heads.len() && start <= parent(child) && parent(child) != hole
        ==> no_later(order, heads[parent(child)], #[trigger] heads[child])
}

spec fn bounded_at_hole<T, K>(order: Order<T, K>, heads: Seq<T>, start: int, hole: int) -> bool {
    hole == start || forall|child: int| 0 < child < heads.len() && parent(child) == hole
        ==> no_later(order, heads[parent(hole)], #[trigger] heads[child])
}

spec fn swapped<T>(heads: Seq<T>, left: int, right: int) -> Seq<T> {
    heads.update(left, heads[right]).update(right, heads[left])
}

proof fn swap_keeps_occurrences<T>(heads: Seq<T>, left: int, right: int)
    requires 0 <= left < right < heads.len(),
    ensures swapped(heads, left, right).to_multiset() =~= heads.to_multiset(),
{
    broadcast use vstd::multiset::group_multiset_properties;
    let moved = swapped(heads, left, right);
    let left_head = heads[left];
    let right_head = heads[right];
    let original_rest = heads.remove(right);
    let moved_rest = moved.remove(right);
    assert(moved_rest.remove(left) =~= original_rest.remove(left));
    heads.to_multiset_ensures();
    moved.to_multiset_ensures();
    original_rest.to_multiset_ensures();
    moved_rest.to_multiset_ensures();
    assert(original_rest.to_multiset() =~= heads.to_multiset().remove(right_head));
    assert(moved_rest.to_multiset() =~= moved.to_multiset().remove(left_head));
    assert(original_rest[left] == left_head && moved_rest[left] == right_head);
    assert(original_rest.remove(left).to_multiset() =~= original_rest.to_multiset().remove(left_head));
    assert(moved_rest.remove(left).to_multiset() =~= moved_rest.to_multiset().remove(right_head));
    assert(heads.contains(right_head));
    assert(moved.contains(moved[right]));
    assert(original_rest.contains(left_head));
    assert(moved_rest.contains(right_head));
    assert forall|head: T| #[trigger] moved.to_multiset().count(head) == heads.to_multiset().count(head) by {
        assert(original_rest.to_multiset().count(left_head) > 0);
        assert(moved_rest.to_multiset().count(right_head) > 0);
        assert(heads.to_multiset().count(right_head) > 0);
        assert(moved.to_multiset().count(left_head) > 0);
        assert(original_rest.remove(left).to_multiset().count(head) == moved_rest.remove(left).to_multiset().count(head));
    }
}

proof fn move_hole<T, K>(order: Order<T, K>, heads: Seq<T>, start: int, hole: int, child: int)
    requires
        0 <= start <= hole < child < heads.len(),
        parent(child) == hole,
        ordered_except(order, heads, start, hole),
        bounded_at_hole(order, heads, start, hole),
        no_later(order, heads[child], heads[hole]),
        forall|sibling: int| 0 < sibling < heads.len() && parent(sibling) == hole
            ==> no_later(order, heads[child], #[trigger] heads[sibling]),
    ensures
        ordered_except(order, swapped(heads, hole, child), start, child),
        bounded_at_hole(order, swapped(heads, hole, child), start, child),
{
    let moved = swapped(heads, hole, child);
    assert forall|i: int| 0 < i < moved.len() && start <= parent(i) && parent(i) != child
        implies no_later(order, moved[parent(i)], #[trigger] moved[i]) by {
        if i == hole {
            assert(no_later(order, heads[parent(hole)], heads[child]));
        } else if parent(i) == hole && i != child {
            assert(no_later(order, heads[child], heads[i]));
        } else if parent(i) != hole {
            assert(no_later(order, heads[parent(i)], heads[i]));
        }
    }
    assert forall|i: int| 0 < i < moved.len() && parent(i) == child
        implies no_later(order, moved[parent(child)], #[trigger] moved[i]) by {
        assert(no_later(order, heads[parent(i)], heads[i]));
    }
}

proof fn root_is_no_later<T, K>(order: Order<T, K>, heads: Seq<T>, index: int)
    requires lawful(order), ordered_from(order, heads, 0), 0 <= index < heads.len(),
    ensures no_later(order, heads[0], heads[index]),
    decreases index,
{
    if index == 0 {
        comparable(order, heads[0], heads[0]);
    } else {
        root_is_no_later(order, heads, parent(index));
        assert(no_later(order, heads[parent(index)], heads[index]));
        chained(order, heads[0], heads[parent(index)], heads[index]);
    }
}

/// The head at the root is a least one.
pub proof fn root_is_least<T, K>(order: Order<T, K>, heads: Seq<T>)
    requires lawful(order), ordered_from(order, heads, 0), heads.len() > 0,
    ensures least(order, heads[0], heads),
{
    assert forall|i: int| 0 <= i < heads.len() implies no_later(order, heads[0], #[trigger] heads[i]) by {
        root_is_no_later(order, heads, i);
    }
}

/// A bound on every head does not depend on where the heap keeps it.
pub proof fn least_survives<T, K>(order: Order<T, K>, head: T, from: Seq<T>, to: Seq<T>)
    requires least(order, head, from), from.to_multiset() =~= to.to_multiset(),
    ensures least(order, head, to),
{
    from.to_multiset_ensures();
    to.to_multiset_ensures();
    assert forall|i: int| 0 <= i < to.len() implies no_later(order, head, #[trigger] to[i]) by {
        assert(to.contains(to[i]));
        assert(to.to_multiset().count(to[i]) > 0);
        assert(from.to_multiset().count(to[i]) > 0);
        assert(from.contains(to[i]));
        let at = choose|at: int| 0 <= at < from.len() && from[at] == to[i];
        assert(no_later(order, head, from[at]));
    }
}

}

/// Lets the head at `start` sink to its place among those below it, which are arranged already. When a caller changes the
/// key of the least head in place, sinking from zero arranges the heads again.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(order): Ghost<Order<T, K>>
    requires
        start < old(heads)@.len(),
        forall|i: int| 0 <= i < old(heads)@.len() ==> #[trigger] call_requires(key_of, (old(heads)@[i],)),
        forall|left: K, right: K| #[trigger] call_requires(precedes, (left, right)),
    ensures
        final(heads)@.len() == old(heads)@.len(),
        final(heads)@.to_multiset() =~= old(heads)@.to_multiset(),
        matches_order(key_of, precedes, order) && all_valid(order, old(heads)@)
            && ordered_from(order, old(heads)@, start as int + 1) ==> {
            &&& all_valid(order, final(heads)@)
            &&& ordered_from(order, final(heads)@, start as int)
        },
        forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@)
            && ordered_from(o, old(heads)@, start as int + 1) ==> {
            &&& all_valid(o, final(heads)@)
            &&& ordered_from(o, final(heads)@, start as int)
        },
))]
pub fn sift<T: Copy, K: Copy, F: Fn(T) -> K + Copy, P: Fn(K, K) -> bool + Copy>(
    heads: &mut Vec<T>, start: usize, key_of: F, precedes: P,
) {
    let node = heads[start];
    let node_key = key_of(node);
    let mut index = start;
    let len = heads.len();
    // The saved node occupies the hole while earlier children move upward.
    #[cfg(verus_keep_ghost)]
    proof! { assert(heads@.update(index as int, node) =~= heads@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            len == heads@.len() == old(heads)@.len(),
            start <= index < len,
            forall|i: int| 0 <= i < len ==> #[trigger] call_requires(key_of, (heads@.update(index as int, node)[i],)),
            forall|left: K, right: K| #[trigger] call_requires(precedes, (left, right)),
            heads@.update(index as int, node).to_multiset() =~= old(heads)@.to_multiset(),
            forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@)
                && ordered_from(o, old(heads)@, start as int + 1) ==> {
                &&& node_key == (o.key)(node)
                &&& all_valid(o, heads@.update(index as int, node))
                &&& ordered_except(o, heads@.update(index as int, node), start as int, index as int)
                &&& bounded_at_hole(o, heads@.update(index as int, node), start as int, index as int)
            },
        decreases len - index,
    ))]
    while index < len / 2 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = heads@.update(index as int, node); }
        let left = 2 * index + 1;
        let mut child = left;
        let mut child_head = heads[left];
        #[cfg(verus_keep_ghost)]
        proof! { assert(child_head == before[left as int]); }
        let mut child_key = key_of(child_head);
        if left + 1 < len {
            let right_head = heads[left + 1];
            #[cfg(verus_keep_ghost)]
            proof! { assert(right_head == before[left as int + 1]); }
            let right_key = key_of(right_head);
            if precedes(right_key, child_key) {
                child = left + 1;
                child_head = right_head;
                child_key = right_key;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(parent(child as int) == index);
            assert(child_head == before[child as int]);
            assert forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@)
                && ordered_from(o, old(heads)@, start as int + 1) implies {
                &&& child_key == (o.key)(child_head)
                &&& forall|sibling: int| 0 < sibling < before.len() && parent(sibling) == index
                    ==> no_later(o, child_head, #[trigger] before[sibling])
            } by {
                comparable(o, before[left as int], before[left as int]);
                if left + 1 < len {
                    comparable(o, before[left as int + 1], before[left as int]);
                    comparable(o, before[left as int + 1], before[left as int + 1]);
                }
                assert forall|sibling: int| 0 < sibling < before.len() && parent(sibling) == index
                    implies no_later(o, child_head, #[trigger] before[sibling]) by {
                    assert(sibling == left || sibling == left + 1);
                }
            }
        }
        if !precedes(child_key, node_key) {
            heads[index] = node;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(heads@ =~= before);
                assert forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@)
                    && ordered_from(o, old(heads)@, start as int + 1) implies {
                    &&& all_valid(o, heads@)
                    &&& ordered_from(o, heads@, start as int)
                } by {
                    comparable(o, child_head, node);
                    assert forall|i: int| 0 < i < heads@.len() && start <= parent(i)
                        implies no_later(o, heads@[parent(i)], #[trigger] heads@[i]) by {
                        if parent(i) == index {
                            assert(no_later(o, child_head, before[i]));
                            chained(o, node, child_head, before[i]);
                        } else {
                            assert(no_later(o, before[parent(i)], before[i]));
                        }
                    }
                }
            }
            return;
        }
        heads[index] = child_head;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before[index as int] == node);
            assert(heads@.update(child as int, node) =~= swapped(before, index as int, child as int));
            swap_keeps_occurrences(before, index as int, child as int);
            assert forall|i: int| 0 <= i < len
                implies #[trigger] call_requires(key_of, (heads@.update(child as int, node)[i],)) by {
                let origin = if i == index { child as int } else if i == child { index as int } else { i };
                assert(heads@.update(child as int, node)[i] == before[origin]);
            }
            assert forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@)
                && ordered_from(o, old(heads)@, start as int + 1) implies {
                &&& node_key == (o.key)(node)
                &&& all_valid(o, heads@.update(child as int, node))
                &&& ordered_except(o, heads@.update(child as int, node), start as int, child as int)
                &&& bounded_at_hole(o, heads@.update(child as int, node), start as int, child as int)
            } by {
                comparable(o, child_head, node);
                move_hole(o, before, start as int, index as int, child as int);
                assert forall|i: int| 0 <= i < heads@.len()
                    implies (o.valid)(#[trigger] heads@.update(child as int, node)[i]) by {
                    let origin = if i == index { child as int } else if i == child { index as int } else { i };
                    assert((o.valid)(before[origin]));
                }
            }
        }
        index = child;
    }
    heads[index] = node;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@)
            && ordered_from(o, old(heads)@, start as int + 1) implies {
            &&& all_valid(o, heads@)
            &&& ordered_from(o, heads@, start as int)
        } by {
            assert forall|i: int| 0 < i < len && start <= parent(i)
                implies no_later(o, heads@[parent(i)], #[trigger] heads@[i]) by {
                assert(parent(i) < len / 2);
            }
        }
    }
}

/// Arranges the first head of every run. Any arrival order gives the same selections, up to heads of equal rank.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(order): Ghost<Order<T, K>>
    requires
        forall|i: int| 0 <= i < old(heads)@.len() ==> #[trigger] call_requires(key_of, (old(heads)@[i],)),
        forall|left: K, right: K| #[trigger] call_requires(precedes, (left, right)),
    ensures
        final(heads)@.len() == old(heads)@.len(),
        final(heads)@.to_multiset() =~= old(heads)@.to_multiset(),
        matches_order(key_of, precedes, order) && all_valid(order, old(heads)@) ==> {
            &&& all_valid(order, final(heads)@)
            &&& ordered_from(order, final(heads)@, 0)
        },
        forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@) ==> {
            &&& all_valid(o, final(heads)@)
            &&& ordered_from(o, final(heads)@, 0)
        },
))]
pub fn arrange<T: Copy, K: Copy, F: Fn(T) -> K + Copy, P: Fn(K, K) -> bool + Copy>(
    heads: &mut Vec<T>, key_of: F, precedes: P,
) {
    let mut start = heads.len() / 2;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 < i < heads@.len() implies parent(i) < start by {};
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= heads@.len(),
            heads@.len() == old(heads)@.len(),
            heads@.to_multiset() =~= old(heads)@.to_multiset(),
            forall|i: int| 0 <= i < heads@.len() ==> #[trigger] call_requires(key_of, (heads@[i],)),
            forall|left: K, right: K| #[trigger] call_requires(precedes, (left, right)),
            forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@) ==> {
                &&& all_valid(o, heads@)
                &&& ordered_from(o, heads@, start as int)
            },
        decreases start,
    ))]
    while start > 0 {
        start -= 1;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = heads@; }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(order) }
        sift(heads, start, key_of, precedes);
        #[cfg(verus_keep_ghost)]
        proof! {
            before.to_multiset_ensures();
            heads@.to_multiset_ensures();
            assert forall|i: int| 0 <= i < heads@.len() implies #[trigger] call_requires(key_of, (heads@[i],)) by {
                assert(heads@.contains(heads@[i]));
                assert(before.to_multiset().count(heads@[i]) > 0);
                assert(before.contains(heads@[i]));
                let j = choose|j: int| 0 <= j < before.len() && before[j] == heads@[i];
                assert(call_requires(key_of, (before[j],)));
            }
        }
    }
}

/// Takes the least head and puts the next head of its run in its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(order): Ghost<Order<T, K>>
    requires
        old(heads)@.len() > 0,
        forall|i: int| 0 <= i < old(heads)@.len() ==> #[trigger] call_requires(key_of, (old(heads)@[i],)),
        next matches Some(follower) ==> call_requires(key_of, (follower,)),
        forall|left: K, right: K| #[trigger] call_requires(precedes, (left, right)),
    ensures
        out == old(heads)@[0],
        final(heads)@.to_multiset() =~= succeeded(old(heads)@, next),
        matches_order(key_of, precedes, order) && all_valid(order, old(heads)@)
            && (next matches Some(follower) ==> (order.valid)(follower))
            && ordered_from(order, old(heads)@, 0) ==> {
            &&& least(order, out, old(heads)@)
            &&& all_valid(order, final(heads)@)
            &&& ordered_from(order, final(heads)@, 0)
            &&& continues(order, out, next) ==> least(order, out, final(heads)@)
        },
        forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, old(heads)@)
            && (next matches Some(follower) ==> (o.valid)(follower))
            && ordered_from(o, old(heads)@, 0) ==> {
            &&& least(o, out, old(heads)@)
            &&& all_valid(o, final(heads)@)
            &&& ordered_from(o, final(heads)@, 0)
            &&& continues(o, out, next) ==> least(o, out, final(heads)@)
        },
))]
pub fn replace_least<T: Copy, K: Copy, F: Fn(T) -> K + Copy, P: Fn(K, K) -> bool + Copy>(
    heads: &mut Vec<T>, next: Option<T>, key_of: F, precedes: P,
) -> T {
    let head = heads[0];
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = heads@; }
    match next {
        Some(follower) => {
            heads[0] = follower;
            #[cfg(verus_keep_ghost)]
            proof! {
                broadcast use vstd::multiset::group_multiset_properties;
                assert(heads@.remove(0) =~= original.remove(0));
                original.to_multiset_ensures();
                heads@.to_multiset_ensures();
                assert(original.contains(head));
                assert(heads@.contains(heads@[0]));
                assert(heads@.to_multiset().count(follower) > 0);
                assert forall|h: T| #[trigger] heads@.to_multiset().count(h)
                    == original.to_multiset().remove(head).insert(follower).count(h) by {
                    assert(heads@.to_multiset().remove(follower).count(h) == original.remove(0).to_multiset().count(h));
                }
            }
        }
        None => {
            let last = heads.pop().unwrap();
            if !heads.is_empty() {
                heads[0] = last;
                #[cfg(verus_keep_ghost)]
                proof! {
                    let last_index = original.len() - 1;
                    let moved = swapped(original, 0, last_index);
                    assert(heads@ =~= moved.remove(last_index));
                    swap_keeps_occurrences(original, 0, last_index);
                    moved.to_multiset_ensures();
                    assert(heads@.to_multiset() =~= original.to_multiset().remove(head));
                }
            } else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(heads@ =~= original.remove(0));
                    original.to_multiset_ensures();
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost placed = heads@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(placed.to_multiset() =~= succeeded(original, next));
        assert forall|i: int| 0 <= i < placed.len() implies #[trigger] call_requires(key_of, (placed[i],)) by {
            if i != 0 {
                assert(placed[i] == original[i]);
            } else if next is None {
                assert(placed[0] == original[original.len() - 1]);
            }
        }
        assert forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, original)
            && (next matches Some(follower) ==> (o.valid)(follower))
            && ordered_from(o, original, 0) implies {
            &&& least(o, head, original)
            &&& all_valid(o, placed)
            &&& ordered_from(o, placed, 1)
            &&& continues(o, head, next) ==> least(o, head, placed)
        } by {
            root_is_least(o, original);
            assert forall|i: int| 0 <= i < placed.len() implies (o.valid)(#[trigger] placed[i]) by {
                if i != 0 {
                    assert(placed[i] == original[i]);
                } else if next is None {
                    assert(placed[0] == original[original.len() - 1]);
                }
            }
            if continues(o, head, next) {
                assert forall|i: int| 0 <= i < placed.len() implies no_later(o, head, #[trigger] placed[i]) by {
                    if i != 0 {
                        assert(placed[i] == original[i]);
                    } else if next is None {
                        assert(placed[0] == original[original.len() - 1]);
                    }
                }
            }
            assert forall|i: int| 0 < i < placed.len() && 1 <= parent(i)
                implies no_later(o, placed[parent(i)], #[trigger] placed[i]) by {
                assert(placed[i] == original[i]);
                assert(placed[parent(i)] == original[parent(i)]);
            }
        }
    }
    if !heads.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(order) }
        sift(heads, 0, key_of, precedes);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|o: Order<T, K>| #[trigger] matches_order(key_of, precedes, o) && all_valid(o, original)
                && (next matches Some(follower) ==> (o.valid)(follower))
                && ordered_from(o, original, 0) && continues(o, head, next)
                implies least(o, head, heads@) by {
                least_survives(o, head, placed, heads@);
            }
        }
    }
    head
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Merges ordered runs. A head is a run and a place in it, and an equal key falls to the lower run.
    fn merged(runs: &[Vec<u8>]) -> Vec<(u8, usize)> {
        let key = |(run, at): (usize, usize)| (runs[run][at], run);
        let before = |left: (u8, usize), right: (u8, usize)| left < right;
        let mut heads: Vec<_> = (0..runs.len()).filter(|run| !runs[*run].is_empty()).map(|run| (run, 0)).collect();
        arrange(&mut heads, key, before);
        let mut out = Vec::new();
        while let Some(&(run, at)) = heads.first() {
            let next = (at + 1 < runs[run].len()).then_some((run, at + 1));
            out.push(key(replace_least(&mut heads, next, key, before)));
        }
        out
    }

    #[test]
    fn a_merge_of_ordered_runs_is_their_sorted_union_in_any_arrival_order() {
        let mut runs = vec![vec![1, 4, 4, 9], vec![], vec![4], vec![0, 2, 9, 9, 9], vec![3, 4], vec![255]];
        for _ in 0..runs.len() {
            runs.rotate_left(1);
            let mut expected: Vec<_> =
                runs.iter().enumerate().flat_map(|(run, keys)| keys.iter().map(move |key| (*key, run))).collect();
            expected.sort();
            assert_eq!(merged(&runs), expected);
        }
        assert!(merged(&[]).is_empty());
    }

    #[test]
    fn a_least_run_that_moves_on_in_place_sinks_to_its_turn() {
        let runs = [vec![1, 4, 4, 9], vec![4, 10], vec![0, 2, 9, 9, 11], vec![3, 4, 12]];
        let mut at = [0; 4];
        let mut heads: Vec<usize> = (0..4).collect();
        let before = |left: (u8, usize), right: (u8, usize)| left < right;
        arrange(&mut heads, |run| (runs[run][at[run]], run), before);
        let mut out = Vec::new();
        loop {
            let run = heads[0];
            out.push((runs[run][at[run]], run));
            at[run] += 1;
            if at[run] == runs[run].len() { break; }
            sift(&mut heads, 0, |run| (runs[run][at[run]], run), before);
        }
        assert_eq!(out, [(0, 2), (1, 0), (2, 2), (3, 3), (4, 0), (4, 0), (4, 1), (4, 3), (9, 0)]);
    }
}
