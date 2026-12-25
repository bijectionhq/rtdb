//! The pairs of nodes that wait in the search for the nearest pair, the one with the least bound first.
//!
//! The search ends where the first pair is no nearer than what was found, so each other pair has to be no nearer either: a
//! wrong order would be a wrong answer. The pairs stand in a binary heap. `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use crate::float::at_most;

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, in_order, number, one_is_at_most};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A pair that waits: a lower bound of its distance, the left node and the right one.
pub(crate) type Waiting = (f64, usize, usize);

/// Each pair stands before the two at twice its place, so the first one has the least bound.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Frontier {
    heap: Vec<Waiting>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ahead(x: Waiting, y: Waiting) -> bool { x.0.ieee_le(y.0) }

pub open spec fn numbered(heap: Seq<Waiting>) -> bool { forall|i: int| 0 <= i < heap.len() ==> number((#[trigger] heap[i]).0) }

spec fn above(i: int) -> int { (i - 1) / 2 }

/// Each pair but that at `hole` stands behind the one above it.
spec fn behind_but_one(heap: Seq<Waiting>, hole: int) -> bool {
    forall|i: int| 0 < i < heap.len() && i != hole ==> ahead(heap[above(i)], #[trigger] heap[i])
}

/// Each pair but those below `hole` stands behind the one above it.
spec fn behind_but_below(heap: Seq<Waiting>, hole: int) -> bool {
    forall|i: int| 0 < i < heap.len() && above(i) != hole ==> ahead(heap[above(i)], #[trigger] heap[i])
}

/// The pairs below `hole` stand behind the one above it.
spec fn bridged(heap: Seq<Waiting>, hole: int) -> bool {
    forall|i: int| 0 < hole && 0 < i < heap.len() && above(i) == hole ==> ahead(heap[above(hole)], #[trigger] heap[i])
}

spec fn exchanged(heap: Seq<Waiting>, i: int, k: int) -> Seq<Waiting> { heap.update(i, heap[k]).update(k, heap[i]) }

/// Two pairs that change places leave the same pairs.
proof fn exchange_keeps_all(heap: Seq<Waiting>, i: int, k: int)
    requires 0 <= i < heap.len(), 0 <= k < heap.len(), i != k,
    ensures
        exchanged(heap, i, k).len() == heap.len(), numbered(heap) ==> numbered(exchanged(heap, i, k)),
        forall|x: Waiting| #[trigger] exchanged(heap, i, k).contains(x) == heap.contains(x),
{
    let after = exchanged(heap, i, k);
    assert forall|x: Waiting| #[trigger] after.contains(x) == heap.contains(x) by {
        if after.contains(x) {
            let j = choose|j: int| 0 <= j < after.len() && after[j] == x;
            assert(heap[if j == i { k } else if j == k { i } else { j }] == x);
        }
        if heap.contains(x) {
            let j = choose|j: int| 0 <= j < heap.len() && heap[j] == x;
            assert(after[if j == i { k } else if j == k { i } else { j }] == x);
        }
    }
}

/// The first pair is ahead of each.
proof fn the_first_is_least(heap: Seq<Waiting>, i: int)
    requires numbered(heap), behind_but_one(heap, 0), 0 <= i < heap.len(),
    ensures ahead(heap[0], heap[i]),
    decreases i,
{
    assert(number(heap[i].0));
    if i > 0 {
        the_first_is_least(heap, above(i));
        in_order(heap[0].0, heap[above(i)].0, heap[i].0);
    }
}

impl Frontier {
    pub closed spec fn waits(self) -> Seq<Waiting> { self.heap@ }

    pub closed spec fn sound(self) -> bool { numbered(self.heap@) && behind_but_one(self.heap@, 0) }
}

}

/// Whether `x` is taken before `y`: the one with the lower bound, and of two with one bound the one with the lower nodes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures number(x.0) && number(y.0) ==> if out { ahead(x, y) } else { ahead(y, x) },
))]
fn comes_first(x: Waiting, y: Waiting) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { if number(x.0) && number(y.0) { one_is_at_most(x.0, y.0); } }
    if !at_most(y.0, x.0) {
        return true;
    }
    at_most(x.0, y.0) && (x.1 < y.1 || x.1 == y.1 && x.2 < y.2)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Frontier {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), forall|x: Waiting| !(#[trigger] out.waits().contains(x))))]
    pub(crate) fn new() -> Self { Frontier { heap: Vec::new() } }

    /// Lets a pair wait. Its bound is a number.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires ieee(), old(self).sound(), number(pair.0),
        ensures
            final(self).sound(),
            forall|x: Waiting| #[trigger] final(self).waits().contains(x) <==> old(self).waits().contains(x) || x == pair,
    ))]
    pub(crate) fn add(&mut self, pair: Waiting) {
        let mut at = self.heap.len();
        self.heap.push(pair);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (before, after) = (old(self).heap@, self.heap@);
            assert forall|x: Waiting| #[trigger] after.contains(x) <==> before.contains(x) || x == pair by {
                if before.contains(x) {
                    let k = choose|k: int| 0 <= k < before.len() && before[k] == x;
                    assert(after[k] == x);
                }
                if after.contains(x) {
                    let k = choose|k: int| 0 <= k < after.len() && after[k] == x;
                    if k < before.len() { assert(before[k] == x); }
                }
                assert(after[before.len() as int] == pair);
            }
            assert forall|i: int| 0 < i < after.len() && i != at implies ahead(after[above(i)], #[trigger] after[i]) by {
                assert(ahead(before[above(i)], before[i]));
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(), at < self.heap@.len(), numbered(self.heap@), behind_but_one(self.heap@, at as int), bridged(self.heap@, at as int),
                forall|x: Waiting| #[trigger] self.heap@.contains(x) <==> old(self).heap@.contains(x) || x == pair,
            ensures numbered(self.heap@), behind_but_one(self.heap@, 0),
                forall|x: Waiting| #[trigger] self.heap@.contains(x) <==> old(self).heap@.contains(x) || x == pair,
            decreases at,
        ))]
        while at > 0 {
            let parent = (at - 1) / 2;
            let (lower, upper) = (self.heap[at], self.heap[parent]);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost was = self.heap@; }
            #[cfg(verus_keep_ghost)]
            proof! { assert(number(was[at as int].0) && number(was[parent as int].0)); }
            if !comes_first(lower, upper) {
                break;
            }
            self.heap[at] = upper;
            self.heap[parent] = lower;
            #[cfg(verus_keep_ghost)]
            proof! {
                let now = self.heap@;
                assert(now =~= exchanged(was, at as int, parent as int));
                exchange_keeps_all(was, at as int, parent as int);
                assert forall|i: int| 0 < i < now.len() && i != parent implies ahead(now[above(i)], #[trigger] now[i]) by {
                    if i != at {
                        assert(ahead(was[above(i)], was[i]));
                        if above(i) == parent { in_order(lower.0, upper.0, was[i].0); }
                    }
                }
                assert forall|i: int| 0 < parent && 0 < i < now.len() && above(i) == parent
                    implies ahead(now[above(parent as int)], #[trigger] now[i]) by {
                    assert(ahead(was[above(parent as int)], was[parent as int]));
                    if i != at {
                        assert(ahead(was[above(i)], was[i]));
                        in_order(was[above(parent as int)].0, upper.0, was[i].0);
                    }
                }
            }
            at = parent;
        }
    }

    /// Takes the first pair. None that still waits has a lower bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(), old(self).sound(),
        ensures
            final(self).sound(),
            out is None ==> forall|x: Waiting| !(#[trigger] old(self).waits().contains(x)),
            out matches Some(first) ==> {
                &&& old(self).waits().contains(first)
                &&& forall|x: Waiting| #[trigger] old(self).waits().contains(x) ==> x == first || final(self).waits().contains(x)
                &&& forall|x: Waiting| #[trigger] final(self).waits().contains(x) ==> old(self).waits().contains(x) && ahead(first, x)
            },
    ))]
    pub(crate) fn take(&mut self) -> Option<Waiting> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = self.heap@; }
        let last = self.heap.pop()?;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all[all.len() - 1] == last);
            assert forall|x: Waiting| #[trigger] all.contains(x) implies ahead(all[0], x) by {
                let k = choose|k: int| 0 <= k < all.len() && all[k] == x;
                the_first_is_least(all, k);
            }
        }
        let n = self.heap.len();
        if n == 0 {
            return Some(last);
        }
        let first = self.heap[0];
        self.heap[0] = last;
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = self.heap@;
            assert(first == all[0]);
            assert forall|x: Waiting| #[trigger] all.contains(x) implies x == first || now.contains(x) by {
                let k = choose|k: int| 0 <= k < all.len() && all[k] == x;
                if k == all.len() - 1 { assert(now[0] == x); } else if k > 0 { assert(now[k] == x); }
            }
            assert forall|x: Waiting| #[trigger] now.contains(x) implies all.contains(x) by {
                let k = choose|k: int| 0 <= k < now.len() && now[k] == x;
                assert(all[if k == 0 { all.len() - 1 } else { k }] == x);
            }
            assert forall|i: int| 0 < i < now.len() && above(i) != 0 implies ahead(now[above(i)], #[trigger] now[i]) by {
                assert(ahead(all[above(i)], all[i]));
            }
        }
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(), at < n, n == self.heap@.len(), numbered(self.heap@),
                behind_but_below(self.heap@, at as int), bridged(self.heap@, at as int),
                forall|x: Waiting| #[trigger] all.contains(x) ==> x == first || self.heap@.contains(x),
                forall|x: Waiting| #[trigger] self.heap@.contains(x) ==> all.contains(x),
            ensures
                numbered(self.heap@), behind_but_one(self.heap@, 0),
                forall|x: Waiting| #[trigger] all.contains(x) ==> x == first || self.heap@.contains(x),
                forall|x: Waiting| #[trigger] self.heap@.contains(x) ==> all.contains(x),
            decreases n - at,
        ))]
        while at < n / 2 {
            let left = 2 * at + 1;
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost was = self.heap@; }
            #[cfg(verus_keep_ghost)]
            proof! { assert(number(was[at as int].0) && number(was[left as int].0)); }
            let mut child = left;
            if left + 1 < n {
                #[cfg(verus_keep_ghost)]
                proof! { assert(number(was[left + 1].0)); }
                if comes_first(self.heap[left + 1], self.heap[left]) { child = left + 1; }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(above(child as int) == at);
                assert forall|i: int| 0 < i < n && above(i) == at implies ahead(was[child as int], #[trigger] was[i]) by {
                    assert(i == left || i == left + 1);
                    assert(number(was[i].0));
                }
            }
            let (lower, upper) = (self.heap[child], self.heap[at]);
            if !comes_first(lower, upper) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int| 0 < i < n && i != 0 implies ahead(was[above(i)], #[trigger] was[i]) by {
                        if above(i) == at { in_order(upper.0, lower.0, was[i].0); }
                    }
                }
                break;
            }
            self.heap[at] = lower;
            self.heap[child] = upper;
            #[cfg(verus_keep_ghost)]
            proof! {
                let now = self.heap@;
                assert(now =~= exchanged(was, at as int, child as int));
                exchange_keeps_all(was, at as int, child as int);
                assert forall|i: int| 0 < i < now.len() && above(i) != child implies ahead(now[above(i)], #[trigger] now[i]) by {
                    if i == at {
                        assert(ahead(was[above(at as int)], was[child as int]));
                    } else if above(i) == at {
                        assert(ahead(was[child as int], was[i]));
                    } else {
                        assert(ahead(was[above(i)], was[i]));
                    }
                }
                assert forall|i: int| 0 < child && 0 < i < now.len() && above(i) == child
                    implies ahead(now[above(child as int)], #[trigger] now[i]) by {
                    assert(ahead(was[above(i)], was[i]));
                }
            }
            at = child;
        }
        Some(first)
    }
}
