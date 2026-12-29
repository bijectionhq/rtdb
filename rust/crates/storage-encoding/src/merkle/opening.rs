//! Which leaves a range proof shows to lie in a tree.
//!
//! The node hash is an argument, and nothing is assumed of it. Hence the claim: either the run is the leaves of the committed
//! tree at its place, or a node of that very tree has a second pair of children with the same hash ([`forged`]).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use super::{Hash, shape::split};
#[cfg(verus_keep_ghost)]
use super::shape::power;

#[path = "opening_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opening_step;

/// The most leaves a tree may hold, so a size and every index fit the encodings that carry them.
pub const MAX_LEAVES: u64 = 1 << 48;

/// The proof producer and the reader visit exactly the same sides of the run.
pub(super) enum Subtree {
    Left,
    Right,
    Leaf,
    Children,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo < hi,
    ensures
        out is Left <==> hi <= first,
        out is Right <==> first < hi && end <= lo,
        out is Leaf <==> first < hi && lo < end && hi == lo + 1,
        out is Children <==> first < hi && lo < end && hi > lo + 1,
))]
pub(super) fn subtree(lo: u64, hi: u64, first: u64, end: u64) -> Subtree {
    if opening_step::is_before(hi, first) {
        Subtree::Left
    } else if lo >= end {
        Subtree::Right
    } else if opening_step::is_leaf(lo, hi) {
        Subtree::Leaf
    } else {
        Subtree::Children
    }
}

/// How many hashes of a proof the walk has taken.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
struct Taken {
    left: usize,
    right: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `at` is the largest power of two below `n`.
spec fn parts(n: int, at: int) -> bool {
    exists|k: u64| k < 64 && at == #[trigger] power(k) && at < n <= 2 * at
}

/// Where a tree of `n` leaves is parted.
spec fn cut(n: int) -> int { choose|at: int| parts(n, at) }

/// `root` is a hash of the tree of `leaves` under `node`.
#[verifier::opaque]
pub(super) closed spec fn rooted<N: Fn(Hash, Hash) -> Hash>(node: N, leaves: Seq<Hash>, root: Hash) -> bool
    decreases leaves.len(),
{
    let at = cut(leaves.len() as int);
    if leaves.len() == 1 {
        root == leaves[0]
    } else if 0 < at < leaves.len() {
        exists|l: Hash, r: Hash| #[trigger] node.ensures((l, r), root)
            && rooted(node, leaves.subrange(0, at), l)
            && rooted(node, leaves.subrange(at, leaves.len() as int), r)
    } else {
        false
    }
}

/// A node of the tree of `leaves` has the hash of another pair of children too.
#[verifier::opaque]
pub(super) closed spec fn forged<N: Fn(Hash, Hash) -> Hash>(node: N, leaves: Seq<Hash>) -> bool
    decreases leaves.len(),
{
    let at = cut(leaves.len() as int);
    if 0 < at < leaves.len() {
        let left = leaves.subrange(0, at);
        let right = leaves.subrange(at, leaves.len() as int);
        ||| exists|l: Hash, r: Hash, other_l: Hash, other_r: Hash, root: Hash|
            #[trigger] node.ensures((l, r), root) && #[trigger] node.ensures((other_l, other_r), root)
                && rooted(node, left, l) && rooted(node, right, r) && !(l == other_l && r == other_r)
        ||| forged(node, left)
        ||| forged(node, right)
    } else {
        false
    }
}

/// The part of `run` that lies in the subtree of `leaves`, whose first leaf has index `lo`, is those leaves. `run` begins at `first`.
spec fn agrees(leaves: Seq<Hash>, lo: int, run: Seq<Hash>, first: int) -> bool {
    forall|at: int| lo <= at < lo + leaves.len() && first <= at < first + run.len() ==> #[trigger] run[at - first] == leaves[at - lo]
}

proof fn cut_is(n: int, at: int)
    requires parts(n, at),
    ensures cut(n) == at,
{
    let other = cut(n);
    assert(parts(n, other));
    let j = choose|k: u64| k < 64 && at == #[trigger] power(k) && at < n <= 2 * at;
    let k = choose|k: u64| k < 64 && other == #[trigger] power(k) && other < n <= 2 * other;
    if j < k { doubles(j, k); }
    if k < j { doubles(k, j); }
}

proof fn doubles(j: u64, k: u64)
    requires j < k < 64,
    ensures 2 * power(j) <= power(k),
{
    assert((1u64 << j) <= (1u64 << k) / 2) by (bit_vector) requires j < k, k < 64;
}

/// What the two subtrees show, their node shows.
proof fn joins<N: Fn(Hash, Hash) -> Hash>(node: N, leaves: Seq<Hash>, lo: int, at: int, run: Seq<Hash>, first: int, l: Hash, r: Hash, root: Hash)
    requires
        parts(leaves.len() as int, at), 0 < at, node.ensures((l, r), root), rooted(node, leaves, root), !forged(node, leaves),
        rooted(node, leaves.subrange(0, at), l) && !forged(node, leaves.subrange(0, at))
            ==> agrees(leaves.subrange(0, at), lo, run, first),
        rooted(node, leaves.subrange(at, leaves.len() as int), r) && !forged(node, leaves.subrange(at, leaves.len() as int))
            ==> agrees(leaves.subrange(at, leaves.len() as int), lo + at, run, first),
    ensures agrees(leaves, lo, run, first),
{
    cut_is(leaves.len() as int, at);
    let left = leaves.subrange(0, at);
    let right = leaves.subrange(at, leaves.len() as int);
    reveal(rooted);
    let (own_l, own_r) = choose|own_l: Hash, own_r: Hash| #[trigger] node.ensures((own_l, own_r), root)
        && rooted(node, left, own_l) && rooted(node, right, own_r);
    reveal(forged);
    assert(!forged(node, left) && !forged(node, right));
    assert(own_l == l && own_r == r);
    assert forall|i: int| lo <= i < lo + leaves.len() && first <= i < first + run.len()
        implies #[trigger] run[i - first] == leaves[i - lo] by {
        if i < lo + at { assert(left[i - lo] == leaves[i - lo]); } else { assert(right[i - (lo + at)] == leaves[i - lo]); }
    }
}

}

/// Whether the hashes of `run`, whose first leaf has index `first`, lie there in the tree of `size` leaves under `root`. `left`
/// and `right` are the roots of the subtrees before and after the run, and each must be used.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|l: Hash, r: Hash| #[trigger] (*node).requires((l, r)),
    ensures
        out ==> run@.len() > 0 && first + run@.len() <= size,
        out ==> forall|leaves: Seq<Hash>| leaves.len() == size && #[trigger] rooted(*node, leaves, *root) && !forged(*node, leaves)
            ==> run@ =~= leaves.subrange(first as int, first + run@.len()),
))]
pub(super) fn opens<N: Fn(Hash, Hash) -> Hash>(
    first: u64, left: &[Hash], right: &[Hash], run: &[Hash], size: u64, root: &Hash, node: &N,
) -> bool {
    if size > MAX_LEAVES || first >= size { return false; }
    let n = run.len();
    if n == 0 || n as u64 > size - first { return false; }
    let mut taken = Taken { left: 0, right: 0 };
    let Some(computed) = rebuild(0, size, first, run, left, right, &mut taken, node) else { return false };
    let same = computed == *root;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same {
            assert(computed =~= *root);
            assert forall|leaves: Seq<Hash>| leaves.len() == size && #[trigger] rooted(*node, leaves, *root) && !forged(*node, leaves)
                implies run@ =~= leaves.subrange(first as int, first + run@.len()) by {
                assert(agrees(leaves, 0, run@, first as int));
                assert forall|i: int| 0 <= i < run@.len() implies run@[i] == leaves[first + i] by {
                    assert(run@[(first + i) - first] == leaves[(first + i) - 0]);
                }
            }
        }
    }
    same && taken.left == left.len() && taken.right == right.len()
}

/// The hash of the subtree of the leaves `[lo, hi)`: from the proof where the run does not touch it, from the run elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        lo < hi, first + run@.len() <= u64::MAX, old(taken).left <= left@.len(), old(taken).right <= right@.len(),
        forall|l: Hash, r: Hash| #[trigger] (*node).requires((l, r)),
    ensures
        final(taken).left <= left@.len(), final(taken).right <= right@.len(),
        out matches Some(hash) ==> forall|leaves: Seq<Hash>| leaves.len() == hi - lo && #[trigger] rooted(*node, leaves, hash)
            && !forged(*node, leaves) ==> agrees(leaves, lo as int, run@, first as int),
    decreases hi - lo,
))]
#[allow(clippy::too_many_arguments, reason = "The walk of one proof over one run.")]
fn rebuild<N: Fn(Hash, Hash) -> Hash>(
    lo: u64, hi: u64, first: u64, run: &[Hash], left: &[Hash], right: &[Hash], taken: &mut Taken, node: &N,
) -> Option<Hash> {
    let at = match subtree(lo, hi, first, first + run.len() as u64) {
        Subtree::Left => {
            let at = match opening_step::next_unused(taken.left, left.len()) { Some(at) => at, None => return None };
            taken.left = at + 1;
            return Some(left[at]);
        }
        Subtree::Right => {
            let at = match opening_step::next_unused(taken.right, right.len()) { Some(at) => at, None => return None };
            taken.right = at + 1;
            return Some(right[at]);
        }
        Subtree::Leaf => {
            #[cfg(verus_keep_ghost)]
            proof! { reveal(rooted); }
            return Some(run[(lo - first) as usize]);
        }
        Subtree::Children => split(hi - lo),
    };
    let l = match rebuild(lo, lo + at, first, run, left, right, taken, node) { Some(hash) => hash, None => return None };
    let r = match rebuild(lo + at, hi, first, run, left, right, taken, node) { Some(hash) => hash, None => return None };
    let hash = (*node)(l, r);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(parts((hi - lo) as int, at as int));
        assert forall|leaves: Seq<Hash>| leaves.len() == hi - lo && #[trigger] rooted(*node, leaves, hash) && !forged(*node, leaves)
            implies agrees(leaves, lo as int, run@, first as int) by {
            joins(*node, leaves, lo as int, at as int, run@, first as int, l, r, hash);
        }
    }
    Some(hash)
}
