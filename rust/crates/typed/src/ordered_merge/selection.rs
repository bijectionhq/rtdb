#![allow(unexpected_cfgs)]

//! The least-head selection of an ordered page: one comparator and one step over the heads of its ranges.

use std::cmp::Ordering;

use rtdb_value::lex;

#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

/// One range's next entry: its suffix, its place and the number of the range.
pub(crate) type Head<'a> = (&'a [u8], &'a [u8], usize);

#[cfg(verus_keep_ghost)]
verus! {

/// The suffix an entry adds to its range's fixed prefix, and the place of that range.
pub type Position = (Seq<u8>, Seq<u8>);
pub type Rank = (Position, int);

pub open spec fn position_before(reverse: bool, a: Position, b: Position) -> bool {
    (if reverse { lex::before(b.0, a.0) } else { lex::before(a.0, b.0) })
        || (a.0 == b.0 && lex::before(a.1, b.1))
}

pub open spec fn rank_before(reverse: bool, a: Rank, b: Rank) -> bool {
    position_before(reverse, a.0, b.0) || (a.0 == b.0 && a.1 < b.1)
}

pub open spec fn rank_no_later(reverse: bool, a: Rank, b: Rank) -> bool { !rank_before(reverse, b, a) }

pub open spec fn rank(head: Head<'_>) -> Rank { ((head.0@, head.1@), head.2 as int) }

pub open spec fn no_later(reverse: bool, a: Head<'_>, b: Head<'_>) -> bool {
    rank_no_later(reverse, rank(a), rank(b))
}

pub proof fn position_order(reverse: bool, a: Position, b: Position)
    ensures
        position_before(reverse, a, b) == (a != b && !position_before(reverse, b, a)),
        position_before(reverse, b, a) == (a != b && !position_before(reverse, a, b)),
{
    lex::order(a.0, b.0);
    lex::order(a.1, b.1);
    if a.0 == b.0 && a.1 == b.1 { assert(a == b); }
}

pub proof fn position_transitive(reverse: bool, a: Position, b: Position, c: Position)
    requires position_before(reverse, a, b), position_before(reverse, b, c),
    ensures position_before(reverse, a, c),
{
    if a.0 == b.0 && b.0 == c.0 {
        lex::order(a.0, a.0);
        lex::transitive(a.1, b.1, c.1);
    } else if a.0 != b.0 && b.0 != c.0 {
        if reverse { lex::transitive(c.0, b.0, a.0); } else { lex::transitive(a.0, b.0, c.0); }
    }
}

/// Neither rank follows the other only when they are the same rank, so no tie is left to the heap.
pub proof fn rank_order(reverse: bool, a: Rank, b: Rank)
    ensures
        rank_no_later(reverse, a, b) == (rank_before(reverse, a, b) || a == b),
        rank_no_later(reverse, a, b) || rank_no_later(reverse, b, a),
        rank_no_later(reverse, a, b) && rank_no_later(reverse, b, a) ==> a == b,
{
    position_order(reverse, a.0, b.0);
    if a.0 == b.0 && a.1 == b.1 { assert(a == b); }
}

pub proof fn rank_transitive(reverse: bool, a: Rank, b: Rank, c: Rank)
    requires rank_no_later(reverse, a, b), rank_no_later(reverse, b, c),
    ensures rank_no_later(reverse, a, c),
{
    rank_order(reverse, a, b);
    rank_order(reverse, b, c);
    rank_order(reverse, a, c);
    if a != b && b != c && a.0 != b.0 && b.0 != c.0 {
        assert(position_before(reverse, a.0, b.0) && position_before(reverse, b.0, c.0));
        position_transitive(reverse, a.0, b.0, c.0);
    }
}

pub open spec fn parent(child: int) -> int { (child - 1) / 2 }

pub open spec fn ordered_from(reverse: bool, heads: Seq<Head<'_>>, start: int) -> bool {
    forall|child: int| 0 < child < heads.len() && start <= parent(child)
        ==> no_later(reverse, heads[parent(child)], #[trigger] heads[child])
}

pub open spec fn least(reverse: bool, head: Head<'_>, heads: Seq<Head<'_>>) -> bool {
    forall|i: int| 0 <= i < heads.len() ==> no_later(reverse, head, #[trigger] heads[i])
}

spec fn ordered_except(reverse: bool, heads: Seq<Head<'_>>, start: int, hole: int) -> bool {
    forall|child: int| 0 < child < heads.len() && start <= parent(child) && parent(child) != hole
        ==> no_later(reverse, heads[parent(child)], #[trigger] heads[child])
}

spec fn bounded_at_hole(reverse: bool, heads: Seq<Head<'_>>, start: int, hole: int) -> bool {
    hole == start || forall|child: int| 0 < child < heads.len() && parent(child) == hole
        ==> no_later(reverse, heads[parent(hole)], #[trigger] heads[child])
}

spec fn swapped<'a>(heads: Seq<Head<'a>>, left: int, right: int) -> Seq<Head<'a>> {
    heads.update(left, heads[right]).update(right, heads[left])
}

proof fn swap_keeps_occurrences<'a>(heads: Seq<Head<'a>>, left: int, right: int)
    requires 0 <= left < right < heads.len(),
    ensures swapped(heads, left, right).to_multiset() =~= heads.to_multiset(),
{
    broadcast use vstd::multiset::group_multiset_properties;
    let moved = swapped(heads, left, right);
    let original_rest = heads.remove(right);
    let moved_rest = moved.remove(right);
    assert(moved_rest.remove(left) =~= original_rest.remove(left));
    heads.to_multiset_ensures();
    moved.to_multiset_ensures();
    original_rest.to_multiset_ensures();
    moved_rest.to_multiset_ensures();
    assert(original_rest[left] == heads[left] && moved_rest[left] == heads[right]);
    assert(heads.contains(heads[right]));
    assert(moved.contains(moved[right]));
    assert(original_rest.contains(heads[left]));
    assert(moved_rest.contains(heads[right]));
    assert forall|head: Head<'a>| #[trigger] moved.to_multiset().count(head) == heads.to_multiset().count(head) by {
        assert(original_rest.to_multiset().count(heads[left]) > 0);
        assert(moved_rest.to_multiset().count(heads[right]) > 0);
        assert(heads.to_multiset().count(heads[right]) > 0);
        assert(moved.to_multiset().count(heads[left]) > 0);
        assert(original_rest.remove(left).to_multiset().count(head) == moved_rest.remove(left).to_multiset().count(head));
    }
}

proof fn move_hole(reverse: bool, heads: Seq<Head<'_>>, start: int, hole: int, child: int)
    requires
        0 <= start <= hole < child < heads.len(),
        parent(child) == hole,
        ordered_except(reverse, heads, start, hole),
        bounded_at_hole(reverse, heads, start, hole),
        no_later(reverse, heads[child], heads[hole]),
        forall|sibling: int| 0 < sibling < heads.len() && parent(sibling) == hole
            ==> no_later(reverse, heads[child], #[trigger] heads[sibling]),
    ensures
        ordered_except(reverse, swapped(heads, hole, child), start, child),
        bounded_at_hole(reverse, swapped(heads, hole, child), start, child),
{
    let moved = swapped(heads, hole, child);
    assert forall|i: int| 0 < i < moved.len() && start <= parent(i) && parent(i) != child
        implies no_later(reverse, moved[parent(i)], #[trigger] moved[i]) by {
        if i == hole {
            assert(no_later(reverse, heads[parent(hole)], heads[child]));
        } else if parent(i) == hole && i != child {
            assert(no_later(reverse, heads[child], heads[i]));
        } else if parent(i) != hole {
            assert(no_later(reverse, heads[parent(i)], heads[i]));
        }
    }
    assert forall|i: int| 0 < i < moved.len() && parent(i) == child
        implies no_later(reverse, moved[parent(child)], #[trigger] moved[i]) by {
        assert(no_later(reverse, heads[parent(i)], heads[i]));
    }
}

proof fn root_is_no_later(reverse: bool, heads: Seq<Head<'_>>, index: int)
    requires ordered_from(reverse, heads, 0), 0 <= index < heads.len(),
    ensures no_later(reverse, heads[0], heads[index]),
    decreases index,
{
    if index == 0 {
        rank_order(reverse, rank(heads[0]), rank(heads[0]));
    } else {
        root_is_no_later(reverse, heads, parent(index));
        assert(no_later(reverse, heads[parent(index)], heads[index]));
        rank_transitive(reverse, rank(heads[0]), rank(heads[parent(index)]), rank(heads[index]));
    }
}

pub proof fn root_is_least(reverse: bool, heads: Seq<Head<'_>>)
    requires ordered_from(reverse, heads, 0), heads.len() > 0,
    ensures least(reverse, heads[0], heads),
{
    assert forall|i: int| 0 <= i < heads.len() implies no_later(reverse, heads[0], #[trigger] heads[i]) by {
        root_is_no_later(reverse, heads, i);
    }
}

/// The heads after the least one leaves and its range offers `next`, at the same place and under the same number.
pub open spec fn succeeded<'a>(heads: Seq<Head<'a>>, next: Option<&'a [u8]>) -> Multiset<Head<'a>> {
    let others = heads.to_multiset().remove(heads[0]);
    match next {
        Some(suffix) => others.insert((suffix, heads[0].1, heads[0].2)),
        None => others,
    }
}

/// Whether a range that emitted `head` may offer `next`: an equal suffix ties, an earlier one breaks the range's order.
pub open spec fn continues(reverse: bool, head: Head<'_>, next: Option<&[u8]>) -> bool {
    next matches Some(suffix) ==> !position_before(reverse, (suffix@, head.1@), (head.0@, head.1@))
}

}

/// The order of an ordered page: suffixes in the page's direction, then places ascending in either direction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == position_before(reverse, (left@, left_place@), (right@, right_place@)),
        (out == Ordering::Greater) == position_before(reverse, (right@, right_place@), (left@, left_place@)),
        (out == Ordering::Equal) == (left@ == right@ && left_place@ == right_place@),
))]
pub fn ordered_position(
    reverse: bool, left: &[u8], left_place: &[u8], right: &[u8], right_place: &[u8],
) -> Ordering {
    let order = if reverse { lex::compare(right, left) } else { lex::compare(left, right) };
    match order {
        Ordering::Equal => lex::compare(left_place, right_place),
        order => order,
    }
}

/// Ties fall to the lower range number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rank_before(reverse, rank(left), rank(right)),
))]
fn precedes(reverse: bool, left: Head<'_>, right: Head<'_>) -> bool {
    match ordered_position(reverse, left.0, left.1, right.0, right.1) {
        Ordering::Less => true,
        Ordering::Equal => left.2 < right.2,
        Ordering::Greater => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        start < old(heads)@.len(),
        ordered_from(reverse, old(heads)@, start as int + 1),
    ensures
        final(heads)@.len() == old(heads)@.len(),
        final(heads)@.to_multiset() =~= old(heads)@.to_multiset(),
        ordered_from(reverse, final(heads)@, start as int),
))]
fn sift<'a>(reverse: bool, heads: &mut Vec<Head<'a>>, start: usize) {
    let node = heads[start];
    let mut index = start;
    let len = heads.len();
    // The saved node occupies the hole while earlier children move upward.
    #[cfg(verus_keep_ghost)]
    proof! { assert(heads@.update(index as int, node) =~= heads@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            len == heads@.len() == old(heads)@.len(),
            start <= index < len,
            ordered_except(reverse, heads@.update(index as int, node), start as int, index as int),
            bounded_at_hole(reverse, heads@.update(index as int, node), start as int, index as int),
            heads@.update(index as int, node).to_multiset() =~= old(heads)@.to_multiset(),
        decreases len - index,
    ))]
    while index < len / 2 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = heads@.update(index as int, node); }
        let left = 2 * index + 1;
        let mut child = left;
        let mut earliest = heads[left];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(earliest == before[left as int]);
            rank_order(reverse, rank(earliest), rank(earliest));
        }
        if left + 1 < len {
            let right = heads[left + 1];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(right == before[left as int + 1]);
                rank_order(reverse, rank(right), rank(earliest));
                rank_order(reverse, rank(right), rank(right));
            }
            if precedes(reverse, right, earliest) {
                child = left + 1;
                earliest = right;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(parent(child as int) == index);
            assert(earliest == before[child as int]);
            assert forall|sibling: int| 0 < sibling < before.len() && parent(sibling) == index
                implies no_later(reverse, earliest, #[trigger] before[sibling]) by {
                assert(sibling == left || sibling == left + 1);
            }
            rank_order(reverse, rank(earliest), rank(node));
        }
        if !precedes(reverse, earliest, node) {
            heads[index] = node;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(heads@ =~= before);
                assert forall|i: int| 0 < i < heads@.len() && start <= parent(i)
                    implies no_later(reverse, heads@[parent(i)], #[trigger] heads@[i]) by {
                    if parent(i) == index {
                        assert(no_later(reverse, earliest, before[i]));
                        rank_transitive(reverse, rank(node), rank(earliest), rank(before[i]));
                    } else {
                        assert(no_later(reverse, before[parent(i)], before[i]));
                    }
                }
            }
            return;
        }
        heads[index] = earliest;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before[index as int] == node);
            assert(heads@.update(child as int, node) =~= swapped(before, index as int, child as int));
            swap_keeps_occurrences(before, index as int, child as int);
            move_hole(reverse, before, start as int, index as int, child as int);
        }
        index = child;
    }
    heads[index] = node;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 < i < len && start <= parent(i)
            implies no_later(reverse, heads@[parent(i)], #[trigger] heads@[i]) by {
            assert(parent(i) < len / 2);
        }
    }
}

/// Arrange the first entry of every range. Any arrival order gives the same selections.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(heads)@.len() == old(heads)@.len(),
        final(heads)@.to_multiset() =~= old(heads)@.to_multiset(),
        ordered_from(reverse, final(heads)@, 0),
))]
pub(crate) fn arrange<'a>(reverse: bool, heads: &mut Vec<Head<'a>>) {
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
            ordered_from(reverse, heads@, start as int),
        decreases start,
    ))]
    while start > 0 {
        start -= 1;
        sift(reverse, heads, start);
    }
}

/// Emit the least head and install the next suffix of its range.
/// A suffix before the emitted one is refused and leaves the heads unchanged, so every emission follows the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        old(heads)@.len() > 0,
        ordered_from(reverse, old(heads)@, 0),
    ensures
        out.is_some() == continues(reverse, old(heads)@[0], next),
        out.is_none() ==> final(heads)@ == old(heads)@,
        out matches Some(head) ==> {
            &&& head == old(heads)@[0]
            &&& least(reverse, head, old(heads)@)
            &&& final(heads)@.to_multiset() =~= succeeded(old(heads)@, next)
            &&& ordered_from(reverse, final(heads)@, 0)
            &&& least(reverse, head, final(heads)@)
        },
))]
pub(crate) fn advance<'a>(reverse: bool, heads: &mut Vec<Head<'a>>, next: Option<&'a [u8]>) -> Option<Head<'a>> {
    let head = heads[0];
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = heads@; }
    #[cfg(verus_keep_ghost)]
    proof! { root_is_least(reverse, original); }
    match next {
        Some(suffix) => {
            if let Ordering::Less = ordered_position(reverse, suffix, head.1, head.0, head.1) { return None; }
            let follower = (suffix, head.1, head.2);
            heads[0] = follower;
            #[cfg(verus_keep_ghost)]
            proof! {
                broadcast use vstd::multiset::group_multiset_properties;
                assert(heads@.remove(0) =~= original.remove(0));
                original.to_multiset_ensures();
                heads@.to_multiset_ensures();
                assert(original.contains(head));
                assert(heads@.contains(follower));
                assert(heads@.to_multiset().count(follower) > 0);
                assert forall|h: Head<'a>| #[trigger] heads@.to_multiset().count(h)
                    == original.to_multiset().remove(head).insert(follower).count(h) by {
                    assert(heads@.to_multiset().remove(follower).count(h) == original.remove(0).to_multiset().count(h));
                }
                assert(no_later(reverse, head, follower));
                assert forall|i: int| 0 <= i < heads@.len() implies no_later(reverse, head, #[trigger] heads@[i]) by {
                    if i != 0 { assert(heads@[i] == original[i]); }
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
                    assert forall|i: int| 0 <= i < heads@.len() implies no_later(reverse, head, #[trigger] heads@[i]) by {
                        assert(heads@[i] == original[if i == 0 { last_index } else { i }]);
                    }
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
    if !heads.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 < i < heads@.len() && 1 <= parent(i)
                implies no_later(reverse, heads@[parent(i)], #[trigger] heads@[i]) by {
                assert(heads@[i] == original[i]);
                assert(heads@[parent(i)] == original[parent(i)]);
            }
        }
        sift(reverse, heads, 0);
        #[cfg(verus_keep_ghost)]
        proof! { least_survives(reverse, head, placed, heads@); }
    }
    Some(head)
}

#[cfg(verus_keep_ghost)]
verus! {
/// A bound on every head does not depend on where the heap keeps it.
pub proof fn least_survives<'a>(reverse: bool, head: Head<'a>, from: Seq<Head<'a>>, to: Seq<Head<'a>>)
    requires least(reverse, head, from), from.to_multiset() =~= to.to_multiset(),
    ensures least(reverse, head, to),
{
    from.to_multiset_ensures();
    to.to_multiset_ensures();
    assert forall|i: int| 0 <= i < to.len() implies no_later(reverse, head, #[trigger] to[i]) by {
        assert(to.contains(to[i]));
        assert(to.to_multiset().count(to[i]) > 0);
        assert(from.to_multiset().count(to[i]) > 0);
        assert(from.contains(to[i]));
        let at = choose|at: int| 0 <= at < from.len() && from[at] == to[i];
        assert(no_later(reverse, head, from[at]));
    }
}
}
