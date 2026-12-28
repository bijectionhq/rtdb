#![allow(unexpected_cfgs)]

//! The least-head selection of an ordered page: one comparator and one step over the heads of its ranges.

use std::cmp::Ordering;

use rtdb_storage_encoding::algebra::heap;
use rtdb_scalar::lex;

#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

/// One range's next entry: its suffix, its place and the number of the range.
pub type Head<'a> = (&'a [u8], &'a [u8], usize);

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

/// How the heads of an ordered page compare: each is its own key.
pub open spec fn page_order<'a>(reverse: bool) -> heap::Order<Head<'a>, Head<'a>> {
    heap::Order {
        valid: |head: Head<'a>| true,
        key: |head: Head<'a>| head,
        no_later: |a: Head<'a>, b: Head<'a>| no_later(reverse, a, b),
    }
}

pub proof fn page_order_is_lawful<'a>(reverse: bool)
    ensures heap::lawful(page_order(reverse)),
{
    reveal(heap::lawful);
    let before = page_order(reverse).no_later;
    assert forall|a: Head<'a>, b: Head<'a>| #[trigger] before(a, b) || #[trigger] before(b, a) by {
        rank_order(reverse, rank(a), rank(b));
        assert(no_later(reverse, a, b) || no_later(reverse, b, a));
    }
    assert forall|a: Head<'a>, b: Head<'a>, c: Head<'a>| #[trigger] before(a, b) && #[trigger] before(b, c)
        implies before(a, c) by {
        assert(no_later(reverse, a, b) && no_later(reverse, b, c));
        rank_transitive(reverse, rank(a), rank(b), rank(c));
        assert(no_later(reverse, a, c));
    }
}

pub open spec fn ordered_from(reverse: bool, heads: Seq<Head<'_>>, start: int) -> bool {
    heap::ordered_from(page_order(reverse), heads, start)
}

pub open spec fn least(reverse: bool, head: Head<'_>, heads: Seq<Head<'_>>) -> bool {
    forall|i: int| 0 <= i < heads.len() ==> no_later(reverse, head, #[trigger] heads[i])
}

/// The heads after the least one leaves and its range offers `next`, at the same place and under the same number.
pub open spec fn succeeded<'a>(heads: Seq<Head<'a>>, next: Option<&'a [u8]>) -> Multiset<Head<'a>> {
    heap::succeeded(heads, match next { Some(suffix) => Some((suffix, heads[0].1, heads[0].2)), None => None })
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

/// Arrange the first entry of every range. Any arrival order gives the same selections.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(heads)@.len() == old(heads)@.len(),
        final(heads)@.to_multiset() =~= old(heads)@.to_multiset(),
        ordered_from(reverse, final(heads)@, 0),
))]
pub fn arrange<'a>(reverse: bool, heads: &mut Vec<Head<'a>>) {
    let itself = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held))]
        |held: Head<'a>| -> Head<'a> { held }
    };
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(reverse, right, left)))]
        |left: Head<'a>, right: Head<'a>| -> bool { precedes(reverse, left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof! { page_order_is_lawful(reverse); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(page_order(reverse)) }
    heap::arrange(heads, itself, before);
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
pub fn advance<'a>(reverse: bool, heads: &mut Vec<Head<'a>>, next: Option<&'a [u8]>) -> Option<Head<'a>> {
    let head = heads[0];
    let follower = match next {
        Some(suffix) => {
            if let Ordering::Less = ordered_position(reverse, suffix, head.1, head.0, head.1) { return None; }
            let follower = (suffix, head.1, head.2);
            #[cfg(verus_keep_ghost)]
            proof! { assert(no_later(reverse, head, follower)); }
            Some(follower)
        }
        None => None,
    };
    let itself = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held))]
        |held: Head<'a>| -> Head<'a> { held }
    };
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(reverse, right, left)))]
        |left: Head<'a>, right: Head<'a>| -> bool { precedes(reverse, left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof! { page_order_is_lawful(reverse); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(page_order(reverse)) }
    let taken = heap::replace_least(heads, follower, itself, before);
    #[cfg(verus_keep_ghost)]
    proof! {
        let order = page_order(reverse);
        assert(heap::continues(order, head, follower));
        assert forall|i: int| 0 <= i < old(heads)@.len() implies no_later(reverse, head, #[trigger] old(heads)@[i]) by {
            assert(heap::no_later(order, head, old(heads)@[i]));
        }
        assert forall|i: int| 0 <= i < heads@.len() implies no_later(reverse, head, #[trigger] heads@[i]) by {
            assert(heap::no_later(order, head, heads@[i]));
        }
    }
    Some(taken)
}
