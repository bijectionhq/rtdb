//! What the decisions of one edit keep of the two trees of installed keepers.

use crate::tree_w31_step::{self, Link, Stated};
use vstd::prelude::*;

verus! {

/// A node that is too large divides into two that may stand below any parent. It has at most a full node's children and,
/// after a sibling helped it, fewer than half as many again.
proof fn both_halves_stand(len: int)
    requires tree_w31_step::CAPACITY < len < tree_w31_step::CAPACITY + tree_w31_step::MIN,
    ensures
        tree_w31_step::filled(tree_w31_step::half(len), false) && tree_w31_step::describes(tree_w31_step::half(len)),
        tree_w31_step::filled(len - tree_w31_step::half(len), false) && tree_w31_step::describes(len - tree_w31_step::half(len)),
{
}

/// A node below half and its sibling are one node that stands, or too many for one and enough for two.
proof fn a_joined_pair_stands_or_divides(short: int, sibling: int)
    requires
        0 <= short, !tree_w31_step::filled(short, false),
        tree_w31_step::filled(sibling, false), tree_w31_step::describes(sibling),
    ensures
        tree_w31_step::filled(short + sibling, false),
        tree_w31_step::describes(short + sibling) || (
            tree_w31_step::filled(tree_w31_step::half(short + sibling), false)
                && tree_w31_step::filled(short + sibling - tree_w31_step::half(short + sibling), false)
        ),
{
}

/// The free list is empty exactly when no slot is vacant, also after a slot is taken and given back.
proof fn a_released_slot_is_listed(vacancies: u64)
    requires vacancies < u64::MAX,
    ensures tree_w31_step::listed(true, (vacancies + 1) as u64), tree_w31_step::listed(false, 0),
{
}

/// A chain of private links ends: each one is below the last, and none names its own segment.
proof fn private_links_descend(expected: u64, linked: bool, whole_turn: bool, link: Link, roster: bool)
    requires
        tree_w31_step::lawful_origin(Stated::Private { expected, linked, whole_turn, next: Some(link) }, roster),
    ensures linked, !link.itself, 0 < link.expected < expected,
{
}

/// An installation that comes and goes leaves the count of its pool.
proof fn a_count_returns(held: Option<usize>, more: usize, back: usize)
    requires
        more == tree_w31_step::held_count(held) + 1,
        back == tree_w31_step::held_count(Some(more)) - 1,
    ensures back == tree_w31_step::held_count(held),
{
}

}
