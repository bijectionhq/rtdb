//! Composition laws for the decisions used by the six production callers.

use crate::{box_relation_step, can_fail_step, control_step, transact_step, transact_step::{Kind, Options}};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// Only a known post-window commit can be skipped. An erase or the
/// first put naming a row always survives the early filter.
fn feed_skip(window: crate::window::FeedWindow, basis: Option<u64>, transaction: Option<u64>,
    erases: bool, named: bool, put: bool) {
    let at = crate::feed_step::position_of(basis, transaction);
    let part = window.part(at, erases);
    let skipped = crate::feed_step::passes_over(matches!(part, crate::window::Part::Newer), named, put);
    assert(skipped ==> !erases && (named || !put));
    assert(skipped ==> (at matches Some(n) && window.through < n));
    assert(basis is None && transaction is None ==> part is Told);
    assert(basis matches Some(n) ==> window.since < n <= window.through ==> part is Told);
}


/// A test above others runs behind each of them, however the tests were staged.
proof fn a_test_above_runs_behind_every_test_below(highest: usize, below: usize, stage: usize)
    requires below <= highest, highest + 1 + stage <= usize::MAX,
    ensures below < can_fail_step::capped(can_fail_step::above(Some(highest)) + stage),
{
}

/// Two escapes in a row leave none open, and a third one does.
proof fn an_escaped_escape_opens_nothing(before: Seq<bool>)
    requires !can_fail_step::dangling(before),
    ensures
        can_fail_step::dangling(before.push(true)),
        !can_fail_step::dangling(before.push(true).push(true)),
{
    reveal(can_fail_step::dangling);
    let one = before.push(true);
    assert(one.last() && one.drop_last() =~= before);
    assert(can_fail_step::dangling(one));
    let two = one.push(true);
    assert(two.last() && two.drop_last() =~= one);
}

/// A character that is no escape closes every escape before it.
proof fn a_plain_character_closes_an_escape(before: Seq<bool>)
    ensures !can_fail_step::dangling(before.push(false)),
{
    reveal(can_fail_step::dangling);
    assert(before.push(false).last() == false);
}

/// Where the tokens and the text of a longer source have an allowance, those of a shorter one have it too.
proof fn a_shorter_source_has_an_allowance_too(shorter: usize, longer: usize)
    requires shorter <= longer, control_step::fitting(longer * 4 + 256) is Some,
    ensures control_step::fitting(shorter * 4 + 256) is Some,
{
}

/// No options fit two kinds of index, but for the two kinds that take none.
proof fn options_name_the_kind_of_an_index(one: Kind, other: Kind)
    requires
        transact_step::takes(one) == transact_step::takes(other),
        transact_step::takes(one) is Some,
        transact_step::takes(one) != Some(Options::None),
    ensures one == other,
{
}

/// An arc mirrored twice is itself.
proof fn mirroring_twice_changes_nothing(order: Ordering)
    ensures box_relation_step::reversed(box_relation_step::reversed(order)) == order,
{
}

}
