//! Text samples, series masks, held windows and database directories.

use crate::{held_step, masks_step, scoped_path_step, text_sample_step};
use vstd::prelude::*;

verus! {

/// Neighbours in order put every earlier correction before every later one.
proof fn ordered_corrections_ascend(pairs: Seq<(u64, u32)>, first: int, last: int)
    requires
        0 <= first < last < pairs.len(),
        forall|at: int| 1 <= at < pairs.len() ==> text_sample_step::before(pairs[at - 1], #[trigger] pairs[at]),
    ensures text_sample_step::before(pairs[first], pairs[last]),
    decreases last - first,
{
    assert(text_sample_step::before(pairs[last - 1], pairs[last]));
    if first < last - 1 {
        ordered_corrections_ascend(pairs, first, last - 1);
    }
}

/// So a record that a fold admits settles no correction of one decision and owner twice.
proof fn ordered_corrections_name_each_once(pairs: Seq<(u64, u32)>, first: int, last: int)
    requires
        0 <= first < last < pairs.len(),
        forall|at: int| 1 <= at < pairs.len() ==> text_sample_step::before(pairs[at - 1], #[trigger] pairs[at]),
    ensures pairs[first] != pairs[last],
{
    ordered_corrections_ascend(pairs, first, last);
}

/// A row that any read finds hidden was retracted for the question that asks of every version.
proof fn what_one_cut_hides_the_last_cut_hides(last: u64, cut: u64, mask: u64)
    requires
        forall|every: u64| #[trigger] masks_step::sees(last, every),
        masks_step::sees(cut, mask),
    ensures masks_step::sees(last, mask), cut <= last,
{
    assert(masks_step::sees(last, cut));
}

/// Where the starts ascend, a test of them leaves one last window, whichever way it is searched for.
proof fn the_last_window_is_one<F: Fn(usize) -> bool>(starts: F, count: usize, one: Option<usize>, other: Option<usize>)
    requires
        forall|at: usize, later: usize| at <= later < count && #[trigger] call_ensures(starts, (later,), true)
            ==> !(#[trigger] call_ensures(starts, (at,), false)),
        held_step::is_last(starts, count, one),
        held_step::is_last(starts, count, other),
    ensures one == other,
{
    match (one, other) {
        (Some(one), Some(other)) => {
            if one < other {
                assert(!call_ensures(starts, ((one + 1) as usize,), false));
            } else if other < one {
                assert(!call_ensures(starts, ((other + 1) as usize,), false));
            }
        }
        (Some(one), None) => { assert(!call_ensures(starts, (0usize,), false)); }
        (None, Some(other)) => { assert(!call_ensures(starts, (0usize,), false)); }
        (None, None) => {}
    }
}

/// The components of two databases have one length. So no key lies in the directories of both.
proof fn a_key_lies_in_one_directory(one: Seq<u8>, other: Seq<u8>, key: Seq<u8>)
    requires
        one.len() == other.len(),
        scoped_path_step::holds(one, key),
        scoped_path_step::holds(other, key),
    ensures one == other,
{
}

/// A directory does not hold itself, so a sweep of its objects never names the directory.
proof fn a_directory_is_no_object_of_its_own(directory: Seq<u8>)
    ensures !scoped_path_step::holds(directory, directory),
{
}

}
