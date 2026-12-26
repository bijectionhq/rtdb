//! Composition laws for the decisions used by the six production callers.

use crate::{algebra_step::{self, Rows}, barrier_step, capture_step, fold_step, shared_plans_step};
use vstd::prelude::*;

verus! {

/// A projection that keeps no identity never claims that its rows are distinct.
proof fn a_row_without_a_name_is_not_unique(rows: Rows)
    ensures !(algebra_step::after_projection(rows, false) is Unique),
{
}

/// Projecting twice gives the rows of one projection that keeps the identity only where both do.
proof fn projections_compose(rows: Rows, first: bool, second: bool)
    ensures
        algebra_step::after_projection(algebra_step::after_projection(rows, first), second)
            == algebra_step::after_projection(rows, first && second),
{
}

/// A join never loses the counts of either input, unless it hands on the left rows alone.
proof fn a_join_keeps_the_counts(left: Rows, right: Rows, right_unique: bool)
    ensures
        algebra_step::after_join(false, left, right, right_unique) is Counted <==> left is Counted || right is Counted,
{
}

/// Rows of a full join are distinct only where the left rows are and each of them has one match at most.
proof fn a_joined_row_is_single_only_with_a_unique_right_key(left: Rows, right: Rows, right_unique: bool)
    requires algebra_step::single(algebra_step::after_join(false, left, right, right_unique)),
    ensures right_unique, algebra_step::single(left), algebra_step::single(right),
{
}

/// The cut of a capped snapshot is never after the newest time that the same read has seen.
proof fn a_capped_cut_never_passes_what_was_seen(cap: i64, seen: i64, cut: i64)
    ensures
        capture_step::earliest(cap, seen) <= capture_step::latest(seen, cut),
        capture_step::latest(seen, cut) == capture_step::latest(cut, seen),
{
}

/// Two names of one length never share a key in one part of the index.
proof fn one_key_holds_one_name(space: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires one.len() == other.len(), space + one == space + other,
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies #[trigger] one[i] == other[i] by {
        assert((space + one)[space.len() + i] == one[i]);
        assert((space + other)[space.len() + i] == other[i]);
    }
    assert(one =~= other);
}

/// A bucket whose keys have ended takes no image at any later time.
proof fn an_ended_bucket_never_opens_again(start: i64, now: i64, later: i64, expires: i64)
    requires start <= now, now <= later, !barrier_step::open_at(start, now, expires),
    ensures !barrier_step::open_at(start, later, expires),
{
}

/// A scope that occurs nowhere does not occur in a part of the links either.
proof fn a_scope_absent_from_all_is_absent_from_a_part(scopes: Seq<[u8; 16]>, scope: [u8; 16], part: int)
    requires 0 <= part <= scopes.len(), fold_step::absent(scopes, scope, scopes.len() as int),
    ensures fold_step::absent(scopes, scope, part),
{
}

/// The first place of a scope is one place: nothing before either of two such places can be the scope.
proof fn a_scope_has_one_first_place(scopes: Seq<[u8; 16]>, scope: [u8; 16], one: int, other: int)
    requires
        0 <= one < scopes.len(), 0 <= other < scopes.len(),
        scopes[one]@ == scope@, scopes[other]@ == scope@,
        fold_step::absent(scopes, scope, one), fold_step::absent(scopes, scope, other),
    ensures one == other,
{
    if one < other {
        assert(scopes[one]@ != scope@);
    } else if other < one {
        assert(scopes[other]@ != scope@);
    }
}

/// Moving the only entry of the use order to its end leaves it at the head too.
proof fn a_single_entry_stays_at_both_ends(slot: usize)
    ensures
        shared_plans_step::head_with(
            shared_plans_step::head_without(Some(slot), None::<usize>, None::<usize>), None::<usize>, slot,
        ) == Some(slot),
{
}

/// Moving the oldest entry to the end makes the one behind it the oldest.
proof fn the_next_entry_becomes_the_oldest(oldest: usize, next: usize, newest: usize)
    ensures
        shared_plans_step::head_with(
            shared_plans_step::head_without(Some(oldest), None::<usize>, Some(next)), Some(newest), oldest,
        ) == Some(next),
{
}

/// An entry of the largest size takes a quarter of its part of the cache at most, so four of them fit.
proof fn four_entries_fit(most: int, limit: int)
    requires 0 <= most, 0 <= limit,
    ensures 4 * shared_plans_step::least(most, limit / 4) <= limit,
{
}

}
