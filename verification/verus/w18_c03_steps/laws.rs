//! Composition laws for the decisions used by the six production callers.

use crate::{attach_end_step, enrollment_step, part_step, pass_step, period_step, ranked_change_step};
use vstd::prelude::*;

verus! {

fn only_a_historical_walk_can_continue(damaged: bool, went: bool) {
    let current = pass_step::page_gap(pass_step::Names::Current, damaged, went);
    let birth = pass_step::page_gap(pass_step::Names::Birth, damaged, went);
    let own = pass_step::page_gap(pass_step::Names::Own, damaged, went);
    assert(!current);
    assert(birth ==> own);
    assert(own && !birth <==> damaged && !went);
}

/// Every probe of a search leaves both sides smaller than what it splits, so the search ends.
proof fn each_probe_narrows_the_search(between: int, quarter: int)
    requires between >= 1, 1 <= quarter <= 3,
    ensures
        0 <= part_step::share(between, quarter) < between,
        0 < between - part_step::share(between, quarter) <= between,
{
}

/// The probes at the three quarters never cross.
proof fn the_quarters_stand_in_order(between: int)
    requires between >= 4,
    ensures
        0 < part_step::share(between, 1) < part_step::share(between, 2),
        part_step::share(between, 2) < part_step::share(between, 3) < between,
{
}

/// Two restarts that do not follow one another always have a probe between them.
proof fn a_gap_has_a_middle(between: int)
    requires between >= 2,
    ensures 1 <= part_step::share(between, 2) < between,
{
}

/// One place in a part of the directory is the place of one restart.
proof fn a_place_names_one_restart(one: u64, other: u64, from: u64)
    requires part_step::within(one, from) == part_step::within(other, from),
    ensures one == other,
{
}

/// An attach that has not ended can still get an end, and one that ended or was taken never runs again.
proof fn what_runs_can_end(standing: attach_end_step::Standing)
    ensures
        attach_end_step::runs(standing) ==> attach_end_step::endable(standing),
        standing is Ended || standing is Without ==> !attach_end_step::endable(standing),
{
}

/// Swapping the operands of a call changes neither whether it is null nor whether it is refused.
proof fn operands_answer_alike_in_either_order(left: period_step::Held, right: period_step::Held)
    ensures period_step::answered(left, right) == period_step::answered(right, left),
{
}

/// A null hides what is wrong with the other operand.
proof fn a_null_hides_a_refusal(other: period_step::Held)
    ensures period_step::answered(period_step::Held::Null, other) is Null,
{
}

/// No instant leaves a period open on both of its sides.
proof fn no_instant_is_open_on_both_sides(at: i64)
    ensures !(period_step::bounded(at, i64::MIN) is None && period_step::bounded(at, i64::MAX) is None),
{
}

/// What a period shows of a bound says which bound it is.
proof fn a_shown_bound_names_the_stored_one(one: i64, other: i64, open: i64)
    requires period_step::bounded(one, open) == period_step::bounded(other, open),
    ensures one == other,
{
}

/// An identity that fits under one limit fits under each larger one, and the empty one fits under none.
proof fn a_larger_limit_keeps_each_identity(len: usize, most: usize, more: usize)
    requires most <= more,
    ensures
        ranked_change_step::sized(len, most) ==> ranked_change_step::sized(len, more),
        !ranked_change_step::sized(0, more),
{
}

/// A place and a field name no row, so no limit of an identity holds for their keys.
proof fn only_identities_name_rows(domain: ranked_change_step::Domain)
    ensures ranked_change_step::names_row(domain) <==> !(domain is Place || domain is Field),
{
}

/// A lineage that is not held is not known to be the same.
proof fn what_is_missing_is_not_known(same: Option<bool>)
    ensures
        enrollment_step::known_same(same) ==> same is Some,
        !enrollment_step::known_same(None),
{
}

}
