//! Composition laws for span selection, watermarks, ledger cuts, walks and interval arithmetic.

use crate::{cursor_step, family_member_step, interval_step, walk_step};
use vstd::prelude::*;

verus! {



proof fn admitting_the_same_cut_twice_changes_nothing(own: bool, mark: u64, ceiling: u64)
    ensures
        family_member_step::at_member(own, family_member_step::at_member(own, mark, ceiling), ceiling)
            == family_member_step::at_member(own, mark, ceiling),
{
}

proof fn either_answer_consumes_one_turn(good: nat, bad: nat)
    ensures
        walk_step::passed(good + 1, bad) == walk_step::passed(good, bad) + 1,
        walk_step::passed(good, bad + 1) == walk_step::passed(good + 1, bad),
{
}

proof fn a_failure_rejects_even_a_complete_prefix<T, E>(found: T, error: E)
    ensures walk_step::verdict(found, Some(error)) == Err(error),
{
}

proof fn a_borrowed_second_preserves_the_negated_duration(seconds: i64, fraction: u32)
    requires 0 < fraction < 1_000_000_000,
    ensures
        interval_step::nanos(-seconds - 1, 1_000_000_000 - fraction)
            == -interval_step::nanos(seconds as int, fraction as int),
{
}

}
