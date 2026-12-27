//! Composition laws for the decisions of journals and populations.

use crate::{journal_step, population_step};
use vstd::prelude::*;

verus! {

/// No two registrations share a domain, so one identity never names one installation twice.
proof fn registrations_keep_apart(one: journal_step::Registration, other: journal_step::Registration)
    ensures journal_step::domain_of(one) == journal_step::domain_of(other) ==> one == other,
{
}

/// A later checkpoint retires what was held, and no root brings it back.
proof fn a_retired_checkpoint_stays_retired(at: u64, through: u64, later: u64, same: bool, then: bool)
    requires through < later, !(journal_step::checkpoint_stands(at, through, same) is Excluded),
    ensures journal_step::checkpoint_stands(at, later, then) is Retired,
{
}

/// Of two different images, the root holds at most one, so one checkpoint alone is told as held.
proof fn a_held_checkpoint_is_the_root(at: u64, through: u64, same: bool)
    requires journal_step::checkpoint_stands(at, through, same) is Held,
    ensures at == through, same,
{
}

/// The change between two weights, laid on the earlier one, gives the later one.
proof fn a_change_leads_from_the_earlier_weight_to_the_later(now: i64, before: i64)
    requires 0 < now, 0 <= before,
    ensures
        population_step::differs(now as int, before as int) matches Some(change) ==>
            population_step::corrected_to(before as int, change) == population_step::Corrected::Weighs(now),
{
}

/// The withdrawal of a whole weight empties the key.
proof fn a_withdrawal_empties_the_key(before: i64)
    requires 0 < before,
    ensures population_step::corrected_to(before as int, -before) is Emptied,
{
}

/// A correction leaves no weight that a population may not hold.
proof fn a_corrected_weight_is_a_weight(held: int, change: int)
    ensures population_step::corrected_to(held, change) matches population_step::Corrected::Weighs(weight) ==>
        0 < weight && weight == held + change,
{
}

}
