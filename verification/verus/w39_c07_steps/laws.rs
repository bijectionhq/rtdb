//! Composition laws for the answers of a server, the groups of a series fold, the series budget and the end of a log.

use crate::{
    answers_w39_step, budget_step, messages_step,
    series_query_step::{self, Held, Way},
    settled_children_step,
};
use vstd::prelude::*;

verus! {




/// The order of two charges does not change what they come to, also past the range of the machine.
proof fn charges_come_in_any_order(held: int, one: int, other: int, most: int)
    requires 0 <= held <= most, 0 <= one, 0 <= other,
    ensures
        budget_step::capped(budget_step::capped(held + one, most) + other, most)
            == budget_step::capped(budget_step::capped(held + other, most) + one, most),
{
}

/// A value of more pages never has a smaller directory.
proof fn a_longer_value_costs_no_less(full: u64, longer: u64, rest: bool, most: int)
    requires full < longer,
    ensures
        budget_step::capped(128 + 96 * budget_step::pages(full, rest), most)
            <= budget_step::capped(128 + 96 * budget_step::pages(longer, false), most),
{
}

/// A database that an end names and nobody shows keeps the end unsettled.
proof fn a_successor_left_out_is_refused(shown: Seq<u128>, named: Seq<u128>, at: int, unsettled: bool)
    requires 0 <= at < named.len(), !shown.contains(named[at]),
    ensures settled_children_step::judged(settled_children_step::exact(shown, named), unsettled) is Misnamed,
{
    assert(!settled_children_step::exact(shown, named)) by {
        if settled_children_step::exact(shown, named) {
            assert(shown.contains(named[at]));
        }
    }
}

/// An end that names no successor waits for nobody.
proof fn an_end_without_successors_is_settled(shown: Seq<u128>, named: Seq<u128>)
    requires shown.len() == 0, named.len() == 0,
    ensures settled_children_step::judged(settled_children_step::exact(shown, named), false) is Settled,
{
}




}
