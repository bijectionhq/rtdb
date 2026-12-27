//! Composition laws for maintained populations and for the births that genesis declares.

use crate::{genesis_w34_step as genesis, population_step as population};
use vstd::prelude::*;

verus! {

/// A change and its opposite leave no key behind, from any weight that a population may hold.
proof fn a_withdrawn_key_is_gone(change: i64)
    requires i64::MIN < change,
    ensures population::summed_to(Some(change), (-change) as i64) is Emptied,
{
}

/// Of two changes to one key, neither needs to come first, unless one of the sums has no place in a weight or is nothing.
proof fn the_order_of_changes_leaves_no_trace(held: i64, one: i64, other: i64, first: i64, second: i64)
    requires
        population::summed_to(Some(held), one) == population::Sum::Weighs(first),
        population::summed_to(Some(held), other) == population::Sum::Weighs(second),
    ensures population::summed_to(Some(first), other) == population::summed_to(Some(second), one),
{
}

/// A page made smaller can still lead on, so a retry ends in progress or in a refusal.
proof fn a_shorter_page_still_leads_on(next: u64, prior: u64, through: u64)
    requires population::shorter(next, prior, through),
    ensures population::leads_on(next, next, prior),
{
}

/// Shortening ends: each smaller page leaves fewer positions to try, and none is left next to what is held.
proof fn shortening_ends(next: u64, prior: u64, through: u64)
    requires population::shorter(next, prior, through),
    ensures
        next - prior < through - prior,
        !population::shorter(next, prior, (prior + 1) as u64),
{
}

/// Every turn that leaves a population within its limit fits in the limit of a turn.
proof fn a_whole_replacement_fits_in_a_turn(limit: int, most: int, withdrawn: int, inserted: int)
    requires 0 <= withdrawn <= limit, 0 <= inserted <= limit, withdrawn + inserted <= most,
    ensures withdrawn + inserted <= population::twice(limit, most),
{
}

/// Genesis makes no database for a name that leads to another one.
proof fn a_name_of_another_database_is_never_made(name: genesis::Name, routed: bool, declared_pool: bool)
    ensures !genesis::creates(Some((false, name)), routed, declared_pool),
{
}

/// What ended or moved is never made again under its name, wherever its route leads.
proof fn an_ended_name_is_never_made_again(same: bool, name: genesis::Name, routed: bool, declared_pool: bool)
    requires !(name is Bound),
    ensures !genesis::creates(Some((same, name)), routed, declared_pool),
{
}

/// A database with its own route and its own name is only compared, so a repeated genesis makes nothing twice.
proof fn a_routed_birth_is_not_made_twice(declared: u128, name: genesis::Name, declared_pool: bool)
    ensures
        !genesis::leads_elsewhere(Some(declared), declared),
        !genesis::creates(Some((true, name)), true, declared_pool),
{
}

}
