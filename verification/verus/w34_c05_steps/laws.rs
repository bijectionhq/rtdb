//! Composition laws for maintained populations and for the births that genesis declares.

use crate::{genesis_w34_step as genesis};
use vstd::prelude::*;

verus! {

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
