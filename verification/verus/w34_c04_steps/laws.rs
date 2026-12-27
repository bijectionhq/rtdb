//! Composition laws for exported observations.

use crate::observations_step;
use vstd::prelude::*;

verus! {

/// A birth without a key exports nothing, whoever reads it.
proof fn an_unbound_birth_exports_nothing(unrestricted: bool)
    ensures
        !observations_step::exports(unrestricted, None),
        !observations_step::exports(unrestricted, Some(0)),
{
}

/// Two positions never share a stamp.
proof fn a_stamp_is_of_one_position(at: u64, one: u64, other: u64)
    requires observations_step::stamped(at, one, true), observations_step::stamped(at, other, true),
    ensures one == other,
{
}

/// The floor in force may rise while a head is held, and the frontier then never goes back below what it told.
proof fn a_frontier_floor_never_falls(own: u64, one: u64, later: u64)
    requires one <= later,
    ensures observations_step::floor(own, one) <= observations_step::floor(own, later),
{
}

}
