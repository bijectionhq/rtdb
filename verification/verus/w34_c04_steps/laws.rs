//! Composition laws for exported observations and for the walk over a family.

use crate::{family_w34_step, observations_step};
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

/// A roster that is past its most stays so whatever joins it, so a scan that refused it can't resume by going on.
proof fn an_overfull_roster_stays_so(pending: usize, members: usize, more: usize, most: usize)
    requires members <= more, family_w34_step::past(pending, members, most),
    ensures family_w34_step::past(pending, more, most),
{
}

/// To take a waiting database among the members changes nothing about how full the roster is.
proof fn a_member_was_counted_while_it_waited(pending: usize, members: usize, most: usize)
    requires 0 < pending, members < usize::MAX,
    ensures
        family_w34_step::past(pending, members, most)
            == family_w34_step::past((pending - 1) as usize, (members + 1) as usize, most),
{
}

/// A climb that met an ancestor twice ends, however few it passed.
proof fn a_circle_of_births_breaks_the_climb(seen: usize, most: usize)
    ensures family_w34_step::breaks(false, seen, most),
{
}

/// One id never stands for two roots.
proof fn an_id_names_one_root(id: u128, one: u128, other: u128)
    requires
        family_w34_step::names_root(family_w34_step::Asked::Id(id), one),
        family_w34_step::names_root(family_w34_step::Asked::Id(id), other),
    ensures one == other,
{
}

}
