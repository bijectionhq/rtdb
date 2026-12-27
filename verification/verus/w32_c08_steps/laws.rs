//! Composition laws for openings, journal positions, families, shipments and the pages of a scan.

use crate::{
    certificate_w32_step as page, collection_w32_step as family, journal_step as journal, simulation_step as simulation,
    writer_w32_step as shipment,
};
use vstd::prelude::*;

verus! {

/// Exactly one of the two openings proceeds, and it is the create where the simulation has no database yet.
proof fn one_opening_proceeds(created: bool)
    ensures
        simulation::creating(created) is Proceeds <==> !(simulation::opening(created) is Proceeds),
        simulation::creating(simulation::unborn().created) is Proceeds,
{
}

/// Two appends never take one position, and each goes past the decision before it.
proof fn appends_take_their_own_positions(one: u64, other: u64)
    requires journal::after(one) is Some, journal::after(one) == journal::after(other),
    ensures one == other, journal::after(one)->0 > one,
{
}

/// A root that covers one prefix covers no other.
proof fn a_root_covers_one_prefix(root: u64, one: u64, other: u64)
    requires journal::covered(root, one, true), journal::covered(root, other, true),
    ensures one == other,
{
}

/// A family has one founder.
proof fn a_family_has_one_founder(founder: u128, one: u128, other: u128)
    requires family::founds(founder, one), family::founds(founder, other),
    ensures one == other,
{
}

/// Only a shipment of a segment that the log retains is sent again, and none is once it settled.
proof fn only_a_retained_failure_is_sent_again(retained: bool, shipped: bool)
    ensures shipment::ended(retained, shipped) is Retried <==> retained && !shipped,
{
}

/// The next page of a resumed scan begins where the page before it ended, so no cell is skipped or shown twice.
proof fn a_page_begins_where_the_last_one_ended(first: u64, end: Option<u64>, asked: Option<u64>, token: Option<bool>)
    requires page::turned(end, asked, token) is Next,
    ensures page::started(first, Some(page::turned(end, asked, token)->Next_0), true, true) == end,
{
}

/// A scan is over only at the end that it asked for.
proof fn a_scan_ends_where_it_asked(end: Option<u64>, asked: Option<u64>, token: Option<bool>)
    requires page::turned(end, asked, token) is Last,
    ensures end == asked, token is None,
{
}

/// A held boundary never restarts at the first cell.
proof fn a_held_scan_never_restarts(first: u64, held: u64, bound: bool)
    ensures page::started(first, Some(held), false, bound) is None,
{
}

}
