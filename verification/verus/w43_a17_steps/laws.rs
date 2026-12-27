//! A read grant can only lose authority and lifetime when narrowed.
//! Unsigned input diagnostics preserve the order of the signed limits.

use crate::client_input_w43_step::width_bits;
use crate::coercion::{Width, most};
use vstd::prelude::*;

verus! {

proof fn read_lifetime_is_the_intersection(
    covered: bool, now: i64, requested: i64, parent: i64, ceiling: i64,
)
    ensures active(covered, now, limit(requested, parent, ceiling))
        <==> covered && now < requested && now < parent && now < ceiling,
{
}

proof fn narrowing_twice_cannot_revive_a_read(
    now: i64, requested: i64, parent: i64, ceiling: i64, next: i64, next_ceiling: i64,
)
    requires !active(true, now, limit(requested, parent, ceiling)),
    ensures !active(true, now, limit(next, limit(requested, parent, ceiling), next_ceiling)),
{
}

proof fn an_assigned_read_needs_the_current_root_and_both_rights(
    held: Option<u16>, mask: u16, cell: bool, root: bool, version: bool,
    delegate: bool, read: bool, protected: bool, named: bool,
)
    requires can_read(true, held, mask), coordinates(cell, root, version), authority(delegate, read, protected, named),
    ensures held is Some, cell && root && version, delegate && read && protected && named,
{
}

proof fn reported_width_orders_the_signed_limits(a: Width, b: Width)
    ensures (width_bits(a) < width_bits(b)) <==> most(a) < most(b),
{
}

}
