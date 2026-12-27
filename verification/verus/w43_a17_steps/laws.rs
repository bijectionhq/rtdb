//! A read grant can only lose authority and lifetime when narrowed.
//! Unsigned input diagnostics preserve the order of the signed limits.

use crate::client_input_w43_step::width_bits;
use crate::coercion::{Width, most};
use crate::narrowing::{read_access_allowed, read_expiry, read_parent, read_target};
use vstd::prelude::*;

verus! {

fn read_lifetime_is_the_intersection(covered: bool, now: i64, requested: i64, parent: i64) {
    let end = read_expiry(now, requested, parent);
    let active = read_target(true, true, covered, now, end);
    assert(active <==> covered && now < requested && now < parent);
}

fn narrowing_twice_cannot_revive_a_read(now: i64, requested: i64, parent: i64, next: i64) {
    let end = read_expiry(now, requested, parent);
    let narrowed = read_expiry(now, next, end);
    let first = read_target(true, true, true, now, end);
    let second = read_target(true, true, true, now, narrowed);
    assert(narrowed <= end);
    assert(!first ==> !second);
}

fn an_assigned_read_needs_the_current_root_and_both_rights(
    held: Option<u16>, mask: u16, cell: bool, root: bool, issued: u64, named: u64,
    delegate: bool, read: bool, protected: bool,
) {
    let access = read_access_allowed(true, held, mask);
    let parent = read_parent(cell, root, issued, named, delegate, read, protected);
    assert(access && parent ==> held is Some && cell && root && issued == named && delegate && read && protected);
}

proof fn reported_width_orders_the_signed_limits(a: Width, b: Width)
    ensures (width_bits(a) < width_bits(b)) <==> most(a) < most(b),
{
}

}
