//! Composition laws for the decisions used by the six production callers.

use crate::{believed_step, desk_step, evidence_step, providers_step, scan_step, tenant_step};
use vstd::prelude::*;

verus! {

/// No two pairs of digits spell one byte, so a key digest has one spelling.
proof fn a_byte_has_one_spelling(high: u8, low: u8, other_high: u8, other_low: u8)
    requires
        tenant_step::digit(high) is Some,
        tenant_step::digit(low) is Some,
        tenant_step::digit(other_high) is Some,
        tenant_step::digit(other_low) is Some,
        tenant_step::digit(high)->Some_0 * 16 + tenant_step::digit(low)->Some_0
            == tenant_step::digit(other_high)->Some_0 * 16 + tenant_step::digit(other_low)->Some_0,
    ensures high == other_high, low == other_low,
{
}

/// Reading the canonical spellings restores exactly the two rights of the birth.
fn birth_rights_round_trip(rights: (bool, bool)) {
    let (erase, export) = tenant_step::right_names(rights);
    assert((erase is Some) == rights.0 && (export is Some) == rights.1);
    if let Some(text) = erase {
        let opened = tenant_step::right_named(text);
        assert(opened == Some(tenant_step::Right::Erase));
    }
    if let Some(text) = export {
        let opened = tenant_step::right_named(text);
        assert(opened == Some(tenant_step::Right::Export));
    }
}

/// A birth from an inherited birth never widens the rights of the first one.
proof fn inherited_rights_never_widen(first: (bool, bool), second: (bool, bool), third: (bool, bool))
    requires tenant_step::within(third, second), tenant_step::within(second, first),
    ensures tenant_step::within(third, first), tenant_step::count(third) <= tenant_step::count(first),
{
}

/// Rights that cover each other are the same.
proof fn rights_that_cover_each_other_are_equal(one: (bool, bool), other: (bool, bool))
    requires tenant_step::within(one, other), tenant_step::within(other, one),
    ensures one == other,
{
}

/// The order of the versions of a row is strict and total, so the sources may come in any order.
proof fn versions_are_in_one_order(a: (i64, (u128, u64)), b: (i64, (u128, u64)), c: (i64, (u128, u64)))
    ensures
        !believed_step::above(a, a),
        a != b ==> believed_step::above(a, b) != believed_step::above(b, a),
        believed_step::above(a, b) && believed_step::above(b, c) ==> believed_step::above(a, c),
{
}

/// A longer prefix never holds fewer new versions, and each step adds one at most.
proof fn a_longer_prefix_holds_no_fewer_new_versions(new: Seq<bool>, short: nat, long: nat)
    requires short <= long <= new.len(),
    ensures
        believed_step::new_in(new, short) <= believed_step::new_in(new, long),
        believed_step::new_in(new, long) <= believed_step::new_in(new, short) + (long - short),
    decreases long - short,
{
    if short < long {
        assert(believed_step::new_in(new, long) == believed_step::new_in(new, (long - 1) as nat)
            + if new[long - 1] { 1nat } else { 0nat }) by { reveal(believed_step::new_in); }
        a_longer_prefix_holds_no_fewer_new_versions(new, short, (long - 1) as nat);
    }
}

/// A span is halved a finite number of times: each half holds an id, and fewer ids than the whole.
proof fn halves_of_a_span_are_smaller(lower: u128, middle: u128, upper: u128)
    requires lower <= middle < upper,
    ensures
        0 < scan_step::width(lower, middle) < scan_step::width(lower, upper),
        0 < scan_step::width((middle + 1) as u128, upper) < scan_step::width(lower, upper),
        scan_step::width(lower, middle) + scan_step::width((middle + 1) as u128, upper) == scan_step::width(lower, upper),
{
}

/// The order in which two versions are charged does not change the charge, at the cap either.
proof fn charges_ignore_their_order(held: usize, one: usize, other: usize)
    ensures
        scan_step::capped(scan_step::capped(held + one) + other) == scan_step::capped(scan_step::capped(held + other) + one),
{
}

/// A restore makes no database of its own, so the only id that its receipt plans is a new one.
proof fn a_restore_names_no_new_database(order: desk_step::Order)
    requires order is Restore || order is Other,
    ensures !desk_step::makes(order),
{
}

/// A second look never comes before the first, and both stop at the last instant there is.
proof fn looks_go_forward(now: i64)
    ensures
        now <= providers_step::near(now + providers_step::LOOK_MICROS)
            <= providers_step::near(providers_step::near(now + providers_step::LOOK_MICROS) + providers_step::LOOK_MICROS)
            <= i64::MAX,
{
}

/// A cut without a recorded time is read no later than one with a time.
proof fn a_missing_time_is_the_earliest(recorded: Option<i64>)
    ensures evidence_step::read_at(None) <= evidence_step::read_at(recorded),
{
}

}
