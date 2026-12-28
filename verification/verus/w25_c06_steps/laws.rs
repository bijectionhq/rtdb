//! Composition laws for the decisions used by the production callers.

use crate::{charges, review_step};
use vstd::prelude::*;

verus! {

fn a_reserved_part_is_never_free(held: usize, key: usize, child: usize) {
    let total = match charges::with_key(held, key) {
        Some(keyed) => charges::with_child(keyed, child),
        None => None,
    };
    assert(charges::exact(total, held + key + 256 + child));
}

/// An empty message with no allocation costs the same as an absent one.
fn an_empty_message_is_charged_like_none(diagnostics: usize) {
    let absent = charges::header(None, diagnostics);
    let empty = charges::header(Some(0), diagnostics);
    assert(absent == empty);
}

fn reserved_message_capacity_reaches_the_owner(capacity: usize, diagnostics: usize) {
    let retained = match charges::header(Some(capacity), diagnostics) {
        Some(parsed) => charges::retained(parsed, None),
        None => None,
    };
    assert(charges::exact(retained, capacity + diagnostics + 384));
}

fn array_slots_are_counted_before_their_children(capacity: usize, slot: usize, child: usize) {
    let total = match charges::node(charges::Storage::Array { capacity, slot }) {
        Some(bytes) => charges::with_child(bytes, child),
        None => None,
    };
    assert(charges::exact(total, capacity * slot + child));
}

/// Every entry before a passed one is passed, so what a frontier leaves of an ordered ledger is its tail.
proof fn a_frontier_passes_a_prefix(earlier: u64, position: u64, through: Option<u64>)
    requires earlier <= position, review_step::passed(position, through),
    ensures review_step::passed(earlier, through),
{
}

/// A frontier that moves on gives up nothing that it had passed.
proof fn a_later_frontier_passes_as_much(position: u64, through: u64, later: u64)
    requires through <= later, review_step::passed(position, Some(through)),
    ensures review_step::passed(position, Some(later)),
{
}

/// A review that failed never tells that a ledger is settled.
proof fn a_failed_review_never_settles<T>(held: Option<T>)
    ensures !(review_step::told(held, false) is Settled),
{
}

}
