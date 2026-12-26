//! Composition laws for the decisions used by the four production callers.

use crate::{census_step, coercion::Refusal, counted, errors_step, history_step, manifest_step};
use vstd::prelude::*;

verus! {

/// After an edit the manifest holds what the edit asked for, so the same edit once more changes nothing.
proof fn an_edit_leaves_nothing_to_edit<T>(next: Option<T>)
    ensures manifest_step::edited(next is Some, true, next) is Keep,
{
}

/// A checkpoint keeps every record, and a change keeps every one that has a body.
proof fn only_a_change_removes(edit: bool, encoded: usize)
    requires !edit || encoded > 0,
    ensures !manifest_step::removes(edit, encoded),
{
}

/// The records of two kinds never hold the same, whatever positions they name.
proof fn one_kind_holds_one_role(one: u8, at: u64, other: u8, then: u64)
    requires
        manifest_step::role(one, at) == manifest_step::role(other, then),
        !(manifest_step::role(one, at) is Unknown),
    ensures one == other,
{
}

/// A birth passes over a table only if it is dropped. A table without a definition counts whatever its images say of
/// their position.
proof fn a_table_without_a_definition_counts_every_image(defined: Option<(bool, u64)>, written: Option<u64>)
    ensures
        census_step::counted_from(defined) is None <==> (defined matches Some(held) && held.0),
        defined is None ==> (census_step::counted_from(defined) matches Some(generation) && !counted::stale(generation, written)),
{
}

/// Where the three answers differ, no two refusals are told alike.
proof fn two_refusals_have_two_answers<T>(one: Refusal, other: Refusal, overflow: T, above: T, outside: T)
    requires
        overflow != above, above != outside, overflow != outside,
        errors_step::told(one, overflow, above, outside) == errors_step::told(other, overflow, above, outside),
    ensures one == other,
{
}

/// Only a bitemporal fork cuts the valid time.
proof fn only_a_bitemporal_fork_cuts_the_valid_time(from: history_step::ForkFrom)
    ensures history_step::valid_bound(from) is Some <==> from is Bitemporal,
{
}

}
