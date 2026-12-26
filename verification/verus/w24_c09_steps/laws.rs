//! Composition laws for the decisions used by the five production callers.

use crate::{call_step, relation_types_step, store_admission_step, submit_refusal_step};
use crate::submit_refusal_step::{Named, Unnamed};
use vstd::prelude::*;

verus! {

/// Both coordinates point into the submitted request. Losing either preserves the other.
fn binding_refusal_coordinates(mutation: usize, reference: usize) {
    let pair = submit_refusal_step::binding_coordinates(mutation, reference);
    assert(pair.0 is None <==> mutation as int > u32::MAX as int);
    assert(pair.1 is None <==> reference as int > u32::MAX as int);
    if let Some(at) = pair.0 {
        assert(at as int == mutation as int);
    }
    if let Some(at) = pair.1 {
        assert(at as int == reference as int);
    }
}

/// An encodable refusal always names its actual operation, irrespective of how a missing ordinal is reported.
fn refusal_ordinal_round_trip(index: usize) {
    let history = submit_refusal_step::named(index, Unnamed::History);
    let request = submit_refusal_step::named(index, Unnamed::Request);
    match submit_refusal_step::ordinal(index) {
        Some(at) => {
            assert(at as int == index as int);
            assert(history == Named::At(at) && request == Named::At(at));
        },
        None => {
            assert(index as int > u32::MAX as int);
            assert(history is History && request is Request);
        },
    }
}

/// A refusal starts without custody. A direct refusal keeps that absence.
/// A relay cannot send that same refusal without obtaining the answer window.
fn an_unrouted_refusal_has_no_bound(window: u64) {
    let direct = call_step::page_route(false, None::<u64>);
    let missing = call_step::page_route(true, None::<u64>);
    let routed = call_step::page_route(true, Some(window));
    assert(direct == call_step::PageRoute::Direct(None));
    assert(missing is Missing);
    assert(routed == call_step::PageRoute::Routed(window));
}

/// Two operations of one request are never named by the same ordinal.
proof fn an_ordinal_names_one_operation(one: usize, other: usize)
    requires
        submit_refusal_step::told(one as int) is Some,
        submit_refusal_step::told(one as int) == submit_refusal_step::told(other as int),
    ensures one == other,
{
}

/// A build that the newest observation excludes is lent no more time than any other observation lends.
proof fn an_excluded_build_is_lent_no_time(admitted: bool, lower: i64, held: i64, term: i64)
    ensures
        store_admission_step::ceiling(false, held, term) <= store_admission_step::ceiling(admitted, lower, term),
        store_admission_step::ceiling(false, held, term) == store_admission_step::allowed_until(None),
{
}

/// A later keeper round never lowers the ceiling of an admitted build.
proof fn a_later_round_keeps_the_ceiling(earlier: i64, later: i64, term: i64)
    requires earlier <= later,
    ensures store_admission_step::ceiling(true, earlier, term) <= store_admission_step::ceiling(true, later, term),
{
}

/// An observation that is over does not come to life again as it grows older.
proof fn an_ended_observation_stays_ended(admitted: bool, age: u128, older: u128, life: u128)
    requires
        age <= older,
        store_admission_step::verdict(Some((admitted, age)), life) is Unobserved,
    ensures store_admission_step::verdict(Some((admitted, older)), life) is Unobserved,
{
}

/// In a cell without a record every live observation admits the write.
proof fn a_cell_without_a_record_admits(age: u128, life: u128)
    requires store_admission_step::live(age, life),
    ensures store_admission_step::verdict(Some((store_admission_step::admits(None), age)), life) is Admitted,
{
}

/// A version that is older than one definition is older than every later one.
proof fn an_old_version_predates_later_definitions(written: Option<u64>, added: u64, later: u64)
    requires added <= later, relation_types_step::predates(written, added),
    ensures relation_types_step::predates(written, later),
{
}

/// At the definition cut an optional column stops filling even absent cells.
/// A required column still fills absent or null cells, and preserves every present value.
fn backfills_at_the_definition_cut(null: Option<bool>, added: u64) {
    let optional = relation_types_step::is_filled(false, null, Some(added), added);
    let required = relation_types_step::is_filled(true, null, Some(added), added);
    let undated = relation_types_step::is_filled(false, null, None, added);
    assert(!optional);
    assert(required == (null != Some(false)));
    assert(undated);
}

/// A required column shows its backfill whatever the position of the version says.
proof fn a_required_column_asks_no_position(empty: bool, one: Option<u64>, other: Option<u64>, added: u64)
    ensures relation_types_step::filled(true, empty, one, added) == relation_types_step::filled(true, empty, other, added),
{
}


}
