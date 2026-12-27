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

/// Only a refusal may leave without a view.
fn a_refusal_without_a_view_needs_no_grant(view: u64) {
    use call_step::{read_handoff, Handoff, ReplyKind};
    let refused = read_handoff(None::<u64>, ReplyKind::Refusal);
    let page = read_handoff(None::<u64>, ReplyKind::Page);
    let granted = read_handoff(Some(view), ReplyKind::Refusal);
    assert(refused is Refusal);
    assert(page is Fault);
    assert(granted == Handoff::Grant(view));
}

/// Two operations of one request are never named by the same ordinal.
proof fn an_ordinal_names_one_operation(one: usize, other: usize)
    requires
        submit_refusal_step::told(one as int) is Some,
        submit_refusal_step::told(one as int) == submit_refusal_step::told(other as int),
    ensures one == other,
{
}

/// While an observation serves checks, the term that its keeper round started runs for every process that began it later. So a
/// record that excludes the build and waits out one term from a later round finds no check that still passes.
proof fn a_live_observation_keeps_its_build_admitted(lower: int, upper: int, term: int, passed: int, age: u64, life: u64)
    requires
        life as int <= store_admission_step::left(lower, upper, term),
        passed <= age,
        store_admission_step::live(age, life),
    ensures upper + passed < lower + term,
{
    store_admission_step::a_live_observation_is_within_its_term(lower, upper, term, passed, age, life);
}

/// A keeper round that says less about its time lends no longer an observation.
proof fn a_slower_round_lives_no_longer(lower: int, upper: int, slower: int, term: int)
    requires upper <= slower,
    ensures store_admission_step::left(lower, slower, term) <= store_admission_step::left(lower, upper, term),
{
}

/// An observation that is over does not come to life again as it grows older.
proof fn an_ended_observation_stays_ended(admitted: bool, age: u64, older: u64, life: u64)
    requires
        age <= older,
        store_admission_step::verdict(Some((admitted, age, life))) is Unobserved,
    ensures store_admission_step::verdict(Some((admitted, older, life))) is Unobserved,
{
}

/// In a cell without a record every live observation admits the write.
proof fn a_cell_without_a_record_admits(age: u64, life: u64)
    requires store_admission_step::live(age, life),
    ensures store_admission_step::verdict(Some((store_admission_step::admits(None), age, life))) is Admitted,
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
