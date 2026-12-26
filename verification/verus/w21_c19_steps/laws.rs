//! Composition laws for evidence framing, sort keys, scan bounds and retained histories.

use crate::{
    address_history_step as history, database_end_step as end, flat_order_step as sort,
    fragment_step as fragment, member_read_step as member, timeline_step as timeline,
};
use vstd::prelude::*;

verus! {

fn evidence_headers_are_disjoint(items: u64) -> (out: (bool, bool, bool))
    ensures
        out.0 <==> items == 16,
        out.1 <==> items == 2,
        out.2 <==> items == 4,
        out.0 ==> !out.1 && !out.2,
        out.2 ==> !out.1,
{
    let statement = end::is_statement(end::statement_items());
    let shared = end::is_shared_cut(end::shared_cut_items());
    let member_read = member::statement_header(member::statement_items());
    assert(statement && shared && member_read);
    (end::is_statement(items), end::is_shared_cut(items), member::statement_header(items))
}

/// M59. A shared cut keeps its exact position and its nullable observation.
fn shared_cut_round_trip<T>(position: u64, time: Option<T>) -> (out: Option<(u64, Option<T>)>)
    ensures out == Some((position, time)),
{
    let (items, position, time) = end::write_shared(position, time);
    end::read_shared(items, position, Some(time))
}

/// The reverse direction excludes malformed times and all other array lengths.
fn accepted_shared_cut_is_canonical<T>(items: u64, position: u64, time: Option<Option<T>>)
    -> (out: Option<(u64, u64, Option<T>)>)
    ensures
        out is Some <==> (items == 2 && time is Some),
        out matches Some(fields) ==> (fields.0 == items && fields.1 == position && Some(fields.2) == time),
{
    match end::read_shared(items, position, time) {
        Some((at, observed)) => Some(end::write_shared(at, observed)),
        None => None,
    }
}

fn one_birth_cannot_answer_for_two_databases(db: u128, a: u128, b: u128, key: bool) -> (out: (bool, bool))
    ensures
        out.0 <==> (db == a && key),
        out.1 <==> (db == b && key),
        out.0 && out.1 ==> a == b && key,
{
    (end::names_birth(db == a, key), end::names_birth(db == b, key))
}

proof fn boolean_words_order_false_first(a: bool, b: bool)
    ensures
        (sort::comparison(sort::bit_word(a), sort::bit_word(b)) == -1) <==> (!a && b),
        (sort::comparison(sort::bit_word(a), sort::bit_word(b)) == 0) <==> (a == b),
{
}

proof fn every_split_fits_the_prefix_limit(depth: u8, maximum: u8)
    requires fragment::split(depth, maximum),
    ensures fragment::fits(depth as int, maximum), depth > 0,
{
}

proof fn a_nonportable_call_keeps_the_whole_conjunction_local(held: bool, immutable: bool, names: bool, later: bool)
    requires !immutable || names,
    ensures !fragment::permitted(fragment::permitted(held, fragment::portable_call(immutable, names)), later),
{
}

proof fn clipping_at_a_committed_cut_keeps_the_cut_in_the_interval(lower: i64, at: i64, cut: i64, limit: i64)
    requires timeline::advances(at, cut), limit as int == cut as int + 1,
    ensures timeline::contains(fragment::lower_bound(lower, cut), limit, cut),
{
}

proof fn an_index_boundary_is_due_exactly_when_reached(at: i64, start: i64)
    ensures timeline::future(start, at) <==> !timeline::reached(start, at),
{
}

proof fn a_retained_window_keeps_its_unnamed_erases(after: u64, through: u64, floor: u64, version: u64)
    requires history::searches(after, through, false), floor <= after < version <= through,
    ensures history::retained(version, floor), history::unnamed(version, false) == Some(version),
{
}

}
