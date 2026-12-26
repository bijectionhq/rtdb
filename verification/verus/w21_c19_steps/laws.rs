//! Composition laws for evidence framing, sort keys, scan bounds and retained histories.

use crate::{
    address_history_step as history, end_statement_step as end, flat_order_step as sort,
    fragment_step as fragment, member_read_step as member, timeline_step as timeline,
};
use vstd::prelude::*;

verus! {

proof fn evidence_headers_are_disjoint(items: u64)
    ensures
        end::accepts_end(end::end_width()),
        end::accepts_cut(end::cut_width()),
        member::admits_header(member::width()),
        end::accepts_end(items) ==> !member::admits_header(items) && !end::accepts_cut(items),
        member::admits_header(items) ==> !end::accepts_cut(items),
{
}

proof fn one_birth_cannot_answer_for_two_databases(db: u128, a: u128, b: u128, key: bool)
    requires end::subject(db, a, key), end::subject(db, b, key),
    ensures a == b, key,
{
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
