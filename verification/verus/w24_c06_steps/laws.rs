//! Composition laws for the decisions used by the six production callers.

use std::cmp::Ordering;

use crate::{
    family_step as family, health_step as health, held_judgement_step as held, place_step as place,
    head_access_step as route, counts as stability,
};
use vstd::prelude::*;

verus! {

/// The lowest weight has no more documents and no fewer holders than the highest one.
proof fn a_weight_is_bounded_from_opposite_corners(documents: (i128, i128), frequencies: (i128, i128))
    requires documents.0 <= documents.1, frequencies.0 <= frequencies.1,
    ensures
        stability::corners(documents, frequencies).0.0 <= stability::highest(documents.1, frequencies).0,
        stability::highest(documents.1, frequencies).1 <= stability::corners(documents, frequencies).0.1,
        stability::lowest(documents.0, frequencies) == if frequencies.0 == 0 { None }
            else { Some(stability::corners(documents, frequencies).0) },
        stability::highest(documents.1, frequencies) == stability::corners(documents, frequencies).1,
{
}

/// The lowest average never has a longer corpus or fewer documents than the highest one.
proof fn an_average_is_bounded_from_opposite_corners(length: (i128, i128), documents: (i128, i128))
    requires length.0 <= length.1, documents.0 <= documents.1,
    ensures
        stability::corners(length, documents).0.0 <= stability::corners(length, documents).1.0,
        stability::corners(length, documents).0.1 >= stability::corners(length, documents).1.1,
{
}

/// A box of one corpus has one average.
proof fn a_box_of_one_corpus_has_one_average(length: i128, documents: i128)
    ensures ({
        let ends = stability::corners((length, length), (documents, documents));
        ends.0 == ends.1
    }),
{
}

/// One place in a header does not spell two features.
proof fn a_name_spells_one_feature(names: Seq<u8>, start: int, stop: int, one: Seq<u8>, other: Seq<u8>)
    requires family::spells(names, start, stop, one), family::spells(names, start, stop, other),
    ensures one =~= other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(names[start + i] == one[i]);
        assert(names[start + i] == other[i]);
    }
}

fn leaving_after_a_join_restores_the_cursor(count: usize, capacity: usize) {
    if let Some(after) = route::joined(count, capacity) {
        let left = route::remaining_interest(after);
        let had_reads = route::has_reads(count);
        assert(left is Some <==> had_reads);
        assert(had_reads ==> left == Some(count));
        assert(after <= capacity);
    }
}

fn a_shared_answer_keeps_the_waiters_next_entry(start: u64, cursor: u64, entries: usize, limit: usize) {
    if let Some(offset) = route::held_offset(start, cursor, entries) {
        let count = route::page_part(offset, entries, limit);
        assert(start + offset == cursor);
        assert(offset + count <= entries);
        assert(limit > 0 ==> count > 0);
    }
}

/// An answer is never longer than what the wait allows, nor than the page.
proof fn an_answer_keeps_both_limits(offset: int, entries: int, limit: int)
    requires 0 <= offset <= entries, 0 <= limit,
    ensures
        offset <= route::cut(offset, entries, limit) <= entries,
        route::cut(offset, entries, limit) - offset <= limit,
{
}

/// A wait that goes on behind an answer gets the rest of the page, as one longer wait would have.
proof fn two_answers_join_to_one(offset: int, entries: int, one: int, other: int)
    requires 0 <= offset <= entries, 0 <= one, 0 <= other,
    ensures route::cut(route::cut(offset, entries, one), entries, other) == route::cut(offset, entries, one + other),
{
}

/// The status of a server error can itself be sent.
proof fn a_replaced_status_is_carried()
    ensures health::carried(500), health::carried(405), health::carried(404),
{
}

/// A judgement that is told late never moves the record back.
proof fn a_late_judgement_is_dropped<S, T>(record: (S, T), judged: (S, T), late: (S, T), order: Ordering)
    ensures
        held::moved(held::moved(record, judged, order), late, Ordering::Less) == held::moved(record, judged, order),
{
}

/// Two instants that tie are one time, so either order of the arguments gives the same one unless they differ.
proof fn the_sooner_instant_ignores_the_order_of_arguments<T>(one: T, other: T)
    ensures
        held::sooner(one, other, Ordering::Less) == held::sooner(other, one, Ordering::Greater),
        held::sooner(one, other, Ordering::Greater) == held::sooner(other, one, Ordering::Less),
{
}

/// Over all its destinations an interest takes at most four postings for its ids.
proof fn the_ids_of_an_interest_take_four_postings(destinations: int)
    ensures place::listings(destinations) * (4int / place::listings(destinations)) <= 4,
{
    let listings = place::listings(destinations);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(4, listings);
    vstd::arithmetic::div_mod::lemma_mod_pos_bound(4, listings);
}

}
