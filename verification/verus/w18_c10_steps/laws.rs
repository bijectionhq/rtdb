//! Composition laws for the decisions used by the six production callers.

use crate::{admission_step, allocation_step, codec_step, directory_step, node_step, planning_step, query_step};
use vstd::prelude::*;

verus! {

/// Places that go over the wire come back as the same places in the same order.
proof fn ordinals_come_back_as_they_went(sent: Seq<usize>, wire: Seq<u32>, read: Seq<usize>)
    requires planning_step::same_ordinals(sent, wire), planning_step::same_ordinals(read, wire),
    ensures sent == read,
{
    assert forall|i: int| 0 <= i < sent.len() implies sent[i] == read[i] by {
        assert(wire[i] == sent[i]);
        assert(wire[i] == read[i]);
    }
    assert(sent =~= read);
}

/// An answer whose cut has the id of zeros is refused, however long the id is.
proof fn an_id_of_zeros_names_no_database(id: Seq<u8>)
    requires forall|i: int| 0 <= i < id.len() ==> #[trigger] id[i] == 0,
    ensures !planning_step::some_set(id),
{
}

/// Combining the two production checks rules out both regression and stalling.
fn accepted_owner_pages_advance(place: directory_step::PagePlace, proved: bool) {
    let fits = directory_step::place_fits(place);
    let advances = directory_step::owner_advances(proved, place.after, place.through);
    assert(fits && advances ==> place.asked < place.through && proved);
}

/// Only a floor making no birth claim is compatible with both origins.
fn birth_claims_exclude_one_origin(origin: directory_step::FloorOrigin, epoch: u64, version: u64) {
    let created = directory_step::created_fits(epoch, version, origin);
    let forked = directory_step::forked_fits(origin);
    assert((created && forked) <==> (origin is Independent && epoch <= version));
}

/// One head is never told both as moved and as the expected one.
proof fn a_head_never_moves_and_stands(expected: Option<u64>, head: u64)
    ensures !(directory_step::moved(expected, head) && directory_step::stands(expected, head)),
{
}

/// Down the list of retired incarnations each one opened before the one above it.
proof fn incarnations_open_in_order(newer: Option<u64>, marker: u64, cap: u64, version: Option<u64>, opened: Option<u64>)
    requires admission_step::retired(newer, marker, cap, version), admission_step::opened_before(opened, marker),
    ensures newer is Some, opened is Some ==> opened->0 < newer->0,
{
}

/// Two phrases of one length that end the same window are the same phrase.
proof fn words_of_one_length_end_a_window_once(tokens: Seq<Option<usize>>, one: Seq<usize>, other: Seq<usize>)
    requires one.len() == other.len(), query_step::ends(tokens, one), query_step::ends(tokens, other),
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(tokens[tokens.len() - one.len() + i] == Some(one[i]));
        assert(tokens[tokens.len() - other.len() + i] == Some(other[i]));
    }
    assert(one =~= other);
}

/// No operand is needed more often than the phrase has words.
proof fn a_phrase_needs_no_more_places_than_it_has(phrase: Seq<usize>, index: usize)
    ensures query_step::count_of(phrase, index) <= phrase.len(),
    decreases phrase.len(),
{
    if phrase.len() > 0 {
        a_phrase_needs_no_more_places_than_it_has(phrase.drop_last(), index);
    }
}

/// Variants that declare no tag have distinct ones, since each has its own place.
proof fn places_give_distinct_tags(tags: Seq<u8>)
    requires forall|i: int| 0 <= i < tags.len() ==> #[trigger] tags[i] == codec_step::tag_at(None, i),
    ensures codec_step::distinct(tags),
{
}

/// A sum that memory can hold has no part that it can't.
proof fn a_funded_sum_has_funded_parts(one: int, other: int)
    requires 0 <= one, 0 <= other, allocation_step::funded(one + other) is Some,
    ensures allocation_step::funded(one) is Some, allocation_step::funded(other) is Some,
{
}

/// A column without values can still be copied.
proof fn a_copy_is_never_refused_for_its_type(empty_type: bool, nullable: bool)
    ensures !allocation_step::reads_nothing_spec(empty_type, nullable, true),
{
}

/// A copy may allocate bottom cells but neither path can inspect a missing row or a mismatched field.
fn allocation_stays_inside_layout(row: usize, rows: usize, same: bool, empty: bool, nullable: bool, copy: bool) {
    let nothing = allocation_step::reads_nothing(empty, nullable, copy);
    let admission = allocation_step::admit_cell(row, rows, same, nothing);
    assert(admission is Inspect <==> row < rows && same && (!empty || nullable || copy));
    assert(admission is Bottom ==> !copy && !nullable);
}

/// A node that takes a write takes the read of the same statement as well, and a closed one takes neither.
proof fn a_node_that_writes_also_reads(ended: bool, reader: bool)
    ensures
        node_step::enters(ended, reader, true) ==> node_step::enters(ended, reader, false),
        !node_step::enters(true, reader, false),
{
}

}
