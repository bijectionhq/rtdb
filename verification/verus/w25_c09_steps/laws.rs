//! Composition laws for certificate ends, served claims, spatial operators, unheld segments and row cells.

use crate::{big_endian, cell_step, certificate_end_step, id::Place, operation_step, routing::Cell, segment_description_step, served_claims_step};
use vstd::prelude::*;

verus! {

/// A host whose clock is behind by no more than the bound reads less than the cutoff only before the certificate ends.
proof fn before_the_cutoff_the_certificate_lives(end: i64, behind: u64, reading: i64, time: int)
    requires
        time - reading <= behind,
        certificate_end_step::cutoff(end, behind) matches Some(cutoff) && reading < cutoff,
    ensures time < end,
{
}

/// A host that is further behind by one can use a certificate at its end.
proof fn the_bound_is_exact(end: i64, behind: u64, cutoff: i64)
    requires certificate_end_step::cutoff(end, behind) == Some(cutoff), i64::MIN < cutoff,
    ensures ({
        let reading = (cutoff - 1) as i64;
        reading < cutoff && reading + behind + 1 == end
    }),
{
}

/// A reader that asks each node for its whole time has done so before a claim lapses.
proof fn a_round_ends_within_the_lease(ranked: usize, candidates: usize, lease: int)
    requires served_claims_step::asked_in_time(candidates as int, lease),
    ensures
        served_claims_step::fewer(ranked, candidates) * served_claims_step::seconds(served_claims_step::Wait::Keep) < lease,
{
    let asked = served_claims_step::fewer(ranked, candidates) as int;
    assert(served_claims_step::seconds(served_claims_step::Wait::Keep) == 3);
    assert(asked * served_claims_step::seconds(served_claims_step::Wait::Keep) == asked * 3);
}

/// No refusal of a node is taken for a kept claim.
proof fn a_refusal_is_never_a_kept_claim<E>(error: E)
    ensures
        !(served_claims_step::meaning(served_claims_step::Reply::Refused(error)) is Kept),
        !(served_claims_step::meaning(served_claims_step::Reply::Unreached(error)) is Kept),
        !(served_claims_step::meaning(served_claims_step::Reply::<E>::AnotherAnswer) is Kept),
{
}

/// Operands that are exchanged twice are read by the first operation again.
proof fn a_second_exchange_undoes_the_first(operation: operation_step::SpatialOperation)
    requires operation_step::exchanges(operation),
    ensures
        operation_step::transposition(operation_step::converse_of(operation)) == Some(operation),
{
}

/// Exchange preserves arity, preparation and result meaning.
proof fn an_exchange_keeps_the_grammar(operation: operation_step::SpatialOperation)
    ensures match operation_step::transposition(operation) {
        Some(other) => operation_step::reads_pair(other) && operation_step::measures(other) == operation_step::measures(operation)
            && operation_step::preparation_for(other) == operation_step::preparation_for(operation)
            && operation_step::result_of(other) == operation_step::result_of(operation),
        None => !operation_step::exchanges(operation),
    },
{
}

/// The archive is asked only where the keepers described nothing, and an archived segment then takes the place of what
/// they said.
proof fn an_archived_segment_never_hides_a_described_one<T, E>(described: bool, archived: T, keepers: Result<Option<T>, E>)
    requires segment_description_step::silent(
        if described { segment_description_step::Told::Described } else { segment_description_step::Told::Nothing }),
    ensures
        !described,
        segment_description_step::answer(
            segment_description_step::segment_in(segment_description_step::Archived::Undropped(archived)), keepers)
            == Ok::<Option<T>, E>(Some(archived)),
{
}

/// A destroyed key without a known genesis leaves the keepers' answer, a refusal too.
proof fn an_unnamed_tombstone_leaves_the_keepers_answer<T, E>(keepers: Result<Option<T>, E>)
    ensures segment_description_step::answer(
        segment_description_step::segment_in(segment_description_step::Archived::<T>::Tombstoned(None)), keepers) == keepers,
{
}

/// A cache hit needs the same identifier and end, and a proof of exactly the requested base.
pub(crate) fn a_cache_hit_requires_the_same_extent(
    held_id: u128, held_base: u64, held_end: u64, id: u128, base: u64, end: u64,
) {
    let held = segment_description_step::proof_key(held_id, held_end);
    let asked = segment_description_step::proof_key(id, end);
    let read = segment_description_step::recall(Some(held_base), base);
    let same = segment_description_step::is_asked((held_id, held_base), (id, base));
    assert((held == asked && read is Proven) <==> (same && held_end == end));
}

/// A proof under one key that is of the asked base is never one of another base.
proof fn a_remembered_proof_has_one_base(held: u64, first: u64, second: u64)
    requires
        segment_description_step::recalled(Some(held), first) is Proven,
        segment_description_step::recalled(Some(held), second) is Proven,
    ensures first == second,
{
}

/// The cell that a placed iid starts with lies in the row's own place.
proof fn a_placed_row_lies_in_its_place(row: Seq<u8>, prefix: [u8; 4])
    requires row.len() == 16, cell_step::starts_with(row, Place::At(prefix)),
    ensures
        cell_step::row_cell(Place::At(prefix), big_endian::value(row)) == Cell::At(big_endian::value(row)),
        big_endian::bytes(big_endian::value(row)).take(4) == prefix@,
{
    big_endian::bytes_value(row);
    assert(row.take(8).take(4) =~= row.take(4));
}

}
