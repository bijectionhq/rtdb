//! Composition of the production decisions at their boundary cases.

use crate::{companion_step, database_step, offsets_step, owner_counter_step, resolution_step, search};
use vstd::prelude::*;

verus! {

/// M59 for the required envelope, retry payload and serving header, after address validation.
fn counter_retry_round_trip(address: u64, revision: u64, serving: u32, delay: u64, attempt: u32) {
    let retry = owner_counter_step::retry_fields(delay, attempt);
    let (wire_address, wire_retry) = owner_counter_step::envelope(address, retry);
    let (wire_revision, wire_owner) = owner_counter_step::header(revision, serving);
    let decoded_address = owner_counter_step::required(wire_address);
    let decoded_retry = owner_counter_step::required(wire_retry);
    let decoded_header = owner_counter_step::read_header(wire_revision, wire_owner);
    assert(decoded_address == Ok(address));
    assert(decoded_retry == Ok((delay, attempt)));
    assert(decoded_header == Ok((revision, serving)));
}

fn counter_header_readback(revision: u64, owner: Option<u32>) {
    match owner_counter_step::read_header(revision, owner) {
        Ok((version, serving)) => {
            let written = owner_counter_step::header(version, serving);
            assert(written == (revision, owner));
        },
        Err(()) => assert(owner is None),
    }
}

proof fn erase_suppresses_every_later_fragment(erased: bool, whole: bool, count: u64)
    ensures resolution_step::evidence(resolution_step::latched(erased, true), whole, count)
        == (true, false, 0u64),
{
}

proof fn the_search_contains_every_candidate(local: i64, offset: i32)
    requires -64_800 <= offset <= 64_800,
    ensures offsets_step::bounds(local).0 <= offsets_step::instant(local, offset) <= offsets_step::bounds(local).1,
        offsets_step::fits(offsets_step::bounds(local).0) && offsets_step::fits(offsets_step::bounds(local).1)
            ==> offsets_step::fits(offsets_step::instant(local, offset)),
{
}

proof fn an_identical_retry_never_writes(tag: u64)
    ensures
        companion_step::plan::<u64>(None) == companion_step::Write::Create,
        companion_step::plan(Some((false, tag))) == companion_step::Write::Replace(tag),
        companion_step::plan(Some((true, tag))) == companion_step::Write::Skip,
{
}

/// On a monotone projection the midpoint is eligible exactly when it is at or before the last eligible position.
fn a_projected_probe_preserves_the_last_eligible_position(
    low: u64, high: u64, last: u64, number: u64, requested: u64,
) -> (next: (u64, u64))
    requires
        low <= last <= high, low < high,
        (number <= requested) <==> (high - (high - low) / 2 <= last),
    ensures
        next.0 <= last <= next.1,
        next.1 - next.0 < high - low,
{
    let middle = search::probe(low, high).unwrap();
    search::narrow(low, high, middle, number, requested)
}

proof fn an_attachment_opens_without_charges_even_when_read_only(ticket: u64)
    ensures database_step::counters(ticket).1 == 0,
        database_step::access(Some(true)) == Err(database_step::Refusal::ReadOnly),
        database_step::access(None) == Err(database_step::Refusal::Closed),
{
}

proof fn a_settlement_carries_both_required_fields(address: u64, outcome: u32)
    ensures
        owner_counter_step::field(owner_counter_step::encoded(address, outcome).0) == Ok(address),
        owner_counter_step::field(owner_counter_step::encoded(address, outcome).1) == Ok(outcome),
{
}

proof fn malformed_settlements_take_precedence_over_the_retry_bound()
    ensures
        owner_counter_step::decision(false, false) == Err(owner_counter_step::Problem::Invalid),
        owner_counter_step::decision(true, false) == Err(owner_counter_step::Problem::TooLate),
{
}

}
