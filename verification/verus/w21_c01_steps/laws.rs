//! What the production steps give together.

use crate::adapter_step::{parkable, parked_as_asked};
use crate::park_step::{Reply, Rest, masked_through, of_tenure, rest};
use crate::{columns_step, index_settlement_step, logical::{ScalarType, TimeUnit}, park_step, record_protection_step};
use crate::record_protection_step::Evidence;
use vstd::prelude::*;

verus! {

fn an_unclassified_error_survives_both_decisions<T, E>(candidate: T, error: E) {
    let checked = record_protection_step::checked_opening(candidate, Err(error));
    assert(checked == Err(error));
    if let Err(why) = checked {
        let decision = record_protection_step::may_puncture(Evidence::Unknown(why));
        assert(decision == Err(error));
    }
}

fn only_the_exact_verified_opening_is_available<T, E>(candidate: T, check: Result<bool, E>) {
    let opened = record_protection_step::checked_opening(candidate, check);
    assert(opened == Ok(Some(candidate)) <==> check == Ok(true));
    assert(opened == Ok(None) <==> check == Ok(false));
}

fn sealing_preserves_both_parts_or_neither<H, R>(header: H, restored: Option<R>, encoded: [u8; 32], digest: [u8; 32]) {
    let result = record_protection_step::sealed_header((header, restored), encoded, digest);
    assert(result is Some <==> encoded == digest);
    assert(result matches Some(pair) ==> pair == (header, restored));
}

/// Each restore marker accepted by two sealers names one position and one version, both on Home.
pub fn one_marker_has_one_location(position: u64, version: u64, a: u64, b: u64, s: u32, t: u32, x: u64, y: u64)
{
    let first = record_protection_step::marker_fits(position, version, a, s, x);
    let second = record_protection_step::marker_fits(position, version, b, t, y);
    assert(first && second ==> a == b && x == y && s == 0 && t == 0);
}

/// A claim that was not decided never counts as a successful puncture or a successful exemption.
pub fn an_unresolved_claim_stays_open<E>(error: E)
{
    let result = record_protection_step::may_puncture(Evidence::Unknown(error));
    assert(result == Err(error));
}

/// The only evidence that permits key release rules out a valid restore marker.
pub fn a_released_key_has_no_marker<E>(evidence: Evidence<E>)
{
    let result = record_protection_step::may_puncture(evidence);
    assert(result == Ok(true) <==> (evidence is NoDigest || evidence is Other || evidence is Disagrees));
}

/// A scalar type that its number names whole is read back as itself.
proof fn a_numbered_type_reads_back(value: ScalarType)
    ensures
        columns_step::stored_form(&value) matches Ok(columns_step::Stored::Simple(tag))
            ==> columns_step::simple_at(tag) == Some(columns_step::Simple::Scalar(value)),
        columns_step::stored_form(&value) matches Ok(columns_step::Stored::Date(tag))
            ==> columns_step::date_at(tag) == Some(value),
        columns_step::stored_form(&value) matches Ok(columns_step::Stored::Interval(tag))
            ==> columns_step::interval_at(tag) == Some(value),
{
}

/// The unit of a time, a timestamp or a duration is read back as itself.
proof fn a_unit_reads_back(unit: TimeUnit)
    ensures columns_step::unit_at(columns_step::unit_number(unit)) == Some(unit),
{
}

/// The number of the type that is gone names no other type.
proof fn a_retired_number_names_nothing()
    ensures columns_step::simple_at(12) is None,
{
}

/// The routers are read exactly where some are stored and the write reaches a typed table or a vector index of SQL.
proof fn routers_are_read_where_they_are_needed(stored: bool, typed: bool, sql: bool)
    ensures
        index_settlement_step::reads_routers(index_settlement_step::router_rule(stored, typed), sql)
            <==> stored && (typed || sql),
{
}

/// A record that has room for some rows has room for fewer.
proof fn fewer_rows_need_no_more_room(fewer: int, rows: int, counts: int, beside: int)
    requires fewer <= rows,
    ensures
        index_settlement_step::record_bytes(fewer, counts, beside) <= index_settlement_step::record_bytes(rows, counts, beside),
{
}

/// The root of a park names no masking record above its end, and a second park at that end names the same one.
proof fn a_root_masks_nothing_above_its_end(masking: u64, end: u64)
    ensures
        park_step::lower(masking, end) <= end,
        park_step::lower(park_step::lower(masking, end), end) == park_step::lower(masking, end),
{
}

fn a_parked_root_covers_its_masking_record(
    without_image: bool, through: u64, masking: u64, sealed: u64, same_root: bool,
) {
    let admitted = parkable(without_image, through);
    let confirmed = parked_as_asked(sealed, through, same_root);
    let last = masked_through(masking, through);
    assert(admitted && confirmed <==> !without_image && through < u64::MAX && sealed == through && same_root);
    assert(admitted && confirmed ==> last <= sealed && last <= masking);
    assert(admitted && confirmed && masking <= sealed ==> last == masking);
}

fn only_a_refusal_preserving_authority_keeps_the_writer(ends: bool) {
    let parked = rest(Reply::Parked);
    let unknown = rest(Reply::Unknown);
    let refused = rest(Reply::Refused { ends });
    assert(parked is Leaves);
    assert(unknown is Leaves);
    assert(refused is Stays <==> !ends);
}

fn a_tenure_includes_its_first_epoch_and_every_roll(won: u64, earlier: u64, later: u64) {
    let first = of_tenure(won, won);
    let before = of_tenure(earlier, won);
    let after = of_tenure(later, won);
    assert(first);
    assert(earlier < won ==> !before);
    assert(before && earlier <= later ==> after);
}

fn two_accepted_headers_for_one_payload_agree_on_its_digest(a: [u8; 32], b: [u8; 32], digest: [u8; 32]) {
    let left = record_protection_step::sealed_header((), a, digest);
    let right = record_protection_step::sealed_header((), b, digest);
    assert(left is Some && right is Some ==> a == b);
}

}
