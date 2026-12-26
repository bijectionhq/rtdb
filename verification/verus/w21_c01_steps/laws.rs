//! What the steps of the four production callers give together.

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

/// Two bytes with the same text are the same byte, so the text of a vote gives back its bytes.
proof fn the_text_of_a_byte_names_it(one: int, other: int)
    requires
        0 <= one < 256,
        0 <= other < 256,
        record_protection_step::digit(one / 16) == record_protection_step::digit(other / 16),
        record_protection_step::digit(one % 16) == record_protection_step::digit(other % 16),
    ensures one == other,
{
    assert(0 <= one / 16 < 16 && 0 <= other / 16 < 16);
    assert(0 <= one % 16 < 16 && 0 <= other % 16 < 16);
    assert(one / 16 == other / 16 && one % 16 == other % 16);
    assert(one == 16 * (one / 16) + one % 16);
    assert(other == 16 * (other / 16) + other % 16);
}

}
