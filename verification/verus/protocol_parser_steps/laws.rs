//! Cross-step invariants over the pure decision modules carved from text-epochs, xtql,
//! pgwire::codec, flight-sql, and sql.

use crate::codec_step;
use crate::epochs_step;
use crate::flight_step;
use crate::sql_step;
use crate::xtql_step;
use vstd::prelude::*;

verus! {

/// Text-epochs guards forbid negative sums, keep published rare terms posting-free, refuse
/// named labels on unlabelled places, and require restore caps at or above `since`.
fn text_epochs_bounds_and_rare_modes_hold(
    since: u64, through: u64, head_through: u64, cap: u64, count: i128, delta: i128,
    partition_count: usize, in_frequent: bool,
) {
    let pub_mode = epochs_step::rare_term_mode(partition_count, partition_count);
    let pub_needs = epochs_step::rare_term_needs_postings(pub_mode);
    let pub_admits = epochs_step::rare_term_admits(pub_mode, in_frequent);
    let unlabelled_named = epochs_step::place_bounds_valid(since, through, head_through, false, true);
    let sum = epochs_step::checked_nonneg_sum(count, delta);
    let action = epochs_step::restore_cap_action(since, through, cap);
    assert(!pub_needs && !pub_admits);
    assert(!unlabelled_named);
    match sum {
        Some(total) => { assert(total >= 0); }
        None => {}
    }
    match action {
        epochs_step::RestoreCapAction::BeforeSince => { assert(cap < since); }
        epochs_step::RestoreCapAction::AlreadyWithinCap => { assert(cap >= since && through <= cap); }
        epochs_step::RestoreCapAction::Rewind => { assert(cap >= since && through > cap); }
    }
}

/// XTQL reader and literal guards keep UTF-16 surrogate decoding within Unicode supplementary planes,
/// bound decimal storage precision at 64 digits, and separate ISO date and time unit ranks.
fn xtql_surrogate_decimal_and_iso_bounds_hold(high: u32, low: u32, digits: usize) {
    let cp = xtql_step::surrogate_codepoint(high, low);
    let layout = xtql_step::decimal_storage_layout(digits);
    let deep = xtql_step::nesting_depth_allowed(xtql_step::MAX_EDN_NESTING);
    let date_d = xtql_step::iso_unit_rank(false, b'D');
    let time_h = xtql_step::iso_unit_rank(true, b'H');
    assert(!deep);
    match cp {
        Some(v) => { assert(0x10000u32 <= v && v <= 0x10ffffu32); }
        None => {}
    }
    match layout {
        Some((prec, width)) => { assert((prec == 32 && width == 128) || (prec == 64 && width == 256)); }
        None => { assert(digits > 64); }
    }
    match (date_d, time_h) {
        (Some(d), Some(h)) => {
            let ordered = xtql_step::iso_rank_strictly_increasing(Some(d), h);
            assert(ordered);
        }
        _ => { assert(false); }
    }
}

/// PostgreSQL codec format codes round-trip, binary epoch conversions stay invertible where
/// representable, and numeric binary allocation bounds refuse `i32::MIN` scale.
fn pg_codec_roundtrip_and_bounds_hold(
    pg_micros: i64, pg_days: i32, unscaled_len: usize, has_nonzero: bool,
) {
    let text_code = codec_step::format_to_code(codec_step::WireFormat::Text);
    let bin_code = codec_step::format_to_code(codec_step::WireFormat::Binary);
    let text_back = codec_step::format_from_code(text_code);
    let bin_back = codec_step::format_from_code(bin_code);
    let bad_fmt = codec_step::format_from_code(2);
    let bad_scale = codec_step::numeric_binary_alloc_bound(unscaled_len, i32::MIN, has_nonzero);
    assert(text_back == Some(codec_step::WireFormat::Text));
    assert(bin_back == Some(codec_step::WireFormat::Binary));
    assert(bad_fmt is None);
    assert(bad_scale is None);
    if let Some(unix) = codec_step::pg_timestamp_to_arrow_micros(pg_micros) {
        let back = codec_step::arrow_micros_to_pg_timestamp(unix);
        assert(back == Some(pg_micros));
    }
    if let Some(unix_days) = codec_step::pg_date_to_arrow_days(pg_days) {
        let back_days = codec_step::arrow_days_to_pg_date(unix_days as i64);
        assert(back_days == Some(pg_days));
    }
}

/// Flight SQL guards enforce at least one parallel slice, refuse simultaneous valid-at and
/// valid-range hints, require reader scope digests for member scopes, and reject unknown ticket tags.
fn flight_sql_ticket_and_slice_guards_hold(
    configured_slices: u32, endpoint_count: usize, valid_at_ok: bool,
    read_filter_ok: bool, has_reader_digest: bool,
) {
    let slices = flight_step::effective_parallel_slices(configured_slices, endpoint_count);
    let conflict_basis = flight_step::run_basis_valid(
        true, valid_at_ok, true, false, read_filter_ok, has_reader_digest,
    );
    let conflict_headers = flight_step::valid_time_headers_compatible(true, true, false);
    let missing_digest = flight_step::run_basis_valid(false, true, false, true, true, false);
    let bad_tag = flight_step::ticket_tag_kind(5);
    let closed_non_close = flight_step::session_route_allowed(false, true, true);
    assert(slices >= 1u32);
    assert(!conflict_basis);
    assert(!conflict_headers);
    assert(!missing_digest);
    assert(bad_tag is None);
    assert(closed_non_close is SessionClosed);
}

/// SQL planner rules bound decimal precision at 64, temporal precision at 9, reject 0-based
/// parameter indices, and enforce window inheritance constraints.
fn sql_planner_type_and_window_guards_hold(precision: u64, scale: i64, arg_count: usize) {
    let zero_param = sql_step::parameter_one_based_to_zero_based(Some(0));
    let neg_min = sql_step::signed_i64_literal(i64::MIN as i128, true);
    let minimum = sql_step::signed_i64_literal(-(i64::MIN as i128), true);
    let too_large = sql_step::signed_i64_literal(-(i64::MIN as i128), false);
    assert(minimum == Some(i64::MIN));
    assert(too_large is None);
    let bad_temporal = sql_step::temporal_precision_unit(Some(10));
    let bad_overlaps = sql_step::overlaps_arity_valid(1);
    let derived_part = sql_step::derived_window_valid(true, false, false, false);
    let lead_default = sql_step::lead_lag_arity_verdict(3, false);
    let dec = sql_step::sql_decimal_spec(Some(precision), Some(scale));
    let cast = sql_step::decimal_cast(Some(precision), Some(scale));
    assert(cast is NegativeScale <==> scale < 0);
    assert(cast is UnsupportedPrecision <==> scale >= 0 && precision > 64);
    assert(dec is Ok ==> cast == sql_step::DecimalCast::Accepted(Some(precision as i64)));
    assert(precision > 64 ==> dec == Err(sql_step::DecimalIssue::Precision(precision)));
    let lead_v = sql_step::lead_lag_arity_verdict(arg_count, false);
    assert(zero_param is None);
    assert(neg_min is None);
    assert(bad_temporal is None);
    assert(!bad_overlaps);
    assert(derived_part is HasPartitionBy);
    assert(lead_default is HasDefault);
    match dec {
        Ok((p, s, bw)) => {
            assert(0 <= p && p <= 64 && s >= 0 && (bw == 128 || bw == 256));
            assert(p as int == precision as int && s as int == scale as int);
        }
        Err(_) => { assert(precision > 64 || scale < 0 || scale > i32::MAX as i64); }
    }
    let default_decimal = sql_step::sql_decimal_spec(None, None);
    assert(default_decimal == Ok((64i32, 9i32, 256u16)));
    let whole_decimal = sql_step::sql_decimal_spec(Some(32), None);
    assert(whole_decimal == Ok((32i32, 0i32, 128u16)));
    match lead_v {
        sql_step::LeadLagVerdict::Ok => { assert(arg_count == 1 || arg_count == 2); }
        _ => {}
    }
}

} // verus!
