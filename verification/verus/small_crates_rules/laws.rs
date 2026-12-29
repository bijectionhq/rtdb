//! Cross-step invariants over the pure decision modules carved from log release evidence,
//! delivery, seal, crypto, and pool-feed.

use crate::feed_step;
use crate::frame_step;
use crate::sign_step;
use vstd::prelude::*;

verus! {

/// Frame headers refuse zero pages, enforce at least one chunk per page, encode non-zero column
/// codes, and reject record envelopes with unknown format or non-derived mode.
fn seal_frame_and_record_bounds_hold(pages: u32, chunks: u32, column: u16, ciphertext_len: usize) {
    let zero_pages = frame_step::counts_valid(0, chunks);
    let counts_ok = frame_step::counts_valid(pages, chunks);
    let bad_format = frame_step::record_header_len(2, frame_step::RECORD_MODE_DERIVED);
    let non_derived = frame_step::derived_payload_len(frame_step::RECORD_MODE_RANDOM, ciphertext_len);
    let col = frame_step::column_code(column);
    assert(!zero_pages);
    assert(counts_ok ==> chunks >= pages);
    assert(bad_format is None);
    assert(non_derived is None);
    match col {
        Some(code) => {
            let is_page = frame_step::code_is_page(code);
            assert(!is_page);
        }
        None => {
            assert(column == u16::MAX);
        }
    }
}

/// Only ES256 accepts DER signatures.
/// Detaching requires a present payload and enforces the same bound as preparing it.
fn crypto_guards_separate_algorithms_and_bound_payloads(len: usize, max_payload: usize) {
    let es256 = sign_step::cose_algorithm_code(true);
    let eddsa = sign_step::cose_algorithm_code(false);
    let es_der = sign_step::der_signature_allowed(true);
    let ed_der = sign_step::der_signature_allowed(false);
    let prepared = sign_step::payload_fits(len, max_payload);
    let detached = sign_step::detached_payload_fits(Some(len), max_payload);
    let missing_detached = sign_step::detached_payload_fits(None, max_payload);
    assert(es256 != eddsa);
    assert(es_der && !ed_der);
    assert(detached == prepared);
    assert(!missing_detached);
}

/// A dropped database is told as ended while its log is still open, a closed log never ends one that lives, backoff shifts
/// remain bounded by 16, and every non-empty backward time-scan window stays within 32 records.
fn pool_feed_classification_and_scan_windows_stay_bounded(
    refusals: u32, floor: u64, through: u64,
) {
    let dropped = feed_step::classify_head_step(
        feed_step::HeadShape::Hot, feed_step::StandingTag::Ended(through),
    );
    let unended_mismatch = feed_step::classify_head_step(
        feed_step::HeadShape::Closed, feed_step::StandingTag::<u64>::Serving,
    );
    let shift = feed_step::backoff_shift(refusals);
    let window = feed_step::time_at_window(floor, through);
    let parked = feed_step::classify_head_step(
        feed_step::HeadShape::Cold(through), feed_step::StandingTag::<u64>::Serving,
    );
    assert(dropped == Some(feed_step::ClassifiedChange::Ended(through)) && unended_mismatch is None);
    assert(parked == Some(feed_step::ClassifiedChange::Cold(through)));
    assert(shift <= 16);
    match window {
        Some((from, count)) => {
            assert(floor < from && from <= through && 1 <= count && count <= 32);
        }
        None => {
            assert(through <= floor);
        }
    }
}

} // verus!
