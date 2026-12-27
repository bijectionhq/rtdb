//! Cross-step invariants over the pure decision modules carved from log release evidence, head-look,
//! delivery, seal, crypto, and pool-feed.

use crate::account_step;
use crate::delivery_step;
use crate::feed_step;
use crate::frame_step;
use crate::look_step;
use crate::sign_step;
use vstd::prelude::*;

verus! {

/// An archive account for another database never covers any record, and a birth lookup exits with
/// zero only for a signed birth while refusing any unreadable annex on a settled head.
fn archive_account_and_head_look_keep_their_boundaries(through: u64, held: u64) {
    let foreign = account_step::covers(false, through, held);
    let signed_code = look_step::birth_exit_code(look_step::BirthKind::Signed);
    let unsigned_code = look_step::birth_exit_code(look_step::BirthKind::Unsigned);
    let unreadable_annex = look_step::annex_required_ok(true, false);
    assert(!foreign);
    assert(signed_code == 0 && unsigned_code != 0);
    assert(!unreadable_annex);
}

/// A delivery deadline without shared clocks never covers another, and an active handoff with
/// either an expired deadline or an expired lease is always refused.
fn delivery_boundaries_never_widen_or_bypass_expiry(
    instant_ge: bool, wall: delivery_step::WallComparison, suspend_ge: bool,
    deadline_live: bool, lease_ok: bool,
) {
    let unshared = delivery_step::deadline_covers(false, instant_ge, wall, suspend_ge);
    let bad_deadline = delivery_step::handoff_check_ok(true, false, lease_ok);
    let bad_lease = delivery_step::handoff_check_ok(true, deadline_live, false);
    assert(!unshared);
    assert(!bad_deadline && !bad_lease);
}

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

/// Crypto key and envelope guards keep ES256 and EdDSA codes distinct, refuse empty signing
/// contexts, and forbid DER signatures for non-P-256 keys.
fn crypto_guards_separate_algorithms_and_require_context(max_payload: usize) {
    let es256 = sign_step::cose_algorithm_code(true);
    let eddsa = sign_step::cose_algorithm_code(false);
    let empty_ctx = sign_step::signing_context_valid(0);
    let ed_der = sign_step::der_signature_allowed(false);
    let missing_detached = sign_step::detached_payload_fits(None, max_payload);
    assert(es256 != eddsa);
    assert(!empty_ctx);
    assert(!ed_der);
    assert(!missing_detached);
}

/// Pool-feed head classification refuses any head/standing mismatch on endedness, backoff shifts
/// remain bounded by 16, and every non-empty backward time-scan window stays within 32 records.
fn pool_feed_classification_and_scan_windows_stay_bounded(
    refusals: u32, floor: u64, through: u64, row_due: bool,
) {
    let ended_mismatch = feed_step::classify_head_step(
        feed_step::HeadShape::Hot, feed_step::StandingTag::Ended, row_due,
    );
    let unended_mismatch = feed_step::classify_head_step(
        feed_step::HeadShape::End, feed_step::StandingTag::Serving, row_due,
    );
    let shift = feed_step::backoff_shift(refusals);
    let window = feed_step::time_at_window(floor, through);
    assert(ended_mismatch is None && unended_mismatch is None);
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
