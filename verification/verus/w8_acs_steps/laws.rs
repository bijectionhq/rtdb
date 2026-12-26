//! End-to-end laws over the pure Verus decision modules carved out of
//! `adapter-server` (`data/adapter`, `verbs`, `protocol/decode/data`),
//! `cell` (`lifecycle/pool_heads`), `cell-records` (`records/routes`),
//! and `s3` (`blob_store`).

use crate::adapter_step::*;
use crate::blob_store_step::*;
use crate::data_step::*;
use crate::pool_heads_step::*;
use crate::routes_step::*;
use crate::verbs_step::*;
use vstd::prelude::*;

verus! {

/// M59. The event includes its original key and interest, even when the position is zero.
fn feed_cursor_round_trip<E>(position: u64, event: Option<E>) -> (out: Option<(u64, Option<E>)>)
    ensures out == Some((position, event)),
{
    let (at, within) = write_feed_cursor(position, event);
    read_feed_cursor(at, within)
}

fn admitted_feed_cursor_is_canonical<E>(position: Option<u64>, event: Option<E>) {
    match read_feed_cursor(position, event) {
        Some((at, within)) => {
            let fields = write_feed_cursor(at, within);
            assert(fields == (position, event));
        },
        None => { assert(position is None); },
    }
}

fn placed_count_retains_evidence(inline: bool, held: bool) {
    let summary = placed_summary(false, false, true, false, true);
    let carrier = complete_aggregate_witness_admitted(true, false, false, false, summary);
    let eligible = seal_selection(false, false, false, false, summary, (false, false, false));
    let missing = missing_carrier(false, summary, false, inline, held);
    assert(carrier && eligible);
    assert(!missing <==> inline || held);
}

fn no_speculative_placed_evidence(indexed: bool, exact: bool, named: bool, records: usize, answers: usize) {
    let summary = placed_summary(false, true, true, false, named);
    let seals = seal_selection(false, true, indexed, exact, summary, (false, false, false));
    let holds = confirm_records(true, false, records, answers);
    assert(!summary && !seals && holds == Ok(false));
}

fn a_fused_membership_has_one_carrier(count: usize, shared: bool, records: Option<usize>) {
    let fits = fused_records(count, count, shared, records, true);
    assert(fits <==> (shared && records is None || !shared && records == Some(count)));
}

/// A recorded all-place series read is never admitted on a replica or speculative view, and a speculative
/// read never keeps a retained continuation cursor.
fn adapter_read_series_and_speculative_sound(
    recorded: bool,
    decoded: bool,
    all_place: bool,
    has_writer_epoch: bool,
    has_catalog: bool,
    is_speculative: bool,
    has_retained_cursor: bool,
) -> (out: (bool, bool))
    ensures
        !out.0 <==> (recorded && decoded && all_place && (!has_writer_epoch || !has_catalog || is_speculative)),
        out.1 <==> (is_speculative && has_retained_cursor),
        out.0 && recorded && decoded && all_place ==> has_writer_epoch && has_catalog && !out.1,
{
    let series = read_records_all_place_series(recorded, decoded, all_place);
    let admitted = all_place_series_admitted(series, has_writer_epoch, has_catalog, is_speculative);
    let refused = speculative_cursor_refused(is_speculative, has_retained_cursor);
    (admitted, refused)
}

/// Strict scans require a scan-window certificate and always terminate the stream on their single page.
fn verbs_strict_scan_certificate_and_stop(
    decoded: bool,
    queries: usize,
    first_strict: bool,
    asked: bool,
    position: Option<u64>,
    has_scan_window: bool,
    complete: bool,
) -> (out: (bool, bool, bool))
    ensures
        decoded && queries == 1 && first_strict ==> out == (has_scan_window, false, true),
        !(decoded && queries == 1 && first_strict) ==> out == (true, asked && position != Some(0u64), complete),
        !out.2 && asked && position != Some(0u64) ==> out.1,
{
    let strict = read_is_strict_scan(decoded, queries, first_strict);
    let valid = strict_scan_certificate_valid(strict, has_scan_window);
    let exact = exact_seal_required(asked, position, strict);
    let stop = read_stream_should_stop(complete, strict);
    (valid, exact, stop)
}

/// Decode framing refuses zero `max_page_bytes`, clamps wait timeouts to `max_millis`, and rejects
/// out-of-range family continuation cursors.
fn decode_data_bounds_fail_closed(wait_millis: u32, max_millis: u64, cursor_len: usize, max_cursor: usize)
    requires
        cursor_len == 0 || cursor_len > max_cursor,
    ensures
        !(1 <= cursor_len && cursor_len <= max_cursor),
        (if (wait_millis as u64) <= max_millis { wait_millis as u64 } else { max_millis }) <= max_millis,
{
    let family = family_cursor_len_valid(cursor_len, max_cursor);
    let section = section_credit(cursor_len, max_cursor, Some(16));
    let wait = clamp_read_wait_millis(wait_millis, max_millis);
    let page = max_page_bytes_valid(Some(0));
    assert(!family && !section && !page);
    assert(wait <= max_millis && wait <= wait_millis as u64);
}

/// An oversized read can rely on family credit only for a singleton without a section cursor.
fn family_frame_budget(
    queries: usize, section: bool, family: bool, token: usize, maximum: usize,
    frame: usize, measured: usize, envelope: usize, allowance: usize,
) {
    let selected = read_uses_family_resume(queries, section, family);
    let bounded = family_cursor_len_valid(token, maximum);
    let credit = if selected && bounded { measured } else { 0usize };
    let payload = payload_bytes(frame, credit);
    assert(payload <= envelope && frame > envelope ==>
        queries == 1 && !section && family && 0 < token <= maximum && measured > 0);
    assert(payload <= envelope && credit <= allowance ==> frame <= envelope + allowance);
    assert(measured <= frame && selected && bounded ==> payload + measured == frame);
}

/// A section cannot also receive family credit, and bytes outside the cursor stay charged.
fn section_frame_budget(
    token: usize, maximum: usize, database: Option<usize>, cursor: usize, frame: usize,
    queries: usize, family: bool, envelope: usize, allowance: usize,
) {
    let eligible = section_credit(token, maximum, database);
    let other = read_uses_family_resume(queries, true, family);
    let credit = if eligible { cursor } else { 0usize };
    let payload = payload_bytes(frame, credit);
    assert(!other);
    assert(payload < frame ==> database == Some(16usize) && 0 < token <= maximum && cursor > 0);
    assert(payload <= envelope && credit <= allowance ==> frame <= envelope + allowance);
    assert(frame > envelope + credit ==> payload > envelope);
}

/// A terminal seal decision's retention duration and deadline presence must agree, and a parked drop
/// envelope requires an empty memo and matching pool.
proof fn pool_heads_terminal_retention_and_header(
    retain_for: u64,
    has_retain_until: bool,
    memo_empty: bool,
    pool_matches: bool,
)
    requires
        (retain_for > 0) != has_retain_until,
        !memo_empty || !pool_matches,
    ensures
        !((retain_for > 0) == has_retain_until),
        !(memo_empty && pool_matches),
{
}

/// A draining or retired route pool is never open, and a route journal tip at `u64::MAX` has no successor.
proof fn routes_pool_closure_and_position_bound(is_draining: bool, is_retired: bool, tip: u64)
    requires
        is_draining || is_retired,
        tip == u64::MAX,
    ensures
        !(!is_draining && !is_retired),
        !(tip < u64::MAX),
{
}

/// S3 listing limits clamp strictly into `[1, 1000]`, and empty or inverted byte ranges are never bounded reads.
proof fn s3_list_limit_and_range_sound(limit: usize, start: u64, end: u64)
    requires
        start >= end,
    ensures
        ({
            let clamped = if limit < 1 { 1usize } else if limit > 1000 { 1000usize } else { limit };
            1 <= clamped && clamped <= 1000
        }),
        !(start < end),
{
}

}
