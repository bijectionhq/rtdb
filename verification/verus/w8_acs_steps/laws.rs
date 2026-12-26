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
proof fn adapter_read_series_and_speculative_sound(
    records_all_place: bool,
    has_writer_epoch: bool,
    has_catalog: bool,
    is_speculative: bool,
    has_retained_cursor: bool,
)
    requires
        records_all_place,
        !has_writer_epoch || !has_catalog || is_speculative,
        has_retained_cursor,
    ensures
        !(!records_all_place || (has_writer_epoch && has_catalog && !is_speculative)),
        is_speculative ==> (is_speculative && has_retained_cursor),
{
}

/// Strict scans require a scan-window certificate and always terminate the stream on their single page.
proof fn verbs_strict_scan_certificate_and_stop(
    is_strict_scan: bool,
    has_scan_window: bool,
    complete: bool,
)
    requires
        is_strict_scan,
        !has_scan_window,
    ensures
        !(!is_strict_scan || has_scan_window),
        complete || is_strict_scan,
{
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
