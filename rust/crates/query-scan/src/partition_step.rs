//! Pure verified decision steps and state machines for `query-scan::partition`.
//!
//! Covers descriptor/selector/task scratch sizing, initialization short-circuits,
//! located-IID fraction heuristics, leaf match prechecks, scan-ahead and parallel
//! headroom eligibility, published row-count validation, compressed text row admission,
//! resolved group growth bounds, and cold-archive temporal window calculation/refinement.
//!
//! `verification/verus/w10_qqt_steps` mounts this file and `rust/crates/query-scan` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Ratio below which a point scan locates only selected IIDs from a live leaf (matches `partition::LOCATED_IID_FRACTION`).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const LOCATED_IID_FRACTION: usize = 8;
/// Minimum free memory headroom required before spawning parallel scan workers (8 MiB).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const MIN_PARALLEL_HEADROOM: usize = 8 * 1024 * 1024;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (index <= u32::MAX as usize),
        out matches Some(at) ==> at.0 == 0 && at.1 as int == index,
))]
pub(crate) fn file_location(index: usize) -> Option<(u32, u32)> {
    if index <= u32::MAX as usize { Some((0, index as u32)) } else { None }
}

#[cfg(test)]
#[test]
fn file_rows_use_slot_zero_without_truncation() {
    assert_eq!(file_location(u32::MAX as usize), Some((0, u32::MAX)));
    #[cfg(target_pointer_width = "64")]
    assert_eq!(file_location(u32::MAX as usize + 1), None);
}

/// Precheck outcome for `PartitionScan::leaf_matches`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeafMatchVerdict {
    NeedsResolution,
    PrunedByZoneMap,
    CheckPredicates,
}

/// Validates that one resolved row belongs to the expected batch handle and points to an in-bounds `put` event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            row_handle == expected_handle
            && at < ops_len
            && type_id == put_id
        ),
))]
pub fn text_row_admitted(
    row_handle: u32,
    expected_handle: u32,
    at: usize,
    ops_len: usize,
    type_id: i8,
    put_id: i8,
) -> bool {
    row_handle == expected_handle && at < ops_len && type_id == put_id
}

/// Computes `count * (descriptor_bytes + mutex_overhead) + 256` without overflow for file descriptor admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let per_file: int = if descriptor_bytes <= usize::MAX - mutex_overhead {
                descriptor_bytes as int + mutex_overhead as int
            } else {
                usize::MAX as int
            };
            let exact: int = (count as int) * per_file + 256;
            (out matches Some(bytes) ==> bytes as int == exact)
                && (out is None ==> exact > usize::MAX as int)
        }),
))]
pub fn file_descriptors_bytes(
    count: usize,
    descriptor_bytes: usize,
    mutex_overhead: usize,
) -> Option<usize> {
    let per_file = if descriptor_bytes <= usize::MAX - mutex_overhead {
        descriptor_bytes + mutex_overhead
    } else {
        usize::MAX
    };
    let scaled = match count.checked_mul(per_file) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(256)
}

/// Computes the doubled descriptor/stack capacity `max(current_cap * 2, 1)` and its `cap * elem_size + 256` reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(pair) ==> (
            pair.0 >= 1usize
            && (current_cap == 0usize ==> pair.0 == 1usize)
            && (current_cap > 0usize ==> pair.0 as int == 2 * current_cap as int)
            && pair.1 as int == pair.0 as int * elem_size as int + 256
        ),
        out is None ==> (
            2 * current_cap as int > usize::MAX as int
            || (if current_cap == 0usize { 1int } else { 2 * current_cap as int }) * (elem_size as int) + 256 > usize::MAX as int
        ),
))]
pub fn doubled_capacity_bytes(current_cap: usize, elem_size: usize) -> Option<(usize, usize)> {
    let doubled = match current_cap.checked_mul(2) {
        Some(v) => v,
        None => return None,
    };
    let cap = if doubled >= 1 { doubled } else { 1 };
    let scaled = match cap.checked_mul(elem_size) {
        Some(v) => v,
        None => return None,
    };
    let bytes = match scaled.checked_add(256) {
        Some(v) => v,
        None => return None,
    };
    Some((cap, bytes))
}

/// Whether `PartitionScan::initialize` short-circuits immediately with zero pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scope_empty || valid_empty || system_empty),
))]
pub fn initialize_short_circuits(scope_empty: bool, valid_empty: bool, system_empty: bool) -> bool {
    scope_empty || valid_empty || system_empty
}

/// Whether a live leaf should locate only the queried IIDs rather than every row in the leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((iid_count as int * LOCATED_IID_FRACTION as int) < (leaf_len as int)),
))]
pub fn use_located_iids(iid_count: usize, leaf_len: usize) -> bool {
    match iid_count.checked_mul(LOCATED_IID_FRACTION) {
        Some(scaled) => scaled < leaf_len,
        None => false,
    }
}

/// Whether a catalog trie is a non-empty scan candidate (zero-row tries carry no temporal bounds).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(row_count == Some(0u64)),
))]
pub fn trie_has_rows(row_count: Option<u64>) -> bool {
    match row_count {
        Some(0) => false,
        _ => true,
    }
}

/// Computes `(count * ref_size + 256) * 3` without overflow for the 3-buffer page selector scratch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == (count as int * ref_size as int + 256) * 3,
        out is None ==> (count as int * ref_size as int + 256) * 3 > usize::MAX as int,
))]
pub fn selector_scratch_bytes(count: usize, ref_size: usize) -> Option<usize> {
    let refs = match count.checked_mul(ref_size) {
        Some(v) => v,
        None => return None,
    };
    let with_hdr = match refs.checked_add(256) {
        Some(v) => v,
        None => return None,
    };
    with_hdr.checked_mul(3)
}

/// Computes the count of pruned trie files (`total_tries - selected_files`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires selected_files <= total_tries,
    ensures out == (total_tries - selected_files) as u64,
))]
pub fn scan_files_pruned(total_tries: usize, selected_files: usize) -> u64 {
    (total_tries - selected_files) as u64
}

/// Precheck for `PartitionScan::leaf_matches` covering redacted assertions and zone-map pruning.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (!hides_redacted && has_redacted) ==> (out is NeedsResolution),
        (!(!hides_redacted && has_redacted) && !zone_map_matches) ==> (out is PrunedByZoneMap),
        (!(!hides_redacted && has_redacted) && zone_map_matches) ==> (out is CheckPredicates),
))]
pub fn leaf_match_precheck(
    hides_redacted: bool,
    has_redacted: bool,
    zone_map_matches: bool,
) -> LeafMatchVerdict {
    if !hides_redacted && has_redacted {
        LeafMatchVerdict::NeedsResolution
    } else if !zone_map_matches {
        LeafMatchVerdict::PrunedByZoneMap
    } else {
        LeafMatchVerdict::CheckPredicates
    }
}

/// A scan with an access claim or range event positions needs the gathered rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !plain || range_event_positions,
))]
pub(crate) fn filter_before_gather(plain: bool, range_event_positions: bool) -> bool {
    plain && !range_event_positions
}

/// Whether `scan_ahead` may prefetch subsequent pages from the same file.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (read_any_rows && !has_confined && !has_iid_scope && !has_pushdowns),
))]
pub fn scan_ahead_allowed(
    read_any_rows: bool,
    has_confined: bool,
    has_iid_scope: bool,
    has_pushdowns: bool,
) -> bool {
    read_any_rows && !has_confined && !has_iid_scope && !has_pushdowns
}

/// Whether a decoded file page's row count disagrees with its published metadata row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match published {
            Some(p) => p < 0i64 || (p as u64) != (actual_rows as u64),
            None => false,
        },
))]
pub fn published_rows_mismatch(published: Option<i64>, actual_rows: usize) -> bool {
    match published {
        Some(p) => p < 0 || (p as u64) != (actual_rows as u64),
        None => false,
    }
}

/// Whether `parallel_reservation` may reserve memory for parallel scan workers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            !has_read_ahead
            && !loaded_nonempty
            && !has_confined
            && !has_iid_scope
            && limit_bytes >= used_bytes
            && (limit_bytes - used_bytes) >= MIN_PARALLEL_HEADROOM
        ),
))]
pub fn parallel_scan_allowed(
    has_read_ahead: bool,
    loaded_nonempty: bool,
    has_confined: bool,
    has_iid_scope: bool,
    limit_bytes: usize,
    used_bytes: usize,
) -> bool {
    let headroom = if limit_bytes >= used_bytes {
        limit_bytes - used_bytes
    } else {
        0
    };
    !has_read_ahead
        && !loaded_nonempty
        && !has_confined
        && !has_iid_scope
        && headroom >= MIN_PARALLEL_HEADROOM
}

/// Computes `page_count * per_page_bytes + 4096` without overflow for `resolve_task` scratch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == page_count as int * per_page_bytes as int + 4096,
        out is None ==> page_count as int * per_page_bytes as int + 4096 > usize::MAX as int,
))]
pub fn resolve_task_scratch_bytes(page_count: usize, per_page_bytes: usize) -> Option<usize> {
    let pages = match page_count.checked_mul(per_page_bytes) {
        Some(v) => v,
        None => return None,
    };
    pages.checked_add(4096)
}

/// Computes the next capacity `max(saturating_mul(current_cap, 2), 64)` and byte charge for resolved rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(pair) ==> (
            pair.0 >= 64usize
            && pair.1 as int == pair.0 as int * elem_size as int
        ),
        out is None ==> (
            (if current_cap <= usize::MAX / 2 {
                if current_cap * 2 >= 64usize { (current_cap * 2) as int } else { 64int }
            } else {
                usize::MAX as int
            }) * (elem_size as int) > usize::MAX as int
        ),
))]
pub fn resolved_group_next_cap(current_cap: usize, elem_size: usize) -> Option<(usize, usize)> {
    let doubled = if current_cap <= usize::MAX / 2 {
        current_cap * 2
    } else {
        usize::MAX
    };
    let cap = if doubled >= 64 { doubled } else { 64 };
    let bytes = match cap.checked_mul(elem_size) {
        Some(v) => v,
        None => return None,
    };
    Some((cap, bytes))
}

/// Computes the start timestamp of a cold-archive read window (`ColdReadWindow::from`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (bypass_pruning || (projects_temporal && !clamp_valid_time)) ==> out == i64::MIN,
        !(bypass_pruning || (projects_temporal && !clamp_valid_time)) ==> (
            out <= valid_lower && out <= system_lower && (out == valid_lower || out == system_lower)
        ),
))]
pub fn cold_read_window_start(
    bypass_pruning: bool,
    projects_temporal: bool,
    clamp_valid_time: bool,
    valid_lower: i64,
    system_lower: i64,
) -> i64 {
    if bypass_pruning || (projects_temporal && !clamp_valid_time) {
        i64::MIN
    } else if valid_lower <= system_lower {
        valid_lower
    } else {
        system_lower
    }
}

/// Computes the end timestamp of a cold-archive read window (`ColdReadWindow::to`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bypass_pruning ==> out == i64::MAX,
        !bypass_pruning ==> out == system_upper,
))]
pub fn cold_read_window_end(bypass_pruning: bool, system_upper: i64) -> i64 {
    if bypass_pruning {
        i64::MAX
    } else {
        system_upper
    }
}

/// Refines a dependent-temporal cold-read floor using one trie or live page summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_summary ==> out == i64::MIN,
        (has_summary && !may_show) ==> out == current_floor,
        (has_summary && may_show) ==> (
            out <= current_floor
            && out <= min_valid_from
            && out <= min_system_from
            && (out == current_floor || out == min_valid_from || out == min_system_from)
        ),
))]
pub fn cold_floor_refine(
    has_summary: bool,
    may_show: bool,
    current_floor: i64,
    min_valid_from: i64,
    min_system_from: i64,
) -> i64 {
    if !has_summary {
        return i64::MIN;
    }
    if !may_show {
        return current_floor;
    }
    let m1 = if current_floor <= min_valid_from {
        current_floor
    } else {
        min_valid_from
    };
    if m1 <= min_system_from {
        m1
    } else {
        min_system_from
    }
}

/// Whether `load_scan_cold_tries` must check for an even earlier cold-archive floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dependent_temporal && cold_nonempty && floor > i64::MIN),
))]
pub fn cold_second_pass_needed(
    dependent_temporal: bool,
    cold_nonempty: bool,
    floor: i64,
) -> bool {
    dependent_temporal && cold_nonempty && floor > i64::MIN
}

pub(crate) enum TaskSource { Buffered, Deferred, Planned }

/// Seek past older versions only when the cursor still names the settled IID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if next == Some(settled) { Some(settled) } else { None },
))]
pub(crate) fn skip_versions(settled: u128, next: Option<u128>) -> Option<u128> {
    match next {
        Some(id) => if id == settled { Some(id) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !loaded && planned,
))]
pub(crate) fn initial_lookahead(loaded: bool, planned: bool) -> bool {
    !loaded && planned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if filtered && retained { rows } else { 0u64 },
))]
pub(crate) fn selected_positions(filtered: bool, retained: bool, rows: u64) -> u64 {
    if filtered && retained { rows } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!bypass && projects && !clamped),
))]
pub(crate) fn dependent_window(bypass: bool, projects: bool, clamped: bool) -> bool {
    !bypass && projects && !clamped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same && admitted && covers),
))]
pub(crate) fn anchor_covers(same: bool, admitted: bool, covers: bool) -> bool {
    same && admitted && covers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (covered && admission != Some(false)),
))]
pub(crate) fn history_complete(covered: bool, admission: Option<bool>) -> bool {
    covered && match admission { Some(apply) => apply, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match times { Some((start, end)) => if start <= lower { Some(end) } else { None }, None => None },
))]
pub(crate) fn candidate_time(times: Option<(i64, i64)>, lower: i64) -> Option<i64> {
    match times { Some((start, end)) if start <= lower => Some(end), Some(_) | None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures value matches Some(v) ==> out == v,
        value is None ==> out == if lower { i64::MIN } else { i64::MAX },
))]
pub(crate) fn temporal_endpoint(value: Option<i64>, lower: bool) -> i64 {
    match value { Some(v) => v, None => if lower { i64::MIN } else { i64::MAX } }
}

/// Even the latest valid start and earliest valid end touch the request. The catalog
/// widens those extrema, so a missing or inconclusive bound still calls for leaf statistics.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (max_start matches Some(start) && start < upper)
        && (min_end matches Some(end) && end > lower)
        && (max_system_start matches Some(at) && at < horizon),
))]
pub(crate) fn all_pages_overlap(
    max_start: Option<i64>, min_end: Option<i64>, max_system_start: Option<i64>, lower: i64, upper: i64, horizon: i64,
) -> bool {
    match (max_start, min_end, max_system_start) {
        (Some(start), Some(end), Some(at)) => start < upper && end > lower && at < horizon,
        _ => false,
    }
}

#[test]
fn all_pages_need_strict_overlap_at_each_exclusive_endpoint() {
    assert!(all_pages_overlap(Some(4), Some(3), Some(8), 2, 5, 9));
    assert!(!all_pages_overlap(Some(5), Some(3), Some(8), 2, 5, 9));
    assert!(!all_pages_overlap(Some(4), Some(2), Some(8), 2, 5, 9));
    assert!(!all_pages_overlap(Some(4), Some(3), Some(9), 2, 5, 9));
    assert!(!all_pages_overlap(None, Some(3), Some(8), 2, 5, 9));
    assert!(!all_pages_overlap(Some(4), None, Some(8), 2, 5, 9));
    assert!(!all_pages_overlap(Some(4), Some(3), None, 2, 5, 9));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> before == 0,
        out matches Some(left) ==> left + 1 == before,
))]
pub(crate) fn batch_remaining(before: usize) -> Option<usize> {
    if before == 0 { None } else { Some(before - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Buffered) <==> prefetched,
        (out is Deferred) <==> (!prefetched && deferred),
        (out is Planned) <==> (!prefetched && !deferred),
))]
pub(crate) fn task_source(prefetched: bool, deferred: bool) -> TaskSource {
    if prefetched { TaskSource::Buffered } else if deferred { TaskSource::Deferred } else { TaskSource::Planned }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures result matches Ok(ops) ==> out == Some(ops),
        result is Err ==> out is None,
))]
pub(crate) fn text_operations<T, E>(result: Result<T, E>) -> Option<T> {
    match result { Ok(ops) => Some(ops), Err(_unavailable) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (path_matches && index < tries),
))]
pub(crate) fn emit_trie(path_matches: bool, index: usize, tries: usize) -> bool {
    path_matches && index < tries
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        outcome matches Some((rows, failed)) ==> out == if failed { None } else { Some(rows) },
        outcome is None ==> out is None,
))]
pub(crate) fn completed_workers<T>(outcome: Option<(T, bool)>) -> Option<T> {
    match outcome { Some((rows, false)) => Some(rows), Some((_, true)) | None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0),
))]
pub(crate) fn buffered_group(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unmasked == Some(true)),
))]
pub(crate) fn probe_puts(unmasked: Option<bool>) -> bool {
    matches!(unmasked, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (iid <= upper),
))]
pub(crate) fn within_put_bound(iid: u128, upper: u128) -> bool {
    iid <= upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (start <= end && (end - start) * width <= usize::MAX),
        out matches Some((rows, bytes)) ==> rows == end - start && bytes == rows * width,
))]
pub(crate) fn put_reservation(start: usize, end: usize, width: usize) -> Option<(usize, usize)> {
    let rows = end.checked_sub(start)?;
    let bytes = rows.checked_mul(width)?;
    Some((rows, bytes))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if slot == Some(u32::MAX) { None } else { slot },
))]
pub(crate) fn cached_handle(slot: Option<u32>) -> Option<u32> {
    match slot {
        Some(handle) => if handle == u32::MAX { None } else { Some(handle) },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (oldest == newest),
))]
pub(crate) fn shared_system_time(oldest: i64, newest: i64) -> bool {
    oldest == newest
}

#[cfg(test)]
mod partition_decisions {
    use super::*;

    #[test]
    fn put_span_requires_positive_admission_and_checked_capacity() {
        assert!(!buffered_group(0));
        assert!(buffered_group(1));
        assert!(!probe_puts(None));
        assert!(!probe_puts(Some(false)));
        assert!(probe_puts(Some(true)));
        assert!(within_put_bound(7, 7));
        assert!(!within_put_bound(8, 7));
        assert_eq!(put_reservation(2, 5, 16), Some((3, 48)));
        assert_eq!(put_reservation(5, 2, 16), None);
        assert_eq!(put_reservation(0, usize::MAX, 2), None);
        assert_eq!(cached_handle(Some(u32::MAX)), None);
        assert_eq!(cached_handle(Some(0)), Some(0));
        assert!(!shared_system_time(-1, 0));
    }

    #[test]
    fn a_settled_point_skips_only_its_own_remaining_versions() {
        assert_eq!(skip_versions(7, Some(7)), Some(7));
        assert_eq!(skip_versions(7, Some(8)), None);
        assert_eq!(skip_versions(7, None), None);
    }

    #[test]
    fn buffered_work_precedes_deferred_and_planned_work() {
        assert!(matches!(task_source(true, true), TaskSource::Buffered));
        assert!(matches!(task_source(false, true), TaskSource::Deferred));
        assert!(matches!(task_source(false, false), TaskSource::Planned));
        assert_eq!(completed_workers::<usize>(None), None);
        assert_eq!(completed_workers(Some((3, true))), None);
        assert_eq!(completed_workers(Some((3, false))), Some(3));
        assert_eq!(batch_remaining(0), None);
        assert_eq!(batch_remaining(1), Some(0));
        assert!(!initial_lookahead(true, true));
    }

    #[test]
    fn pruning_needs_admitted_history_and_respects_open_bounds() {
        assert!(!anchor_covers(true, false, true));
        assert!(!history_complete(true, Some(false)));
        assert!(history_complete(true, None));
        assert_eq!(temporal_endpoint(None, true), i64::MIN);
        assert_eq!(temporal_endpoint(None, false), i64::MAX);
        assert_eq!(candidate_time(Some((3, 5)), 3), Some(5));
        assert!(!dependent_window(false, true, true));
        assert!(!emit_trie(true, 1, 1));
        assert_eq!(selected_positions(false, true, 4), 0);
        assert_eq!(text_operations(Err::<u8, _>(1)), None);
    }
}

/// Published counts limit speculative work only.
/// A later pull can still admit the next task when filtering leaves the prefix short.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> (needed is None),
        needed matches Some(rows) ==> match published {
            Some(n) => if 0 <= n < rows { out matches Some(k) && k == rows - n }
                       else { out == Some(0usize) },
            None => out == Some(0usize),
        },
))]
pub(crate) fn prefetch_remaining(needed: Option<usize>, published: Option<i64>) -> Option<usize> {
    let rows = match needed { Some(rows) => rows, None => return None };
    match published {
        Some(n) if n >= 0 && (n as u64) < rows as u64 => Some(rows - n as usize),
        Some(_) | None => Some(0),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures filtered ==> out == usize::MAX,
        !filtered ==> match prefix { Some(rows) => out == rows, None => out == usize::MAX },
))]
pub(crate) fn scan_limit(prefix: Option<usize>, filtered: bool) -> usize {
    match prefix {
        Some(rows) if !filtered => rows,
        Some(_) | None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (iids == rows),
))]
pub(crate) fn distinct_puts(iids: usize, rows: usize) -> bool {
    iids == rows
}

/// With one valid span, two successive system times delimit an older put's complete fragment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (strict && lower <= oldest && oldest < newest && newest < upper),
))]
pub(crate) fn whole_history(strict: bool, lower: i64, upper: i64, oldest: i64, newest: i64) -> bool {
    strict && lower <= oldest && oldest < newest && newest < upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (at < end),
        out matches Some(index) ==> index == at,
))]
pub(crate) fn put_cursor(at: usize, end: usize) -> Option<usize> {
    if at < end { Some(at) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at == 0 && end == rows),
))]
pub(crate) fn full_run(at: usize, end: usize, rows: usize) -> bool {
    at == 0 && end == rows
}

/// A position in the predicate input is either relative to a physical row
/// or a rank among the first versions of distinct IIDs on the whole page.
#[derive(Clone, Copy)]
pub(crate) enum PutWindow { Rows(usize), Heads }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if nullness || start >= end || end > winners || winners > rows { None }
        else if winners == rows { Some(PutWindow::Rows(start)) }
        else if start == 0 && end == winners { Some(PutWindow::Heads) }
        else { None },
))]
pub(crate) fn direct_puts(start: usize, end: usize, winners: usize, rows: usize, nullness: bool) -> Option<PutWindow> {
    if nullness || start >= end || end > winners || winners > rows { return None; }
    if winners == rows { return Some(PutWindow::Rows(start)); }
    if start == 0 && end == winners { Some(PutWindow::Heads) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!filtered && columns == 0),
))]
pub(crate) fn count_only(filtered: bool, columns: usize) -> bool {
    !filtered && columns == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> (left == right),
        out matches Some(take_left) ==> (take_left <==> left < right),
))]
pub(crate) fn put_order(left: u128, right: u128) -> Option<bool> {
    if left == right { None } else { Some(left < right) }
}

#[cfg(test)]
#[test]
fn filtered_prefixes_require_all_candidates_and_clipped_runs_require_physical_rows() {
    assert_eq!(scan_limit(Some(4), true), usize::MAX);
    assert_eq!(scan_limit(Some(4), false), 4);
    assert_eq!(scan_limit(None, false), usize::MAX);
    assert!(!count_only(true, 0));
    assert!(count_only(false, 0));
    assert!(!count_only(false, 1));
    assert!(!distinct_puts(2, 3));
    assert!(distinct_puts(3, 3));
    assert!(whole_history(true, 1, 4, 1, 3));
    assert!(!whole_history(false, 1, 4, 1, 3));
    assert!(!whole_history(true, 2, 4, 1, 3));
    assert!(!whole_history(true, 1, 3, 1, 3));
    assert!(!whole_history(true, 1, 4, 2, 2));
    assert!(!full_run(1, 3, 3));
    assert!(full_run(0, 3, 3));
    assert!(direct_puts(0, 3, 3, 3, true).is_none());
    assert!(direct_puts(0, 2, 3, 4, false).is_none());
    assert!(direct_puts(1, 3, 3, 4, false).is_none());
    assert!(direct_puts(0, 4, 3, 3, false).is_none());
    assert!(direct_puts(1, 1, 3, 3, false).is_none());
    assert!(matches!(direct_puts(0, 3, 3, 4, false), Some(PutWindow::Heads)));
    assert!(matches!(direct_puts(1, 3, 4, 4, false), Some(PutWindow::Rows(1))));
    assert!(matches!(direct_puts(0, 2, 4, 4, false), Some(PutWindow::Rows(0))));
}

#[cfg(test)]
#[test]
fn put_heads_stop_at_end_and_only_ties_need_version_rank() {
    assert_eq!(put_cursor(2, 3), Some(2));
    assert_eq!(put_cursor(3, 3), None);
    assert_eq!(put_order(1, u128::MAX), Some(true));
    assert_eq!(put_order(7, 7), None);
    assert_eq!(put_order(8, 7), Some(false));
}
